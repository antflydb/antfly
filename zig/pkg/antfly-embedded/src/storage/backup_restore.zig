// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

const std = @import("std");
const system_catalog = @import("../system_catalog/domain.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const backups_api = @import("../api/backups.zig");
const db_mod = @import("db/selected_root.zig").db;
const doc_identity = @import("db/doc_identity.zig");
const object_storage = @import("object_storage.zig");
const portable_backup = @import("portable_backup.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;

pub const RestoreAuthority = union(enum) {
    /// A private artifact already admitted and staged by Antfly.
    staged_local,
    /// An external source resolved through this cluster-local connection ID.
    external: []const u8,
};

pub const RestoreSource = struct {
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    location: []const u8,
    identity_location: ?[]const u8 = null,
    snapshot_path: []const u8,
    authority: RestoreAuthority,
    expected_artifact_size_bytes: u64,
    expected_artifact_sha256: []const u8,
    expected_native_manifest_size_bytes: u64 = 0,
    expected_native_manifest_sha256: []const u8 = "",
    manifest: ?*const backups_api.TableBackupManifest = null,
    /// Server restore admission, generation publication, and cleanup must use
    /// the same bounded runtime that owns the database backend.
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime = null,
    io: ?std.Io = null,
    cancellation: CancellationToken = .none,
    open_options: backups_api.OpenOptions = .{},
};

const RestoreIoScope = struct {
    alloc: std.mem.Allocator,
    io_value: std.Io,
    owned: ?*std.Io.Threaded = null,

    fn init(alloc: std.mem.Allocator, restore: RestoreSource) !RestoreIoScope {
        if (restore.backend_runtime) |runtime| {
            if (runtime.filesystemIo()) |runtime_io|
                return .{ .alloc = alloc, .io_value = runtime_io };
        }
        if (restore.open_options.filesystem_io orelse restore.io) |shared_io| {
            return .{ .alloc = alloc, .io_value = shared_io };
        }
        if (restore.backend_runtime != null) return error.BackendRuntimeIoUnavailable;
        const owned = try alloc.create(std.Io.Threaded);
        errdefer alloc.destroy(owned);
        owned.* = threaded_io_limits.initService(alloc);
        return .{ .alloc = alloc, .io_value = owned.io(), .owned = owned };
    }

    pub fn deinit(self: *RestoreIoScope) void {
        if (self.owned) |owned| {
            owned.deinit();
            self.alloc.destroy(owned);
        }
        self.* = undefined;
    }

    fn io(self: *const RestoreIoScope) std.Io {
        return self.io_value;
    }
};

fn restoreIdentityLocation(restore: RestoreSource) []const u8 {
    return restore.identity_location orelse restore.location;
}

fn openRestoreLocation(
    alloc: std.mem.Allocator,
    restore: RestoreSource,
    io: std.Io,
) !backups_api.BackupLocation {
    var options = restore.open_options;
    options.connection = switch (restore.authority) {
        .external => |connection| blk: {
            if (connection.len == 0) return error.RestoreConnectionMissing;
            break :blk connection;
        },
        .staged_local => blk: {
            if (restore.identity_location == null or
                !std.mem.startsWith(u8, restore.location, "file://"))
            {
                return error.InvalidStagedRestoreSource;
            }
            backups_api.validateCanonicalRestoreSourceIdentity(
                alloc,
                restore.identity_location.?,
            ) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidStagedRestoreSource,
            };
            break :blk null;
        },
    };
    options.required_capability = "restore.read";
    if (options.filesystem_io == null) options.filesystem_io = io;
    return try backups_api.openBackupLocationWithOptions(alloc, restore.location, options);
}

fn validateExpectedArtifactBinding(
    restore: RestoreSource,
    shard: *const backups_api.ShardSnapshot,
) !void {
    if (restore.expected_artifact_sha256.len != std.crypto.hash.sha2.Sha256.digest_length * 2)
        return error.RestoreArtifactIdentityMissing;
    if (restore.expected_artifact_size_bytes != shard.artifact_size_bytes or
        !std.mem.eql(u8, restore.expected_artifact_sha256, shard.artifact_sha256))
    {
        return error.RestoreArtifactIdentityMismatch;
    }
    if (restore.expected_native_manifest_size_bytes != shard.native_manifest_size_bytes or
        !std.mem.eql(u8, restore.expected_native_manifest_sha256, shard.native_manifest_sha256))
    {
        return error.RestoreArtifactIdentityMismatch;
    }
}

/// Borrowed from the recipient for the lifetime of preparation and repair.
/// Derive these owners from the live group, never from a staging path.
pub const RestoreRecipientKeys = struct {
    const Managed = @import("../common/directory_key.zig").Managed;

    primary: Managed,
    change_journal: Managed,
    frozen: Managed,

    pub fn configure(self: *const RestoreRecipientKeys, options: *db_mod.OpenOptions, create: bool) void {
        options.primary_backend.lsm.directory_key = self.primary;
        options.primary_backend.lsm.backend.create_if_missing = create;
        options.change_journal_directory_key = self.change_journal;
        options.frozen_directory_key = self.frozen;
    }
};

pub const RestoreOptions = struct {
    recipient_keys: ?*const RestoreRecipientKeys = null,
    expected_table_name: ?[]const u8 = null,
    expected_identity_namespace: ?doc_identity.Namespace = null,
};

/// One unpublished restore generation and the immutable backend decision used
/// to materialize it. Native restores must carry the decision through every
/// candidate open; reconstructing OpenOptions later can invoke a path-sensitive
/// configurator against the sibling staging path or select a different storage
/// topology after the artifact has already passed admission.
pub const PreparedRestore = struct {
    _generation: db_mod.generation_lifecycle.StagedGeneration,
    _native_open_plan: ?db_mod.NativeRestoreOpenPlan = null,
    recipient_keys: ?*const RestoreRecipientKeys = null,

    pub fn deinit(self: *@This()) void {
        self._generation.deinit();
    }

    pub fn path(self: *const @This()) []const u8 {
        return self._generation.path();
    }

    pub fn stagedGeneration(self: *const @This()) *const db_mod.generation_lifecycle.StagedGeneration {
        return &self._generation;
    }

    pub fn nativeOpenPlan(self: *const @This()) ?*const db_mod.NativeRestoreOpenPlan {
        if (self._native_open_plan) |*plan| return plan;
        return null;
    }

    pub fn seal(self: *@This()) !void {
        try self._generation.seal();
    }

    /// Transfer the prepared generation into a publication handle after all
    /// restore-only repair opens are complete. The native plan is immutable
    /// admission evidence and has no owned resources after this point.
    pub fn takeStagedGeneration(self: *@This()) db_mod.generation_lifecycle.StagedGeneration {
        const generation = self._generation;
        self._generation = undefined;
        return generation;
    }
};

pub fn groupDbPathFromReplicaRoot(alloc: std.mem.Allocator, replica_root_dir: []const u8, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}/group-{d}/table-db", .{ replica_root_dir, group_id });
}

pub fn applyRestoreSnapshotToReplicaRoot(
    alloc: std.mem.Allocator,
    replica_root_dir: []const u8,
    group_id: u64,
    restore: RestoreSource,
    expected_table_name: ?[]const u8,
) !void {
    const path = try groupDbPathFromReplicaRoot(alloc, replica_root_dir, group_id);
    defer alloc.free(path);
    try applyRestoreSnapshotToPath(alloc, path, group_id, restore, expected_table_name);
}

pub fn applyRestoreSnapshotToPath(
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    expected_table_name: ?[]const u8,
) !void {
    try applyRestoreSnapshotToPathWithOptions(alloc, path, group_id, restore, .{
        .expected_table_name = expected_table_name,
    });
}

pub fn applyRestoreSnapshotToPathWithOptions(
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    options: RestoreOptions,
) !void {
    var io_scope = try RestoreIoScope.init(alloc, restore);
    defer io_scope.deinit();
    var restore_with_io = restore;
    restore_with_io.io = io_scope.io();
    // Provisioning and Raft admission may discover the same restore intent on
    // adjacent control turns. Check the published generation under a read
    // lease before requesting an exclusive transition: once the exact import
    // identity is durable, the managed repair owner is allowed to keep that
    // generation open while it advances restartable runtime-repair phases.
    // Requiring repair completion here would make the idempotent caller fight
    // that owner forever with GenerationTransitionActive.
    if (try publishedRestoreAlreadyImported(alloc, path, group_id, restore_with_io)) return;
    var transition = try db_mod.generation_lifecycle.beginProcessExclusiveWithRuntimeAndIo(
        path,
        restore.backend_runtime,
        io_scope.io(),
    );
    defer transition.deinit();
    try applyRestoreSnapshotToPathWithExclusiveTransition(&transition, alloc, path, group_id, restore_with_io, options);
}

pub fn applyRestoreSnapshotToPathWithExclusiveTransition(
    transition: *db_mod.generation_lifecycle.ExclusiveTransition,
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    options: RestoreOptions,
) !void {
    var prepared = (try prepareRestoreSnapshotToPathWithExclusiveTransition(
        transition,
        alloc,
        path,
        group_id,
        restore,
        options,
    )) orelse return;
    defer prepared.deinit();
    try repairPreparedRestoreUntilComplete(alloc, &prepared, restore, options);
    const outcome = try publishPreparedRestore(alloc, path, &prepared);
    if (outcome == .durability_uncertain) return error.GenerationDurabilityUncertain;
}

fn repairPreparedRestoreUntilComplete(
    alloc: std.mem.Allocator,
    prepared: *const PreparedRestore,
    restore: RestoreSource,
    options: RestoreOptions,
) !void {
    var io_scope = try RestoreIoScope.init(alloc, restore);
    defer io_scope.deinit();
    const io = io_scope.io();
    var state = (try db_mod.DB.readRestoreStateForPathWithIo(alloc, io, prepared.path())) orelse return;
    defer state.deinit(alloc);
    const open_options = try preparedRestoreOpenOptionsForRepair(prepared, restore, options);
    var restored = try db_mod.DB.open(alloc, prepared.path(), open_options);
    defer restored.close();
    // Backup artifacts contain the source replica's applied-entry fence. A
    // restored generation is admitted into a distinct Raft history even when
    // metadata intentionally preserves the logical group id, so publishing
    // that fence would make the first destination entry look conflicting (or
    // already applied). This is also the resume path for candidates prepared
    // by an older binary. Recheck and detach any surviving drained timeline
    // together with its receipt before repair can publish the root.
    try restored.clearOrderedApplyReceipt();
    // Legacy/portable repair may require table-managed provider wiring and is
    // completed by the provisioning restore job. Native selective repair is
    // self-contained and must finish before this lower-level bootstrap can
    // publish the candidate.
    if (!std.mem.eql(u8, state.phase, "repair_indexes")) return;

    var repair_cancellation = db_mod.types.RepairCancellation{ .token = restore.cancellation };
    while (try restored.restoreRuntimeRepairNeeded()) {
        try restore.cancellation.check();
        _ = restored.repairRestoreRuntimeStateStepIfNeededWithIoAndRepairOptions(
            alloc,
            io,
            .{ .cancel_check = repair_cancellation.check() },
        ) catch |err| switch (err) {
            error.RestoreRuntimeRepairIncomplete,
            error.RestoreDenseArtifactRebuildIncomplete,
            error.RestoreDenseConfigProofIncomplete,
            error.RestoreDenseCounterProofIncomplete,
            error.RestoreDenseIndexProofIncomplete,
            error.RestoreDenseCoverageProofIncomplete,
            error.RestoreDenseCheckpointIncomplete,
            error.RestoreIndexAvailabilityIncomplete,
            => {
                io.sleep(std.Io.Duration.fromMilliseconds(100), .awake) catch |sleep_err| switch (sleep_err) {
                    error.Canceled => std.Io.recancel(io),
                };
                continue;
            },
            else => return err,
        };
    }
    try restored.syncIndexes(true);
}

fn preparedRestoreOpenOptionsForRepair(
    prepared: *const PreparedRestore,
    restore: RestoreSource,
    options: RestoreOptions,
) !db_mod.OpenOptions {
    const native_open_plan = prepared.nativeOpenPlan();
    var open_options = if (native_open_plan) |plan|
        try plan.optionsForStagedGeneration(prepared.stagedGeneration())
    else
        db_mod.OpenOptions{ .backend_runtime = restore.backend_runtime };
    if (prepared.recipient_keys) |keys| keys.configure(&open_options, false);
    // These are repair execution policies, not backend topology. Apply them
    // after native admission while retaining the plan's storage capabilities.
    open_options.open_mode = .writer_no_replay;
    open_options.identity_namespace = options.expected_identity_namespace;
    open_options.prefer_existing_identity_namespace = true;
    open_options.staged_generation = prepared.stagedGeneration();
    open_options.start_index_workers = false;
    open_options.start_optional_runtimes = false;
    open_options.start_optional_runtime_workers = false;
    open_options.replication_write_gate = null;
    open_options.replication_async_effect_mirror = null;
    open_options.replication_async_batch_mirror = null;
    open_options.replication_async_metadata_mirror = null;
    open_options.ttl_cleanup = .{ .enabled = false };
    open_options.transaction_recovery = .{ .enabled = false };
    open_options.text_merge = .{ .enabled = false };
    return open_options;
}

/// Builds and validates a replacement generation without mutating the live
/// root. The caller must hold `transition` until the returned generation is
/// either published or destroyed.
pub fn prepareRestoreSnapshotToPathWithExclusiveTransition(
    transition: *db_mod.generation_lifecycle.ExclusiveTransition,
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    options: RestoreOptions,
) !?PreparedRestore {
    try transition.validate(path);
    try transition.reconcilePublished();
    return try prepareRestoreSnapshotIfNeeded(transition, alloc, path, group_id, restore, options);
}

/// Prepares a sibling generation while the current generation remains
/// readable. The caller must drain serving leases and promote `preparation`
/// before publishing the returned generation.
pub fn prepareRestoreSnapshotToPathWithPreparation(
    preparation: *db_mod.generation_lifecycle.PreparationTransition,
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    options: RestoreOptions,
) !?PreparedRestore {
    return try prepareRestoreSnapshotIfNeeded(preparation, alloc, path, group_id, restore, options);
}

pub fn publishPreparedRestore(
    alloc: std.mem.Allocator,
    path: []const u8,
    prepared: *PreparedRestore,
) !db_mod.generation_lifecycle.PublicationOutcome {
    try prepared._generation.validateLivePath(path);
    const outcome = try prepared._generation.publish();
    cleanupSnapshotsForPublishedRestore(alloc, prepared._generation.io orelse std.Options.debug_io, path);
    return outcome;
}

pub fn reconcileCommittedRestoreWithExclusiveTransition(
    transition: *db_mod.generation_lifecycle.ExclusiveTransition,
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !void {
    var io_scope = try RestoreIoScope.init(alloc, restore);
    defer io_scope.deinit();
    try reconcileCommittedRestoreWithExclusiveTransitionWithIo(
        transition,
        alloc,
        io_scope.io(),
        path,
        group_id,
        restore,
    );
}

pub fn reconcileCommittedRestoreWithExclusiveTransitionWithIo(
    transition: *db_mod.generation_lifecycle.ExclusiveTransition,
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !void {
    try transition.validate(path);
    try transition.reconcilePublished();
    try validateCommittedRestoreIdentityWithIo(alloc, io, path, group_id, restore);
}

pub fn validateCommittedRestoreIdentity(
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !void {
    var io_scope = try RestoreIoScope.init(alloc, restore);
    defer io_scope.deinit();
    try validateCommittedRestoreIdentityWithIo(alloc, io_scope.io(), path, group_id, restore);
}

pub fn validateCommittedRestoreIdentityWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !void {
    var state = (try db_mod.DB.readRestoreStateForPathWithIo(alloc, io, path)) orelse return error.RestoreIdentityMismatch;
    defer state.deinit(alloc);
    if (!state.primary_restored or
        !state.runtime_repair_complete or
        state.group_id != group_id or
        !std.mem.eql(u8, state.backup_id, restore.backup_id) or
        !std.mem.eql(u8, state.location, restoreIdentityLocation(restore)) or
        !std.mem.eql(u8, state.artifact_sha256, restore.expected_artifact_sha256) or
        state.native_manifest_size_bytes != restore.expected_native_manifest_size_bytes or
        !std.mem.eql(u8, state.native_manifest_sha256, restore.expected_native_manifest_sha256) or
        !std.mem.eql(u8, state.snapshot_path, restore.snapshot_path))
    {
        return error.RestoreIdentityMismatch;
    }
}

pub fn publishedRestoreAlreadyApplied(
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !bool {
    var generation_read = (try db_mod.generation_lifecycle.acquirePublishedGenerationRead(alloc, path)) orelse
        return false;
    defer generation_read.deinit();
    validateCommittedRestoreIdentity(alloc, path, group_id, restore) catch |err| switch (err) {
        error.RestoreIdentityMismatch => return false,
        else => return err,
    };
    return true;
}

fn publishedRestoreAlreadyImported(
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !bool {
    var generation_read = (try db_mod.generation_lifecycle.acquirePublishedGenerationRead(alloc, path)) orelse
        return false;
    defer generation_read.deinit();
    validateImportedRestoreIdentity(alloc, path, group_id, restore) catch |err| switch (err) {
        error.RestoreIdentityMismatch => return false,
        else => return err,
    };
    return true;
}

pub fn validateImportedRestoreIdentity(
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !void {
    var io_scope = try RestoreIoScope.init(alloc, restore);
    defer io_scope.deinit();
    try validateImportedRestoreIdentityWithIo(alloc, io_scope.io(), path, group_id, restore);
}

pub fn validateImportedRestoreIdentityWithIo(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
) !void {
    var state = (try db_mod.DB.readRestoreStateForPathWithIo(alloc, io, path)) orelse return error.RestoreIdentityMismatch;
    defer state.deinit(alloc);
    if (!state.primary_restored or
        state.group_id != group_id or
        !std.mem.eql(u8, state.backup_id, restore.backup_id) or
        !std.mem.eql(u8, state.location, restoreIdentityLocation(restore)) or
        !std.mem.eql(u8, state.artifact_sha256, restore.expected_artifact_sha256) or
        state.native_manifest_size_bytes != restore.expected_native_manifest_size_bytes or
        !std.mem.eql(u8, state.native_manifest_sha256, restore.expected_native_manifest_sha256) or
        !std.mem.eql(u8, state.snapshot_path, restore.snapshot_path))
    {
        return error.RestoreIdentityMismatch;
    }
}

fn prepareRestoreSnapshotIfNeeded(
    transition: anytype,
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    options: RestoreOptions,
) !?PreparedRestore {
    try restore.cancellation.check();
    var io_scope = try RestoreIoScope.init(alloc, restore);
    defer io_scope.deinit();
    const io = io_scope.io();

    if (try db_mod.DB.readRestoreStateForPathWithIo(alloc, io, path)) |state_value| {
        var state = state_value;
        defer state.deinit(alloc);
        if (state.primary_restored and
            std.mem.eql(u8, state.backup_id, restore.backup_id) and
            std.mem.eql(u8, state.location, restoreIdentityLocation(restore)) and
            std.mem.eql(u8, state.artifact_sha256, restore.expected_artifact_sha256) and
            state.native_manifest_size_bytes == restore.expected_native_manifest_size_bytes and
            std.mem.eql(u8, state.native_manifest_sha256, restore.expected_native_manifest_sha256) and
            std.mem.eql(u8, state.snapshot_path, restore.snapshot_path) and
            state.group_id == group_id)
        {
            // The state is persisted inside the staged generation before that
            // generation is sealed and atomically published. Its content hash
            // is therefore the idempotence proof; rescanning the external
            // artifact would be weaker, O(artifact size), and racy.
            return null;
        }
    }

    var prepared = try prepareRestoreSnapshot(transition, alloc, io, path, group_id, restore, options);
    errdefer prepared.deinit();
    // A qualified restore publishes a new table incarnation. Reassign only
    // the isolated, integrity-validated candidate; serving generations and
    // ordinary repair opens retain their exact namespace checks.
    if (options.expected_table_name) |name| {
        if (try system_catalog.isRestoreTarget(name)) {
            if (options.expected_identity_namespace) |namespace| {
                try restore.cancellation.check();
                var open_options = try preparedRestoreOpenOptionsForRepair(&prepared, restore, options);
                // This owner only rebinds primary identity. The destination
                // schema and index catalog are installed by the repair owner;
                // building source projections here gives them the wrong witness.
                open_options.defer_index_backfill_on_open = true;
                open_options.defer_derived_replay_on_open = true;
                var db = try db_mod.DB.open(alloc, prepared.path(), open_options);
                defer db.close();
                if (!db.core.identity_namespace.eql(namespace))
                    try db.reassignIdentityNamespaceForInternalTransition(namespace);
                if (prepared.nativeOpenPlan() != null)
                    try db.rebindUnstartedNativeRestoreRepairIdentity(prepared.stagedGeneration());
            }
        }
    }
    return prepared;
}

fn prepareRestoreSnapshot(
    transition: anytype,
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    options: RestoreOptions,
) !PreparedRestore {
    var location = try openRestoreLocation(alloc, restore, io);
    defer location.deinit(alloc);
    var owned_manifest: ?backups_api.TableBackupManifest = null;
    defer if (owned_manifest) |*manifest| manifest.deinit(alloc);
    const manifest = restore.manifest orelse blk: {
        owned_manifest = try backups_api.readManifestFromLocationWithArtifactBackupId(
            alloc,
            &location,
            restore.backup_id,
            restore.artifact_backup_id,
        );
        break :blk &owned_manifest.?;
    };
    try backups_api.validateRestoreManifest(alloc, manifest, restore.backup_id);
    if (options.expected_table_name) |table_name| {
        if (!std.mem.eql(u8, manifest.table_name, table_name) and
            !(system_catalog.isRestoreTarget(table_name) catch false))
        {
            std.log.err("restore manifest validation failed phase=table_identity class=mismatch", .{});
            return error.InvalidBackupRequest;
        }
    }
    if (manifest.read_schema_json.len > 0) return error.UnsupportedBackupMigrationState;
    const shard = resolveRestoreShard(manifest, group_id, restore.snapshot_path) orelse
        return error.InvalidBackupRequest;
    try validateExpectedArtifactBinding(restore, shard);
    const snapshot_path = shard.snapshot_path;

    if (options.recipient_keys != null and manifest.format == .native) {
        if (shard.native_manifest_size_bytes == 0) return error.UnsupportedBackupFormat;
        if (location != .file) return error.NativeBackupStorageBackendUnsupported;
    }
    var prepared = PreparedRestore{ ._generation = try transition.beginStaging(), .recipient_keys = options.recipient_keys };
    errdefer prepared.deinit();
    const staged_generation = prepared.stagedGeneration();
    const staged_path = prepared.path();

    switch (manifest.format) {
        .portable => {
            try applyPortableRestore(
                staged_generation,
                alloc,
                staged_path,
                group_id,
                restore,
                &location,
                io,
                shard,
                manifest,
                options,
            );
            return prepared;
        },
        .native => {},
    }

    if (shard.native_manifest_size_bytes != 0) {
        prepared._native_open_plan = try applyManifestNativeRestore(
            staged_generation,
            alloc,
            io,
            group_id,
            restore,
            &location,
            shard,
            manifest,
            options,
        );
        std.log.info("native restore staged generation phase=prepared", .{});
        return prepared;
    }

    // v0.2.0 native snapshots predate the generation manifest. Preserve their
    // released compatibility path, including whole-tree integrity validation;
    // unreleased intermediate manifest schemas are never inferred here.
    const legacy_restore_plan = try db_mod.DB.resolveNativeRestoreOpenPlan(
        path,
        .{
            .identity_namespace = options.expected_identity_namespace,
            // The isolated candidate is rebound after integrity validation.
            // Ordinary restore/repair opens keep exact namespace validation.
            .prefer_existing_identity_namespace = if (options.expected_table_name) |name| try system_catalog.isRestoreTarget(name) else false,
            .backend_runtime = restore.backend_runtime,
        },
    );
    if (legacy_restore_plan.physicalRootMode() != .filesystem_managed)
        return error.NativeBackupStorageBackendUnsupported;
    const legacy_restore_open_options = try legacy_restore_plan.optionsForStagedGeneration(staged_generation);
    const snapshot_root = try stageRestoreSnapshot(alloc, io, path, &location, snapshot_path, restore.cancellation);
    defer {
        destroyPathIfExistsWithIo(io, snapshot_root);
        alloc.free(snapshot_root);
    }
    try backups_api.verifyRestorableShardArtifactIntegrityWithCancellation(
        alloc,
        io,
        .native,
        snapshot_root,
        shard,
        restore.cancellation,
    );

    std.log.info("native restore staged generation phase=materialization", .{});
    try db_mod.DB.restoreSnapshotToDeferredRuntimeRepairWithIoAndCancellation(staged_generation, alloc, io, snapshot_root, staged_path, legacy_restore_open_options, .{
        .backup_id = restore.backup_id,
        .location = restoreIdentityLocation(restore),
        .artifact_sha256 = shard.artifact_sha256,
        .native_manifest_size_bytes = shard.native_manifest_size_bytes,
        .native_manifest_sha256 = shard.native_manifest_sha256,
        .snapshot_path = snapshot_path,
        .group_id = group_id,
    }, restore.cancellation);
    std.log.info("native restore staged generation phase=prepared", .{});
    prepared._native_open_plan = legacy_restore_plan;
    return prepared;
}

fn restoreCheckpointVersion(io: std.Io, dir: std.Io.Dir) !u32 {
    const checkpoint = @import("lsm_backend/wal_checkpoint.zig");
    const file = try dir.openFile(io, "manifest.bin", .{ .follow_symlinks = false, .allow_directory = false });
    defer file.close(io);
    var prefix: [checkpoint.magic.len]u8 = undefined;
    if (try file.readPositionalAll(io, &prefix, 0) != prefix.len) return error.InvalidNativeBackupManifest;
    return checkpoint.version(&prefix);
}

/// Read only the immutable local donor. Authenticate the inventory before
/// interpreting its owner, and check file identities across the streaming
/// rewrite so that even a plaintext donor never needs a cleartext stage.
fn rewriteRestorePrimary(
    alloc: std.mem.Allocator,
    io: std.Io,
    location: []const u8,
    snapshot_path: []const u8,
    staged_path: []const u8,
    manifest: *const db_mod.native_backup.Manifest,
    keys: *const RestoreRecipientKeys,
    cancellation: CancellationToken,
) !u32 {
    const directory_key = @import("../common/directory_key.zig");
    const checkpoint = @import("lsm_backend/wal_checkpoint.zig");
    const version = manifest.primary.artifact_version;
    if (version != 1 and !checkpoint.isManagedVersion(version)) return error.UnsupportedBackupFormat;
    try backups_api.validateArtifactRelativePath(snapshot_path);
    const path = try std.fs.path.join(alloc, &.{ location, snapshot_path, "primary-lsm" });
    defer alloc.free(path);
    const source = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false });
    defer source.close(io);
    const output = try std.Io.Dir.cwd().openDir(io, staged_path, .{ .iterate = true, .follow_symlinks = false });
    defer output.close(io);
    const stats = try alloc.alloc(std.Io.File.Stat, manifest.artifacts.len);
    defer alloc.free(stats);
    var owner: ?[]u8 = null;
    defer if (owner) |name| alloc.free(name);
    var runs: usize = 0;
    for (manifest.artifacts, 0..) |artifact, i| {
        if (artifact.role != .primary) continue;
        try cancellation.check();
        if (!std.mem.startsWith(u8, artifact.path, "primary-lsm/")) return error.UnsupportedBackupFormat;
        const file = try source.openFile(io, artifact.install_path, .{ .follow_symlinks = false, .allow_directory = false });
        defer file.close(io);
        const stat = try file.stat(io);
        if (stat.kind != .file or stat.size != artifact.size_bytes) return error.BackupArtifactIntegrityMismatch;
        stats[i] = stat;
        if (std.mem.eql(u8, artifact.install_path, directory_key.basename)) {
            if (owner != null or stat.size > directory_key.max_envelope_bytes) return error.InvalidNativeBackupManifest;
            const envelope = try alloc.alloc(u8, @intCast(stat.size));
            defer alloc.free(envelope);
            if (try file.readPositionalAll(io, envelope, 0) != envelope.len or !sha256Matches(envelope, artifact.sha256))
                return error.BackupArtifactIntegrityMismatch;
            const record = try @import("../common/secret_record.zig").decode(envelope);
            owner = try alloc.dupe(u8, record.identity.key);
        } else {
            if (std.mem.startsWith(u8, artifact.install_path, "runs/")) runs += 1;
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            try backups_api.hashFileContentsCancellable(io, file, stat, &hash, cancellation);
            if (!std.mem.eql(u8, &std.fmt.bytesToHex(hash.finalResult(), .lower), artifact.sha256))
                return error.BackupArtifactIntegrityMismatch;
        }
    }
    if ((owner != null) != checkpoint.isManagedVersion(version) or try restoreCheckpointVersion(io, source) != version)
        return error.InvalidNativeBackupManifest;
    // The checkpoint reader verifies every run against the inner manifest.
    // Also require the outer inventory to cover that exact set of files.
    if (source.openDir(io, "runs", .{ .iterate = true, .follow_symlinks = false })) |dir| {
        defer dir.close(io);
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            if (runs == 0 or entry.kind != .file) return error.InvalidNativeBackupManifest;
            runs -= 1;
        }
    } else |err| if (err != error.FileNotFound) return err;
    if (runs != 0) return error.InvalidNativeBackupManifest;

    const source_key: ?directory_key.Managed = if (owner) |name| .{
        .io = keys.primary.io,
        .provider = keys.primary.provider,
        .owner = name,
    } else null;
    try db_mod.native_backup.writeHistoricalRestorePrimary(alloc, io, source, source_key, output, keys.primary, cancellation);
    for (manifest.artifacts, 0..) |artifact, i| {
        if (artifact.role != .primary) continue;
        const after = try source.statFile(io, artifact.install_path, .{ .follow_symlinks = false });
        if (!backups_api.localArtifactStatsEqual(stats[i], after)) return error.BackupArtifactIntegrityMismatch;
    }
    const installed_version = try restoreCheckpointVersion(io, output);
    if (!checkpoint.isManagedVersion(installed_version)) return error.InvalidNativeBackupManifest;

    // Subsequent opens require both recipient envelopes, including the first
    // read-only catalog validation. The journal is local to this recipient.
    const journal_mod = @import("db/derived/change_journal.zig");
    const journal_path = try std.fmt.allocPrintSentinel(alloc, "{s}/change_journal", .{staged_path}, 0);
    defer alloc.free(journal_path);
    var options: journal_mod.OpenOptions = .{ .backend = .lsm };
    options.lsm_options.directory_key = keys.change_journal;
    options.lsm_options.backend.create_if_missing = true;
    var journal = try journal_mod.Journal.open(journal_path, options);
    defer journal.close();
    return installed_version;
}

fn applyManifestNativeRestore(
    staged_generation: *const db_mod.generation_lifecycle.StagedGeneration,
    alloc: std.mem.Allocator,
    io: std.Io,
    group_id: u64,
    restore: RestoreSource,
    location: *backups_api.BackupLocation,
    shard: *const backups_api.ShardSnapshot,
    manifest: *const backups_api.TableBackupManifest,
    options: RestoreOptions,
) !db_mod.NativeRestoreOpenPlan {
    if (shard.native_manifest_size_bytes > db_mod.native_backup.max_manifest_bytes)
        return error.InvalidNativeBackupManifest;
    const manifest_source_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{
        shard.snapshot_path,
        db_mod.native_backup.manifest_file_name,
    });
    defer alloc.free(manifest_source_path);
    const raw = try backups_api.readFileFromLocationUsingIoLimited(
        alloc,
        io,
        location,
        manifest_source_path,
        db_mod.native_backup.max_manifest_bytes,
    );
    if (raw.len != shard.native_manifest_size_bytes or
        !sha256Matches(raw, shard.native_manifest_sha256))
    {
        alloc.free(raw);
        return error.BackupArtifactIntegrityMismatch;
    }

    var generation = try db_mod.native_backup.parseOwnedManifestBytes(alloc, raw);
    defer generation.deinit();
    const generation_bytes = try db_mod.native_backup.declaredGenerationBytes(generation.value(), shard.native_manifest_size_bytes);
    if (generation_bytes != shard.artifact_size_bytes) {
        const seal = @import("db/native_backup_seal.zig");
        const receipt_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ shard.snapshot_path, seal.export_receipt_name });
        defer alloc.free(receipt_path);
        const receipt = backups_api.readFileFromLocationUsingIoLimited(alloc, io, location, receipt_path, 4096) catch |err| switch (err) {
            error.FileNotFound, error.BackupManifestTooLarge => return error.BackupArtifactIntegrityMismatch,
            else => return err,
        };
        defer alloc.free(receipt);
        try seal.validateExportEnvelope(alloc, receipt, generation_bytes, shard.artifact_size_bytes);
    }

    const staged_path = staged_generation.path();
    var requested: db_mod.OpenOptions = .{
        .identity_namespace = options.expected_identity_namespace,
        .table_storage = .{ .dense_embeddings = manifest.native_dense_embeddings orelse .primary_lsm },
        // The isolated candidate is rebound after integrity validation.
        // Ordinary restore/repair opens keep exact namespace validation.
        .prefer_existing_identity_namespace = if (options.expected_table_name) |name| try system_catalog.isRestoreTarget(name) else false,
        .backend_runtime = restore.backend_runtime,
    };
    if (options.recipient_keys) |keys| keys.configure(&requested, false);
    const restore_plan = try db_mod.DB.resolveNativeRestoreOpenPlan(staged_generation.livePath(), requested);
    // Directory exchange cannot publish a composed external namespace. Reject
    // immediately after the authenticated bounded manifest read, before any
    // primary or projection corpus transfer. Portable restore remains the
    // source-portable fallback for these backends.
    if (restore_plan.physicalRootMode() != .filesystem_managed)
        return error.NativeBackupStorageBackendUnsupported;
    const restore_open_options = try restore_plan.optionsForStagedGeneration(staged_generation);
    const logical_primary_root = try std.fmt.allocPrint(alloc, "{s}/.native-primary-import", .{staged_path});
    defer alloc.free(logical_primary_root);
    defer destroyPathIfExistsWithIo(io, logical_primary_root);
    const physical_primary = std.mem.eql(
        u8,
        generation.value().primary.artifact_format,
        "antfly-lsm-checkpoint",
    );

    if (options.recipient_keys) |keys| {
        if (!physical_primary or db_mod.native_backup.hasSourceVectors(generation.value()))
            return error.UnsupportedBackupFormat;
        // The authenticated source manifest and receipt stay immutable. Only
        // the in-memory validation plan describes the new checkpoint suite.
        generation.parsed.value.primary.artifact_version = try rewriteRestorePrimary(
            alloc,
            io,
            location.file,
            shard.snapshot_path,
            staged_path,
            generation.value(),
            keys,
            restore.cancellation,
        );
        // Derived files belong to the donor store. Rebuild from the newly
        // sealed primary using the normal durable projection repair intents.
        for (generation.value().projections) |projection|
            try generation.invalidateProjection(projection.name, .backend_mismatch);
        generation.shared_acceleration_invalid = true;
    }

    var copies: ManifestCopies = .{
        .alloc = alloc,
        .io = io,
        .location = location,
        .cancellation = restore.cancellation,
        .generation = &generation,
        .snapshot_path = shard.snapshot_path,
        .staged_path = staged_path,
        .logical_primary_root = logical_primary_root,
        .physical_primary = physical_primary,
    };

    // Primary and small durable metadata come first. They let the restored
    // catalog classify config/incarnation/checkpoint compatibility before any
    // projection corpus bytes are requested from remote storage.
    for (generation.value().artifacts) |artifact| {
        if (artifact.role == .projection) continue;
        if (options.recipient_keys != null and artifact.role != .metadata) continue;
        try copies.add(artifact);
    }
    try copies.flush();

    std.log.info("native restore staged generation phase=primary_validation", .{});
    try db_mod.DB.restoreMaterializedNativePrimaryAndPlanProjectionsWithIoAndCancellation(
        staged_generation,
        alloc,
        io,
        if (physical_primary) staged_path else logical_primary_root,
        staged_path,
        restore_open_options,
        .{
            .backup_id = restore.backup_id,
            .location = restoreIdentityLocation(restore),
            .artifact_sha256 = shard.artifact_sha256,
            .native_manifest_size_bytes = shard.native_manifest_size_bytes,
            .native_manifest_sha256 = shard.native_manifest_sha256,
            .snapshot_path = shard.snapshot_path,
            .group_id = group_id,
        },
        &generation,
        restore.cancellation,
    );

    // Transfer only artifact groups which survived static and restored-catalog
    // planning. A single missing/corrupt member invalidates its projection and
    // causes every later member of that group to be skipped, apart from those
    // already being copied.
    for (generation.value().artifacts) |artifact| {
        if (artifact.role == .projection) try copies.add(artifact);
    }
    try copies.flush();
    try generation.discardInvalidProjectionArtifacts(io, staged_path);

    std.log.info("native restore staged generation phase=physical_validation", .{});
    try db_mod.DB.finishMaterializedNativeGenerationWithIo(
        staged_generation,
        alloc,
        io,
        staged_path,
        restore_open_options,
        &generation,
        true,
    );
    return restore_plan;
}

/// Copies the artifacts of a native manifest. Object stores copy several at a
/// time, within the memory budget of a single large transfer.
const ManifestCopies = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    location: *backups_api.BackupLocation,
    cancellation: CancellationToken,
    generation: *db_mod.native_backup.LoadedManifest,
    snapshot_path: []const u8,
    staged_path: []const u8,
    logical_primary_root: []const u8,
    physical_primary: bool,
    /// Borrowed from the manifest.
    pending: [64]db_mod.native_backup.Artifact = undefined,
    /// Why a projection artifact could not be restored.
    failures: [64]?db_mod.native_backup.InvalidProjectionReason = undefined,
    len: usize = 0,
    memory: u64 = 0,

    fn add(self: *ManifestCopies, artifact: db_mod.native_backup.Artifact) !void {
        const memory = object_storage.transfer.downloadMemory(artifact.size_bytes);
        // Local files are copied one at a time, so waiting gains nothing.
        const capacity: usize = if (self.location.* == .remote) self.pending.len else 1;
        if (self.len == capacity or (self.len > 0 and self.memory + memory > object_storage.transfer.memory_budget)) try self.flush();
        if (artifact.role == .projection and self.generation.projectionInvalid(artifact.projection_name)) return;
        self.pending[self.len] = artifact;
        self.failures[self.len] = null;
        self.len += 1;
        self.memory += memory;
    }

    fn flush(self: *ManifestCopies) !void {
        if (self.len == 0) return;
        // Only this thread may run a checkpoint. The workers poll its result.
        try self.cancellation.check();
        const remote = switch (self.location.*) {
            .file => null,
            .remote => |*store| &store.client,
        };
        try object_storage.parallel.forEach(self, .{
            .alloc = if (remote) |client| client.allocator else self.alloc,
            .io = if (remote) |client| client.fanOutIo() else null,
            .count = self.len,
            .cancellation = backups_api.objectCancellationToken(self.cancellation),
        });
        for (self.pending[0..self.len], self.failures[0..self.len]) |artifact, failure| {
            if (failure) |reason| try self.generation.invalidateProjection(artifact.projection_name, reason);
        }
        self.len = 0;
        self.memory = 0;
    }

    pub fn run(self: *ManifestCopies, index: usize, _: []u8, cancellation: ?object_storage.CancellationToken) !void {
        const artifact = self.pending[index];
        self.copy(artifact, cancellation) catch |err| {
            const reason: db_mod.native_backup.InvalidProjectionReason = switch (err) {
                error.NativeBackupArtifactMissing => .missing_artifact,
                error.NativeBackupArtifactIntegrityMismatch => .integrity_mismatch,
                else => return err,
            };
            if (artifact.role != .projection) return err;
            self.failures[index] = reason;
        };
    }

    fn copy(self: *ManifestCopies, artifact: db_mod.native_backup.Artifact, cancellation: ?object_storage.CancellationToken) !void {
        const alloc = switch (self.location.*) {
            .file => self.alloc,
            .remote => |*store| store.client.allocator,
        };
        const source_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ self.snapshot_path, artifact.path });
        defer alloc.free(source_path);
        // Only logical streams are imported. Source vectors and shared
        // acceleration use the authenticated runtime-relative install path.
        const logical_stream = !self.physical_primary and artifact.role == .primary and
            (std.mem.eql(u8, artifact.path, "store.bin") or std.mem.eql(u8, artifact.path, "change-journal.bin"));
        const destination_root = if (logical_stream) self.logical_primary_root else self.staged_path;
        const destination_path = try std.fs.path.join(alloc, &.{ destination_root, artifact.install_path });
        defer alloc.free(destination_path);
        backups_api.copyFileFromLocationVerifiedUsingIo(
            alloc,
            self.io,
            self.location,
            source_path,
            destination_path,
            artifact.size_bytes,
            artifact.sha256,
            if (self.location.* == .file) self.cancellation else if (cancellation) |token| .{ .ptr = token.ptr, .is_cancelled_fn = token.is_cancelled_fn } else .none,
        ) catch |err| switch (err) {
            error.FileNotFound => return error.NativeBackupArtifactMissing,
            error.BackupArtifactIntegrityMismatch => return error.NativeBackupArtifactIntegrityMismatch,
            else => return err,
        };
    }
};

test "native manifest copies invalidate only the projections with a bad artifact" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const good = comptime digest: {
        @setEvalBranchQuota(100_000);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash("data", &digest, .{});
        break :digest std.fmt.bytesToHex(digest, .lower);
    };

    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var remote: backups_api.BackupLocation = .{ .remote = try backups_api.RemoteBackupStore.initWithClient(alloc, memory.client(), "bucket", "backups") };
    defer remote.deinit(alloc);
    try remote.remote.client.makeBucket("bucket");
    const local_root = try std.fmt.allocPrint(alloc, "{s}/source", .{root});
    defer alloc.free(local_root);
    var local: backups_api.BackupLocation = .{ .file = local_root };
    try tmp.dir.createDirPath(io, "source/snap/indexes/vector-blocks");
    try tmp.dir.createDirPath(io, "source/snap/source-vectors");
    for ([_]struct { []const u8, []const u8 }{
        .{ "indexes/vector-blocks/CURRENT", "data" },
        .{ "source-vectors/CURRENT", "data" },
        .{ "catalog", "data" },
        .{ "indexes/good", "data" },
        .{ "indexes/changed", "dat4" },
        .{ "indexes/short", "dat" },
        .{ "indexes/long", "data5" },
        .{ "indexes/empty", "" },
    }) |file| {
        const key = try std.fmt.allocPrint(alloc, "backups/snap/{s}", .{file[0]});
        defer alloc.free(key);
        var stored = try remote.remote.client.putObject("bucket", key, file[1], .{});
        stored.deinit(alloc);
        const path = try std.fmt.allocPrint(alloc, "source/snap/{s}", .{file[0]});
        defer alloc.free(path);
        try tmp.dir.writeFile(io, .{ .sub_path = path, .data = file[1] });
    }

    for ([_]*backups_api.BackupLocation{ &local, &remote }, [_][]const u8{ "from-local", "from-remote" }) |location, name| {
        const staged_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ root, name });
        defer alloc.free(staged_path);
        var generation: db_mod.native_backup.LoadedManifest = .{ .alloc = alloc, .parsed = undefined };
        defer {
            for (generation.invalid_projections.items) |invalid| alloc.free(invalid.name);
            generation.invalid_projections.deinit(alloc);
        }
        var copies: ManifestCopies = .{
            .alloc = alloc,
            .io = io,
            .location = location,
            .cancellation = .none,
            .generation = &generation,
            .snapshot_path = "snap",
            .staged_path = staged_path,
            .logical_primary_root = staged_path,
            .physical_primary = true,
        };
        // Shared vector acceleration drops the snapshot prefix on install,
        // while source vectors retain their own namespace beside the primary.
        try copies.add(.{ .path = "indexes/vector-blocks/CURRENT", .install_path = "vector-blocks/CURRENT", .size_bytes = 4, .sha256 = &good, .role = .shared_acceleration, .projection_name = "" });
        try copies.add(.{ .path = "source-vectors/CURRENT", .install_path = "source-vectors/CURRENT", .size_bytes = 4, .sha256 = &good, .role = .primary, .projection_name = "" });
        try copies.add(.{ .path = "catalog", .install_path = "catalog", .size_bytes = 4, .sha256 = &good, .role = .metadata, .projection_name = "" });
        for ([_][]const u8{ "changed", "good", "short", "missing", "long", "empty" }) |projection| {
            var path: [32]u8 = undefined;
            const relative = try alloc.dupe(u8, try std.fmt.bufPrint(&path, "indexes/{s}", .{projection}));
            defer alloc.free(relative);
            try copies.add(.{ .path = relative, .install_path = relative, .size_bytes = 4, .sha256 = &good, .role = .projection, .projection_name = projection });
            try copies.flush();
        }
        const expected = [_]db_mod.native_backup.InvalidProjectionReason{ .integrity_mismatch, .integrity_mismatch, .missing_artifact, .integrity_mismatch, .integrity_mismatch };
        try std.testing.expectEqual(expected.len, generation.invalid_projections.items.len);
        for (expected, [_][]const u8{ "changed", "short", "missing", "long", "empty" }, generation.invalid_projections.items) |reason, projection, invalid| {
            try std.testing.expectEqualStrings(projection, invalid.name);
            try std.testing.expectEqual(reason, invalid.reason);
        }
        // Later members of an invalid projection are not even requested.
        try copies.add(.{ .path = "indexes/good", .install_path = "indexes/good", .size_bytes = 4, .sha256 = &good, .role = .projection, .projection_name = "missing" });
        try std.testing.expectEqual(0, copies.len);
        // Anything else that is missing or corrupt fails the restore.
        for ([_]struct { []const u8, anyerror }{
            .{ "absent", error.NativeBackupArtifactMissing },
            .{ "indexes/changed", error.NativeBackupArtifactIntegrityMismatch },
        }) |case| {
            try copies.add(.{ .path = case[0], .install_path = case[0], .size_bytes = 4, .sha256 = &good, .role = .metadata, .projection_name = "" });
            try std.testing.expectError(case[1], copies.flush());
            copies.len = 0;
            copies.memory = 0;
        }
        for ([_][]const u8{ "catalog", "indexes/good", "vector-blocks/CURRENT", "source-vectors/CURRENT" }) |relative| {
            const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ name, relative });
            defer alloc.free(path);
            var buffer: [8]u8 = undefined;
            try std.testing.expectEqualStrings("data", try tmp.dir.readFile(io, path, &buffer));
            if (@import("builtin").os.tag != .windows) {
                const stat = try tmp.dir.statFile(io, path, .{});
                try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
            }
        }

        if (location.* == .file) continue;
        // A failed request is not evidence of a corrupt artifact.
        var vtable = location.remote.client.vtable.*;
        vtable.get_object = struct {
            fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: object_storage.GetOptions) !object_storage.GetResult {
                return error.RemoteUnavailable;
            }
        }.get;
        location.remote.client.vtable = &vtable;
        try copies.add(.{ .path = "indexes/good", .install_path = "indexes/good", .size_bytes = 4, .sha256 = &good, .role = .projection, .projection_name = "good" });
        try std.testing.expectError(error.RemoteUnavailable, copies.flush());
        try std.testing.expect(!generation.projectionInvalid("good"));
    }
}

fn sha256Matches(bytes: []const u8, expected: []const u8) bool {
    if (expected.len != std.crypto.hash.sha2.Sha256.digest_length * 2) return false;
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const actual = std.fmt.bytesToHex(digest, .lower);
    return std.mem.eql(u8, &actual, expected);
}

fn applyPortableRestore(
    staged_generation: *const db_mod.generation_lifecycle.StagedGeneration,
    alloc: std.mem.Allocator,
    path: []const u8,
    group_id: u64,
    restore: RestoreSource,
    location: *backups_api.BackupLocation,
    io: std.Io,
    shard: *const backups_api.ShardSnapshot,
    manifest: *const backups_api.TableBackupManifest,
    options: RestoreOptions,
) !void {
    const embedding_source_fields = try portableEmbeddingSourceFieldsFromIndexesJson(alloc, manifest.indexes_json);
    defer freePortableEmbeddingSourceFields(alloc, embedding_source_fields);
    const context_producers = try @import("../system_catalog/index_metadata.zig").contextProducerNamesFromIndexesJson(alloc, manifest.indexes_json);
    defer {
        for (context_producers) |name| alloc.free(name);
        alloc.free(context_producers);
    }
    // Read admitted local artifacts in place. Do not create a second
    // plaintext copy alongside a protected generation.
    const direct = options.recipient_keys != null;
    const afb_path = if (direct) source: {
        if (location.* != .file) return error.InvalidStagedRestoreSource;
        try backups_api.validateArtifactRelativePath(shard.snapshot_path);
        break :source try std.fs.path.join(alloc, &.{ location.file, shard.snapshot_path });
    } else try stageRestoreFile(alloc, io, path, location, shard.snapshot_path, restore.cancellation);
    defer {
        if (!direct) {
            if (std.fs.path.dirname(afb_path)) |staging_dir| destroyPathIfExistsWithIo(io, staging_dir);
        }
        alloc.free(afb_path);
    }
    var afb_file = if (std.fs.path.isAbsolute(afb_path))
        try std.Io.Dir.openFileAbsolute(io, afb_path, .{ .follow_symlinks = false })
    else
        try std.Io.Dir.cwd().openFile(io, afb_path, .{ .follow_symlinks = false });
    defer afb_file.close(io);
    const afb_stat = try afb_file.stat(io);
    if (!backups_api.isLowerSha256Hex(shard.artifact_sha256)) return error.BackupIntegrityMissing;
    if (afb_stat.size != shard.artifact_size_bytes) return error.BackupArtifactIntegrityMismatch;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    try backups_api.hashFileContentsCancellable(io, afb_file, afb_stat, &hash, restore.cancellation);
    if (!std.mem.eql(u8, &std.fmt.bytesToHex(hash.finalResult(), .lower), shard.artifact_sha256)) return error.BackupArtifactIntegrityMismatch;

    var open_options: db_mod.OpenOptions = .{
        .identity_namespace = options.expected_identity_namespace,
        .start_index_workers = false,
        .staged_generation = staged_generation,
        .backend_runtime = restore.backend_runtime,
    };
    if (options.recipient_keys) |keys| keys.configure(&open_options, true);
    var db = try db_mod.DB.open(alloc, path, open_options);
    var db_closed = false;
    defer if (!db_closed) db.close();
    try db.importPortableRestoreFileIntoUnpublishedEmpty(alloc, io, afb_file, afb_stat.size, .{
        .identity_namespace = options.expected_identity_namespace,
        .embedding_source_fields = embedding_source_fields,
        .context_producers = context_producers,
        .cancellation = restore.cancellation,
    });
    if (!backups_api.localArtifactStatsEqual(afb_stat, try afb_file.stat(io))) return error.SourceFileChanged;
    // Go portable AFBs may contain portable logical artifacts (for example
    // embedding batches) as well as old on-disk index directories. Keep the
    // logical artifacts in the DocStore, but drop runtime index directories so
    // configured indexes are rebuilt by Zig.
    const indexes_path = try std.fmt.allocPrint(alloc, "{s}/indexes", .{path});
    defer alloc.free(indexes_path);
    db.close();
    db_closed = true;
    destroyPathIfExists(indexes_path);
    try db_mod.DB.markRestorePrimaryRestoredForPathWithIdentityWithIo(alloc, io, path, .{
        .backup_id = restore.backup_id,
        .location = restoreIdentityLocation(restore),
        .artifact_sha256 = shard.artifact_sha256,
        .native_manifest_size_bytes = shard.native_manifest_size_bytes,
        .native_manifest_sha256 = shard.native_manifest_sha256,
        .snapshot_path = shard.snapshot_path,
        .group_id = group_id,
    });
}

fn resolveRestoreShard(
    manifest: *const backups_api.TableBackupManifest,
    group_id: u64,
    requested_snapshot_path: []const u8,
) ?*const backups_api.ShardSnapshot {
    if (requested_snapshot_path.len > 0)
        return backups_api.findShardSnapshotByPath(manifest, requested_snapshot_path);
    return backups_api.findShardSnapshot(manifest, group_id);
}

fn portableEmbeddingSourceFieldsFromIndexesJson(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
) ![]portable_backup.ImportOptions.EmbeddingSourceField {
    if (indexes_json.len == 0) return &.{};
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return &.{},
    };

    var fields = std.ArrayListUnmanaged(portable_backup.ImportOptions.EmbeddingSourceField).empty;
    errdefer {
        for (fields.items) |field| {
            alloc.free(field.index_name);
            alloc.free(field.field_name);
        }
        fields.deinit(alloc);
    }
    var it = object.iterator();
    while (it.next()) |entry| {
        const cfg = switch (entry.value_ptr.*) {
            .object => |cfg| cfg,
            else => continue,
        };
        const type_value = cfg.get("type") orelse continue;
        if (type_value != .string) continue;
        if (!std.mem.eql(u8, type_value.string, "embeddings") and
            !std.mem.eql(u8, type_value.string, "dense_vector") and
            !std.mem.eql(u8, type_value.string, "sparse_vector")) continue;
        const field_value = cfg.get("field") orelse continue;
        if (field_value != .string or field_value.string.len == 0) continue;
        try fields.ensureUnusedCapacity(alloc, 1);
        const index_name = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(index_name);
        fields.appendAssumeCapacity(.{
            .index_name = index_name,
            .field_name = try alloc.dupe(u8, field_value.string),
        });
    }
    return try fields.toOwnedSlice(alloc);
}

fn freePortableEmbeddingSourceFields(
    alloc: std.mem.Allocator,
    fields: []const portable_backup.ImportOptions.EmbeddingSourceField,
) void {
    for (fields) |field| {
        alloc.free(field.index_name);
        alloc.free(field.field_name);
    }
    if (fields.len > 0) alloc.free(fields);
}

test "portable restore releases partial embedding field mappings on allocation failure" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const fields = try portableEmbeddingSourceFieldsFromIndexesJson(alloc,
                \\{"dense":{"type":"dense_vector","field":"title"},"terms":{"type":"sparse_vector","field":"body"},"ignored":{"type":"full_text","field":"text"}}
            );
            defer freePortableEmbeddingSourceFields(alloc, fields);
            try std.testing.expectEqual(2, fields.len);
            try std.testing.expectEqualStrings("dense", fields[0].index_name);
            try std.testing.expectEqualStrings("body", fields[1].field_name);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

fn stageRestoreSnapshot(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    location: *backups_api.BackupLocation,
    snapshot_path: []const u8,
    cancellation: CancellationToken,
) ![]u8 {
    const staging_root = try std.fmt.allocPrint(alloc, "{s}.restore-source", .{path});
    errdefer alloc.free(staging_root);
    destroyPathIfExistsWithIo(io, staging_root);
    errdefer destroyPathIfExistsWithIo(io, staging_root);
    try backups_api.copyDirectoryFromLocationUsingIoWithCancellation(
        alloc,
        io,
        location,
        snapshot_path,
        staging_root,
        cancellation,
    );
    return staging_root;
}

fn stageRestoreFile(
    alloc: std.mem.Allocator,
    io: std.Io,
    path: []const u8,
    location: *backups_api.BackupLocation,
    snapshot_path: []const u8,
    cancellation: CancellationToken,
) ![]u8 {
    try cancellation.check();
    const staging_path = try std.fmt.allocPrint(alloc, "{s}.restore-source/{s}", .{ path, std.fs.path.basename(snapshot_path) });
    errdefer alloc.free(staging_path);
    const staging_dir = std.fs.path.dirname(staging_path) orelse return error.InvalidBackupRequest;
    destroyPathIfExistsWithIo(io, staging_dir);
    errdefer destroyPathIfExistsWithIo(io, staging_dir);
    try fs_paths.createDirPathPortable(io, staging_dir);
    try backups_api.copyFileFromLocationUsingIoWithCancellation(alloc, io, location, snapshot_path, staging_path, cancellation);
    return staging_path;
}

test "portable restore staging honors cancellation and retries from an intact repository" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/target", .{root});
    defer alloc.free(path);
    const body = try alloc.alloc(u8, 256 * 1024 + 1);
    defer alloc.free(body);
    @memset(body, 'a');
    try tmp.dir.writeFile(io, .{ .sub_path = "data.afb", .data = body });
    var local: backups_api.BackupLocation = .{ .file = root };
    var memory = object_storage.MemoryObjectStorage.init(alloc);
    defer memory.deinit();
    var remote: backups_api.BackupLocation = .{ .remote = try backups_api.RemoteBackupStore.initWithClient(alloc, memory.client(), "bucket", "backups") };
    defer remote.deinit(alloc);
    try remote.remote.writeBytes(alloc, "data.afb", body, "application/octet-stream");

    const Admission = struct {
        dir: std.Io.Dir,
        io: std.Io,
        size: usize,
        remote: bool,

        fn check(raw: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            const stat = self.dir.statFile(self.io, "target.restore-source/data.afb", .{}) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            // Stop after the first local chunk, or once an atomic download
            // has drained and handed control back to the owner.
            if (stat.size > 0 and (if (self.remote) stat.size == self.size else stat.size < self.size))
                return error.DeadlineExceeded;
        }

        fn stopTransport(_: *const anyopaque) bool {
            return true;
        }
    };
    for ([_]*backups_api.BackupLocation{ &local, &remote }) |location| {
        const admission: Admission = .{ .dir = tmp.dir, .io = io, .size = body.len, .remote = location.* == .remote };
        const token: CancellationToken = .{ .ptr = &admission, .check_fn = Admission.check };
        if (admission.remote) {
            var interrupted = token;
            interrupted.is_cancelled_fn = Admission.stopTransport;
            try std.testing.expectError(error.Canceled, stageRestoreFile(alloc, io, path, location, "data.afb", interrupted));
            try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "target.restore-source", .{}));
        }
        try std.testing.expectError(error.DeadlineExceeded, stageRestoreFile(alloc, io, path, location, "data.afb", token));
        try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "target.restore-source", .{}));
        const staged = try stageRestoreFile(alloc, io, path, location, "data.afb", .none);
        defer alloc.free(staged);
        const copied = try std.Io.Dir.cwd().readFileAlloc(io, staged, alloc, .limited(body.len + 1));
        defer alloc.free(copied);
        try std.testing.expectEqualSlices(u8, body, copied);
        try tmp.dir.deleteTree(io, "target.restore-source");
    }
}

pub fn cleanupSnapshotsForPublishedRestore(alloc: std.mem.Allocator, io: std.Io, path: []const u8) void {
    const snapshot_dir = std.fmt.allocPrint(alloc, "{s}.snapshots", .{path}) catch return;
    defer alloc.free(snapshot_dir);
    destroyPathIfExistsWithIo(io, snapshot_dir);
}

fn ensureDirPath(path: []const u8) !void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    try fs_paths.createDirPathPortable(io_impl.io(), path);
}

fn destroyPathIfExists(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
}

fn destroyPathIfExistsWithIo(io: std.Io, path: []const u8) void {
    std.Io.Dir.cwd().deleteTree(io, path) catch {};
}

fn writeFile(path: []const u8, data: []const u8) !void {
    if (std.fs.path.dirname(path)) |dir| try ensureDirPath(dir);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    try std.Io.Dir.cwd().writeFile(io_impl.io(), .{
        .sub_path = path,
        .data = data,
    });
}

fn readFileAlloc(alloc: std.mem.Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(max_bytes));
}

test "restore binding pins the authenticated native generation manifest" {
    const artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const native_sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const shard = backups_api.ShardSnapshot{
        .group_id = 7,
        .start_key = "",
        .snapshot_path = "backup/groups/7",
        .artifact_size_bytes = 4096,
        .artifact_sha256 = artifact_sha256,
        .native_manifest_size_bytes = 512,
        .native_manifest_sha256 = native_sha256,
    };
    const exact = RestoreSource{
        .backup_id = "backup",
        .artifact_backup_id = "backup-artifacts",
        .location = "file:///tmp/backup",
        .snapshot_path = shard.snapshot_path,
        .authority = .staged_local,
        .expected_artifact_size_bytes = shard.artifact_size_bytes,
        .expected_artifact_sha256 = artifact_sha256,
        .expected_native_manifest_size_bytes = shard.native_manifest_size_bytes,
        .expected_native_manifest_sha256 = native_sha256,
    };
    try validateExpectedArtifactBinding(exact, &shard);

    var changed_inner_manifest = exact;
    changed_inner_manifest.expected_native_manifest_sha256 = artifact_sha256;
    try std.testing.expectError(
        error.RestoreArtifactIdentityMismatch,
        validateExpectedArtifactBinding(changed_inner_manifest, &shard),
    );
}

test "historical native restore rekeys a donor with the same group labels without relaxing live transfer" {
    const directory_key = @import("../common/directory_key.zig");
    const native = db_mod.native_backup;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const keyring_path = try tmp.dir.realPathFileAlloc(io, "keys.json", alloc);
    defer alloc.free(keyring_path);
    var ring = @import("../common/secret_keyring.zig").Keyring{ .alloc = alloc, .io = io, .path = keyring_path };
    const keys = RestoreRecipientKeys{
        .primary = .{ .io = io, .provider = ring.provider(), .owner = "recipient-primary" },
        .change_journal = .{ .io = io, .provider = ring.provider(), .owner = "recipient-journal" },
        .frozen = .{ .io = io, .provider = ring.provider(), .owner = "recipient-frozen" },
    };
    const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const donor = try std.fs.path.join(alloc, &.{ root, "db" });
    defer alloc.free(donor);
    {
        var opts: db_mod.OpenOptions = .{ .start_index_workers = false, .start_optional_runtimes = false };
        keys.configure(&opts, true);
        var db = try db_mod.DB.open(alloc, donor, opts);
        defer db.close();
        try db.batch(.{ .writes = &.{.{ .key = "invoice", .value = "{\"amount\":42}" }} });
        _ = try db.snapshotNative("retained");
    }
    const snapshot = "db.snapshots/retained";
    const raw = try tmp.dir.readFileAlloc(io, snapshot ++ "/" ++ native.manifest_file_name, alloc, .limited(native.max_manifest_bytes));
    defer alloc.free(raw);
    var generation = try native.parseManifestBytes(alloc, raw);
    defer generation.deinit();
    const path = try std.fs.path.join(alloc, &.{ root, "recipient" });
    defer alloc.free(path);
    var transition = try db_mod.generation_lifecycle.beginProcessExclusiveWithRuntime(path, null);
    defer transition.deinit();
    var stage = try transition.beginStaging();
    defer stage.deinit();
    const source = try tmp.dir.openDir(io, snapshot ++ "/primary-lsm", .{ .iterate = true });
    defer source.close(io);
    const output = try std.Io.Dir.cwd().openDir(io, stage.path(), .{ .iterate = true });
    defer output.close(io);
    try std.testing.expectError(error.LsmSplitRequiresDistinctStore, native.writeUnpublishedManagedPrimary(alloc, io, source, keys.primary, output, keys.primary, .none));
    _ = try rewriteRestorePrimary(alloc, io, root, snapshot, stage.path(), generation.value(), &keys, .none);
    const old = try source.readFileAlloc(io, directory_key.basename, alloc, .limited(directory_key.max_envelope_bytes));
    defer alloc.free(old);
    const fresh = try output.readFileAlloc(io, directory_key.basename, alloc, .limited(directory_key.max_envelope_bytes));
    defer alloc.free(fresh);
    var previous = try directory_key.open(alloc, keys.primary, old);
    defer previous.deinit();
    var installed = try directory_key.open(alloc, keys.primary, fresh);
    defer installed.deinit();
    try std.testing.expect(!std.mem.eql(u8, &previous.store_id, &installed.store_id));
    try std.testing.expect(!std.crypto.timing_safe.eql([32]u8, previous.key, installed.key));
    const journal = try output.readFileAlloc(io, "change_journal/" ++ directory_key.basename, alloc, .limited(directory_key.max_envelope_bytes));
    defer alloc.free(journal);
    var local = try directory_key.open(alloc, keys.change_journal, journal);
    defer local.deinit();
}

test "prepared portable restore repair binds the recipient even on an unpublished sibling path" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const keyring_path = try tmp.dir.realPathFileAlloc(io, "keys.json", alloc);
    defer alloc.free(keyring_path);
    var ring = @import("../common/secret_keyring.zig").Keyring{ .alloc = alloc, .io = io, .path = keyring_path };
    const keys = RestoreRecipientKeys{
        .primary = .{ .io = io, .provider = ring.provider(), .owner = "recipient-primary" },
        .change_journal = .{ .io = io, .provider = ring.provider(), .owner = "recipient-journal" },
        .frozen = .{ .io = io, .provider = ring.provider(), .owner = "recipient-frozen" },
    };
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/table-db", .{tmp.sub_path});
    defer alloc.free(path);
    var transition = try db_mod.generation_lifecycle.beginProcessExclusiveWithRuntime(path, null);
    defer transition.deinit();
    var prepared = PreparedRestore{ ._generation = try transition.beginStaging(), .recipient_keys = &keys };
    defer prepared.deinit();
    const restore = RestoreSource{
        .backup_id = "backup",
        .artifact_backup_id = "artifact",
        .location = "file:///unused",
        .snapshot_path = "unused",
        .authority = .staged_local,
        .expected_artifact_size_bytes = 0,
        .expected_artifact_sha256 = "",
    };
    {
        var options: db_mod.OpenOptions = .{ .staged_generation = prepared.stagedGeneration(), .start_index_workers = false, .start_optional_runtimes = false };
        keys.configure(&options, true);
        var candidate = try db_mod.DB.open(alloc, prepared.path(), options);
        defer candidate.close();
    }
    const repair = try preparedRestoreOpenOptionsForRepair(&prepared, restore, .{});
    try std.testing.expect(!repair.primary_backend.lsm.backend.create_if_missing);
    try std.testing.expectEqualStrings(keys.change_journal.owner, repair.change_journal_directory_key.?.owner);
    try std.testing.expectEqualStrings(keys.frozen.owner, repair.frozen_directory_key.?.owner);
    var wrong = repair;
    wrong.primary_backend.lsm.directory_key.?.owner = "donor-primary";
    try std.testing.expectError(error.CorruptInput, db_mod.DB.open(alloc, prepared.path(), wrong));
    var reopened = try db_mod.DB.open(alloc, prepared.path(), repair);
    defer reopened.close();
}

test "prepared native restore repair reuses target backend admission" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/prepared-native-restore-plan", .{tmp.sub_path});
    defer alloc.free(path);
    defer destroyPathIfExists(path);

    const ConfiguratorContext = struct {
        expected_path: []const u8,
        calls: usize = 0,

        fn configure(ptr: *anyopaque, configured_path: []const u8, opaque_options: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const opts: *db_mod.OpenOptions = @ptrCast(@alignCast(opaque_options));
            if (!std.mem.eql(u8, configured_path, self.expected_path)) return error.UnexpectedConfiguredPath;
            self.calls += 1;
            opts.start_index_workers = false;
            opts.start_optional_runtimes = false;
            opts.ttl_cleanup = .{ .enabled = false };
        }
    };
    var context = ConfiguratorContext{ .expected_path = path };
    var runtime = try db_mod.background_runtime.BackendRuntimeHandle.init(alloc, .{ .backend = .io_threaded });
    defer runtime.deinit();
    runtime.ptr().db_open_configurator = .{
        .ptr = &context,
        .configure_fn = ConfiguratorContext.configure,
    };
    const native_plan = try db_mod.DB.resolveNativeRestoreOpenPlan(path, .{ .backend_runtime = runtime.ptr() });
    try std.testing.expectEqual(@as(usize, 1), context.calls);

    var transition = try db_mod.generation_lifecycle.beginProcessExclusiveWithRuntime(path, runtime.ptr());
    defer transition.deinit();
    var prepared = PreparedRestore{
        ._generation = try transition.beginStaging(),
        ._native_open_plan = native_plan,
    };
    defer prepared.deinit();
    const restore = RestoreSource{
        .backup_id = "backup",
        .artifact_backup_id = "artifact",
        .location = "file:///unused",
        .snapshot_path = "unused",
        .authority = .staged_local,
        .expected_artifact_size_bytes = 0,
        .expected_artifact_sha256 = "",
        .backend_runtime = runtime.ptr(),
    };
    const repair_options = try preparedRestoreOpenOptionsForRepair(&prepared, restore, .{});
    try std.testing.expectEqual(prepared.stagedGeneration(), repair_options.staged_generation.?);
    var db = try db_mod.DB.open(alloc, prepared.path(), repair_options);
    defer db.close();
    try std.testing.expectEqual(@as(usize, 1), context.calls);
}

fn reconcileDbIndexes(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    indexes_json: []const u8,
) !usize {
    const removed = try removeMissingIndexes(alloc, db, indexes_json);
    const added = try ensureIndexes(alloc, db, indexes_json);
    if (added > 0 or removed > 0) {
        try db.core.index_manager.syncAll(false);
    }
    return added + removed;
}

fn removeMissingIndexes(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !usize {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    const current = try db.listIndexes(alloc);
    defer db_mod.types.freeIndexConfigs(alloc, current);

    var removed: usize = 0;
    for (current) |cfg| {
        if (object.contains(cfg.name)) continue;
        if (try db.deleteIndex(cfg.name)) removed += 1;
    }
    return removed;
}

fn ensureIndexes(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !usize {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    var added: usize = 0;
    var it = object.iterator();
    while (it.next()) |entry| {
        const kind = try parseIndexKind(entry.value_ptr.*);
        switch (kind) {
            .full_text => {
                if (db.core.index_manager.textIndex(entry.key_ptr.*) != null) continue;
            },
            .dense_vector => {
                if (db.core.index_manager.denseIndex(entry.key_ptr.*) != null) continue;
            },
            .sparse_vector => {
                if (db.core.index_manager.sparseIndex(entry.key_ptr.*) != null) continue;
            },
            .graph => {
                if (db.core.index_manager.graphIndex(entry.key_ptr.*) != null) continue;
            },
            .algebraic => {
                if (db.core.index_manager.algebraicIndex(entry.key_ptr.*) != null) continue;
            },
        }

        const config_json = extractIndexConfigJson(alloc, entry.key_ptr.*, entry.value_ptr.*) catch |err| {
            std.log.warn("restore skipped index config index={s} err={}", .{ entry.key_ptr.*, err });
            continue;
        };
        defer alloc.free(config_json);
        db.addIndex(.{
            .name = entry.key_ptr.*,
            .kind = kind,
            .config_json = config_json,
        }) catch |err| {
            _ = db.deleteIndex(entry.key_ptr.*) catch false;
            std.log.warn("restore skipped index create index={s} err={}", .{ entry.key_ptr.*, err });
            continue;
        };
        added += 1;
    }
    return added;
}

fn parseIndexKind(value: std.json.Value) !db_mod.types.IndexKind {
    if (value != .object) return .full_text;
    const type_value = value.object.get("type") orelse return .full_text;
    if (type_value != .string) return error.InvalidCreateTableRequest;
    if (std.mem.eql(u8, type_value.string, "full_text")) return .full_text;
    if (std.mem.eql(u8, type_value.string, "graph")) return .graph;
    if (std.mem.eql(u8, type_value.string, "algebraic")) return .algebraic;
    if (std.mem.eql(u8, type_value.string, "embeddings")) {
        const sparse = if (value.object.get("sparse")) |sparse_value| switch (sparse_value) {
            .bool => sparse_value.bool,
            else => return error.InvalidCreateTableRequest,
        } else false;
        return if (sparse) .sparse_vector else .dense_vector;
    }
    return error.UnsupportedCreateTableRequest;
}

fn extractIndexConfigJson(alloc: std.mem.Allocator, index_name: []const u8, value: std.json.Value) ![]u8 {
    const managed_embedder = @import("../inference/managed_embedder.zig");
    if (value != .object) return try alloc.dupe(u8, "{}");
    switch (try parseIndexKind(value)) {
        .dense_vector, .sparse_vector => return try managed_embedder.translateEmbeddingsIndexConfigJson(alloc, index_name, value),
        else => {},
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (std.mem.eql(u8, entry.key_ptr.*, "type") or
            std.mem.eql(u8, entry.key_ptr.*, "name") or
            std.mem.eql(u8, entry.key_ptr.*, "description") or
            std.mem.eql(u8, entry.key_ptr.*, "version") or
            std.mem.eql(u8, entry.key_ptr.*, "enrichments"))
        {
            continue;
        }
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const escaped = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(escaped);
    try out.appendSlice(alloc, escaped);
}

const fixture_owner = @This();
pub const test_support = if (@import("builtin").is_test) struct {
    pub const writeFile = fixture_owner.writeFile;
} else struct {};
