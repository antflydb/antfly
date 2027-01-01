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

//! Private owner controls for the shared restore job. Materialization is local
//! and disposable; every target mutation goes through the normal Raft batcher.
const std = @import("std");
const db = @import("antfly_local_sources").storage_db_mod;
const staging = @import("antfly_local_sources").storage_db_restore_staging;
const metadata_staging = @import("../metadata/restore_staging.zig");
const generation = @import("antfly_local_sources").storage_db_generation_lifecycle;
const backups = @import("../api/backups.zig");
const operation = @import("antfly_local_sources").api_operation;
const native_backup = @import("antfly_local_sources").storage_db_native_backup;
var test_fail_after_source_stage_rename = false;
var test_fail_after_source_publication = false;

pub const Source = @import("../api/restore_owner_contract.zig").Source;
pub const Request = @import("../api/restore_owner_contract.zig").Request;
pub const Response = @import("../api/restore_owner_contract.zig").Response;
pub const Proposer = struct {
    ptr: *anyopaque,
    propose: *const fn (*anyopaque, db.types.BatchRequest, operation.RequestContext) anyerror!void,
};
pub const Environment = struct {
    io: std.Io,
    runtime: *db.background_runtime.BackendRuntime,
    location_options: backups.OpenOptions,
    /// Exact owner-derived path; never accepted from the request body.
    cache_path: []const u8,
    source_byte_budget: usize = @import("../api/restore_materialization.zig").chunk_bytes,
    proposer: Proposer,
    /// The target stays at its current address until it is closed. A hidden
    /// restore owner never starts the workers that set `stable_address`, so
    /// its caller must say so for the decoder to be kept between pages.
    target_at_final_address: bool = false,

    fn sourceLocation(self: Environment) SourceLocation {
        return .{ .io = self.io, .runtime = self.runtime, .cache_path = self.cache_path };
    }
};

const SourceLocation = struct {
    io: std.Io,
    runtime: *db.background_runtime.BackendRuntime,
    cache_path: []const u8,
};

pub fn sourceCachePath(alloc: std.mem.Allocator, target: *db.DB, scope: staging.Scope) ![]u8 {
    return std.fmt.allocPrint(alloc, "{s}.restore-source-{s}", .{ target.core.path, std.fmt.bytesToHex(scope.digest(), .lower) });
}

fn snapshotRecord(source: Source) backups.ShardSnapshot {
    return .{
        .group_id = source.artifact.source_namespace.shard_id,
        .range_id = source.artifact.source_namespace.range_id,
        .start_key = "",
        .snapshot_path = source.artifact.snapshot_path,
        .artifact_size_bytes = source.artifact.artifact_size_bytes,
        .artifact_sha256 = "", // Caller owns the hexadecimal digest bytes.
        .native_manifest_size_bytes = source.artifact.native_manifest_size_bytes,
        .native_manifest_sha256 = source.artifact.native_manifest_sha256,
    };
}

const DecoderProtection = ?@import("antfly_local_sources").common_directory_key.Managed;

fn restoreSpoolKey(target: *db.DB, scope: staging.Scope, owner: *[64]u8) DecoderProtection {
    const mounted = target.core.primary_store_owner.storageMount().directoryKeyForRead() orelse return null;
    owner.* = @import("../api/restore_spool.zig").ownerForScope(scope.digest(), mounted.owner);
    return .{
        .io = mounted.io,
        .provider = mounted.provider,
        .owner = owner,
        .wal_cipher = mounted.wal_cipher,
        .required_wal_cipher = mounted.required_wal_cipher,
    };
}

fn restoreFilePresent(alloc: std.mem.Allocator, io: std.Io, path: []const u8, name: []const u8) !bool {
    const file = try std.fs.path.join(alloc, &.{ path, name });
    defer alloc.free(file);
    _ = std.Io.Dir.cwd().statFile(io, file, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

// A decoder reads a verified primary cut. It never owns the live journal.
fn transportedDecoderOptions(env: Environment, scope: staging.Scope) db.OpenOptions {
    var opts = db.OpenOptions.inspectTransportedPrimary();
    opts.backend_runtime = env.runtime;
    opts.identity_namespace = scope.source_namespace;
    opts.prefer_existing_identity_namespace = false;
    return opts;
}

fn openSourceDecoder(alloc: std.mem.Allocator, env: Environment, target: *db.DB, input: Request, protection: DecoderProtection, path: []const u8, directory_owner: *?[]u8) !db.DB {
    const work_root = try std.fmt.allocPrint(alloc, "{s}.materializing", .{env.cache_path});
    defer alloc.free(work_root);
    const materialization = @import("../api/restore_materialization.zig");
    var artifact = input.source.?.artifact;
    const legacy_pin = if (artifact.format == .native and artifact.native_manifest_size_bytes == 0)
        try materialization.readLocalNativePin(alloc, env.io, work_root, input.scope, protection)
    else
        null;
    if (legacy_pin) |*pin| {
        artifact = pin.apply(artifact);
    } else if (artifact.format == .native and artifact.native_manifest_size_bytes == 0 and
        try restoreFilePresent(alloc, env.io, path, materialization.retained_native_manifest))
    {
        return error.InvalidRestoreSourceCheckpoint;
    }
    var manifest = try materialization.loadRetainedNativeManifest(alloc, env.io, path, work_root, artifact);
    defer if (manifest) |*value| value.deinit();
    directory_owner.* = if (manifest) |*value|
        try materialization.nativeDirectoryOwner(alloc, env.io, path, value.value())
    else
        null;
    errdefer if (directory_owner.*) |owner| {
        alloc.free(owner);
        directory_owner.* = null;
    };
    var opts = transportedDecoderOptions(env, input.scope);
    opts.resource_manager = target.core.index_manager.resource_manager;
    const archived_primary = directory_owner.* != null;
    const vector_spool = @import("../api/restore_vector_spool.zig");
    const physical = if (manifest) |*loaded| protection != null and vector_spool.plaintextPrimary(loaded.value()) else false;
    // Portable and logical decoders inherit the target's protection even
    // when the retained tree lacks its envelope. Never infer plaintext
    // permission from the absence of an on-disk key.
    if (!archived_primary and !physical) {
        if (protection) |key| {
            directory_owner.* = try alloc.dupe(u8, key.owner);
            opts.primary_backend.lsm.directory_key = key;
            opts.primary_backend.lsm.directory_key.?.owner = directory_owner.*.?;
        } else if (try restoreFilePresent(alloc, env.io, path, @import("antfly_local_sources").common_directory_key.basename)) return error.LsmDirectoryKeyRequired;
    } else if (directory_owner.*) |owner| {
        // Reuse the provider selected for this decoder's spools, even if a
        // concurrent rewrap changes the mount. Only the archive supplies the
        // verified read owner. The target's write policy stays local.
        const key = protection orelse return error.NativeBackupRestoreKeyringUnavailable;
        opts.primary_backend.lsm.directory_key = .{ .io = key.io, .provider = key.provider, .owner = owner };
    }
    const vectors = if (physical or try restoreFilePresent(alloc, env.io, path, vector_spool.basename ++ "/" ++ vector_spool.marker_name))
        try vector_spool.View.open(alloc, env.io, path, null, &manifest, input.scope, protection orelse return error.LsmDirectoryKeyRequired)
    else
        null;
    defer if (vectors) |view| view.release();
    if (vectors) |view| {
        opts.restore_source_vector_storage = view.storage();
        // Keep the filesystem generation lease across all imported pages.
        // Only reads of the immutable primary are routed through the spool.
        if (physical) opts.storage = view.storage();
    }
    return db.DB.open(alloc, path, opts) catch |err| {
        if (archived_primary and err == error.Unavailable) return error.NativeBackupRestoreKeyringUnavailable;
        return err;
    };
}

/// A released scope marker authenticates no storage policy. A protected
/// target may restart an unfinished download from its pinned source, but
/// must not adopt a marked plaintext tree. The normal decoder open still
/// authenticates the envelope and its exact owner before importing rows.
fn requireDecoderEnrollment(io: std.Io, protection: DecoderProtection, path: []const u8) !void {
    if (protection == null) return;
    if (!try @import("replica_protection.zig").TablePath.coldRestoreDirectoryPresent(io, path, true))
        return error.InvalidRestoreSourceCheckpoint;
}

/// A page can pass the initial status check before a different voter
/// finishes this job. Recheck under the source generation lock before a
/// delayed page can recreate a decoder or tail spool after retirement.
fn requireActiveSource(alloc: std.mem.Allocator, target: *db.DB, scope: staging.Scope) !void {
    var progress = (try target.restoreStagingStatus(alloc)) orelse return error.RestoreStagingScopeChanged;
    defer progress.deinit();
    if (progress.value.phase == .published or progress.value.phase == .canceled or
        !std.mem.eql(u8, &progress.value.scope.digest(), &scope.digest())) return error.RestoreStagingScopeChanged;
}

/// Build a source decoder once per scope, using the existing generation
/// staging/publish protocol. Replays open the same immutable decoder; they do
/// not download or hash the corpus for each 128-row import page.
fn ensureSource(alloc: std.mem.Allocator, env: Environment, target: *db.DB, input: Request, protection: DecoderProtection, owner_range: db.types.ByteRange, context: operation.RequestContext, source_next_offset: *u64, program: ?*const @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet) !bool {
    const source = input.source.?;
    source_next_offset.* = if (source.peer_descriptor) |descriptor| descriptor.total_bytes else 0;
    const marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.scope", .{env.cache_path});
    defer alloc.free(marker);
    var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(env.cache_path, env.runtime, env.io);
    defer transition.deinit();
    try requireActiveSource(alloc, target, input.scope);
    const existing = native_backup.readFileAlloc(alloc, env.io, marker, 64) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    if (existing) |bytes| {
        defer alloc.free(bytes);
        if (!std.mem.eql(u8, bytes, &input.scope.digest())) return error.RestoreStagingScopeChanged;
        try requireDecoderEnrollment(env.io, protection, env.cache_path);
        // A previous receipt may have failed after rename. Reconcile the
        // publisher's durable marker before treating the decoder as available.
        try transition.completeDurableAdoption();
        return true;
    }
    try context.ensureActive();
    const materialization = @import("../api/restore_materialization.zig");
    const durable_stage = try materialization.stagePath(alloc, env.cache_path, input.scope);
    defer alloc.free(durable_stage);
    const completed_work = try std.fmt.allocPrint(alloc, "{s}.materializing", .{env.cache_path});
    defer alloc.free(completed_work);
    const completed_files = try std.fmt.allocPrint(alloc, "{s}/files", .{completed_work});
    defer alloc.free(completed_files);
    const staged = try materialization.hasScope(alloc, env.io, durable_stage, input.scope);
    if (staged or try materialization.hasScope(alloc, env.io, completed_files, input.scope)) {
        try requireDecoderEnrollment(env.io, protection, if (staged) durable_stage else completed_files);
        try materialization.installDurableTree(alloc, env.io, completed_work, durable_stage, input.scope);
        var candidate = try transition.adoptDurableStaging(durable_stage);
        defer candidate.deinit();
        if (@import("builtin").is_test and test_fail_after_source_publication) {
            test_fail_after_source_publication = false;
            _ = try candidate.publishPrepared();
            candidate.abandonForCrashForTest();
            return error.InjectedSourcePublicationFailure;
        }
        if (try candidate.publish() != .durable) return error.RestoreSourceDurabilityUncertain;
        return true;
    }
    var options = env.location_options;
    options.connection = if (source.connection.len == 0) null else source.connection;
    options.required_capability = "restore.read";
    var optional_location = if (source.peer_descriptor == null) try backups.openBackupLocationWithOptions(alloc, source.location, options) else null;
    defer if (optional_location) |*location| location.deinit(alloc);
    if (source.artifact.format == .portable and (source.artifact.cohort_seal != null or source.artifact.rewrite != null or source.artifact.repository_schema_digest != null)) {
        const work_path = try std.fmt.allocPrint(alloc, "{s}.materializing", .{env.cache_path});
        defer alloc.free(work_path);
        const complete = if (source.peer_descriptor != null) peer: {
            const result = try @import("../api/restore_peer_materialization.zig").step(alloc, env.io, source, input.scope, owner_range, work_path, input.source_chunk, protection, context.cancellation, env.source_byte_budget);
            source_next_offset.* = result.next_offset;
            break :peer result.complete;
        } else try materialization.stepPortableWithBudget(alloc, env.io, &optional_location.?, source.artifact, input.scope, owner_range, work_path, protection, context.cancellation, env.source_byte_budget);
        if (!complete) return false;
        const files = try std.fmt.allocPrint(alloc, "{s}/files", .{work_path});
        defer alloc.free(files);
        var directory_owner: ?[]u8 = null;
        defer if (directory_owner) |owner| alloc.free(owner);
        var decoder = try openSourceDecoder(alloc, env, target, input, protection, files, &directory_owner);
        {
            defer decoder.close();
            try requireRepositorySchema(alloc, &decoder, source.artifact);
            if (program) |compiled| {
                try decoder.requireRewriteSourceManifest(alloc, compiled, context.cancellation);
            }
        }
        const portable_marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.scope", .{files});
        defer alloc.free(portable_marker);
        _ = try native_backup.writeFileDurable(env.io, portable_marker, &input.scope.digest());
        try @import("antfly_runtime_fs").fs_paths.syncDirPortable(env.io, files);
        try context.ensureActive();
        try materialization.installDurableTree(alloc, env.io, work_path, durable_stage, input.scope);
        if (@import("builtin").is_test and test_fail_after_source_stage_rename) {
            test_fail_after_source_stage_rename = false;
            return error.InjectedSourceStageRenameFailure;
        }
        var candidate = try transition.adoptDurableStaging(durable_stage);
        defer candidate.deinit();
        if (try candidate.publish() != .durable) return error.RestoreSourceDurabilityUncertain;
        return true;
    }
    const location = &optional_location.?;
    const legacy_pin = pin: {
        if (source.artifact.format != .native or source.artifact.native_manifest_size_bytes != 0 or
            std.mem.allEqual(u8, &input.scope.source_descriptor_digest, 0)) break :pin null;
        const key = protection orelse break :pin null;
        const digest = std.fmt.bytesToHex(source.artifact.artifact_sha256, .lower);
        var shard = snapshotRecord(source);
        shard.artifact_sha256 = &digest;
        break :pin try materialization.pinLegacyNativeForOwner(alloc, env.io, location, &shard, source.artifact, completed_work, input.scope, key, context.cancellation);
    };
    if (source.artifact.format == .native and (source.artifact.native_manifest_size_bytes != 0 or legacy_pin != null)) {
        const work_path = completed_work;
        const pin = if (legacy_pin) |*verified| verified else null;
        {
            var manifest = try materialization.stepWithBudget(alloc, env.io, location, source.artifact, pin, input.scope, work_path, protection, context.cancellation, env.source_byte_budget);
            if (manifest == null) return false;
            // A logical vector view can take ownership. A physical decoder
            // reopens its verified copy and needs no simultaneous parse.
            defer if (manifest) |*loaded| loaded.deinit();
            if (native_backup.isLogical(manifest.?.value())) {
                const selected = if (pin) |verified| verified.apply(source.artifact) else source.artifact;
                return materializePinnedNativeLogical(alloc, env, &transition, input, selected, location, owner_range, work_path, protection, &manifest, context);
            }
        }
        const files = try std.fmt.allocPrint(alloc, "{s}/files", .{work_path});
        defer alloc.free(files);
        if (!try materialization.hasScope(alloc, env.io, files, input.scope)) {
            var directory_owner: ?[]u8 = null;
            defer if (directory_owner) |owner| alloc.free(owner);
            var decoder = try openSourceDecoder(alloc, env, target, input, protection, files, &directory_owner);
            {
                defer decoder.close();
                try requireRepositorySchema(alloc, &decoder, source.artifact);
            }
            const candidate_marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.scope", .{files});
            defer alloc.free(candidate_marker);
            _ = try native_backup.writeFileDurable(env.io, candidate_marker, &input.scope.digest());
            try @import("antfly_runtime_fs").fs_paths.syncDirPortable(env.io, files);
        }
        try context.ensureActive();
        try materialization.installDurableTree(alloc, env.io, work_path, durable_stage, input.scope);
        if (@import("builtin").is_test and test_fail_after_source_stage_rename) {
            test_fail_after_source_stage_rename = false;
            return error.InjectedSourceStageRenameFailure;
        }
        var candidate = try transition.adoptDurableStaging(durable_stage);
        defer candidate.deinit();
        if (try candidate.publish() != .durable) return error.RestoreSourceDurabilityUncertain;
        return true;
    }
    if (source.artifact.format == .portable) {
        if (protection) |key| {
            try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(env.io, completed_work);
            var spool = try @import("../api/restore_spool.zig").Spool.open(alloc, env.io, completed_work, source.artifact.artifact_size_bytes, key);
            defer spool.deinit();
            if (!try materialization.stepPortableDownload(alloc, env.io, location, source.artifact, input.scope, completed_work, &spool, context.cancellation, env.source_byte_budget)) return false;
            var reader = spool.reader();
            try publishSinglePassDecoder(alloc, env, &transition, input.scope, key, .{
                .format = .portable,
                .source_path = "",
                .portable_reader = &reader,
                .expected_namespace = input.scope.source_namespace,
                .owner_range = owner_range,
                .cancellation = context.cancellation,
            }, null, context);
            return true;
        }
    }
    const artifact_path = try std.fmt.allocPrint(alloc, "{s}.artifact", .{env.cache_path});
    defer alloc.free(artifact_path);
    var artifact_transition = try generation.beginProcessExclusiveWithRuntimeAndIo(artifact_path, env.runtime, env.io);
    defer artifact_transition.deinit();
    if (source.artifact.format == .native) {
        if (protection) |key| {
            if (try materializeProtectedNativeLogical(alloc, env, &transition, &artifact_transition, input, location, owner_range, key, context))
                return true;
        }
    }
    var artifact = try artifact_transition.beginStaging();
    defer artifact.deinit();
    // A generation is always a directory. Portable artifacts are files inside
    // it, not replacements for its root (which would fail with IsDir forever).
    const portable_path = if (source.artifact.format == .portable) try std.fmt.allocPrint(alloc, "{s}/source.afb", .{artifact.path()}) else null;
    defer if (portable_path) |path| alloc.free(path);
    const source_path = portable_path orelse artifact.path();
    const digest_hex = std.fmt.bytesToHex(source.artifact.artifact_sha256, .lower);
    switch (source.artifact.format) {
        .native => try backups.copyDirectoryFromLocationUsingIoWithCancellation(alloc, env.io, location, source.artifact.snapshot_path, artifact.path(), context.cancellation),
        .portable => try backups.copyFileFromLocationVerifiedUsingIo(alloc, env.io, location, source.artifact.snapshot_path, source_path, source.artifact.artifact_size_bytes, &digest_hex, context.cancellation),
    }
    var shard = snapshotRecord(source);
    shard.artifact_sha256 = &digest_hex;
    // Portable copy already verifies the immutable full-file digest while
    // streaming. Native directories require the separate tree inventory.
    if (source.artifact.format == .native) try backups.verifyShardArtifactIntegrityWithCancellation(alloc, env.io, .native, source_path, &shard, context.cancellation);
    if (source.artifact.cohort_seal) |seal| {
        if (source.artifact.format == .native) _ = try @import("antfly_local_sources").storage_db_native_backup_seal.exportedBytes(alloc, env.io, artifact.path(), seal);
    }
    const decoder_protection = if (source.artifact.format == .native) protected: {
        const key = protection orelse break :protected null;
        // Unmanifested native snapshots import a logical store. Their
        // decoder starts in an empty generation suitable for enrollment.
        if (try restoreFilePresent(alloc, env.io, source_path, native_backup.manifest_file_name)) break :protected null;
        break :protected key;
    } else null;
    try publishSinglePassDecoder(alloc, env, &transition, input.scope, decoder_protection, .{
        .format = switch (source.artifact.format) {
            .native => .native,
            .portable => .portable,
        },
        .source_path = source_path,
        .expected_namespace = input.scope.source_namespace,
        .owner_range = owner_range,
        .cohort_seal = source.artifact.cohort_seal,
        .cancellation = context.cancellation,
    }, null, context);
    return true;
}

fn materializePinnedNativeLogical(alloc: std.mem.Allocator, env: Environment, transition: *generation.ExclusiveTransition, input: Request, artifact: metadata_staging.SourceArtifact, location: *backups.BackupLocation, owner_range: db.types.ByteRange, root: []const u8, protection: ?@import("antfly_local_sources").common_directory_key.Managed, loaded: *?native_backup.LoadedManifest, context: operation.RequestContext) !bool {
    const manifest = loaded.*.?.value();
    const logical = @import("../api/restore_native_logical.zig");
    const store_artifact = logical.findArtifact(manifest, "store.bin") orelse return error.InvalidNativeBackupManifest;
    var store = (try logical.stepPinnedPart(alloc, env.io, location, artifact.snapshot_path, store_artifact, input.scope, root, protection, context.cancellation, env.source_byte_budget)) orelse return false;
    defer store.deinit();
    var journal = if (logical.findArtifact(manifest, "change-journal.bin")) |journal_artifact|
        (try logical.stepPinnedPart(alloc, env.io, location, artifact.snapshot_path, journal_artifact, input.scope, root, protection, context.cancellation, env.source_byte_budget)) orelse return false
    else
        null;
    defer if (journal) |*part| part.deinit();

    const seal = @import("antfly_local_sources").storage_db_native_backup_seal;
    const receipt = if (artifact.cohort_seal != null) bytes: {
        const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ artifact.snapshot_path, seal.export_receipt_name });
        defer alloc.free(path);
        break :bytes try backups.readFileFromLocationUsingIoLimited(alloc, env.io, location, path, seal.max_export_receipt_bytes);
    } else null;
    defer if (receipt) |bytes| alloc.free(bytes);
    const vector_tree = if (native_backup.hasSourceVectors(manifest))
        try std.fs.path.join(alloc, &.{ root, "files", @import("../api/restore_vector_spool.zig").basename })
    else
        null;
    defer if (vector_tree) |path| alloc.free(path);
    var store_reader = store.reader();
    var journal_reader = if (journal) |*part| part.reader() else null;
    try publishSinglePassDecoder(alloc, env, transition, input.scope, protection, .{
        .format = .native,
        .source_path = "",
        .native_logical = .{
            .store = &store_reader,
            .journal = if (journal_reader) |*reader| reader else null,
            .cohort_receipt = receipt,
            .repository_schema_digest = artifact.repository_schema_digest,
        },
        .expected_namespace = input.scope.source_namespace,
        .owner_range = owner_range,
        .cohort_seal = artifact.cohort_seal,
        .cancellation = context.cancellation,
    }, .{ .pinned = .{ .loaded = loaded, .root = root, .artifact = artifact }, .vector_tree = vector_tree }, context);
    return true;
}

fn materializeProtectedNativeLogical(alloc: std.mem.Allocator, env: Environment, transition: *generation.ExclusiveTransition, artifact_transition: *generation.ExclusiveTransition, input: Request, location: *backups.BackupLocation, owner_range: db.types.ByteRange, key: @import("antfly_local_sources").common_directory_key.Managed, context: operation.RequestContext) !bool {
    const local = @import("antfly_local_sources");
    var scratch = try artifact_transition.beginStaging();
    defer scratch.deinit();
    const tail = try alloc.create([@import("../api/restore_spool.zig").block_bytes]u8);
    defer alloc.destroy(tail);
    const source = input.source.?;
    const vector_spool = @import("../api/restore_vector_spool.zig");
    const vector_root = try std.fs.path.join(alloc, &.{ scratch.path(), vector_spool.basename });
    defer alloc.free(vector_root);
    var inputs: @import("../api/restore_native_logical.zig").Inputs = .{
        .alloc = alloc,
        .io = env.io,
        .path = scratch.path(),
        .key = key,
        .tail = tail,
        .capture_receipt = source.artifact.cohort_seal != null,
        .vectors = .{ .alloc = alloc, .io = env.io, .root = vector_root, .scope = input.scope, .key = key },
    };
    defer inputs.deinit();
    const digest = std.fmt.bytesToHex(source.artifact.artifact_sha256, .lower);
    var shard = snapshotRecord(source);
    shard.artifact_sha256 = &digest;
    try local.api_local_backups.verifyNativeTreeStreaming(alloc, env.io, location, &shard, inputs.sink(), context.cancellation);
    if (inputs.has_native_manifest) return false;
    const vectors = try inputs.finishVectors();
    var store = if (inputs.store) |*part| try part.reader() else return error.BackupArtifactMissing;
    var journal = if (inputs.journal) |*part| try part.reader() else null;
    try publishSinglePassDecoder(alloc, env, transition, input.scope, key, .{
        .format = .native,
        .source_path = "",
        .native_logical = .{
            .store = &store,
            .journal = if (journal) |*reader| reader else null,
            .descriptor = inputs.descriptor.data(),
            .cohort_receipt = inputs.cohort_receipt.data(),
            .repository_schema_digest = source.artifact.repository_schema_digest,
        },
        .expected_namespace = input.scope.source_namespace,
        .owner_range = owner_range,
        .cohort_seal = source.artifact.cohort_seal,
        .cancellation = context.cancellation,
    }, if (vectors) |path| .{ .vector_tree = path } else null, context);
    return true;
}

const NativeDecoderFiles = struct {
    pinned: ?struct {
        loaded: *?native_backup.LoadedManifest,
        root: []const u8,
        artifact: metadata_staging.SourceArtifact,
    } = null,
    vector_tree: ?[]const u8,
};

fn publishSinglePassDecoder(alloc: std.mem.Allocator, env: Environment, transition: *generation.ExclusiveTransition, scope: staging.Scope, protection: ?@import("antfly_local_sources").common_directory_key.Managed, plan: db.DB.RestoreSourceDecoderPlan, native_files: ?NativeDecoderFiles, context: operation.RequestContext) !void {
    try context.ensureActive();
    var candidate = try transition.beginStaging();
    defer candidate.deinit();
    var opts: db.OpenOptions = .{
        .backend_runtime = env.runtime,
        .identity_namespace = scope.source_namespace,
        .start_index_workers = false,
        .start_optional_runtimes = false,
        .staged_generation = &candidate,
    };
    opts.primary_backend.lsm.directory_key = protection;
    const vectors = if (native_files) |files| open: {
        const tree = files.vector_tree orelse break :open null;
        const key = protection orelse return error.LsmDirectoryKeyRequired;
        var legacy: ?native_backup.LoadedManifest = null;
        const owner = if (files.pinned) |pin| pin.loaded else &legacy;
        const vector_spool = @import("../api/restore_vector_spool.zig");
        break :open try vector_spool.View.open(alloc, env.io, candidate.path(), tree, owner, scope, key);
    } else null;
    defer if (vectors) |view| view.release();
    if (vectors) |view| opts.restore_source_vector_storage = view.storage();
    var active_plan = plan;
    if (native_files) |files| if (files.pinned) |pin| {
        // View.open moved the decoded inventory on success. Borrow from
        // its current owner only for this synchronous materialization.
        const owner = if (vectors) |view| &view.manifest else pin.loaded;
        const input = if (active_plan.native_logical) |*logical| logical else return error.InvalidRestoreSourceCheckpoint;
        input.manifest = if (owner.*) |*loaded| loaded.value() else return error.InvalidRestoreSourceCheckpoint;
    };
    try db.DB.materializeRestoreSourceDecoder(&candidate, alloc, env.io, candidate.path(), opts, active_plan);
    // Initialize the protected primary before attaching the immutable vector files.
    if (vectors) |view| try view.linkInto(candidate.path(), plan.cancellation);

    if (native_files) |files| if (files.pinned) |pin| {
        try @import("../api/restore_materialization.zig").retainPinnedNativeManifest(alloc, env.io, pin.root, candidate.path(), pin.artifact, plan.cancellation);
    };

    const candidate_marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.scope", .{candidate.path()});
    defer alloc.free(candidate_marker);
    _ = try native_backup.writeFileDurable(env.io, candidate_marker, &scope.digest());
    try candidate.seal();
    try context.ensureActive();
    const result = try candidate.publish();
    if (result != .durable) return error.RestoreSourceDurabilityUncertain;
}

/// Applying a finish is common to all voters. The node that prepared a
/// decoder may no longer be the node receiving the final owner RPC. Retire
/// that local copy only for the current, durably applied terminal receipt.
pub fn releaseAppliedSource(alloc: std.mem.Allocator, target: *db.DB, finish: @FieldType(staging.Control, "finish"), entry: db.OrderedApplyReceipt) !void {
    if (finish.phase != .published and finish.phase != .canceled) return;
    // Observe both markers under one apply fence. Consensus must never
    // wait for a foreground writer or hold that fence over an exchange.
    var progress = observed: {
        if (!target.core.tryLockApplyShared()) return error.RaftApplyWriterUnavailable;
        defer target.core.unlockApplyShared();
        const receipts = @import("antfly_local_sources").storage_db_apply_receipts;
        const current = (try receipts.readOrderedApplyReceipt(alloc, target.core.store)) orelse return;
        if (entry.index != current.index or entry.term != current.term) return;
        break :observed (try target.restoreStagingStatus(alloc)) orelse return;
    };
    defer progress.deinit();
    const scope = progress.value.scope;
    if (scope.population != null or progress.value.phase != finish.phase or !std.mem.eql(u8, &scope.digest(), &finish.scope)) return;
    if (!scope.target_namespace.eql(target.core.identity_namespace)) return error.IdentityNamespaceMismatch;
    const path = try sourceCachePath(alloc, target, scope);
    defer alloc.free(path);
    const runtime = target.backend_runtime;
    try releaseSource(alloc, target, .{
        .runtime = runtime,
        .io = runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable,
        .cache_path = path,
    }, &progress.value, .applied);
}

fn evictSourceCaches(target: *db.DB, io: std.Io) void {
    target.restore_decoder_cache.retire(io);
    target.rewrite_program_cache.evict(io);
    target.rewrite_tail_cache.mutex.lockUncancelable(io);
    target.rewrite_tail_cache.clear();
    target.rewrite_tail_cache.mutex.unlock(io);
}

/// Reclaim corpus files through the existing durable retired-generation GC.
/// Keep only an exact scope tombstone; a lost response makes this O(1) on retry.
fn releaseSource(alloc: std.mem.Allocator, target: *db.DB, env: SourceLocation, progress: *const staging.Progress, mode: enum { owner, replica, applied }) !void {
    evictSourceCaches(target, env.io);
    const scope = progress.scope;
    if (scope.population != null) return;
    // Cancellation does not run projection validation. Before retiring its
    // source, fence the private target's authenticated WALs on every voter,
    // including one with no decoder files or only a partial import.
    if (progress.phase == .canceled) {
        if (!target.open_mode.allowsIndexWorkers() or target.core.discard_storage_writes) return error.ReadOnly;
        target.core.index_manager.publishHiddenRestoreWalBoundaries(target.core.apply_mutex) catch |err| return switch (err) {
            error.IndexApplyBusy => if (mode == .applied) error.RaftApplyWriterUnavailable else error.RestoreValidationPending,
            else => err,
        };
    }
    const work_path = try std.fmt.allocPrint(alloc, "{s}.materializing", .{env.cache_path});
    defer alloc.free(work_path);
    // Untouched voters need no new directories. Either local tree may be
    // the sole survivor of an interrupted transfer or terminal exchange.
    if (mode != .owner and !try restoreFilePresent(alloc, env.io, env.cache_path, ".") and
        !try restoreFilePresent(alloc, env.io, work_path, ".")) return;
    try releaseSourceAt(alloc, env, scope);
    var work = env;
    work.cache_path = work_path;
    try releaseSourceAt(alloc, work, scope);
}

fn releaseSourceAt(alloc: std.mem.Allocator, env: SourceLocation, scope: staging.Scope) !void {
    var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(env.cache_path, env.runtime, env.io);
    defer transition.deinit();
    const marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.released", .{env.cache_path});
    defer alloc.free(marker);
    const existing = native_backup.readFileAlloc(alloc, env.io, marker, 64) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    if (existing) |bytes| {
        defer alloc.free(bytes);
        if (!std.mem.eql(u8, bytes, &scope.digest())) return error.RestoreStagingScopeChanged;
        const confirmed = transition.confirmRetirement() catch |err| switch (err) {
            error.GenerationDurabilityUncertain, error.GenerationRollbackDurabilityUncertain => return error.RestoreSourceDurabilityUncertain,
            else => return err,
        };
        if (confirmed) return;
    }
    // A partial materialization can lack the marker. A conflicting marker
    // must never be overwritten, including after a prepared rollback.
    _ = try @import("../api/restore_materialization.zig").hasScope(alloc, env.io, env.cache_path, scope);
    var candidate = try transition.beginStaging();
    defer candidate.deinit();
    try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(env.io, candidate.path());
    const candidate_marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.released", .{candidate.path()});
    defer alloc.free(candidate_marker);
    _ = try native_backup.writeFileDurable(env.io, candidate_marker, &scope.digest());
    try candidate.seal();
    if (try candidate.publish() != .durable) return error.RestoreSourceDurabilityUncertain;
}

fn nativeEmptyReceipt(target: *db.DB, expected: ?@import("antfly_local_sources").storage_db_native_empty_generation.Install) !?@import("antfly_local_sources").storage_db_native_empty_generation.Receipt {
    var read = try target.core.store.beginProbeTxn();
    defer read.abort();
    if (expected) |command| return @import("antfly_local_sources").storage_db_native_empty_generation.requireInstalled(&read, command);
    return @import("antfly_local_sources").storage_db_native_empty_generation.load(&read);
}

/// Caller holds an exact resident owner lease and a ReadIndex barrier. The
/// persisted reservation has already authenticated the entire source scope.
/// Publication also requires the metadata job's committed publication proof.
pub fn executeResident(alloc: std.mem.Allocator, target: *db.DB, env: Environment, input: Request, context: operation.RequestContext) !Response {
    try context.ensureActive();
    try input.validate(input.scope.target_namespace.shard_id);
    if (input.source) |source| {
        if (!std.mem.allEqual(u8, &input.scope.source_descriptor_digest, 0) and !std.mem.eql(u8, &try source.artifact.digest(alloc), &input.scope.source_descriptor_digest)) return error.RestoreStagingScopeChanged;
    }
    var before = (try target.restoreStagingPublicationStatus(alloc)) orelse return error.RestoreStagingScopeChanged;
    defer before.deinit();
    if (!std.mem.eql(u8, &before.value.scope.digest(), &input.scope.digest())) return error.RestoreStagingScopeChanged;
    if (input.published_receipt_only and before.value.phase != .published) return error.RestoreStagingInProgress;
    // A cold owner may have committed the receipt before either local
    // exchange completed. Reconcile both before acknowledging recovery.
    if (input.action == .status and !input.native_empty_identity and
        (before.value.phase == .published or before.value.phase == .canceled))
        try releaseSource(alloc, target, env.sourceLocation(), &before.value, .replica);
    if (input.published_receipt_only) {
        return .{ .phase = .published, .rows = before.value.rows, .receipt = before.value.receipt() };
    }
    if (input.action == .capture_initial) {
        // The request declares no output handle. Only this accepting writer's
        // actual sealed row cursor can mint the physical initial-image receipt.
        const frozen = @import("antfly_local_sources").storage_db_relational_frozen_contract;
        const binding = try frozen.Binding.fromProgress(before.value);
        const deadline = (try context.platformDeadline()).deadline_ns orelse
            (@import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s);
        const handle = try target.captureFrozenImage(binding, context.cancellation, deadline);
        try handle.requireScope(input.scope);
        try context.ensureActive();
        return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .frozen_image = handle };
    }
    // Metadata/owner receipts survive restart; physical index coverage belongs
    // to this replica. Recheck it before acknowledging recovered readiness.
    // Cancellation must remain available even when a projection is broken.
    if ((input.action == .status or input.action == .validate or input.action == .install_generation_admissions or input.action == .install_native_empty or input.action == .publish) and
        (before.value.phase == .validated or before.value.phase == .published))
    {
        if (!try target.prepareRestoreStagingIndexesStep(alloc, input.scope.digest())) return error.RestoreValidationPending;
    }
    if (input.action == .status) {
        const admission_receipt = try target.restoreGenerationAdmissionReceipt();
        const native_empty = try nativeEmptyReceipt(target, null);
        const admission_digest: ?staging.Digest = if (admission_receipt) |receipt|
            if (std.mem.eql(u8, &receipt.scope, &input.scope.digest())) receipt.logical_digest else null
        else
            null;
        const resume_offset = if (before.value.rewrite) |progress| blk: {
            if (!progress.snapshot_complete or progress.final_cut != null) break :blk 0;
            target.restore_decoder_cache.retire(env.io);
            var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(env.cache_path, env.runtime, env.io);
            defer transition.deinit();
            break :blk try @import("antfly_local_sources").storage_rewrite_tail_spool.resumeOffset(alloc, env.io, env.cache_path, input.scope, progress.sequence);
        } else 0;
        return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .generation_admission_receipt = admission_digest, .native_empty_receipt = if (native_empty) |receipt| receipt.install_digest else null, .native_empty_commit = native_empty, .rewrite = before.value.rewrite, .tail_next = resume_offset };
    }
    if (input.action == .install_native_empty) {
        if (try nativeEmptyReceipt(target, input.native_empty_install.?)) |receipt| {
            const command = input.native_empty_install.?;
            if (!std.mem.eql(u8, &receipt.scope, &input.scope.digest()) or receipt.origin_kind != command.origin.kind() or !std.mem.eql(u8, &receipt.origin_digest, &try command.origin.digest()) or
                !std.mem.eql(u8, &receipt.install_digest, &try command.digest())) return error.RestoreStagingScopeChanged;
            return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .native_empty_receipt = receipt.install_digest, .native_empty_commit = receipt };
        }
        if (before.value.phase != .validated) return error.RestoreStagingInProgress;
    }
    if (input.action == .install_generation_admissions) {
        if (try target.restoreGenerationAdmissionReceipt()) |receipt| {
            const command = input.generation_admissions.?;
            if (!std.mem.eql(u8, &receipt.scope, &command.scope) or
                !std.mem.eql(u8, &receipt.logical_digest, &try @import("antfly_local_sources").storage_db_restore_staging_contract.admissionReceiptDigest(command)))
                return error.RestoreStagingScopeChanged;
            return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .generation_admission_receipt = receipt.logical_digest };
        }
        if (before.value.phase != .validated) return error.RestoreStagingInProgress;
    }
    const desired: ?staging.Phase = switch (input.action) {
        .validate => .validated,
        .publish => .published,
        .cancel => .canceled,
        else => null,
    };
    if (desired) |phase| if (before.value.phase == phase) {
        if (phase == .published or phase == .canceled)
            try releaseSource(alloc, target, env.sourceLocation(), &before.value, .owner)
        else
            evictSourceCaches(target, env.io);
        return .{ .phase = phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population };
    };
    if (before.value.phase == .canceled or before.value.phase == .published) return error.RestoreStagingScopeChanged;
    // A bounded validation turn can leave the owner imported. Do not put
    // publication ahead of its validation receipt in the ordered log.
    if (input.action == .publish and before.value.phase != .validated) return error.RestoreStagingInProgress;
    // Snapshot import is an idempotent advance operation, not a read followed
    // by a separate begin RPC. The compiled proposer captures at most ONE
    // batch: on a reserved owner this turn only admits the scope, and the
    // returned committed receipt lets the next turn transfer/import its data.
    // Never attempt source IO before that admission has durably committed.
    const admit_import = input.action == .import_page and (input.source != null or input.population_page != null or input.population_complete != null) and before.value.phase == .reserved;
    if (input.action == .import_page and input.source != null and
        before.value.rewrite != null and before.value.rewrite.?.snapshot_complete)
    {
        target.restore_decoder_cache.retire(env.io);
        return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .rewrite = before.value.rewrite };
    }
    if (input.action == .begin and before.value.phase != .reserved) {
        // The caller already obtained a ReadIndex barrier and an exact owner
        // lease. This matching durable scope proves admission, even when its
        // original reply was lost. Re-proposing begin would only append another
        // Raft entry/outbox record for every bounded snapshot page.
        if (!input.scope.target_namespace.eql(target.core.identity_namespace)) return error.RestoreStagingScopeChanged;
        return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .rewrite = before.value.rewrite };
    }
    var tail_next: u32 = 0;
    var source_next_offset: u64 = 0;
    switch (input.action) {
        .begin => try env.proposer.propose(env.proposer.ptr, .{ .restore_staging = .{ .begin = input.scope } }, context),
        .install_generation_admissions => try env.proposer.propose(env.proposer.ptr, .{ .restore_staging = .{ .install_generation_admissions = input.generation_admissions.? } }, context),
        .install_native_empty => try env.proposer.propose(env.proposer.ptr, .{ .restore_staging = .{ .install_native_empty = input.native_empty_install.? } }, context),
        .import_page => import: {
            if (admit_import) {
                try env.proposer.propose(env.proposer.ptr, .{ .restore_staging = .{ .begin = input.scope } }, context);
                break :import;
            }
            if (input.scope.population != null) {
                const incoming: @import("antfly_local_sources").storage_db_relational_population_staging.Input = if (input.population_page) |page| .{ .page = page } else .{ .complete = input.population_complete.? };
                var prepared = try @import("antfly_local_sources").storage_db_relational_population_staging.prepare(alloc, target, input.scope, incoming);
                defer prepared.deinit();
                if (prepared.batch) |batch| try env.proposer.propose(env.proposer.ptr, batch, context);
                break :import;
            }
            if (input.rewrite_finish) |receipt| {
                target.restore_decoder_cache.retire(env.io);
                try receipt.validate(input.scope.rewrite.?);
                var page = try @import("antfly_local_sources").storage_db_relational_rewrite_staging.prepareFinish(target, alloc, input.scope, receipt.cut);
                defer page.deinit();
                if (page.batch) |batch| try env.proposer.propose(env.proposer.ptr, batch, context);
                target.rewrite_program_cache.evict(env.io);
                break :import;
            }
            // Compile once outside generation/frame locks; the lease protects
            // immutable programs across source certification and either page path.
            var program_lease = if (input.rewrite) |intent| try target.rewrite_program_cache.acquire(env.io, target.alloc, target.core.index_manager.resource_manager, input.scope, intent, context) else null;
            defer if (program_lease) |*lease| lease.deinit();
            const program = if (program_lease) |lease| lease.program() else null;
            try context.ensureActive();
            if (input.rewrite_tail) |chunk| {
                target.restore_decoder_cache.retire(env.io);
                const progress = before.value.rewrite orelse return error.InvalidRestoreStagingCommand;
                if (!progress.snapshot_complete or progress.final_cut != null) return error.RestoreStagingInProgress;
                if (chunk.sequence <= progress.sequence) break :import;
                // Reuse the same source-generation lock/terminal GC root.
                // No target apply lock is held during bounded chunk fsync.
                var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(env.cache_path, env.runtime, env.io);
                defer transition.deinit();
                try requireActiveSource(alloc, target, input.scope);
                const cache = &target.rewrite_tail_cache;
                try cache.mutex.lock(env.io);
                defer cache.mutex.unlock(env.io);
                const assembled = @import("antfly_local_sources").storage_rewrite_tail_spool.receive(alloc, env.io, target.core.primary_store_owner.storageMount(), env.cache_path, input.scope, progress.sequence, chunk, cache, target.alloc, target.core.index_manager.resource_manager) catch |err| {
                    if (err == error.RestoreSpoolCorrupt) {
                        try @import("antfly_local_sources").storage_rewrite_tail_spool.resetCorruptCopy(alloc, env.io, env.cache_path, input.scope, chunk.sequence, cache);
                        return error.StorageReadTemporarilyUnavailable;
                    }
                    return err;
                };
                tail_next = assembled.next;
                if (assembled.frame) |frame| {
                    // The spool cache and transformation have independent
                    // lifetimes. Account temporary decoded rows and owned
                    // output through proposal, not just the immutable cache.
                    var budget = if (target.core.index_manager.resource_manager) |manager|
                        @import("antfly_local_sources").storage_resource_manager.BudgetedAllocator.init(manager, .relational_preparation_working_set, alloc, 1)
                    else
                        null;
                    defer if (budget) |*tracked| tracked.deinit();
                    const preparation_alloc = if (budget) |*tracked| tracked.allocator() else alloc;
                    var page = @import("antfly_local_sources").storage_db_relational_rewrite_staging.prepareTailVerified(target, preparation_alloc, input.scope, frame, program.?, input.max_rows, context.cancellation) catch |err| {
                        if (err == error.RestoreSpoolCorrupt) {
                            try @import("antfly_local_sources").storage_rewrite_tail_spool.resetCorruptCopy(alloc, env.io, env.cache_path, input.scope, chunk.sequence, cache);
                            return error.StorageReadTemporarilyUnavailable;
                        }
                        if (err == error.OutOfMemory) if (budget) |*tracked| if (tracked.denied()) return error.ResourceBudgetExceeded;
                        return err;
                    };
                    defer page.deinit();
                    // The owned batch no longer needs compiled schemas. Do not
                    // pin program memory through a potentially slow proposal.
                    if (program_lease) |*lease| lease.deinit();
                    program_lease = null;
                    if (page.batch) |batch| {
                        try env.proposer.propose(env.proposer.ptr, batch, context);
                        var advanced = try staging.Progress.decode(alloc, batch.restore_staging.?.rewrite_page.next);
                        defer advanced.deinit();
                        if (advanced.value.rewrite.?.sequence == chunk.sequence) cache.clear();
                    }
                }
                break :import;
            }
            const cache = &target.restore_decoder_cache;
            const cache_key: @import("antfly_local_sources").storage_restore_decoder_cache.Key = .{
                .scope = input.scope.digest(),
                .artifact = input.scope.source_artifact_digest,
                .descriptor = input.scope.source_descriptor_digest,
                .namespace = input.scope.source_namespace,
                .path = env.cache_path,
            };
            source_next_offset = if (input.source.?.peer_descriptor) |descriptor| descriptor.total_bytes else 0;
            // A hit retains the verified immutable published generation. A
            // miss retires the prior read lease before ensureSource takes its
            // exclusive publication transition. A pin protects source-owned
            // batch values through Raft proposal without holding this mutex.
            var page_pinned = false;
            defer if (page_pinned) cache.unpin(env.io);
            var one_shot_decoder: ?*db.DB = null;
            var one_shot_directory_owner: ?[]u8 = null;
            defer if (one_shot_decoder) |decoder| {
                decoder.close();
                target.alloc.destroy(decoder);
                if (one_shot_directory_owner) |owner| target.alloc.free(owner);
            };
            var page = page: {
                try cache.mutex.lock(env.io);
                defer cache.mutex.unlock(env.io);
                cache.expireLocked(env.io);
                if (cache.getLocked(cache_key) == null) {
                    cache.clearLocked();
                    // Admit a single provider for enrollment, materialization and
                    // decoder open. A cache hit needs no new mount lookup.
                    var scoped_owner: [64]u8 = undefined;
                    const protection = restoreSpoolKey(target, input.scope, &scoped_owner);
                    if (!try ensureSource(alloc, env, target, input, protection, target.core.byteRange(), context, &source_next_offset, program)) return .{ .phase = before.value.phase, .rows = before.value.rows, .receipt = before.value.receipt(), .required_row_policy = before.value.required_row_policy, .restored_document_version = before.value.restored_document_version, .population = before.value.population, .rewrite = before.value.rewrite, .source_next_offset = source_next_offset };
                    // The owner cache outlives this request arena. Both the
                    // wrapper and its LSM allocations belong to the resident
                    // target allocator, including one-shot fallback cleanup.
                    const decoder = try target.alloc.create(db.DB);
                    var opened = false;
                    var transferred = false;
                    var directory_owner: ?[]u8 = null;
                    defer if (!transferred) {
                        if (opened) decoder.close();
                        target.alloc.destroy(decoder);
                        if (directory_owner) |owner| target.alloc.free(owner);
                    };
                    decoder.* = try openSourceDecoder(target.alloc, env, target, input, protection, env.cache_path, &directory_owner);
                    opened = true;
                    if (!try cache.installLocked(target.alloc, env.io, env.runtime, target.core.index_manager.resource_manager, cache_key, decoder, directory_owner, target.stable_address or env.target_at_final_address)) {
                        // No idle timer on this stable owner: preserve bounded
                        // lease lifetime by using the verified decoder once.
                        // Keep it alive through Raft proposal: prepared batch
                        // values may still refer to source-owned buffers.
                        one_shot_decoder = decoder;
                        one_shot_directory_owner = directory_owner;
                        transferred = true;
                        break :page if (program) |compiled| try target.prepareRewriteStagingPage(alloc, input.scope, decoder, input.max_rows, context.cancellation, compiled) else try target.prepareRestoreStagingPage(alloc, input.scope, decoder, input.max_rows, context.cancellation);
                    }
                    transferred = true;
                }
                try context.ensureActive();
                const decoder = cache.getLocked(cache_key) orelse return error.RestoreStagingScopeChanged;
                cache.pinLocked();
                page_pinned = true;
                const prepared = if (program) |compiled| try target.prepareRewriteStagingPage(alloc, input.scope, decoder, input.max_rows, context.cancellation, compiled) else try target.prepareRestoreStagingPage(alloc, input.scope, decoder, input.max_rows, context.cancellation);
                cache.touchLocked(env.io);
                break :page prepared;
            };
            defer page.deinit();
            if (program_lease) |*lease| lease.deinit();
            program_lease = null;
            if (page.batch) |batch| try env.proposer.propose(env.proposer.ptr, batch, context);
        },
        .validate => {
            if (try target.prepareRestoreStagingIndexesStep(alloc, input.scope.digest())) {
                try context.ensureActive();
                try env.proposer.propose(env.proposer.ptr, .{ .restore_staging = .{ .finish = .{ .scope = input.scope.digest(), .phase = .validated } } }, context);
            }
        },
        .publish, .cancel => try env.proposer.propose(env.proposer.ptr, .{ .restore_staging = .{ .finish = .{ .scope = input.scope.digest(), .phase = desired.? } } }, context),
        .status, .capture_initial => unreachable,
    }
    var after = (try target.restoreStagingPublicationStatus(alloc)) orelse return error.RestoreStagingScopeChanged;
    defer after.deinit();
    if (after.value.phase == .published or after.value.phase == .canceled) {
        if (!std.mem.eql(u8, &after.value.scope.digest(), &input.scope.digest())) return error.RestoreStagingScopeChanged;
        try releaseSource(alloc, target, env.sourceLocation(), &after.value, .owner);
    }
    const admission_receipt = if (input.action == .install_generation_admissions) try target.restoreGenerationAdmissionReceipt() else null;
    const native_empty = if (input.action == .install_native_empty) try nativeEmptyReceipt(target, input.native_empty_install.?) else null;
    return .{ .phase = after.value.phase, .rows = after.value.rows, .receipt = after.value.receipt(), .required_row_policy = after.value.required_row_policy, .restored_document_version = after.value.restored_document_version, .population = after.value.population, .generation_admission_receipt = if (admission_receipt) |receipt| receipt.logical_digest else null, .native_empty_receipt = if (native_empty) |receipt| receipt.install_digest else null, .native_empty_commit = native_empty, .rewrite = after.value.rewrite, .tail_next = tail_next, .source_next_offset = source_next_offset };
}

test "restore owner verified decoder rewrite history compiles once across production tail pages" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const rewrite = @import("antfly_local_sources").storage_db_relational_rewrite_contract;
    const ProgramSet = @import("antfly_local_sources").storage_db_relational_rewrite_program.ProgramSet;
    const keys = @import("antfly_local_sources").storage_internal_keys;
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try directory.dir.realPathFileAlloc(io, ".", a);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = io });
    defer runtime.deinit();
    const source_ns: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace = .{ .table_id = 11, .shard_id = 12, .range_id = 12 };
    const target_ns: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 22 };
    var definitions: [65][]const u8 = undefined;
    for (&definitions, 1..) |*definition, version| definition.* = try std.fmt.allocPrint(a, "{{\"version\":{d},\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{{\"row\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{\"x\":{{\"type\":\"integer\"}}}},\"additionalProperties\":false}}}}}}}}", .{version});
    var reference = try ProgramSet.init(alloc, definitions[0..64], definitions[64], .{});
    defer reference.deinit();
    const intent: rewrite.Intent = .{ .source_schemas = definitions[0..64], .target_schema = definitions[64], .program_digest = reference.identity };
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = source_ns,
        .target_namespace = target_ns,
        .target_schema_digest = reference.target_runtime_digest,
        .rewrite = .{ .program_digest = reference.identity, .retained_pin = @splat(6), .snapshot_certificate = @splat(7), .retained_epoch = 1, .retained_start = 0, .source_applied_index = 1 },
    };
    const source_path = try std.fmt.allocPrint(a, "{s}/source", .{root});
    var source = try db.DB.open(alloc, source_path, .{ .backend_runtime = &runtime, .identity_namespace = source_ns, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer source.close();
    try source.setSchemaJson(alloc, definitions[63]);
    var rows: [256]db.types.BatchWrite = undefined;
    for (&rows, 0..) |*row, i| row.* = .{ .key = try std.fmt.allocPrint(a, "row:{d:0>8}", .{i}), .value = "{\"x\":7}" };
    try @import("server_db_adapter.zig").applyOrdered(&source, .{ .timestamp_ns = 42, .writes = &rows }, .{ .term = 1, .index = 1 });
    var frame = std.ArrayList(u8).empty;
    defer frame.deinit(alloc);
    var header: [16]u8 = undefined;
    @memcpy(header[0..4], "REF3");
    std.mem.writeInt(u64, header[4..12], 1, .little);
    std.mem.writeInt(u32, header[12..16], rows.len, .little);
    try frame.appendSlice(alloc, &header);
    {
        var read = try source.core.store.beginReadTxn();
        defer read.abort();
        for (rows) |row| {
            const key = try keys.relationalRowKeyAlloc(a, row.key);
            const value = try read.get(key);
            std.mem.writeInt(u32, header[0..4], @intCast(key.len), .little);
            std.mem.writeInt(u32, header[4..8], @intCast(value.len), .little);
            std.mem.writeInt(u64, header[8..16], 42, .little);
            try frame.appendSlice(alloc, &header);
            try frame.appendSlice(alloc, key);
            try frame.appendSlice(alloc, value);
        }
    }
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(frame.items, &digest, .{});
    try frame.appendSlice(alloc, &digest);
    std.crypto.hash.sha2.Sha256.hash(frame.items, &digest, .{});
    const target_path = try std.fmt.allocPrint(a, "{s}/target", .{root});
    var target = try db.DB.open(alloc, target_path, .{ .backend_runtime = &runtime, .identity_namespace = target_ns, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer target.close();
    try target.setSchemaJson(alloc, definitions[64]);
    try target.reserveRestoreStagingScoped(alloc, scope);
    const Apply = struct {
        target: *db.DB,
        scope: [32]u8,
        index: u64 = 0,
        lose_reply: bool = false,
        evict_on_index: u64,
        fn propose(ptr: *anyopaque, request: db.types.BatchRequest, context: operation.RequestContext) !void {
            try context.ensureActive();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var batch = request;
            batch.restore_staging_scope = self.scope;
            self.index += 1;
            if (self.index == self.evict_on_index) {
                // The page must own all batch values and release its program
                // lease before proposal. Evict before apply to prove both.
                try std.testing.expectEqual(@as(usize, 1), self.target.rewrite_program_cache.entry.?.refs.load(.acquire));
                self.target.rewrite_program_cache.evict(std.testing.io);
            }
            try @import("server_db_adapter.zig").applyOrdered(&self.target, batch, .{ .term = 1, .index = self.index });
            if (self.lose_reply) {
                self.lose_reply = false;
                return error.InjectedReplyLoss;
            }
        }
    };
    var apply: Apply = .{ .target = &target, .scope = scope.digest(), .evict_on_index = 1 + rows.len / 8 };
    const env: Environment = .{ .io = io, .runtime = &runtime, .location_options = .{}, .cache_path = try std.fmt.allocPrint(a, "{s}/decoder", .{root}), .proposer = .{ .ptr = &apply, .propose = Apply.propose } };
    apply.lose_reply = true;
    try std.testing.expectError(error.InjectedReplyLoss, executeResident(alloc, &target, env, .{ .scope = scope, .action = .begin }, .{}));
    try std.testing.expectEqual(@as(u64, 1), apply.index);
    const replayed_begin = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .begin }, .{});
    try std.testing.expectEqual(staging.Phase.importing, replayed_begin.phase);
    try std.testing.expectEqual(@as(u64, 1), apply.index);
    var wrong_scope = scope;
    wrong_scope.plan_digest[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, .{ .scope = wrong_scope, .action = .begin }, .{}));
    try std.testing.expectEqual(@as(u64, 1), apply.index);
    // Seed the durable boundary after an empty snapshot; every measured tail
    // page below uses the production owner handler and real LSM apply path.
    {
        var status = (try target.restoreStagingStatus(alloc)).?;
        defer status.deinit();
        status.value.rewrite.?.snapshot_complete = true;
        const encoded = try status.value.encode(alloc);
        defer alloc.free(encoded);
        var txn = try target.core.store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(@import("antfly_local_sources").storage_db_restore_staging_contract.key, encoded);
        try txn.commit();
    }
    var chunk: rewrite.TailChunk = .{ .pin = scope.rewrite.?.retained_pin, .sequence = 1, .frame_digest = digest, .total = @intCast(frame.items.len), .offset = 0, .data = frame.items[0..@min(frame.items.len, 64 * 1024)] };
    const started = std.Io.Clock.awake.now(io);
    var requests: usize = 0;
    while (true) {
        requests += 1;
        if (requests > 64) return error.TestUnexpectedResult;
        apply.lose_reply = requests == 3;
        const response = executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .rewrite = intent, .rewrite_tail = chunk, .max_rows = 8 }, .{}) catch |err| switch (err) {
            error.InjectedReplyLoss => continue,
            else => return err,
        };
        if (response.rewrite.?.sequence == 1) break;
        chunk.offset = if (response.tail_next == chunk.total) chunk.total - 1 else response.tail_next;
        chunk.data = frame.items[chunk.offset..@min(frame.items.len, chunk.offset + 64 * 1024)];
    }
    const elapsed = started.durationTo(std.Io.Clock.awake.now(io)).toNanoseconds();
    try std.testing.expectEqual(@as(u64, 1), target.rewrite_program_cache.compilations);
    try std.testing.expect(target.rewrite_program_cache.hits >= 31);
    try std.testing.expect(target.rewrite_program_cache.entry == null);
    var status = (try target.restoreStagingStatus(alloc)).?;
    defer status.deinit();
    try std.testing.expectEqual(@as(u64, rows.len), status.value.rows);
    const control_start = std.Io.Clock.awake.now(io);
    for (0..32) |_| {
        var control = try ProgramSet.initIntent(alloc, intent);
        control.deinit();
    }
    const control_ns = control_start.durationTo(std.Io.Clock.awake.now(io)).toNanoseconds();
    std.debug.print("\nrewrite production handler: 64 historical schemas, 256 effects / 32 pages, {} compilations / {} hits, {}ms including LSM apply; uncached 32 compilations alone {}ms\n", .{ target.rewrite_program_cache.compilations, target.rewrite_program_cache.hits, @divTrunc(elapsed, std.time.ns_per_ms), @divTrunc(control_ns, std.time.ns_per_ms) });
    _ = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .cancel }, .{});
    try std.testing.expect(target.rewrite_program_cache.entry == null);
}

test "restore owner verified decoder is reused across pages and terminal cleanup revokes import" {
    try testVerifiedDecoder(false);
}

test "restore owner independent repository snapshot resumes without a synthetic cohort seal and preserves source identity and schema" {
    try testVerifiedDecoderOrigin(true, true, false, .bounded);
}

test "restore owner verified decoder portable resumes and preserves vector projections" {
    try testVerifiedDecoder(true);
}

test "restore owner verified decoder restores bound lineage from a sealed cohort archive" {
    try testRestoreCohortLineage(false);
}

test "restore owner verified decoder restores query lineage through ordered standby replay" {
    try testRestoreCohortLineage(true);
}

fn testRestoreCohortLineage(comptime query: bool) !void {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const local = @import("antfly_local_sources");
    const lineage = local.storage_db_enrichment_context_dependency_store;
    const contexts = local.storage_db_enrichment_context_sources;
    const source_namespace: local.storage_db_doc_identity.Namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 };
    const target_namespace: local.storage_db_doc_identity.Namespace = .{ .table_id = 12, .shard_id = 102, .range_id = 102 };
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const root = try dir.dir.realPathFileAlloc(io, ".", alloc);
    defer alloc.free(root);
    const source_path = try std.fmt.allocPrint(alloc, "{s}/source", .{root});
    defer alloc.free(source_path);
    const target_path = try std.fmt.allocPrint(alloc, "{s}/target", .{root});
    defer alloc.free(target_path);
    const standby_path = try std.fmt.allocPrint(alloc, "{s}/standby", .{root});
    defer alloc.free(standby_path);
    const log_path = try std.fmt.allocPrintSentinel(alloc, "{s}/log", .{root}, 0);
    defer alloc.free(log_path);
    const slots_path = try std.fmt.allocPrintSentinel(alloc, "{s}/slots", .{root}, 0);
    defer alloc.free(slots_path);
    const decoder_path = try std.fmt.allocPrint(alloc, "{s}/decoder", .{root});
    defer alloc.free(decoder_path);
    const source_file_path = try std.fmt.allocPrint(alloc, "{s}/source.afb", .{root});
    defer alloc.free(source_file_path);
    const location = try std.fmt.allocPrint(alloc, "file://{s}", .{root});
    defer alloc.free(location);

    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = io });
    defer runtime.deinit();
    const target_options: db.OpenOptions = .{ .backend_runtime = &runtime, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false, .identity_namespace = target_namespace };
    var source_options = target_options;
    source_options.identity_namespace = source_namespace;
    var source = try db.DB.open(alloc, source_path, source_options);
    defer source.close();
    var target = try db.DB.open(alloc, target_path, target_options);
    defer target.close();
    var standby = try db.DB.open(alloc, standby_path, target_options);
    defer standby.close();

    const declaration_json = if (query)
        \\{"tone":{"query":{"table":"docs","filter_query":{"field":"voice","term":{"$source":"/wanted_voice"}}},"fields":["voice"]}}
    else
        \\{"tone":{"document":{"key_from":"/tone"},"fields":["voice"]}}
    ;
    var declaration = try contexts.parsePublicJson(alloc, declaration_json, "");
    defer declaration.deinit();
    if (query) @constCast(&declaration.sources[0]).table_id = "srv:11";
    const canonical = try declaration.canonicalJsonAlloc(alloc);
    defer alloc.free(canonical);
    var target_declaration = try contexts.parseStoredJson(alloc, canonical);
    defer target_declaration.deinit();
    if (query) @constCast(&target_declaration.sources[0]).table_id = "srv:12";
    const target_canonical = try target_declaration.canonicalJsonAlloc(alloc);
    defer alloc.free(target_canonical);
    const producer: db.types.EnrichmentConfig = .{
        .name = "brief",
        .kind = .asset,
        .field = "body",
        .content_type = "text/plain",
        .producer_json =
        \\{"type":"generator","config":{"provider":"antfly","model":"test-generator"}}
        ,
        .context_sources_json = canonical,
    };
    try source.addEnrichment(producer);
    var target_producer = producer;
    target_producer.context_sources_json = target_canonical;
    try target.addEnrichment(target_producer);
    try standby.addEnrichment(target_producer);

    const tone =
        \\{"voice":"warm"}
    ;
    const content =
        \\{"tone":"tone:1","wanted_voice":"warm"}
    ;
    try source.batch(.{ .writes = &.{
        .{ .key = "tone:1", .value = tone },
        .{ .key = "article:1", .value = content },
        .{ .key = "article:2", .value = content },
    } });
    if (query) try source.batch(.{ .writes = &.{.{ .key = "tone:2", .value = tone }} });
    const members = [_]contexts.ConsumedInput{
        .{ .key = "tone:1", .projection = tone },
        .{ .key = "tone:2", .projection = tone },
    };
    var query_inputs: [members.len]lineage.ManifestInput = undefined;
    for (members, &query_inputs) |member, *input| input.* = .{
        .source = "tone",
        .table_id = "srv:11",
        .key = member.key,
        .revision = member.revision(),
        .row_digest = lineage.sourceRowDigest(tone),
    };
    const output = "retained cohort output";
    const output_digest = std.crypto.hash.sha2.Sha256;
    var digest: [output_digest.digest_length]u8 = undefined;
    output_digest.hash(output, &digest, .{});
    for ([_][]const u8{ "article:1", "article:2" }) |doc| {
        const document = try std.json.parseFromSlice(std.json.Value, alloc, content, .{});
        defer document.deinit();
        var bound = try contexts.bindForKeyAlloc(alloc, &declaration, doc, document.value);
        defer bound.deinit();
        const query_record = lineage.ManifestQuery{
            .source = "tone",
            .table_id = "srv:11",
            .query_identity = bound.items[0].query_identity,
            .member_count = members.len,
            .membership = lineage.membershipDigest(&query_inputs),
        };
        var plan = lineage.Plan.init(alloc);
        defer plan.deinit();
        {
            var read = try source.core.store.beginReadTxn();
            defer read.abort();
            var reader: lineage.TxnReader(@TypeOf(read)) = .{ .txn = &read };
            const capture = try lineage.planRegister(alloc, reader.reader(), &plan, doc, producer.name, &.{}, declaration.digest());
            _ = try lineage.planPublish(alloc, reader.reader(), &plan, doc, producer.name, .{
                .capture = capture,
                .tuples = &.{},
                .input_fingerprint = @splat(4),
                .frontier = "{\"srv:11\":\"archive cut\"}",
                .output_digest = digest,
                .record_publication_audience = true,
                .inputs = if (query) &query_inputs else query_inputs[0..1],
                .queries = if (query) &.{query_record} else &.{},
            });
        }
        const output_key = try local.storage_internal_keys.artifactNamedPrefixAlloc(alloc, doc, "asset", producer.name);
        defer alloc.free(output_key);
        try plan.put(output_key, output);
        const writes = try alloc.alloc(local.storage_docstore.KVPair, plan.puts.count());
        defer alloc.free(writes);
        for (writes, plan.puts.keys(), plan.puts.values()) |*write, key, value| write.* = .{ .key = key, .value = value };
        try source.core.store.putBatch(writes, plan.deletes.keys());
    }

    // The fixture materialized the complete producer output and its lineage
    // above. Record the drained replay position before the real cohort seal.
    try local.storage_db_enrichment_enrichment_state.saveAppliedSequence(
        source.core.store,
        local.storage_db_enrichment_enrichment_runtime.scope_name,
        source.core.nextDerivedSequence(),
    );
    const identity = try source.relationalTopologyIdentity();
    const fence: local.storage_db_relational_integrity_topology.Fence = .{
        .role = .backup_snapshot,
        .transition_id = 901,
        .attempt = 1,
        .peer_group_id = 101,
        .owner_group_id = 101,
        .admission_epoch = identity.next_epoch,
        .namespace = identity.namespace,
        .catalog_digest = identity.catalog_digest,
    };
    try source.applyRelationalTopologyControl(.{ .fence = fence, .action = .begin }, null);
    const seal = try source.sealBackupCohort("lineage-cut", fence, .none);
    try source.applyRelationalTopologyControl(.{ .fence = fence, .action = .release }, null);
    {
        const file = try dir.dir.createFile(io, "source.afb", .{});
        defer file.close(io);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try source.exportBackupCohortPortable(seal, &writer.interface, .{}, .none);
        try writer.interface.flush();
        try file.sync(io);
    }
    var integrity = try backups.artifactIntegrityAlloc(alloc, io, .portable, source_file_path);
    defer integrity.deinit(alloc);
    var artifact_digest: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&artifact_digest, integrity.sha256);
    const artifact: metadata_staging.SourceArtifact = .{
        .target_group_id = 102,
        .source_namespace = source_namespace,
        .format = .portable,
        .snapshot_path = "source.afb",
        .artifact_size_bytes = integrity.size_bytes,
        .artifact_sha256 = artifact_digest,
        .cohort_seal = seal,
    };
    const schema = try local.storage_schema.serializeSchema(alloc, target.core.schema orelse .{});
    defer alloc.free(schema);
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_namespace = source_namespace,
        .target_namespace = target_namespace,
        .source_artifact_digest = artifact_digest,
        .source_descriptor_digest = try artifact.digest(alloc),
        .target_schema_digest = staging.digest(schema),
        .preserve_artifacts = true,
        .audience_bindings = &.{.{ .source_table = 11, .target_table = 12 }},
    };
    const Apply = struct {
        target: *db.DB,
        index: u64 = 0,
        lineage_pages: usize = 0,
        fn propose(ptr: *anyopaque, request: db.types.BatchRequest, context: operation.RequestContext) !void {
            try context.ensureActive();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (request.restore_staging.?.carriesArtifactLineage()) self.lineage_pages += 1;
            self.index += 1;
            var batch = request;
            var progress = (try self.target.restoreStagingStatus(std.testing.allocator)) orelse return error.TestUnexpectedResult;
            defer progress.deinit();
            batch.restore_staging_scope = progress.value.scope.digest();
            try @import("server_db_adapter.zig").applyOrdered(self.target, batch, .{ .index = self.index, .term = 1 });
        }
    };
    var apply: Apply = .{ .target = &target };
    const env: Environment = .{
        .io = io,
        .runtime = &runtime,
        .location_options = .{ .filesystem_io = io },
        .cache_path = decoder_path,
        .proposer = .{ .ptr = &apply, .propose = Apply.propose },
    };
    try target.reserveRestoreStagingScoped(alloc, scope);
    try standby.reserveRestoreStagingScoped(alloc, scope);
    const primary_mod = @import("../replication/hot_standby/primary.zig");
    var journal = try primary_mod.Primary.open(alloc, log_path, slots_path, .{
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .table_id = target_namespace.table_id,
        .shard_id = target_namespace.shard_id,
    }, .{});
    defer {
        target.local_execution.replication_async_batch_mirror = null;
        journal.close();
    }
    const Wait = struct {
        blocked: bool = false,

        fn confirm(ptr: *anyopaque, active_ctx: *anyopaque, lsn: u64, _: primary_mod.SyncPolicy) !void {
            const active: *primary_mod.Primary = @ptrCast(@alignCast(active_ctx));
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.blocked) return error.TestPublisherUnavailable;
            try active.standbyStatusUpdate("restore", active.identity.timeline_id, lsn, lsn);
        }
    };
    var wait = Wait{};
    if (query) try journal.createSlot("restore", 0);
    target.local_execution.replication_async_batch_mirror = @import("hot_standby/db_commit.zig").bindMirror(&journal, if (query) .{
        .sync_policy = .{ .mode = .remote_apply, .standby_names = &.{"restore"}, .failure_policy = .block },
        .sync_wait_ctx = &wait,
        .sync_wait_fn = Wait.confirm,
    } else .{});
    _ = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .begin }, .{});
    for (0..256) |_| {
        const page = try executeResident(alloc, &target, env, .{
            .scope = scope,
            .action = .import_page,
            .source = .{ .location = location, .artifact = artifact },
            .max_rows = 1,
        }, .{});
        if (page.phase == .imported) break;
    } else return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), apply.lineage_pages);

    const validated = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .validate }, .{});
    try std.testing.expectEqual(staging.Phase.validated, validated.phase);
    const publication_probe: Request = .{ .scope = scope, .action = .status, .published_receipt_only = true };
    try std.testing.expectError(error.RestoreStagingInProgress, executeResident(alloc, &target, env, publication_probe, .{}));

    const publication: Request = .{ .scope = scope, .action = .publish };
    const before_publish = journal.lastLsn();
    const publication_index = apply.index + 1;
    if (query) {
        // Withhold the configured acknowledgement after the publication
        // commits locally and reaches the journal. No retry or status probe
        // can release the coordinator while that obligation is outstanding.
        wait.blocked = true;
        defer wait.blocked = false;
        try std.testing.expectError(error.TestPublisherUnavailable, executeResident(alloc, &target, env, publication, .{}));
        var committed = (try target.restoreStagingStatus(alloc)).?;
        defer committed.deinit();
        try std.testing.expectEqual(staging.Phase.published, committed.value.phase);
        try std.testing.expectEqual(before_publish + 1, journal.lastLsn());
        try std.testing.expectError(error.TestPublisherUnavailable, executeResident(alloc, &target, env, publication_probe, .{}));
        try std.testing.expectError(error.TestPublisherUnavailable, executeResident(alloc, &target, env, .{ .scope = scope, .action = .status }, .{}));
        try std.testing.expectError(error.TestPublisherUnavailable, executeResident(alloc, &target, env, publication, .{}));
    }
    const published = try executeResident(alloc, &target, env, publication, .{});
    try std.testing.expectEqual(staging.Phase.published, published.phase);
    try std.testing.expectEqual(before_publish + 1, journal.lastLsn());
    const proposal_count = apply.index;
    try std.testing.expectEqual(publication_index, proposal_count);
    const observed = try executeResident(alloc, &target, env, publication_probe, .{});
    try std.testing.expectEqual(published.receipt, observed.receipt);
    try std.testing.expectEqual(published.rows, observed.rows);
    var wrong_scope = publication_probe;
    wrong_scope.scope.plan_digest[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, wrong_scope, .{}));
    try std.testing.expectEqual(proposal_count, apply.index);
    const effects = local.storage_db_replication_effects;
    const ingress = local.storage_db_replication_ingress;
    var replayed_lineage_pages: usize = 0;
    var replayed_audience_pages: usize = 0;
    for (1..journal.lastLsn() + 1) |lsn| {
        var entry = (try journal.log.entryAt(alloc, lsn)) orelse return error.TestUnexpectedResult;
        defer entry.deinit(alloc);
        var decoded = try effects.decodeBatchMutationRequest(alloc, entry.record);
        defer decoded.deinit();
        const control = decoded.value.request.restore_staging orelse return error.TestUnexpectedResult;
        if (control.carriesArtifactJournalPage()) {
            const query_page = query and control.carriesArtifactLineage();
            try std.testing.expectEqual(query_page, control.restoresQueryLineage());
            try std.testing.expectEqual(if (query_page) effects.ordered_restore_query_lineage_version else effects.ordered_restore_artifact_page_version, decoded.value.schema_version);
            try std.testing.expect(decoded.value.ordinary_raft_entry != null);
            if (control.carriesArtifactLineage()) replayed_lineage_pages += 1;
            if (control.carriesArtifactAudiences()) replayed_audience_pages += 1;
        }
        try ingress.applyRecord(&standby, entry.record);
        try ingress.applyRecord(&standby, entry.record);
    }
    try std.testing.expectEqual(apply.lineage_pages, replayed_lineage_pages);
    try std.testing.expect(replayed_audience_pages != 0);
    var standby_progress = (try standby.restoreStagingStatus(alloc)) orelse return error.TestUnexpectedResult;
    defer standby_progress.deinit();
    try std.testing.expectEqual(published.phase, standby_progress.value.phase);
    try std.testing.expectEqual(published.receipt, standby_progress.value.receipt());
    for ([_]*db.DB{ &target, &standby }) |owner| for ([_][]const u8{ "article:1", "article:2" }) |doc| {
        var restored = (try owner.readContextArtifactPublication(alloc, doc, producer.name)) orelse return error.TestUnexpectedResult;
        defer restored.deinit(alloc);
        try std.testing.expectEqualStrings(output, restored.payload);
        try std.testing.expect(std.mem.indexOf(u8, restored.manifest, "srv:12") != null);
        try std.testing.expect(std.mem.indexOf(u8, restored.manifest, "srv:11") == null);
        try std.testing.expect(std.mem.indexOf(u8, restored.manifest, "archive cut") == null);
        if (query) {
            var parsed = try lineage.decodeManifestAlloc(alloc, restored.manifest);
            defer parsed.deinit();
            try std.testing.expectEqual(@as(usize, 2), parsed.value().object.get("inputs").?.array.items.len);
            const restored_query = parsed.value().object.get("queries").?.array.items[0].object;
            try std.testing.expectEqualStrings("srv:12", restored_query.get("table_id").?.string);
            try std.testing.expectEqual(lineage.membershipDigest(&query_inputs), lineage.parseRevision(restored_query.get("membership").?.string).?);
            const document = try std.json.parseFromSlice(std.json.Value, alloc, content, .{});
            defer document.deinit();
            var binding = try contexts.bindForKeyAlloc(alloc, &target_declaration, doc, document.value);
            defer binding.deinit();
            try std.testing.expectEqual(binding.items[0].query_identity, lineage.parseRevision(restored_query.get("query_identity").?.string).?);
        }
        const passive = try lineage.archivedLineageKeyAlloc(alloc, doc, producer.name);
        defer alloc.free(passive);
        try std.testing.expectError(error.NotFound, owner.core.store.get(alloc, passive));
    };
}

test "restore owner verified decoder portable range binding is immutable and durable" {
    const alloc = std.testing.allocator;
    const range_state = @import("antfly_local_sources").storage_db_range_state;
    const materialization = @import("../api/restore_materialization.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const options: @import("antfly_local_sources").storage_lsm_backend.Options = .{ .read_runtime = @import("antfly_local_sources").storage_lsm_backend_storage_io.ReadRuntime.init(std.testing.io) };
    const expected: db.types.ByteRange = .{ .start = &.{ 0, 127, 255 }, .end = &.{ 1, 0, 128 } };
    {
        var backend = try @import("antfly_local_sources").storage_lsm_backend.Backend.open(alloc, root, options);
        defer backend.close();
        var store = try @import("antfly_local_sources").storage_docstore.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{ .name = "docs" }));
        defer store.close();
        try materialization.bindPortableDecoderRange(alloc, &store, expected);
        try materialization.bindPortableDecoderRange(alloc, &store, expected);
        try std.testing.expectError(error.RestoreStagingScopeChanged, materialization.bindPortableDecoderRange(alloc, &store, .{ .start = "", .end = "" }));
        try std.testing.expectError(error.RestoreStagingScopeChanged, materialization.bindPortableDecoderRange(alloc, &store, .{ .start = "z", .end = "a" }));
    }
    var reopened = try @import("antfly_local_sources").storage_lsm_backend.Backend.open(alloc, root, options);
    defer reopened.close();
    var store = try @import("antfly_local_sources").storage_docstore.DocStore.openRuntime(alloc, try reopened.runtimeStore(alloc, .{ .name = "docs" }));
    defer store.close();
    const range = try range_state.loadRange(alloc, &store);
    defer range_state.freeRange(alloc, range);
    try std.testing.expectEqualSlices(u8, expected.start, range.start);
    try std.testing.expectEqualSlices(u8, expected.end, range.end);
}

test "restore owner verified decoder peer rewrite certificate chunks survive reopen corruption cancellation and publication" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const source_path = try std.fmt.allocPrint(a, "{s}/source", .{root});
    const target_path = try std.fmt.allocPrint(a, "{s}/target", .{root});
    const cache_path = try std.fmt.allocPrint(a, "{s}/decoder", .{root});
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = std.testing.io });
    defer runtime.deinit();
    const source_ns: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace = .{ .table_id = 11, .shard_id = 12, .range_id = 12 };
    const target_ns: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 22 };
    const source_options: db.OpenOptions = .{ .backend_runtime = &runtime, .identity_namespace = source_ns, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false };
    const keyring_path = try std.fs.path.join(a, &.{ root, "peer-keys.json" });
    {
        const file = try std.Io.Dir.cwd().createFile(std.testing.io, keyring_path, .{ .permissions = .fromMode(0o600) });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, "{\"active\":\"peer\",\"keys\":[{\"id\":\"peer\",\"key\":\"1234123412341234123412341234123412341234123412341234123412341234\"}]}");
    }
    var keys: @import("antfly_local_sources").common_secret_keyring.Keyring = .{ .alloc = alloc, .io = std.testing.io, .path = keyring_path };
    const target_options: db.OpenOptions = .{
        .backend_runtime = &runtime,
        .identity_namespace = target_ns,
        .primary_backend = .{ .lsm = .{ .directory_key = .{ .io = std.testing.io, .provider = keys.provider(), .owner = "peer-target" } } },
        .start_optional_runtimes = false,
        .start_index_workers = false,
    };
    var source = try db.DB.open(alloc, source_path, source_options);
    defer source.close();
    const schema_json = "{\"version\":1,\"storage_mode\":\"document\"}";
    try source.setSchemaJson(alloc, schema_json);
    const padding = try a.alloc(u8, 3 * 1024 * 1024);
    var random = std.Random.DefaultPrng.init(71942);
    for (padding) |*byte| byte.* = 'a' + random.random().uintLessThan(u8, 26);
    const document = try std.fmt.allocPrint(a, "{{\"padding\":\"{s}\"}}", .{padding});
    try @import("server_db_adapter.zig").applyOrdered(&source, .{ .writes = &.{.{ .key = "a", .value = document }}, .timestamp_ns = 123 }, .{ .term = 1, .index = 1 });
    const identity = try source.relationalTopologyIdentity();
    const source_scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope = .{
        .fence = .{ .role = .rewrite_source, .transition_id = 1, .attempt = 1, .owner_group_id = 12, .peer_group_id = 22, .namespace = source_ns, .admission_epoch = identity.next_epoch, .catalog_digest = identity.catalog_digest },
        .receiver_namespace = target_ns,
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    try @import("server_db_adapter.zig").applyOrdered(&source, .{ .online_source = .{ .admit = .{ .scope = source_scope, .limit = @import("antfly_local_sources").storage_retained_effects.default_limit } } }, .{ .term = 1, .index = 2 });
    const certificate = try source.prepareOnlineSourcePublication(source_scope, .none);
    try @import("server_db_adapter.zig").applyOrdered(&source, .{ .online_source = .{ .publish_certificate = .{ .scope = source_scope, .certificate = certificate } } }, .{ .term = 1, .index = 3 });
    const transfer = @import("antfly_local_sources").storage_db_source_artifact_transfer;
    const descriptor = try transfer.describe(&source, source_scope, .none);
    try std.testing.expect(descriptor.total_bytes > transfer.max_chunk_bytes);
    var program = try @import("antfly_local_sources").storage_db_relational_rewrite_staging.ProgramSet.initDocumentPreservation(alloc, schema_json);
    defer program.deinit();
    const binding: @import("antfly_local_sources").storage_db_relational_rewrite_contract.Binding = .{ .program_digest = program.identity, .retained_pin = source_scope.pin(), .snapshot_certificate = try certificate.digest(), .retained_epoch = 1, .retained_start = certificate.cut.retained_start, .source_applied_index = certificate.cut.applied_index, .source_scope = source_scope };
    const artifact: metadata_staging.SourceArtifact = .{ .target_group_id = 22, .source_namespace = source_ns, .format = .portable, .snapshot_path = "source.afb2", .artifact_size_bytes = descriptor.total_bytes, .artifact_sha256 = try certificate.digest(), .rewrite = binding };
    const scope: staging.Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = artifact.artifact_sha256, .source_descriptor_digest = try artifact.digest(alloc), .source_namespace = source_ns, .target_namespace = target_ns, .target_schema_digest = program.target_runtime_digest, .rewrite = binding };
    var target = try db.DB.open(alloc, target_path, target_options);
    var target_open = true;
    defer if (target_open) target.close();
    try target.setSchemaJson(alloc, schema_json);
    try target.reserveRestoreStagingScoped(alloc, scope);
    const Apply = struct {
        target: *db.DB,
        scope_digest: [32]u8,
        index: u64 = 0,
        fn propose(ptr: *anyopaque, value: db.types.BatchRequest, context: operation.RequestContext) !void {
            try context.ensureActive();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var batch = value;
            batch.restore_staging_scope = self.scope_digest;
            self.index += 1;
            try @import("server_db_adapter.zig").applyOrdered(&self.target, batch, .{ .term = 1, .index = self.index });
        }
    };
    var apply: Apply = .{ .target = &target, .scope_digest = scope.digest() };
    const env: Environment = .{ .io = std.testing.io, .runtime = &runtime, .location_options = .{}, .cache_path = cache_path, .source_byte_budget = transfer.max_chunk_bytes, .proposer = .{ .ptr = &apply, .propose = Apply.propose } };
    var request: Request = .{ .scope = scope, .action = .import_page, .source = .{ .location = "", .artifact = artifact, .peer_descriptor = descriptor }, .rewrite = .{ .preserve_document = true, .source_schemas = &.{schema_json}, .target_schema = schema_json, .program_digest = program.identity } };
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, executeResident(alloc, &target, env, request, .{ .cancellation = .fromAtomic(&canceled) }));
    var wrong = request;
    wrong.source.?.peer_descriptor.?.certificate.cut.applied_index += 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, wrong, .{}));
    // First import admits exactly one durable command without opening the
    // source. Replaying an ambiguously acknowledged admission advances the
    // same scope instead of adding a second begin to Raft.
    const admitted = try executeResident(alloc, &target, env, request, .{});
    try std.testing.expectEqual(.importing, admitted.phase);
    try std.testing.expect(!admitted.rewrite.?.snapshot_complete);
    try std.testing.expectEqual(@as(u64, 1), apply.index);
    try std.testing.expectEqual(@as(u64, 0), target.rewrite_program_cache.compilations);
    var response = try executeResident(alloc, &target, env, request, .{});
    try std.testing.expectEqual(@as(u64, 1), apply.index);
    try std.testing.expectEqual(@as(u64, 1), target.rewrite_program_cache.compilations);
    try std.testing.expectEqual(@as(u64, 0), response.source_next_offset);
    var chunk_count: usize = 0;
    while (response.source_next_offset < descriptor.total_bytes) {
        var bytes = try transfer.read(&source, alloc, descriptor, response.source_next_offset, .none);
        defer bytes.deinit(alloc);
        const encoded = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(bytes.data.len));
        defer alloc.free(encoded);
        request.source_chunk = .{ .offset = bytes.offset, .data_base64 = std.base64.standard.Encoder.encode(encoded, bytes.data), .digest = bytes.digest };
        const status_read = request.statusRead();
        try status_read.validate(22);
        try std.testing.expect(status_read.source == null and status_read.source_chunk == null and status_read.rewrite == null and status_read.rewrite_tail == null and status_read.rewrite_finish == null);
        if (chunk_count == 0) {
            request.source_chunk.?.digest[0] ^= 1;
            try std.testing.expectError(error.SourceSnapshotCorrupt, executeResident(alloc, &target, env, request, .{}));
            request.source_chunk.?.digest[0] ^= 1;
        }
        const wire = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(wire);
        var decoded = try std.json.parseFromSlice(Request, alloc, wire, .{});
        defer decoded.deinit();
        response = try executeResident(alloc, &target, env, decoded.value, .{});
        try std.testing.expectEqual(bytes.offset + bytes.data.len, response.source_next_offset);
        const replay = try executeResident(alloc, &target, env, decoded.value, .{});
        try std.testing.expectEqual(@as(u64, 1), target.rewrite_program_cache.compilations);
        try std.testing.expectEqual(response.source_next_offset, replay.source_next_offset);
        try std.testing.expectEqual(@as(u64, 0), response.rows);
        if (chunk_count == 0) {
            target.close();
            target_open = false;
            target = try db.DB.open(alloc, target_path, target_options);
            target_open = true;
            request.source_chunk = null;
            const peer_receipt_path = try std.fmt.allocPrint(a, "{s}.materializing/peer.progress", .{cache_path});
            const peer_receipt = try native_backup.readFileAlloc(alloc, std.testing.io, peer_receipt_path, 121);
            defer alloc.free(peer_receipt);
            peer_receipt[peer_receipt.len - 1] ^= 1;
            _ = try native_backup.writeFileDurable(std.testing.io, peer_receipt_path, peer_receipt);
            try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, executeResident(alloc, &target, env, request, .{}));
            peer_receipt[peer_receipt.len - 1] ^= 1;
            _ = try native_backup.writeFileDurable(std.testing.io, peer_receipt_path, peer_receipt);
            var empty_storage: [0]u8 = .{};
            var failing = std.heap.FixedBufferAllocator.init(&empty_storage);
            try std.testing.expectError(error.OutOfMemory, executeResident(failing.allocator(), &target, env, request, .{}));
            response = try executeResident(alloc, &target, env, request, .{});
            try std.testing.expectEqual(bytes.offset + bytes.data.len, response.source_next_offset);
        }
        chunk_count += 1;
    }
    request.source_chunk = null;
    const raw_path = try std.fmt.allocPrint(a, "{s}.materializing/source.afb", .{cache_path});
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(std.testing.io, raw_path, .{}));
    const protected_path = try std.fmt.allocPrint(a, "{s}.materializing/source.afb.enc", .{cache_path});
    const protected_bytes = try native_backup.readFileAlloc(alloc, std.testing.io, protected_path, 16 * 1024 * 1024);
    defer alloc.free(protected_bytes);
    try std.testing.expect(protected_bytes.len > descriptor.total_bytes);
    protected_bytes[0] ^= 1;
    _ = try native_backup.writeFileDurable(std.testing.io, protected_path, protected_bytes);
    try std.testing.expectError(error.SourceSnapshotCorrupt, executeResident(alloc, &target, env, request, .{}));
    protected_bytes[0] ^= 1;
    _ = try native_backup.writeFileDurable(std.testing.io, protected_path, protected_bytes);
    _ = try executeResident(alloc, &target, env, request, .{});
    const verifier_path = try std.fmt.allocPrint(a, "{s}.materializing/source.verify", .{cache_path});
    const verifier_bytes = try native_backup.readFileAlloc(alloc, std.testing.io, verifier_path, 32 * 1024);
    defer alloc.free(verifier_bytes);
    try std.testing.expect(!std.mem.startsWith(u8, verifier_bytes, "ASV1"));
    verifier_bytes[0] ^= 1;
    _ = try native_backup.writeFileDurable(std.testing.io, verifier_path, verifier_bytes);
    try std.testing.expectError(error.SourceSnapshotCorrupt, executeResident(alloc, &target, env, request, .{}));
    verifier_bytes[0] ^= 1;
    _ = try native_backup.writeFileDurable(std.testing.io, verifier_path, verifier_bytes);

    const work_root = try std.fmt.allocPrint(a, "{s}.materializing", .{cache_path});
    const index_path = try std.fs.path.join(a, &.{ work_root, "source.verify.index" });
    const spool_mod = @import("../api/restore_spool.zig");
    const cursor_domain = "antfly/restore/spool/peer-verifier/v1";
    const wrong_version = try a.alloc(u8, verifier_bytes.len);
    const blobs: u64 = downgraded: {
        var cursor_owner: [64]u8 = undefined;
        var spool = try spool_mod.Spool.open(a, env.io, work_root, descriptor.total_bytes, restoreSpoolKey(&target, scope, &cursor_owner));
        defer spool.deinit();
        const cursor = try a.alloc(u8, verifier_bytes.len - spool_mod.overhead);
        try spool.cipher.?.openAt(cursor_domain, 0, &scope.digest(), verifier_bytes, cursor);
        const parsed_cursor = try std.json.parseFromSliceLeaky(std.json.Value, a, cursor, .{});
        const version = std.mem.indexOf(u8, cursor, "\"version\":3") orelse return error.TestUnexpectedResult;
        cursor[version + "\"version\":".len] = '2';
        try spool.cipher.?.sealAt(env.io, cursor_domain, 0, &scope.digest(), cursor, wrong_version);
        break :downgraded @intCast(parsed_cursor.object.get("blobs").?.integer);
    };
    const before = try native_backup.statRegularFile(env.io, index_path);
    _ = try native_backup.writeFileDurable(env.io, verifier_path, wrong_version);
    try std.testing.expectError(error.SourceFileChanged, executeResident(alloc, &target, env, request, .{}));
    const after = try native_backup.statRegularFile(env.io, index_path);
    try std.testing.expectEqual(before.inode, after.inode);
    try std.testing.expectEqual(before.size, after.size);
    try std.testing.expectEqualDeep(before.mtime, after.mtime);
    _ = try native_backup.writeFileDurable(env.io, verifier_path, verifier_bytes);

    {
        const index = try std.Io.Dir.cwd().openFile(env.io, index_path, .{ .mode = .read_write });
        defer index.close(env.io);
        var first: [1]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), try index.readPositionalAll(env.io, &first, 0));
        try index.writePositionalAll(env.io, &.{first[0] ^ 1}, 0);
        for (0..64) |_| {
            _ = executeResident(alloc, &target, env, request, .{}) catch |err| {
                try std.testing.expectEqual(error.SourceSnapshotCorrupt, err);
                break;
            };
        } else return error.TestUnexpectedResult;
        try index.writePositionalAll(env.io, &first, 0);
        _ = try native_backup.writeFileDurable(env.io, verifier_path, verifier_bytes);

        // Simulate an interrupted write before the footer cursor advances.
        // The initialized blob records span 40 payload and 40 tag/nonce
        // bytes each; the first unacknowledged locator follows them.
        try index.writePositionalAll(env.io, &.{ 0x88, 0x42 }, blobs * (40 + spool_mod.overhead));
    }
    test_fail_after_source_stage_rename = true;
    var saw_publication_crash = false;
    for (0..1000) |_| {
        response = executeResident(alloc, &target, env, request, .{}) catch |err| {
            if (err != error.InjectedSourceStageRenameFailure) return err;
            saw_publication_crash = true;
            const stage_path = try @import("../api/restore_materialization.zig").stagePath(a, cache_path, scope);
            const key = @import("antfly_local_sources").common_directory_key;
            const key_path = try std.fs.path.join(a, &.{ stage_path, key.basename });
            const envelope = try native_backup.readFileAlloc(a, std.testing.io, key_path, key.max_envelope_bytes);
            var scratch_owner: [64]u8 = undefined;
            var material = try key.open(a, restoreSpoolKey(&target, scope, &scratch_owner).?, envelope);
            material.deinit();
            target.close();
            target_open = false;
            target = try db.DB.open(alloc, target_path, target_options);
            target_open = true;
            continue;
        };
        try std.testing.expectEqual(@as(u64, 1), target.rewrite_program_cache.compilations);
        if (response.rewrite.?.snapshot_complete) break;
    } else return error.TestUnexpectedResult;
    try std.testing.expect(saw_publication_crash);
    const snapshot_index = apply.index;
    target.rewrite_program_cache.evict(env.io);
    const replay = try executeResident(alloc, &target, env, request, .{});
    try std.testing.expect(replay.rewrite.?.snapshot_complete);
    try std.testing.expectEqual(snapshot_index, apply.index);
    try std.testing.expectEqual(@as(u64, 1), target.rewrite_program_cache.compilations);
    const copied = (try target.get(alloc, "a")).?;
    defer alloc.free(copied);
    try std.testing.expectEqualSlices(u8, document, copied);
    try std.testing.expectEqual(descriptor.total_bytes, response.source_next_offset);
    // Snapshot completion releases the decoder before tail/status takes an
    // exclusive source-generation transition.
    try std.testing.expect(target.restore_decoder_cache.decoder == null);
    _ = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .cancel }, .{});
    try std.testing.expect(target.rewrite_program_cache.entry == null);
    try std.testing.expect(target.restore_decoder_cache.decoder == null);
    try std.testing.expect(!try generation.hasPublishedGenerationReadWithIo(cache_path, std.testing.io));
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, request, .{}));
}

fn requireRepositorySchema(alloc: std.mem.Allocator, decoder: *db.DB, artifact: @import("../metadata/restore_staging.zig").SourceArtifact) !void {
    if (artifact.repository_schema_digest) |expected| try decoder.requireRestoreRepositorySchema(alloc, expected);
}

test "restore owner canceled empty voter fences encrypted posting WAL before release and retries the same receipt" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"a","keys":[{"id":"a","key":"abababababababababababababababababababababababababababababababab"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys", alloc);
    defer alloc.free(key_path);
    const path = try std.fs.path.join(alloc, &.{ std.fs.path.dirname(key_path).?, "target" });
    defer alloc.free(path);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = io });
    defer runtime.deinit();
    var keys: @import("antfly_local_sources").common_secret_keyring.Keyring = .{ .alloc = alloc, .io = io, .path = key_path };
    var target = try db.DB.open(alloc, path, .{
        .backend_runtime = &runtime,
        .identity_namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 22 },
        .primary_backend = .{ .lsm = .{ .directory_key = .{ .io = io, .provider = keys.provider(), .owner = "hidden-target", .index_format = .graph } } },
        .start_optional_runtimes = false,
        .start_index_workers = false,
    });
    defer target.close();
    try target.setSchemaJson(alloc, "{}");
    const schema = try @import("antfly_local_sources").storage_schema.serializeSchema(alloc, target.core.schema orelse .{});
    defer alloc.free(schema);
    const scope: staging.Scope = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .source_artifact_digest = @splat(3),
        .source_namespace = .{ .table_id = 11, .shard_id = 12, .range_id = 12 },
        .target_namespace = target.core.identity_namespace,
        .target_schema_digest = staging.digest(schema),
    };
    const bootstrap: staging.OwnerBootstrap = .{
        .scope = scope,
        .table_name = "hidden",
        .schema_json = "{}",
        .indexes_json = "{\"profiles\":{\"type\":\"embeddings\",\"field\":\"embedding\",\"dimension\":2,\"external\":true}}",
        .byte_range = .{ .start = "", .end = "" },
    };
    try target.core.index_manager.addAllNoBackfill(target.core.store, &.{.{
        .name = "profiles",
        .kind = .dense_vector,
        .config_json = "{\"field\":\"embedding\",\"dims\":2,\"external\":true}",
    }});
    const dense = target.core.index_manager.denseIndex("profiles").?;
    const index = dense.index;
    index.setExperimentalPostingAuthorityTransitionPermitted(false);
    try index.finalizeExperimentalPostingGenerationAtAppliedSequence(0, .{ .flatten = false, .make_authoritative = false });
    var projection = index.projectionCheckpointMetadata();
    projection.generation += 1;
    try index.saveProjectionCheckpointMetadata(projection);
    projection.generation += 1;
    try index.saveProjectionCheckpointMetadata(projection);
    const store = &index.experimental_posting_write_store.?;
    const floor = store.wal_committed_bytes;
    try std.testing.expect(store.wal_protection != null and floor > store.checkpoint.?.wal_committed_bytes);
    try target.reserveRestoreStagingScoped(alloc, scope);
    try target.installRestoreStagingBootstrap(alloc, bootstrap);
    try std.testing.expectEqual(floor, store.checkpoint.?.wal_committed_bytes);

    projection.generation += 1;
    try index.saveProjectionCheckpointMetadata(projection);
    const committed = store.wal_committed_bytes;
    try std.testing.expect(committed > floor);
    const entry: db.OrderedApplyReceipt = .{ .term = 1, .index = 1 };
    const finish: @FieldType(staging.Control, "finish") = .{ .scope = scope.digest(), .phase = .canceled };
    try @import("server_db_adapter.zig").applyOrdered(&target, .{
        .restore_staging_scope = scope.digest(),
        .restore_staging = .{ .finish = finish },
    }, entry);

    try releaseAppliedSource(alloc, &target, finish, .{ .term = 2, .index = 1 });
    var other = finish;
    other.scope[0] ^= 1;
    try releaseAppliedSource(alloc, &target, other, entry);
    var changed = bootstrap;
    changed.table_name = "another-target";
    try std.testing.expectError(error.RestoreStagingScopeChanged, target.installRestoreStagingBootstrap(alloc, changed));
    {
        try std.testing.expect(dense.apply_mutex.tryLock());
        defer dense.apply_mutex.unlock();
        try std.testing.expectError(error.WriterLocked, target.installRestoreStagingBootstrap(alloc, bootstrap));
        try std.testing.expectError(error.RaftApplyWriterUnavailable, releaseAppliedSource(alloc, &target, finish, entry));
    }
    {
        store.poisoned = true;
        defer store.poisoned = false;
        try std.testing.expectError(error.PostingStoreRequiresReopen, releaseAppliedSource(alloc, &target, finish, entry));
    }
    try std.testing.expectEqual(floor, store.checkpoint.?.wal_committed_bytes);
    try releaseAppliedSource(alloc, &target, finish, entry);
    try releaseAppliedSource(alloc, &target, finish, entry);
    try std.testing.expectEqual(committed, store.checkpoint.?.wal_committed_bytes);
    try std.testing.expectEqual(committed, store.wal_committed_bytes);
    try std.testing.expect(!index.experimentalPostingWalAuthoritative());
    try std.testing.expectEqual(entry, (try target.orderedApplyReceipt()).?);
    const cache = try sourceCachePath(alloc, &target, scope);
    defer alloc.free(cache);
    try std.testing.expect(!try restoreFilePresent(alloc, io, cache, "."));
}

test "restore owner verified decoder authenticates an encrypted native checkpoint across reopen" {
    try testVerifiedDecoderOrigin(false, false, true, .bounded);
}

test "restore owner verified decoder protects portable staging across reopen" {
    try testVerifiedDecoderOrigin(true, false, true, .bounded);
}

fn testFollowerRelease(alloc: std.mem.Allocator, env: Environment, target: *db.DB, scope: staging.Scope) !void {
    // Simulate the importing voter missing the final owner RPC. Its durable
    // progress and ordered receipt are from the real encrypted restore.
    const spool = @import("../api/restore_spool.zig");
    var owner: [64]u8 = undefined;
    const key = restoreSpoolKey(target, scope, &owner) orelse return error.TestUnexpectedResult;
    const root = try sourceCachePath(alloc, target, scope);
    defer alloc.free(root);
    const work = try std.fmt.allocPrint(alloc, "{s}.materializing", .{root});
    defer alloc.free(work);
    for ([_][]const u8{ root, work }) |path| {
        try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(env.io, path);
        var source = try spool.Spool.open(alloc, env.io, path, 3, key);
        defer source.deinit();
        _ = try source.append(0, "row", &.{});
        try source.file.sync(env.io);
    }
    const entry = (try target.orderedApplyReceipt()) orelse return error.TestUnexpectedResult;
    const finish: @FieldType(staging.Control, "finish") = .{ .scope = scope.digest(), .phase = .published };
    var stale = entry;
    stale.index -= 1;
    try releaseAppliedSource(alloc, target, finish, stale);
    stale = entry;
    stale.term += 1;
    try releaseAppliedSource(alloc, target, finish, stale);
    var other = finish;
    other.scope[0] ^= 1;
    try releaseAppliedSource(alloc, target, other, entry);
    try releaseAppliedSource(alloc, target, .{ .scope = scope.digest(), .phase = .canceled }, entry);
    try std.testing.expect(try restoreFilePresent(alloc, env.io, root, spool.key_name));
    try std.testing.expect(try restoreFilePresent(alloc, env.io, work, spool.key_name));
    {
        // Interruption between exchanges must not discard the work tree.
        var busy = try generation.beginProcessExclusiveWithRuntimeAndIo(work, env.runtime, env.io);
        defer busy.deinit();
        try std.testing.expectError(error.GenerationTransitionActive, releaseAppliedSource(alloc, target, finish, entry));
        try std.testing.expect(try restoreFilePresent(alloc, env.io, root, "restore-source.released"));
        try std.testing.expect(try restoreFilePresent(alloc, env.io, work, spool.key_name));
    }
    var follower = env;
    follower.cache_path = root;
    _ = try executeResident(alloc, target, follower, .{ .scope = scope, .action = .status, .published_receipt_only = true }, .{});
    for ([_][]const u8{ root, work }) |path| {
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, path, spool.key_name));
        const marker = try std.fs.path.join(alloc, &.{ path, "restore-source.released" });
        defer alloc.free(marker);
        const bytes = try native_backup.readFileAlloc(alloc, env.io, marker, 64);
        defer alloc.free(bytes);
        try std.testing.expectEqualSlices(u8, &scope.digest(), bytes);
    }
    try releaseAppliedSource(alloc, target, finish, entry);
    try std.testing.expectEqual(entry, (try target.orderedApplyReceipt()).?);
    try std.testing.expectError(error.RestoreStagingScopeChanged, requireActiveSource(alloc, target, scope));
}

fn testInterruptedRelease(alloc: std.mem.Allocator, env: Environment, target: *db.DB, scope: staging.Scope) !void {
    const spool = @import("../api/restore_spool.zig");
    var scoped_owner: [64]u8 = undefined;
    const key = restoreSpoolKey(target, scope, &scoped_owner) orelse return error.TestUnexpectedResult;
    // Retired files are deleted inline, so their absence can be asserted.
    var inline_runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .manual, .filesystem_io = env.io });
    defer inline_runtime.deinit();
    for ([_]bool{ true, false }) |prepared| {
        var work = env.sourceLocation();
        work.runtime = &inline_runtime;
        const root = try std.fmt.allocPrint(alloc, "{s}.release-{s}", .{ env.cache_path, if (prepared) "prepared" else "committed" });
        defer alloc.free(root);
        work.cache_path = root;
        try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(env.io, root);
        {
            var source = try spool.Spool.open(alloc, env.io, root, 3, key);
            defer source.deinit();
            _ = try source.append(0, "row", &.{});
            try source.file.sync(env.io);
        }
        const retired = interrupted: {
            var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(root, work.runtime, env.io);
            defer transition.deinit();
            var candidate = try transition.beginStaging();
            defer candidate.deinit();
            const marker = try std.fs.path.join(alloc, &.{ candidate.path(), "restore-source.released" });
            defer alloc.free(marker);
            _ = try native_backup.writeFileDurable(env.io, marker, &scope.digest());
            const old = try alloc.dupe(u8, candidate.path());
            errdefer alloc.free(old);
            if (prepared) {
                _ = try candidate.publishPrepared();
                candidate.abandonForCrashForTest();
            } else {
                generation.failNextPublishedParentSyncForTest();
                try std.testing.expectEqual(generation.PublicationOutcome.durability_uncertain, try candidate.publish());
            }
            break :interrupted old;
        };
        defer alloc.free(retired);
        var other = scope;
        other.plan_digest[0] ^= 1;
        try std.testing.expectError(error.RestoreStagingScopeChanged, releaseSourceAt(alloc, work, other));
        try std.testing.expect(try restoreFilePresent(alloc, env.io, retired, spool.key_name));
        if (!prepared) {
            generation.failNextReconciliationSyncForTest();
            try std.testing.expectError(error.RestoreSourceDurabilityUncertain, releaseSourceAt(alloc, work, scope));
            try std.testing.expect(try restoreFilePresent(alloc, env.io, retired, spool.key_name));
        }
        try releaseSourceAt(alloc, work, scope);
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, retired, spool.key_name));
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, root, spool.key_name));
        try std.testing.expect(try restoreFilePresent(alloc, env.io, root, "restore-source.released"));
        try releaseSourceAt(alloc, work, scope);
    }
}

fn testVerifiedDecoder(comptime portable: bool) !void {
    return testVerifiedDecoderOrigin(portable, false, false, .bounded);
}

test "restore owner verified decoder keeps the spool dependency after its parent closes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const local = @import("antfly_local_sources");
    const spool = @import("../api/restore_spool.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","cipher":"aes256-gcm"}]}
    });
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const key_path = try std.fs.path.join(a, &.{ root, "ring.json" });
    defer a.free(key_path);
    const segment = try std.fs.path.join(a, &.{ root, "segment.enc" });
    defer a.free(segment);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const key = local.common_directory_key.Managed{ .io = io, .provider = ring.provider(), .owner = "restore-1" };
    const child = struct {
        fn open(alloc: std.mem.Allocator, tree_path: []const u8, file: []const u8, managed: local.common_directory_key.Managed, read_only: bool) !spool.Spool {
            var tree = try spool.openCipher(alloc, managed.io, tree_path, file, managed);
            defer tree.deinit();
            return spool.Spool.openTreeFile(alloc, managed.io, file, 0, &tree, "same-member", read_only);
        }
    };
    var writer = try child.open(a, root, segment, key, false);
    defer writer.deinit();
    const receipt = writer.cipher.?.registration.value;
    try std.testing.expectEqualStrings(key.owner, receipt.identity.key);
    try std.testing.expectEqualStrings("a", receipt.key_id);
    var reader = try child.open(a, root, segment, key, true);
    defer reader.deinit();
    try std.testing.expect(receipt.eql(reader.cipher.?.registration.value));
    var tag: [spool.overhead]u8 = undefined;
    try writer.cipher.?.sealAt(io, "spool-child-test", 0, &[0]u8{}, &.{}, &tag);
    try reader.cipher.?.openAt("spool-child-test", 0, &[0]u8{}, &tag, &.{});
}

test "restore owner verified decoder protects a legacy portable archive and rejects a damaged spool before publication" {
    try testVerifiedDecoderOrigin(true, false, true, .single_pass);
}

test "restore owner verified decoder imports a legacy native logical snapshot into an encrypted decoder" {
    try testVerifiedDecoderOrigin(false, false, true, .single_pass);
}

test "restore owner verified decoder imports a sealed legacy native logical snapshot into an encrypted decoder" {
    try testVerifiedDecoderOrigin(false, false, true, .sealed_logical);
}

test "restore owner verified decoder rejects a different seal inside a verified legacy native tree" {
    try testVerifiedDecoderOrigin(false, false, true, .logical_wrong_receipt);
}

test "restore owner verified decoder requires the seal receipt for a legacy native tree" {
    try testVerifiedDecoderOrigin(false, false, true, .logical_missing_receipt);
}

test "restore owner verified decoder resumes an encrypted pinned native logical repository restore" {
    try testVerifiedDecoderOrigin(false, true, true, .pinned_logical);
}

test "restore owner verified decoder resumes a pinned native logical repository restore without a keyring" {
    try testVerifiedDecoderOrigin(false, true, false, .pinned_logical);
}

test "restore owner verified decoder upgrades an in-flight legacy checkpoint with encrypted source vectors" {
    try testVerifiedDecoderOrigin(false, false, true, .legacy_native_vectors);
}

test "restore owner verified decoder stages legacy plaintext source-vector blocks as ciphertext" {
    try testVerifiedDecoderOrigin(false, false, true, .legacy_plain_vectors);
}

test "restore owner verified decoder stages vectors from a pinned logical archive as ciphertext" {
    try testVerifiedDecoderOrigin(false, true, true, .pinned_logical_vectors);
}

test "restore owner verified decoder resumes an in-flight legacy logical archive with external vectors" {
    try testVerifiedDecoderOrigin(false, true, true, .legacy_logical_vectors);
}

test "restore owner verified decoder seals external vectors from an unmanifested logical archive" {
    try testVerifiedDecoderOrigin(false, false, true, .sealed_unmanifested_vectors);
}

test "restore owner verified decoder encrypts physical plaintext checkpoints across staging and reopen" {
    try testVerifiedDecoderOrigin(false, false, true, .plain_primary);
}

const DecoderOriginTestMode = enum { bounded, plain_primary, single_pass, sealed_logical, logical_wrong_receipt, logical_missing_receipt, pinned_logical, legacy_native_vectors, legacy_plain_vectors, pinned_logical_vectors, legacy_logical_vectors, sealed_unmanifested_vectors };

fn expectKeylessDecoderRefused(alloc: std.mem.Allocator, env: Environment, target: *db.DB, request: Request, original: []const u8) !void {
    const materialization = @import("../api/restore_materialization.zig");
    try std.testing.expectError(error.LsmDirectoryKeyMissing, executeResident(alloc, target, env, request, .{}));
    try std.testing.expect(try materialization.hasScope(alloc, env.io, original, request.scope));
    try std.testing.expect(!try restoreFilePresent(alloc, env.io, original, "directory.key"));
    if (!std.mem.eql(u8, original, env.cache_path))
        try std.testing.expect(!try materialization.hasScope(alloc, env.io, env.cache_path, request.scope));
    try std.testing.expect(target.restore_decoder_cache.decoder == null);
    var status = (try target.restoreStagingStatus(alloc)).?;
    defer status.deinit();
    try std.testing.expectEqual(staging.Phase.importing, status.value.phase);
    try std.testing.expectEqual(@as(u64, 0), status.value.rows);
}

// Reproduce the v0.3.12 plaintext layout independently of the protected
// target. A valid scope and a readable decoder cannot authorize adoption.
fn testReleasedDecoderCuts(alloc: std.mem.Allocator, env: Environment, target: *db.DB, request: Request, root: []u8, artifact_path: []const u8) !void {
    const materialization = @import("../api/restore_materialization.zig");
    const fs = @import("antfly_runtime_fs").fs_paths;
    const artifact = request.source.?.artifact;
    var previous = env;
    const live = try std.fmt.allocPrint(alloc, "{s}.previous", .{env.cache_path});
    defer alloc.free(live);
    previous.cache_path = live;
    if (artifact.native_manifest_size_bytes == 0) {
        // A logical decoder has no physical manifest from which to infer a key.
        var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(live, env.runtime, env.io);
        defer transition.deinit();
        try publishSinglePassDecoder(alloc, previous, &transition, request.scope, null, .{
            .format = .native,
            .source_path = artifact_path,
            .expected_namespace = request.scope.source_namespace,
            .owner_range = target.core.byteRange(),
            .cohort_seal = artifact.cohort_seal,
            .cancellation = .none,
        }, null, .{});
    } else {
        const work = try std.fmt.allocPrint(alloc, "{s}.materializing", .{live});
        defer alloc.free(work);
        const files = try std.fs.path.join(alloc, &.{ work, "files" });
        defer alloc.free(files);
        const stage = try materialization.stagePath(alloc, live, request.scope);
        defer alloc.free(stage);
        var location: backups.BackupLocation = .{ .file = root };
        for (0..200) |_| {
            var manifest = (try materialization.step(alloc, env.io, &location, artifact, request.scope, work, .none)) orelse continue;
            manifest.deinit();
            break;
        } else return error.SourceMaterializationDidNotConverge;
        // The released writer retained the manifest only beside progress.
        const extra = try std.fs.path.join(alloc, &.{ files, materialization.retained_native_manifest });
        defer alloc.free(extra);
        try std.Io.Dir.cwd().deleteFile(env.io, extra);
        var decoder = try db.DB.open(alloc, files, transportedDecoderOptions(env, request.scope));
        decoder.close();
        const marker = try std.fs.path.join(alloc, &.{ files, "restore-source.scope" });
        defer alloc.free(marker);
        _ = try native_backup.writeFileDurable(env.io, marker, &request.scope.digest());
        try fs.syncDirPortable(env.io, files);
        try expectKeylessDecoderRefused(alloc, previous, target, request, files);
        try materialization.installDurableTree(alloc, env.io, work, stage, request.scope);
        try expectKeylessDecoderRefused(alloc, previous, target, request, stage);
        var transition = try generation.beginProcessExclusiveWithRuntimeAndIo(live, env.runtime, env.io);
        defer transition.deinit();
        var candidate = try transition.adoptDurableStaging(stage);
        defer candidate.deinit();
        try std.testing.expectEqual(generation.PublicationOutcome.durable, try candidate.publish());
    }
    try expectKeylessDecoderRefused(alloc, previous, target, request, live);
}

// The clear transfer writer still emits the v0.3.12 v1 JSON checkpoint
// with an unkeyed checksum. A protected owner must never trust its prefix.
fn testInterruptedPlaintextDownload(alloc: std.mem.Allocator, env: Environment, target: *db.DB, root: []u8, work: []const u8, request: Request) ![]u8 {
    const materialization = @import("../api/restore_materialization.zig");
    const io = env.io;
    const artifact = request.source.?.artifact;
    const scope = request.scope;
    var location: backups.BackupLocation = .{ .file = root };
    if (try materialization.stepWithBudget(alloc, io, &location, artifact, null, scope, work, null, .none, 1)) |complete| {
        var finished = complete;
        finished.deinit();
        return error.TestUnexpectedResult;
    }
    const progress = try std.fs.path.join(alloc, &.{ work, "progress" });
    defer alloc.free(progress);
    const bytes = try native_backup.readFileAlloc(alloc, io, progress, 4096);
    defer alloc.free(bytes);
    try std.testing.expect(bytes.len > 32);
    const raw = bytes[0 .. bytes.len - 32];
    try std.testing.expectEqualSlices(u8, &staging.digest(raw), bytes[raw.len..]);
    var cursor = try std.json.parseFromSlice(struct { version: u8, scope: staging.Digest }, alloc, raw, .{ .ignore_unknown_fields = true });
    defer cursor.deinit();
    try std.testing.expectEqual(@as(u8, 1), cursor.value.version);
    try std.testing.expectEqual(scope.digest(), cursor.value.scope);
    const next = try std.fs.path.join(alloc, &.{ work, "progress.next" });
    defer alloc.free(next);
    _ = try native_backup.writeFileDurable(io, next, bytes);
    const retained = try materialization.readPinnedNativeManifest(alloc, io, work, artifact);
    defer alloc.free(retained);
    var manifest = try native_backup.parseManifestBytes(alloc, retained);
    defer manifest.deinit();
    for (manifest.value().artifacts) |item| {
        if (item.role == .projection or item.role == .shared_acceleration or item.size_bytes == 0) continue;
        const path = try std.fs.path.join(alloc, &.{ work, "files", item.install_path });
        errdefer alloc.free(path);
        const prefix = try native_backup.readFileAlloc(alloc, io, path, 1);
        defer alloc.free(prefix);
        try std.testing.expectEqual(@as(usize, 1), prefix.len);
        prefix[0] ^= 1;
        _ = try native_backup.writeFileDurable(io, path, prefix);
        try testProtectedPrimaryInterruption(alloc, env, target, request, work, item.install_path);
        return path;
    }
    return error.TestUnexpectedResult;
}

// Interrupt the first protected part after its own durable receipt but
// before the enclosing step returns. The retry must consult that receipt,
// even though the first byte fits entirely in the encrypted progress tail.
fn testProtectedPrimaryInterruption(alloc: std.mem.Allocator, env: Environment, target: *db.DB, request: Request, work: []const u8, install_path: []const u8) !void {
    const Deadline = struct {
        io: std.Io,
        path: []const u8,

        fn check(ptr: *const anyopaque) anyerror!void {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            _ = std.Io.Dir.cwd().statFile(self.io, self.path, .{}) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            return error.DeadlineExceeded;
        }
    };
    const tree = @import("../api/restore_vector_spool.zig");
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(install_path, &digest, .{});
    const path = try std.fs.path.join(alloc, &.{ work, "files", tree.primary_basename, &std.fmt.bytesToHex(digest, .lower), "progress" });
    defer alloc.free(path);
    const deadline: Deadline = .{ .io = env.io, .path = path };
    var bounded = env;
    bounded.source_byte_budget = 1;
    try std.testing.expectError(error.DeadlineExceeded, executeResident(alloc, target, bounded, request, .{ .cancellation = .{ .ptr = &deadline, .check_fn = Deadline.check } }));
    try std.testing.expect(try restoreFilePresent(alloc, env.io, work, "progress-primary.enc"));
    try std.testing.expect(!try restoreFilePresent(alloc, env.io, env.cache_path, "restore-source.scope"));

    const saved = try native_backup.readFileAlloc(alloc, env.io, path, 4096);
    defer alloc.free(saved);
    try std.testing.expect(saved.len > 0);
    saved[saved.len - 1] ^= 1;
    _ = try native_backup.writeFileDurable(env.io, path, saved);
    try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, executeResident(alloc, target, bounded, request, .{}));
    saved[saved.len - 1] ^= 1;
    _ = try native_backup.writeFileDurable(env.io, path, saved);
}

/// Old logical archives can retain source-vector references in their raw KV records.
fn writeLegacyLogicalReferenceFixture(source: *db.DB, alloc: std.mem.Allocator, root: []const u8) !u64 {
    const io = std.testing.io;
    const path = try std.fs.path.join(alloc, &.{ root, "store.bin" });
    defer alloc.free(path);
    const file = try std.Io.Dir.cwd().createFile(io, path, .{});
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try writer.interface.writeAll("AFSTKV02");
    var snapshot = try source.core.store.beginReadTxn();
    defer snapshot.abort();
    var cursor = try snapshot.openPhysicalCursorAdapter();
    defer cursor.close();
    var entry = try cursor.first();
    while (entry) |row| : (entry = try cursor.next()) {
        try writer.interface.writeInt(u64, row.key.len, .little);
        try writer.interface.writeInt(u64, row.value.len, .little);
        try writer.interface.writeAll(row.key);
        try writer.interface.writeAll(row.value);
    }
    try writer.end();
    try file.sync(io);
    return (try file.stat(io)).size;
}

fn testVerifiedDecoderOrigin(comptime portable: bool, comptime repository: bool, comptime encrypted: bool, comptime mode: DecoderOriginTestMode) !void {
    const legacy_native_vectors = mode == .legacy_native_vectors or mode == .legacy_plain_vectors;
    const single_pass = mode != .bounded and mode != .plain_primary and !legacy_native_vectors;
    const logical_vectors = mode == .pinned_logical_vectors or mode == .legacy_logical_vectors;
    const pinned_logical = mode == .pinned_logical or logical_vectors;
    const unmanifested_vectors = mode == .sealed_unmanifested_vectors;
    const external_vectors = legacy_native_vectors or logical_vectors or unmanifested_vectors;
    const explicit_manifest = !portable and (!single_pass or pinned_logical) and !legacy_native_vectors and mode != .legacy_logical_vectors;
    const native_sealed = mode == .sealed_logical or mode == .logical_wrong_receipt or mode == .logical_missing_receipt or unmanifested_vectors;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const source_path = try std.fmt.allocPrint(alloc, "{s}/source", .{root});
    defer alloc.free(source_path);
    const target_path = try std.fmt.allocPrint(alloc, "{s}/target", .{root});
    defer alloc.free(target_path);
    const cache_path = try std.fmt.allocPrint(alloc, "{s}/decoder", .{root});
    defer alloc.free(cache_path);
    var runtime = try db.background_runtime.BackendRuntime.init(alloc, .{ .backend = .io_threaded, .filesystem_io = std.testing.io });
    defer runtime.deinit();
    // The decoder is kept between pages only with a manager and an idle timer.
    var resources = @import("antfly_local_sources").storage_resource_manager.ResourceManager.init(.{});
    defer resources.deinit(alloc);
    const source_namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 };
    const target_namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace = .{ .table_id = 12, .shard_id = 102, .range_id = 102 };
    const keyring_path = try std.fs.path.join(alloc, &.{ root, "keys.json" });
    defer alloc.free(keyring_path);
    const Keyring = @import("antfly_local_sources").common_secret_keyring.Keyring;
    var source_keys: Keyring = .{ .alloc = alloc, .io = std.testing.io, .path = keyring_path, .wrapping_key_id = "archive" };
    var target_keys: Keyring = .{ .alloc = alloc, .io = std.testing.io, .path = keyring_path };
    var replacement = target_keys;
    const target_entry = "{\"id\":\"destination\",\"key\":\"" ++ "3131313131313131313131313131313131313131313131313131313131313131" ++ "\"}";
    const archive_entry = "{\"id\":\"archive\",\"key\":\"" ++ "2323232323232323232323232323232323232323232323232323232323232323" ++ "\"}";
    const keyring = "{\"active\":\"destination\",\"keys\":[" ++ target_entry ++ "," ++ archive_entry ++ "]}";
    if (encrypted) {
        const file = try std.Io.Dir.cwd().createFile(std.testing.io, keyring_path, .{ .permissions = .fromMode(0o600) });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, keyring);
    }
    var source_options: db.OpenOptions = .{ .backend_runtime = &runtime, .identity_namespace = source_namespace, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false };
    // Exercise released plaintext vector archives against an encrypted
    // destination without constructing a partially protected source table.
    const protected_source = encrypted and mode != .plain_primary and (!external_vectors or mode == .legacy_native_vectors);
    if (protected_source) source_options.primary_backend.lsm.directory_key = .{ .io = std.testing.io, .provider = source_keys.provider(), .owner = "archive-primary", .index_format = .graph };
    if (external_vectors) {
        source_options.table_storage = .{ .dense_embeddings = .vector_store };
    }
    var source = try db.DB.open(alloc, source_path, source_options);
    defer source.close();
    const row_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"v":{"type":"integer"},"embedding":{"type":"array","items":{"type":"number"}}},"additionalProperties":false}}}}
    ;
    const dense_index: db.types.IndexConfig = .{ .name = "restore_dense", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}" };
    try source.setSchemaJson(alloc, row_schema);
    try source.addIndex(dense_index);
    try source.batch(.{ .sync_level = .full_index, .writes = &.{ .{ .key = "a", .value = "{\"v\":1,\"embedding\":[1,0]}" }, .{ .key = "b", .value = "{\"v\":2,\"embedding\":[0,1]}" }, .{ .key = "c", .value = "{\"v\":3,\"embedding\":[1,1]}" } } });
    const local = @import("antfly_local_sources");
    const embedding_key: ?[]u8 = if (external_vectors) try local.storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "b", "backup-only") else null;
    defer if (embedding_key) |key| alloc.free(key);
    const vector = [_]f32{ 0.17754, 0.29681, 0.89347 };
    if (embedding_key) |key| {
        const encoded = try local.storage_db_enrichment_artifact_codec.encodeDenseEmbeddingAlloc(alloc, 17, &vector);
        defer alloc.free(encoded);
        try source.core.store.put(key, encoded);
        try source.sync(true);
        const payloads = source.local_execution.source_vectors.load(.acquire).?;
        try payloads.checkpoint();
        try std.testing.expect((payloads.opened.store.directoryScope() != null) == protected_source);
    }
    const logical_sentinel = "plaintext from the unmanifested logical source";
    if (!portable and single_pass) try source.core.store.put("\x00\x00__metadata__:restore-test-sentinel", logical_sentinel);
    const audience = @import("antfly_local_sources").storage_db_enrichment_context_dependency_store;
    if (repository) {
        try source.core.store.put(audience.publication_audience_prefix ++ "own\x00\x00srv:11", "");
        try source.core.store.put(audience.publication_audience_prefix ++ "external\x00\x00srv:12", "");
    }
    const seal: ?@import("antfly_local_sources").storage_db_native_backup_seal.Handle = if (repository or (single_pass and !native_sealed)) null else seal: {
        const source_identity = try source.relationalTopologyIdentity();
        const source_fence: @import("antfly_local_sources").storage_db_relational_integrity_topology.Fence = .{ .role = .backup_snapshot, .transition_id = 900, .attempt = 1, .peer_group_id = 101, .owner_group_id = 101, .admission_epoch = source_identity.next_epoch, .namespace = source_identity.namespace, .catalog_digest = source_identity.catalog_digest };
        try source.applyRelationalTopologyControl(.{ .fence = source_fence, .action = .begin }, null);
        const captured = try source.sealBackupCohort("source-pin", source_fence, .none);
        try source.applyRelationalTopologyControl(.{ .fence = source_fence, .action = .release }, null);
        break :seal captured;
    };
    const artifact_path = if (portable) try std.fmt.allocPrint(alloc, "{s}/source.afb", .{root}) else try std.fmt.allocPrint(alloc, "{s}.snapshots/source-image", .{source_path});
    defer alloc.free(artifact_path);
    if (portable) {
        const file = try std.Io.Dir.cwd().createFile(std.testing.io, artifact_path, .{});
        defer file.close(std.testing.io);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(std.testing.io, &buffer);
        if (repository or single_pass) try @import("antfly_local_sources").storage_portable_backup.exportPortableToWriter(alloc, source.core.store, &writer.interface) else try source.exportBackupCohortPortable(seal.?, &writer.interface, .{}, .none);
        try writer.interface.flush();
        try file.sync(std.testing.io);
    } else if (single_pass) {
        try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(std.testing.io, artifact_path);
        const store_bytes = if (mode == .legacy_logical_vectors or unmanifested_vectors)
            try writeLegacyLogicalReferenceFixture(&source, alloc, artifact_path)
        else bytes: {
            var logical = try source.core.pinPortableSnapshot();
            defer logical.deinit();
            break :bytes try logical.materialize(alloc, std.testing.io, artifact_path, .none);
        };
        const vector_bytes = if (logical_vectors or unmanifested_vectors) bytes: {
            const path = try std.fs.path.join(alloc, &.{ artifact_path, "source-vectors" });
            defer alloc.free(path);
            var remaining: u64 = 64 * 1024 * 1024;
            break :bytes try source.local_execution.source_vectors.load(.acquire).?.sealQuerySnapshot(std.testing.io, path, &remaining, .none);
        } else 0;
        const descriptor_bytes = if (pinned_logical) bytes: {
            var txn = try source.core.store.beginReadTxn();
            defer txn.abort();
            const origin = try native_backup.Origin.capture(&txn, 101, source_namespace);
            break :bytes try native_backup.finalizeCaptureGenerationWithCancellation(alloc, std.testing.io, artifact_path, 0, &.{}, .{
                .artifact_format = "antfly-kv-stream",
                .artifact_version = 2,
                .source_backend = "lsm",
                .origin = origin,
            }, .none);
        } else try @import("antfly_local_sources").storage_db_core.writeLogicalSnapshotManifest(alloc, std.testing.io, artifact_path);
        if (native_sealed and mode != .logical_missing_receipt) {
            var archived_seal = seal.?;
            if (mode == .logical_wrong_receipt) archived_seal.digest[0] ^= 1;
            try @import("antfly_local_sources").storage_db_native_backup_seal.recordExport(alloc, std.testing.io, artifact_path, archived_seal, store_bytes + descriptor_bytes + vector_bytes);
        }
        const store_path = try std.fs.path.join(alloc, &.{ artifact_path, "store.bin" });
        defer alloc.free(store_path);
        const archived = try native_backup.readFileAlloc(alloc, std.testing.io, store_path, 1024 * 1024);
        defer alloc.free(archived);
        try std.testing.expect(std.mem.indexOf(u8, archived, logical_sentinel) != null);
        if (logical_vectors or unmanifested_vectors) {
            const has_reference = std.mem.indexOf(u8, archived, local.storage_artifact_payload.magic) != null;
            const has_inline = std.mem.indexOf(u8, archived, std.mem.sliceAsBytes(&vector)) != null;
            try std.testing.expectEqual(mode == .legacy_logical_vectors or unmanifested_vectors, has_reference);
            try std.testing.expectEqual(mode == .pinned_logical_vectors, has_inline);
        }
    } else _ = try source.exportBackupCohort(seal.?, "source-image", .none);
    if (mode == .legacy_plain_vectors) {
        const archive_vectors = try std.fs.path.join(alloc, &.{ artifact_path, "source-vectors" });
        defer alloc.free(archive_vectors);
        var dir = try std.Io.Dir.cwd().openDir(std.testing.io, archive_vectors, .{ .iterate = true });
        defer dir.close(std.testing.io);
        var walker = try dir.walk(alloc);
        defer walker.deinit();
        var has_plaintext = false;
        while (try walker.next(std.testing.io)) |entry| {
            if (entry.kind != .file) continue;
            const path = try std.fs.path.join(alloc, &.{ archive_vectors, entry.path });
            defer alloc.free(path);
            const bytes = try native_backup.readFileAlloc(alloc, std.testing.io, path, 1024 * 1024);
            defer alloc.free(bytes);
            if (std.mem.indexOf(u8, bytes, std.mem.sliceAsBytes(&vector)) != null) has_plaintext = true;
        }
        try std.testing.expect(has_plaintext);
    }
    var integrity = try backups.artifactIntegrityAlloc(alloc, std.testing.io, if (portable) .portable else .native, artifact_path);
    defer integrity.deinit(alloc);
    var artifact_digest: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&artifact_digest, integrity.sha256);
    var target_options: db.OpenOptions = .{ .backend_runtime = &runtime, .resource_manager = &resources, .identity_namespace = target_namespace, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false };
    if (encrypted) target_options.primary_backend.lsm.directory_key = .{ .io = std.testing.io, .provider = target_keys.provider(), .owner = "destination-primary", .index_format = .graph };
    var target = try db.DB.open(alloc, target_path, target_options);
    var target_open = true;
    defer if (target_open) target.close();
    try target.setSchemaJson(alloc, row_schema);
    try target.addIndex(dense_index);
    const schema = try @import("antfly_local_sources").storage_schema.serializeSchema(alloc, target.core.schema orelse .{});
    defer alloc.free(schema);
    var scope: staging.Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = artifact_digest, .source_namespace = source_namespace, .target_namespace = target_namespace, .target_schema_digest = staging.digest(schema), .preserve_artifacts = repository };
    const Apply = struct {
        target: *db.DB,
        index: u64 = 0,
        fn propose(ptr: *anyopaque, request: db.types.BatchRequest, context: operation.RequestContext) !void {
            try context.ensureActive();
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.index += 1;
            if (self.index == 2) {
                // The first prepared page is in flight. A concurrent pressure
                // callback must not close its source generation until this
                // proposal returns and the page pin is released.
                try std.testing.expectEqual(@as(u32, 1), self.target.restore_decoder_cache.active_pages);
                try std.testing.expectEqual(@as(u64, 0), self.target.restore_decoder_cache.reclaimForTest());
                try std.testing.expect(self.target.restore_decoder_cache.decoder != null);
            }
            var batch = request;
            batch.restore_staging_scope = scopeDigest(self.target);
            try @import("server_db_adapter.zig").applyOrdered(&self.target, batch, .{ .index = self.index, .term = 1 });
        }
        fn scopeDigest(target_db: *db.DB) staging.Digest {
            var progress = (target_db.restoreStagingStatus(std.testing.allocator) catch unreachable).?;
            defer progress.deinit();
            return progress.value.scope.digest();
        }
    };
    var apply: Apply = .{ .target = &target };
    const env: Environment = .{ .target_at_final_address = true, .io = std.testing.io, .runtime = &runtime, .location_options = .{ .filesystem_io = std.testing.io }, .cache_path = cache_path, .proposer = .{ .ptr = &apply, .propose = Apply.propose } };
    var artifact: metadata_staging.SourceArtifact = .{ .target_group_id = 102, .source_namespace = source_namespace, .format = if (portable) .portable else .native, .snapshot_path = if (portable) "source.afb" else "source.snapshots/source-image", .artifact_size_bytes = integrity.size_bytes, .artifact_sha256 = artifact_digest, .cohort_seal = seal };
    if (repository) {
        var source_schema_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(row_schema, &source_schema_digest, .{});
        artifact.repository_schema_digest = source_schema_digest;
    }
    if (explicit_manifest) {
        var manifest_integrity = if (mode == .pinned_logical) captured: {
            var location: backups.BackupLocation = .{ .file = root };
            var shard = snapshotRecord(.{ .artifact = artifact, .location = "" });
            shard.artifact_sha256 = integrity.sha256;
            const local_backups = @import("antfly_local_sources").api_local_backups;
            break :captured (try local_backups.verifiedLegacyNativeCheckpointIdentity(alloc, env.io, &location, &shard, true, .none)) orelse return error.TestUnexpectedResult;
        } else try backups.nativeGenerationManifestIntegrityAllocWithCancellation(alloc, std.testing.io, artifact_path, .none);
        defer manifest_integrity.deinit(alloc);
        artifact.native_manifest_size_bytes = manifest_integrity.size_bytes;
        artifact.native_manifest_sha256 = try alloc.dupe(u8, manifest_integrity.sha256);
    }
    defer if (explicit_manifest) alloc.free(artifact.native_manifest_sha256);
    if (repository and portable) {
        // The repository checksum is genuinely valid. Mutate only each
        // claimed source identity and require the real archive decoder to
        // reject it before the unpublished source can acquire a durable mark.
        const archive = try std.Io.Dir.cwd().openFile(std.testing.io, artifact_path, .{});
        defer archive.close(std.testing.io);
        for ([_]enum { namespace, schema }{ .namespace, .schema }) |bad| {
            const reject_path = try std.fmt.allocPrint(alloc, "{s}/reject-{s}", .{ root, @tagName(bad) });
            defer alloc.free(reject_path);
            var rejected = try db.DB.open(alloc, reject_path, .{ .backend_runtime = &runtime, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false });
            defer rejected.close();
            var proof: @import("antfly_local_sources").storage_portable_backup.RepositorySnapshotProof = .{ .namespace = source_namespace, .schema_digest = artifact.repository_schema_digest.?, .artifact_digest = artifact.artifact_sha256 };
            if (bad == .namespace) proof.namespace.range_id += 1 else proof.schema_digest[0] ^= 1;
            for (0..500) |_| {
                const complete = @import("antfly_local_sources").storage_portable_backup.importRepositorySnapshotFilePage(alloc, rejected.core.store, std.testing.io, archive, integrity.size_bytes, proof, @splat(9), 1, .none) catch |failure| {
                    try std.testing.expectEqual(error.BackupIntegrityFailure, failure);
                    break;
                };
                if (complete) return error.ForgedRepositorySnapshotAccepted;
            } else return error.RepositoryProofDidNotConverge;
        }
    }
    scope.source_descriptor_digest = try artifact.digest(alloc);
    try target.reserveRestoreStagingScoped(alloc, scope);
    const location_uri = try std.fmt.allocPrint(alloc, "file://{s}", .{root});
    defer alloc.free(location_uri);
    const source_request: Source = .{ .location = location_uri, .artifact = artifact };
    _ = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .begin }, .{});
    if (mode == .logical_wrong_receipt or mode == .logical_missing_receipt) {
        const expected = if (mode == .logical_wrong_receipt) error.BackupSealMismatch else error.FileNotFound;
        try std.testing.expectError(expected, executeResident(alloc, &target, env, .{
            .scope = scope,
            .action = .import_page,
            .source = source_request,
        }, .{}));
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "restore-source.scope"));
        return;
    }
    const work_root = try std.fmt.allocPrint(alloc, "{s}.materializing", .{cache_path});
    defer alloc.free(work_root);
    if (!portable and (mode == .plain_primary or mode == .single_pass)) {
        try testReleasedDecoderCuts(alloc, env, &target, .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 }, root, artifact_path);
        try std.testing.expectEqual(@as(u64, 1), apply.index);
    }
    const plaintext_prefix: ?[]u8 = if (mode == .plain_primary)
        try testInterruptedPlaintextDownload(alloc, env, &target, root, work_root, .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 })
    else
        null;
    defer if (plaintext_prefix) |path| alloc.free(path);
    if (encrypted and !portable and !single_pass and plaintext_prefix == null) {
        try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(std.testing.io, work_root);
        // Simulate an interrupted predecessor. Its unkeyed cursor cannot
        // certify a byte prefix for the protected owner after upgrading.
        for ([_][]const u8{ "progress", "progress.next" }) |name| {
            const path = try std.fs.path.join(alloc, &.{ work_root, name });
            defer alloc.free(path);
            _ = try native_backup.writeFileDurable(std.testing.io, path, "predecessor native progress");
        }
    }
    if (mode == .legacy_plain_vectors) {
        const old = try std.fs.path.join(alloc, &.{ work_root, "files", "source-vectors" });
        defer alloc.free(old);
        try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(env.io, old);
        const path = try std.fs.path.join(alloc, &.{ old, "CURRENT" });
        defer alloc.free(path);
        _ = try native_backup.writeFileDurable(env.io, path, std.mem.sliceAsBytes(&vector));
    }
    if (!portable and single_pass and !pinned_logical) {
        const store_path = try std.fs.path.join(alloc, &.{ artifact_path, "store.bin" });
        defer alloc.free(store_path);
        const file = try std.Io.Dir.cwd().openFile(std.testing.io, store_path, .{ .mode = .read_write });
        defer file.close(std.testing.io);
        var first_byte: [1]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), try file.readPositionalAll(std.testing.io, &first_byte, 0));
        try file.writePositionalAll(std.testing.io, &.{first_byte[0] ^ 1}, 0);
        const request: Request = .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 };
        try std.testing.expectError(error.BackupArtifactIntegrityMismatch, executeResident(alloc, &target, env, request, .{}));
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "restore-source.scope"));
        try file.writePositionalAll(std.testing.io, &first_byte, 0);
    }
    if (logical_vectors) {
        const request: Request = .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 };
        var bounded = env;
        bounded.source_byte_budget = 1;
        try std.testing.expectEqual(@as(u64, 0), (try executeResident(alloc, &target, bounded, request, .{})).rows);
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, work_root, "files/source-vectors/CURRENT"));
        const vector_spool = @import("../api/restore_vector_spool.zig");
        try std.testing.expect(try restoreFilePresent(alloc, env.io, work_root, "files/" ++ vector_spool.basename ++ "/" ++ vector_spool.marker_name));
        if (mode == .legacy_logical_vectors)
            try std.testing.expect(try restoreFilePresent(alloc, env.io, work_root, "legacy-manifest/identity.enc"));
        target.close();
        target_open = false;
        target = try db.DB.open(alloc, target_path, target_options);
        target_open = true;
    } else if (pinned_logical) {
        const request: Request = .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 };
        var bounded = env;
        bounded.source_byte_budget = 1;
        try std.testing.expectEqual(@as(u64, 0), (try executeResident(alloc, &target, bounded, request, .{})).rows);
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, work_root, "files/store.bin"));
        const input_file = if (encrypted) "logical-inputs/store.bin/source.afb.enc" else "logical-inputs/store.bin/source.afb";
        try std.testing.expect(try restoreFilePresent(alloc, env.io, work_root, input_file));
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "restore-source.scope"));
        target.close();
        target_open = false;
        target = try db.DB.open(alloc, target_path, target_options);
        target_open = true;
        try std.testing.expectEqual(@as(u64, 0), (try executeResident(alloc, &target, env, request, .{})).rows);
        if (encrypted) {
            const path = try std.fs.path.join(alloc, &.{ work_root, input_file });
            defer alloc.free(path);
            const spool = try std.Io.Dir.cwd().openFile(std.testing.io, path, .{ .mode = .read_write });
            defer spool.close(std.testing.io);
            var first_byte: [1]u8 = undefined;
            try std.testing.expectEqual(@as(usize, 1), try spool.readPositionalAll(std.testing.io, &first_byte, 0));
            try spool.writePositionalAll(std.testing.io, &.{first_byte[0] ^ 1}, 0);
            try std.testing.expectError(error.SourceSnapshotCorrupt, executeResident(alloc, &target, env, request, .{}));
            try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "restore-source.scope"));
            try spool.writePositionalAll(std.testing.io, &first_byte, 0);
        }
    }
    if (portable or !single_pass) {
        var bounded_env = env;
        bounded_env.source_byte_budget = 1;
        const pending = try executeResident(alloc, &target, bounded_env, .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 }, .{});
        try std.testing.expectEqual(staging.Phase.importing, pending.phase);
        try std.testing.expectEqual(@as(u64, 0), pending.rows);
        if (plaintext_prefix) |path| {
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(env.io, path, .{}));
            try std.testing.expect(try restoreFilePresent(alloc, env.io, work_root, "files/.restore-primary-spool/scope.enc"));
            try std.testing.expect(try restoreFilePresent(alloc, env.io, work_root, "files/directory.key"));
        }
        // Both the source-copy SHA prefix and native owner admission survive a
        // worker/root restart without repeating the remote prefix transfer.
        target.close();
        target_open = false;
        target = try db.DB.open(alloc, target_path, target_options);
        target_open = true;
        if (legacy_native_vectors) {
            const proof_path = try std.fs.path.join(alloc, &.{ work_root, "legacy-manifest", "identity.enc" });
            defer alloc.free(proof_path);
            const proof = try native_backup.readFileAlloc(alloc, env.io, proof_path, 128);
            defer alloc.free(proof);
            proof[proof.len - 1] ^= 1;
            _ = try native_backup.writeFileDurable(env.io, proof_path, proof);
            try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, executeResident(alloc, &target, bounded_env, .{ .scope = scope, .action = .import_page, .source = source_request }, .{}));
            proof[proof.len - 1] ^= 1;
            _ = try native_backup.writeFileDurable(env.io, proof_path, proof);
        }
        const materialization = @import("../api/restore_materialization.zig");
        const progress_name = if (mode == .legacy_plain_vectors or mode == .plain_primary) "progress-primary.enc" else if (legacy_native_vectors) materialization.native_vector_progress_name else if (encrypted and !portable) materialization.native_protected_progress_name else "progress";
        const checkpoint_path = try std.fs.path.join(alloc, &.{ work_root, progress_name });
        defer alloc.free(checkpoint_path);
        const checkpoint = try native_backup.readFileAlloc(alloc, std.testing.io, checkpoint_path, 4096);
        defer alloc.free(checkpoint);
        if (encrypted) {
            try std.testing.expect(std.mem.indexOf(u8, checkpoint, "hash_tail") == null);
            const excluded: []const []const u8 = if (portable) &.{"source.afb"} else &.{ "progress", "progress.next" };
            for (excluded) |name| {
                const path = try std.fs.path.join(alloc, &.{ work_root, name });
                defer alloc.free(path);
                try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(std.testing.io, path, .{}));
            }
        }
        checkpoint[checkpoint.len - 1] ^= 1;
        _ = try native_backup.writeFileDurable(std.testing.io, checkpoint_path, checkpoint);
        try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = source_request }, .{}));
        checkpoint[checkpoint.len - 1] ^= 1;
        _ = try native_backup.writeFileDurable(std.testing.io, checkpoint_path, checkpoint);
    }
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = source_request }, .{ .cancellation = .fromAtomic(&canceled) }));
    var changed_proof = source_request;
    changed_proof.artifact.artifact_sha256[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = changed_proof }, .{}));
    var staged_source = source_request;
    if (single_pass and portable) {
        const request: Request = .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 };
        try std.testing.expectEqual(@as(u64, 0), (try executeResident(alloc, &target, env, request, .{})).rows);
        const spool_path = try std.fmt.allocPrint(alloc, "{s}.materializing/source.afb.enc", .{cache_path});
        defer alloc.free(spool_path);
        const spool = try std.Io.Dir.cwd().openFile(std.testing.io, spool_path, .{ .mode = .read_write });
        defer spool.close(std.testing.io);
        var first_byte: [1]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), try spool.readPositionalAll(std.testing.io, &first_byte, 0));
        try spool.writePositionalAll(std.testing.io, &.{first_byte[0] ^ 1}, 0);
        try std.testing.expectError(error.SourceSnapshotCorrupt, executeResident(alloc, &target, env, request, .{}));
        const marker = try std.fmt.allocPrint(alloc, "{s}/restore-source.scope", .{cache_path});
        defer alloc.free(marker);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(std.testing.io, marker, .{}));
        try spool.writePositionalAll(std.testing.io, &first_byte, 0);
    } else if (!single_pass) {
        test_fail_after_source_stage_rename = true;
        defer test_fail_after_source_stage_rename = false;
        for (0..200) |_| {
            const pending_source = executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = source_request, .max_rows = 1 }, .{}) catch |err| {
                try std.testing.expectEqual(error.InjectedSourceStageRenameFailure, err);
                break;
            };
            try std.testing.expectEqual(@as(u64, 0), pending_source.rows);
        } else return error.SourceMaterializationDidNotConverge;
        // Restart/retry after the directory move no longer needs the repository,
        // the verified file copy loop, or a corpus-wide metadata installation pass.
        staged_source.location = "/does-not-exist/restore-owner-test";
        test_fail_after_source_publication = true;
        defer test_fail_after_source_publication = false;
        try std.testing.expectError(error.InjectedSourcePublicationFailure, executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = staged_source, .max_rows = 1 }, .{}));
    }
    const first = blk: {
        var request_arena = std.heap.ArenaAllocator.init(alloc);
        defer request_arena.deinit();
        // A vector generation can contain many separate shard blocks. Bounded
        // downloads may need a turn for each file before row import can start.
        for (0..if (logical_vectors) 200 else 16) |_| {
            const page = try executeResident(request_arena.allocator(), &target, env, .{ .scope = scope, .action = .import_page, .source = staged_source, .max_rows = 1 }, .{});
            if (logical_vectors) {
                // Both explicit and recovered manifest pins survive restart.
                // The vector spool never needs a second inventory of its own.
                const retained = @import("../api/restore_materialization.zig").retained_native_manifest;
                try std.testing.expect(!try restoreFilePresent(alloc, env.io, work_root, "files/" ++ retained));
                if (page.rows != 0)
                    try std.testing.expect(try restoreFilePresent(alloc, env.io, cache_path, retained));
            }
            if (page.rows != 0) break :blk page;
        }
        return error.TestUnexpectedResult;
    };
    // The request arena is gone before the next cached page; only the
    // resident target allocator may own the decoder and its cache key.
    try std.testing.expectEqual(@as(u64, 1), first.rows);
    // Like a hidden restore owner, this target never started its workers.
    try std.testing.expect(!target.stable_address);
    const pinned_decoder = target.restore_decoder_cache.decoder orelse return error.TestUnexpectedResult;
    if (embedding_key) |key| {
        const recovered = try pinned_decoder.core.store.get(alloc, key);
        defer alloc.free(recovered);
        const values = try local.storage_db_enrichment_artifact_codec.decodeDenseEmbeddingAlloc(alloc, recovered);
        defer alloc.free(values);
        try std.testing.expectEqualSlices(f32, &vector, values);
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "source-vectors/CURRENT"));
        const vector_spool = @import("../api/restore_vector_spool.zig");
        const staged_vectors = try std.fs.path.join(alloc, &.{ cache_path, if (mode == .legacy_plain_vectors) vector_spool.primary_basename else vector_spool.basename });
        defer alloc.free(staged_vectors);
        var dir = try std.Io.Dir.cwd().openDir(env.io, staged_vectors, .{ .iterate = true });
        defer dir.close(env.io);
        var walker = try dir.walk(alloc);
        defer walker.deinit();
        while (try walker.next(env.io)) |entry| {
            if (entry.kind != .file) continue;
            const file = try std.fs.path.join(alloc, &.{ staged_vectors, entry.path });
            defer alloc.free(file);
            const bytes = try native_backup.readFileAlloc(alloc, env.io, file, 1024 * 1024);
            defer alloc.free(bytes);
            try std.testing.expect(std.mem.indexOf(u8, bytes, std.mem.sliceAsBytes(&vector)) == null);
        }
    }
    try std.testing.expect(try generation.hasPublishedGenerationReadWithIo(cache_path, std.testing.io));
    var changed_descriptor = scope;
    changed_descriptor.source_descriptor_digest[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, .{ .scope = changed_descriptor, .action = .import_page, .source = staged_source }, .{}));
    try std.testing.expect(target.restore_decoder_cache.decoder == pinned_decoder);
    // An unavailable repository after page one must not trigger another read.
    var unavailable = source_request;
    unavailable.location = "/does-not-exist/restore-owner-test";
    var last = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = unavailable, .max_rows = 1 }, .{});
    try std.testing.expectEqual(@as(u64, 2), last.rows);
    try std.testing.expect(target.restore_decoder_cache.decoder == pinned_decoder);
    // Owner restart drops the volatile lease; the third page reopens the
    // immutable source and resumes exclusively from the durable target cursor.
    target.close();
    target_open = false;
    try std.testing.expect(!try generation.hasPublishedGenerationReadWithIo(cache_path, std.testing.io));
    target = try db.DB.open(alloc, target_path, target_options);
    target_open = true;
    try std.testing.expect(target.restore_decoder_cache.decoder == null);
    // Resolve the next decoder from the mounted provider, not the original
    // open options. Both keyring instances retain the archived wrapping keys.
    if (encrypted and portable and mode == .bounded) {
        const backend = target.core.primary_store_owner.lsmBackend() orelse return error.TestUnexpectedResult;
        try backend.rewrapDirectoryKey(replacement.provider());
    }
    if (encrypted and (portable or single_pass or !protected_source)) {
        const key = @import("antfly_local_sources").common_directory_key;
        const envelope_path = try std.fs.path.join(alloc, &.{ cache_path, key.basename });
        defer alloc.free(envelope_path);
        const envelope = try native_backup.readFileAlloc(alloc, std.testing.io, envelope_path, key.max_envelope_bytes);
        defer alloc.free(envelope);
        var scratch_owner: [64]u8 = undefined;
        const expected = restoreSpoolKey(&target, scope, &scratch_owner) orelse return error.TestUnexpectedResult;
        if (portable and mode == .bounded) try std.testing.expect(expected.provider.ptr == replacement.provider().ptr);
        var material = try key.open(alloc, expected, envelope);
        defer material.deinit();
        var other_scope = scope;
        other_scope.plan_id[0] ^= 1;
        var other_owner: [64]u8 = undefined;
        try std.testing.expectError(error.CorruptInput, key.open(alloc, restoreSpoolKey(&target, other_scope, &other_owner).?, envelope));
        var files = try std.Io.Dir.cwd().openDir(std.testing.io, cache_path, .{ .iterate = true });
        defer files.close(std.testing.io);
        var walker = try files.walk(alloc);
        defer walker.deinit();
        while (try walker.next(std.testing.io)) |entry| {
            if (entry.kind != .file) continue;
            const path = try std.fs.path.join(alloc, &.{ cache_path, entry.path });
            defer alloc.free(path);
            const contents = try native_backup.readFileAlloc(alloc, std.testing.io, path, 1024 * 1024);
            defer alloc.free(contents);
            if (!portable and single_pass)
                try std.testing.expect(std.mem.indexOf(u8, contents, logical_sentinel) == null);
            try std.testing.expect(std.mem.indexOf(u8, contents, "{\"v\":1,\"embedding\":[1,0]}") == null);
        }
        const resume_request: Request = .{ .scope = scope, .action = .import_page, .source = unavailable, .max_rows = 1 };
        envelope[envelope.len - 1] ^= 1;
        _ = try native_backup.writeFileDurable(std.testing.io, envelope_path, envelope);
        try std.testing.expectError(error.CorruptInput, executeResident(alloc, &target, env, resume_request, .{}));
        envelope[envelope.len - 1] ^= 1;
        _ = try native_backup.writeFileDurable(std.testing.io, envelope_path, envelope);
    }
    if (external_vectors) {
        const resume_request: Request = .{ .scope = scope, .action = .import_page, .source = unavailable, .max_rows = 1 };
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash("source-vectors/CURRENT", &digest, .{});
        const vector_spool = @import("../api/restore_vector_spool.zig");
        const path = if (unmanifested_vectors)
            try std.fs.path.join(alloc, &.{ cache_path, vector_spool.basename, vector_spool.inventory_name })
        else
            try std.fs.path.join(alloc, &.{ cache_path, if (mode == .legacy_plain_vectors) vector_spool.primary_basename else vector_spool.basename, &std.fmt.bytesToHex(digest, .lower), "body.enc" });
        defer alloc.free(path);
        const bytes = try native_backup.readFileAlloc(alloc, env.io, path, 1024 * 1024);
        defer alloc.free(bytes);
        // Logical restore links the committed vector blocks into the
        // decoder. Inject corruption into a private copy of this name so
        // the test never rewrites an immutable donor through its alias.
        if (logical_vectors and @import("builtin").os.tag != .windows) {
            const stat = try std.Io.Dir.cwd().statFile(env.io, path, .{ .follow_symlinks = false });
            if (stat.nlink > 1) {
                try std.testing.expectError(error.InvalidSnapshotStagingFile, native_backup.writeFileDurable(env.io, path, "partial"));
                try std.Io.Dir.cwd().deleteFile(env.io, path);
            }
        }
        bytes[bytes.len - 1] ^= 1;
        _ = try native_backup.writeFileDurable(env.io, path, bytes);
        const expected = if (unmanifested_vectors) error.InvalidRestoreSourceCheckpoint else error.SourceSnapshotCorrupt;
        try std.testing.expectError(expected, executeResident(alloc, &target, env, resume_request, .{}));
        bytes[bytes.len - 1] ^= 1;
        _ = try native_backup.writeFileDurable(env.io, path, bytes);
    }
    if (encrypted and !portable and !single_pass) {
        try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "change_journal"));
        const resume_request: Request = .{ .scope = scope, .action = .import_page, .source = unavailable, .max_rows = 1 };
        const files = [_][]const u8{ "restore-source.native-manifest", @import("antfly_local_sources").common_directory_key.basename };
        if (!protected_source) try std.testing.expect(!try restoreFilePresent(alloc, env.io, cache_path, "manifest.bin"));
        for (files[0..if (protected_source) 2 else 1]) |name| {
            const path = try std.fs.path.join(alloc, &.{ cache_path, name });
            defer alloc.free(path);
            const bytes = try native_backup.readFileAlloc(alloc, std.testing.io, path, native_backup.max_manifest_bytes);
            defer alloc.free(bytes);
            bytes[bytes.len - 1] ^= 1;
            _ = try native_backup.writeFileDurable(std.testing.io, path, bytes);
            try std.testing.expectError(error.BackupArtifactIntegrityMismatch, executeResident(alloc, &target, env, resume_request, .{}));
            bytes[bytes.len - 1] ^= 1;
            _ = try native_backup.writeFileDurable(std.testing.io, path, bytes);
        }
        if (protected_source) {
            _ = try native_backup.writeFileDurable(std.testing.io, keyring_path, "{\"active\":\"destination\",\"keys\":[" ++ target_entry ++ "]}");
            try std.testing.expectError(error.NativeBackupRestoreKeyringUnavailable, executeResident(alloc, &target, env, resume_request, .{}));
            _ = try native_backup.writeFileDurable(std.testing.io, keyring_path, keyring);
        }
    }
    // Repository restores publish retained artifacts and projection records
    // on separate pages after the last primary row.
    for (0..if (logical_vectors) 200 else 5) |_| {
        last = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = unavailable, .max_rows = 1 }, .{});
        if (last.phase == .imported) break;
    }
    try std.testing.expectEqual(staging.Phase.imported, last.phase);
    try std.testing.expectEqual(@as(u64, 3), last.rows);
    const import_index = apply.index;
    try std.testing.expectError(error.RestoreStagingInProgress, executeResident(alloc, &target, env, .{ .scope = scope, .action = .publish }, .{}));
    try std.testing.expectEqual(import_index, apply.index);
    // As in the hosted worker, repeat validation while local replay or
    // exact-vector publication still owns a bounded turn. Only the final
    // turn may propose a validated receipt for this imported generation.
    for (0..128) |_| {
        const result = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .validate }, .{});
        try std.testing.expectEqual(last.rows, result.rows);
        if (result.phase == .validated) break;
        try std.testing.expectEqual(staging.Phase.imported, result.phase);
        try std.testing.expectEqualSlices(u8, &last.receipt, &result.receipt);
        try std.testing.expectEqual(import_index, apply.index);
    } else return error.TestUnexpectedResult;
    try std.testing.expectEqual(import_index + 1, apply.index);
    // Publication independently rechecks the replica's local coverage.
    const published = publish: {
        for (0..128) |_| {
            break :publish executeResident(alloc, &target, env, .{ .scope = scope, .action = .publish }, .{}) catch |err| switch (err) {
                error.RestoreValidationPending => continue,
                else => return err,
            };
        }
        return error.TestUnexpectedResult;
    };
    try std.testing.expectEqual(staging.Phase.published, published.phase);
    try std.testing.expect(target.restore_decoder_cache.decoder == null);
    try std.testing.expect(!try generation.hasPublishedGenerationReadWithIo(cache_path, std.testing.io));
    if (encrypted and portable and mode == .bounded) {
        try testFollowerRelease(alloc, env, &target, scope);
        try testInterruptedRelease(alloc, env, &target, scope);
    }
    const repeated = try executeResident(alloc, &target, env, .{ .scope = scope, .action = .publish }, .{});
    try std.testing.expectEqualSlices(u8, &published.receipt, &repeated.receipt);
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(alloc, &target, env, .{ .scope = scope, .action = .import_page, .source = source_request }, .{}));
    const row = (try target.get(alloc, "b")) orelse return error.TestUnexpectedResult;
    defer alloc.free(row);
    var parsed_row = try std.json.parseFromSlice(std.json.Value, alloc, row, .{});
    defer parsed_row.deinit();
    try std.testing.expectEqual(@as(i64, 2), parsed_row.value.object.get("v").?.integer);
    try std.testing.expectEqual(@as(usize, 2), parsed_row.value.object.get("embedding").?.array.items.len);
    try std.testing.expect(target.core.index_manager.denseIndex("restore_dense") != null);
    var nearest = try target.search(alloc, .{ .index_name = "restore_dense", .limit = 1, .include_stored = false, .query = .{ .dense_knn = .{ .vector = &.{ 0, 1 }, .k = 1 } } });
    defer nearest.deinit();
    try std.testing.expectEqual(@as(usize, 1), nearest.hits.len);
    try std.testing.expectEqualStrings("b", nearest.hits[0].id);
    if (repository) {
        var snapshot = try target.core.store.beginReadTxn();
        defer snapshot.abort();
        var txn_reader: audience.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
        try audience.requirePublicationAudience(alloc, txn_reader.reader(), &.{"own"}, &.{"srv:12"});
        try std.testing.expectError(error.Forbidden, audience.requirePublicationAudience(alloc, txn_reader.reader(), &.{"own"}, &.{"srv:11"}));
        try std.testing.expectError(error.Forbidden, audience.requirePublicationAudience(alloc, txn_reader.reader(), &.{"external"}, &.{"srv:12"}));
    }
}

test "restore owner SQL population commits bounded typed rows and completion through native replay and reopen" {
    try testNativePopulation(null);
}

test "restore owner SQL population preserves manifested keys through native LSM replay and reopen" {
    try testNativePopulation(.current);
}

test "restore owner SQL population seals exact frozen upload after reply loss and cold reopen" {
    try testNativePopulation(.frozen);
}

fn testPopulationRow(a: std.mem.Allocator, ordinal: u64, image: ?@import("antfly_local_sources").storage_db_relational_population_contract.Image) !@import("antfly_local_sources").storage_db_relational_population_contract.Row {
    const population = @import("antfly_local_sources").storage_db_relational_population_contract;
    const logical_key = if (image != null) try std.fmt.allocPrint(a, "sql:{x:0>16}", .{ordinal}) else null;
    return .{
        .ordinal = ordinal,
        .document = try std.fmt.allocPrint(a, "{{\"n\":{d},\"j\":null}}", .{ordinal}),
        .json_null_fields = if (ordinal % 2 == 0) &.{"j"} else &.{},
        .key = if (image == .frozen) try population.frozen_key.encodeBirth(a, logical_key.?, ordinal, .surviving) else logical_key,
    };
}

fn testNativePopulation(image: ?@import("antfly_local_sources").storage_db_relational_population_contract.Image) !void {
    const keyed = image != null;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const local = @import("antfly_local_sources");
    const population = local.storage_db_relational_population_contract;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", owned);
    const path = try std.fmt.allocPrint(owned, "{s}/rows", .{root});
    var runtime = try db.background_runtime.BackendRuntime.init(a, .{ .backend = .manual, .filesystem_io = io });
    defer runtime.deinit();
    const options: db.OpenOptions = .{ .backend_runtime = &runtime, .identity_namespace = .{ .table_id = 21, .shard_id = 22, .range_id = 22 }, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false };
    var target = try db.DB.open(a, path, options);
    var live = true;
    defer if (live) target.close();
    var create = try local.sql_compiler.compile(a, "CREATE TABLE population(n BIGINT,j JSONB)", .{});
    defer create.deinit();
    const declaration = try local.sql_ddl_runtime.createSchemaAlloc(owned, create.statement.create_table);
    try target.setSchemaJson(a, declaration);
    const schema = try local.storage_schema.serializeSchema(owned, target.core.schema.?);
    var binding: population.Binding = .{ .capture_id = @splat(1), .definition = @splat(2), .source_definition = @splat(3), .target_schema = staging.digest(schema), .principal_instance = @splat(5), .catalog_revision = 6, .write_version = 42, .partition = 22 };
    if (keyed) {
        var content = population.contentStart();
        for (0..257) |ordinal| content = try population.contentNext(content, try testPopulationRow(owned, ordinal, image));
        binding.transaction_rows = .{ .image = image.?, .transaction = @splat(10), .generation_nonce = @splat(11), .source_rows = 257, .rows = 257, .content = content };
    }
    const scope: staging.Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = try binding.digest(), .source_namespace = .{ .table_id = 0, .shard_id = 0, .range_id = 0 }, .target_namespace = options.identity_namespace.?, .target_schema_digest = binding.target_schema, .population = binding, .catalog_intent_digest = if (keyed) @splat(12) else null };
    try target.reserveRestoreStagingScoped(a, scope);
    const Apply = struct {
        target: *db.DB,
        scope: staging.Digest,
        index: u64 = 0,
        lose_reply: bool = false,
        fn propose(raw: *anyopaque, input: db.types.BatchRequest, context: operation.RequestContext) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.ensureActive();
            var batch = input;
            batch.restore_staging_scope = self.scope;
            try @import("server_db_adapter.zig").applyOrdered(self.target, batch, .{ .term = 1, .index = self.index + 1 });
            self.index += 1;
            if (self.lose_reply) {
                self.lose_reply = false;
                return error.InjectedPopulationReplyLoss;
            }
        }
    };
    var apply: Apply = .{ .target = &target, .scope = scope.digest() };
    const env: Environment = .{ .io = io, .runtime = &runtime, .location_options = .{}, .cache_path = try std.fmt.allocPrint(owned, "{s}/unused-source", .{root}), .proposer = .{ .ptr = &apply, .propose = Apply.propose } };
    var response = try executeResident(a, &target, env, .{ .scope = scope, .action = .begin }, .{});
    try std.testing.expectEqual(@as(u64, 0), response.population.?.rows);
    const capture: Request = .{ .scope = scope, .action = .capture_initial };
    try std.testing.expectError(
        if (image == .frozen) error.RelationPopulationChanged else error.InvalidRestoreStagingCommand,
        executeResident(a, &target, env, capture, .{}),
    );
    try std.testing.expectError(error.RestoreStagingInProgress, executeResident(a, &target, env, .{ .scope = scope, .action = .validate }, .{}));
    var offset: u64 = 0;
    while (offset < 257) {
        const count: usize = @intCast(@min(128, 257 - offset));
        const rows = try owned.alloc(population.Row, count);
        for (rows, 0..) |*row, index| row.* = try testPopulationRow(owned, offset + index, image);
        const cursor = response.population.?;
        const page: population.Page = .{ .binding = cursor.binding, .sequence = cursor.pages, .first_row = cursor.rows, .previous = cursor.chain, .rows = rows };
        const request: Request = .{ .scope = scope, .action = .import_page, .population_page = page };
        if (offset == 0) {
            // A changed body cannot borrow an already-prepared delivery receipt.
            var prepared = try local.storage_db_relational_population_staging.prepare(a, &target, scope, .{ .page = page });
            defer prepared.deinit();
            var corrupted = prepared.batch.?;
            const changed = try owned.dupe(db.types.BatchWrite, corrupted.writes);
            if (keyed) {
                changed[0].key = "forged-primary-key";
                const timestamps = try owned.dupe(staging.Timestamp, corrupted.restore_staging.?.import_page.timestamps);
                timestamps[0].key = changed[0].key;
                corrupted.restore_staging.?.import_page.timestamps = timestamps;
            } else changed[0].value = "{\"n\":999,\"j\":null}";
            corrupted.writes = changed;
            corrupted.restore_staging_scope = scope.digest();
            try std.testing.expectError(error.InvalidRelationPopulation, @import("server_db_adapter.zig").applyOrdered(&target, corrupted, .{ .term = 1, .index = apply.index + 1 }));
            apply.lose_reply = true;
            try std.testing.expectError(error.InjectedPopulationReplyLoss, executeResident(a, &target, env, request, .{}));
        }
        response = try executeResident(a, &target, env, request, .{});
        const applied = apply.index;
        response = try executeResident(a, &target, env, request, .{});
        try std.testing.expectEqual(applied, apply.index);
        offset += count;
        try std.testing.expectEqual(offset, response.rows);
        target.close();
        live = false;
        target = try db.DB.open(a, path, options);
        live = true;
        response = try executeResident(a, &target, env, .{ .scope = scope, .action = .status }, .{});
        try std.testing.expectEqual(offset, response.population.?.rows);
        try std.testing.expect(!response.population.?.sealed);
    }
    const complete: Request = .{ .scope = scope, .action = .import_page, .population_complete = response.population.?.completion() };
    apply.lose_reply = true;
    try std.testing.expectError(error.InjectedPopulationReplyLoss, executeResident(a, &target, env, complete, .{}));
    const sealed_index = apply.index;
    response = try executeResident(a, &target, env, complete, .{});
    try std.testing.expectEqual(sealed_index, apply.index);
    try std.testing.expect(response.population.?.sealed);
    try std.testing.expectEqual(staging.Phase.imported, response.phase);
    if (image == .frozen) {
        const captured = try executeResident(a, &target, env, capture, .{});
        const handle = captured.frozen_image orelse return error.MissingPopulationRow;
        try handle.requireScope(scope);
        target.close();
        live = false;
        target = try db.DB.open(a, path, options);
        live = true;
        const reopened = try executeResident(a, &target, env, capture, .{});
        try std.testing.expectEqualDeep(handle, reopened.frozen_image.?);
        try std.testing.expectEqual(sealed_index, apply.index);
        return;
    }
    response = try executeResident(a, &target, env, .{ .scope = scope, .action = .validate }, .{});
    try std.testing.expectEqual(staging.Phase.validated, response.phase);
    response = try executeResident(a, &target, env, .{ .scope = scope, .action = .publish }, .{});
    try std.testing.expectEqual(staging.Phase.published, response.phase);
    for (0..257) |ordinal| {
        const generated = population.rowKey(binding.capture_id, ordinal);
        const key = if (keyed) (try testPopulationRow(owned, ordinal, image)).key.? else &generated;
        const value = (try target.get(a, key)) orelse return error.MissingPopulationRow;
        defer a.free(value);
        var row = try std.json.parseFromSlice(std.json.Value, a, value, .{});
        defer row.deinit();
        try std.testing.expectEqual(@as(i64, @intCast(ordinal)), row.value.object.get("n").?.integer);
    }
    var typed = try target.beginRelationalRows(a, .{ .fields = &.{ "n", "j" } });
    defer typed.deinit();
    var seen: usize = 0;
    while (true) {
        var page = try typed.nextTypedPage(a, io, .{ .time_ns = std.time.ns_per_s });
        defer page.deinit();
        for (page.rows) |row| {
            const ordinal = try std.fmt.parseInt(u64, row.key[row.key.len - 16 ..], 16);
            try std.testing.expectEqualSlices(bool, &.{ false, ordinal % 2 != 0 }, row.sql_nulls.?);
            seen += 1;
        }
        if (!page.more) break;
    }
    try std.testing.expectEqual(@as(usize, 257), seen);
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeResident(a, &target, env, complete, .{}));
}

test "restore owner SQL population query delivery resolves lost ACKs and refuses fresh evaluation on recovery" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const local = @import("antfly_local_sources");
    const population = local.storage_db_relational_population_contract;
    const delivery = @import("../api/sql/execution/population_delivery.zig");
    const catalog = local.sql_catalog;
    const Backend = struct {
        fn resolve(_: *anyopaque, _: std.mem.Allocator, _: local.sql_ast.Name, _: catalog.Action) !catalog.Table {
            return error.TableNotFound;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            return error.UnexpectedRowScan;
        }
        fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
            return error.UnexpectedMutation;
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn ddl(_: *anyopaque, _: catalog.DdlAllocators, _: catalog.Ddl) !catalog.DdlOutcome {
            return error.UnexpectedMutation;
        }
    };
    var unused: u8 = 0;
    const backend: catalog.Backend = .{ .ptr = &unused, .execution_io = io, .vtable = &.{ .resolve = Backend.resolve, .scan = Backend.scan, .mutate = Backend.mutate, .checkpoint = Backend.checkpoint, .ddl = Backend.ddl } };
    var text: std.Io.Writer.Allocating = .init(a);
    defer text.deinit();
    try text.writer.writeAll("CREATE TABLE dst(n,j) AS VALUES ");
    for (0..257) |i| {
        if (i != 0) try text.writer.writeByte(',');
        try text.writer.print("({d}::BIGINT,'null'::JSONB)", .{i});
    }
    var compiled = try local.sql_compiler.compile(a, text.written(), .{});
    defer compiled.deinit();
    for ([_]bool{ false, true }) |interrupt| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const owned = arena.allocator();
        const source = try local.sql_relation_population.Source.init(owned, backend, &compiled, compiled.statement.catalog_ddl.population.?, &.{}, .{ .result_rows = 1 });
        defer source.deinit();
        const root = try tmp.dir.realPathFileAlloc(io, ".", owned);
        const path = try std.fmt.allocPrint(owned, "{s}/rows", .{root});
        var runtime = try db.background_runtime.BackendRuntime.init(a, .{ .backend = .manual, .filesystem_io = io });
        defer runtime.deinit();
        const options: db.OpenOptions = .{ .backend_runtime = &runtime, .identity_namespace = .{ .table_id = 31, .shard_id = 32, .range_id = 32 }, .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false };
        var target = try db.DB.open(a, path, options);
        var live = true;
        defer if (live) target.close();
        try target.setSchemaJson(a, source.schema_json);
        const native_schema = try local.storage_schema.serializeSchema(owned, target.core.schema.?);
        const binding: population.Binding = .{ .capture_id = @splat(1), .definition = source.definition, .source_definition = source.source_definition, .target_schema = staging.digest(native_schema), .principal_instance = @splat(5), .catalog_revision = 6, .write_version = 42, .partition = 32 };
        const scope: staging.Scope = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .source_artifact_digest = try binding.digest(), .source_namespace = .{ .table_id = 0, .shard_id = 0, .range_id = 0 }, .target_namespace = options.identity_namespace.?, .target_schema_digest = binding.target_schema, .population = binding };
        try target.reserveRestoreStagingScoped(a, scope);
        const Receiver = struct {
            target: *db.DB,
            runtime: *db.background_runtime.BackendRuntime,
            path: []const u8,
            cache: []const u8,
            options: db.OpenOptions,
            scope: staging.Digest,
            live: *bool,
            index: u64 = 0,
            page_reply_losses: usize = 0,
            seal_reply_losses: usize = 0,
            reopen_count: usize = 0,
            fn propose(raw: *anyopaque, input: db.types.BatchRequest, context: operation.RequestContext) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try context.ensureActive();
                var batch = input;
                batch.restore_staging_scope = self.scope;
                try @import("server_db_adapter.zig").applyOrdered(self.target, batch, .{ .term = 1, .index = self.index + 1 });
                self.index += 1;
                if (input.restore_staging) |command| if (command == .import_page) {
                    const admitted = command.import_page.population.?;
                    if (admitted == .page and self.page_reply_losses == 0) {
                        self.page_reply_losses += 1;
                        return error.InjectedPopulationReplyLoss;
                    }
                    if (admitted == .complete and self.seal_reply_losses == 0) {
                        self.seal_reply_losses += 1;
                        return error.InjectedPopulationReplyLoss;
                    }
                };
            }
            fn environment(self: *@This()) Environment {
                return .{ .io = std.testing.io, .runtime = self.runtime, .location_options = .{}, .cache_path = self.cache, .proposer = .{ .ptr = self, .propose = propose } };
            }
            fn execute(raw: *anyopaque, alloc: std.mem.Allocator, _: []const u8, _: u64, request: Request, context: operation.RequestContext) !Response {
                const self: *@This() = @ptrCast(@alignCast(raw));
                const outcome = executeResident(alloc, self.target, self.environment(), request, context);
                // Close only after the resident operation unwinds, including
                // its failed proposal path. Recovered status must come from
                // durable native progress, never from an in-memory response.
                if (request.action == .import_page) {
                    self.target.close();
                    self.live.* = false;
                    self.target.* = try db.DB.open(alloc, self.path, self.options);
                    self.live.* = true;
                    self.reopen_count += 1;
                }
                return outcome;
            }
        };
        var receiver: Receiver = .{ .target = &target, .runtime = &runtime, .path = path, .cache = try std.fmt.allocPrint(owned, "{s}/unused", .{root}), .options = options, .scope = scope.digest(), .live = &live };
        const destination: delivery.Destination = .{ .port = .{ .ptr = &receiver, .execute_fn = Receiver.execute }, .table = "dst", .group = 32, .scope = scope };
        const Fault = struct {
            source: catalog.PopulationSource,
            calls: usize = 0,
            fail: bool,
            fn next(raw: *anyopaque, count: u32) !?[]const population.Row {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.fail and self.calls != 0) return error.QueryCanceled;
                self.calls += 1;
                return self.source.next(self.source.ptr, count);
            }
            fn finish(raw: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try self.source.finish(self.source.ptr);
            }
            fn iface(self: *@This()) catalog.PopulationSource {
                var result = self.source;
                result.ptr = self;
                result.next = next;
                result.finish = finish;
                return result;
            }
        };
        var fault: Fault = .{ .source = source.iface(), .fail = interrupt };
        if (interrupt) {
            try std.testing.expectError(error.QueryCanceled, delivery.deliver(a, destination, fault.iface(), .{}));
            const status = try executeResident(a, &target, receiver.environment(), .{ .scope = scope, .action = .status }, .{});
            try std.testing.expectEqual(@as(u64, 128), status.population.?.rows);
            try std.testing.expect(!status.population.?.sealed);
            const replacement = try local.sql_relation_population.Source.init(owned, backend, &compiled, compiled.statement.catalog_ddl.population.?, &.{}, .{});
            defer replacement.deinit();
            try std.testing.expectError(error.SourceSnapshotIncomplete, delivery.deliver(a, destination, replacement.iface(), .{}));
            try std.testing.expect(replacement.stream == null);
            try std.testing.expectError(error.RestoreStagingInProgress, executeResident(a, &target, receiver.environment(), .{ .scope = scope, .action = .validate }, .{}));
            _ = try executeResident(a, &target, receiver.environment(), .{ .scope = scope, .action = .cancel }, .{});
        } else {
            const complete = try delivery.deliver(a, destination, fault.iface(), .{});
            try std.testing.expect(complete.sealed);
            try std.testing.expectEqual(@as(u64, 257), complete.rows);
            try std.testing.expectEqual(@as(usize, 1), receiver.page_reply_losses);
            try std.testing.expectEqual(@as(usize, 1), receiver.seal_reply_losses);
            try std.testing.expectEqual(@as(usize, 4), receiver.reopen_count);
            const calls = fault.calls;
            const replay = try delivery.deliver(a, destination, fault.iface(), .{});
            try std.testing.expectEqualDeep(complete, replay);
            try std.testing.expectEqual(calls, fault.calls);
            _ = try executeResident(a, &target, receiver.environment(), .{ .scope = scope, .action = .validate }, .{});
            _ = try executeResident(a, &target, receiver.environment(), .{ .scope = scope, .action = .publish }, .{});
            for (0..257) |ordinal| {
                const bytes = (try target.get(a, &population.rowKey(binding.capture_id, ordinal))) orelse return error.MissingPopulationRow;
                defer a.free(bytes);
                var row = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
                defer row.deinit();
                try std.testing.expectEqual(@as(i64, @intCast(ordinal)), row.value.object.get("n").?.integer);
                try std.testing.expect(row.value.object.get("j").? == .null);
            }
            var typed = try target.beginRelationalRows(a, .{ .fields = &.{ "n", "j" } });
            defer typed.deinit();
            var count: usize = 0;
            while (true) {
                var page = try typed.nextTypedPage(a, io, .{ .time_ns = std.time.ns_per_s });
                defer page.deinit();
                for (page.rows) |row| {
                    try std.testing.expectEqualSlices(bool, &.{ false, false }, row.sql_nulls.?);
                    count += 1;
                }
                if (!page.more) break;
            }
            try std.testing.expectEqual(@as(usize, 257), count);
        }
    }
}

test {
    _ = @import("../api/sql/execution/population_delivery.zig");
    _ = @import("../api/sql/recovery/population_recovery.zig");
    _ = @import("sql_population_cohort_test.zig");
}
