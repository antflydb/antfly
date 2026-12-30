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

//! Storage-owned batch, enrichment configuration, restore, and backup operations.

const builtin = @import("builtin");
const std = @import("std");
const record_reader = @import("antfly-json").records;
const storage_engine = @import("engine_dispatch.zig").implementation;
pub const scraping = if (builtin.os.tag == .freestanding) @import("db/scraping_stub.zig") else @import("antfly_scraping");
pub const InferenceConnections = @import("../common/config.zig").Config.ConnectionsConfig;
const common_secrets = @import("../common/secrets.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const backups_api = @import("../api/backups.zig");
const metadata_table_provisioner = @import("../metadata/index_reconcile.zig");
const backup_restore = @import("backup_restore.zig");
const doc_identity = @import("db/doc_identity.zig");
const hbc_mod = @import("hbc_adapter.zig");
const lsm_backend = @import("lsm_backend/mod.zig");
const portable_backup = @import("portable_backup.zig");
const resource_manager_mod = @import("resource_manager.zig");
const storage_schema = @import("schema.zig");
const tables_api = @import("../api/tables.zig");
const stored_destination_authorization = @import("../api/stored_destination_authorization.zig");
const managed_embedder = @import("../inference/managed_embedder.zig");
const remote_capabilities = @import("antfly_inference_remote_capabilities");
const db_embedder = @import("db/enrichment/embedder.zig");
const asset_producer_runtime = @import("../asset_producer_runtime.zig");
const asset_producer_mod = @import("db/enrichment/asset_producer.zig");
const document_extraction_mod = @import("db/enrichment/document_extraction.zig");
const platform_time = @import("antfly_platform").time;
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const control_only_storage_sources = false;
const contract = @import("../api/write_contract.zig");
pub const ManagedDbOpenMode = contract.ManagedDbOpenMode;
pub const StartupCatchUpMetadata = contract.StartupCatchUpMetadata;
pub const StorageKernelArtifactChildRangeBatchRequest = contract.StorageKernelArtifactChildRangeBatchRequest;
pub const StorageKernelArtifactDocumentRequest = contract.StorageKernelArtifactDocumentRequest;
pub const StorageKernelArtifactPlacementRequest = contract.StorageKernelArtifactPlacementRequest;
pub const StorageKernelArtifactRangeRequest = contract.StorageKernelArtifactRangeRequest;
pub const StorageKernelEmbeddingCorruptionRequest = contract.StorageKernelEmbeddingCorruptionRequest;
pub const StorageKernelReconcileResult = contract.StorageKernelReconcileResult;
pub const StorageKernelReconcileState = contract.StorageKernelReconcileState;
pub const encodeStorageKernelArtifactChildRangeBatchRequest = contract.encodeStorageKernelArtifactChildRangeBatchRequest;
pub const freeBackupShards = contract.freeBackupShards;
pub const freeStorageKernelBackupShards = contract.freeStorageKernelBackupShards;
pub const indexesJsonHasGeneratedEnrichment = contract.indexesJsonHasGeneratedEnrichment;
pub const indexesJsonNeedsAssetProducer = contract.indexesJsonNeedsAssetProducer;
pub const jsonStringHasGeneratedEnrichment = contract.jsonStringHasGeneratedEnrichment;
pub const jsonStringLooksStructured = contract.jsonStringLooksStructured;
pub const jsonStringNeedsAssetProducer = contract.jsonStringNeedsAssetProducer;
pub const jsonValueHasGeneratedEnrichment = contract.jsonValueHasGeneratedEnrichment;
pub const jsonValueNeedsAssetProducer = contract.jsonValueNeedsAssetProducer;
pub const objectIsModelBackedAssetEnrichment = contract.objectIsModelBackedAssetEnrichment;

pub fn nativeSnapshotAttemptTokenAlloc(
    alloc: std.mem.Allocator,
    io: std.Io,
    backup_id: []const u8,
    shard_label: []const u8,
) ![]u8 {
    var entropy: [16]u8 = undefined;
    try @import("antfly_platform").entropy.fill(io, &entropy);
    const nonce = std.fmt.bytesToHex(entropy, .lower);
    return try std.fmt.allocPrint(alloc, "{s}-{s}-attempt-{s}", .{ backup_id, shard_label, &nonce });
}

pub const native_snapshot_attempt_marker_suffix = ".native-backup-attempt.json";

pub const native_snapshot_attempt_marker_directory = ".native-backup-attempts";

pub const native_snapshot_attempt_stale_ns: i128 = 24 * std.time.ns_per_hour;

pub const native_snapshot_attempt_reclaim_limit: usize = 8;

pub const native_snapshot_attempt_scan_limit: usize = 8192;

pub const NativeSnapshotAttemptMarker = struct {
    snapshot_token: []const u8,
    created_at_unix_ns: i128,
};

/// Process/crash ownership for one native snapshot export. The kernel lease is
/// the authority that an attempt is still active; wall-clock age is used only
/// to bound how often abandoned attempts are considered for reclamation.
pub const NativeSnapshotAttempt = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    marker_path: []u8,
    lease: std.Io.File,
    active: bool = true,

    pub fn deinit(self: *@This()) void {
        if (!self.active) return;
        self.lease.close(self.io);
        deleteNativeSnapshotAttemptMarker(self.io, self.marker_path);
        self.alloc.free(self.marker_path);
        self.active = false;
    }

    fn abandonForTest(self: *@This()) void {
        std.debug.assert(builtin.is_test and self.active);
        self.lease.close(self.io);
        self.alloc.free(self.marker_path);
        self.active = false;
    }
};

pub fn nativeSnapshotAttemptMarkerPathAlloc(
    alloc: std.mem.Allocator,
    db_path: []const u8,
    snapshot_token: []const u8,
) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}.snapshots/{s}/{s}{s}", .{
        db_path,
        native_snapshot_attempt_marker_directory,
        snapshot_token,
        native_snapshot_attempt_marker_suffix,
    });
}

pub fn createNativeSnapshotAttemptMarker(
    alloc: std.mem.Allocator,
    io: std.Io,
    db_path: []const u8,
    snapshot_token: []const u8,
    created_at_unix_ns: i128,
) !NativeSnapshotAttempt {
    const snapshot_parent = try std.fmt.allocPrint(alloc, "{s}.snapshots", .{db_path});
    defer alloc.free(snapshot_parent);
    try fs_paths.createDirPathPortable(io, snapshot_parent);
    const marker_directory = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_parent, native_snapshot_attempt_marker_directory });
    defer alloc.free(marker_directory);
    try fs_paths.createDirPathPortable(io, marker_directory);
    const marker_path = try nativeSnapshotAttemptMarkerPathAlloc(alloc, db_path, snapshot_token);
    errdefer alloc.free(marker_path);
    errdefer deleteNativeSnapshotAttemptMarker(io, marker_path);
    const body = try std.json.Stringify.valueAlloc(alloc, NativeSnapshotAttemptMarker{
        .snapshot_token = snapshot_token,
        .created_at_unix_ns = created_at_unix_ns,
    }, .{});
    defer alloc.free(body);
    var file = try std.Io.Dir.cwd().createFile(io, marker_path, .{
        .read = true,
        .truncate = true,
        .exclusive = true,
        .lock = .exclusive,
        .lock_nonblocking = true,
    });
    errdefer file.close(io);
    var buffer: [4096]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try writer.interface.writeAll(body);
    try writer.end();
    try file.sync(io);
    try fs_paths.syncDirPortable(io, marker_directory);
    try fs_paths.syncDirPortable(io, snapshot_parent);
    return .{
        .alloc = alloc,
        .io = io,
        .marker_path = marker_path,
        .lease = file,
    };
}

pub fn deleteNativeSnapshotAttemptMarker(io: std.Io, marker_path: []const u8) void {
    std.Io.Dir.cwd().deleteFile(io, marker_path) catch |err| switch (err) {
        error.FileNotFound => return,
        else => {
            std.log.warn("failed to remove native snapshot attempt marker path={s} err={s}", .{ marker_path, @errorName(err) });
            return;
        },
    };
    const parent = std.fs.path.dirname(marker_path) orelse return;
    fs_paths.syncDirPortable(io, parent) catch |err| {
        std.log.warn("failed to sync native snapshot attempt marker deletion path={s} err={s}", .{ marker_path, @errorName(err) });
    };
}

pub fn reclaimStaleNativeSnapshotAttempts(
    alloc: std.mem.Allocator,
    io: std.Io,
    db_path: []const u8,
) !void {
    const snapshot_parent = try std.fmt.allocPrint(alloc, "{s}.snapshots", .{db_path});
    defer alloc.free(snapshot_parent);
    const marker_directory = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_parent, native_snapshot_attempt_marker_directory });
    defer alloc.free(marker_directory);
    var stale_tokens = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (stale_tokens.items) |token| alloc.free(token);
        stale_tokens.deinit(alloc);
    }
    const now = platform_time.realtimeNs();
    {
        var dir = std.Io.Dir.cwd().openDir(io, marker_directory, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer dir.close(io);
        var iterator = dir.iterate();
        var examined: usize = 0;
        while (try iterator.next(io)) |entry| {
            examined += 1;
            // Reclamation is bounded maintenance, not backup admission. A
            // large marker directory may defer some cleanup, but must not
            // turn historical cleanup debt into a foreground backup outage.
            if (examined > native_snapshot_attempt_scan_limit) break;
            if (stale_tokens.items.len == native_snapshot_attempt_reclaim_limit) break;
            if (entry.kind != .file or entry.name.len <= native_snapshot_attempt_marker_suffix.len or
                !std.mem.endsWith(u8, entry.name, native_snapshot_attempt_marker_suffix))
            {
                continue;
            }
            const token = entry.name[0 .. entry.name.len - native_snapshot_attempt_marker_suffix.len];
            if (std.mem.indexOfAny(u8, token, "/\\\x00") != null or
                std.mem.indexOf(u8, token, "-attempt-") == null)
            {
                continue;
            }
            // Age identifies candidates; the nonblocking kernel lease below is
            // the only proof that their owner is gone.
            var lease = dir.openFile(io, entry.name, .{
                .mode = .read_write,
                .lock = .exclusive,
                .lock_nonblocking = true,
            }) catch |err| switch (err) {
                error.WouldBlock => continue,
                error.FileNotFound => continue,
                error.FileLocksUnsupported => return error.FileLocksUnsupported,
                else => return err,
            };
            defer lease.close(io);
            var created_at_unix_ns: i128 = @intCast((try lease.stat(io)).mtime.toNanoseconds());
            const marker_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ marker_directory, entry.name });
            defer alloc.free(marker_path);
            if (std.Io.Dir.cwd().readFileAlloc(io, marker_path, alloc, .limited(4096)) catch null) |raw| {
                defer alloc.free(raw);
                if (record_reader.parseFromSlice(NativeSnapshotAttemptMarker, alloc, raw, .{})) |parsed_value| {
                    var parsed = parsed_value;
                    defer parsed.deinit();
                    if (std.mem.eql(u8, parsed.value.snapshot_token, token))
                        created_at_unix_ns = parsed.value.created_at_unix_ns;
                } else |_| {}
            }
            if (created_at_unix_ns > now or
                now - created_at_unix_ns < native_snapshot_attempt_stale_ns)
            {
                continue;
            }
            try stale_tokens.append(alloc, try alloc.dupe(u8, token));
        }
    }

    for (stale_tokens.items) |token| {
        const snapshot_root = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_parent, token });
        defer alloc.free(snapshot_root);
        // `deleteTree` is already idempotent for an absent path. Propagate
        // type/permission failures so a non-directory collision cannot be
        // silently orphaned while its durable marker is removed.
        try std.Io.Dir.cwd().deleteTree(io, snapshot_root);

        var cleanup_dir = std.Io.Dir.cwd().openDir(io, snapshot_parent, .{ .iterate = true }) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        defer cleanup_dir.close(io);
        const staging_prefix = try std.fmt.allocPrint(alloc, ".{s}.staging-", .{token});
        defer alloc.free(staging_prefix);
        var cleanup_iterator = cleanup_dir.iterate();
        while (try cleanup_iterator.next(io)) |entry| {
            if (entry.kind != .directory or !std.mem.startsWith(u8, entry.name, staging_prefix)) continue;
            const staging_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_parent, entry.name });
            defer alloc.free(staging_path);
            try std.Io.Dir.cwd().deleteTree(io, staging_path);
        }
        const marker_path = try nativeSnapshotAttemptMarkerPathAlloc(alloc, db_path, token);
        defer alloc.free(marker_path);
        deleteNativeSnapshotAttemptMarker(io, marker_path);
    }
    try fs_paths.syncDirPortable(io, snapshot_parent);
}

pub const local_schema_json_key = "\x00\x00__metadata__:schema_json";
const owner_catalog_initialized_key = @import("internal_keys.zig").owner_catalog_initialized_key;

fn loadOwnerCatalogContract(alloc: std.mem.Allocator, db: *db_mod.DB) !?[]u8 {
    return db.core.store.get(alloc, owner_catalog_initialized_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

fn persistOwnerCatalogContract(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !void {
    const stored = try loadOwnerCatalogContract(alloc, db);
    defer if (stored) |value| alloc.free(value);
    if (stored) |value| if (std.mem.eql(u8, value, indexes_json)) return;
    try db.core.store.put(owner_catalog_initialized_key, indexes_json);
}

fn persistPrivacyExecution(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !void {
    if (indexes_json.len == 0) return;
    const execution = (try @import("../privacy/catalog.zig").ownerExecution(alloc, indexes_json)) orelse return;
    const document = @import("../privacy/document.zig");
    const raw = try std.json.Stringify.valueAlloc(alloc, execution, .{});
    defer alloc.free(raw);
    const prior = try db.core.getStoreValue(alloc, document.execution_key);
    defer if (prior) |value| alloc.free(value);
    if (prior) |value| if (std.mem.eql(u8, value, raw)) return;
    try db.core.store.put(document.execution_key, raw);
}

pub fn batchWritesAsTransactionWrites(writes: []const db_mod.types.BatchWrite) []const db_mod.types.TransactionWrite {
    return writes;
}

pub fn corruptEmbeddingArtifactInDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    doc_key: []const u8,
    index_name: []const u8,
) !bool {
    if (comptime storage_engine.enabled) return storage_engine.call("writeCorruptEmbeddingArtifactInDb", .{ alloc, db, doc_key, index_name });
    const dense_name = db.core.index_manager.denseEmbeddingName(index_name);
    const sparse_name = db.core.index_manager.sparseEmbeddingName(index_name);
    const candidate_names = [_]?[]const u8{
        index_name,
        dense_name,
        sparse_name,
    };
    const prefix = try db_mod.internal_keys.artifactTypePrefixAlloc(alloc, doc_key, "embedding");
    defer alloc.free(prefix);
    const artifacts = try db.core.scanStorePrefix(alloc, prefix);
    defer db_mod.docstore.DocStore.freeResults(alloc, artifacts);

    var fallback_key: ?[]const u8 = null;
    for (artifacts) |entry| {
        if (!db_mod.internal_keys.isEmbeddingArtifactKey(entry.key)) continue;
        if (fallback_key == null) fallback_key = entry.key;
        for (candidate_names) |candidate_opt| {
            const candidate = candidate_opt orelse continue;
            if (!db_mod.internal_keys.matchesEmbeddingArtifactName(entry.key, candidate)) continue;
            try db.core.store.put(entry.key, "bad-artifact");
            return true;
        }
    }

    if (fallback_key) |artifact_key| {
        try db.core.store.put(artifact_key, "bad-artifact");
        return true;
    }

    const injection_names = [_]?[]const u8{
        dense_name,
        sparse_name,
        index_name,
    };
    for (injection_names) |candidate_opt| {
        const candidate = candidate_opt orelse continue;
        const artifact_key = try db_mod.internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, doc_key, candidate);
        defer alloc.free(artifact_key);
        try db.core.store.put(artifact_key, "bad-artifact");
        return true;
    }

    return false;
}

pub const ManagedDbOpenOptions = struct {
    online_source_authority: ?@import("source_authority.zig").Kind = null,
    /// Private restore installs its historical read schema before physical
    /// projections. The ordinary empty producer config must not drop persisted
    /// projections on reopen; exact reservation reconciliation follows open.
    private_restore_bootstrap: bool = false,
    /// Identity captured with the route that selected the group. Supplying it
    /// prevents a cache miss from performing a second, potentially older,
    /// catalog read before creating the database.
    identity_namespace_override: ?doc_identity.Namespace = null,
    drain_resolver_backfill: bool = false,
    defer_resolver_workers: bool = false,
    source_table: []const u8 = "",
    destination_authorizer: ?stored_destination_authorization.Authorizer = null,
    schema_json_before_index_load: ?[]const u8 = null,
    /// Request-owned Raft progress must never sleep inside writer acquisition:
    /// the single cadence lane retries on its next tick and remains available
    /// to drive elections, heartbeats, and unrelated groups.
    retry_transient_writer_open: bool = true,
    /// HA replay must reconcile catalog-driven indexes while the node remains a
    /// read-only standby. Perform that structural reconciliation in an isolated
    /// workerless open, then reopen with the live HA gate before publishing the
    /// DB to any cache or caller.
    reconcile_for_replicated_apply: bool = false,
    /// Raft data groups: LEANN graphs change only through leader-planned
    /// records committed to the log.
    leann_replication: bool = false,
    inference_api_url: ?[]const u8 = null,
    /// Node-level default credential for `inference_api_url`. Managed
    /// embedders without their own `api_key` inherit it with the endpoint.
    inference_api_key: ?[]const u8 = null,
    inference_connections: ?*const InferenceConnections = null,
    remote_capability_cache: ?*remote_capabilities.Cache = null,
    replication_write_gate: ?db_mod.ReplicationWriteGate = null,
    replication_async_effect_mirror: ?db_mod.ReplicationAsyncEffectMirror = null,
    replication_async_batch_mirror: ?db_mod.ReplicationAsyncBatchMirror = null,
    replication_async_metadata_mirror: ?db_mod.ReplicationAsyncMetadataMirror = null,
    staged_generation: ?*const (if (control_only_storage_sources) anyopaque else db_mod.generation_lifecycle.StagedGeneration) = null,
    portable_restore_keys: ?*const backup_restore.RestoreRecipientKeys = null,
    /// Immutable native backend decision retained by PreparedRestore. Only
    /// repair execution policy and owned enrichment providers may be layered
    /// over this plan; storage topology remains the one admitted at the live
    /// target path.
    native_restore_open_plan: ?*const (if (control_only_storage_sources) anyopaque else db_mod.NativeRestoreOpenPlan) = null,
    identity_validation: StartupCatchUpMetadata.IdentityValidation = .exact,
    transaction_recovery: @import("db/transaction_recovery_contract.zig").Config = .{},
    dense_native_migration_policy_source: ?db_mod.DenseNativeMigrationPolicySource = null,
    /// Restrict metadata reconciliation during a cold open to one index. The
    /// full JSON remains available to construct managed producer runtimes, but
    /// sibling index and resolver catalogs are left untouched.
    reconcile_target_index_name: ?[]const u8 = null,
    /// A structural owner may reconfigure a resident writer under its own
    /// admission fence. Cache lookup must not retire that writer merely
    /// because the supplied desired metadata is newer; cold misses still open
    /// directly with the supplied configuration.
    reuse_cached_writer_for_metadata_reconcile: bool = false,
};

/// Install the exact private reservation before an owner is adopted. A
/// canceled owner may only reopen for authenticated cancellation recovery.
pub fn configureRestoreOwnerDb(alloc: std.mem.Allocator, db: *db_mod.DB, bootstrap: @import("db/restore_staging_contract.zig").OwnerBootstrap, allow_canceled: bool, hot_standby_replay: bool) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeConfigureRestoreOwnerDb", .{ alloc, db, bootstrap, allow_canceled, hot_standby_replay });
    if (allow_canceled and hot_standby_replay) return error.InvalidRestoreStagingCommand;
    try bootstrap.validate();
    if (!db.core.identity_namespace.eql(bootstrap.scope.target_namespace)) return error.RestoreStagingScopeChanged;
    if (try db.restoreStagingStatus(alloc)) |loaded| {
        var progress = loaded;
        defer progress.deinit();
        if (!std.mem.eql(u8, &progress.value.scope.digest(), &bootstrap.scope.digest())) return error.RestoreStagingScopeChanged;
        if (progress.value.phase == .canceled) {
            if (!allow_canceled and !hot_standby_replay) return error.RestoreStagingCanceled;
            // Recovery authority binds the entire immutable owner descriptor,
            // not merely its scope digest. Reject mismatched schema/index or
            // range bytes even after the target is terminal.
            try db.installRestoreStagingBootstrap(alloc, bootstrap);
            return;
        }
        if (progress.value.phase == .published) {
            if (allow_canceled) return error.RestoreStagingScopeChanged;
            // A published owner can split, merge or evolve its schema. Its
            // immutable bootstrap authenticates the original reservation.
            // Never reinstall those historical bounds over the live owner.
            const staging_contract = @import("db/restore_staging_contract.zig");
            const stored = (try db.core.getStoreValue(alloc, staging_contract.bootstrap_key)) orelse return error.RestoreStagingScopeChanged;
            defer alloc.free(stored);
            const expected = try bootstrap.encode(alloc);
            defer alloc.free(expected);
            if (!std.mem.eql(u8, stored, expected)) return error.RestoreStagingScopeChanged;
            return;
        }
    } else {
        if (db.core.table_catalog.row_count != 0) return error.RestoreStagingTargetNotEmpty;
        if (bootstrap.schema_json.len != 0) try db.setSchemaJson(alloc, bootstrap.schema_json);
    }
    try db.installRestoreStagingReadSchema(alloc, bootstrap.scope, bootstrap.read_schema_json);
    _ = try metadata_table_provisioner.reconcileDbIndexesWithOptions(alloc, db, bootstrap.indexes_json, .{ .restore_build_only = true });
    try db.updateRange(bootstrap.byte_range);
    try db.reserveRestoreStagingScoped(alloc, bootstrap.scope);
    try db.installRestoreStagingBootstrap(alloc, bootstrap);
}

pub const ManagedDbEnrichmentSet = struct {
    dense: ?db_embedder.DenseEmbedder = null,
    sparse: ?db_embedder.SparseEmbedder = null,
    asset_runtime: ?*asset_producer_runtime.Runtime = null,
    chunk_provider: ?db_mod.enrichment_runtime.ChunkProvider = null,
    generated: bool = false,

    pub fn deinit(self: *@This(), allocator: std.mem.Allocator) void {
        if (comptime storage_engine.enabled) return storage_engine.call("managedDbEnrichmentSetDeinit", .{ self, allocator }) catch @panic("incompatible storage owner");
        if (self.dense) |owned| owned.deinit(allocator);
        if (self.sparse) |owned| owned.deinit(allocator);
        if (self.asset_runtime) |runtime| {
            runtime.deinit();
            allocator.destroy(runtime);
        }
        if (self.chunk_provider) |*provider| provider.deinit();
    }

    fn enabled(self: @This()) bool {
        return self.dense != null or self.sparse != null or self.asset_runtime != null or self.generated;
    }

    fn config(self: @This()) db_mod.enrichment_runtime.Config {
        return .{
            .dense_embedder = self.dense,
            .sparse_embedder = self.sparse,
            .asset_producer = if (self.asset_runtime) |runtime| runtime.ownedProducer() else null,
            .chunk_provider = self.chunk_provider,
            .enable_without_producers = self.generated,
        };
    }

    fn forgetTransferred(self: *@This()) void {
        self.dense = null;
        self.sparse = null;
        self.asset_runtime = null;
        self.chunk_provider = null;
        self.generated = false;
    }

    pub fn takeConfig(self: *@This()) db_mod.enrichment_runtime.Config {
        const owned = self.config();
        self.forgetTransferred();
        return owned;
    }
};

/// `execution_context.DefaultCredential` resolver backed by the node secret
/// store (or the environment when no store is configured).
fn resolveInferenceCredential(resolver: ?*anyopaque, alloc: std.mem.Allocator, reference: []const u8) anyerror!?[]u8 {
    const store: ?*common_secrets.FileStore = if (resolver) |ptr| @ptrCast(@alignCast(ptr)) else null;
    var secret = (try common_secrets.SecretValue.initConfig(alloc, reference)) orelse return null;
    defer secret.deinit(alloc);
    return try secret.resolveOwned(alloc, store);
}

pub fn chunkProviderForRuntime(
    alloc: std.mem.Allocator,
    provider: ?managed_embedder.AntflyProvider,
    io: ?std.Io,
    remote_capability_cache: ?*remote_capabilities.Cache,
    inference_api_url: ?[]const u8,
    source_table: []const u8,
    inference_api_key: ?[]const u8,
    secret_store: ?*common_secrets.FileStore,
) !?db_mod.enrichment_runtime.ChunkProvider {
    const resolved_cache = if (provider) |resolved|
        resolved.remote_capability_cache orelse remote_capability_cache
    else
        remote_capability_cache;
    const callback = if (provider) |resolved| resolved.chunk_input else null;
    const context_callback = if (provider) |resolved| resolved.chunk_input_with_context else null;
    const page_callback = if (provider) |resolved| resolved.chunk_page_with_context else null;
    if (callback == null and context_callback == null and page_callback == null and io == null and resolved_cache == null and inference_api_url == null)
        return null;

    var result = db_mod.enrichment_runtime.ChunkProvider{
        .execution = .{
            .default_endpoint = inference_api_url,
            .equivalent_route = try @import("../common/provider_transport_route.zig").configured(),
            .capability_cache = resolved_cache,
            .io = io,
            .routing = .{ .source_table = source_table },
            .default_credential = if (inference_api_key) |reference| .{
                .reference = reference,
                .resolver = secret_store,
                .resolve = resolveInferenceCredential,
            } else null,
        },
    };
    if (provider) |resolved| if (callback) |chunk_input| {
        result.ptr = resolved.ptr;
        result.boundary_dispatch = resolved.boundary_dispatch;
        result.chunk_input_callback = @ptrCast(chunk_input);
    };
    if (provider) |resolved| if (context_callback) |chunk_input| {
        result.ptr = resolved.ptr;
        result.boundary_dispatch = resolved.boundary_dispatch;
        result.chunk_input_with_context_callback = @ptrCast(chunk_input);
    };
    if (provider) |resolved| if (page_callback) |callback_page| {
        result.ptr = resolved.ptr;
        result.boundary_dispatch = resolved.boundary_dispatch;
        result.chunk_page_with_context_callback = @ptrCast(callback_page);
    };
    var owned = try result.ownExecutionStrings(alloc);
    errdefer owned.deinit();
    if (io) |runtime_io| try owned.attachOwnedHttpClient(runtime_io);
    return owned;
}

pub fn createManagedDbEnrichments(
    allocator: std.mem.Allocator,
    raw_indexes_json: []const u8,
    runtime: ?*db_mod.background_runtime.BackendRuntime,
    local_provider: ?managed_embedder.AntflyProvider,
    remote_capability_cache: ?*remote_capabilities.Cache,
    inference_api_url: ?[]const u8,
    inference_api_key: ?[]const u8,
    source_table: []const u8,
    store: ?*common_secrets.FileStore,
    remote: ?*const scraping.RemoteContentConfig,
    inference_connections: ?*const InferenceConnections,
) !ManagedDbEnrichmentSet {
    if (comptime storage_engine.enabled) return storage_engine.call("writeCreateManagedDbEnrichments", .{ allocator, raw_indexes_json, runtime, local_provider, remote_capability_cache, inference_api_url, inference_api_key, source_table, store, remote, inference_connections });
    // Managed HTTP providers use a concurrent watchdog to enforce the
    // whole-request deadline. Reuse the table's backend executor so write
    // enrichment never falls back to the process-global single-threaded I/O,
    // where starting that watchdog correctly returns ConcurrencyUnavailable.
    const managed_io = if (runtime) |backend| backend.io() else null;
    var result = ManagedDbEnrichmentSet{};
    errdefer result.deinit(allocator);
    result.asset_runtime = if (try indexesJsonNeedsAssetProducer(allocator, raw_indexes_json)) blk: {
        const io = managed_io orelse return error.MissingBackendRuntimeIo;
        break :blk try asset_producer_runtime.Runtime.createOwned(allocator, io, .{
            .antfly_provider = local_provider,
            .inference_api_url = inference_api_url,
            .inference_api_key = inference_api_key,
            .secret_store = store,
            .inference_connections = inference_connections,
            .enable_index_attribution = true,
            .remote_capability_cache = remote_capability_cache,
            .source_table = source_table,
        });
    } else null;
    result.dense = try managed_embedder.ManagedEmbedder.createDenseEmbedderWithOptions(allocator, raw_indexes_json, .{ .antfly_provider = local_provider, .remote_capability_cache = remote_capability_cache, .io = managed_io, .bounded_http_request = managed_io != null, .secret_store = store, .inference_connections = inference_connections, .enable_index_attribution = true, .remote_content = remote, .inference_api_url = inference_api_url, .inference_api_key = inference_api_key, .source_table = source_table });
    result.sparse = try managed_embedder.ManagedEmbedder.createSparseEmbedderWithOptions(allocator, raw_indexes_json, .{ .antfly_provider = local_provider, .remote_capability_cache = remote_capability_cache, .io = managed_io, .bounded_http_request = managed_io != null, .secret_store = store, .inference_connections = inference_connections, .enable_index_attribution = true, .remote_content = remote, .inference_api_url = inference_api_url, .inference_api_key = inference_api_key, .source_table = source_table });
    result.chunk_provider = try chunkProviderForRuntime(
        allocator,
        local_provider,
        managed_io,
        remote_capability_cache,
        inference_api_url,
        source_table,
        inference_api_key,
        store,
    );
    result.generated = try indexesJsonHasGeneratedEnrichment(allocator, raw_indexes_json);
    return result;
}

pub fn reconfigureManagedDbEnrichmentRuntime(
    ignored_allocator: std.mem.Allocator,
    db: *db_mod.DB,
    indexes_json: []const u8,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    remote_capability_cache: ?*remote_capabilities.Cache,
    inference_api_url: ?[]const u8,
    inference_api_key: ?[]const u8,
    source_table: []const u8,
    secret_store: ?*common_secrets.FileStore,
    remote_content: ?*const scraping.RemoteContentConfig,
    inference_connections: ?*const InferenceConnections,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeReconfigureManagedDbEnrichmentRuntime", .{ ignored_allocator, db, indexes_json, backend_runtime, antfly_provider, remote_capability_cache, inference_api_url, inference_api_key, source_table, secret_store, remote_content, inference_connections });
    var enrichments = try createManagedDbEnrichments(
        db.runtime_alloc,
        indexes_json,
        backend_runtime,
        antfly_provider,
        remote_capability_cache,
        inference_api_url,
        inference_api_key,
        source_table,
        secret_store,
        remote_content,
        inference_connections,
    );
    defer enrichments.deinit(db.runtime_alloc);
    // An empty replacement is meaningful: dropping the last managed producer
    // must retire the old provider instead of leaving an unused runtime alive.
    try db.reconfigureEnrichmentRuntime(enrichments.takeConfig());
}

pub fn managedIndexBackends(
    source: ?db_mod.DenseNativeMigrationPolicySource,
) @TypeOf((db_mod.OpenOptions{}).index_backends) {
    return .{ .dense_native_migration_policy_source = source };
}

fn managedIndexBackendsFor(open_options: ManagedDbOpenOptions) @TypeOf((db_mod.OpenOptions{}).index_backends) {
    var out = managedIndexBackends(open_options.dense_native_migration_policy_source);
    out.leann_replication = open_options.leann_replication;
    return out;
}

pub fn prepareManagedSchemaBeforeIndexLoad(
    alloc: std.mem.Allocator,
    mode: ManagedDbOpenMode,
    schema_json: ?[]const u8,
) !?db_mod.SchemaBeforeIndexLoad {
    if (comptime storage_engine.enabled) return storage_engine.call("writePrepareManagedSchemaBeforeIndexLoad", .{ alloc, mode, schema_json });
    if (mode == .query_readonly or mode == .status_only) return null;
    // A restore descriptor binds the source's exact schema, including the
    // absence of one. Applying table-creation defaults here changes both the
    // public schema and runtime digest before the staged owner is verified.
    if (mode == .restore_repair and schema_json != null and schema_json.?.len == 0)
        return null;
    // Null means no authoritative contract was supplied; an explicit empty
    // contract means the default schema, even when there are no indexes.
    const effective = tables_api.effectiveSchemaJson(schema_json orelse return null);
    var parsed = try tables_api.parseValidatedTableSchema(alloc, effective);
    defer parsed.deinit(alloc);
    return .{
        .runtime_schema = try tables_api.deriveRuntimeTableSchema(alloc, parsed),
        .public_schema_json = effective,
    };
}

test "managed schema preparation preserves absent restore schema and normal create defaults" {
    const alloc = std.testing.allocator;
    try std.testing.expect((try prepareManagedSchemaBeforeIndexLoad(alloc, .restore_repair, null)) == null);
    try std.testing.expect((try prepareManagedSchemaBeforeIndexLoad(alloc, .restore_repair, "")) == null);
    const created = (try prepareManagedSchemaBeforeIndexLoad(alloc, .default, "")).?;
    defer storage_schema.freeSchema(alloc, created.runtime_schema);
    try std.testing.expectEqualStrings(tables_api.default_schema_json, created.public_schema_json.?);
}

pub fn openManagedDbWithIndexesJsonAndCacheModeWithRuntimeAndLocalAntflyAndIdentityWithOptions(
    alloc: std.mem.Allocator,
    path: []const u8,
    indexes_json: []const u8,
    lsm_cache: ?*lsm_backend.Cache,
    hbc_cache: ?*hbc_mod.Cache,
    lsm_root_generation: u64,
    resource_manager: ?*resource_manager_mod.ResourceManager,
    mode: ManagedDbOpenMode,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    secret_store: ?*common_secrets.FileStore,
    remote_content: ?*const scraping.RemoteContentConfig,
    identity_namespace: ?doc_identity.Namespace,
    options: ManagedDbOpenOptions,
) !db_mod.DB {
    if (comptime storage_engine.enabled) return storage_engine.call("writeOpenManagedDbWithIndexesJsonAndCacheModeWithRuntimeAndLocalAntflyAndIdentityWithOptions", .{ alloc, path, indexes_json, lsm_cache, hbc_cache, lsm_root_generation, resource_manager, mode, backend_runtime, antfly_provider, secret_store, remote_content, identity_namespace, options });
    const reconcile_mode: ManagedDbOpenMode = if (options.reconcile_for_replicated_apply) .restore_repair else mode;
    var reconcile_options = options;
    if (options.reconcile_for_replicated_apply) {
        reconcile_options.replication_write_gate = null;
        reconcile_options.replication_async_effect_mirror = null;
        reconcile_options.replication_async_batch_mirror = null;
        reconcile_options.replication_async_metadata_mirror = null;
    }
    var enrichments = try createManagedDbEnrichments(alloc, indexes_json, backend_runtime, antfly_provider, options.remote_capability_cache, options.inference_api_url, options.inference_api_key, options.source_table, secret_store, remote_content, options.inference_connections);
    // takeConfig() clears every transferred owner. An unconditional defer is
    // therefore both the success-path cleanup for an unused provider-only set
    // and the error-path cleanup for a partially constructed replacement.
    defer enrichments.deinit(alloc);

    const openDb = struct {
        fn run(
            allocator: std.mem.Allocator,
            db_path: []const u8,
            enrichment_cfg: ?db_mod.enrichment_runtime.Config,
            cache: ?*lsm_backend.Cache,
            vector_cache: ?*hbc_mod.Cache,
            root_generation: u64,
            manager: ?*resource_manager_mod.ResourceManager,
            open_mode: ManagedDbOpenMode,
            runtime: ?*db_mod.background_runtime.BackendRuntime,
            store: ?*common_secrets.FileStore,
            remote: ?*const scraping.RemoteContentConfig,
            namespace: ?doc_identity.Namespace,
            open_options: ManagedDbOpenOptions,
        ) !db_mod.DB {
            var unclaimed_enrichment = enrichment_cfg;
            defer if (unclaimed_enrichment) |*config|
                db_mod.enrichment_runtime.releaseConfigProviders(allocator, config);
            const schema_before_index_load = try prepareManagedSchemaBeforeIndexLoad(allocator, open_mode, open_options.schema_json_before_index_load);
            defer if (schema_before_index_load) |schema| storage_schema.freeSchema(allocator, schema.runtime_schema);

            // Resolve policy first, then open once. Separate DB-valued switch
            // branches reserve a large return slot per branch in Debug, which
            // can overflow the bounded transition task stack.
            var resolved_options: db_mod.OpenOptions = resolve_options: {
                if (open_options.native_restore_open_plan) |native_plan| {
                    if (open_mode != .restore_repair) return error.InvalidNativeRestoreOpenMode;
                    const staged_generation = open_options.staged_generation orelse
                        return error.InvalidGenerationTransition;
                    var resolved = try native_plan.optionsForStagedGeneration(staged_generation);
                    // The plan owns every storage/root decision. These overlays
                    // are request-scoped runtime policy or move-only providers and
                    // cannot redirect candidate I/O outside the staged generation.
                    resolved.secret_store = store;
                    resolved.remote_content = remote;
                    resolved.identity_namespace = namespace;
                    resolved.prefer_existing_identity_namespace = namespace != null;
                    resolved.enrichment = enrichment_cfg;
                    resolved.online_source_authority = open_options.online_source_authority orelse resolved.online_source_authority;
                    resolved.replication_write_gate = open_options.replication_write_gate;
                    resolved.replication_async_effect_mirror = null;
                    resolved.replication_async_batch_mirror = null;
                    resolved.replication_async_metadata_mirror = null;
                    resolved.schema_before_index_load = schema_before_index_load;
                    resolved.open_mode = .writer_no_replay;
                    resolved.start_index_workers = false;
                    resolved.start_optional_runtimes = enrichment_cfg != null;
                    resolved.start_optional_runtime_workers = false;
                    resolved.ttl_cleanup = .{ .enabled = false };
                    resolved.transaction_recovery = .{ .enabled = false };
                    resolved.text_merge = .{ .enabled = false };
                    resolved.index_backends.dense_native_migration_policy_source = open_options.dense_native_migration_policy_source;
                    resolved.index_backends.leann_replication = open_options.leann_replication;
                    break :resolve_options resolved;
                }

                const base: db_mod.OpenOptions = .{
                    .lsm_cache = cache,
                    .hbc_cache = vector_cache,
                    .index_backends = managedIndexBackendsFor(open_options),
                    .lsm_root_generation = root_generation,
                    .resource_manager = manager,
                    .backend_runtime = runtime,
                    .secret_store = store,
                    .remote_content = remote,
                    .identity_namespace = namespace,
                    .prefer_existing_identity_namespace = namespace != null,
                    .enrichment = enrichment_cfg,
                    .online_source_authority = open_options.online_source_authority,
                    .replication_write_gate = open_options.replication_write_gate,
                    .replication_async_effect_mirror = open_options.replication_async_effect_mirror,
                    .replication_async_batch_mirror = open_options.replication_async_batch_mirror,
                    .replication_async_metadata_mirror = open_options.replication_async_metadata_mirror,
                    .transaction_recovery = open_options.transaction_recovery,
                    .schema_before_index_load = schema_before_index_load,
                    .start_resolver_workers = !open_options.defer_resolver_workers,
                };
                break :resolve_options switch (open_mode) {
                    .default => if (enrichment_cfg != null)
                        base
                    else
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .replication_async_effect_mirror = open_options.replication_async_effect_mirror,
                            .replication_async_batch_mirror = open_options.replication_async_batch_mirror,
                            .replication_async_metadata_mirror = open_options.replication_async_metadata_mirror,
                            .transaction_recovery = open_options.transaction_recovery,
                            .schema_before_index_load = schema_before_index_load,
                            .start_resolver_workers = !open_options.defer_resolver_workers,
                        },
                    .default_async, .writer_no_replay => if (enrichment_cfg != null)
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .enrichment = enrichment_cfg,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .replication_async_effect_mirror = open_options.replication_async_effect_mirror,
                            .replication_async_batch_mirror = open_options.replication_async_batch_mirror,
                            .replication_async_metadata_mirror = open_options.replication_async_metadata_mirror,
                            .transaction_recovery = open_options.transaction_recovery,
                            .schema_before_index_load = schema_before_index_load,
                            .start_resolver_workers = !open_options.defer_resolver_workers,
                            .open_mode = .writer_no_replay,
                            // The managed write cache opens DBs synchronously while
                            // table/index metadata can still be settling. Keep
                            // index catalog opens serial on this no-replay path
                            // until the parallel index opener is allocator-safe.
                            .index_open_parallelism = 1,
                        }
                    else
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .replication_async_effect_mirror = open_options.replication_async_effect_mirror,
                            .replication_async_batch_mirror = open_options.replication_async_batch_mirror,
                            .replication_async_metadata_mirror = open_options.replication_async_metadata_mirror,
                            .transaction_recovery = open_options.transaction_recovery,
                            .schema_before_index_load = schema_before_index_load,
                            .start_resolver_workers = !open_options.defer_resolver_workers,
                            .open_mode = .writer_no_replay,
                            .index_open_parallelism = 1,
                        },
                    .startup_catch_up => .{
                        .lsm_cache = cache,
                        .hbc_cache = vector_cache,
                        .index_backends = managedIndexBackendsFor(open_options),
                        .lsm_root_generation = root_generation,
                        .resource_manager = manager,
                        .backend_runtime = runtime,
                        .secret_store = store,
                        .remote_content = remote,
                        .identity_namespace = namespace,
                        .prefer_existing_identity_namespace = namespace != null,
                        .online_source_authority = open_options.online_source_authority,
                        .replication_write_gate = open_options.replication_write_gate,
                        .schema_before_index_load = schema_before_index_load,
                        .start_resolver_workers = !open_options.defer_resolver_workers,
                        .open_mode = .writer_no_replay,
                        .start_index_workers = false,
                        .enrichment = if (enrichment_cfg) |configured| blk: {
                            var bounded = configured;
                            // Loaded-state startup must not wait through the
                            // normal external-provider inline retry budget. One
                            // attempt records durable retry state; the startup
                            // scheduler owns later attempts.
                            bounded.inline_retry_max_attempts = 1;
                            // Startup is a short-lived foreground owner. If a
                            // retry budget was nearly exhausted before shutdown,
                            // do not convert one startup probe into terminal
                            // coverage before the long-lived worker can resume it.
                            // The persisted attempt count is retained, so the
                            // normal worker still enforces its bounded budget.
                            bounded.worker_retry_max_attempts = std.math.maxInt(u32);
                            break :blk bounded;
                        } else null,
                        // Startup catch-up drives enrichment synchronously below.
                        // Construct the runtime with metadata-owned providers, but
                        // do not leave workers attached to this short-lived owner.
                        .start_optional_runtimes = enrichment_cfg != null,
                        .start_optional_runtime_workers = false,
                        .ttl_cleanup = .{ .enabled = false },
                        .transaction_recovery = .{ .enabled = false },
                        .text_merge = .{ .enabled = false },
                        .staged_generation = open_options.staged_generation,
                    },
                    .restore_repair => if (enrichment_cfg != null)
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .enrichment = enrichment_cfg,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .schema_before_index_load = schema_before_index_load,
                            .start_resolver_workers = !open_options.defer_resolver_workers,
                            .open_mode = .writer_no_replay,
                            .start_index_workers = false,
                            .start_optional_runtime_workers = false,
                            .ttl_cleanup = .{ .enabled = false },
                            .transaction_recovery = .{ .enabled = false },
                            .text_merge = .{ .enabled = false },
                            .staged_generation = open_options.staged_generation,
                        }
                    else
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .schema_before_index_load = schema_before_index_load,
                            .start_resolver_workers = !open_options.defer_resolver_workers,
                            .open_mode = .writer_no_replay,
                            .start_index_workers = false,
                            .start_optional_runtimes = false,
                            .ttl_cleanup = .{ .enabled = false },
                            .transaction_recovery = .{ .enabled = false },
                            .text_merge = .{ .enabled = false },
                            .staged_generation = open_options.staged_generation,
                        },
                    .query_readonly => if (enrichment_cfg != null)
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .enrichment = enrichment_cfg,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .open_mode = .query_readonly,
                            .start_index_workers = false,
                            .ttl_cleanup = .{ .enabled = false },
                            .transaction_recovery = .{ .enabled = false },
                            .text_merge = .{ .enabled = false },
                        }
                    else
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .open_mode = .query_readonly,
                            .start_index_workers = false,
                            .ttl_cleanup = .{ .enabled = false },
                            .transaction_recovery = .{ .enabled = false },
                            .text_merge = .{ .enabled = false },
                        },
                    .status_only => if (enrichment_cfg != null)
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .enrichment = enrichment_cfg,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .open_mode = .status_only,
                            .start_index_workers = false,
                            .ttl_cleanup = .{ .enabled = false },
                            .transaction_recovery = .{ .enabled = false },
                            .text_merge = .{ .enabled = false },
                        }
                    else
                        .{
                            .lsm_cache = cache,
                            .hbc_cache = vector_cache,
                            .index_backends = managedIndexBackendsFor(open_options),
                            .lsm_root_generation = root_generation,
                            .resource_manager = manager,
                            .backend_runtime = runtime,
                            .secret_store = store,
                            .remote_content = remote,
                            .identity_namespace = namespace,
                            .prefer_existing_identity_namespace = namespace != null,
                            .online_source_authority = open_options.online_source_authority,
                            .replication_write_gate = open_options.replication_write_gate,
                            .open_mode = .status_only,
                            .start_index_workers = false,
                            .ttl_cleanup = .{ .enabled = false },
                            .transaction_recovery = .{ .enabled = false },
                            .text_merge = .{ .enabled = false },
                        },
                };
            };
            if (open_options.portable_restore_keys) |keys| {
                if (open_mode != .restore_repair or open_options.staged_generation == null or open_options.native_restore_open_plan != null)
                    return error.InvalidGenerationTransition;
                keys.configure(&resolved_options, false);
            }
            unclaimed_enrichment = null;
            return try db_mod.DB.open(allocator, db_path, resolved_options);
        }
    }.run;

    var db = blk: {
        const enrichment_cfg = if (enrichments.enabled()) enrichments.takeConfig() else null;
        const opened = try openDb(alloc, path, enrichment_cfg, lsm_cache, hbc_cache, lsm_root_generation, resource_manager, reconcile_mode, backend_runtime, secret_store, remote_content, identity_namespace, reconcile_options);
        break :blk opened;
    };
    var db_open = true;
    errdefer if (db_open) db.close();

    try validateProvisionedDbIdentityNamespaceWithPolicy(
        identity_namespace,
        options.identity_validation,
        &db,
    );
    if (mode == .status_only or mode == .query_readonly) return db;

    if (options.private_restore_bootstrap) {
        if (mode != .restore_repair) return error.InvalidNativeRestoreOpenMode;
        return db;
    }
    if ((mode == .startup_catch_up or mode == .restore_repair) and db.core.index_manager.hasLoadFailures()) {
        // Startup maintenance must preserve the failed generation so status
        // publication and repair discovery can report the original failure.
        // Catalog reconciliation is a structural-owner responsibility; doing
        // it here could delete a quarantined index and immediately collide
        // with the durable same-name cleanup fence.
        return db;
    }

    const index_reconcile_options: metadata_table_provisioner.ReconcileDbIndexOptions = .{
        .drain_resolver_backfill = options.drain_resolver_backfill,
        .embedding_options = .{
            .antfly_provider = antfly_provider,
            .inference_api_url = options.inference_api_url,
            .inference_api_key = options.inference_api_key,
            .inference_connections = options.inference_connections,
            .secret_store = secret_store,
            .source_table = options.source_table,
            .enable_index_attribution = true,
        },
        .source_table = options.source_table,
        .destination_authorizer = options.destination_authorizer,
    };
    const summary = if (options.reconcile_target_index_name) |target_index_name|
        try metadata_table_provisioner.reconcileDbIndexTargetWithOptions(alloc, &db, indexes_json, target_index_name, index_reconcile_options)
    else
        try metadata_table_provisioner.reconcileDbIndexesWithOptions(alloc, &db, indexes_json, index_reconcile_options);
    if (summary.indexManagerCatalogChanged() or options.reconcile_for_replicated_apply) {
        // First-open provisioning can mutate the live index manager. Reopen so
        // request work runs against the stabilized post-reconcile state.
        db.close();
        db_open = false;
        // `enrichments` is a move-only owner. The initial open consumes and
        // clears it when producers are enabled, but a provider-only set keeps
        // its chunk provider until this scope releases it. Do that before
        // replacing the aggregate; assignment would otherwise discard its
        // owned routing strings and HTTP client.
        enrichments.deinit(alloc);
        enrichments = try createManagedDbEnrichments(
            alloc,
            indexes_json,
            backend_runtime,
            antfly_provider,
            options.remote_capability_cache,
            options.inference_api_url,
            options.inference_api_key,
            options.source_table,
            secret_store,
            remote_content,
            options.inference_connections,
        );
        db = blk: {
            const enrichment_cfg = if (enrichments.enabled()) enrichments.takeConfig() else null;
            const opened = try openDb(alloc, path, enrichment_cfg, lsm_cache, hbc_cache, lsm_root_generation, resource_manager, mode, backend_runtime, secret_store, remote_content, identity_namespace, options);
            break :blk opened;
        };
        db_open = true;
        try validateProvisionedDbIdentityNamespaceWithPolicy(
            identity_namespace,
            options.identity_validation,
            &db,
        );
    }

    // Reconciliation uses admitManagedIndex. On populated tables its durable
    // intent owns source discovery across reopen. A second table-wide replay
    // here would bypass the producer selection, cursor and admission budget.
    return db;
}

pub fn loadLocalTableSchemaJson(alloc: std.mem.Allocator, db: *db_mod.DB) !?[]u8 {
    if (comptime storage_engine.enabled) return storage_engine.call("writeLoadLocalTableSchemaJson", .{ alloc, db });
    return db.core.store.get(alloc, local_schema_json_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

pub fn freeOwnedBatchWrites(alloc: std.mem.Allocator, writes: []const db_mod.types.BatchWrite) void {
    for (writes) |write| {
        alloc.free(@constCast(write.key));
        alloc.free(@constCast(write.value));
    }
    if (writes.len > 0) alloc.free(@constCast(writes));
}

pub const SchemaValidationWriteState = struct {
    const Kind = enum { write, delete };

    const Entry = struct {
        key: []u8,
        kind: Kind,
        value: ?[]u8 = null,

        pub fn deinit(self: *Entry, alloc: std.mem.Allocator) void {
            alloc.free(self.key);
            if (self.value) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    entries: std.ArrayListUnmanaged(Entry) = .empty,

    pub fn deinit(self: *SchemaValidationWriteState, alloc: std.mem.Allocator) void {
        for (self.entries.items) |*entry| entry.deinit(alloc);
        self.entries.deinit(alloc);
        self.* = undefined;
    }

    fn findIndex(self: *const SchemaValidationWriteState, key: []const u8) ?usize {
        for (self.entries.items, 0..) |entry, i| {
            if (std.mem.eql(u8, entry.key, key)) return i;
        }
        return null;
    }

    fn applyBorrowedWrite(self: *SchemaValidationWriteState, alloc: std.mem.Allocator, key: []const u8, value: []const u8) !void {
        const owned_value = try alloc.dupe(u8, value);
        errdefer alloc.free(owned_value);
        if (self.findIndex(key)) |idx| {
            const entry = &self.entries.items[idx];
            if (entry.value) |old_value| alloc.free(old_value);
            entry.kind = .write;
            entry.value = owned_value;
            return;
        }

        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        try self.entries.append(alloc, .{
            .key = owned_key,
            .kind = .write,
            .value = owned_value,
        });
    }

    fn applyDelete(self: *SchemaValidationWriteState, alloc: std.mem.Allocator, key: []const u8) !void {
        if (self.findIndex(key)) |idx| {
            const entry = &self.entries.items[idx];
            if (entry.value) |old_value| alloc.free(old_value);
            entry.kind = .delete;
            entry.value = null;
            return;
        }

        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        try self.entries.append(alloc, .{
            .key = owned_key,
            .kind = .delete,
        });
    }

    fn applyOwnedWrite(self: *SchemaValidationWriteState, alloc: std.mem.Allocator, key: []const u8, value: []u8) !void {
        if (self.findIndex(key)) |idx| {
            const entry = &self.entries.items[idx];
            if (entry.value) |old_value| alloc.free(old_value);
            entry.kind = .write;
            entry.value = value;
            return;
        }

        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        try self.entries.append(alloc, .{
            .key = owned_key,
            .kind = .write,
            .value = value,
        });
    }

    fn baseValue(self: *const SchemaValidationWriteState, key: []const u8) ?[]const u8 {
        const idx = self.findIndex(key) orelse return null;
        const entry = self.entries.items[idx];
        return switch (entry.kind) {
            .write => entry.value.?,
            .delete => null,
        };
    }

    fn hasRequestState(self: *const SchemaValidationWriteState, key: []const u8) bool {
        return self.findIndex(key) != null;
    }

    fn toOwnedWrites(self: *const SchemaValidationWriteState, alloc: std.mem.Allocator) ![]db_mod.types.BatchWrite {
        var count: usize = 0;
        for (self.entries.items) |entry| {
            if (entry.kind == .write) count += 1;
        }

        var out = try alloc.alloc(db_mod.types.BatchWrite, count);
        var filled: usize = 0;
        errdefer {
            for (out[0..filled]) |write| {
                alloc.free(@constCast(write.key));
                alloc.free(@constCast(write.value));
            }
            alloc.free(out);
        }

        var i: usize = 0;
        for (self.entries.items) |entry| {
            if (entry.kind != .write) continue;
            {
                const owned_key = try alloc.dupe(u8, entry.key);
                errdefer alloc.free(owned_key);
                const owned_value = try alloc.dupe(u8, entry.value.?);
                errdefer alloc.free(owned_value);
                out[i] = .{
                    .key = owned_key,
                    .value = owned_value,
                };
            }
            filled += 1;
            i += 1;
        }
        return out;
    }
};

pub fn portableBackupShardRelPath(alloc: std.mem.Allocator, backup_id: []const u8, group_id: u64) ![]u8 {
    if (group_id == 0) return try std.fmt.allocPrint(alloc, "{s}.afb", .{backup_id});
    return try std.fmt.allocPrint(alloc, "{s}/groups/{d}.afb", .{ backup_id, group_id });
}

pub fn exportPortableBackupShard(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    backup_root: []const u8,
    backup_id: []const u8,
    group_id: u64,
    shared_io: ?std.Io,
) ![]backups_api.ShardSnapshot {
    if (comptime storage_engine.enabled) return storage_engine.call("writeExportPortableBackupShard", .{ alloc, db, backup_root, backup_id, group_id, shared_io });
    return exportPortableBackupShardWithSeal(alloc, db, backup_root, backup_id, group_id, shared_io, null, .none);
}

pub fn exportPortableBackupShardWithSeal(alloc: std.mem.Allocator, db: *db_mod.DB, backup_root: []const u8, backup_id: []const u8, group_id: u64, shared_io: ?std.Io, sealed: ?@import("../api/backup_contract.zig").SealedHandle, cancellation: db_mod.types.CancellationToken) ![]backups_api.ShardSnapshot {
    if (comptime storage_engine.enabled) return storage_engine.call("writeExportPortableBackupShardWithSeal", .{ alloc, db, backup_root, backup_id, group_id, shared_io, sealed, cancellation });
    try cancellation.check();
    const shards = try alloc.alloc(backups_api.ShardSnapshot, 1);
    errdefer alloc.free(shards);
    shards[0] = .{ .group_id = group_id, .start_key = "", .snapshot_path = "" };
    errdefer shards[0].deinit(alloc);
    shards[0].snapshot_path = try portableBackupShardRelPath(alloc, backup_id, group_id);
    const dest_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ backup_root, shards[0].snapshot_path });
    defer alloc.free(dest_path);
    var source_summary: ?[]@import("portable_backup.zig").SourceGenerationAdmissionSummaryEntry = null;
    errdefer if (source_summary) |entries| @import("portable_backup.zig").freeSourceGenerationAdmissionSummary(alloc, entries);
    if (sealed) |proof| {
        const io = shared_io orelse db.backend_runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
        try exportPortableBackupFileWithSource(alloc, db.core.store, dest_path, io, .{ .db = db, .handle = proof.handle, .cancellation = cancellation, .source_generation_summary_output = &source_summary });
    } else try exportPortableBackupFile(alloc, db.core.store, dest_path, shared_io);

    const byte_range = db.getRange();
    shards[0].start_key = try alloc.dupe(u8, byte_range.start);
    shards[0].end_key = if (byte_range.end.len > 0) try alloc.dupe(u8, byte_range.end) else null;
    try cancellation.check();
    try backups_api.populateShardArtifactIntegrity(alloc, shared_io, .portable, dest_path, &shards[0]);
    if (sealed != null) {
        try populateAcceptedGenerationSummary(db.core.identity_namespace, source_summary orelse return error.BackupIntegrityFailure, &shards[0]);
        source_summary = null;
    }
    return shards;
}

/// Source-owner backup evidence only. New restore generations must remap the
/// source IDs; these descriptors never become active admission records by
/// simply copying the shard or importing its portable stream.
pub fn populateAcceptedGenerationSummary(namespace: @import("db/doc_identity.zig").Namespace, entries: []@import("portable_backup.zig").SourceGenerationAdmissionSummaryEntry, shard: *backups_api.ShardSnapshot) !void {
    const portable = @import("portable_backup.zig");
    const digest = try portable.sourceGenerationAdmissionSummaryDigest(namespace, entries);
    shard.accepted_generation_summary_digest = digest;
    shard.accepted_generation_summary = entries;
}

pub const NativeBackupShardSnapshot = struct {
    snapshot_root: []const u8,
    snapshot_attempt: NativeSnapshotAttempt,
    owned_io_receiver: ?*@import("antfly_runtime_abi").io_abi.Receiver = null,
    dest_root: []const u8,
    io: std.Io,
    cancellation: db_mod.types.CancellationToken,
    shard: backups_api.ShardSnapshot,
    owns_shard: bool = true,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        if (comptime storage_engine.enabled) return storage_engine.call("nativeBackupSnapshotDeinit", .{ self, alloc }) catch @panic("incompatible storage owner");
        deleteLocalNativeSnapshot(self.io, self.snapshot_root);
        self.snapshot_attempt.deinit();
        alloc.free(@constCast(self.snapshot_root));
        alloc.free(@constCast(self.dest_root));
        if (self.owns_shard) self.shard.deinit(alloc);
        if (self.owned_io_receiver) |receiver| alloc.destroy(receiver);
        self.* = undefined;
    }

    pub fn toShardsAlloc(self: *@This(), alloc: std.mem.Allocator) ![]backups_api.ShardSnapshot {
        const shards = try alloc.alloc(backups_api.ShardSnapshot, 1);
        shards[0] = self.shard;
        self.owns_shard = false;
        return shards;
    }
};

pub fn deleteLocalNativeSnapshot(io: std.Io, snapshot_root: []const u8) void {
    std.Io.Dir.cwd().deleteTree(io, snapshot_root) catch |err| {
        std.log.warn("failed to remove exported native snapshot staging root={s} err={s}", .{ snapshot_root, @errorName(err) });
    };
    if (std.fs.path.dirname(snapshot_root)) |parent| {
        fs_paths.syncDirPortable(io, parent) catch |err| {
            std.log.warn("failed to sync exported native snapshot deletion root={s} err={s}", .{ snapshot_root, @errorName(err) });
        };
    }
}

pub fn prepareNativeBackupShardSnapshot(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    db_path: []const u8,
    group_id: u64,
    plan: backups_api.TableBackupPlan,
) !NativeBackupShardSnapshot {
    if (comptime storage_engine.enabled) return storage_engine.call("writePrepareNativeBackupShardSnapshot", .{ alloc, db, db_path, group_id, plan });
    std.debug.assert(plan.format == .native);

    const snapshot_io = plan.io orelse db.backend_runtime.filesystemIo() orelse
        return error.BackendRuntimeIoUnavailable;
    try reclaimStaleNativeSnapshotAttempts(alloc, snapshot_io, db_path);
    const group_label = try std.fmt.allocPrint(alloc, "g{d}", .{group_id});
    defer alloc.free(group_label);
    const snapshot_token = try nativeSnapshotAttemptTokenAlloc(alloc, snapshot_io, plan.backup_id, group_label);
    defer alloc.free(snapshot_token);
    var snapshot_attempt = try createNativeSnapshotAttemptMarker(
        alloc,
        snapshot_io,
        db_path,
        snapshot_token,
        platform_time.realtimeNs(),
    );
    errdefer snapshot_attempt.deinit();
    _ = if (try @import("../api/backup_contract.zig").sealedHandleForGroup(plan.sealed_handles, group_id)) |handle|
        try db.exportBackupCohort(handle.handle, snapshot_token, plan.cancellation)
    else if (plan.relational_cohort_fence) |cohort|
        try db.snapshotRelationalCohort(snapshot_token, cohort, plan.cancellation)
    else
        try db.snapshotNativeWithCancellation(snapshot_token, plan.cancellation);

    const snapshot_root = try std.fmt.allocPrint(alloc, "{s}.snapshots/{s}", .{ db_path, snapshot_token });
    errdefer alloc.free(snapshot_root);
    const dest_root = try backups_api.shardSnapshotPath(alloc, plan.backup_root, plan.backup_id, group_id);
    errdefer alloc.free(dest_root);
    const rel_path = try backups_api.shardSnapshotRelPath(alloc, plan.backup_id, group_id);
    errdefer alloc.free(rel_path);

    const byte_range = db.getRange();
    const start_key = try alloc.dupe(u8, byte_range.start);
    errdefer alloc.free(start_key);
    const end_key = if (byte_range.end.len > 0) try alloc.dupe(u8, byte_range.end) else null;
    errdefer if (end_key) |value| alloc.free(value);

    const shard: backups_api.ShardSnapshot = .{
        .group_id = group_id,
        .start_key = start_key,
        .end_key = end_key,
        .snapshot_path = rel_path,
    };
    return .{
        .snapshot_root = snapshot_root,
        .snapshot_attempt = snapshot_attempt,
        .dest_root = dest_root,
        .io = snapshot_io,
        .cancellation = plan.cancellation,
        .shard = shard,
    };
}

pub fn copyPreparedNativeBackupShardSnapshot(
    alloc: std.mem.Allocator,
    native_snapshot: *NativeBackupShardSnapshot,
) ![]backups_api.ShardSnapshot {
    if (comptime storage_engine.enabled) return storage_engine.call("writeCopyPreparedNativeBackupShardSnapshot", .{ alloc, native_snapshot });
    runTestBeforeNativeBackupCopyHook();
    var integrity = try backups_api.copyNativeDirectoryWithIntegrityUsingIo(
        alloc,
        native_snapshot.io,
        native_snapshot.snapshot_root,
        native_snapshot.dest_root,
        native_snapshot.cancellation,
    );
    native_snapshot.shard.artifact_size_bytes = integrity.size_bytes;
    native_snapshot.shard.artifact_sha256 = integrity.sha256;
    integrity = undefined;
    var native_manifest_integrity = try backups_api.nativeGenerationManifestIntegrityAllocWithCancellation(
        alloc,
        native_snapshot.io,
        native_snapshot.dest_root,
        native_snapshot.cancellation,
    );
    native_snapshot.shard.native_manifest_size_bytes = native_manifest_integrity.size_bytes;
    native_snapshot.shard.native_manifest_sha256 = native_manifest_integrity.sha256;
    native_manifest_integrity = undefined;
    return try native_snapshot.toShardsAlloc(alloc);
}

pub fn backupStorageKernelOwnerDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    db_path: []const u8,
    group_id: u64,
    backup_root: []const u8,
    backup_id: []const u8,
    format: backups_api.BackupFormat,
) ![]backups_api.ShardSnapshot {
    if (comptime storage_engine.enabled) return storage_engine.call("writeBackupStorageKernelOwnerDb", .{ alloc, db, db_path, group_id, backup_root, backup_id, format });
    return backupStorageKernelOwnerDbWithControl(alloc, db, db_path, group_id, backup_root, backup_id, format, null, null, .{ .deadline_ns = std.math.maxInt(u64) });
}

pub fn backupStorageKernelOwnerDbWithControl(alloc: std.mem.Allocator, db: *db_mod.DB, db_path: []const u8, group_id: u64, backup_root: []const u8, backup_id: []const u8, format: backups_api.BackupFormat, cohort: ?@import("db/relational/integrity/topology_contract.zig").Fence, sealed: ?@import("db/native_backup_seal_contract.zig").Handle, control: backups_api.BackupOperationControl) ![]backups_api.ShardSnapshot {
    if (comptime storage_engine.enabled) return storage_engine.call("writeBackupStorageKernelOwnerDbWithControl", .{ alloc, db, db_path, group_id, backup_root, backup_id, format, cohort, sealed, control });
    try control.ensureActive();
    if (cohort) |fence| {
        const proof = sealed orelse return error.BackupSealMismatch;
        if (!proof.fence.eql(fence)) return error.BackupSealMismatch;
    }
    if (sealed) |proof| if (proof.fence.owner_group_id != group_id) return error.BackupSealMismatch;
    const handles = [_]@import("../api/backup_contract.zig").SealedHandle{.{ .handle = sealed orelse undefined, .source_node_id = 0 }};
    const plan: backups_api.TableBackupPlan = .{
        .backup_root = backup_root,
        .backup_id = backup_id,
        .format = format,
        // std.Io is intentionally not an ABI type. The storage unit creates
        // and owns the filesystem scheduler used by this coarse operation.
        .io = db.backend_runtime.filesystemIo(),
        .relational_cohort_fence = cohort,
        .sealed_handles = if (sealed != null) &handles else &.{},
        .cancellation = control.token(),
    };
    if (format == .portable)
        return try exportPortableBackupShardWithSeal(alloc, db, backup_root, backup_id, group_id, plan.io, if (sealed != null) handles[0] else null, control.token());
    var native_snapshot = try prepareNativeBackupShardSnapshot(
        alloc,
        db,
        db_path,
        group_id,
        plan,
    );
    defer native_snapshot.deinit(alloc);
    return try copyPreparedNativeBackupShardSnapshot(alloc, &native_snapshot);
}

pub fn exportPortableBackupFile(alloc: std.mem.Allocator, store: *db_mod.docstore.DocStore, path: []const u8, shared_io: ?std.Io) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeExportPortableBackupFile", .{ alloc, store, path, shared_io });
    if (shared_io) |io| return try exportPortableBackupFileWithIo(alloc, store, path, io);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    return try exportPortableBackupFileWithIo(alloc, store, path, io_impl.io());
}

pub fn exportPortableBackupFileWithIo(alloc: std.mem.Allocator, store: *db_mod.docstore.DocStore, path: []const u8, io: std.Io) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeExportPortableBackupFileWithIo", .{ alloc, store, path, io });
    return exportPortableBackupFileWithSource(alloc, store, path, io, null);
}

pub fn resolveWritesForSchemaValidation(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    base_writes: []const db_mod.types.BatchWrite,
    deletes: []const []const u8,
    transforms: []const db_mod.types.DocumentTransform,
) ![]db_mod.types.BatchWrite {
    if (comptime storage_engine.enabled) return storage_engine.call("writeResolveWritesForSchemaValidation", .{ alloc, db, base_writes, deletes, transforms });
    var state = SchemaValidationWriteState{};
    defer state.deinit(alloc);

    for (base_writes) |write| {
        try state.applyBorrowedWrite(alloc, write.key, write.value);
    }

    for (deletes) |key| {
        try state.applyDelete(alloc, key);
    }

    for (transforms) |transform| {
        const has_request_state = state.hasRequestState(transform.key);
        const existing_from_request = state.baseValue(transform.key);
        const existing_from_db = if (!has_request_state) try db.get(alloc, transform.key) else null;
        defer if (existing_from_db) |body| alloc.free(body);
        const existing = existing_from_request orelse existing_from_db;
        const resolved = db_mod.transform.resolveDocumentTransformWithReservedFields(alloc, existing, transform) catch |err| switch (err) {
            error.InvalidArgument, error.UnsupportedTransformOperation => return error.InvalidBatchRequest,
            else => return err,
        } orelse continue;

        state.applyOwnedWrite(alloc, transform.key, resolved) catch |err| {
            alloc.free(resolved);
            return err;
        };
    }

    return try state.toOwnedWrites(alloc);
}

/// Reject invalid selected group members before an authoritative Raft proposal.
/// Tables without grouping take only the immutable plan lease; they do not
/// repeat row parsing or relational preparation.
pub fn validateGroupedSourceBatch(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    writes: []const db_mod.types.BatchWrite,
    deletes: []const []const u8,
    transforms: []const db_mod.types.DocumentTransform,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeValidateGroupedSourceBatch", .{ alloc, db, writes, deletes, transforms });
    if (writes.len == 0 and transforms.len == 0) return;
    var pinned = try db.core.index_manager.acquireWritePlanSnapshot();
    defer pinned.release();
    const plan = pinned.plan().group_sources orelse return;
    if (plan.entries.len == 0) return;
    const effective = try resolveWritesForSchemaValidation(alloc, db, writes, deletes, transforms);
    defer freeOwnedBatchWrites(alloc, effective);
    var schema = db.core.acquireSchemaView();
    defer if (schema) |*view| view.release();
    for (effective) |write| {
        if (write.key.len > 0 and (write.key[0] == 0 or write.key[0] == 1)) continue;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        if (schema) |view| if (view.storageMode() == .relational) {
            var prepared = try @import("db/document_mapper.zig").PreparedRelationalWrite.init(scratch, write.key, write.value, view.validator(), view.tableSchema().*, view.physicalLayout());
            defer prepared.deinit(scratch);
            try prepared.requireLogicalRoot();
            _ = plan.prepareRow(scratch, write.key, prepared.parsedValue()) catch |err| switch (err) {
                error.InvalidGroupedSourceMember, error.GroupedSourceMemberTooLarge => return error.InvalidBatchRequest,
                else => return err,
            };
            continue;
        };
        const value = try std.json.parseFromSliceLeaky(std.json.Value, scratch, write.value, .{});
        _ = plan.prepareRow(scratch, write.key, value) catch |err| switch (err) {
            error.InvalidGroupedSourceMember, error.GroupedSourceMemberTooLarge => return error.InvalidBatchRequest,
            else => return err,
        };
    }
}

pub fn validateTableBatchAgainstLocalSchema(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    writes: []const db_mod.types.BatchWrite,
    deletes: []const []const u8,
    transforms: []const db_mod.types.DocumentTransform,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeValidateTableBatchAgainstLocalSchema", .{ alloc, db, writes, deletes, transforms });
    if (writes.len == 0 and deletes.len == 0 and transforms.len == 0) return;
    try validateGroupedSourceBatch(alloc, db, writes, deletes, transforms);
    // Relational writes are validated authoritatively by DB.batch after its
    // final transform resolution and while holding the schema generation's
    // apply lock. Repeating the API-level load/parse/transform pass doubles
    // CPU and allocation cost without improving error timing: both paths are
    // synchronous and return InvalidBatchRequest before any durable mutation.
    if (db.usesRelationalStorage()) return;
    {
        var view = db.core.acquireSchemaView();
        defer if (view) |*pinned| pinned.release();
        // The pinned native document pipeline now validates ordinary schemas
        // as well as generated expressions, after final transform coalescing.
        if (view) |pinned| if (pinned.validator() != null) return;
    }
    const schema_json = (try loadLocalTableSchemaJson(alloc, db)) orelse return;
    defer alloc.free(schema_json);
    if (schema_json.len == 0) return;

    const effective_writes = try resolveWritesForSchemaValidation(alloc, db, writes, deletes, transforms);
    defer freeOwnedBatchWrites(alloc, effective_writes);
    if (effective_writes.len == 0) return;

    var parsed_schema = try tables_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed_schema.deinit(alloc);
    try tables_api.validateWritesAgainstTableSchema(alloc, parsed_schema, effective_writes);
}

pub fn applyLocalTableSchemaJson(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    schema_json: []const u8,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeApplyLocalTableSchemaJson", .{ alloc, db, schema_json });
    const effective = if (schema_json.len == 0) tables_api.default_schema_json else schema_json;
    if (!try db.rehydrateSchemaJson(effective)) return db.setSchemaJson(alloc, effective);
    // Exact rehydration leaves the durable epoch untouched. A reopened
    // owner can still have schema-derived plans that need reconstruction.
    try db.core.index_manager.reloadAlgebraicSchemaConfigs(effective);
}

fn reportOwnerReconcile(id: ?u64, db: *db_mod.DB, phase: []const u8) void {
    if (id) |n| std.log.info("antfly_stall_reconcile id={d} path={s} phase={s}", .{ n, db.core.path, phase });
}

fn installOwnerTableSchema(alloc: std.mem.Allocator, db: *db_mod.DB, schema_json: []const u8, reconcile: bool, prepared: ?*db_mod.DB.PreparedSchemaRehydration, reconcile_id: ?u64) ![]const u8 {
    // The absent/empty catalog contract has the same canonical schema as
    // table creation. Never overwrite only the public marker: its validator
    // and the durable runtime layout must be committed in the same epoch.
    const effective_schema_json = if (schema_json.len == 0) tables_api.default_schema_json else schema_json;
    // Install the public and runtime forms together so storage-boundary writes
    // immediately use the same authoritative validator as API writes.
    // A cold owner may reopen while its durable backup fence is held. Opening
    // an exact descriptor is a read, not a schema mutation or a new HA event.
    reportOwnerReconcile(reconcile_id, db, "schema_rehydrate");
    const rehydrated = if (prepared) |candidate| try candidate.publish(true) else try db.rehydrateSchemaJsonMode(effective_schema_json, reconcile);
    if (!rehydrated) {
        reportOwnerReconcile(reconcile_id, db, "schema_install");
        try db.setOwnerSchemaJson(alloc, effective_schema_json, reconcile);
    }
    return effective_schema_json;
}

/// Installed producer configuration for a live compiled owner. Reconciliation
/// of unchanged catalog JSON must not cancel/join the same runtime again.
pub const OwnerManagedConfig = struct {
    missing_graph_index: bool = false,
    fingerprint: ?[32]u8 = null,

    fn digest(indexes_json: []const u8) [32]u8 {
        var result: [32]u8 = undefined;
        // Privacy scan cursors and counters are metadata job state, not a
        // producer configuration. Restarting workers for each progress update
        // cancels in-flight inspection and invalidates accepted publications.
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const normalized = blk: {
            var parsed = std.json.parseFromSlice(std.json.Value, a, indexes_json, .{}) catch break :blk indexes_json;
            if (parsed.value == .object) _ = parsed.value.object.swapRemove("_privacy");
            break :blk std.json.Stringify.valueAlloc(a, parsed.value, .{}) catch indexes_json;
        };
        std.crypto.hash.sha2.Sha256.hash(normalized, &result, .{});
        return result;
    }
    fn matches(self: *const @This(), indexes_json: []const u8) bool {
        const installed = self.fingerprint orelse return false;
        return std.mem.eql(u8, &installed, &digest(indexes_json));
    }
    fn publish(self: *@This(), indexes_json: []const u8) void {
        self.fingerprint = digest(indexes_json);
    }
};

pub fn prepareOwnerSchemaBeforeIndexLoad(alloc: std.mem.Allocator, schema_json: []const u8) !?db_mod.SchemaBeforeIndexLoad {
    if (comptime storage_engine.enabled) return storage_engine.call("writePrepareOwnerSchemaBeforeIndexLoad", .{ alloc, schema_json });
    if (schema_json.len == 0) return null;
    var parsed = try tables_api.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    return .{ .runtime_schema = try tables_api.deriveRuntimeTableSchema(alloc, parsed), .public_schema_json = schema_json };
}

pub fn freeOwnerSchemaBeforeIndexLoad(alloc: std.mem.Allocator, prepared: ?db_mod.SchemaBeforeIndexLoad) void {
    if (prepared) |schema| storage_schema.freeSchema(alloc, schema.runtime_schema);
}

/// Node-level default inference endpoint and credential for storage-owned
/// enrichment. Both are borrowed for the call and stay unresolved: `api_key`
/// is normally a `${secret:...}` reference that managed embedders resolve
/// through the secret store on each request, so it is never persisted with
/// an index and stored-secret rotation reaches running workers.
pub const InferenceDefaults = struct {
    api_url: ?[]const u8 = null,
    api_key: ?[]const u8 = null,
    connections: ?*const InferenceConnections = null,
    /// Node secret store that resolves `api_key` (and index-scoped secret
    /// references) on paths that take no explicit store, such as owner
    /// reconciliation. Without it a `${secret:...}` reference would fall back
    /// to an environment lookup instead of the configured file store.
    secret_store: ?*common_secrets.FileStore = null,
};

pub fn configureStorageKernelOwnerDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    schema_json: []const u8,
    indexes_json: []const u8,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    secret_store: ?*common_secrets.FileStore,
    remote_content: ?*const scraping.RemoteContentConfig,
    inference: InferenceDefaults,
    installed: ?*OwnerManagedConfig,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeConfigureStorageKernelOwnerDb", .{ alloc, db, table_name, schema_json, indexes_json, backend_runtime, antfly_provider, secret_store, remote_content, inference, installed });
    _ = try configureStorageKernelOwnerDbAtOpen(alloc, db, table_name, schema_json, indexes_json, backend_runtime, antfly_provider, secret_store, remote_content, inference, installed, 0);
}

/// A pinned Raft descriptor is write-admission history, not current catalog
/// authority. Once a physical owner has been configured, replay must leave
/// its index catalog alone; the current metadata reconciler owns later DDL.
pub fn configureStorageKernelOwnerDbAtOpen(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    schema_json: []const u8,
    indexes_json: []const u8,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    secret_store: ?*common_secrets.FileStore,
    remote_content: ?*const scraping.RemoteContentConfig,
    inference: InferenceDefaults,
    installed: ?*OwnerManagedConfig,
    historical_ordered_apply: u8,
) !bool {
    if (comptime storage_engine.enabled) return storage_engine.call("writeConfigureStorageKernelOwnerDbAtOpen", .{ alloc, db, table_name, schema_json, indexes_json, backend_runtime, antfly_provider, secret_store, remote_content, inference, installed, historical_ordered_apply });
    const schema_policy = try db.schemaOwnerCatalogPolicy(schema_json, historical_ordered_apply != 0);
    if (schema_policy != .unprotected) {
        if (schema_policy == .deferred) return true;
        const durable = (try loadOwnerCatalogContract(alloc, db)) orelse return true;
        defer alloc.free(durable);
        if (!std.mem.eql(u8, durable, indexes_json)) return true;
        // Restore only the already durable query/producer runtime. No schema,
        // index reconciliation or desired-contract write is admitted here.
        if (backend_runtime != null and (if (installed) |state| !state.matches(durable) else true)) {
            try reconfigureManagedDbEnrichmentRuntimePaused(alloc, db, durable, backend_runtime, antfly_provider, null, inference.api_url, inference.api_key, table_name, secret_store, remote_content, inference.connections);
            try db.resumeEnrichmentRuntimeAfterReconfigure("protected schema owner reopen", "*");
        }
        if (installed) |state| state.publish(durable);
        return false;
    }
    if (historical_ordered_apply != 0) {
        if (historical_ordered_apply == 2) try metadata_table_provisioner.ensureGraphReplayIndexes(alloc, db, indexes_json);
        const stored = try loadOwnerCatalogContract(alloc, db);
        defer if (stored) |value| alloc.free(value);
        if (stored) |value| {
            // Reconstruct the producer runtime from the durable desired
            // contract, without reconciling the old Raft descriptor against
            // the physical index catalog. "1" is the prior marker format;
            // the next current-catalog acquisition upgrades it to JSON.
            if (!std.mem.eql(u8, value, "1") and backend_runtime != null) {
                try reconfigureManagedDbEnrichmentRuntimePaused(alloc, db, value, backend_runtime, antfly_provider, null, inference.api_url, inference.api_key, table_name, secret_store, remote_content, inference.connections);
                try db.resumeEnrichmentRuntimeAfterReconfigure("historical owner reopen", "*");
                if (installed) |state| state.publish(value);
            }
            return false;
        }
        if (try db.orderedApplyReceipt() != null) return false;
        // Older physical roots predate the marker. Existing index definitions
        // still prove that replay must not replace their current catalog.
        const indexes = try db.listIndexes(alloc);
        defer db_mod.types.freeIndexConfigs(alloc, indexes);
        if (indexes.len != 0) return false;
    }
    // Metadata publishes the successor only after parent ACKs, before the
    // exact child install Raft entry. A cold owner must reopen on its durable
    // old schema and index catalog while the child-source fence is active.
    if (schema_json.len > 0) {
        const pinned = try db.childGenerationSourcePinsSchemaJson(schema_json);
        if (pinned) return true;
    }
    // Catch-up may request an owner using an older Raft entry's pinned
    // descriptor after this physical generation has a newer durable schema.
    // Never roll back its schema, managed runtimes, or index definitions.
    if (db.core.schema) |durable_schema| {
        var descriptor_schema = if (schema_json.len > 0)
            try tables_api.parseValidatedTableSchema(alloc, schema_json)
        else
            null;
        defer if (descriptor_schema) |*parsed| parsed.deinit(alloc);
        const descriptor_version: u32 = if (descriptor_schema) |parsed| parsed.version else 0;
        if (descriptor_version < durable_schema.version) return false;
    }
    if (schema_json.len > 0) _ = try installOwnerTableSchema(alloc, db, schema_json, false, null, null);
    // Schema install and parent ACK are separate committed Raft operations.
    // Once the schema has been installed, the descriptor can equal the durable
    // schema while the child-source/dual fence still protects its old physical
    // indexes. Open the owner for exact topology control, but do not attempt
    // catalog-driven index/runtime mutation or mark it configured yet.
    if (try db.childGenerationSourceDefersOwnerCatalog()) return true;
    // The owner can miss both a DROP and the later removal of a field
    // that DROP used. Regenerate plans only for the surviving catalog,
    // before publishing the installed descriptor or releasing the owner.
    if (indexes_json.len == 0) try db.core.index_manager.reloadAlgebraicSchemaConfigs(schema_json);
    if (indexes_json.len > 0) {
        try persistPrivacyExecution(alloc, db, indexes_json);
        const installed_matches = if (installed) |state| state.matches(indexes_json) else false;
        const replace = backend_runtime != null and !installed_matches;
        if (replace) try reconfigureManagedDbEnrichmentRuntimePaused(
            alloc,
            db,
            indexes_json,
            backend_runtime,
            antfly_provider,
            null,
            inference.api_url,
            inference.api_key,
            table_name,
            secret_store,
            remote_content,
            inference.connections,
        );
        const reconciled = try metadata_table_provisioner.reconcileDbIndexesWithOptions(alloc, db, indexes_json, .{
            .drain_resolver_backfill = false,
            .source_table = table_name,
            .embedding_options = .{
                .antfly_provider = antfly_provider,
                .inference_api_url = inference.api_url,
                .inference_api_key = inference.api_key,
                .inference_connections = inference.connections,
                .secret_store = secret_store,
                .source_table = table_name,
                .enable_index_attribution = true,
            },
        });
        try db.core.index_manager.reloadAlgebraicSchemaConfigs(schema_json);
        if (installed) |state| state.missing_graph_index = reconciled.missing_graph_index;
        if (replace) try db.resumeEnrichmentRuntimeAfterReconfigure("owner configuration", "*");
        if (!installed_matches) try persistOwnerCatalogContract(alloc, db, indexes_json);
        if (installed) |state| state.publish(indexes_json);
    }
    return false;
}

test "fenced owner reopen defers index deletion until exact cancellation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/fenced-owner", .{tmp.sub_path});
    defer alloc.free(path);
    const namespace: db_mod.DocIdentityNamespace = .{ .table_id = 17, .shard_id = 19, .range_id = 19 };
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const old_indexes = "{\"old\":{\"type\":\"full_text\"}}";
    var db = try db_mod.DB.open(alloc, path, .{ .identity_namespace = namespace, .start_optional_runtimes = false });
    defer db.close();
    try db.setSchemaJson(alloc, schema_json);
    try std.testing.expect(!(try configureStorageKernelOwnerDbAtOpen(alloc, &db, "rows", schema_json, old_indexes, null, null, null, null, .{}, null, 0)));
    try std.testing.expect(db.hasIndex("old"));
    const catalog = try db.core.store.get(alloc, @import("db/relational/integrity/catalog.zig").key);
    defer alloc.free(catalog);
    var catalog_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(catalog, &catalog_digest, .{});
    const fence: @import("db/relational/integrity/topology.zig").Fence = .{
        .transition_id = 1,
        .attempt = 1,
        .peer_group_id = 19,
        .owner_group_id = 19,
        .role = .child_generation_dual,
        .namespace = namespace,
        .catalog_digest = catalog_digest,
    };
    try db.batch(.{ .relational_topology = .{ .action = .begin, .fence = fence } });
    try std.testing.expect(try configureStorageKernelOwnerDbAtOpen(alloc, &db, "rows", schema_json, "{}", null, null, null, null, .{}, null, 0));
    try std.testing.expect(db.hasIndex("old"));
    const pinned_contract = (try loadOwnerCatalogContract(alloc, &db)).?;
    defer alloc.free(pinned_contract);
    try std.testing.expectEqualStrings(old_indexes, pinned_contract);
    try std.testing.expectEqual(contract.StorageKernelReconcileState.busy, (try reconcileStorageKernelOwnerDb(alloc, &db, "rows", schema_json, "{}", null, false, null, null, .{}, null)).state);
    const transition: @import("db/relational/integrity/generation_admission.zig").Transition = .{
        .child_table_id = 17,
        .child_table_name = "rows",
        .constraint_name = "fk",
        .expected_generation = null,
        .next_generation = @splat(1),
        .plan_id = @splat(2),
        .decision_digest = @splat(3),
    };
    try db.batch(.{ .relational_topology = .{ .action = .cancel, .fence = fence, .child_generations = &.{transition} } });
    const reconciled = try reconcileStorageKernelOwnerDb(alloc, &db, "rows", schema_json, "{}", null, false, null, null, .{}, null);
    try std.testing.expect(reconciled.state != .busy);
    try std.testing.expect(!db.hasIndex("old"));
    const installed_contract = (try loadOwnerCatalogContract(alloc, &db)).?;
    defer alloc.free(installed_contract);
    try std.testing.expectEqualStrings("{}", installed_contract);
}

pub fn openStorageKernelRestoreDb(
    alloc: std.mem.Allocator,
    path: []const u8,
    schema_json: []const u8,
    indexes_json: []const u8,
    lsm_root_generation: u64,
    backend_runtime: *db_mod.background_runtime.BackendRuntime,
    identity_namespace: ?doc_identity.Namespace,
    prepared_restore: *const backup_restore.PreparedRestore,
) !db_mod.DB {
    if (comptime storage_engine.enabled) return storage_engine.call("writeOpenStorageKernelRestoreDb", .{ alloc, path, schema_json, indexes_json, lsm_root_generation, backend_runtime, identity_namespace, prepared_restore });
    return try openManagedDbWithIndexesJsonAndCacheModeWithRuntimeAndLocalAntflyAndIdentityWithOptions(
        alloc,
        path,
        indexes_json,
        null,
        null,
        lsm_root_generation,
        null,
        .restore_repair,
        backend_runtime,
        null,
        null,
        null,
        identity_namespace,
        .{
            // Destination schema must own the first reconstructed postings.
            // Installing it after repair strands a schema-less Lite projection.
            .schema_json_before_index_load = schema_json,
            .staged_generation = prepared_restore.stagedGeneration(),
            .native_restore_open_plan = prepared_restore.nativeOpenPlan(),
            .portable_restore_keys = if (prepared_restore.nativeOpenPlan() == null) prepared_restore.recipient_keys else null,
        },
    );
}

pub fn repairStorageKernelRestoreDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    group_id: u64,
    schema_json: []const u8,
    indexes_json: []const u8,
    cancellation: db_mod.types.CancellationToken,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeRepairStorageKernelRestoreDb", .{ alloc, db, group_id, schema_json, indexes_json, cancellation });
    try configureStorageKernelOwnerDb(alloc, db, "", schema_json, indexes_json, null, null, null, null, .{}, null);
    const io = db.backend_runtime.filesystemIo() orelse std.Io.Threaded.global_single_threaded.io();
    var repair_cancellation = db_mod.types.RepairCancellation{ .token = cancellation };
    var attempts: usize = 0;
    std.log.info("storage-kernel restore repair begin group_id={d}", .{group_id});
    while (try db.restoreRuntimeRepairNeeded()) {
        try cancellation.check();
        attempts += 1;
        const repaired = db.repairRestoreRuntimeStateStepIfNeededWithIoAndRepairOptions(
            alloc,
            io,
            .{ .cancel_check = repair_cancellation.check() },
        ) catch |err| switch (err) {
            // A staged owner has no serving runtime to finish deferred index
            // work after this call. Drive its bounded repair steps until every
            // durable completion proof holds, preserving caller cancellation.
            error.RestoreRuntimeRepairIncomplete,
            error.RestoreDenseArtifactRebuildIncomplete,
            error.RestoreDenseConfigProofIncomplete,
            error.RestoreDenseCounterProofIncomplete,
            error.RestoreDenseIndexProofIncomplete,
            error.RestoreDenseCoverageProofIncomplete,
            error.RestoreDenseCheckpointIncomplete,
            error.RestoreIndexAvailabilityIncomplete,
            => blk: {
                const repair = try db.repairRecoverableStartupIndexFailures(alloc, 1, .{ .cancel_check = repair_cancellation.check() });
                if (repair.attempted == 0 and repair.repaired == 0) try io.sleep(.fromMilliseconds(100), .awake);
                break :blk repair.repaired != 0;
            },
            else => return err,
        };
        if (repaired) {
            db.clearDenseHbcCaches();
        }
    }
    try db.sync(true);
    try db.syncIndexes(true);
    std.log.info("storage-kernel restore repair complete group_id={d} attempts={d}", .{
        group_id,
        attempts,
    });
}

pub fn reconcileStorageKernelOwnerDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    schema_json: []const u8,
    indexes_json: []const u8,
    target_index_name: ?[]const u8,
    advance_index_repair: bool,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    inference: InferenceDefaults,
    installed: ?*OwnerManagedConfig,
) !StorageKernelReconcileResult {
    return reconcileStorageKernelOwnerDbControlled(alloc, db, table_name, schema_json, indexes_json, target_index_name, advance_index_repair, backend_runtime, antfly_provider, inference, installed, .{}, false);
}

pub fn reconcileStorageKernelOwnerDbControlled(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    schema_json: []const u8,
    indexes_json: []const u8,
    target_index_name: ?[]const u8,
    advance_index_repair: bool,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    inference: InferenceDefaults,
    installed: ?*OwnerManagedConfig,
    repair_options: db_mod.types.ArtifactRepairRunOptions,
    staged_publication: bool,
) !StorageKernelReconcileResult {
    if (comptime storage_engine.enabled) return storage_engine.call("writeReconcileStorageKernelOwnerDb", .{ alloc, db, table_name, schema_json, indexes_json, target_index_name, advance_index_repair, backend_runtime, antfly_provider, inference, installed, repair_options, staged_publication });
    const trace = db_mod.types.write_stall_trace;
    const reconcile_id = if (trace.enabled()) trace.nextId() else null;
    const report = reportOwnerReconcile;
    defer report(reconcile_id, db, "returned");
    // The caller holds a shared pin on the exact live owner. Preparation
    // borrows immutable schema bytes and never installs a runtime or a catalog.
    var staged: ?db_mod.DB.PreparedSchemaRehydration = null;
    defer if (staged) |*candidate| candidate.deinit();
    if (staged_publication) {
        const fence = repair_options.activation_check orelse return error.InvalidArgument;
        if (target_index_name != null or advance_index_repair or schema_json.len == 0) return error.InvalidArgument;
        report(reconcile_id, db, "schema_prepare");
        staged = db.prepareSchemaRehydration(schema_json) catch |err| switch (err) {
            error.PreparedGenerationChanged => {
                report(reconcile_id, db, "schema_prepare_generation_changed");
                return .{ .state = .busy };
            },
            else => return err,
        };
        report(reconcile_id, db, "schema_publication_admission");
        if (!try fence.current()) return .{ .state = .busy };
    }
    report(reconcile_id, db, "child_fences");
    // A scheduler hint cannot repair or mutate this protected catalog, even
    // if the visible descriptor happens to equal the newly installed schema.
    if (try db.schemaOwnerCatalogPolicyMode("", true, true) != .unprotected)
        return .{ .state = .busy };
    if (try db.ownerReconcileMustDefer(schema_json)) {
        report(reconcile_id, db, "child_fence_deferred");
        return .{ .state = .busy };
    }
    if (repair_options.replica_local_only) {
        const fence = repair_options.activation_check orelse return error.RepairOwnershipLost;
        if (repair_options.cancelled() or !try fence.current()) return error.RepairOwnershipLost;
        if (advance_index_repair or target_index_name != null) return error.InvalidArgument;
        if (indexes_json.len == 0) return .{};
        const indexes = try metadata_table_provisioner.reconcileReplicaLocalIndexes(alloc, db, indexes_json);
        return .{
            .state = if (indexes.indexes_pending != 0) .repair_pending else .complete,
            .indexes_added = @intCast(indexes.indexes_added),
            .indexes_removed = @intCast(indexes.indexes_removed),
            .indexes_pending = @intCast(indexes.indexes_pending),
        };
    }
    report(reconcile_id, db, "schema");
    if (target_index_name == null and schema_json.len > 0) {
        _ = installOwnerTableSchema(alloc, db, schema_json, true, if (staged) |*candidate| candidate else null, reconcile_id) catch |err| switch (err) {
            // Retry from a fresh descriptor if publication raced a catalog change.
            error.WriterLocked, error.PreparedGenerationChanged => {
                report(reconcile_id, db, if (err == error.WriterLocked) "schema_writer_busy" else "schema_publish_generation_changed");
                return .{ .state = .busy };
            },
            else => return err,
        };
    }
    report(reconcile_id, db, "privacy");
    try persistPrivacyExecution(alloc, db, indexes_json);
    const installed_matches = if (installed) |state| state.matches(indexes_json) else false;
    const replace = indexes_json.len > 0 and backend_runtime != null and !installed_matches;
    if (replace) try reconfigureManagedDbEnrichmentRuntimePaused(
        alloc,
        db,
        indexes_json,
        backend_runtime,
        antfly_provider,
        null,
        inference.api_url,
        inference.api_key,
        table_name,
        inference.secret_store,
        null,
        inference.connections,
    );
    report(reconcile_id, db, "indexes");
    const provisioned = if (indexes_json.len > 0) blk: {
        const options: metadata_table_provisioner.ReconcileDbIndexOptions = .{
            .drain_resolver_backfill = false,
            .source_table = table_name,
            .embedding_options = .{
                .antfly_provider = antfly_provider,
                .inference_api_url = inference.api_url,
                .inference_api_key = inference.api_key,
                .inference_connections = inference.connections,
                .secret_store = inference.secret_store,
                .source_table = table_name,
                .enable_index_attribution = true,
            },
        };
        break :blk if (target_index_name) |target|
            try metadata_table_provisioner.reconcileDbIndexTargetWithOptions(alloc, db, indexes_json, target, options)
        else
            try metadata_table_provisioner.reconcileDbIndexesWithOptions(alloc, db, indexes_json, options);
    } else metadata_table_provisioner.IndexReconcileSummary{};
    if (target_index_name == null and schema_json.len > 0) {
        // As on cold open, the authoritative catalog may retire a recipe
        // whose input no longer exists. Do not validate withdrawn recipes.
        report(reconcile_id, db, "schema_algebraic_catalog");
        // The schema, catalog and paused provider may already have changed.
        // A late failure must retire this owner. Only a refusal before the
        // first mutation may return busy and keep serving the old generation.
        try db.core.index_manager.reloadAlgebraicSchemaConfigsMode(schema_json, true);
    }
    if (replace) try db.resumeEnrichmentRuntimeAfterReconfigure("owner reconciliation", target_index_name orelse "*");
    if (indexes_json.len > 0 and !installed_matches) try persistOwnerCatalogContract(alloc, db, indexes_json);
    if (indexes_json.len > 0) if (installed) |state| state.publish(indexes_json);

    var result = StorageKernelReconcileResult{
        .indexes_added = provisioned.indexes_added,
        .indexes_removed = provisioned.indexes_removed,
        .indexes_pending = provisioned.indexes_pending,
    };
    if (provisioned.indexes_pending != 0) {
        _ = db.advanceGeneratedArtifactCleanupPage(target_index_name) catch |err| switch (err) {
            // The owner stays open so ordered catalog withdrawal can apply.
            error.IndexArtifactCleanupPending => .busy,
            else => return err,
        };
    }

    // A published restore generation carries a durable phase marker whose
    // completion is part of table visibility. Advance exactly one phase per
    // structural pass so graph/artifact reconstruction remains bounded and
    // observable through the same compiled owner that serves the generation.
    // This work is independent of operator-controlled index-repair scheduling.
    report(reconcile_id, db, "restore");
    if (try db.restoreRuntimeRepairNeeded()) {
        result.restore_repair_attempted = 1;
        const progressed = db.repairRestoreRuntimeStateStepIfNeeded(alloc) catch |err| switch (err) {
            error.RestoreRuntimeRepairIncomplete,
            error.RestoreDenseArtifactRebuildIncomplete,
            error.RestoreDenseConfigProofIncomplete,
            error.RestoreDenseCounterProofIncomplete,
            error.RestoreDenseIndexProofIncomplete,
            error.RestoreDenseCoverageProofIncomplete,
            error.RestoreDenseCheckpointIncomplete,
            error.RestoreIndexAvailabilityIncomplete,
            => false,
            else => return err,
        };
        if (progressed) {
            result.restore_repair_progressed = 1;
            db.clearDenseHbcCaches();
        }
        result.restore_repair_pending = @intFromBool(try db.restoreRuntimeRepairNeeded());
        if (result.restore_repair_pending == 0) {
            try db.sync(true);
            try db.syncIndexes(true);
        }
    }

    report(reconcile_id, db, "repair");
    const repair = try repairStorageKernelOwnerDb(alloc, db, target_index_name, advance_index_repair, .{});
    result.repair_discovered = repair.repair_discovered;
    result.repair_attempted = repair.repair_attempted;
    result.repair_repaired = repair.repair_repaired;
    result.repair_remaining = repair.repair_remaining;
    result.repair_terminal = repair.repair_terminal;
    result.repair_paused = repair.repair_paused;
    result.repair_busy = repair.repair_busy;
    result.repair_continuation = repair.repair_continuation;
    result.repair_disk_waits = repair.repair_disk_waits;
    result.next_retry_at_ms = repair.next_retry_at_ms;
    result.state = if (repair.state != .complete) repair.state else if (result.restore_repair_pending != 0) .restore_repair_pending else if (provisioned.indexes_pending != 0) .busy else .complete;
    return result;
}

/// Only shadow construction and its fenced activation may run under a shared
/// generation lease. This entry point never applies a catalog configuration.
pub fn repairStorageKernelOwnerDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    target_index_name: ?[]const u8,
    advance_index_repair: bool,
    options: db_mod.types.ArtifactRepairRunOptions,
) !StorageKernelReconcileResult {
    if (comptime storage_engine.enabled) return storage_engine.call("writeRepairStorageKernelOwnerDb", .{ alloc, db, target_index_name, advance_index_repair, options });
    var result: StorageKernelReconcileResult = .{};
    var repair_summary = db.indexRepairIntentSummaryForIndex(alloc, target_index_name) catch |err| switch (err) {
        error.DurableIndexRepairStateUnavailable => if (target_index_name != null or advance_index_repair) return err else db_mod.DB.IndexRepairIntentSummary{},
        else => return err,
    };
    // Observation only wakes the owner. Discovery rechecks a replay handoff
    // against the ordered catalog and committed range before any local work.
    var automatic_pending = target_index_name == null and (db.core.index_manager.failedIndexLoadSummary().rebuild_from_artifacts != 0 or
        db.async_context.target_advance.generatedRangeSurplusPending());
    if (advance_index_repair and (repair_summary.runnable != 0 or automatic_pending)) {
        var effective = options;
        effective.target_index_name = target_index_name;
        const repair = try db.repairRecoverableStartupIndexFailures(alloc, 1, effective);
        result.repair_discovered = repair.discovered;
        result.repair_attempted = repair.attempted;
        result.repair_repaired = repair.repaired;
        result.repair_remaining = repair.remaining;
        result.repair_terminal = repair.terminal;
        result.repair_busy = repair.busy;
        result.repair_disk_waits = repair.disk_waits;
        result.next_retry_at_ms = repair.next_retry_at_ms;
        repair_summary = try db.indexRepairIntentSummaryForIndex(alloc, target_index_name);
        result.repair_remaining = repair_summary.runnable + repair_summary.paused + repair_summary.terminal;
        result.repair_terminal = repair_summary.terminal;
        result.repair_continuation = repair.runnableContinuation() and repair_summary.wake == .immediate;
        result.next_retry_at_ms = if (result.repair_continuation) 0 else repair_summary.earliest_retry_at_ms;
    } else {
        result.repair_remaining = repair_summary.runnable + repair_summary.paused + repair_summary.terminal;
        result.repair_terminal = repair_summary.terminal;
        result.next_retry_at_ms = repair_summary.earliest_retry_at_ms;
    }

    automatic_pending = target_index_name == null and (db.core.index_manager.failedIndexLoadSummary().rebuild_from_artifacts != 0 or
        db.async_context.target_advance.generatedRangeSurplusPending());
    if (automatic_pending and result.repair_remaining == 0) result.repair_remaining = 1;
    result.repair_paused = repair_summary.paused;
    result.state = if (repair_summary.terminal != 0)
        .degraded
    else if (result.repair_busy != 0 and !result.repair_continuation)
        .busy
    else if (repair_summary.runnable != 0 or repair_summary.paused != 0 or automatic_pending)
        .repair_pending
    else
        .complete;
    // Finishing the durable build intent does not cover writes committed
    // during that build. Keep the schema scheduler polling until the local
    // text projection catches up. Re-arm even an unchanged worker target
    // after a dependency wait, without blocking under the owner lease.
    if (result.state == .complete and advance_index_repair) {
        if (target_index_name) |name| {
            const entry = db.core.textIndexEntry(name) orelse return result;
            if (entry.source_artifact_names.len != 0 or entry.chunk_name != null) return result;
            const resident = db.executor.appliedSequence(name) orelse return result;
            const applied = @max(resident, try db.core.loadAppliedSequence(alloc, name));
            const target = try db.managedIndexReplayTargetSequence(alloc, name, .full_text, applied);
            if (target > applied) {
                db.executor.notifyIndexes(target, &.{name});
                result.state = .repair_pending;
            }
        }
    }
    return result;
}

test "storage owner reports targeted text replay after the build intent retires" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/replay-owner", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try db_mod.DB.open(alloc, path, .{ .executor = .{ .backend = .manual }, .start_optional_runtime_workers = false, .ttl_cleanup = .{ .enabled = false } });
    defer db.close();
    const name = "full_text_index_v1";
    try db.addIndex(.{ .name = name, .kind = .full_text, .config_json = "{}" });
    try db.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"text\":\"late\"}" }}, .sync_level = .write });
    const pending = try repairStorageKernelOwnerDb(alloc, &db, name, true, .{});
    try std.testing.expectEqual(.repair_pending, pending.state);
    try std.testing.expectEqual(0, pending.repair_attempted);
    try db.runDerivedUntilTargets(db.core.nextDerivedSequence(), &.{name});
    const done = try repairStorageKernelOwnerDb(alloc, &db, name, true, .{});
    try std.testing.expectEqual(.complete, done.state);
}

test "storage owner restarts a superseded initial text snapshot without skipping replay" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-owner", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try db_mod.DB.open(alloc, path, .{ .start_index_workers = false, .start_optional_runtime_workers = false, .ttl_cleanup = .{ .enabled = false } });
    defer db.close();
    try db.batch(.{ .writes = &.{
        .{ .key = "a", .value = "{\"text\":\"first page\"}" },
        .{ .key = "b", .value = "{\"text\":\"second page\"}" },
    }, .sync_level = .write });
    const name = "full_text_index_v1";
    const repair_id = try db.admitManagedFullTextIndex(.{ .name = name, .kind = .full_text, .config_json = "{}" });
    var fired = false;
    db.shadow_index_repair_hook = .{
        .ptr = &fired,
        .after_snapshot_build = struct {
            fn supersede(ptr: *anyopaque, owner: *db_mod.DB, _: []const u8, _: u64) !void {
                const invoked: *bool = @ptrCast(ptr);
                invoked.* = true;
                const pinned = owner.core.nextDerivedSequence();
                try owner.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"text\":\"repaired page\"}" }}, .sync_level = .write });
                try std.testing.expectEqual(pinned + 1, owner.core.nextDerivedSequence());
                return error.ReplayDocumentNotVisible;
            }
        }.supersede,
    };
    const interrupted = try db.advanceIndexRepairIntent(alloc, repair_id.?, .{});
    db.shadow_index_repair_hook = null;
    try std.testing.expect(fired);
    try std.testing.expect(!interrupted.repaired);
    {
        var state = try db.loadIndexRepairState(alloc);
        defer state.deinit(alloc);
        const intent = state.entries.items[0].intent;
        try std.testing.expectEqual(.preflight, intent.phase);
        try std.testing.expectEqual(0, intent.failure_streak);
        try std.testing.expectEqual(0, intent.next_retry_at_ms);
        try std.testing.expectEqual(0, intent.candidate_applied_sequence);
        try std.testing.expect(intent.candidate_relative_path == null);
    }
    const resumed = try db.advanceIndexRepairIntent(alloc, repair_id.?, .{});
    try std.testing.expect(resumed.repaired);
    // Schema acknowledgment requires the replacement to cover the new row
    // version. A cleared intent alone cannot prove the snapshot was rebuilt.
    const done = try repairStorageKernelOwnerDb(alloc, &db, name, true, .{});
    try std.testing.expectEqual(.complete, done.state);
    for ([_][]const u8{ "first", "repaired", "second" }, [_]usize{ 0, 1, 1 }) |term, expected| {
        var result = try db.search(alloc, .{ .index_name = name, .full_text = .{ .match = .{ .field = "text", .text = term } } });
        defer result.deinit();
        try std.testing.expectEqual(expected, result.hits.len);
    }
}

test "storage owner preserves transient cancellation across a durable text build" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-owner", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try db_mod.DB.open(alloc, path, .{ .start_index_workers = false, .start_optional_runtime_workers = false, .ttl_cleanup = .{ .enabled = false } });
    defer db.close();
    try db.batch(.{ .writes = &.{
        .{ .key = "a", .value = "{\"text\":\"first page\"}" },
        .{ .key = "b", .value = "{\"text\":\"second page\"}" },
    }, .sync_level = .write });
    const name = "full_text_index_v1";
    const repair_id = try db.admitManagedFullTextIndex(.{ .name = name, .kind = .full_text, .config_json = "{}" });
    const CancelOnce = struct {
        db: *db_mod.DB,
        fired: bool = false,

        fn requested(ptr: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fired) return false;
            var state = self.db.loadIndexRepairState(std.testing.allocator) catch return false;
            defer state.deinit(std.testing.allocator);
            for (state.entries.items) |entry| {
                if (entry.intent.phase != .building) continue;
                self.fired = true;
                return true;
            }
            return false;
        }
    };
    var cancel = CancelOnce{ .db = &db };
    const interrupted = try db.advanceIndexRepairIntent(alloc, repair_id.?, .{
        .cancel_check = .{ .ptr = &cancel, .is_requested = CancelOnce.requested },
    });
    try std.testing.expect(cancel.fired);
    try std.testing.expect(interrupted.deferred);
    try std.testing.expectEqual(0, interrupted.next_retry_at_ms);
    {
        var state = try db.loadIndexRepairState(alloc);
        defer state.deinit(alloc);
        const intent = state.entries.items[0].intent;
        try std.testing.expectEqual(0, intent.failure_streak);
        try std.testing.expectEqual(0, intent.next_retry_at_ms);
        try std.testing.expect(intent.last_error == null);
    }
    const resumed = try db.advanceIndexRepairIntent(alloc, repair_id.?, .{});
    try std.testing.expect(resumed.repaired);
}

test "storage owner reports a resumable full text repair page as pending work" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/repair-owner", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try db_mod.DB.open(alloc, path, .{ .start_index_workers = false, .start_optional_runtime_workers = false, .ttl_cleanup = .{ .enabled = false } });
    defer db.close();
    try db.batch(.{ .writes = &.{
        .{ .key = "a", .value = "{\"text\":\"first page\"}" },
        .{ .key = "b", .value = "{\"text\":\"second page\"}" },
    }, .sync_level = .write });
    const name = "page_text";
    _ = try db.admitManagedFullTextIndex(.{ .name = name, .kind = .full_text, .config_json = "{}" });
    const manager = @import("db/catalog/index_manager.zig");
    manager.test_text_backfill_batch_size = 1;
    defer manager.test_text_backfill_batch_size = null;
    var context: u8 = 0;
    const result = try repairStorageKernelOwnerDb(alloc, &db, name, true, .{ .yield_check = .{
        .ptr = &context,
        .is_requested = struct {
            fn requested(_: *anyopaque) bool {
                return true;
            }
        }.requested,
    } });
    try std.testing.expectEqual(StorageKernelReconcileState.repair_pending, result.state);
    try std.testing.expect(result.repair_continuation);
    try std.testing.expectEqual(@as(u64, 0), result.next_retry_at_ms);
}

pub fn validateProvisionedDbIdentityNamespaceWithPolicy(
    expected: ?doc_identity.Namespace,
    validation: StartupCatchUpMetadata.IdentityValidation,
    db: *const db_mod.DB,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeValidateProvisionedDbIdentityNamespaceWithPolicy", .{ expected, validation, db });
    const namespace = expected orelse return;
    const valid = switch (validation) {
        .exact => db.core.identity_namespace.eql(namespace),
        .reassign_same_table => db.core.identity_namespace.table_id ==
            namespace.table_id,
    };
    if (!valid) return error.DocIdentityNamespaceMismatch;
}

fn runTestBeforeBatchExecutionHook() void {
    if (comptime builtin.is_test) @import("../api/write_test_hooks.zig").runTestBeforeBatchExecutionHook();
}

fn runTestBeforeNativeBackupCopyHook() void {
    if (comptime builtin.is_test) @import("../api/write_test_hooks.zig").runTestBeforeNativeBackupCopyHook();
}

test "native backup local attempt tokens are retry unique" {
    const first = try nativeSnapshotAttemptTokenAlloc(std.testing.allocator, std.testing.io, "backup", "g7");
    defer std.testing.allocator.free(first);
    const second = try nativeSnapshotAttemptTokenAlloc(std.testing.allocator, std.testing.io, "backup", "g7");
    defer std.testing.allocator.free(second);
    try std.testing.expect(!std.mem.eql(u8, first, second));
    try std.testing.expect(std.mem.startsWith(u8, first, "backup-g7-attempt-"));
}

test "native backup reclaims crash-left snapshot attempts from durable markers" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const db_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/table-db", .{tmp.sub_path});
    defer alloc.free(db_path);
    const token = "backup-g7-attempt-00000000000000000000000000000000";
    var attempt = try createNativeSnapshotAttemptMarker(
        alloc,
        std.testing.io,
        db_path,
        token,
        platform_time.realtimeNs() - 25 * std.time.ns_per_hour,
    );
    defer attempt.deinit();
    const snapshot_root = try std.fmt.allocPrint(alloc, "{s}.snapshots/{s}", .{ db_path, token });
    defer alloc.free(snapshot_root);
    try fs_paths.createDirPathPortable(std.testing.io, snapshot_root);
    const staging_root = try std.fmt.allocPrint(alloc, "{s}.snapshots/.{s}.staging-deadbeef", .{ db_path, token });
    defer alloc.free(staging_root);
    try fs_paths.createDirPathPortable(std.testing.io, staging_root);

    try reclaimStaleNativeSnapshotAttempts(alloc, std.testing.io, db_path);
    const marker_path = try alloc.dupe(u8, attempt.marker_path);
    defer alloc.free(marker_path);
    attempt.abandonForTest();
    try reclaimStaleNativeSnapshotAttempts(alloc, std.testing.io, db_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, marker_path, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, snapshot_root, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, staging_root, .{}));
}

test "native backup reclaims a crash marker before snapshot root creation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const db_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/table-db", .{tmp.sub_path});
    defer alloc.free(db_path);
    const token = "backup-g7-attempt-11111111111111111111111111111111";
    var attempt = try createNativeSnapshotAttemptMarker(
        alloc,
        std.testing.io,
        db_path,
        token,
        platform_time.realtimeNs() - 25 * std.time.ns_per_hour,
    );
    const marker_path = try alloc.dupe(u8, attempt.marker_path);
    defer alloc.free(marker_path);
    attempt.abandonForTest();

    try reclaimStaleNativeSnapshotAttempts(alloc, std.testing.io, db_path);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, marker_path, .{}));
}

test "native backup never reclaims an old attempt with a live lease" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const db_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/table-db", .{tmp.sub_path});
    defer alloc.free(db_path);
    const token = "backup-g7-attempt-22222222222222222222222222222222";
    var attempt = try createNativeSnapshotAttemptMarker(
        alloc,
        std.testing.io,
        db_path,
        token,
        platform_time.realtimeNs() - 25 * std.time.ns_per_hour,
    );
    defer attempt.deinit();
    const snapshot_root = try std.fmt.allocPrint(alloc, "{s}.snapshots/{s}", .{ db_path, token });
    defer alloc.free(snapshot_root);
    try fs_paths.createDirPathPortable(std.testing.io, snapshot_root);

    try reclaimStaleNativeSnapshotAttempts(alloc, std.testing.io, db_path);
    try std.Io.Dir.cwd().access(std.testing.io, attempt.marker_path, .{});
    try std.Io.Dir.cwd().access(std.testing.io, snapshot_root, .{});
}

pub fn batchUsesDurableTransactionContract(alloc: std.mem.Allocator, db: *db_mod.DB, req: db_mod.types.BatchRequest) !bool {
    if (comptime storage_engine.enabled) return storage_engine.call("writeBatchUsesDurableTransactionContract", .{ alloc, db, req });
    const mutation = req.transaction orelse return false;
    return switch (mutation) {
        .prepare => |prepare| try transactionUsesDurableContract(alloc, db, prepare.txn_id),
        else => false,
    };
}

pub fn transactionUsesDurableContract(alloc: std.mem.Allocator, db: *db_mod.DB, txn_id: db_mod.types.TxnId) !bool {
    if (comptime storage_engine.enabled) return storage_engine.call("writeTransactionUsesDurableContract", .{ alloc, db, txn_id });
    if (try db.core.transactionSchemaBinding(alloc, txn_id) != null) return true;
    const status = db.getTransactionStatus(txn_id) catch |err| switch (err) {
        error.TxnNotFound => return false,
        else => return err,
    };
    return status != .pending;
}

pub fn applyGraphMetricActionToDb(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    index_name: []const u8,
    metric_name: []const u8,
    action: []const u8,
) !db_mod.types.GraphMetricStatus {
    if (comptime storage_engine.enabled) return storage_engine.call("writeApplyGraphMetricActionToDb", .{ alloc, db, index_name, metric_name, action });
    if (std.mem.eql(u8, action, "refresh")) return try db.scheduleGraphMetricBuild(alloc, index_name, metric_name, false);
    if (std.mem.eql(u8, action, "rebuild")) return try db.scheduleGraphMetricBuild(alloc, index_name, metric_name, true);
    if (std.mem.eql(u8, action, "delete")) return try db.deleteGraphMetricMaterialization(alloc, index_name, metric_name);
    if (std.mem.eql(u8, action, "pause")) return try db.pauseGraphMetricMaintenance(alloc, index_name, metric_name);
    if (std.mem.eql(u8, action, "resume")) return try db.resumeGraphMetricMaintenance(alloc, index_name, metric_name);
    return error.InvalidGraphMetricAction;
}

const GraphMetricGroupActionRequest = contract.GraphMetricGroupActionRequest;
const graph_metric_group_action_operation = contract.graph_metric_group_action_operation;

pub fn runGraphMetricMaintenanceOrActionJsonAlloc(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    body: []const u8,
) ![]u8 {
    if (comptime storage_engine.enabled) return storage_engine.call("writeRunGraphMetricMaintenanceOrActionJsonAlloc", .{ alloc, db, body });
    var parsed = record_reader.parseFromSlice(GraphMetricGroupActionRequest, alloc, body, .{ .ignore_unknown_fields = true }) catch
        return try db.runGraphMetricServiceMaintenanceJsonAlloc(alloc, body);
    defer parsed.deinit();
    const operation = parsed.value.operation orelse return try db.runGraphMetricServiceMaintenanceJsonAlloc(alloc, body);
    if (!std.mem.eql(u8, operation, graph_metric_group_action_operation)) {
        return try db.runGraphMetricServiceMaintenanceJsonAlloc(alloc, body);
    }
    if (parsed.value.index_name.len == 0 or parsed.value.metric_name.len == 0 or parsed.value.action.len == 0) {
        return error.InvalidGraphMetricAction;
    }
    var status = if (parsed.value.control) |control| blk: {
        if (!std.mem.eql(u8, parsed.value.action, "apply_catalog_control")) return error.InvalidGraphMetricAction;
        break :blk try db.applyGraphMetricControl(alloc, parsed.value.index_name, parsed.value.metric_name, control);
    } else try applyGraphMetricActionToDb(
        alloc,
        db,
        parsed.value.index_name,
        parsed.value.metric_name,
        parsed.value.action,
    );
    defer status.deinit(alloc);
    return try std.json.Stringify.valueAlloc(alloc, status, .{ .emit_null_optional_fields = false });
}

pub fn reconfigureManagedDbEnrichmentRuntimePaused(
    ignored_allocator: std.mem.Allocator,
    db: *db_mod.DB,
    indexes_json: []const u8,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    antfly_provider: ?managed_embedder.AntflyProvider,
    remote_capability_cache: ?*remote_capabilities.Cache,
    inference_api_url: ?[]const u8,
    inference_api_key: ?[]const u8,
    source_table: []const u8,
    secret_store: ?*common_secrets.FileStore,
    remote_content: ?*const scraping.RemoteContentConfig,
    inference_connections: ?*const InferenceConnections,
) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeReconfigureManagedDbEnrichmentRuntimePaused", .{ ignored_allocator, db, indexes_json, backend_runtime, antfly_provider, remote_capability_cache, inference_api_url, inference_api_key, source_table, secret_store, remote_content, inference_connections });
    var enrichments = try createManagedDbEnrichments(
        db.runtime_alloc,
        indexes_json,
        backend_runtime,
        antfly_provider,
        remote_capability_cache,
        inference_api_url,
        inference_api_key,
        source_table,
        secret_store,
        remote_content,
        inference_connections,
    );
    defer enrichments.deinit(db.runtime_alloc);
    try db.reconfigureEnrichmentRuntimePaused(enrichments.takeConfig());
}

pub const PortableCohortSource = struct {
    db: *db_mod.DB,
    handle: @import("db/native_backup_seal.zig").Handle,
    cancellation: @import("../api/operation.zig").CancellationToken,
    source_generation_summary_output: ?*?[]portable_backup.SourceGenerationAdmissionSummaryEntry = null,
};

pub fn exportPortableBackupFileWithSource(alloc: std.mem.Allocator, store: *db_mod.docstore.DocStore, path: []const u8, io: std.Io, sealed: ?PortableCohortSource) !void {
    if (comptime storage_engine.enabled) return storage_engine.call("writeExportPortableBackupFileWithSource", .{ alloc, store, path, io, sealed });
    const summary_output = if (sealed) |source| source.source_generation_summary_output else null;
    if (summary_output) |output| output.* = null;
    errdefer if (summary_output) |output| if (output.*) |entries| {
        portable_backup.freeSourceGenerationAdmissionSummary(alloc, entries);
        output.* = null;
    };
    if (std.fs.path.dirname(path)) |parent| try fs_paths.createDirPathPortable(io, parent);
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.tmp-{d}", .{ path, platform_time.monotonicNs() });
    defer alloc.free(tmp_path);
    errdefer if (std.fs.path.isAbsolute(tmp_path))
        std.Io.Dir.deleteFileAbsolute(io, tmp_path) catch {}
    else
        std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
    var file = try fs_paths.createFilePortable(io, tmp_path, .{ .truncate = true });
    var file_open = true;
    defer if (file_open) file.close(io);
    var buf: [64 * 1024]u8 = undefined;
    var writer = file.writer(io, &buf);
    const options: portable_backup.ExportOptions = .{ .spool = .{ .io = io, .directory = std.fs.path.dirname(path) orelse "." }, .source_generation_summary_output = if (summary_output) |output| .{ .alloc = alloc, .output = output } else null };
    if (sealed) |source|
        try source.db.exportBackupCohortPortable(source.handle, &writer.interface, options, source.cancellation)
    else
        try portable_backup.exportPortableToWriterWithOptions(alloc, store, &writer.interface, options);
    try writer.end();
    try file.sync(io);
    file.close(io);
    file_open = false;
    if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.renameAbsolute(tmp_path, path, io)
    else
        try std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), path, io);
}

test "owner configuration preserves the prior excluded source epoch bytes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/excluded-owner", .{tmp.sub_path});
    defer a.free(path);
    const json =
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string","x-antfly-field":{"type":"text"}},"payload":{"type":"string","x-antfly-field":{"type":"text","index":false}}}}}}}
    ;
    var historical: []u8 = undefined;
    {
        var db = try db_mod.DB.open(a, path, .{ .start_optional_runtimes = false });
        defer db.close();
        try db.setSchemaJson(a, json);
        var canonical = db.core.schema_registry.acquire().?;
        defer canonical.release();
        var known = canonical.tableSchema().*;
        var document = known.full_text_documents[0];
        const body = for (document.fields) |field| {
            if (std.mem.eql(u8, field.path, "body")) break field;
        } else return error.TestUnexpectedResult;
        document.fields = &.{body};
        known.full_text_documents = &.{document};
        historical = try storage_schema.serializeSchema(a, known);
        // Materialize the exact earlier producer's ASCH fixture. Production
        // code must never rewrite an immutable epoch this way.
        const versioned = try storage_schema.schemaVersionKeyAlloc(a, known.version);
        defer a.free(versioned);
        try db.core.store.put(storage_schema.schema_key, historical);
        try db.core.store.put(versioned, historical);
    }
    defer a.free(historical);
    var reopened = try db_mod.DB.open(a, path, .{ .start_optional_runtimes = false });
    defer reopened.close();
    try std.testing.expect(!(try configureStorageKernelOwnerDbAtOpen(a, &reopened, "docs", json, "{}", null, null, null, null, .{}, null, 0)));
    try std.testing.expect(try reopened.rehydrateSchemaJson(json));
    const encoded = try reopened.core.store.get(a, storage_schema.schema_key);
    defer a.free(encoded);
    try std.testing.expectEqualSlices(u8, historical, encoded);
}

test "privacy job progress does not restart owner producers" {
    var installed: OwnerManagedConfig = .{};
    installed.publish("{\"enrichments\":[],\"_privacy\":{\"scanned\":0}}");
    try std.testing.expect(installed.matches("{\"enrichments\":[],\"_privacy\":{\"scanned\":100}}"));
    try std.testing.expect(!installed.matches("{\"enrichments\":[{\"name\":\"changed\"}],\"_privacy\":{\"scanned\":100}}"));
}

test "managed enrichments inherit the default inference credential with the default endpoint" {
    const http_common = @import("../common/http/http_common.zig");
    const std_http_listener = @import("../common/http/std_http_listener.zig");
    const FakeInference = struct {
        var last_authorization: [64]u8 = undefined;
        var last_authorization_len: usize = 0;
        var embed_calls: usize = 0;

        fn executor() http_common.RequestExecutor {
            return .{ .ptr = undefined, .vtable = &.{ .execute = execute } };
        }

        fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const authorization = req.authorization orelse req.header("Authorization") orelse "";
            if (req.method == .GET) return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{\"embedders\":{\"remote-model\":{}}}"),
            };
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/ai/v1/embed"));
            embed_calls += 1;
            last_authorization_len = @min(authorization.len, last_authorization.len);
            @memcpy(last_authorization[0..last_authorization_len], authorization[0..last_authorization_len]);
            return .{
                .status = 200,
                .content_type = try alloc.dupe(u8, "application/json"),
                .body = try alloc.dupe(u8, "{\"data\":[{\"embedding\":[0.125,0.25,0.5]}]}"),
            };
        }

        fn lastAuthorization() []const u8 {
            return last_authorization[0..last_authorization_len];
        }
    };

    var listener = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeInference.executor());
    defer listener.deinit();
    try listener.start();
    const base_uri = try listener.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);
    // A second listener stands in for a third-party endpoint named by an index.
    var third_party = std_http_listener.StdHttpListener.init(std.testing.allocator, .{}, FakeInference.executor());
    defer third_party.deinit();
    try third_party.start();
    const third_party_uri = try third_party.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(third_party_uri);
    const third_party_indexes_json = try std.fmt.allocPrint(
        std.testing.allocator,
        "{{\"semantic_idx\":{{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{{\"provider\":\"antfly\",\"model\":\"remote-model\",\"api_url\":\"{s}/ai/v1\"}}}}}}",
        .{third_party_uri},
    );
    defer std.testing.allocator.free(third_party_indexes_json);

    const Case = struct { indexes_json: []const u8, expected: []const u8 };
    for ([_]Case{
        // Shared inference: the index names only the model and inherits the
        // node-level endpoint and credential.
        .{
            .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"remote-model\"}}}",
            .expected = "Bearer node-default-key",
        },
        // An index-scoped credential keeps precedence over the node default.
        .{
            .indexes_json = "{\"semantic_idx\":{\"type\":\"embeddings\",\"field\":\"body\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"remote-model\",\"api_key\":\"index-key\"}}}",
            .expected = "Bearer index-key",
        },
        // An index that names its own endpoint never receives the node
        // credential.
        .{ .indexes_json = third_party_indexes_json, .expected = "" },
    }) |case| {
        FakeInference.embed_calls = 0;
        FakeInference.last_authorization_len = 0;
        var enrichments = try createManagedDbEnrichments(
            std.testing.allocator,
            case.indexes_json,
            null,
            null,
            null,
            base_uri,
            "node-default-key",
            "docs",
            null,
            null,
            null,
        );
        defer enrichments.deinit(std.testing.allocator);
        const dense = enrichments.dense orelse return error.TestExpectedDenseEmbedder;
        const vector = try dense.embedDense(std.testing.allocator, "semantic_idx", "alpha concept", 3);
        defer std.testing.allocator.free(vector);
        try std.testing.expectEqualSlices(f32, &.{ 0.125, 0.25, 0.5 }, vector);
        try std.testing.expectEqual(@as(usize, 1), FakeInference.embed_calls);
        try std.testing.expectEqualStrings(case.expected, FakeInference.lastAuthorization());
    }
}
