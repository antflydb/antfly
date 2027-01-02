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
const record_reader = @import("antfly-json").records;
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const db_config = @import("config.zig");
const apply_rw_lock_mod = @import("apply_rw_lock.zig");
const snapshot_admission_mod = @import("snapshot_admission.zig");
const apply_state = @import("derived/apply_state.zig");
const index_repair_state = @import("derived/index_repair_state.zig");
const doc_identity = @import("doc_identity.zig");
const doc_set = @import("doc_set.zig");
const range_cardinality = @import("range_cardinality.zig");
const internal_keys = @import("../internal_keys.zig");
const docstore_mod = @import("../docstore.zig");
const change_journal_mod = @import("derived/change_journal.zig");
const mapper = @import("document_mapper.zig");
const relational_store = @import("relational/rows/store.zig");
const index_manager_mod = @import("catalog/index_manager.zig");
const replay_source_mod = @import("derived/replay_source.zig");
const mem_backend_mod = @import("../mem_backend.zig");
const persistent_mod = @import("../persistent.zig");
const range_state_mod = @import("range_state.zig");
const schema_mod = @import("../schema.zig");
const public_schema_mod = @import("../../schema/mod.zig");
const schema_registry_mod = @import("schema_registry.zig");
const relational_index_catalog_mod = @import("relational/indexes/catalog.zig");
const integrity_catalog_mod = @import("relational/integrity/catalog.zig");
const table_catalog_mod = @import("table_catalog.zig");
const public_schema_json_key = internal_keys.public_schema_json_key;
const shard_mod = @import("../shard.zig");
const hbc_mod = @import("../hbc_adapter.zig");
const ttl_mod = @import("../ttl.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const native_artifact_sink = @import("../native_artifact_sink.zig");
const lsm_table_file = @import("../lsm/table_file.zig");
const graph_mod = @import("../../graph/graph.zig");
const NodeAdmission = @import("../../graph/node_admission.zig").NodeAdmission;
const graph_pattern_mod = @import("../../graph/pattern.zig");
const paths_mod = @import("../../graph/paths.zig");
const traversal_mod = @import("../../graph/traversal.zig");
const enrichment_types = @import("enrichment/enrichment_types.zig");
const lsm_backend_mod = @import("../lsm_backend/mod.zig");
const transactions_mod = @import("../transactions.zig");
const backend_erased = @import("../backend_erased.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const types = @import("types.zig");

const store_snapshot_file_name = "store.bin";
const store_snapshot_v2_magic = "AFSTKV02";
const logical_store_artifact_format = "antfly-kv-stream";
const logical_store_artifact_version: u32 = 2;
pub const logical_snapshot_manifest_file_name = @import("../backup_codec.zig").logical_snapshot_manifest_file_name;
const logical_snapshot_manifest_format_version: u32 = 1;
const store_snapshot_batch_entries: usize = 8192;
const store_snapshot_batch_bytes: usize = 8 * 1024 * 1024;
pub const legacy_change_journal_max_bytes: usize = 256 * 1024 * 1024;
const legacy_store_snapshot_max_bytes: usize = 256 * 1024 * 1024;
const store_snapshot_max_field_bytes: u64 = 1024 * 1024 * 1024;
pub const primary_lsm_checkpoint_directory_name = "primary-lsm";

pub const PrimaryBackendKind = db_config.PrimaryBackendKind;
pub const PrimaryBackend = db_config.PrimaryBackend;
pub const CoreOpenOptions = db_config.CoreOpenOptions;

/// All allocation- and compilation-heavy schema work prepared before the DB's
/// exclusive apply fence. The commit path only validates the pinned generation,
/// fills catalog metadata, performs the durable transaction, and transfers the
/// already-owned runtime objects into publication.
/// The policy installer alone composes a future trigger schema with its
/// preparing generation. Ordinary schema commits never carry this amendment.
pub const PolicyCatalogAmendment = struct {
    table_id: u64,
    before_schema_version: u32,
    before_schema_digest: [32]u8,
    after_schema_digest: [32]u8,
    before_policy_generation: u64,
    before_catalog_epoch: u64,
    policy_generation: u64,
    catalog_epoch: u64,

    fn apply(self: @This(), core: *DBCore, prepared: *const PreparedSchemaMetadata, next: *table_catalog_mod.Catalog) !void {
        const before = core.schema orelse return error.RowPolicyCatalogChanged;
        const after = prepared.schema().*;
        if (core.identity_namespace.table_id != self.table_id or before.version != self.before_schema_version or
            after.version != try std.math.add(u32, before.version, 1) or
            core.table_catalog.row_policy_phase != .active or
            core.table_catalog.row_policy_generation != self.before_policy_generation or
            core.table_catalog.row_policy_catalog_epoch != self.before_catalog_epoch or
            self.policy_generation <= self.before_policy_generation or self.catalog_epoch <= self.before_catalog_epoch)
            return error.RowPolicyCatalogChanged;
        const encoded = try schema_mod.serializeSchema(core.alloc, before);
        defer core.alloc.free(encoded);
        var before_digest: [32]u8 = undefined;
        var after_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(encoded, &before_digest, .{});
        std.crypto.hash.Blake3.hash(prepared.encoded, &after_digest, .{});
        if (!std.mem.eql(u8, &before_digest, &self.before_schema_digest) or
            !std.mem.eql(u8, &after_digest, &self.after_schema_digest)) return error.RowPolicyCatalogChanged;
        next.row_policy_generation = self.policy_generation;
        next.row_policy_catalog_epoch = self.catalog_epoch;
        next.row_policy_phase = .active;
    }
};

pub const PreparedSchemaMetadata = struct {
    alloc: Allocator,
    encoded: []u8,
    resident_schema: ?schema_mod.TableSchema,
    epoch: ?*schema_registry_mod.Epoch,
    publication: ?schema_registry_mod.Registry.PublishReservation = null,
    base_schema_view: ?schema_registry_mod.SchemaView = null,
    base_relational_indexes: ?relational_index_catalog_mod.WriteSnapshot = null,
    relational_indexes: ?relational_index_catalog_mod.PreparedPublication = null,
    integrity_catalog: ?integrity_catalog_mod.Update = null,
    same_version_layout_matches: bool = false,
    legacy_public_binding: bool = false,
    generated_semantics_match: bool = true,
    reserved_index: ?@import("relational/indexes/owner_job.zig").Binding = null,
    reserved_public_schema_digest: ?[32]u8 = null,
    reserved_activation: ?@import("relational/integrity/activation.zig").PreparedIndexPublication = null,
    validated_nullability: ?struct {
        binding: @import("relational/schema_change/nullability_job.zig").Binding,
        ready_digest: [32]u8,
    } = null,
    native_child_control: ?@import("relational/integrity/topology_contract.zig").Command = null,
    native_child_digest: ?[32]u8 = null,
    combined_writes: []docstore_mod.KVPair,

    fn init(
        alloc: Allocator,
        table_schema: schema_mod.TableSchema,
        metadata_writes: []const docstore_mod.KVPair,
    ) !PreparedSchemaMetadata {
        const encoded = try schema_mod.serializeSchema(alloc, table_schema);
        errdefer alloc.free(encoded);
        const resident_schema = try schema_mod.deserializeSchema(alloc, encoded);
        errdefer schema_mod.freeSchema(alloc, resident_schema);
        var validator: ?public_schema_mod.CompiledTableValidator = null;
        for (metadata_writes) |write| {
            if (std.mem.eql(u8, write.key, public_schema_json_key)) {
                validator = try public_schema_mod.CompiledTableValidator.init(alloc, write.value);
                break;
            }
        }
        var validator_owned = validator != null;
        errdefer if (validator_owned) validator.?.deinit(alloc);
        const epoch_schema = try schema_mod.deserializeSchema(alloc, encoded);
        var epoch_schema_owned = true;
        errdefer if (epoch_schema_owned) schema_mod.freeSchema(alloc, epoch_schema);
        const epoch = try schema_registry_mod.Epoch.createOwnedValidated(alloc, epoch_schema, validator);
        epoch_schema_owned = false;
        validator_owned = false;
        errdefer epoch.release();
        const combined_writes = try alloc.alloc(docstore_mod.KVPair, metadata_writes.len + 1);
        @memcpy(combined_writes[0..metadata_writes.len], metadata_writes);
        return .{
            .alloc = alloc,
            .encoded = encoded,
            .resident_schema = resident_schema,
            .epoch = epoch,
            .combined_writes = combined_writes,
        };
    }

    pub fn deinit(self: *PreparedSchemaMetadata) void {
        if (self.reserved_activation) |*activation| activation.deinit();
        if (self.integrity_catalog) |*catalog| catalog.deinit();
        if (self.relational_indexes) |*indexes| indexes.deinit();
        if (self.base_relational_indexes) |*indexes| indexes.deinit();
        if (self.publication) |*publication| publication.deinit();
        if (self.base_schema_view) |*view| view.release();
        if (self.epoch) |epoch| epoch.release();
        if (self.resident_schema) |resident| schema_mod.freeSchema(self.alloc, resident);
        self.alloc.free(self.combined_writes);
        self.alloc.free(self.encoded);
        self.* = undefined;
    }

    fn schema(self: *const PreparedSchemaMetadata) *const schema_mod.TableSchema {
        return &(self.resident_schema orelse unreachable);
    }
};

fn isSchemaValidationInstallation(comptime T: type) bool {
    return if (T == @TypeOf(null)) false else @hasDecl(@typeInfo(T).pointer.child, "schema_validation_installation");
}

pub const PendingWorkStats = struct {
    derived_target_sequence: u64,
    has_async_indexes: bool,
    portable_import_publication_in_progress: bool = false,
    portable_import_recovery_required: bool = false,
    portable_runtime_activation_pending: bool = false,
    portable_runtime_activation_attempts: u64 = 0,
    enrichment: types.EnrichmentStats,
    resolution: types.ReplayStageStats = .{},
    promotion: types.ReplayStageStats = .{},
    resolution_worker_started: bool = false,
    promotion_worker_started: bool = false,
    text_merge: types.TextMergeStats = .{},
    repair_metadata_rebuild_pending: bool = false,
    generated_range_surplus_pending: bool = false,
    graph_metric: index_manager_mod.IndexManager.GraphMetricPlannedWorkStats = .{},
};

pub const MaintenanceDriver = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        pending_work_stats: *const fn (ptr: *anyopaque) PendingWorkStats,
        run_derived_until: *const fn (ptr: *anyopaque, sequence: u64) anyerror!void,
        run_enrichment_until: *const fn (ptr: *anyopaque, sequence: u64) anyerror!void,
        run_maintenance_until: *const fn (ptr: *anyopaque, sequence: u64) anyerror!void,
        run_until_idle: *const fn (ptr: *anyopaque) anyerror!void,
    };

    pub fn pendingWorkStats(self: MaintenanceDriver) PendingWorkStats {
        return self.vtable.pending_work_stats(self.ptr);
    }

    pub fn runDerivedUntil(self: MaintenanceDriver, sequence: u64) !void {
        return try self.vtable.run_derived_until(self.ptr, sequence);
    }

    pub fn runEnrichmentUntil(self: MaintenanceDriver, sequence: u64) !void {
        return try self.vtable.run_enrichment_until(self.ptr, sequence);
    }

    pub fn runMaintenanceUntil(self: MaintenanceDriver, sequence: u64) !void {
        return try self.vtable.run_maintenance_until(self.ptr, sequence);
    }

    pub fn runUntilIdle(self: MaintenanceDriver) !void {
        return try self.vtable.run_until_idle(self.ptr);
    }
};

pub const Services = struct {
    engine: Engine,
    maintenance: MaintenanceDriver,
};

pub const PrimaryStoreOwner = union(enum) {
    none,
    mem: *mem_backend_mod.Backend,
    lsm: struct {
        handle: lsm_backend_mod.BackendHandle,
        split_options: ?lsm_backend_mod.Options,
    },

    pub fn close(self: *PrimaryStoreOwner, alloc: Allocator) void {
        switch (self.*) {
            .none => {},
            .mem => |backend| {
                backend.close();
                alloc.destroy(backend);
            },
            .lsm => |*owner| owner.handle.close(),
        }
        self.* = .none;
    }

    pub fn prepareSplitRightToDir(self: *PrimaryStoreOwner, split_key: []const u8, dest_dir: []const u8, protection: ?*const lsm_backend_mod.WalProtection, managed: ?lsm_backend_mod.DirectoryKey) !bool {
        return switch (self.*) {
            .none, .mem => false,
            .lsm => |owner| blk: {
                if (owner.split_options) |split_opts| {
                    var child_opts = split_opts;
                    child_opts.wal_protection = protection;
                    child_opts.directory_key = managed;
                    _ = try owner.handle.backend.prepareSplitRightToDir(split_key, dest_dir, child_opts);
                    break :blk true;
                }
                break :blk false;
            },
        };
    }

    pub fn rewriteLeftInPlace(self: *PrimaryStoreOwner, split_key: []const u8) !bool {
        return switch (self.*) {
            .none, .mem => false,
            .lsm => |owner| blk: {
                if (owner.split_options == null) break :blk false;
                // Only the encoded document interval migrates. The replay log,
                // identity directory and split intent sort above it and must
                // survive even if the process stops at manifest publication.
                if (!internal_keys.isInternalUserKey(split_key)) return error.InvalidInternalUserKey;
                break :blk try owner.handle.backend.removeRangeInPlace(split_key, &.{internal_keys.user_namespace + 1});
            },
        };
    }

    pub fn lsmMaintenanceScore(self: *const PrimaryStoreOwner) u64 {
        return switch (self.*) {
            .none, .mem => 0,
            .lsm => |owner| owner.handle.backend.maintenanceScore(),
        };
    }

    pub fn hasReadyLsmMaintenanceWorkBestEffort(self: *const PrimaryStoreOwner) bool {
        return switch (self.*) {
            .none, .mem => false,
            .lsm => |owner| owner.handle.backend.readyMaintenanceScoreBestEffort(false) != 0,
        };
    }

    pub fn lsmMaintenanceDebtHint(self: *const PrimaryStoreOwner) u64 {
        return switch (self.*) {
            .none, .mem => 0,
            .lsm => |owner| owner.handle.backend.maintenanceDebtHint(),
        };
    }

    pub fn nextLsmMaintenanceWakeDelayNsBestEffort(self: *const PrimaryStoreOwner) ?u64 {
        return switch (self.*) {
            .none, .mem => null,
            .lsm => |owner| owner.handle.backend.nextMaintenanceWakeDelayNsBestEffort(),
        };
    }

    pub fn refreshLsmMaintenanceDebtHint(self: *PrimaryStoreOwner) void {
        switch (self.*) {
            .none, .mem => {},
            .lsm => |owner| owner.handle.backend.refreshMaintenanceDebtHint(),
        }
    }

    pub fn snapshotLsmMaintenanceStats(self: *const PrimaryStoreOwner) ?lsm_backend_mod.Backend.MaintenanceStats {
        return switch (self.*) {
            .none, .mem => null,
            .lsm => |owner| owner.handle.backend.snapshotMaintenanceStats(),
        };
    }

    pub fn snapshotLsmWriteStats(self: *const PrimaryStoreOwner) ?lsm_backend_mod.Backend.WriteStats {
        return switch (self.*) {
            .none, .mem => null,
            .lsm => |owner| owner.handle.backend.snapshotWriteStats(),
        };
    }

    pub fn snapshotLsmOpenStats(self: *const PrimaryStoreOwner) ?lsm_backend_mod.Backend.OpenStats {
        return switch (self.*) {
            .none, .mem => null,
            .lsm => |owner| owner.handle.backend.snapshotOpenStats(),
        };
    }

    pub fn checkpointLsmWalAfterDurableBoundary(self: *PrimaryStoreOwner) !void {
        switch (self.*) {
            .none, .mem => {},
            .lsm => |owner| try owner.handle.backend.checkpointWalAfterDurableBoundary(),
        }
    }

    pub fn snapshotLsmNativeStorageStats(self: *const PrimaryStoreOwner) ?lsm_backend_mod.NativeStorageStats {
        return switch (self.*) {
            .none, .mem => null,
            .lsm => |owner| owner.handle.backend.snapshotNativeStorageStats(),
        };
    }

    pub fn lsmBackend(self: *PrimaryStoreOwner) ?*lsm_backend_mod.Backend {
        return switch (self.*) {
            .none, .mem => null,
            .lsm => |owner| owner.handle.backend,
        };
    }

    pub fn storageMount(self: *PrimaryStoreOwner) @import("protection.zig").Mount {
        return .{ .primary = self.lsmBackend() };
    }

    /// Reopen an immutable native cut with the credentials its format requires.
    /// Managed cuts retain the wrapped DEK that was current when the cut was pinned.
    pub fn openSealedPrimary(self: *PrimaryStoreOwner, alloc: Allocator, io: std.Io, path: []const u8, artifact_version: u32) !lsm_backend_mod.Backend {
        const opts = try self.storageMount().checkpoint(io, artifact_version);
        return lsm_backend_mod.Backend.open(alloc, path, opts);
    }

    pub fn runLsmMaintenanceStep(self: *PrimaryStoreOwner) !bool {
        return switch (self.*) {
            .none, .mem => false,
            .lsm => |owner| try owner.handle.backend.runMaintenanceStep(),
        };
    }

    pub fn runDueLsmObsoleteReclaim(self: *PrimaryStoreOwner) !bool {
        const backend = self.lsmBackend() orelse return false;
        if (backend.snapshotMaintenanceStats().obsolete_paths_reclaimable == 0) return false;
        _ = try backend.runMaintenanceStep();
        return true;
    }

    pub fn runReadyLsmMaintenanceStepBestEffort(self: *PrimaryStoreOwner) !bool {
        return switch (self.*) {
            .none, .mem => false,
            .lsm => |owner| try owner.handle.backend.runReadyMaintenanceStepBestEffort(false),
        };
    }
};

pub const OpenedPrimaryStore = struct {
    store: docstore_mod.DocStore,
    owner: PrimaryStoreOwner = .none,
};

pub const IndexRepairCheckpoint = struct {
    parent: ?*const lsm_backend_mod.WalProtection,
    lock_key: []u8,
    path: []u8,
    storage: ?lsm_backend_mod.Storage = null,
    /// Borrowed from the DB's own backend_runtime after open (see db.zig's
    /// DB.open, right after openCoreResourcesFromPrimaryStore returns) when
    /// one is available, so durable repair-identity generation
    /// (newReplicaIdentityWithIo) draws from the same Io the rest of the
    /// repair path already uses instead of the global debug runtime. Left at
    /// its default for the rare caller that never gets patched; see
    /// index_repair_state.Location's own doc comment on this field.
    io: std.Io = std.Options.debug_io,

    pub fn location(self: *const @This()) index_repair_state.Location {
        return .{
            .lock_key = self.lock_key,
            .parent = self.parent,
            .path = self.path,
            .storage = self.storage,
            .io = self.io,
        };
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.lock_key);
        alloc.free(self.path);
        self.* = undefined;
    }
};

fn drainPrimaryReadersForClose(store: *docstore_mod.DocStore, manager: *index_manager_mod.IndexManager) void {
    // Cached text and hybrid cuts own admitted primary reads. Drop our
    // references before draining statement forks, while their index and
    // payload owners and the scheduler needed by their finalizers live.
    manager.releaseTextCuts();
    store.drainReadersForClose(manager.checkpointIo());
}

pub const OpenedCoreResources = struct {
    path: []u8,
    root_generation: u64,
    index_repair_checkpoint: ?IndexRepairCheckpoint,
    store: *docstore_mod.DocStore,
    primary_store_owner: PrimaryStoreOwner,
    change_journal: *change_journal_mod.Journal,
    shard_manager: *shard_mod.ShardManager,
    index_manager: *index_manager_mod.IndexManager,
    apply_mutex: *apply_rw_lock_mod.ApplyRwLock,
    snapshot_admission: *snapshot_admission_mod.SnapshotAdmission,
    snapshot_replay_admission: *snapshot_admission_mod.SnapshotAdmission,
    repair_replay_mutex: *std.Io.Mutex,
    log_mutex: *std.atomic.Mutex,
    schema: ?schema_mod.TableSchema,
    table_catalog: table_catalog_mod.Catalog,
    identity_namespace: doc_identity.Namespace,
    artifact_cleanup_maybe: bool,

    pub fn deinit(self: *OpenedCoreResources, alloc: Allocator) void {
        drainPrimaryReadersForClose(self.store, self.index_manager);
        if (self.schema) |schema| schema_mod.freeSchema(alloc, schema);
        self.log_mutex.* = undefined;
        alloc.destroy(self.log_mutex);
        self.apply_mutex.* = undefined;
        alloc.destroy(self.apply_mutex);
        self.snapshot_admission.* = undefined;
        alloc.destroy(self.snapshot_admission);
        self.snapshot_replay_admission.* = undefined;
        alloc.destroy(self.snapshot_replay_admission);
        self.repair_replay_mutex.* = undefined;
        alloc.destroy(self.repair_replay_mutex);
        self.index_manager.deinit();
        alloc.destroy(self.index_manager);
        self.shard_manager.deinit();
        alloc.destroy(self.shard_manager);
        self.change_journal.close();
        alloc.destroy(self.change_journal);
        self.store.close();
        alloc.destroy(self.store);
        self.primary_store_owner.close(alloc);
        if (self.index_repair_checkpoint) |*checkpoint| checkpoint.deinit(alloc);
        alloc.free(self.path);
        self.* = undefined;
    }
};

pub const AsyncResources = struct {
    store: *docstore_mod.DocStore,
    index_repair_checkpoint: ?index_repair_state.Location,
    index_manager: *index_manager_mod.IndexManager,
    apply_mutex: *apply_rw_lock_mod.ApplyRwLock,
    snapshot_replay_admission: *snapshot_admission_mod.SnapshotAdmission,
    repair_replay_mutex: *std.Io.Mutex,
};

pub const BatchExecutionResources = struct {
    store: *docstore_mod.DocStore,
    index_repair_checkpoint: ?index_repair_state.Location,
    shard_manager: *shard_mod.ShardManager,
    change_journal: *change_journal_mod.Journal,
    replay_source: replay_source_mod.Source,
    index_manager: *index_manager_mod.IndexManager,
    apply_mutex: *apply_rw_lock_mod.ApplyRwLock,
    snapshot_admission: *snapshot_admission_mod.SnapshotAdmission,
    snapshot_replay_admission: *snapshot_admission_mod.SnapshotAdmission,
    repair_replay_mutex: *std.Io.Mutex,
    log_mutex: *std.atomic.Mutex,
    identity_namespace: doc_identity.Namespace,
    artifact_cleanup_maybe: *std.atomic.Value(bool),
};

pub const SplitIndexHandoffs = struct {
    dense: []index_manager_mod.DenseSplitHandoff,
    text: []index_manager_mod.TextSplitHandoff,
    sparse: []index_manager_mod.SparseSplitHandoff,

    pub fn deinit(self: *SplitIndexHandoffs, alloc: Allocator) void {
        for (self.dense) |*handoff| handoff.deinit(alloc);
        alloc.free(self.dense);
        for (self.text) |*handoff| handoff.deinit(alloc);
        alloc.free(self.text);
        for (self.sparse) |*handoff| handoff.deinit(alloc);
        alloc.free(self.sparse);
        self.* = undefined;
    }
};

/// Shared by serving and recovery wrappers. Summary publication is protected
/// by the core apply lock; query-set caches also have their own locks because
/// published-path readers need not hold the apply lock.
pub const IdentityVisibilityState = struct {
    alloc: Allocator,
    summary: ?doc_identity.VisibilitySummary = null,
    live_mutex: std.atomic.Mutex = .unlocked,
    live_generation: ?u64 = null,
    live_set: ?doc_set.ResolvedDocSet = null,
    /// Built from visibility chunks for text search. Also guarded by `live_mutex`.
    text_live_generation: ?u64 = null,
    text_live_set: ?doc_set.ResolvedDocSet = null,
    nonvisible_mutex: std.atomic.Mutex = .unlocked,
    nonvisible_generation: ?u64 = null,
    nonvisible_set: ?doc_set.ResolvedDocSet = null,
    nonvisible_overflow: bool = false,
    nonvisible_entries: @import("antfly_platform").atomic.Value(u64) = .init(0),

    pub fn clearLive(self: *@This()) void {
        while (!self.live_mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.live_mutex.unlock();
        if (self.live_set) |*cached| cached.deinit(self.alloc);
        self.live_set = null;
        self.live_generation = null;
        if (self.text_live_set) |*cached| cached.deinit(self.alloc);
        self.text_live_set = null;
        self.text_live_generation = null;
    }

    pub fn clearNonvisible(self: *@This()) void {
        while (!self.nonvisible_mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.nonvisible_mutex.unlock();
        if (self.nonvisible_set) |*cached| cached.deinit(self.alloc);
        self.nonvisible_set = null;
        self.nonvisible_generation = null;
        self.nonvisible_overflow = false;
        self.nonvisible_entries.store(0, .monotonic);
    }

    pub fn publish(self: *@This(), summary: doc_identity.VisibilitySummary) void {
        self.summary = summary;
        self.clearLive();
        self.clearNonvisible();
    }
};

pub const DBCore = struct {
    // Never reuse evidence across a close, restore or physical owner change.
    statement_incarnation: ?[16]u8 = null,

    alloc: Allocator,
    path: []u8,
    root_generation: u64,
    index_repair_checkpoint: ?IndexRepairCheckpoint,
    store: *docstore_mod.DocStore,
    /// Retired immutable generations release caches without backend publication.
    discard_storage_writes: bool = false,
    primary_store_owner: PrimaryStoreOwner,
    change_journal: *change_journal_mod.Journal,
    shard_manager: *shard_mod.ShardManager,
    index_manager: *index_manager_mod.IndexManager,
    apply_mutex: *apply_rw_lock_mod.ApplyRwLock,
    snapshot_admission: *snapshot_admission_mod.SnapshotAdmission,
    snapshot_replay_admission: *snapshot_admission_mod.SnapshotAdmission,
    repair_replay_mutex: *std.Io.Mutex,
    log_mutex: *std.atomic.Mutex,
    schema: ?schema_mod.TableSchema,
    schema_registry: *schema_registry_mod.Registry,
    relational_indexes: relational_index_catalog_mod.Controller,
    table_catalog: table_catalog_mod.Catalog,
    identity_namespace: doc_identity.Namespace,
    /// Shared by every live DB wrapper for this physical primary owner.
    sql_maintenance_mutex: std.Io.Mutex = .init,
    artifact_cleanup_maybe: std.atomic.Value(bool),
    identity_visibility: IdentityVisibilityState,

    fn newStatementIncarnation(io: std.Io) ?[16]u8 {
        if (comptime builtin.os.tag == .freestanding) return null;
        var bytes: [16]u8 = undefined;
        io.randomSecure(&bytes) catch return null;
        return bytes;
    }

    pub fn statementLineage(self: *DBCore) ?[16]u8 {
        const salt = self.statement_incarnation orelse return null;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(&salt);
        hash.update(std.mem.asBytes(&self.root_generation));
        const namespace = self.schemaNamespaceGeneration();
        hash.update(std.mem.asBytes(&namespace));
        var id: [16]u8 = undefined;
        hash.final(&id);
        return id;
    }

    pub fn fromOpened(alloc: Allocator, io: std.Io, opened: OpenedCoreResources) !DBCore {
        const schema_registry = try alloc.create(schema_registry_mod.Registry);
        errdefer alloc.destroy(schema_registry);
        // Install the complete active epoch once. Publishing a layout-only
        // epoch first would make same-version deduplication discard its public
        // validator, silently losing enforcement after every reopen.
        schema_registry.* = try schema_registry_mod.Registry.initCloned(alloc, io, null);
        errdefer schema_registry.deinit();
        // Historical layouts remain durable and are installed lazily on the
        // first row that references them. Large, long-lived tables should not
        // deserialize every schema generation during startup.
        if (opened.schema) |active_schema| {
            const public_json = opened.store.get(alloc, public_schema_json_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            defer if (public_json) |json| alloc.free(json);
            if (active_schema.requires_public_schema and public_json == null)
                return error.InvalidSchemaUpdateRequest;
            {
                var validator = if (public_json) |json| try public_schema_mod.CompiledTableValidator.init(alloc, json) else null;
                var validator_owned = true;
                errdefer if (validator_owned) if (validator) |*compiled| compiled.deinit(alloc);
                const active_encoded = try schema_mod.serializeSchema(alloc, active_schema);
                defer alloc.free(active_encoded);
                var active_clone = try schema_mod.deserializeSchema(alloc, active_encoded);
                active_clone.decoded_format_version = active_schema.decoded_format_version;
                var clone_owned = true;
                errdefer if (clone_owned) schema_mod.freeSchema(alloc, active_clone);
                const active_epoch = try schema_registry_mod.Epoch.createOwnedValidated(alloc, active_clone, validator);
                clone_owned = false;
                validator_owned = false;
                try schema_registry.publishPrepared(active_epoch);
            }
        }
        var index_schema_view = schema_registry.acquire();
        defer if (index_schema_view) |*view| view.release();
        const relational_indexes = try relational_index_catalog_mod.Controller.init(alloc, io, opened.store, index_schema_view);
        opened.index_manager.setSchemaRegistry(schema_registry);
        return .{
            .alloc = alloc,
            .path = opened.path,
            .root_generation = opened.root_generation,
            .statement_incarnation = newStatementIncarnation(opened.index_manager.checkpointIo()),
            .index_repair_checkpoint = opened.index_repair_checkpoint,
            .store = opened.store,
            .primary_store_owner = opened.primary_store_owner,
            .change_journal = opened.change_journal,
            .shard_manager = opened.shard_manager,
            .index_manager = opened.index_manager,
            .apply_mutex = opened.apply_mutex,
            .snapshot_admission = opened.snapshot_admission,
            .snapshot_replay_admission = opened.snapshot_replay_admission,
            .repair_replay_mutex = opened.repair_replay_mutex,
            .log_mutex = opened.log_mutex,
            .schema = opened.schema,
            .schema_registry = schema_registry,
            .relational_indexes = relational_indexes,
            .table_catalog = opened.table_catalog,
            .identity_namespace = opened.identity_namespace,
            .artifact_cleanup_maybe = .init(opened.artifact_cleanup_maybe),
            .identity_visibility = .{ .alloc = alloc },
        };
    }

    pub fn deinit(self: *DBCore) void {
        self.deinitWithProgress(0);
    }

    pub fn deinitWithProgress(self: *DBCore, close_id: u64) void {
        drainPrimaryReadersForClose(self.store, self.index_manager);
        self.index_manager.deinitWithProgress(self.discard_storage_writes, close_id);
        types.write_stall_trace.closePhase(close_id, "relational_close");
        self.relational_indexes.deinit();
        self.schema_registry.deinit();
        self.alloc.destroy(self.schema_registry);
        self.identity_visibility.clearLive();
        self.identity_visibility.clearNonvisible();
        if (self.schema) |schema| schema_mod.freeSchema(self.alloc, schema);
        self.log_mutex.* = undefined;
        self.alloc.destroy(self.log_mutex);
        self.apply_mutex.* = undefined;
        self.alloc.destroy(self.apply_mutex);
        self.snapshot_admission.* = undefined;
        self.alloc.destroy(self.snapshot_admission);
        self.snapshot_replay_admission.* = undefined;
        self.alloc.destroy(self.snapshot_replay_admission);
        self.repair_replay_mutex.* = undefined;
        self.alloc.destroy(self.repair_replay_mutex);
        self.alloc.destroy(self.index_manager);
        types.write_stall_trace.closePhase(close_id, "shard_close");
        self.shard_manager.deinit();
        self.alloc.destroy(self.shard_manager);
        types.write_stall_trace.closePhase(close_id, "journal_close");
        self.change_journal.close();
        self.alloc.destroy(self.change_journal);
        types.write_stall_trace.closePhase(close_id, "store_close");
        self.store.close();
        self.alloc.destroy(self.store);
        types.write_stall_trace.closePhase(close_id, "primary_close");
        self.primary_store_owner.close(self.alloc);
        if (self.index_repair_checkpoint) |*checkpoint| checkpoint.deinit(self.alloc);
        self.alloc.free(self.path);
        self.* = undefined;
    }

    pub fn services(self: *DBCore, engine: Engine, maintenance: MaintenanceDriver) Services {
        _ = self;
        return .{
            .engine = engine,
            .maintenance = maintenance,
        };
    }

    pub fn asyncResources(self: *DBCore) AsyncResources {
        return .{
            .store = self.store,
            .index_repair_checkpoint = if (self.index_repair_checkpoint) |*checkpoint| checkpoint.location() else null,
            .index_manager = self.index_manager,
            .apply_mutex = self.apply_mutex,
            .snapshot_replay_admission = self.snapshot_replay_admission,
            .repair_replay_mutex = self.repair_replay_mutex,
        };
    }

    pub fn batchExecutionResources(self: *DBCore) BatchExecutionResources {
        return .{
            .store = self.store,
            .index_repair_checkpoint = if (self.index_repair_checkpoint) |*checkpoint| checkpoint.location() else null,
            .shard_manager = self.shard_manager,
            .change_journal = self.change_journal,
            .replay_source = self.replaySource(),
            .index_manager = self.index_manager,
            .apply_mutex = self.apply_mutex,
            .snapshot_admission = self.snapshot_admission,
            .snapshot_replay_admission = self.snapshot_replay_admission,
            .repair_replay_mutex = self.repair_replay_mutex,
            .log_mutex = self.log_mutex,
            .identity_namespace = self.identity_namespace,
            .artifact_cleanup_maybe = &self.artifact_cleanup_maybe,
        };
    }

    pub fn lockApply(self: *DBCore) void {
        self.lockApplyExclusive();
    }

    pub fn unlockApply(self: *DBCore) void {
        self.unlockApplyExclusive();
    }

    pub fn lockApplyExclusive(self: *DBCore) void {
        self.apply_mutex.lockExclusive();
    }

    pub fn tryLockApplyExclusive(self: *DBCore) bool {
        return self.apply_mutex.tryLockExclusive();
    }

    pub fn unlockApplyExclusive(self: *DBCore) void {
        self.apply_mutex.unlockExclusive();
    }

    pub fn lockApplyShared(self: *DBCore) void {
        self.apply_mutex.lockShared();
    }

    pub fn tryLockApplyShared(self: *DBCore) bool {
        return self.apply_mutex.tryLockShared();
    }

    pub fn unlockApplyShared(self: *DBCore) void {
        self.apply_mutex.unlockSharedFrom(@returnAddress());
    }

    pub fn byteRange(self: *DBCore) types.ByteRange {
        return self.shard_manager.getByteRange();
    }

    pub fn splitState(self: *DBCore) ?shard_mod.SplitState {
        return self.shard_manager.getSplitState();
    }

    pub fn refreshIndexRange(self: *DBCore) void {
        self.index_manager.updateRange(self.shard_manager.getByteRange());
    }

    pub fn setIndexOpenParallelism(self: *DBCore, parallelism: ?usize) void {
        self.index_manager.setLoadParallelism(parallelism);
    }

    pub fn updateRange(self: *DBCore, byte_range: types.ByteRange) !void {
        try self.shard_manager.requireUnsealedRange();
        try self.index_manager.validateRangeTransition(byte_range);
        const start = try self.alloc.dupe(u8, byte_range.start);
        var start_owned = true;
        errdefer if (start_owned) self.alloc.free(start);
        const end = try self.alloc.dupe(u8, byte_range.end);
        var end_owned = true;
        errdefer if (end_owned) self.alloc.free(end);
        try range_state_mod.saveRange(self.store, .{ .start = start, .end = end });
        self.adoptRangeInMemoryOwned(start, end);
        start_owned = false;
        end_owned = false;
        if (self.index_manager.leann_range_pending.load(.acquire)) try self.index_manager.dropLeannKeysOutOfRange();
    }

    pub fn adoptRangeInMemoryOwned(self: *DBCore, start: []u8, end: []u8) void {
        self.shard_manager.replaceByteRangeOwned(start, end);
        self.refreshIndexRange();
    }

    pub fn adoptPersistedRangeOwned(self: *DBCore, start: []u8, end: []u8) void {
        self.shard_manager.adoptOwnedByteRange(start, end);
        self.refreshIndexRange();
    }

    pub fn replaceRangeInMemoryOwned(self: *DBCore, start: []u8, end: []u8) void {
        self.shard_manager.replaceByteRangeOwned(start, end);
        self.refreshIndexRange();
    }

    pub fn nextDerivedSequence(self: *DBCore) u64 {
        return self.store.lastReplaySequence(0);
    }

    pub fn nextEnrichmentSequence(self: *DBCore) u64 {
        return self.store.lastReplaySequence(0);
    }

    pub fn nextDerivedAppendSequence(self: *DBCore) u64 {
        return self.store.nextReplaySequence(1);
    }

    pub fn reserveDerivedAppendSequence(self: *DBCore) u64 {
        return self.store.reserveNextReplaySequence(1);
    }

    pub fn replaySource(self: *DBCore) replay_source_mod.Source {
        return replay_source_mod.Source.fromPrimaryStore(self.store, null, self.index_manager.resource_manager);
    }

    pub fn setSplitState(self: *DBCore, state: ?shard_mod.SplitState) !void {
        try self.shard_manager.setSplitState(state);
        self.refreshIndexRange();
    }

    pub fn prepareSplit(self: *DBCore, split_key: []const u8) !void {
        try self.shard_manager.prepareSplit(split_key);
    }

    pub fn splitDeltaSequence(self: *DBCore) u64 {
        return self.shard_manager.getDeltaSequence();
    }

    pub fn listSplitDeltasAfter(self: *DBCore, alloc: Allocator, after_seq: u64) ![]shard_mod.SplitDelta {
        return try self.shard_manager.listDeltasAfter(alloc, after_seq);
    }

    pub fn clearSplitDeltas(self: *DBCore) !void {
        try self.shard_manager.clearSplitDeltas();
    }

    pub fn appendSplitDelta(self: *DBCore, timestamp_ns: u64, writes: []const docstore_mod.KVPair, deletes: []const []const u8) !void {
        try self.shard_manager.appendSplitDelta(timestamp_ns, writes, deletes);
    }

    pub fn completeSplitTransition(self: *DBCore, new_shard_id: u64, split_key: []const u8) !void {
        try self.shard_manager.split(new_shard_id, split_key);
        self.refreshIndexRange();
        try range_state_mod.saveRange(self.store, self.shard_manager.getByteRange());
    }

    pub fn sealSplitRange(self: *DBCore) !void {
        try self.shard_manager.sealSplitRange();
        self.refreshIndexRange();
    }

    pub fn finalizeSplitState(self: *DBCore) !void {
        try self.shard_manager.finalizeSplit();
        self.refreshIndexRange();
        try range_state_mod.saveRange(self.store, self.shard_manager.getByteRange());
        try self.clearSplitDeltaFinalSeq();
    }

    pub fn loadSplitDeltaFinalSeq(self: *DBCore, alloc: Allocator) !u64 {
        return try range_state_mod.loadSplitDeltaFinalSeq(alloc, self.store);
    }

    pub fn saveSplitDeltaFinalSeq(self: *DBCore, seq: u64) !void {
        try range_state_mod.saveSplitDeltaFinalSeq(self.store, seq);
    }

    pub fn clearSplitDeltaFinalSeq(self: *DBCore) !void {
        try range_state_mod.clearSplitDeltaFinalSeq(self.store);
    }

    pub fn loadSplitImportProgress(self: *DBCore, alloc: Allocator, expected: docstore_mod.ByteRange) !?range_state_mod.SplitImportProgress {
        return range_state_mod.loadSplitImportProgress(alloc, self.store, expected);
    }

    pub fn loadSplitBootstrapMarker(self: *DBCore, alloc: Allocator) !?range_state_mod.SplitBootstrapMarker {
        return try range_state_mod.loadSplitBootstrapMarker(alloc, self.store);
    }

    pub fn saveSplitBootstrapMarker(self: *DBCore, marker: range_state_mod.SplitBootstrapMarker) !void {
        try range_state_mod.saveSplitBootstrapMarker(self.store, marker);
    }

    pub fn clearSplitBootstrapMarker(self: *DBCore) !void {
        try range_state_mod.clearSplitBootstrapMarker(self.store);
    }

    pub fn addIndex(
        self: *DBCore,
        cfg: types.IndexConfig,
        admission: ?index_manager_mod.IndexManager.AtomicCatalogMutation,
        backfill: index_manager_mod.IndexManager.CatalogBackfill,
    ) !u64 {
        try self.index_manager.addWithAtomicMutation(self.store, cfg, admission, backfill);
        const applied = if (try self.index_manager.requiresEnrichmentReplay(cfg.name))
            0
        else
            self.nextDerivedSequence();
        return applied;
    }

    pub fn replaceGraphIndex(self: *DBCore, old: []const u8, cfg: types.IndexConfig, admission: ?index_manager_mod.IndexManager.AtomicCatalogMutation, prepared: ?*?index_manager_mod.IndexManager.DetachedIndex) !u64 {
        try self.index_manager.replaceGraphWithAtomicMutation(self.store, old, cfg, admission, prepared);
        return if (prepared != null) self.nextDerivedSequence() else if (try self.index_manager.requiresEnrichmentReplay(cfg.name)) 0 else self.nextDerivedSequence();
    }

    pub fn addManagedIndex(
        self: *DBCore,
        cfg: types.IndexConfig,
        admission: ?index_manager_mod.IndexManager.AtomicCatalogMutation,
    ) !u64 {
        try self.index_manager.addManaged(self.store, cfg, admission);
        // Managed admission reconstructs the pre-admission corpus from its
        // stable source snapshot (and, for generated indexes, durable seed
        // records appended after this fence). Replaying history before the
        // fence is both redundant and unsafe: a later index would otherwise
        // consume obsolete generated records belonging to earlier catalog
        // generations. The admission marker and repair-unavailable gate keep
        // service fail-closed if materialization is interrupted.
        return self.nextDerivedSequence();
    }

    pub fn addEnrichment(self: *DBCore, cfg: types.EnrichmentConfig) !void {
        try self.index_manager.addEnrichment(self.store, cfg);
    }

    pub fn addResolver(self: *DBCore, cfg: index_manager_mod.ResolverConfig) !void {
        try cfg.validate();
        try self.index_manager.addResolver(self.store, cfg);
    }

    /// Add or replace a resolver; tells the caller whether existing extraction
    /// artifacts need replay-driven re-resolution.
    pub fn upsertResolver(self: *DBCore, cfg: index_manager_mod.ResolverConfig) !index_manager_mod.IndexManager.ResolverUpsertResult {
        try cfg.validate();
        return try self.index_manager.upsertResolver(self.store, cfg);
    }

    pub fn removeResolver(self: *DBCore, name: []const u8) !bool {
        return try self.index_manager.removeResolver(self.store, name);
    }

    pub fn hasIndex(self: *DBCore, name: []const u8) bool {
        return self.index_manager.has(name);
    }

    pub fn listIndexes(self: *DBCore, alloc: Allocator) ![]types.IndexConfig {
        return try self.index_manager.listIndexesPublic(alloc);
    }

    pub fn compactTextIndexes(self: *DBCore) !void {
        try self.index_manager.compactAllTextIndexes();
    }

    pub fn drainScheduledTextMerges(self: *DBCore) !void {
        try self.index_manager.drainScheduledTextMerges();
    }

    pub fn forceCompactTextIndexes(self: *DBCore) !void {
        try self.index_manager.forceCompactAllTextIndexes();
    }

    pub fn bestEffortForceCompactTextIndexes(self: *DBCore) !void {
        try self.index_manager.bestEffortForceCompactAllTextIndexes();
    }

    pub fn registerShadowIndexes(
        self: *DBCore,
        alloc: Allocator,
        shadow_manager: *index_manager_mod.IndexManager,
    ) !void {
        const configs = try self.listIndexes(alloc);
        defer types.freeIndexConfigs(alloc, configs);
        for (configs) |cfg| {
            try shadow_manager.registerShadowIndex(self.store, cfg);
        }
    }

    pub fn indexCount(self: *DBCore) usize {
        return self.index_manager.count();
    }

    pub fn getEnrichment(self: *DBCore, alloc: Allocator, kind: types.EnrichmentKind, name: []const u8) !?types.EnrichmentConfig {
        return try self.index_manager.getEnrichmentPublic(alloc, kind, name);
    }

    pub fn listEnrichments(self: *DBCore, alloc: Allocator) ![]types.EnrichmentConfig {
        return try self.index_manager.listEnrichmentsPublic(alloc);
    }

    pub fn listResolvers(self: *DBCore, alloc: Allocator) ![]index_manager_mod.ResolverConfig {
        return try self.index_manager.listResolvers(alloc);
    }

    pub fn deleteIndex(self: *DBCore, name: []const u8) !bool {
        return try self.index_manager.remove(self.store, name);
    }

    pub fn deleteManagedIndex(self: *DBCore, name: []const u8, admission_key: []const u8) !bool {
        return try self.index_manager.removeManaged(self.store, name, admission_key);
    }

    pub fn deleteEnrichment(self: *DBCore, kind: types.EnrichmentKind, name: []const u8) !bool {
        return try self.index_manager.removeEnrichment(self.store, kind, name);
    }

    pub fn upsertEnrichment(self: *DBCore, cfg: types.EnrichmentConfig) !index_manager_mod.IndexManager.EnrichmentUpsertResult {
        return try self.index_manager.upsertEnrichment(self.store, cfg);
    }

    pub fn planGeneratedEnrichments(
        self: *DBCore,
        alloc: Allocator,
        doc_key: []const u8,
        cleaned: []const u8,
        dense_embeddings: []const types.EnrichmentDenseEmbeddingWrite,
        sparse_embeddings: []const types.EnrichmentSparseEmbeddingWrite,
    ) ![]enrichment_types.GeneratedEnrichmentRequest {
        var explicit_dense = try alloc.alloc(mapper.DenseEmbeddingWrite, dense_embeddings.len);
        defer alloc.free(explicit_dense);
        for (dense_embeddings, 0..) |embedding, i| {
            explicit_dense[i] = .{
                .index_name = embedding.index_name,
                .doc_key = embedding.doc_key,
                .artifact_key = null,
                .vector = embedding.vector,
            };
        }

        var explicit_sparse = try alloc.alloc(mapper.SparseEmbeddingWrite, sparse_embeddings.len);
        defer alloc.free(explicit_sparse);
        for (sparse_embeddings, 0..) |embedding, i| {
            explicit_sparse[i] = .{
                .index_name = embedding.index_name,
                .doc_key = embedding.doc_key,
                .indices = embedding.indices,
                .values = embedding.values,
            };
        }

        return try self.index_manager.planGeneratedEnrichments(
            alloc,
            doc_key,
            cleaned,
            explicit_dense,
            explicit_sparse,
        );
    }

    pub fn hasGeneratedEnrichmentTargets(self: *DBCore) bool {
        return self.index_manager.hasGeneratedEnrichmentTargets();
    }

    pub fn textIndexEntry(self: *DBCore, name: ?[]const u8) ?*index_manager_mod.IndexManager.TextIndex {
        return self.index_manager.textIndexEntry(name);
    }

    pub fn textIndex(self: *DBCore, name: ?[]const u8) ?*persistent_mod.PersistentIndex {
        return self.index_manager.textIndex(name);
    }

    pub fn selectedTextChunkName(self: *DBCore, name: ?[]const u8) ?[]const u8 {
        return self.index_manager.selectedTextChunkName(name);
    }

    pub fn textIndexIsChunkBacked(self: *DBCore, alloc: Allocator, name: ?[]const u8) !bool {
        return try self.index_manager.textIndexIsChunkBacked(alloc, name);
    }

    pub fn textIndexSupportsUnitGrouping(self: *DBCore, name: ?[]const u8) bool {
        return self.index_manager.textIndexSupportsUnitGrouping(name);
    }

    pub fn denseIndex(self: *DBCore, name: ?[]const u8) ?*index_manager_mod.IndexManager.DenseIndex {
        return self.index_manager.denseIndex(name);
    }

    pub fn sparseIndex(self: *DBCore, name: ?[]const u8) ?*index_manager_mod.IndexManager.SparseIndex {
        return self.index_manager.sparseIndex(name);
    }

    pub fn graphIndex(self: *DBCore, name: ?[]const u8) ?*index_manager_mod.IndexManager.GraphIndex {
        return self.index_manager.graphIndex(name);
    }

    pub fn hasGraphIndexes(self: *DBCore) bool {
        return self.index_manager.hasGraphIndexes();
    }

    pub fn graphIndexes(self: *DBCore) []const index_manager_mod.IndexManager.GraphIndex {
        return self.index_manager.graphIndexes();
    }

    pub fn hasManagedIndexes(self: *DBCore) bool {
        return self.index_manager.hasManagedIndexes();
    }

    pub fn managedIndexes(self: *DBCore, alloc: Allocator) ![]index_manager_mod.ManagedIndexRef {
        return try self.index_manager.managedIndexes(alloc);
    }

    fn denseReplayCheckpoint(manager: *const index_manager_mod.IndexManager, index_name: []const u8) !?apply_state.ProjectionCheckpoint {
        // A WAL-authoritative dense index carries replay durability in its
        // posting generation even when an upgraded legacy projection has not
        // yet acquired config-hash readiness metadata. Do not conflate that
        // acceleration certificate with the source sequence: doing so reports
        // zero after a successful native commit and replays published work.
        if (manager.densePostingWalAuthoritativeByName(index_name)) {
            const dense_checkpoint = manager.denseProjectionCheckpointMetadata(index_name) orelse
                return error.InvalidDerivedApplyState;
            return dense_checkpoint;
        }
        if (manager.denseProjectionCheckpointMetadata(index_name)) |dense_checkpoint| {
            if (dense_checkpoint.config_hash != 0) return dense_checkpoint;
        }
        return null;
    }

    /// A previously reserved append can be abandoned. Compare to committed
    /// progress, never to the new reservation or its predecessor. Borrow the
    /// batch point probe before taking any per-index publication guards.
    /// A lagging worker, missing progress or a pending repair does not make
    /// an asynchronous primary write wait for visibility.
    pub fn checkReplayAppendCursors(
        self: *DBCore,
        probe: *docstore_mod.DocStore.Txn,
        names: []const []const u8,
        identities: []const types.IndexTargetVisibility,
    ) !void {
        // When the catalog can identify every consumer, use its broader
        // generated-source set and avoid dense lookups for other kinds.
        const count = if (identities.len != 0) identities.len else names.len;
        var highest: u64 = 0;
        for (0..count) |i| {
            const name = if (identities.len != 0) identities[i].index_name else names[i];
            if (identities.len == 0 or identities[i].kind == .dense_vector) {
                // Never sample mutable HBC lifecycle metadata during worker
                // publication. A native WAL's retained posting generation is
                // authoritative even when the generic progress mirror lags.
                if (self.index_manager.denseIndex(name)) |entry| {
                    if (entry.index.experimentalPostingWalAuthoritative()) {
                        const applied = entry.index.experimentalPostingDurableAppliedSequence() orelse continue;
                        highest = @max(highest, applied);
                        continue;
                    }
                }
            }
            const progress = apply_state.loadProgressTxn(probe, name) catch |err| switch (err) {
                error.InvalidDerivedApplyState => continue,
                else => return err,
            };
            if (progress) |record| highest = @max(highest, record.applied_sequence);
        }
        if (highest == 0 or highest <= self.store.lastReplaySequence(0)) return;
        // A group commit may have published before its completion callback
        // updated the cache. Confirm against a fresh point view after all
        // progress reads, including any newer native dense generation.
        var fresh = try self.store.beginProbeTxn();
        defer fresh.abort();
        if (highest > try self.store.lastReplaySequenceFromTxn(&fresh, 0)) return error.ArtifactRepairRequired;
    }

    /// A numeric high-water mark cannot prove a suffix belongs to this
    /// projection. Keep ordinary suffix replay separate from the explicit
    /// checkpoint replacements used for repair, restore and split install.
    /// A blank fingerprint is legal during bootstrap and legacy WAL adoption.
    pub fn callerReplayCheckpoint(
        manager: *const index_manager_mod.IndexManager,
        store: *docstore_mod.DocStore,
        index_name: []const u8,
        mode: union(enum) {
            publish_inline: *docstore_mod.DocStore.Txn,
            visibility: u64,
            maintenance,
        },
    ) !apply_state.ProjectionCheckpoint {
        const cfg = manager.get(index_name) orelse return error.ArtifactRepairRequired;
        const dense = try denseReplayCheckpoint(manager, index_name);
        // A previously published cursor may legitimately be newer than
        // this wait's target. It can never exceed the durable journal tip.
        const verify_tip = mode == .visibility and dense != null and dense.?.applied_sequence > mode.visibility;
        var local: ?docstore_mod.DocStore.Txn = if (mode != .publish_inline and (dense == null or verify_tip))
            try store.beginReadTxn()
        else
            null;
        defer if (local) |*owned| owned.abort();
        const checkpoint = dense orelse blk: {
            const txn = if (mode == .publish_inline) mode.publish_inline else &local.?;
            break :blk apply_state.loadProjectionCheckpointTxn(txn, index_name) catch |err| switch (err) {
                error.InvalidDerivedApplyState => return error.ArtifactRepairRequired,
                else => return err,
            };
        };
        if (mode == .visibility and checkpoint.applied_sequence > mode.visibility and
            checkpoint.applied_sequence > try store.lastReplaySequenceFromTxn(&local.?, 0))
            return error.ArtifactRepairRequired;
        if (checkpoint.config_hash != 0 and checkpoint.config_hash != types.indexConfigHash(cfg.*))
            return error.ArtifactRepairRequired;
        // Maintenance preserves lifecycle state. Managed dense rebuilds
        // need to make progress before their physical coverage check, but
        // cannot publish a clean inline checkpoint in place of that check.
        if (checkpoint.status != .clean and mode != .maintenance and
            !(mode == .visibility and cfg.kind == .dense_vector and checkpoint.status == .rebuilding))
            return error.ArtifactRepairRequired;
        return checkpoint;
    }

    pub fn loadAppliedSequence(self: *DBCore, alloc: Allocator, index_name: []const u8) !u64 {
        if (try denseReplayCheckpoint(self.index_manager, index_name)) |checkpoint| return checkpoint.applied_sequence;
        return apply_state.loadAppliedSequence(
            alloc,
            self.store,
            index_name,
        ) catch |err| switch (err) {
            error.InvalidDerivedApplyState => 0,
            else => return err,
        };
    }

    pub fn loadProjectionCheckpoint(self: *DBCore, alloc: Allocator, index_name: []const u8) !apply_state.ProjectionCheckpoint {
        const dense = self.index_manager.denseProjectionCheckpointMetadata(index_name);
        return (try self.resolveProjectionCheckpoint(alloc, index_name, dense)).checkpoint;
    }

    const CheckpointRead = struct {
        checkpoint: apply_state.ProjectionCheckpoint,
        // The progress mirror is supplementary when HBC owns the generation.
        progress: ?apply_state.ProjectionCheckpoint = null,
    };

    /// Open owns the catalog and can use its pinned entry directly. Retain
    /// the progress record from this same read for the empty-generation
    /// check. An absent count otherwise causes a second primary-store probe.
    pub fn loadOpenedDenseProjectionCheckpoint(
        self: *DBCore,
        alloc: Allocator,
        entry: *const index_manager_mod.IndexManager.DenseIndex,
    ) !CheckpointRead {
        const dense = index_manager_mod.IndexManager.denseProjectionCheckpointMetadataForEntry(entry);
        return self.resolveProjectionCheckpoint(alloc, entry.config.name, dense);
    }

    fn resolveProjectionCheckpoint(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        dense: ?apply_state.ProjectionCheckpoint,
    ) !CheckpointRead {
        if (dense) |dense_checkpoint| {
            if (dense_checkpoint.config_hash != 0) {
                // HBC metadata is the authority for the physical generation.
                // Progress v2 can additionally carry a publication
                // certificate introduced after the HBC v2 layout. Merge it
                // only when every generation identity field agrees; a stale
                // record simply falls back to the conservative
                // pre-certificate proof.
                var checkpoint = dense_checkpoint;
                const progress = apply_state.loadProjectionCheckpoint(
                    alloc,
                    self.store,
                    index_name,
                ) catch null;
                if (progress) |candidate| {
                    if (candidate.applied_sequence == checkpoint.applied_sequence and
                        candidate.generation == checkpoint.generation and
                        candidate.config_hash == checkpoint.config_hash)
                    {
                        checkpoint.published_count = candidate.published_count;
                    }
                }
                return .{ .checkpoint = checkpoint, .progress = progress };
            }
        }
        const fallback: apply_state.ProjectionCheckpoint = apply_state.loadProjectionCheckpoint(
            alloc,
            self.store,
            index_name,
        ) catch |err| switch (err) {
            error.InvalidDerivedApplyState => .{
                .status = .repair_required,
                .config_hash = if (self.index_manager.get(index_name)) |cfg| types.indexConfigHash(cfg.*) else 0,
            },
            else => return err,
        };
        return .{ .checkpoint = fallback };
    }

    pub fn indexRequiresEnrichmentReplay(self: *DBCore, index_name: []const u8) !bool {
        return try self.index_manager.requiresEnrichmentReplay(index_name);
    }

    pub fn saveAppliedSequence(self: *DBCore, index_name: []const u8, sequence: u64) !void {
        try self.persistSequence(index_name, sequence, .set);
    }

    /// Normal replay can finish after the next primary writer has already
    /// published inline. Only an explicit reset may rewind its progress.
    pub fn advanceAppliedSequence(self: *DBCore, index_name: []const u8, sequence: u64) !void {
        try self.persistSequence(index_name, sequence, .advance);
    }

    fn persistSequence(self: *DBCore, index_name: []const u8, sequence: u64, mode: enum { set, advance }) !void {
        const cfg = self.index_manager.get(index_name);
        const config_hash = if (cfg) |value|
            types.indexConfigHash(value.*)
        else
            0;
        if (self.index_manager.denseProjectionCheckpointMetadata(index_name)) |checkpoint| {
            if (self.index_manager.densePostingWalAuthoritativeByName(index_name)) {
                // Source mutation paths publish with their exact capture
                // lease before reaching this generic watermark callback. A
                // mutation-free target advance may publish coverage here, but
                // must never consume a newer transaction it does not own.
                try self.index_manager.ensureDensePostingCoverageByName(index_name, sequence);
                try self.index_manager.preserveCertifiedEmptyDenseCheckpoint(self.store, index_name);
                // Native WAL remains the applied-sequence authority. Nonempty
                // ingestion needs lifecycle metadata only when its status,
                // generation or config identity changes.
                return;
            }
            const published_count = if (self.index_manager.denseIndex(index_name)) |entry|
                entry.index.servingActiveCountForCheckpoint()
            else
                null;
            try self.index_manager.checkpointLsmWalForManagedIndex(.{
                .name = index_name,
                .kind = .dense_vector,
            });
            try self.index_manager.saveDenseProjectionCheckpointMetadata(index_name, .{
                .applied_sequence = sequence,
                .status = checkpoint.status,
                .generation = checkpoint.generation,
                .config_hash = if (config_hash != 0) config_hash else checkpoint.config_hash,
                .published_count = published_count,
            });
            try self.index_manager.ensureDensePostingCoverageByName(index_name, sequence);
        } else if (cfg) |value| {
            try self.index_manager.checkpointLsmWalForManagedIndex(.{
                .name = index_name,
                .kind = value.kind,
            });
            if (value.kind == .full_text) try self.index_manager.publishFullTextReplaySeal(.{
                .index_name = index_name,
                .sequence = sequence,
                .config_hash = config_hash,
            });
            if (value.kind == .dense_vector) try self.index_manager.publishLeannReplaySeal(.{
                .index_name = index_name,
                .sequence = sequence,
                .config_hash = config_hash,
            });
        }
        const update = apply_state.AppliedSequenceUpdate{
            .index_name = index_name,
            .sequence = sequence,
            .config_hash = config_hash,
            .published_count = if (self.index_manager.denseIndex(index_name)) |entry|
                entry.index.servingActiveCountForCheckpoint()
            else
                null,
        };
        switch (mode) {
            .set => try apply_state.saveAppliedSequenceUpdate(self.store, update),
            .advance => try apply_state.saveAppliedSequences(self.store, &.{update}),
        }
    }

    pub fn saveProjectionCheckpoint(self: *DBCore, index_name: []const u8, checkpoint: apply_state.ProjectionCheckpoint) !void {
        var checkpoint_with_identity = checkpoint;
        if (checkpoint_with_identity.config_hash == 0) {
            if (self.index_manager.get(index_name)) |cfg| {
                checkpoint_with_identity.config_hash = types.indexConfigHash(cfg.*);
            }
        }
        if (self.index_manager.denseProjectionCheckpointMetadata(index_name) != null) {
            if (checkpoint_with_identity.published_count == null and
                (checkpoint_with_identity.status == .clean or checkpoint_with_identity.status == .rebuilding))
            {
                if (self.index_manager.denseIndex(index_name)) |entry| {
                    checkpoint_with_identity.published_count = entry.index.servingActiveCountForCheckpoint();
                }
            }
            try self.index_manager.checkpointLsmWalForManagedIndex(.{
                .name = index_name,
                .kind = .dense_vector,
            });
            try self.index_manager.saveDenseProjectionCheckpointMetadata(index_name, checkpoint_with_identity);
        } else if (checkpoint_with_identity.status == .clean) {
            if (self.index_manager.denseIndex(index_name)) |entry| {
                if (entry.index.leann != null) try self.index_manager.publishLeannReplaySeal(.{
                    .index_name = index_name,
                    .sequence = checkpoint_with_identity.applied_sequence,
                    .config_hash = checkpoint_with_identity.config_hash,
                });
            }
        }
        try apply_state.saveProjectionCheckpoint(self.store, index_name, checkpoint_with_identity);
    }

    pub fn hasArtifactCleanupMaybe(self: *const DBCore) bool {
        return self.artifact_cleanup_maybe.load(.acquire) or
            self.index_manager.hasGeneratedEnrichmentTargets();
    }

    pub fn appendArtifactPresenceMarker(
        self: *DBCore,
        writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    ) !void {
        self.artifact_cleanup_maybe.store(true, .release);
        try writes.append(self.alloc, .{
            .key = internal_keys.artifact_presence_key[0..],
            .value = "1",
        });
    }

    pub fn loadIndexes(self: *DBCore) !void {
        try self.index_manager.load(self.store);
    }

    pub fn loadIndexesDeferredBackfill(self: *DBCore) !void {
        try self.index_manager.loadDeferredBackfill(self.store);
    }

    pub fn loadIndexesForRestore(self: *DBCore) !void {
        try self.index_manager.loadForRestore(self.store);
    }

    pub fn loadIndexesNoBackfill(self: *DBCore) !void {
        try self.index_manager.loadNoBackfill(self.store);
    }

    pub fn loadIndexCatalogOnly(self: *DBCore) !void {
        try self.index_manager.loadCatalogOnly(self.store);
    }

    /// Pins the backend-neutral primary image used by portable snapshots.
    /// Keep this logical even for an LSM-backed source: portable backups are
    /// intentionally restorable into any supported primary backend.
    pub fn pinPortableSnapshot(self: *DBCore) !PinnedStoreSnapshot {
        return .{ .logical = .{ .txn = try self.store.beginReadTxn() } };
    }

    /// Pins the fastest self-contained primary image supported by the active
    /// backend. Backends without a physical checkpoint fall back to the same
    /// bounded streaming image used by portable snapshots.
    pub fn pinNativeSnapshot(self: *DBCore) !PinnedStoreSnapshot {
        switch (self.primary_store_owner) {
            .lsm => |owner| {
                const checkpoint = owner.handle.backend.pinNativeCheckpoint() catch |err| switch (err) {
                    error.Unsupported => return .{ .logical = .{ .txn = try self.store.beginReadTxn() } },
                    else => return err,
                };
                return .{ .lsm = checkpoint };
            },
            .none, .mem => return try self.pinPortableSnapshot(),
        }
    }

    pub fn syncStore(self: *DBCore, full: bool) !void {
        try self.store.sync(full);
    }

    pub fn getStoreValue(self: *DBCore, alloc: Allocator, key: []const u8) !?[]u8 {
        return self.store.get(alloc, key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
    }

    pub fn putStoreBatch(self: *DBCore, writes: []const docstore_mod.KVPair, deletes: []const []const u8) !void {
        try self.store.putBatch(writes, deletes);
    }

    pub fn scanStorePrefix(self: *DBCore, alloc: Allocator, prefix: []const u8) ![]docstore_mod.OwnedKVPair {
        return try self.store.scanPrefix(alloc, prefix);
    }

    pub fn scanStoreRange(self: *DBCore, alloc: Allocator, lower: []const u8, upper: []const u8) ![]docstore_mod.OwnedKVPair {
        return try self.store.scanRange(alloc, lower, upper);
    }

    pub fn scanStoreRangeWithContext(
        self: *DBCore,
        lower: []const u8,
        upper: []const u8,
        options: docstore_mod.DocStore.ScanOptions,
        ctx: ?*anyopaque,
        callback: docstore_mod.DocStore.ScanWithContextCallback,
    ) !void {
        return try self.store.scanWithContext(lower, upper, options, ctx, callback);
    }

    pub fn findMedianStoreKey(
        self: *DBCore,
        alloc: Allocator,
        lower: []const u8,
        upper: []const u8,
        options: docstore_mod.DocStore.ScanOptions,
    ) ![]u8 {
        return try self.store.findMedianKey(alloc, lower, upper, options);
    }

    pub fn readTimestamp(self: *DBCore, alloc: Allocator, key: []const u8) !u64 {
        return (try ttl_mod.readTimestamp(self.store, alloc, key)) orelse 0;
    }

    pub fn setSchema(self: *DBCore, table_schema: schema_mod.TableSchema) !void {
        _ = try self.commitSchemaMetadata(table_schema, &.{}, &.{}, null);
        // Refresh even when the durable value is unchanged. An index may have
        // been provisioned between the original schema commit and this
        // idempotent retry, and empty generations still need the mapping.
        try self.index_manager.refreshEmptyTextIndexSchemas(self.store);
    }

    /// Atomically commit the physical schema and its generation metadata, then
    /// publish a fully-owned in-memory schema without any post-commit
    /// allocation. Callers may safely install their prepared validator before
    /// running fallible index refresh work.
    pub fn commitSchemaMetadata(
        self: *DBCore,
        table_schema: schema_mod.TableSchema,
        metadata_writes: []const docstore_mod.KVPair,
        metadata_deletes: []const []const u8,
        reconciled_row_count: ?u64,
    ) !bool {
        var prepared = try self.prepareSchemaMetadata(table_schema, metadata_writes);
        defer prepared.deinit();
        return try self.commitPreparedSchemaMetadata(
            &prepared,
            metadata_writes,
            metadata_deletes,
            reconciled_row_count,
        );
    }

    /// Caller holds apply ownership and has drained the actual row-policy
    /// gate and durable schema leases. All schema/policy bytes join the same
    /// ordinary metadata transaction; the catalog is composed exactly once.
    pub fn commitPreparedSchemaMetadataPolicy(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        metadata_deletes: []const []const u8,
        amendment: PolicyCatalogAmendment,
    ) !bool {
        return self.commitPreparedSchemaMetadataMode(prepared, metadata_writes, metadata_deletes, null, false, null, null, amendment);
    }

    pub fn prepareSchemaMetadata(
        self: *DBCore,
        table_schema: schema_mod.TableSchema,
        metadata_writes: []const docstore_mod.KVPair,
    ) !PreparedSchemaMetadata {
        return self.prepareSchemaMetadataMode(table_schema, metadata_writes, false, null, null, null);
    }

    /// Pin the translator's source epoch before preparing index/constraint
    /// transitions. Atomic commit rechecks this same immutable schema view.
    pub fn prepareSchemaMetadataAtVersion(self: *DBCore, table_schema: schema_mod.TableSchema, metadata_writes: []const docstore_mod.KVPair, expected_version: u32) !PreparedSchemaMetadata {
        return self.prepareSchemaMetadataMode(table_schema, metadata_writes, false, expected_version, null, null);
    }

    /// Compile a ready validation-only successor without rebuilding physical
    /// indexes. This does not authorize publication: a dedicated authenticated
    /// installer must recheck the ready cut and join its durable owner effect.
    /// Ordinary commit rejects this preparation even after cancellation.
    pub fn prepareSchemaMetadataValidatedNullability(
        self: *DBCore,
        table_schema: schema_mod.TableSchema,
        metadata_writes: []const docstore_mod.KVPair,
        binding: @import("relational/schema_change/nullability_job.zig").Binding,
        candidate: *const @import("relational/schema_change/nullability_job.zig").Candidate,
    ) !PreparedSchemaMetadata {
        const job = @import("relational/schema_change/nullability_job.zig");
        try job.requireCandidate(binding, candidate);
        if (!binding.fence.namespace.eql(self.identity_namespace)) return error.IdentityNamespaceMismatch;
        const ready_cut = blk: {
            var txn = try self.store.beginReadTxn();
            defer txn.abort();
            break :blk try job.requireReady(&txn, binding);
        };
        const versioned = try public_schema_mod.versionedSchemaKeyAlloc(self.alloc, binding.after_version);
        defer self.alloc.free(versioned);
        var active_public = false;
        var versioned_public = false;
        for (metadata_writes) |write| {
            const active = std.mem.eql(u8, write.key, public_schema_json_key);
            const historical = std.mem.eql(u8, write.key, versioned);
            if (!active and !historical) continue;
            if ((active and active_public) or (historical and versioned_public) or
                !std.mem.eql(u8, &job.hash(write.value), &binding.after_public)) return error.SchemaValidationJobChanged;
            active_public = active_public or active;
            versioned_public = versioned_public or historical;
        }
        if (!active_public or !versioned_public) return error.SchemaValidationJobChanged;
        if (!binding.purpose.canInstall(ready_cut.transaction_coverage != null))
            return error.ForeignKeyValidationRequired;
        const retiring_dependencies = binding.purpose == .dependent_object_retirement;
        var prepared = try self.prepareSchemaMetadataMode(table_schema, metadata_writes, retiring_dependencies, binding.before_version, null, if (binding.purpose == .foreign_key_source or binding.purpose == .object_rename) candidate else null);
        errdefer prepared.deinit();
        const successor_catalog = (prepared.integrity_catalog orelse return error.IntegrityCatalogChanged).value;
        if (!std.mem.eql(u8, prepared.encoded, candidate.native_after) or !prepared.generated_semantics_match or
            !std.mem.eql(u8, successor_catalog, candidate.catalog_after))
            return error.SchemaValidationJobChanged;
        var rename_region = std.heap.ArenaAllocator.init(self.alloc);
        defer rename_region.deinit();
        const rename_hints: []const @import("../../system_catalog/object_annotations.zig").Rename = if (binding.purpose == .object_rename) blk: {
            const parts = try @import("relational/schema_change/nullability_job.zig").Candidate.parts(candidate.inputs);
            break :blk try record_reader.parseFromSliceLeaky([]const @import("../../system_catalog/object_annotations.zig").Rename, rename_region.allocator(), parts[3], .{});
        } else &.{};
        if (prepared.base_relational_indexes) |base| {
            const head = base.head.encode();
            const successor = prepared.relational_indexes orelse return error.SchemaValidationIndexRewriteRequired;
            if (!std.mem.eql(u8, &job.hash(&head), &binding.physical_catalog) or successor.metadata.retired.len != 0 or
                base.plan.boundIndexes().len != successor.plan.boundIndexes().len) return error.SchemaValidationIndexRewriteRequired;
            // Snapshot fingerprints intentionally include the schema epoch.
            // Physical identity/comparison must agree, not the runtime pin.
            for (base.plan.boundIndexes()) |old| {
                const next = for (successor.plan.boundIndexes()) |entry| {
                    if (std.meta.eql(old.id(), entry.id())) break entry;
                } else return error.SchemaValidationIndexRewriteRequired;
                var expected_name = old.name;
                for (rename_hints) |rename| if (rename.kind == .index and std.mem.eql(u8, old.name, rename.from)) {
                    expected_name = rename.to;
                    break;
                };
                if (!std.mem.eql(u8, expected_name, next.name) or !std.mem.eql(u8, &old.tuple.fingerprint, &next.tuple.fingerprint)) return error.SchemaValidationIndexRewriteRequired;
            }
        } else if (prepared.relational_indexes != null or !std.mem.eql(u8, &job.hash(""), &binding.physical_catalog)) {
            return error.SchemaValidationIndexRewriteRequired;
        }
        prepared.validated_nullability = .{ .binding = binding, .ready_digest = try ready_cut.digest() };
        return prepared;
    }

    /// Only the private, metadata-authenticated child generation installer may
    /// prepare a changed FK catalog. Ordinary schema publication remains
    /// fail-closed until parent owners have durably accepted the successor.
    pub fn prepareSchemaMetadataPublishedChild(
        self: *DBCore,
        table_schema: schema_mod.TableSchema,
        metadata_writes: []const docstore_mod.KVPair,
    ) !PreparedSchemaMetadata {
        return self.prepareSchemaMetadataMode(table_schema, metadata_writes, true, null, null, null);
    }

    pub const ReservedIndexPreparation = struct {
        binding: @import("relational/indexes/owner_job.zig").Binding,
        candidate: *const @import("relational/indexes/candidate.zig").Candidate,
    };

    /// Prepare the reserved physical/integrity generations against the real
    /// candidate schema epoch outside serialized apply. This grants no install
    /// authority: ordinary commit rejects it until a native install participant
    /// can commit the decision, receipt and outbox while retaining the fence.
    pub fn prepareSchemaMetadataReservedIndex(self: *DBCore, table_schema: schema_mod.TableSchema, metadata_writes: []const docstore_mod.KVPair, reserved: ReservedIndexPreparation) !PreparedSchemaMetadata {
        return self.prepareSchemaMetadataMode(table_schema, metadata_writes, false, reserved.binding.physical_reserved.schema_version, reserved, null);
    }

    fn prepareSchemaMetadataMode(
        self: *DBCore,
        table_schema: schema_mod.TableSchema,
        metadata_writes: []const docstore_mod.KVPair,
        published_child: bool,
        expected_version: ?u32,
        reserved_index: ?ReservedIndexPreparation,
        validated_foreign_key: ?*const @import("relational/schema_change/nullability_job.zig").Candidate,
    ) !PreparedSchemaMetadata {
        try relational_index_catalog_mod.Controller.validateExtraMetadata(metadata_writes, &.{});
        const reserved_inputs: ?@import("relational/indexes/inputs.zig").View = if (reserved_index) |reserved|
            try @import("relational/indexes/inputs.zig").decode(reserved.candidate.inputs.bytes)
        else
            null;
        if (reserved_inputs) |inputs| {
            const versioned = try public_schema_mod.versionedSchemaKeyAlloc(self.alloc, table_schema.version);
            defer self.alloc.free(versioned);
            var matched_public_schema = false;
            for (metadata_writes) |write| {
                const active = std.mem.eql(u8, write.key, public_schema_json_key);
                if (active or std.mem.eql(u8, write.key, versioned)) {
                    if (!std.mem.eql(u8, write.value, inputs.after_json)) return error.InvalidPrivateIndexInputs;
                    matched_public_schema = matched_public_schema or active;
                }
            }
            if (!matched_public_schema) return error.InvalidPrivateIndexInputs;
        }
        var prepared = try PreparedSchemaMetadata.init(self.alloc, table_schema, metadata_writes);
        errdefer prepared.deinit();
        prepared.base_schema_view = self.schema_registry.acquire();
        if (expected_version) |expected| {
            const base = prepared.base_schema_view orelse return error.PreparedGenerationChanged;
            if (base.version() != expected) return error.PreparedGenerationChanged;
        }
        prepared.base_relational_indexes = self.relational_indexes.acquire();
        if (reserved_index) |reserved| {
            const binding = reserved.binding;
            if (binding.phase != .reserved or !binding.fence.namespace.eql(self.identity_namespace) or
                table_schema.version != binding.physical_candidate.schema_version) return error.PrivateIndexOwnerJobChanged;
            var txn = try self.store.beginReadTxn();
            defer txn.abort();
            try @import("relational/indexes/owner_job.zig").requireReserved(&txn, binding);
            const candidate = reserved.candidate;
            const inputs_mod = @import("relational/indexes/inputs.zig");
            if (!std.mem.eql(u8, &inputs_mod.digest(candidate.inputs.bytes), &binding.inputs_digest) or
                !std.mem.eql(u8, &inputs_mod.digest(candidate.next.value), &binding.integrity_candidate) or
                !std.mem.eql(u8, &inputs_mod.digest(candidate.reservation.value), &binding.integrity_reserved) or
                !std.mem.eql(u8, &inputs_mod.digest(prepared.encoded), &candidate.next.catalog.schema_digest)) return error.InvalidPrivateIndexInputs;
            // Reservation changes durable allocation, not the active write
            // plan. A warm owner can still pin its predecessor; reopening the
            // store binds that same plan to the burned reservation head.
            if (prepared.base_relational_indexes) |base| {
                if (!base.head.eql(binding.physical_reserved) and
                    !(if (binding.physical_before) |before| base.head.eql(before) else false)) return error.PreparedGenerationChanged;
            } else if (binding.physical_before != null) return error.PreparedGenerationChanged;
            prepared.reserved_index = binding;
            prepared.reserved_public_schema_digest = inputs_mod.digest(reserved_inputs.?.after_json);
        }
        if (prepared.base_schema_view) |view| {
            if (view.version() == table_schema.version) {
                const base_encoded = try schema_mod.serializeSchema(self.alloc, view.tableSchema().*);
                defer self.alloc.free(base_encoded);
                prepared.same_version_layout_matches = std.mem.eql(u8, base_encoded, prepared.encoded);
                // Released distributed owners may have only ASCH v12 locally;
                // their public contract arrives from metadata during startup.
                // Bind additive derivation only when that validator is present.
                const candidate = schema_registry_mod.SchemaView{ .epoch = prepared.epoch.? };
                if (!prepared.same_version_layout_matches and candidate.validator() != null) {
                    if (try schema_mod.matchesExcludedSourceEpoch(self.alloc, view.tableSchema().*, table_schema)) {
                        prepared.same_version_layout_matches = true;
                        // Owner configuration is an idempotent binding to the
                        // stored epoch. Preserve its exact ASCH bytes; never
                        // write the newer lowering under the same version.
                        const preserved = try self.alloc.dupe(u8, base_encoded);
                        self.alloc.free(prepared.encoded);
                        prepared.encoded = preserved;
                    } else prepared.same_version_layout_matches = try schema_mod.schemasEqualForPublicBinding(self.alloc, view.tableSchema().*, table_schema);
                }
                prepared.legacy_public_binding = prepared.same_version_layout_matches and
                    view.tableSchema().decoded_format_version == 12 and view.validator() == null and candidate.validator() != null;
            }
        }
        const next_view = schema_registry_mod.SchemaView{ .epoch = prepared.epoch.? };
        const expressions = @import("../../schema/relational_expression.zig");
        const previous_generated = expressions.generatedFingerprint(if (prepared.base_schema_view) |view| if (view.validator()) |validator| validator.execution.expressions else null else null);
        const next_generated = expressions.generatedFingerprint(if (next_view.validator()) |validator| validator.execution.expressions else null);
        prepared.generated_semantics_match = std.mem.eql(u8, &previous_generated, &next_generated);
        // Same-version publication deliberately preserves the registry's
        // existing immutable epoch. Bind the index plan to that exact epoch,
        // not the candidate which publication will discard. Owner startup and
        // idempotent schema retries both exercise this path.
        const index_view = if (prepared.same_version_layout_matches and !prepared.legacy_public_binding) prepared.base_schema_view.? else next_view;
        var rename_region = std.heap.ArenaAllocator.init(self.alloc);
        defer rename_region.deinit();
        const object_renames: []const @import("../../system_catalog/object_annotations.zig").Rename = if (validated_foreign_key) |candidate| if (candidate.purpose == .object_rename) blk: {
            const parts = try @import("relational/schema_change/nullability_job.zig").Candidate.parts(candidate.inputs);
            break :blk try record_reader.parseFromSliceLeaky([]const @import("../../system_catalog/object_annotations.zig").Rename, rename_region.allocator(), parts[3], .{});
        } else &.{} else &.{};

        prepared.relational_indexes = declarations: {
            if (reserved_index) |reserved| {
                const binding = reserved.binding;
                const inputs = reserved_inputs.?;
                break :declarations try self.relational_indexes.prepareReservedAddition(prepared.base_schema_view.?, index_view, binding.physical_reserved, binding.physical_candidate, inputs.name);
            }
            if (next_view.validator()) |validator| {
                var arena = std.heap.ArenaAllocator.init(self.alloc);
                defer arena.deinit();
                if (try validator.schema.relationalIndexDefinitions(arena.allocator())) |definitions|
                    break :declarations try self.relational_indexes.prepareWithObjectRenames(index_view, definitions, object_renames);
            }
            break :declarations try self.relational_indexes.prepareSchemaChange(index_view);
        };
        prepared.publication = try self.schema_registry.preparePublish(table_schema.version);
        var declaration_arena = std.heap.ArenaAllocator.init(self.alloc);
        defer declaration_arena.deinit();
        const definitions = if (next_view.validator()) |validator|
            try @import("../../schema/relational_declarations.zig").definitionFingerprints(declaration_arena.allocator(), validator.schema, table_schema)
        else
            &.{};
        const previous_integrity = try self.getStoreValue(self.alloc, integrity_catalog_mod.key);
        defer if (previous_integrity) |bytes| self.alloc.free(bytes);
        const checks_digest: [32]u8 = if (next_view.validator()) |validator| checks: {
            if (validator.execution.checks) |checks| break :checks checks.validationFingerprint();
            break :checks @splat(0);
        } else @splat(0);
        // Even an unconstrained relational schema has an authoritative empty
        // catalog. Missing relational integrity metadata is then distinguishable
        // from a genuinely empty definition set on restore/online source paths.
        if (definitions.len != 0 or previous_integrity != null or (self.identity_namespace.table_id != 0 and
            (table_schema.storage_mode == .relational or !std.mem.allEqual(u8, &checks_digest, 0))))
        {
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(prepared.encoded, &digest, .{});
            prepared.integrity_catalog = if (reserved_index) |reserved| blk: {
                const inputs = reserved_inputs.?;
                break :blk try integrity_catalog_mod.prepareIndexPublication(self.alloc, inputs.predecessor, previous_integrity orelse return error.IntegrityCatalogChanged, reserved.candidate.next.value, inputs.name);
            } else if (if (object_renames.len == 0) validated_foreign_key else null) |candidate| blk: {
                // A validity-only successor retains every live and retired
                // generation. Re-derive it from actual predecessor metadata;
                // never substitute caller-provided catalog bytes.
                const source = candidate.foreign_source orelse return error.InvalidSchemaValidationJob;
                const names = try declaration_arena.allocator().alloc([]const u8, source.rules.len);
                for (source.rules, names) |rule, *name| name.* = rule.rule.name;
                break :blk try integrity_catalog_mod.prepareForeignKeyValidation(self.alloc, previous_integrity orelse return error.IntegrityCatalogChanged, try integrity_catalog_mod.incarnationFromTableId(self.identity_namespace.table_id), table_schema.version, digest, definitions, names, checks_digest);
            } else if (object_renames.len != 0) try integrity_catalog_mod.prepareObjectRenames(self.alloc, previous_integrity orelse return error.IntegrityCatalogChanged, try integrity_catalog_mod.incarnationFromTableId(self.identity_namespace.table_id), table_schema.version, digest, definitions, object_renames, checks_digest) else try integrity_catalog_mod.prepareWithChecks(
                self.alloc,
                previous_integrity,
                try integrity_catalog_mod.incarnationFromTableId(self.identity_namespace.table_id),
                table_schema.version,
                digest,
                definitions,
                checks_digest,
            );
            // A metadata preflight is not an owner authorization. Independently
            // reject a new/retired child FK generation at the atomic schema
            // apply boundary until parent-owner acceptance is durably ACKed.
            // Unrelated schema epochs preserve the canonical FK generation.
            if (!published_child and prepared.base_schema_view != null and !prepared.same_version_layout_matches) {
                var prior_catalog: ?integrity_catalog_mod.Catalog = if (previous_integrity) |bytes| try integrity_catalog_mod.decode(self.alloc, bytes) else null;
                defer if (prior_catalog) |*value| value.deinit();
                if (prior_catalog) |prior| {
                    for (prior.bindings) |binding| {
                        if (binding.retired or binding.definition.kind != .foreign_key) continue;
                        const next = prepared.integrity_catalog.?.catalog.findGeneration(binding.generation) orelse return error.ForeignKeyGenerationPublicationRequired;
                        if (next.retired) return error.ForeignKeyGenerationPublicationRequired;
                    }
                }
                for (prepared.integrity_catalog.?.catalog.bindings) |binding| {
                    if (binding.retired or binding.definition.kind != .foreign_key) continue;
                    const prior = if (prior_catalog) |value| value.findGeneration(binding.generation) else null;
                    if (prior == null or prior.?.retired) return error.ForeignKeyGenerationPublicationRequired;
                }
            }
            if (previous_integrity) |previous| {
                var prior = try integrity_catalog_mod.decode(self.alloc, previous);
                defer prior.deinit();
                for (prior.bindings) |binding| {
                    if (binding.retired) continue;
                    const next = prepared.integrity_catalog.?.catalog.findGeneration(binding.generation) orelse return error.IntegrityCatalogChanged;
                    // Retaining a descriptor is necessary for recovery, but
                    // is not proof that cross-table dependents have retired.
                    if (next.retired) {
                        // The private child publication already fenced every
                        // source and activated the retired generation on all
                        // parent owners. Other constraint kinds still need
                        // their ordinary retirement proof.
                        if (published_child and binding.definition.kind == .foreign_key) continue;
                        const proof = (try self.getStoreValue(self.alloc, @import("relational/integrity/retirement.zig").key)) orelse return error.ConstraintRetirementRequired;
                        defer self.alloc.free(proof);
                        const retirement = try @import("relational/integrity/retirement.zig").Progress.decode(proof);
                        if (retirement.phase != .ready or !retirement.includes(binding.generation) or !std.mem.eql(u8, &retirement.target_schema_digest, &digest)) return error.ConstraintRetirementRequired;
                    }
                }
            }
        }
        if (reserved_index) |reserved| {
            var read = try self.store.beginReadTxn();
            defer read.abort();
            if (try @import("relational/indexes/validation.zig").Seal.load(self.alloc, &read, reserved.binding) != null) {
                const inputs = reserved_inputs.?;
                prepared.reserved_activation = try @import("relational/integrity/activation.zig").PreparedIndexPublication.init(self.alloc, &read, reserved.binding, inputs.predecessor, &prepared.integrity_catalog.?, inputs.name);
            }
        }
        return prepared;
    }

    pub fn commitPreparedSchemaMetadata(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        metadata_deletes: []const []const u8,
        reconciled_row_count: ?u64,
    ) !bool {
        return self.commitPreparedSchemaMetadataMode(prepared, metadata_writes, metadata_deletes, reconciled_row_count, false, null, null, null);
    }

    /// Atomic local installation for an independently authorized validation
    /// decision. The DB owner holds apply-exclusive, owns snapshot/replication
    /// admission and authenticates metadata/root/cohort before calling. A
    /// digest is not authority.
    /// Its mandatory participant stages replay/outbox effects in this txn.
    /// The topology fence stays held; this is not distributed publication.
    pub fn commitPreparedSchemaMetadataValidatedNullability(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        decision: [32]u8,
        entry: ?@import("apply_receipts.zig").OrderedApplyReceipt,
        participant: anytype,
    ) !@import("relational/schema_change/nullability_job.zig").Header {
        const job = @import("relational/schema_change/nullability_job.zig");
        if (comptime @TypeOf(participant) == @TypeOf(null)) @compileError("schema installation requires an authoritative replay/outbox participant");
        const binding = (prepared.validated_nullability orelse return error.SchemaValidationJobRequired).binding;
        const ready_digest = prepared.validated_nullability.?.ready_digest;
        if (std.mem.allEqual(u8, &decision, 0) or metadata_writes.len != 2) return error.InvalidSchemaUpdateRequest;
        const versioned = try public_schema_mod.versionedSchemaKeyAlloc(self.alloc, binding.after_version);
        defer self.alloc.free(versioned);
        var active = false;
        var historical = false;
        for (metadata_writes) |write| {
            if (!std.mem.eql(u8, &job.hash(write.value), &binding.after_public)) return error.SchemaValidationJobChanged;
            if (std.mem.eql(u8, write.key, public_schema_json_key) and !active) {
                active = true;
            } else if (std.mem.eql(u8, write.key, versioned) and !historical) {
                historical = true;
            } else return error.SchemaValidationJobChanged;
        }
        if (!active or !historical or !std.mem.eql(u8, &job.hash(prepared.encoded), &binding.after_schema) or
            !std.mem.eql(u8, &job.hash((prepared.integrity_catalog orelse return error.IntegrityCatalogChanged).value), &binding.after_catalog))
            return error.SchemaValidationJobChanged;
        const physical_catalog = if (prepared.relational_indexes) |indexes| job.hash(&indexes.metadata.head.encode()) else job.hash("");
        const InstallState = struct {
            pub const schema_validation_installation = true;
            alloc: Allocator,
            binding: job.Binding,
            ready_digest: [32]u8,
            decision: [32]u8,
            physical_catalog: [32]u8,
            entry: ?@import("apply_receipts.zig").OrderedApplyReceipt,
            participant: @TypeOf(participant),
            record: ?job.Header = null,

            pub fn validateBefore(state: *@This(), txn: anytype) !void {
                const current = try job.requireReady(txn, state.binding);
                if (!std.mem.eql(u8, &try current.digest(), &state.ready_digest)) return error.SchemaValidationJobChanged;
                try state.participant.validateBefore(txn);
            }
            pub fn stage(state: *@This(), txn: anytype, catalog: integrity_catalog_mod.Catalog) !void {
                _ = catalog;
                const installed = try job.stageInstalled(state.alloc, txn, state.binding, state.ready_digest, state.decision, state.physical_catalog, state.entry);
                try state.participant.stage(txn, installed);
                // In the Raft domain this also proves the participant joined
                // the real ordered marker; native clocks remain independent.
                const verified = try job.requireInstalled(state.alloc, txn, state.binding, state.decision);
                if (!std.meta.eql(verified, installed)) return error.SchemaValidationJobChanged;
                state.record = installed;
            }
        };
        var installation: InstallState = .{ .alloc = self.alloc, .binding = binding, .ready_digest = ready_digest, .decision = decision, .physical_catalog = physical_catalog, .entry = entry, .participant = participant };
        _ = try self.commitPreparedSchemaMetadataMode(prepared, metadata_writes, &.{}, null, false, null, &installation, null);
        return installation.record orelse unreachable;
    }

    /// Storage transaction for an independently authorized private index
    /// installation. The DB owner holds apply-exclusive and owns decision/root
    /// authentication, replication admission and payload preparation. Its
    /// participant stages the replay marker/outbox with the installed cut;
    /// runtime objects are published only after the shared writer commits.
    /// A decision digest alone is not authorization to call this operation.
    pub fn commitPreparedSchemaMetadataReservedIndex(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        command: @import("relational/indexes/validation.zig").InstallCommand,
        replay: ?@import("receipt_position.zig").Native,
        participant: anytype,
    ) !@import("relational/indexes/validation.zig").Installed {
        if (command.validation.command.binding.authority != .native) return error.InvalidControlReceiptPosition;
        return self.commitPreparedSchemaMetadataReservedIndexAt(prepared, metadata_writes, command, if (replay) |cut| .{ .native = cut } else null, participant);
    }

    pub fn commitPreparedSchemaMetadataReservedIndexAt(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        command: @import("relational/indexes/validation.zig").InstallCommand,
        replay: ?@import("receipt_position.zig").Position,
        participant: anytype,
    ) !@import("relational/indexes/validation.zig").Installed {
        const verification = @import("relational/indexes/validation.zig");
        const IndexInstallState = struct {
            alloc: Allocator,
            command: verification.InstallCommand,
            replay: ?@import("receipt_position.zig").Position,
            participant: if (@TypeOf(participant) == @TypeOf(null)) void else @TypeOf(participant),
            record: ?verification.Installed = null,

            pub fn validateBefore(state: *@This(), txn: anytype) !void {
                try state.command.validateBefore(state.alloc, txn);
            }
            pub fn stage(state: *@This(), txn: anytype, candidate: integrity_catalog_mod.Catalog) !void {
                const staged = try verification.Installed.stageAt(state.alloc, txn, state.command, candidate, state.replay);
                state.record = staged.record;
                if (comptime @TypeOf(participant) != @TypeOf(null)) try state.participant.stage(txn, staged.record);
            }
        };
        const binding = prepared.reserved_index orelse return error.PrivateIndexJobRequired;
        const activation = prepared.reserved_activation orelse return error.PrivateIndexTargetValidationRequired;
        const public_digest = prepared.reserved_public_schema_digest orelse return error.InvalidPrivateIndexInputs;
        const public_version_key = try public_schema_mod.versionedSchemaKeyAlloc(self.alloc, binding.physical_candidate.schema_version);
        defer self.alloc.free(public_version_key);
        var active_public = false;
        var versioned_public = false;
        for (metadata_writes) |write| {
            const active = std.mem.eql(u8, write.key, public_schema_json_key);
            const versioned = std.mem.eql(u8, write.key, public_version_key);
            if (!active and !versioned) continue;
            if ((active and active_public) or (versioned and versioned_public) or
                !std.mem.eql(u8, &@import("relational/indexes/inputs.zig").digest(write.value), &public_digest)) return error.InvalidPrivateIndexInputs;
            active_public = active_public or active;
            versioned_public = versioned_public or versioned;
        }
        if (!active_public or !versioned_public) return error.InvalidPrivateIndexInputs;
        if (!std.meta.eql(binding, command.validation.command.binding) or
            !std.meta.eql(activation.seal, command.validation)) return error.PrivateIndexOwnerJobChanged;
        var schema_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(prepared.encoded, &schema_digest, .{});
        var activation_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(activation.value, &activation_digest, .{});
        if (!std.mem.eql(u8, &schema_digest, &command.schema_digest) or
            !std.mem.eql(u8, &activation_digest, &command.activation_digest)) return error.InvalidPrivateIndexNativeReceipt;
        var installation: IndexInstallState = .{ .alloc = self.alloc, .command = command, .replay = replay, .participant = if (comptime @TypeOf(participant) == @TypeOf(null)) {} else participant };
        _ = try self.commitPreparedSchemaMetadataMode(prepared, metadata_writes, &.{}, null, false, null, &installation, null);
        return installation.record orelse unreachable;
    }

    /// Commit the metadata-published child schema and lift its exact write
    /// fence in one store transaction. The caller must first fetch the
    /// immutable published decision from the metadata leader and verify its
    /// schema/fence digest against this prepared candidate.
    pub fn commitPreparedSchemaMetadataPublishedChild(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        metadata_deletes: []const []const u8,
        reconciled_row_count: ?u64,
        source_fence: @import("relational/integrity/topology_contract.zig").Fence,
    ) !bool {
        if (source_fence.role != .child_generation_source and source_fence.role != .child_generation_dual) return error.InvalidIntegrityTopologyFence;
        return self.commitPreparedSchemaMetadataMode(prepared, metadata_writes, metadata_deletes, reconciled_row_count, false, source_fence, null, null);
    }

    /// Rehydrate an exact durable schema without inventing a mutation (or an HA
    /// outbox entry). A false result requires the ordinary authorized write path.
    pub fn rehydratePreparedSchemaMetadata(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
    ) !bool {
        _ = self.commitPreparedSchemaMetadataMode(prepared, metadata_writes, &.{}, null, true, null, null, null) catch |err| switch (err) {
            error.SchemaMetadataChanged => return false,
            else => return err,
        };
        return true;
    }

    fn commitPreparedSchemaMetadataMode(
        self: *DBCore,
        prepared: *PreparedSchemaMetadata,
        metadata_writes: []const docstore_mod.KVPair,
        metadata_deletes: []const []const u8,
        reconciled_row_count: ?u64,
        rehydrate_only: bool,
        child_fence: ?@import("relational/integrity/topology_contract.zig").Fence,
        installation: anytype,
        policy_amendment: ?PolicyCatalogAmendment,
    ) !bool {
        // A reserved candidate is not ordinary DDL authority, even if its
        // fence disappears between preparation and commit.
        const validation_installation = comptime isSchemaValidationInstallation(@TypeOf(installation));
        if (comptime validation_installation) {
            if (prepared.validated_nullability == null or prepared.reserved_index != null or child_fence != null or rehydrate_only)
                return error.SchemaValidationPublicationRequired;
        } else {
            if (prepared.validated_nullability != null) return error.SchemaValidationPublicationRequired;
            if (comptime @TypeOf(installation) == @TypeOf(null)) {
                if (prepared.reserved_index != null) return error.PrivateIndexPublicationRequired;
            } else if (prepared.reserved_index == null or child_fence != null or rehydrate_only) return error.PrivateIndexPublicationRequired;
        }
        if (prepared.combined_writes.len != metadata_writes.len + 1)
            return error.InvalidSchemaUpdateRequest;
        try relational_index_catalog_mod.Controller.validateExtraMetadata(metadata_writes, metadata_deletes);
        if (!prepared.publication.?.isCurrent()) return error.PreparedGenerationChanged;
        if (!self.relational_indexes.isCurrent(prepared.base_relational_indexes)) return error.PreparedGenerationChanged;
        if (prepared.base_schema_view) |view| {
            if (!self.schema_registry.isCurrent(view)) return error.PreparedGenerationChanged;
        } else if (self.schema != null) {
            return error.PreparedGenerationChanged;
        }
        const table_schema = prepared.schema().*;
        const same_active_epoch = if (self.schema) |current|
            current.version == table_schema.version and prepared.same_version_layout_matches
        else
            false;
        if (self.schema) |current| {
            if (table_schema.version < current.version) return error.SchemaVersionRegression;
            if (current.version == table_schema.version and !same_active_epoch)
                return error.InvalidSchemaUpdateRequest;
        }
        // Check under the apply fence, not during compilation: writes may
        // arrive between preparation and publication. The durable presence
        // bit follows transactional range cardinality without scanning rows.
        if (!prepared.generated_semantics_match and
            (self.table_catalog.row_count != 0 or (reconciled_row_count orelse 0) != 0))
            return error.GeneratedColumnRewriteRequired;
        // An explicit schema-NONE lease pins absence for document tables too.
        // A first schema cannot replace that captured cut before resolution.
        if (self.schema == null) {
            var manager = try self.initTxnManager();
            defer manager.deinit();
            if (try manager.hasSchemaLeases()) return error.SchemaInUse;
        }
        // An outstanding durable intent cannot be reinterpreted under a new
        // index generation. Ordinary request pins may retry, but transaction
        // leases must finish before an indexed table changes its schema.
        const check_constraints = (if (prepared.base_schema_view) |view| if (view.validator()) |validator| validator.execution.checks != null else false else false) or
            (if (prepared.epoch.?.validator) |validator| validator.execution.checks != null else false);
        if (!same_active_epoch and (prepared.base_relational_indexes != null or prepared.relational_indexes != null or check_constraints or prepared.integrity_catalog != null)) {
            var manager = try self.initTxnManager();
            defer manager.deinit();
            if (try manager.hasSchemaLeases()) return error.SchemaInUse;
        }
        try self.validateImmutablePublicSchemaMetadata(
            table_schema.version,
            same_active_epoch,
            prepared.legacy_public_binding,
            metadata_writes,
            metadata_deletes,
        );
        var next_catalog = self.table_catalog;
        next_catalog.mode_initialized = true;
        next_catalog.storage_mode = table_schema.storage_mode;
        next_catalog.active_schema_version = table_schema.version;
        if (policy_amendment) |amendment| {
            if (comptime @TypeOf(installation) != @TypeOf(null)) return error.InvalidSchemaUpdateRequest;
            if (rehydrate_only or child_fence != null) return error.InvalidSchemaUpdateRequest;
            try amendment.apply(self, prepared, &next_catalog);
        }
        // This transaction publishes the current runtime schema encoding and
        // its capability requirement together, including same-epoch retries.
        next_catalog.schema_format_version = schema_mod.storage_format_version;
        if (reconciled_row_count) |row_count| next_catalog.row_count = @intFromBool(row_count != 0);
        next_catalog.reconciled = true;
        const same_index_catalog = if (prepared.relational_indexes) |indexes|
            if (indexes.metadata.expected) |expected| expected.eql(indexes.metadata.head) else false
        else
            true;
        if (!validation_installation and (!same_active_epoch or !same_index_catalog))
            next_catalog.index_state = if (self.indexCount() == 0) .none else .pending;
        const previous_catalog_data = try self.table_catalog.encodeDurable();
        const candidate_catalog_data = try next_catalog.encodeDurable();
        if (!std.mem.eql(u8, previous_catalog_data.slice(), candidate_catalog_data.slice()))
            next_catalog.generation +|= 1;
        const catalog_data = try next_catalog.encodeDurable();
        @memcpy(prepared.combined_writes[0..metadata_writes.len], metadata_writes);
        prepared.combined_writes[metadata_writes.len] = .{ .key = table_catalog_mod.key, .value = catalog_data.slice() };
        const Participants = struct {
            core: *DBCore,
            prepared: *PreparedSchemaMetadata,
            row_count: u64,
            namespace: doc_identity.Namespace,
            child_fence: ?@import("relational/integrity/topology_contract.zig").Fence,
            installation: if (@TypeOf(installation) == @TypeOf(null)) void else @TypeOf(installation),

            pub fn validateBefore(participants: @This(), txn: anytype) !void {
                try participants.validateGuards(txn);
                if (comptime @TypeOf(installation) != @TypeOf(null)) {
                    try participants.installation.validateBefore(txn);
                    if (comptime !validation_installation) try participants.prepared.reserved_activation.?.validateBefore(txn);
                }
            }

            fn validateGuards(participants: @This(), txn: anytype) !void {
                // A retained source uses the immutable layouts/validator set
                // captured at admission. Schema changes must wait for its
                // terminal receipt; exact rehydration uses stageChanges and
                // remains possible after restart without reopening DDL.
                var source_namespace: [24]u8 = undefined;
                doc_identity.encodeNamespace(&source_namespace, participants.namespace);
                try @import("../source_pin_state.zig").requireNoPrepared(txn, source_namespace);
                if (try @import("../retained_effects.zig").load(txn)) |retention| {
                    if (retention.active() and std.mem.eql(u8, &retention.namespace, &source_namespace))
                        return error.IntegrityTopologyBusy;
                }
                const topology = @import("relational/integrity/topology.zig");
                if (comptime @TypeOf(installation) != @TypeOf(null)) {
                    var manager = try participants.core.initTxnManager();
                    defer manager.deinit();
                    const expected = if (comptime validation_installation) participants.prepared.validated_nullability.?.binding.fence else participants.prepared.reserved_index.?.fence;
                    try topology.requireDrained(txn, &manager, expected);
                } else if (participants.child_fence) |expected| {
                    var manager = try participants.core.initTxnManager();
                    defer manager.deinit();
                    try topology.requireDrained(txn, &manager, expected);
                    try @import("relational/integrity/generation_admission.zig").requireDualInstallReady(txn, expected);
                    if (expected.role == .child_generation_dual)
                        try @import("relational/integrity/generation_admission.zig").requireDualCatalogMatch(
                            participants.core.alloc,
                            txn,
                            expected.namespace.table_id,
                            (participants.prepared.integrity_catalog orelse return error.IntegrityCatalogChanged).catalog,
                        );
                } else try topology.requireUnfenced(txn);
                try @import("online_integrity_shadow.zig").requireCatalogMutable(txn);
            }

            pub fn stage(participants: @This(), txn: anytype) !void {
                // Check both cuts: metadata extras must neither erase a
                // predecessor guard nor install a new guard behind admission.
                // validateBefore was also called before *any* schema writes.
                try participants.validateGuards(txn);
                try participants.stageChanges(txn);
                if (participants.prepared.native_child_control) |command| {
                    const fence = participants.child_fence orelse return error.InvalidControlReceiptPosition;
                    if (!command.fence.eql(fence) or command.action != .install_child_schema) return error.InvalidControlReceiptPosition;
                    const digest = participants.prepared.native_child_digest orelse return error.InvalidControlReceiptPosition;
                    const stamp = try @import("native_topology_receipt.zig").stageWithDigest(txn, command, digest, null);
                    try @import("relational/integrity/generation_admission.zig").AppliedReceipt.stageNative(txn, @import("relational/integrity/generation_admission.zig").source_install_receipt_key, stamp.receipt);
                }
                if (comptime @TypeOf(installation) != @TypeOf(null))
                    try participants.installation.stage(txn, participants.prepared.integrity_catalog.?.catalog);
                if (participants.child_fence) |expected| {
                    if (expected.role == .child_generation_dual)
                        try txn.delete(@import("relational/integrity/generation_admission.zig").dual_acknowledged_fence_key);
                    try @import("relational/integrity/topology.zig").stageRelease(txn, expected);
                }
            }

            pub fn stageChanges(participants: @This(), txn: anytype) !void {
                if (participants.prepared.relational_indexes) |*indexes| _ = try indexes.metadata.stage(txn);
                if (participants.prepared.integrity_catalog) |*catalog| {
                    const retirement_mod = @import("relational/integrity/retirement.zig");
                    var temporary_retirement = false;
                    // Reopening the exact durable catalog is not DDL. Keep
                    // the retirement proof intact so its worker can resume;
                    // only a changed catalog may consume a ready target proof.
                    // catalog.stage below still verifies the exact CAS base.
                    if (catalog.changed) if (try retirement_mod.current(txn)) |retirement| {
                        if (retirement.phase != .ready or !std.mem.eql(u8, &retirement.target_schema_digest, &catalog.catalog.schema_digest)) return error.ConstraintRetirementInProgress;
                        for (retirement.generations) |generation| {
                            const binding = catalog.catalog.findGeneration(generation) orelse return error.IntegrityCatalogChanged;
                            if (!binding.retired) return error.ConstraintRetirementRequired;
                        }
                        if (participants.core.table_catalog.sql_persistence) |descriptor| if (descriptor.kind == .temporary) {
                            if (participants.prepared.reserved_index != null or participants.prepared.validated_nullability != null or
                                participants.child_fence != null) return error.ConstraintRetirementInProgress;
                            // The proof borrows the retirement record. Rebind
                            // before consuming it, in the same catalog CAS.
                            try @import("relational/integrity/activation.zig").stageTemporaryRetirement(
                                participants.prepared.alloc,
                                txn,
                                catalog.expected orelse return error.IntegrityCatalogChanged,
                                catalog.catalog,
                                retirement,
                            );
                            temporary_retirement = true;
                        };
                        // Consume only inside the atomic schema/catalog/outbox
                        // transaction. Failed publication leaves admission shut.
                        try txn.delete(retirement_mod.key);
                    };
                    if (try doc_identity.loadNamespaceTxn(txn)) |stored| {
                        if (!stored.eql(participants.namespace)) return error.IdentityNamespaceMismatch;
                    } else {
                        try doc_identity.writeNamespaceTxn(txn, participants.namespace);
                    }
                    try catalog.stage(txn);
                    if (temporary_retirement) return;
                    if (participants.prepared.reserved_index != null) {
                        const activation = if (participants.prepared.reserved_activation) |*value| value else return error.PrivateIndexTargetValidationRequired;
                        try activation.stage(txn);
                    } else if (comptime validation_installation) {
                        const binding = participants.prepared.validated_nullability.?.binding;
                        if (binding.purpose == .foreign_key_source)
                            try @import("relational/integrity/activation.zig").stageValidatedForeignKey(participants.prepared.alloc, txn, catalog.catalog, binding)
                        else if (binding.purpose == .dependent_object_retirement)
                            try @import("relational/integrity/activation.zig").stageDependencyRetirement(participants.prepared.alloc, txn, catalog.expected orelse return error.IntegrityCatalogChanged, catalog.catalog, binding)
                        else
                            try @import("relational/integrity/activation.zig").stageSchema(participants.prepared.alloc, txn, catalog.catalog, participants.row_count);
                    } else try @import("relational/integrity/activation.zig").stageSchema(participants.prepared.alloc, txn, catalog.catalog, participants.row_count);
                }
            }
        };
        const participants = Participants{ .core = self, .prepared = prepared, .row_count = next_catalog.row_count, .namespace = self.identity_namespace, .child_fence = child_fence, .installation = if (comptime @TypeOf(installation) == @TypeOf(null)) {} else installation };
        const unchanged = if (comptime @TypeOf(installation) != @TypeOf(null)) false else same_active_epoch and try schema_mod.encodedSchemaMetadataUnchanged(
            self.store,
            self.alloc,
            table_schema.version,
            prepared.encoded,
            prepared.combined_writes,
            metadata_deletes,
            participants,
        );
        if (rehydrate_only and !unchanged) return error.SchemaMetadataChanged;
        // The current resident epoch and index snapshot were fenced above and
        // already describe these exact bytes. Keep their identities stable so
        // reopening/configuring an owner does not invalidate prepared writes.
        if (unchanged and !prepared.legacy_public_binding) {
            if (child_fence) |expected| {
                var replay = try self.store.beginReadTxn();
                defer replay.abort();
                const topology = @import("relational/integrity/topology.zig");
                const completed = (try topology.completed(&replay)) orelse return error.IntegrityTopologyFenceMissing;
                if (!completed.eql(expected)) return error.IntegrityTopologyChanged;
            }
            return false;
        }
        const changed = try schema_mod.saveEncodedSchemaWithMetadataAndStage(
            self.store,
            self.alloc,
            table_schema.version,
            prepared.encoded,
            prepared.combined_writes,
            metadata_deletes,
            participants,
        );
        const next_schema = prepared.resident_schema orelse unreachable;
        if ((!changed and !prepared.legacy_public_binding) or self.schema == null) {
            if (self.schema == null) {
                self.schema = next_schema;
                prepared.resident_schema = null;
            } else {
                schema_mod.freeSchema(self.alloc, next_schema);
                prepared.resident_schema = null;
            }
        } else {
            if (self.schema) |existing| schema_mod.freeSchema(self.alloc, existing);
            self.schema = next_schema;
            prepared.resident_schema = null;
        }
        const next_epoch = prepared.epoch orelse unreachable;
        prepared.epoch = null;
        if (prepared.legacy_public_binding)
            prepared.publication.?.publishLegacyBinding(next_epoch)
        else
            prepared.publication.?.publish(next_epoch);
        prepared.publication = null;
        if (prepared.relational_indexes) |*indexes| self.relational_indexes.publishCommitted(indexes);
        self.table_catalog = next_catalog;
        return changed;
    }

    fn validateImmutablePublicSchemaMetadata(
        self: *DBCore,
        version: u32,
        same_active_epoch: bool,
        legacy_public_binding: bool,
        metadata_writes: []const docstore_mod.KVPair,
        metadata_deletes: []const []const u8,
    ) !void {
        const versioned_key = try public_schema_mod.versionedSchemaKeyAlloc(self.alloc, version);
        defer self.alloc.free(versioned_key);

        var incoming_active: ?[]const u8 = null;
        var incoming_versioned: ?[]const u8 = null;
        for (metadata_writes) |write| {
            if (std.mem.eql(u8, write.key, public_schema_json_key)) incoming_active = write.value;
            if (std.mem.eql(u8, write.key, versioned_key)) incoming_versioned = write.value;
        }
        var deletes_active = false;
        var deletes_versioned = false;
        for (metadata_deletes) |key| {
            deletes_active = deletes_active or std.mem.eql(u8, key, public_schema_json_key);
            deletes_versioned = deletes_versioned or std.mem.eql(u8, key, versioned_key);
        }

        const existing_versioned = self.store.get(self.alloc, versioned_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (existing_versioned) |value| self.alloc.free(value);
        if (existing_versioned) |existing| {
            if (deletes_versioned) return error.ImmutableSchemaVersionConflict;
            if (incoming_versioned) |incoming| {
                if (!std.mem.eql(u8, existing, incoming)) return error.ImmutableSchemaVersionConflict;
            }
        }

        if (!same_active_epoch) return;
        const existing_active = self.store.get(self.alloc, public_schema_json_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (existing_active) |value| self.alloc.free(value);
        if (incoming_active) |incoming| {
            if (existing_active) |existing| {
                if (!std.mem.eql(u8, existing, incoming)) return error.ImmutableSchemaVersionConflict;
            } else if (!legacy_public_binding) return error.ImmutableSchemaVersionConflict;
        }
        if (deletes_active and existing_active != null) return error.ImmutableSchemaVersionConflict;
        // A legacy database may lack the versioned copy. Backfill it only from
        // the identical active validator; otherwise adding one would mutate
        // the meaning of an already-published epoch.
        if (incoming_versioned) |incoming| if (existing_versioned == null) {
            const existing = existing_active orelse if (legacy_public_binding)
                incoming_active orelse return error.ImmutableSchemaVersionConflict
            else
                return error.ImmutableSchemaVersionConflict;
            if (!std.mem.eql(u8, existing, incoming)) return error.ImmutableSchemaVersionConflict;
        };
    }

    pub fn acquireSchemaView(self: *DBCore) ?schema_registry_mod.SchemaView {
        return self.schema_registry.acquire();
    }

    pub fn schemaNamespaceGeneration(self: *DBCore) u64 {
        return self.schema_registry.namespace_generation.load(.acquire);
    }

    pub fn isSchemaViewCurrent(self: *const DBCore, view: schema_registry_mod.SchemaView) bool {
        return self.schema_registry.isCurrent(view);
    }

    pub fn acquireSchemaVersionView(self: *DBCore, version: u32) !?schema_registry_mod.SchemaView {
        if (self.schema_registry.acquireVersion(version)) |view| return view;
        self.schema_registry.lockHistoricalFault(version);
        defer self.schema_registry.unlockHistoricalFault(version);
        // Another reader may have completed the immutable fault while this
        // fiber waited. Recheck before touching durable metadata.
        if (self.schema_registry.acquireVersion(version)) |view| return view;
        const historical = try schema_mod.loadSchemaVersion(self.store, self.alloc, version) orelse return null;
        var historical_owned = true;
        errdefer if (historical_owned) schema_mod.freeSchema(self.alloc, historical);
        // Historical epochs are read-only decode layouts. Validators belong to
        // active write epochs; compiling one here adds a second metadata read
        // and substantial cold-read CPU without participating in validation.
        const epoch = try schema_registry_mod.Epoch.createOwned(self.alloc, historical);
        historical_owned = false;
        errdefer epoch.release();
        return try self.schema_registry.installHistorical(epoch);
    }

    pub fn refreshSchemaIndexes(self: *DBCore) !void {
        try self.index_manager.refreshEmptyTextIndexSchemas(self.store);
    }

    /// Durable transaction pins may outlive the active epoch. Compile a
    /// request-owned validator for this uncommon path; ordinary historical
    /// reads continue to cache only layouts. Charge compilation to the request.
    pub fn acquireSchemaVersionWriteView(self: *DBCore, alloc: Allocator, version: u32) !schema_registry_mod.SchemaView {
        if (self.acquireSchemaView()) |view| {
            if (view.version() == version) return view;
            var old = view;
            old.release();
        }
        return try loadTransactionSchemaVersionView(alloc, self.store, version);
    }

    pub fn transactionSchemaBinding(self: *DBCore, alloc: Allocator, txn_id: transactions_mod.TxnId) !?transactions_mod.SchemaBinding {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.loadSchemaBinding(alloc, txn_id);
    }

    pub fn persistCatalogIndexState(self: *DBCore, state: table_catalog_mod.IndexState) !void {
        if (self.table_catalog.index_state == state) return;
        var next = self.table_catalog;
        next.index_state = state;
        next.generation +|= 1;
        const encoded = try next.encodeDurable();
        try self.store.putBatch(&.{.{ .key = table_catalog_mod.key, .value = encoded.slice() }}, &.{});
        self.table_catalog = next;
    }

    /// Replace the in-memory schema from already-restored durable metadata.
    /// Portable restore writes the logical store directly, so it must refresh
    /// this ownership boundary before any key encoding or index rebuild runs.
    pub fn reloadSchemaFromStore(self: *DBCore) !void {
        const next_schema = try schema_mod.loadSchema(self.store, self.alloc);
        errdefer if (next_schema) |schema| schema_mod.freeSchema(self.alloc, schema);
        const next_catalog = try loadTableCatalogForSchema(self.alloc, self.store, next_schema);
        try self.replaceSchemaOwned(next_schema);
        self.table_catalog = next_catalog;
    }

    pub fn replaceSchemaOwned(self: *DBCore, next_schema: ?schema_mod.TableSchema) !void {
        var public_json: ?[]u8 = null;
        defer if (public_json) |json| self.alloc.free(json);
        if (next_schema != null) {
            public_json = self.store.get(self.alloc, public_schema_json_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
        }
        const next_epoch = if (next_schema) |schema| try self.prepareSchemaEpoch(schema, public_json) else null;
        var epoch_owned = next_epoch != null;
        errdefer if (epoch_owned) next_epoch.?.release();
        var replacement = try self.schema_registry.prepareReplaceAll(next_epoch);
        epoch_owned = false;
        defer replacement.deinit();
        var indexes = try relational_index_catalog_mod.Controller.loadSnapshot(self.alloc, self.store, if (next_epoch) |epoch| .{ .epoch = epoch } else null);
        defer if (indexes) |*snapshot| snapshot.deinit();
        self.replaceSchemaOwnedPrepared(next_schema, &replacement, &indexes);
    }

    pub fn prepareSchemaRegistryReplacement(
        self: *DBCore,
        next_epoch: ?*schema_registry_mod.Epoch,
    ) !schema_registry_mod.Registry.PreparedReplacement {
        return try self.schema_registry.prepareReplaceAll(next_epoch);
    }

    /// Allocate and compile every immutable epoch resource before a durable
    /// schema or generation publication. The returned epoch owns its schema
    /// clone and validator; callers either publish it or release it.
    pub fn prepareSchemaEpoch(
        self: *DBCore,
        schema: schema_mod.TableSchema,
        public_json: ?[]const u8,
    ) !*schema_registry_mod.Epoch {
        var epoch_validator = if (public_json) |json|
            try public_schema_mod.CompiledTableValidator.init(self.alloc, json)
        else
            null;
        var validator_owned = epoch_validator != null;
        errdefer if (validator_owned) epoch_validator.?.deinit(self.alloc);
        const encoded = try schema_mod.serializeSchema(self.alloc, schema);
        defer self.alloc.free(encoded);
        var cloned = try schema_mod.deserializeSchema(self.alloc, encoded);
        cloned.decoded_format_version = schema.decoded_format_version;
        var cloned_owned = true;
        errdefer if (cloned_owned) schema_mod.freeSchema(self.alloc, cloned);
        const epoch = try schema_registry_mod.Epoch.createOwnedValidated(self.alloc, cloned, epoch_validator);
        cloned_owned = false;
        validator_owned = false;
        errdefer epoch.release();
        return epoch;
    }

    /// Apply a schema and preallocated epoch while an external publication
    /// fence is active. This path cannot allocate, read the store, or fail.
    pub fn replaceSchemaOwnedPrepared(
        self: *DBCore,
        next_schema: ?schema_mod.TableSchema,
        replacement: *schema_registry_mod.Registry.PreparedReplacement,
        indexes: *?relational_index_catalog_mod.WriteSnapshot,
    ) void {
        std.debug.assert((next_schema == null) == (replacement.current == null));
        if (next_schema) |schema| std.debug.assert(replacement.current.?.schema.version == schema.version);
        if (indexes.*) |snapshot| std.debug.assert(snapshot.plan.schemaView().epoch == replacement.current.?);
        if (self.schema) |existing| schema_mod.freeSchema(self.alloc, existing);
        self.schema = next_schema;
        self.schema_registry.replaceAllPrepared(replacement);
        self.relational_indexes.replacePrepared(indexes);
    }

    pub fn saveSchemaCloneTo(self: *DBCore, dest_store: *docstore_mod.DocStore) !void {
        try schema_mod.copySchemas(self.store, dest_store, self.alloc);
    }

    pub fn pruneSplitRangeFromPrimaryIndexes(
        self: *DBCore,
        split_key: []const u8,
        original_range_end: []const u8,
    ) !void {
        try self.index_manager.pruneTextSplitRange(split_key);
        try self.index_manager.pruneDenseSplitRange(self.store, split_key);
        try self.index_manager.pruneSparseSplitRange(split_key, original_range_end);
        try self.index_manager.fenceGraphSplitRange(split_key, original_range_end);
    }

    pub fn splitRightStoreToDir(_: *DBCore, _: []const u8, _: []const u8) !bool {
        return false;
    }

    pub fn rewriteLeftStoreInPlace(_: *DBCore, _: []const u8) !bool {
        return false;
    }

    pub fn collectSplitIndexHandoffs(
        self: *DBCore,
        dest_indexes: *index_manager_mod.IndexManager,
        dest_store: *docstore_mod.DocStore,
        split_doc_frontier: []const []const u8,
        byte_range: types.ByteRange,
        collect_skip_doc_keys: bool,
    ) !SplitIndexHandoffs {
        return .{
            .dense = try dest_indexes.handoffDenseFrom(
                self.index_manager,
                dest_store,
                byte_range.start,
                collect_skip_doc_keys,
            ),
            .text = try dest_indexes.handoffRightOnlyTextSegmentsFrom(
                self.index_manager,
                byte_range.start,
                collect_skip_doc_keys,
            ),
            .sparse = if (split_doc_frontier.len > 0)
                try dest_indexes.handoffSparseFromPreparedDocIds(
                    self.index_manager,
                    split_doc_frontier,
                    byte_range.start,
                    byte_range.end,
                    collect_skip_doc_keys,
                )
            else
                try dest_indexes.handoffSparseFrom(
                    self.index_manager,
                    byte_range.start,
                    byte_range.end,
                    collect_skip_doc_keys,
                ),
        };
    }

    pub fn graphGetEdges(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        key: []const u8,
        edge_type: []const u8,
        direction: graph_mod.EdgeDirection,
    ) ![]graph_mod.Edge {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        return try entry.index.getEdges(alloc, key, edge_type, direction);
    }

    pub fn graphTraverseEdges(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        start_key: []const u8,
        rules: traversal_mod.TraversalRules,
    ) ![]traversal_mod.TraversalResult {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        // The direct storage entry point reads exactly one shard-local index,
        // and entity-sourced cross-table edges are document-owned rows in
        // this same index (zig/AUTOSCHEMA.md): expanding THROUGH a
        // cross-table node here is a same-snapshot, same-index read, so an
        // embedded (Lite) or single-shard caller walks doc -> entity ->
        // entity topology in one traversal instead of stopping at the first
        // resolved endpoint. Distributed/server query executors do NOT go
        // through this entry point and keep their own routing semantics.
        var effective = rules;
        effective.expand_cross_table_local = true;
        return try traversal_mod.traverse(alloc, &entry.index, start_key, effective);
    }

    pub fn graphFindShortestPath(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        source: []const u8,
        target: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        weight_mode: paths_mod.PathWeightMode,
        max_depth: u32,
        min_weight: ?f64,
        max_weight: ?f64,
        node_admission: ?NodeAdmission,
        work_budget: ?*graph_pattern_mod.WorkBudget,
        owning_table: []const u8,
    ) !?paths_mod.Path {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        return try paths_mod.findShortestPath(alloc, &entry.index, source, target, .{
            .weight_mode = weight_mode,
            .edge_types = edge_types,
            .direction = direction,
            .max_depth = max_depth,
            .min_weight = min_weight,
            .max_weight = max_weight,
            .node_admission = node_admission,
            .work_budget = work_budget,
            .max_intermediate_states = if (work_budget) |budget| budget.max_intermediate_states else graph_pattern_mod.default_max_intermediate_states,
            .owning_table = owning_table,
            // Same single-index justification as graphTraverseEdges above.
            .expand_cross_table_local = true,
        });
    }

    pub fn graphFindKShortestPaths(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        source: []const u8,
        target: []const u8,
        k: u32,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        weight_mode: paths_mod.PathWeightMode,
        max_depth: u32,
        min_weight: ?f64,
        max_weight: ?f64,
        node_admission: ?NodeAdmission,
        work_budget: ?*graph_pattern_mod.WorkBudget,
        owning_table: []const u8,
    ) ![]paths_mod.Path {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        return try paths_mod.findKShortestPaths(alloc, &entry.index, source, target, k, .{
            .weight_mode = weight_mode,
            .edge_types = edge_types,
            .direction = direction,
            .max_depth = max_depth,
            .min_weight = min_weight,
            .max_weight = max_weight,
            .node_admission = node_admission,
            .work_budget = work_budget,
            .max_intermediate_states = if (work_budget) |budget| budget.max_intermediate_states else graph_pattern_mod.default_max_intermediate_states,
            .owning_table = owning_table,
            // Same single-index justification as graphTraverseEdges above.
            .expand_cross_table_local = true,
        });
    }

    pub fn graphMatchPattern(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        start_keys: []const []const u8,
        pattern: []const graph_pattern_mod.PatternStep,
        opts: graph_pattern_mod.MatchOptions,
    ) ![]graph_pattern_mod.PatternMatch {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        // Same single-index justification as graphTraverseEdges above: the
        // local edge reader serves a cross-table tagged node by bare key.
        var effective = opts;
        effective.expand_cross_table_local = true;
        return try graph_pattern_mod.matchPattern(alloc, &entry.index, start_keys, pattern, effective);
    }

    pub fn graphMatchConjunctivePattern(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        start_keys: []const []const u8,
        pattern: graph_pattern_mod.ConjunctivePattern,
        opts: graph_pattern_mod.MatchOptions,
    ) ![]graph_pattern_mod.PatternMatch {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        // Same single-index justification as graphTraverseEdges above.
        var effective = opts;
        effective.expand_cross_table_local = true;
        return try graph_pattern_mod.matchConjunctivePattern(alloc, &entry.index, start_keys, pattern, effective);
    }

    pub fn graphAggregateConjunctivePattern(
        self: *DBCore,
        alloc: Allocator,
        index_name: []const u8,
        start_keys: []const []const u8,
        pattern: graph_pattern_mod.ConjunctivePattern,
        specs: []const graph_pattern_mod.CountAggregateSpec,
        opts: graph_pattern_mod.MatchOptions,
    ) ![]graph_pattern_mod.CountAggregateResult {
        const entry = self.index_manager.graphIndex(index_name) orelse return error.IndexNotFound;
        // Same single-index justification as graphTraverseEdges above.
        var effective = opts;
        effective.expand_cross_table_local = true;
        return try graph_pattern_mod.aggregateConjunctivePattern(alloc, &entry.index, start_keys, pattern, specs, effective);
    }

    pub fn documentRangeLowerAlloc(self: *DBCore, raw_key: []const u8) ![]u8 {
        return try internal_keys.documentRangeLowerAlloc(self.alloc, raw_key);
    }

    pub fn documentRangeEndAlloc(self: *DBCore, end: []const u8) !?[]u8 {
        return try internal_keys.documentRangeEndAlloc(self.alloc, end);
    }

    pub fn documentRangeUpperAlloc(self: *DBCore, raw_key: []const u8) !?[]u8 {
        return try internal_keys.documentRangeUpperAlloc(self.alloc, raw_key);
    }

    pub fn validateKeyOwnership(self: *DBCore, key: []const u8) !void {
        self.shard_manager.validateKeyOwnership(key) catch |err| switch (err) {
            error.KeyOutOfRange => {
                const split_state = self.shard_manager.getSplitState() orelse return error.KeyOutOfRange;
                if (split_state.phase == .splitting) {
                    const original_range = docstore_mod.ByteRange{
                        .start = self.shard_manager.getByteRange().start,
                        .end = split_state.original_range_end,
                    };
                    if (original_range.contains(key)) return;
                }
                return error.KeyOutOfRange;
            },
            error.SplitInProgress => return error.SplitInProgress,
        };
    }

    pub fn validateBatchRangeOwnership(self: *DBCore, req: types.BatchRequest) !void {
        for (req.writes) |write| {
            try self.validateKeyOwnership(write.key);
        }
        for (req.deletes) |key| {
            try self.validateKeyOwnership(key);
        }
        for (req.graph_writes) |write| {
            // A relationship is stored with its producing document. Logical
            // endpoints may belong to any range in the graph index's table.
            try self.validateKeyOwnership(if (write.owner_document.len > 0) write.owner_document else if (write.owner.len > 0) write.owner else write.source);
        }
        for (req.graph_deletes) |delete| {
            try self.validateKeyOwnership(if (delete.owner_document.len > 0) delete.owner_document else if (delete.owner.len > 0) delete.owner else delete.source);
        }
        for (req.predicates) |predicate| {
            try self.validateKeyOwnership(predicate.key);
        }
    }

    pub fn initTxnManager(self: *DBCore) !transactions_mod.TxnManager {
        return try transactions_mod.TxnManager.init(self.alloc, self.store);
    }

    pub fn beginTransactionWithParticipants(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        timestamp_ns: u64,
        participants: []const []const u8,
    ) !transactions_mod.TxnId {
        return try self.beginTransactionWithParticipantsCreatedAt(txn_id, timestamp_ns, timestamp_ns, participants);
    }

    pub fn beginTransactionWithParticipantsCreatedAt(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        timestamp_ns: u64,
        created_at_ns: u64,
        participants: []const []const u8,
    ) !transactions_mod.TxnId {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.initTransactionWithParticipantsCreatedAt(txn_id, timestamp_ns, created_at_ns, participants);
        return txn_id;
    }

    pub fn beginTransactionWithParticipantsCreatedAtAndRole(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        timestamp_ns: u64,
        created_at_ns: u64,
        participants: []const []const u8,
        coordinator: bool,
    ) !transactions_mod.TxnId {
        return try self.beginTransactionWithParticipantsCreatedAtRoleAndRetention(
            txn_id,
            timestamp_ns,
            created_at_ns,
            participants,
            coordinator,
            false,
        );
    }

    pub fn beginTransactionWithParticipantsCreatedAtRoleAndRetention(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        timestamp_ns: u64,
        created_at_ns: u64,
        participants: []const []const u8,
        coordinator: bool,
        retain_terminal: bool,
    ) !transactions_mod.TxnId {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.initTransactionWithParticipantsCreatedAtRoleAndRetention(
            txn_id,
            timestamp_ns,
            created_at_ns,
            participants,
            coordinator,
            retain_terminal,
        );
        return txn_id;
    }

    pub fn beginTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        timestamp_ns: u64,
        created_at_ns: u64,
        participants: []const []const u8,
        coordinator: bool,
        retain_terminal: bool,
        extra_batch: transactions_mod.MutationExtraBatch,
    ) !transactions_mod.TxnId {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(
            txn_id,
            timestamp_ns,
            created_at_ns,
            participants,
            coordinator,
            retain_terminal,
            extra_batch,
        );
        return txn_id;
    }

    pub fn writeIntents(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        intents: []const transactions_mod.WriteIntent,
        predicates: []const transactions_mod.VersionPredicate,
    ) !void {
        try self.writeIntentsExtraBatch(txn_id, intents, predicates, .{});
    }

    // Check ownership when the vote is admitted. Rejecting a moved write
    // only at resolution would strand a decision that is already durable.
    fn validateSplitIntents(self: *DBCore, intents: []const transactions_mod.WriteIntent) !void {
        if (!self.shard_manager.splitWriteFenceActive()) return;
        for (intents) |intent| try self.validateParticipantKey(intent.key);
    }

    pub fn validateParticipantKey(self: *DBCore, key: []const u8) !void {
        const integrity = @import("relational/integrity/integrity.zig");
        if (integrity.isKey(key)) {
            const parsed = try integrity.parseKey(key);
            return self.validateKeyOwnership(&parsed.address.routing);
        }
        if (!internal_keys.isMutationMetadataKey(key)) return self.validateKeyOwnership(key);
        if (self.shard_manager.splitWriteFenceActive() and shard_mod.isSplitBoundaryKey(key))
            return error.SplitInProgress;
    }

    pub fn writeIntentsExtraBatch(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        intents: []const transactions_mod.WriteIntent,
        predicates: []const transactions_mod.VersionPredicate,
        extra_batch: transactions_mod.MutationExtraBatch,
    ) !void {
        try self.validateSplitIntents(intents);
        const lock_alloc = extra_batch.preparation_allocator orelse self.alloc;
        const user_intents = for (intents) |intent| {
            if (!std.mem.startsWith(u8, intent.key, "\x00\x00")) break true;
        } else false;
        if (user_intents) {
            var locks = try @import("pessimistic_access.zig").Guard.init(lock_alloc, self, txn_id);
            defer locks.deinit();
            try locks.table(.row_exclusive);
            for (intents) |intent| try locks.write(self, intent.key, intent.prepared_row orelse intent.value);
        }
        var manager = try transactions_mod.TxnManager.init(lock_alloc, self.store);
        defer manager.deinit();
        var bound = extra_batch;
        if (bound.max_intent_admission_bytes == 0)
            bound.max_intent_admission_bytes = self.table_catalog.transaction_admission_bytes;
        if (bound.schema_binding == null)
            bound.schema_binding = .{ .version = if (self.schema) |schema| schema.version else null };
        try manager.writeIntentsExtraBatch(txn_id, intents, predicates, bound);
        // The durable marker was in that same vote batch. Keep the held core's
        // cached catalog sticky so later schema/index writes cannot downgrade it.
        for (intents) |intent| if (intent.prepared_graph_effects != null) {
            self.table_catalog.transaction_effect_format = @max(self.table_catalog.transaction_effect_format, 1);
            break;
        };
    }

    /// Staged counterpart of `writeIntentsExtraBatch`: see
    /// `TxnManager.writeIntentsExtraBatchStaged`'s doc comment.
    /// `manager.deinit()` only frees this call's lightweight erased-`Store`
    /// adapter, never the underlying native handle the returned ticket
    /// owns, so it is safe to run before the caller waits on that ticket.
    pub fn writeIntentsExtraBatchStaged(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        intents: []const transactions_mod.WriteIntent,
        predicates: []const transactions_mod.VersionPredicate,
        extra_batch: transactions_mod.MutationExtraBatch,
    ) !backend_erased.Ticket {
        try self.validateSplitIntents(intents);
        var manager = try transactions_mod.TxnManager.init(extra_batch.preparation_allocator orelse self.alloc, self.store);
        defer manager.deinit();
        var bound = extra_batch;
        if (bound.max_intent_admission_bytes == 0)
            bound.max_intent_admission_bytes = self.table_catalog.transaction_admission_bytes;
        if (bound.schema_binding == null)
            bound.schema_binding = .{ .version = if (self.schema) |schema| schema.version else null };
        return try manager.writeIntentsExtraBatchStaged(txn_id, intents, predicates, bound);
    }

    pub fn checkVersionPredicates(
        self: *DBCore,
        predicates: []const transactions_mod.VersionPredicate,
        exclude_txn_id: ?transactions_mod.TxnId,
    ) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.checkVersionPredicates(predicates, exclude_txn_id);
    }

    pub fn checkOrdinaryWriteConflicts(
        self: *DBCore,
        writes: []const types.BatchWrite,
        deletes: []const []const u8,
    ) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        const keys = try self.alloc.alloc([]const u8, writes.len + deletes.len);
        defer self.alloc.free(keys);
        for (writes, 0..) |write, i| keys[i] = write.key;
        for (deletes, 0..) |key, i| keys[writes.len + i] = key;
        try manager.checkOrdinaryWriteConflicts(keys);
    }

    /// Same as `checkOrdinaryWriteConflicts`, reading through an already-open
    /// probe/read transaction instead of opening (and aborting) its own --
    /// see `transactions_mod.TxnManager.checkOrdinaryWriteConflictsWithProbe`.
    pub fn checkOrdinaryWriteConflictsWithProbe(
        self: *DBCore,
        writes: []const types.BatchWrite,
        deletes: []const []const u8,
        probe: anytype,
    ) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        const keys = try self.alloc.alloc([]const u8, writes.len + deletes.len);
        defer self.alloc.free(keys);
        for (writes, 0..) |write, i| keys[i] = write.key;
        for (deletes, 0..) |key, i| keys[writes.len + i] = key;
        try manager.checkOrdinaryWriteConflictsWithProbe(keys, probe);
    }

    pub fn resolveTransactionIntents(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        status: transactions_mod.TxnStatus,
        commit_version: u64,
    ) !void {
        _ = try self.resolveTransactionIntentsWithExtraBatch(txn_id, status, commit_version, .{});
    }

    pub fn resolveTransactionIntentsWithExtraBatch(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        status: transactions_mod.TxnStatus,
        commit_version: u64,
        extra_batch: transactions_mod.ResolutionExtraBatch,
    ) !transactions_mod.ResolutionOutcome {
        return self.resolveTransactionIntentsWithExtraBatchAndLegacy(txn_id, status, commit_version, extra_batch, null);
    }

    pub fn closedLegacyTerminalDecision(self: *DBCore, proof: transactions_mod.LegacyTerminalResolution) !transactions_mod.TxnManager.LegacyTerminalDecision {
        const namespace = @import("online_source_contract.zig").namespaceBytes(self.identity_namespace);
        if (!std.mem.eql(u8, &proof.root.namespace, &namespace) or proof.root.root_generation != self.root_generation) return error.HistoryResynchronizationRequired;
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return manager.closedLegacyTerminalDecision(proof);
    }

    pub fn resolveTransactionIntentsWithExtraBatchAndLegacy(self: *DBCore, txn_id: transactions_mod.TxnId, status: transactions_mod.TxnStatus, commit_version: u64, extra_batch: transactions_mod.ResolutionExtraBatch, legacy: ?transactions_mod.LegacyTerminalResolution) !transactions_mod.ResolutionOutcome {
        const staged = try self.resolveTransactionIntentsWithExtraBatchStagedAndLegacy(txn_id, status, commit_version, extra_batch, legacy);
        if (staged.ticket) |ticket| try ticket.wait();
        return staged.outcome;
    }

    pub fn resolveTransactionIntentsWithExtraBatchStagedAndLegacy(self: *DBCore, txn_id: transactions_mod.TxnId, status: transactions_mod.TxnStatus, commit_version: u64, extra_batch: transactions_mod.ResolutionExtraBatch, legacy: ?transactions_mod.LegacyTerminalResolution) !transactions_mod.StagedResolutionOutcome {
        if (legacy) |proof| {
            if (!std.mem.eql(u8, &proof.transaction_id, &txn_id)) return error.SourceTransactionIdentityConflict;
            const decision = try self.closedLegacyTerminalDecision(proof);
            if (decision.status != status or decision.timestamp != commit_version) return error.SourceTransactionIdentityConflict;
        }
        var manager = try self.initTxnManager();
        defer manager.deinit();
        if (try manager.getCompletionAdmission(self.alloc, txn_id)) |saved| {
            var plan = saved;
            defer plan.deinit();
            if (plan.value.admission.version >= 2) {
                const binding = extra_batch.completion_owner orelse return error.InvalidHistoryAdmission;
                const namespace = @import("online_source_contract.zig").namespaceBytes(self.identity_namespace);
                if (!std.mem.eql(u8, &binding.namespace, &namespace) or binding.root_generation != self.root_generation) return error.HistoryResynchronizationRequired;
                try plan.value.admission.requireRoutedOwner(binding);
            } else if (extra_batch.completion_owner != null) return error.ChangefeedCapabilityUnsupported;
        } else if (extra_batch.completion_owner != null and legacy == null) return error.SourceTransactionIdentityConflict;
        return try manager.resolveIntentsWithExtraBatchStagedAndLegacy(txn_id, status, commit_version, extra_batch, legacy);
    }

    /// Staged counterpart of `resolveTransactionIntentsWithExtraBatch`: see
    /// `TxnManager.resolveIntentsWithExtraBatchStaged`'s doc comment.
    /// `manager.deinit()` only frees this call's lightweight erased-`Store`
    /// adapter (see `backend_erased.storeFrom`'s `deinit`), never the
    /// underlying native handle the returned ticket owns, so it is safe to
    /// run before the caller waits on that ticket.
    pub fn resolveTransactionIntentsWithExtraBatchStaged(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        status: transactions_mod.TxnStatus,
        commit_version: u64,
        extra_batch: transactions_mod.ResolutionExtraBatch,
    ) !transactions_mod.StagedResolutionOutcome {
        return self.resolveTransactionIntentsWithExtraBatchStagedAndLegacy(txn_id, status, commit_version, extra_batch, null);
    }

    pub fn collectTransactionIntentBatch(self: *DBCore, alloc: Allocator, txn_id: transactions_mod.TxnId) !transactions_mod.IntentBatch {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.collectIntentBatch(alloc, txn_id);
    }

    pub fn transactionHasIntents(self: *DBCore, txn_id: transactions_mod.TxnId) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.hasIntents(txn_id);
    }

    pub fn validateTransactionIntentSnapshot(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        expected_revision: u64,
    ) !transactions_mod.IntentSnapshotValidation {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.validateIntentSnapshot(txn_id, expected_revision);
    }

    pub fn loadTransactionReplicationOutbox(
        self: *DBCore,
        alloc: Allocator,
        txn_id: transactions_mod.TxnId,
    ) !transactions_mod.ReplicationOutbox {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.loadReplicationOutbox(alloc, txn_id);
    }

    pub fn transactionHasReplicationOutbox(self: *DBCore, txn_id: transactions_mod.TxnId) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.hasReplicationOutbox(txn_id);
    }

    pub fn clearTransactionReplicationOutbox(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        kind: transactions_mod.ReplicationOutboxKind,
    ) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.clearReplicationOutbox(txn_id, kind);
    }

    pub fn collectTransactionIntentDocumentKeys(
        self: *DBCore,
        alloc: Allocator,
        txn_id: transactions_mod.TxnId,
        upserts: *std.ArrayListUnmanaged([]const u8),
        deletes: *std.ArrayListUnmanaged([]const u8),
    ) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.collectIntentDocumentKeys(alloc, txn_id, upserts, deletes);
    }

    pub fn getTransactionStatus(self: *DBCore, txn_id: transactions_mod.TxnId) !transactions_mod.TxnStatus {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.getTransactionStatus(txn_id);
    }

    pub fn getCommitVersion(self: *DBCore, txn_id: transactions_mod.TxnId) !u64 {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.getCommitVersion(txn_id);
    }

    pub fn transactionDefersCoordinatorAcknowledgement(self: *DBCore, txn_id: transactions_mod.TxnId) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.defersCoordinatorAcknowledgement(txn_id);
    }

    pub fn transactionRetainsCoordinatorAcknowledgement(self: *DBCore, txn_id: transactions_mod.TxnId) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.retainsCoordinatorAcknowledgement(txn_id);
    }

    pub fn markTransactionParticipantResolved(self: *DBCore, txn_id: transactions_mod.TxnId, participant: []const u8) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.markParticipantResolved(txn_id, participant);
    }

    pub fn markTransactionParticipantResolvedExtraBatch(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        participant: []const u8,
        extra_batch: transactions_mod.MutationExtraBatch,
    ) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.markParticipantResolvedExtraBatch(txn_id, participant, extra_batch);
    }

    pub fn markTransactionParticipantsResolvedExtraBatch(self: *DBCore, txn_id: transactions_mod.TxnId, participants: []const []const u8, extra_batch: transactions_mod.MutationExtraBatch) !void {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        try manager.markParticipantsResolvedExtraBatch(txn_id, participants, extra_batch);
    }

    pub fn cleanupTransactionMetadataIfEligible(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
    ) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.cleanupTransactionMetadataIfEligible(txn_id, cutoff_timestamp, retained_cutoff_timestamp);
    }

    pub fn cleanupTransactionMetadataIfEligibleExtraBatch(
        self: *DBCore,
        txn_id: transactions_mod.TxnId,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
        extra_batch: transactions_mod.MutationExtraBatch,
    ) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.cleanupTransactionMetadataIfEligibleExtraBatch(
            txn_id,
            cutoff_timestamp,
            retained_cutoff_timestamp,
            extra_batch,
        );
    }

    pub fn getTransactionParticipants(self: *DBCore, alloc: Allocator, txn_id: transactions_mod.TxnId) ![][]u8 {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.getParticipants(alloc, txn_id);
    }

    pub fn listTransactions(self: *DBCore, alloc: Allocator) ![]transactions_mod.TxnSummary {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.listTransactions(alloc);
    }

    pub fn hasTopologySensitiveTransactions(self: *DBCore) !bool {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.hasTopologySensitiveTransactions();
    }

    pub fn getUnresolvedTransactionParticipants(self: *DBCore, alloc: Allocator, txn_id: transactions_mod.TxnId) ![][]u8 {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        return try manager.getUnresolvedParticipants(alloc, txn_id);
    }

    pub fn recoverTransactions(self: *DBCore, cutoff_timestamp: u64, resolution_timestamp: u64) !transactions_mod.RecoveryStats {
        var manager = try self.initTxnManager();
        defer manager.deinit();
        var identity_ctx = try TransactionRecoveryIdentityContext.init(
            self.alloc,
            self.store,
            self.identity_namespace,
            if (self.schema) |schema| if (schema.storage_mode == .relational) schema.relational_columns else null else null,
            if (self.schema) |schema| if (schema.storage_mode == .relational) schema.version else 0 else 0,
        );
        defer identity_ctx.deinit();
        identity_ctx.resource_manager = self.index_manager.resource_manager;
        identity_ctx.io = self.index_manager.checkpointIo();
        return try manager.recoverTransactionsWithExtraBatchHooks(
            cutoff_timestamp,
            resolution_timestamp,
            transactionRecoveryIdentityHooks(&identity_ctx),
        );
    }
};

fn loadTransactionSchemaVersionView(alloc: Allocator, store: *docstore_mod.DocStore, version: u32) !schema_registry_mod.SchemaView {
    const schema = try schema_mod.loadSchemaVersion(store, alloc, version) orelse return error.UnknownSchemaVersion;
    errdefer schema_mod.freeSchema(alloc, schema);
    const key = try public_schema_mod.versionedSchemaKeyAlloc(alloc, version);
    defer alloc.free(key);
    const json = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (json) |value| alloc.free(value);
    var validator = if (json) |value| try public_schema_mod.CompiledTableValidator.init(alloc, value) else null;
    errdefer if (validator) |*compiled| compiled.deinit(alloc);
    return .{ .epoch = try schema_registry_mod.Epoch.createOwnedValidated(alloc, schema, validator) };
}

pub const TransactionRecoveryIdentityContext = struct {
    store: *docstore_mod.DocStore,
    identity_namespace: doc_identity.Namespace,
    alloc: Allocator,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    io: std.Io = std.Options.debug_io,
    mutex: std.Io.Mutex = .init,
    relational_base_rows: bool = false,
    relational_schema_version: u32 = 0,
    relational_columns: []const schema_mod.RelationalColumn = &.{},

    pub fn init(
        alloc: Allocator,
        store: *docstore_mod.DocStore,
        identity_namespace: doc_identity.Namespace,
        relational_columns: ?[]const schema_mod.RelationalColumn,
        relational_schema_version: u32,
    ) !TransactionRecoveryIdentityContext {
        const owned_columns = if (relational_columns) |columns|
            try cloneRelationalColumns(alloc, columns)
        else
            &[_]schema_mod.RelationalColumn{};
        return .{
            .store = store,
            .identity_namespace = identity_namespace,
            .alloc = alloc,
            .relational_base_rows = relational_columns != null,
            .relational_schema_version = if (relational_columns != null) relational_schema_version else 0,
            .relational_columns = owned_columns,
        };
    }

    pub fn deinit(self: *TransactionRecoveryIdentityContext) void {
        freeRelationalColumns(self.alloc, self.relational_columns);
        self.* = undefined;
    }

    pub fn updateRelationalColumns(self: *TransactionRecoveryIdentityContext, columns: ?[]const schema_mod.RelationalColumn, schema_version: u32) !void {
        var prepared = try PreparedRecoveryRelationalState.init(self.alloc, columns, schema_version);
        defer prepared.deinit();
        self.installPreparedRelationalState(&prepared);
    }

    pub fn installPreparedRelationalState(self: *TransactionRecoveryIdentityContext, prepared: *PreparedRecoveryRelationalState) void {
        std.debug.assert(prepared.alloc.ptr == self.alloc.ptr and prepared.alloc.vtable == self.alloc.vtable);
        self.mutex.lockUncancelable(self.io);
        const previous = self.relational_columns;
        self.relational_columns = prepared.columns;
        self.relational_base_rows = prepared.enabled;
        self.relational_schema_version = prepared.schema_version;
        prepared.columns = &.{};
        self.mutex.unlock(self.io);
        freeRelationalColumns(self.alloc, previous);
    }

    pub fn updateIdentityNamespace(self: *TransactionRecoveryIdentityContext, namespace: doc_identity.Namespace) void {
        self.mutex.lockUncancelable(self.io);
        self.identity_namespace = namespace;
        self.mutex.unlock(self.io);
    }
};

pub const PreparedRecoveryRelationalState = struct {
    alloc: Allocator,
    enabled: bool,
    schema_version: u32,
    columns: []const schema_mod.RelationalColumn,

    pub fn init(alloc: Allocator, columns: ?[]const schema_mod.RelationalColumn, schema_version: u32) !PreparedRecoveryRelationalState {
        return .{
            .alloc = alloc,
            .enabled = columns != null,
            .schema_version = if (columns != null) schema_version else 0,
            .columns = if (columns) |items| try cloneRelationalColumns(alloc, items) else &.{},
        };
    }

    pub fn deinit(self: *PreparedRecoveryRelationalState) void {
        freeRelationalColumns(self.alloc, self.columns);
        self.* = undefined;
    }
};

fn cloneRelationalColumns(alloc: Allocator, columns: []const schema_mod.RelationalColumn) ![]schema_mod.RelationalColumn {
    if (columns.len == 0) return &.{};
    const out = try alloc.alloc(schema_mod.RelationalColumn, columns.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |column| {
            alloc.free(column.name);
            alloc.free(column.path);
        }
        alloc.free(out);
    }
    for (columns) |column| {
        const name = try alloc.dupe(u8, column.name);
        errdefer alloc.free(name);
        const path = try alloc.dupe(u8, column.path);
        out[initialized] = column;
        out[initialized].name = name;
        out[initialized].path = path;
        initialized += 1;
    }
    return out;
}

fn freeRelationalColumns(alloc: Allocator, columns: []const schema_mod.RelationalColumn) void {
    for (columns) |column| {
        alloc.free(column.name);
        alloc.free(column.path);
    }
    if (columns.len > 0) alloc.free(columns);
}

pub fn transactionRecoveryIdentityHooks(ctx: *TransactionRecoveryIdentityContext) transactions_mod.TxnManager.RecoveryExtraBatchHooks {
    return .{
        .ctx = ctx,
        .build = buildTransactionRecoveryIdentityExtraBatch,
        .cleanup = cleanupTransactionRecoveryIdentityExtraBatch,
    };
}

fn transactionIdentityMetadataKey(key: []const u8) bool {
    return std.mem.startsWith(u8, key, "\x00\x00__metadata__:") or
        std.mem.startsWith(u8, key, "splitstate:") or
        std.mem.startsWith(u8, key, "splitdelta:") or
        internal_keys.isTtlKey(key);
}

fn buildTransactionRecoveryIdentityExtraBatch(
    ctx: ?*anyopaque,
    manager: *transactions_mod.TxnManager,
    txn_id: transactions_mod.TxnId,
    status: transactions_mod.TxnStatus,
    timestamp: u64,
) anyerror!transactions_mod.ResolutionExtraBatch {
    if (status != .committed) return .{};
    const identity_ctx: *TransactionRecoveryIdentityContext = @ptrCast(@alignCast(ctx.?));
    const owner = try identity_ctx.alloc.create(RecoveryIntentOwner);
    owner.* = .{
        .backing = identity_ctx.alloc,
        .budget = if (identity_ctx.resource_manager) |resources|
            resource_manager_mod.BudgetedAllocator.init(resources, .relational_preparation_working_set, identity_ctx.alloc, 1)
        else
            null,
    };
    errdefer owner.deinit();
    return buildRecoveryIntentBatch(identity_ctx, owner, manager, txn_id, timestamp) catch |err| {
        if (err == error.OutOfMemory) if (owner.budget) |*budget|
            if (budget.denied()) return error.ResourceBudgetExceeded;
        return err;
    };
}

const RecoveryIntentOwner = struct {
    backing: Allocator,
    budget: ?resource_manager_mod.BudgetedAllocator,
    snapshot: transactions_mod.IntentBatch = .{},

    fn allocator(self: *@This()) Allocator {
        return if (self.budget) |*budget| budget.allocator() else self.backing;
    }

    pub fn deinit(self: *@This()) void {
        self.snapshot.deinit(self.allocator());
        if (self.budget) |*budget| {
            std.debug.assert(budget.live_bytes == 0);
            budget.deinit();
        }
        self.backing.destroy(self);
    }
};

fn buildRecoveryIntentBatch(
    identity_ctx: *TransactionRecoveryIdentityContext,
    owner: *RecoveryIntentOwner,
    manager: *transactions_mod.TxnManager,
    txn_id: transactions_mod.TxnId,
    timestamp: u64,
) !transactions_mod.ResolutionExtraBatch {
    const alloc = owner.allocator();
    owner.snapshot = try manager.collectIntentBatch(alloc, txn_id);
    // This identity-only fallback cannot materialize graph effects. The full
    // native DB resolution path owns the shared primary+graph batch instead.
    if (owner.snapshot.prepared_graph_effects.len != 0) return error.PreparedIntentRequiresMaterialization;
    if (owner.snapshot.prepared_enrichments_json != null) return error.PreparedIntentRequiresMaterialization;
    const binding = owner.snapshot.schema_binding;
    const context_snapshot = blk: {
        identity_ctx.mutex.lockUncancelable(identity_ctx.io);
        defer identity_ctx.mutex.unlock(identity_ctx.io);
        break :blk .{
            .namespace = identity_ctx.identity_namespace,
            .enabled = identity_ctx.relational_base_rows,
            .version = identity_ctx.relational_schema_version,
            .columns = if (binding == null) try cloneRelationalColumns(alloc, identity_ctx.relational_columns) else &.{},
        };
    };
    defer freeRelationalColumns(alloc, context_snapshot.columns);
    var pinned = if (binding) |lease|
        if (lease.version) |version| try loadTransactionSchemaVersionView(alloc, identity_ctx.store, version) else null
    else
        null;
    defer if (pinned) |*view| view.release();
    const relational_schema: ?schema_mod.TableSchema = if (binding != null)
        if (pinned) |view| if (view.storageMode() == .relational) view.tableSchema().* else null else null
    else if (context_snapshot.enabled)
        .{ .version = context_snapshot.version, .storage_mode = .relational, .relational_columns = context_snapshot.columns }
    else
        null;

    var identity_upserts = std.ArrayListUnmanaged([]const u8).empty;
    defer identity_upserts.deinit(alloc);
    var identity_deletes = std.ArrayListUnmanaged([]const u8).empty;
    defer identity_deletes.deinit(alloc);
    for (owner.snapshot.writes) |write| {
        if (!transactionIdentityMetadataKey(write.key)) try identity_upserts.append(alloc, write.key);
    }
    for (owner.snapshot.deletes) |key| {
        if (!transactionIdentityMetadataKey(key)) try identity_deletes.append(alloc, key);
    }

    var identity_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
    errdefer {
        for (identity_writes.items) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        identity_writes.deinit(alloc);
    }
    var identity_visibility_deletes = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (identity_visibility_deletes.items) |key| alloc.free(key);
        identity_visibility_deletes.deinit(alloc);
    }
    const identity_live_before = (try doc_identity.fastStatsFromStore(identity_ctx.store)).live_ordinals;
    try doc_identity.appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
        alloc,
        identity_ctx.store,
        context_snapshot.namespace,
        identity_ctx.store.lastReplaySequence(0),
        &identity_writes,
        &identity_visibility_deletes,
        identity_upserts.items,
        identity_deletes.items,
    );
    if (try doc_identity.visibilitySummaryFromWrites(identity_writes.items)) |summary| {
        const byte_range = try range_state_mod.loadRange(alloc, identity_ctx.store);
        defer {
            alloc.free(@constCast(byte_range.start));
            alloc.free(@constCast(byte_range.end));
        }
        try range_cardinality.appendIdentityTransitionAlloc(
            alloc,
            identity_ctx.store,
            byte_range,
            identity_live_before,
            summary.live_ordinals,
            &identity_writes,
        );
    }
    var skip_intent_keys = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (skip_intent_keys.items) |key| alloc.free(@constCast(key));
        skip_intent_keys.deinit(alloc);
    }
    var skip_all_intent_application = false;
    if (relational_schema) |schema| {
        const mutations = try alloc.alloc(transactions_mod.WriteIntent, owner.snapshot.writes.len + owner.snapshot.deletes.len);
        defer alloc.free(mutations);
        for (owner.snapshot.writes, 0..) |write, i| mutations[i] = .{
            .key = write.key,
            .value = write.value,
            .prepared_row = owner.snapshot.prepared_rows[i],
        };
        for (owner.snapshot.deletes, owner.snapshot.writes.len..) |key, i| mutations[i] = .{ .key = key, .value = null };
        var requires_selective_filter = false;
        for (mutations) |mutation| {
            if (transactionIdentityMetadataKey(mutation.key)) {
                requires_selective_filter = true;
                break;
            }
        }
        // Ordinary relational recovery contains only document intents. Avoid
        // cloning or indexing every key in that common case; mixed internal
        // metadata transactions retain selective filtering semantics.
        skip_all_intent_application = mutations.len != 0 and !requires_selective_filter;
        for (mutations) |mutation| {
            if (transactionIdentityMetadataKey(mutation.key)) continue;
            if (requires_selective_filter) {
                const skip_key = try alloc.dupe(u8, mutation.key);
                var skip_key_owned = true;
                errdefer if (skip_key_owned) alloc.free(skip_key);
                try skip_intent_keys.append(alloc, skip_key);
                skip_key_owned = false;
            }

            const primary_key = try internal_keys.documentKeyAlloc(alloc, mutation.key);
            var primary_key_owned = true;
            errdefer if (primary_key_owned) alloc.free(primary_key);
            try identity_visibility_deletes.append(alloc, primary_key);
            primary_key_owned = false;

            const row_key = try relational_store.keyAlloc(alloc, mutation.key);
            var row_key_owned = true;
            errdefer if (row_key_owned) alloc.free(row_key);
            if (mutation.value) |value| {
                const row_value = if (pinned) |view| blk: {
                    if (mutation.prepared_row) |bytes|
                        break :blk try mapper.PreparedRelationalWrite.copyDurableIntentRowAlloc(alloc, bytes, schema, view.physicalLayout(), timestamp);
                    var row = try mapper.PreparedRelationalWrite.initFromIntent(alloc, mutation.key, value, view.validator(), schema, view.physicalLayout(), mutation.prepared_row);
                    defer row.deinit(alloc);
                    try row.finalizeMetadata(timestamp);
                    break :blk row.takePackedRow();
                } else try relational_store.encodeValueForSchemaAlloc(alloc, value, schema);
                var row_value_owned = true;
                errdefer if (row_value_owned) alloc.free(row_value);
                if (pinned == null) try @import("algebraic/relational_row_codec.zig").setOrdinalWriteTimestampNs(row_value, timestamp);
                try identity_writes.append(alloc, .{ .key = row_key, .value = row_value });
                row_key_owned = false;
                row_value_owned = false;

                const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, mutation.key);
                var timestamp_key_owned = true;
                errdefer if (timestamp_key_owned) alloc.free(timestamp_key);
                const timestamp_value = try alloc.alloc(u8, 8);
                var timestamp_value_owned = true;
                errdefer if (timestamp_value_owned) alloc.free(timestamp_value);
                std.mem.writeInt(u64, timestamp_value[0..8], timestamp, .little);
                try identity_writes.append(alloc, .{ .key = timestamp_key, .value = timestamp_value });
                timestamp_key_owned = false;
                timestamp_value_owned = false;
            } else {
                try identity_visibility_deletes.append(alloc, row_key);
                row_key_owned = false;
                const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, mutation.key);
                var timestamp_key_owned = true;
                errdefer if (timestamp_key_owned) alloc.free(timestamp_key);
                try identity_visibility_deletes.append(alloc, timestamp_key);
                timestamp_key_owned = false;
            }
        }
    }
    if (identity_writes.items.len == 0 and
        identity_visibility_deletes.items.len == 0 and
        skip_intent_keys.items.len == 0 and
        !skip_all_intent_application) return .{
        .cleanup_context = owner,
        .captured_intents = owner.snapshot.owned_entries,
        .expected_intent_revision = owner.snapshot.revision,
    };
    const owned_writes = try identity_writes.toOwnedSlice(alloc);
    errdefer {
        for (owned_writes) |item| {
            alloc.free(@constCast(item.key));
            alloc.free(@constCast(item.value));
        }
        if (owned_writes.len > 0) alloc.free(owned_writes);
    }
    const owned_deletes = try identity_visibility_deletes.toOwnedSlice(alloc);
    errdefer {
        for (owned_deletes) |key| {
            alloc.free(key);
        }
        if (owned_deletes.len > 0) alloc.free(owned_deletes);
    }
    const owned_skip_intent_keys = try skip_intent_keys.toOwnedSlice(alloc);
    return .{
        .cleanup_context = owner,
        .captured_intents = owner.snapshot.owned_entries,
        .expected_intent_revision = owner.snapshot.revision,
        .writes = owned_writes,
        .deletes = owned_deletes,
        .skip_all_intent_application = skip_all_intent_application,
        .prepared_graph_effects_checked = true,
        .skip_intent_keys = owned_skip_intent_keys,
    };
}

fn cleanupTransactionRecoveryIdentityExtraBatch(ctx: ?*anyopaque, batch: transactions_mod.ResolutionExtraBatch) void {
    const identity_ctx: *TransactionRecoveryIdentityContext = @ptrCast(@alignCast(ctx.?));
    const owner: ?*RecoveryIntentOwner = if (batch.cleanup_context) |ptr| @ptrCast(@alignCast(ptr)) else null;
    defer if (owner) |owned| owned.deinit();
    const alloc = if (owner) |owned| owned.allocator() else identity_ctx.alloc;
    for (batch.writes) |item| {
        alloc.free(@constCast(item.key));
        alloc.free(@constCast(item.value));
    }
    for (batch.deletes) |key| {
        alloc.free(@constCast(key));
    }
    for (batch.skip_intent_keys) |key| alloc.free(@constCast(key));
    if (batch.writes.len > 0) alloc.free(@constCast(batch.writes));
    if (batch.deletes.len > 0) alloc.free(@constCast(batch.deletes));
    if (batch.skip_intent_keys.len > 0) alloc.free(@constCast(batch.skip_intent_keys));
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    while (!mutex.tryLock()) {
        std.atomic.spinLoopHint();
    }
}

pub const Engine = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        batch: *const fn (ptr: *anyopaque, req: types.BatchRequest) anyerror!void,
        lookup: *const fn (ptr: *anyopaque, alloc: Allocator, key: []const u8, opts: types.LookupOptions) anyerror!?types.LookupResult,
        scan: *const fn (ptr: *anyopaque, alloc: Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions) anyerror!types.ScanResult,
        search: *const fn (ptr: *anyopaque, alloc: Allocator, req: types.SearchRequest) anyerror!types.SearchResult,
        stats: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror!types.DBStats,
        list_indexes: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror![]types.IndexConfig,
        list_enrichments: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror![]types.EnrichmentConfig,
    };

    pub fn batch(self: Engine, req: types.BatchRequest) !void {
        return try self.vtable.batch(self.ptr, req);
    }

    pub fn lookup(self: Engine, alloc: Allocator, key: []const u8, opts: types.LookupOptions) !?types.LookupResult {
        return try self.vtable.lookup(self.ptr, alloc, key, opts);
    }

    pub fn scan(self: Engine, alloc: Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions) !types.ScanResult {
        return try self.vtable.scan(self.ptr, alloc, from_key, to_key, opts);
    }

    pub fn search(self: Engine, alloc: Allocator, req: types.SearchRequest) !types.SearchResult {
        return try self.vtable.search(self.ptr, alloc, req);
    }

    pub fn stats(self: Engine, alloc: Allocator) !types.DBStats {
        return try self.vtable.stats(self.ptr, alloc);
    }

    pub fn listIndexes(self: Engine, alloc: Allocator) ![]types.IndexConfig {
        return try self.vtable.list_indexes(self.ptr, alloc);
    }

    pub fn listEnrichments(self: Engine, alloc: Allocator) ![]types.EnrichmentConfig {
        return try self.vtable.list_enrichments(self.ptr, alloc);
    }
};

const IndexBackendOptions = db_config.IndexBackendOptions;

pub fn changeJournalOpenOptionsForPrimaryKind(
    map_size: usize,
    no_sync: bool,
    primary_backend_kind: PrimaryBackendKind,
    primary_lsm_storage: ?lsm_backend_mod.Storage,
    backend_override: ?change_journal_mod.StorageBackend,
    storage_override: ?lsm_backend_mod.Storage,
    read_only: bool,
) change_journal_mod.OpenOptions {
    const backend: change_journal_mod.StorageBackend = backend_override orelse switch (primary_backend_kind) {
        .mem, .lsm_memory => .lsm_memory,
        .lsm => .lsm,
    };
    return .{
        .map_size = map_size,
        .no_sync = no_sync,
        .backend = backend,
        .read_only = read_only,
        .storage = storage_override orelse if (backend == .lsm and primary_backend_kind == .lsm) primary_lsm_storage else null,
    };
}

pub fn openCoreResourcesFromPrimaryStore(
    alloc: Allocator,
    path: []const u8,
    index_base_path: []const u8,
    map_size: usize,
    no_sync: bool,
    primary_backend_kind: PrimaryBackendKind,
    primary_lsm_storage: ?lsm_backend_mod.Storage,
    change_journal_backend: ?change_journal_mod.StorageBackend,
    change_journal_storage: ?lsm_backend_mod.Storage,
    change_journal_directory_key: ?lsm_backend_mod.DirectoryKey,
    create_managed_storage: bool,
    index_backends: IndexBackendOptions,
    opened_primary: OpenedPrimaryStore,
    configured_identity_namespace: ?doc_identity.Namespace,
    persist_identity_namespace_if_missing: bool,
    identity_namespace_mismatch_policy: doc_identity.NamespaceMismatchPolicy,
    index_repair_checkpoint_storage: ?lsm_backend_mod.Storage,
    root_generation: u64,
    read_only: bool,
    row_wal_enabled: bool,
) !OpenedCoreResources {
    var owned_path: ?[]u8 = null;
    var owned_index_repair_checkpoint: ?IndexRepairCheckpoint = null;
    var owned_store: ?*docstore_mod.DocStore = null;
    var owned_primary_store_owner = opened_primary.owner;
    var owned_change_journal: ?*change_journal_mod.Journal = null;
    var owned_shard_manager: ?*shard_mod.ShardManager = null;
    var owned_index_manager: ?*index_manager_mod.IndexManager = null;
    var owned_apply_mutex: ?*apply_rw_lock_mod.ApplyRwLock = null;
    var owned_snapshot_admission: ?*snapshot_admission_mod.SnapshotAdmission = null;
    var owned_snapshot_replay_admission: ?*snapshot_admission_mod.SnapshotAdmission = null;
    var owned_repair_replay_mutex: ?*std.Io.Mutex = null;
    var owned_log_mutex: ?*std.atomic.Mutex = null;
    errdefer {
        if (owned_log_mutex) |ptr| alloc.destroy(ptr);
        if (owned_repair_replay_mutex) |ptr| alloc.destroy(ptr);
        if (owned_apply_mutex) |ptr| alloc.destroy(ptr);
        if (owned_snapshot_admission) |ptr| alloc.destroy(ptr);
        if (owned_snapshot_replay_admission) |ptr| alloc.destroy(ptr);
        if (owned_index_manager) |ptr| alloc.destroy(ptr);
        if (owned_shard_manager) |ptr| alloc.destroy(ptr);
        if (owned_change_journal) |ptr| alloc.destroy(ptr);
        if (owned_store) |ptr| {
            ptr.close();
            alloc.destroy(ptr);
        }
        owned_primary_store_owner.close(alloc);
        if (owned_index_repair_checkpoint) |*checkpoint| checkpoint.deinit(alloc);
        if (owned_path) |buf| alloc.free(buf);
    }

    const store = try alloc.create(docstore_mod.DocStore);
    store.* = opened_primary.store;
    owned_store = store;
    if (!read_only) try @import("../artifact_footprint.zig").initializeEmpty(store);

    const change_journal = try alloc.create(change_journal_mod.Journal);
    owned_change_journal = change_journal;
    const shard_manager = try alloc.create(shard_mod.ShardManager);
    owned_shard_manager = shard_manager;
    const index_manager = try alloc.create(index_manager_mod.IndexManager);
    owned_index_manager = index_manager;
    const apply_mutex = try alloc.create(apply_rw_lock_mod.ApplyRwLock);
    apply_mutex.* = .{};
    owned_apply_mutex = apply_mutex;
    const snapshot_admission = try alloc.create(snapshot_admission_mod.SnapshotAdmission);
    snapshot_admission.* = .{};
    owned_snapshot_admission = snapshot_admission;
    const snapshot_replay_admission = try alloc.create(snapshot_admission_mod.SnapshotAdmission);
    snapshot_replay_admission.* = .{};
    owned_snapshot_replay_admission = snapshot_replay_admission;
    const repair_replay_mutex = try alloc.create(std.Io.Mutex);
    repair_replay_mutex.* = .init;
    owned_repair_replay_mutex = repair_replay_mutex;
    const log_mutex = try alloc.create(std.atomic.Mutex);
    log_mutex.* = .unlocked;
    owned_log_mutex = log_mutex;
    const path_copy = try alloc.dupe(u8, path);
    owned_path = path_copy;
    // Progress v2 lives entirely in the primary KV store, for every backend
    // kind; there is no longer an external checkpoint-sidecar file to
    // locate.
    const repair_parent = owned_primary_store_owner.storageMount().indexes().directoryParent();
    const index_repair_checkpoint = if (index_repair_checkpoint_storage) |storage| checkpoint_blk: {
        const checkpoint_path = try index_repair_state.checkpointPathAlloc(alloc, index_base_path);
        errdefer alloc.free(checkpoint_path);
        const lock_key = try storage.rootIdentityAlloc(alloc, checkpoint_path);
        break :checkpoint_blk IndexRepairCheckpoint{
            .parent = repair_parent,
            .lock_key = lock_key,
            .path = checkpoint_path,
            .storage = storage,
        };
    } else switch (primary_backend_kind) {
        .lsm => checkpoint_blk: {
            const checkpoint_path = try index_repair_state.checkpointPathAlloc(alloc, path);
            errdefer alloc.free(checkpoint_path);
            break :checkpoint_blk IndexRepairCheckpoint{
                .parent = repair_parent,
                .lock_key = try alloc.dupe(u8, checkpoint_path),
                .path = checkpoint_path,
            };
        },
        .mem, .lsm_memory => null,
    };
    owned_index_repair_checkpoint = index_repair_checkpoint;

    var journal_options = changeJournalOpenOptionsForPrimaryKind(
        map_size,
        no_sync,
        primary_backend_kind,
        primary_lsm_storage,
        change_journal_backend,
        change_journal_storage,
        read_only,
    );
    if (change_journal_directory_key) |directory_key| {
        if (journal_options.backend != .lsm) return error.InvalidPrimaryKeyPolicyBinding;
        journal_options.lsm_options.directory_key = directory_key;
        journal_options.lsm_options.backend.create_if_missing = create_managed_storage;
    }
    try change_journal_mod.openForPrimary(change_journal, alloc, path, journal_options, owned_primary_store_owner.storageMount().journal(), row_wal_enabled);
    errdefer {
        change_journal.close();
    }
    const persisted_range = try range_state_mod.loadRange(alloc, store);
    defer range_state_mod.freeRange(alloc, persisted_range);
    shard_manager.* = try shard_mod.ShardManager.init(alloc, store, persisted_range);
    shard_manager.encoded_primary = true;
    errdefer shard_manager.deinit();
    const identity_namespace = try doc_identity.loadOrInitNamespaceWithPolicy(
        store,
        configured_identity_namespace,
        persist_identity_namespace_if_missing,
        identity_namespace_mismatch_policy,
    );
    const artifact_cleanup_maybe = try loadArtifactCleanupMaybe(alloc, store);

    index_manager.* = try owned_primary_store_owner.storageMount().openIndexes(
        alloc,
        index_base_path,
        index_backends,
    );
    // A later schema/catalog failure must unregister cache reclaimers and
    // release native scratch before the DB's resource manager is destroyed.
    errdefer index_manager.deinit();
    index_manager.updateRange(shard_manager.getByteRange());

    const schema = try schema_mod.loadSchema(store, alloc);
    errdefer if (schema) |loaded| schema_mod.freeSchema(alloc, loaded);
    const table_catalog = try loadTableCatalogForSchema(alloc, store, schema);

    owned_path = null;
    owned_index_repair_checkpoint = null;
    owned_store = null;
    owned_primary_store_owner = .none;
    owned_change_journal = null;
    owned_shard_manager = null;
    owned_index_manager = null;
    owned_apply_mutex = null;
    owned_snapshot_admission = null;
    owned_snapshot_replay_admission = null;
    owned_repair_replay_mutex = null;
    owned_log_mutex = null;

    return .{
        .path = path_copy,
        .root_generation = root_generation,
        .index_repair_checkpoint = index_repair_checkpoint,
        .store = store,
        .primary_store_owner = opened_primary.owner,
        .change_journal = change_journal,
        .shard_manager = shard_manager,
        .index_manager = index_manager,
        .apply_mutex = apply_mutex,
        .snapshot_admission = snapshot_admission,
        .snapshot_replay_admission = snapshot_replay_admission,
        .repair_replay_mutex = repair_replay_mutex,
        .log_mutex = log_mutex,
        .schema = schema,
        .table_catalog = table_catalog,
        .identity_namespace = identity_namespace,
        .artifact_cleanup_maybe = artifact_cleanup_maybe,
    };
}

pub fn loadTableCatalogForSchema(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    schema: ?schema_mod.TableSchema,
) !table_catalog_mod.Catalog {
    if (try table_catalog_mod.load(alloc, store)) |catalog| {
        try catalog.validateForSchema(schema);
        return catalog;
    }
    const identity_summary = try doc_identity.visibilitySummaryFromStore(store);
    const row_count: u64 = @intFromBool(if (identity_summary) |summary| summary.live_ordinals != 0 else false);
    return .{
        .mode_initialized = schema != null or row_count != 0,
        .storage_mode = if (schema) |table_schema| table_schema.storage_mode else .document,
        .active_schema_version = if (schema) |table_schema| table_schema.version else 0,
        .row_count = row_count,
        .reconciled = identity_summary != null,
    };
}

fn loadArtifactCleanupMaybe(alloc: Allocator, store: *docstore_mod.DocStore) !bool {
    const marker = store.get(alloc, internal_keys.artifact_presence_key[0..]) catch |err| switch (err) {
        error.NotFound => return try hasAnyUserNamespaceKey(store),
        else => return err,
    };
    alloc.free(marker);
    return true;
}

fn hasAnyUserNamespaceKey(store: *docstore_mod.DocStore) !bool {
    const State = struct {
        found: bool = false,

        fn scanEntry(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!docstore_mod.DocStore.ScanAction {
            _ = key;
            _ = value;
            const state: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
            state.found = true;
            return .stop;
        }
    };

    const lower = [_]u8{internal_keys.user_namespace};
    const upper = [_]u8{internal_keys.user_namespace + 1};
    var state = State{};
    try store.scanWithContext(lower[0..], upper[0..], .{}, &state, State.scanEntry);
    return state.found;
}

pub fn clearAllKeysFromStore(alloc: Allocator, store: *docstore_mod.DocStore) !void {
    // Preserve the local monotonic invalidation epoch across root replacement;
    // an older maintenance reader must never observe an epoch ABA after clear.
    try @import("../artifact_footprint.zig").invalidate(store);
    const keys = try store.scanRange(alloc, "", "");
    defer docstore_mod.DocStore.freeResults(alloc, keys);
    if (keys.len == 0) return;

    var deletes = std.ArrayListUnmanaged([]const u8).empty;
    defer deletes.deinit(alloc);
    for (keys) |item| {
        if (@import("../artifact_footprint.zig").isKey(item.key)) continue;
        try deletes.append(alloc, item.key);
    }
    try store.putBatch(&.{}, deletes.items);
}

pub fn importStoreSnapshot(alloc: Allocator, store: *docstore_mod.DocStore, snapshot_root: []const u8) !void {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    _ = try importStoreSnapshotWithIo(alloc, io_impl.io(), store, snapshot_root, .none);
}

/// Returns true for the streaming v2 format. Its store image already contains
/// the replay namespace, so callers must not apply the legacy sidecar again.
pub fn importStoreSnapshotWithIo(
    alloc: Allocator,
    io: std.Io,
    store: *docstore_mod.DocStore,
    snapshot_root: []const u8,
    cancellation: types.CancellationToken,
) !bool {
    try validateLogicalSnapshotManifestIfPresent(alloc, io, snapshot_root);
    const snapshot_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, store_snapshot_file_name });
    defer alloc.free(snapshot_path);
    const file = try std.Io.Dir.cwd().openFile(io, snapshot_path, .{});
    defer file.close(io);
    const reader = @import("../backup_codec.zig").FileReader.init(io, file, (try file.stat(io)).size);
    return importStoreSnapshotFromReader(alloc, store, &reader, cancellation);
}

pub fn importStoreSnapshotFromReader(alloc: Allocator, store: *docstore_mod.DocStore, reader: *const @import("../backup_codec.zig").FileReader, cancellation: types.CancellationToken) !bool {
    var magic: [store_snapshot_v2_magic.len]u8 = undefined;
    if (try reader.readAt(&magic, 0) == magic.len and std.mem.eql(u8, &magic, store_snapshot_v2_magic)) {
        try importStreamingStoreSnapshot(alloc, store, reader, cancellation);
        try @import("../artifact_footprint.zig").invalidate(store);
        try store.sync(true);
        return true;
    }

    if (reader.size > legacy_store_snapshot_max_bytes) return error.FileTooBig;
    const raw = try alloc.alloc(u8, @intCast(reader.size));
    defer alloc.free(raw);
    if (try reader.readAt(raw, 0) != raw.len) return error.InvalidTableFile;
    var decoded = try lsm_table_file.decodeAlloc(alloc, raw);
    defer decoded.deinit(alloc);

    const batch_size = 8192;
    var offset: usize = 0;
    while (offset < decoded.entries.len) {
        try cancellation.check();
        const end = @min(offset + batch_size, decoded.entries.len);
        try flushStoreSnapshotBatch(store, decoded.entries[offset..end]);
        offset = end;
    }

    try @import("../artifact_footprint.zig").invalidate(store);
    try store.sync(true);
    return false;
}

const LogicalSnapshotManifest = struct {
    format_version: u32 = logical_snapshot_manifest_format_version,
    primary_artifact_format: []const u8 = logical_store_artifact_format,
    primary_artifact_version: u32 = logical_store_artifact_version,
    replay_embedded: bool = true,
};

/// Publishes the format identity for logical snapshots which travel without a
/// native-generation manifest (HA seeds, split/bootstrap snapshots, and the C
/// API). v0.2.0 snapshots have no descriptor and remain readable through the
/// legacy store.bin/change-journal.bin path.
pub fn writeLogicalSnapshotManifest(alloc: Allocator, io: std.Io, snapshot_root: []const u8) !u64 {
    const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, logical_snapshot_manifest_file_name });
    defer alloc.free(path);
    const encoded = try std.json.Stringify.valueAlloc(alloc, LogicalSnapshotManifest{}, .{});
    defer alloc.free(encoded);
    var file = try fs_paths.createFilePortable(io, path, .{ .truncate = true });
    defer file.close(io);
    var writer_buffer: [1024]u8 = undefined;
    var writer = file.writer(io, &writer_buffer);
    try writer.interface.writeAll(encoded);
    try writer.end();
    try file.sync(io);
    try fs_paths.syncDirPortable(io, snapshot_root);
    return @intCast(encoded.len);
}

pub fn validateLogicalSnapshotManifestIfPresent(alloc: Allocator, io: std.Io, snapshot_root: []const u8) !void {
    const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, logical_snapshot_manifest_file_name });
    defer alloc.free(path);
    const encoded = std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(4096)) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer alloc.free(encoded);
    try validateLogicalSnapshotManifest(alloc, encoded);
}

pub fn validateLogicalSnapshotManifest(alloc: Allocator, encoded: []const u8) !void {
    var parsed = record_reader.parseFromSlice(LogicalSnapshotManifest, alloc, encoded, .{
        .ignore_unknown_fields = false,
    }) catch return error.InvalidTableFile;
    defer parsed.deinit();
    if (parsed.value.format_version != logical_snapshot_manifest_format_version or
        !std.mem.eql(u8, parsed.value.primary_artifact_format, logical_store_artifact_format) or
        parsed.value.primary_artifact_version != logical_store_artifact_version or
        !parsed.value.replay_embedded)
    {
        return error.UnsupportedBackupFormat;
    }
}

pub fn importChangeJournalSnapshot(alloc: Allocator, store: *docstore_mod.DocStore, snapshot_root: []const u8) !void {
    return try importOpaqueLogSnapshot(alloc, store, snapshot_root, "change-journal.bin");
}

fn importOpaqueLogSnapshot(alloc: Allocator, store: *docstore_mod.DocStore, snapshot_root: []const u8, file_name: []const u8) !void {
    const snapshot_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, file_name });
    defer alloc.free(snapshot_path);

    var io_impl = threadedIo();
    defer io_impl.deinit();
    const io = io_impl.io();
    const raw = std.Io.Dir.cwd().readFileAlloc(io, snapshot_path, alloc, .limited(legacy_change_journal_max_bytes)) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer alloc.free(raw);

    try importChangeJournalSnapshotBytes(alloc, store, raw);
}

pub fn importChangeJournalSnapshotBytes(alloc: Allocator, store: *docstore_mod.DocStore, raw: []const u8) !void {
    if (raw.len < 8) return error.InvalidTableFile;
    var cursor: usize = 0;
    const entry_count = std.mem.readInt(u64, raw[cursor .. cursor + 8][0..8], .little);
    cursor += 8;

    var i: u64 = 0;
    while (i < entry_count) : (i += 1) {
        if (raw.len - cursor < 16) return error.InvalidTableFile;
        const sequence = std.mem.readInt(u64, raw[cursor .. cursor + 8][0..8], .little);
        cursor += 8;
        const payload_len = std.math.cast(usize, std.mem.readInt(u64, raw[cursor .. cursor + 8][0..8], .little)) orelse return error.InvalidTableFile;
        cursor += 8;
        if (payload_len > raw.len - cursor) return error.InvalidTableFile;
        try store.appendReplayOpaque(alloc, sequence, raw[cursor .. cursor + payload_len]);
        cursor += payload_len;
    }
    if (cursor != raw.len) return error.InvalidTableFile;
}

const LogicalPinnedStoreSnapshot = struct {
    txn: docstore_mod.DocStore.Txn,

    pub fn deinit(self: *LogicalPinnedStoreSnapshot) void {
        self.txn.abort();
        self.* = undefined;
    }

    /// Streams the immutable read transaction with bounded memory. The read
    /// snapshot is acquired under the DB revision fence, but materialization
    /// deliberately runs after that fence is released.
    fn materialize(
        self: *LogicalPinnedStoreSnapshot,
        alloc: Allocator,
        io: std.Io,
        snapshot_root: []const u8,
        cancellation: types.CancellationToken,
    ) !u64 {
        return try self.materializeWithSink(alloc, io, snapshot_root, cancellation, null);
    }

    fn materializeWithSink(
        self: *LogicalPinnedStoreSnapshot,
        alloc: Allocator,
        io: std.Io,
        snapshot_root: []const u8,
        cancellation: types.CancellationToken,
        sink: ?native_artifact_sink.Sink,
    ) !u64 {
        try cancellation.check();
        const snapshot_path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, store_snapshot_file_name });
        defer alloc.free(snapshot_path);
        var file = try fs_paths.createFilePortable(io, snapshot_path, .{ .truncate = true });
        defer file.close(io);
        var writer_buffer: [256 * 1024]u8 = undefined;
        var writer = file.writer(io, &writer_buffer);
        try writer.interface.writeAll(store_snapshot_v2_magic);
        var hasher = native_artifact_sink.Sha256.init(.{});
        hasher.update(store_snapshot_v2_magic);
        var total: u64 = store_snapshot_v2_magic.len;

        var cursor = try self.txn.openCursor();
        defer cursor.close();
        var entry = try cursor.first();
        while (entry) |kv| : (entry = try cursor.next()) {
            try cancellation.check();
            var lengths: [16]u8 = undefined;
            std.mem.writeInt(u64, lengths[0..8], @intCast(kv.key.len), .little);
            std.mem.writeInt(u64, lengths[8..16], @intCast(kv.value.len), .little);
            try writer.interface.writeAll(&lengths);
            try writer.interface.writeAll(kv.key);
            try writer.interface.writeAll(kv.value);
            hasher.update(&lengths);
            hasher.update(kv.key);
            hasher.update(kv.value);
            total = std.math.add(u64, total, 16 + @as(u64, @intCast(kv.key.len)) + @as(u64, @intCast(kv.value.len))) catch
                return error.SnapshotTooLarge;
        }
        try cancellation.check();
        try writer.end();
        try file.sync(io);
        if (sink) |active| {
            var digest: [native_artifact_sink.Sha256.digest_length]u8 = undefined;
            hasher.final(&digest);
            try active.record(snapshot_path, total, digest);
        }
        try fs_paths.syncDirPortable(io, snapshot_root);
        return total;
    }
};

pub const PinnedStoreSnapshot = union(enum) {
    logical: LogicalPinnedStoreSnapshot,
    lsm: lsm_backend_mod.Backend.NativeCheckpoint,

    pub fn deinit(self: *PinnedStoreSnapshot) void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("pinnedSnapshotDeinit", .{self}) catch @panic("incompatible storage owner");
        switch (self.*) {
            .logical => |*snapshot| snapshot.deinit(),
            .lsm => |*snapshot| snapshot.deinit(),
        }
        self.* = undefined;
    }

    pub fn materialize(
        self: *PinnedStoreSnapshot,
        alloc: Allocator,
        io: std.Io,
        snapshot_root: []const u8,
        cancellation: types.CancellationToken,
    ) !u64 {
        return try self.materializeWithSink(alloc, io, snapshot_root, cancellation, null);
    }

    pub fn materializeWithSink(
        self: *PinnedStoreSnapshot,
        alloc: Allocator,
        io: std.Io,
        snapshot_root: []const u8,
        cancellation: types.CancellationToken,
        sink: ?native_artifact_sink.Sink,
    ) !u64 {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("pinnedSnapshotMaterializeWithSink", .{ self, alloc, io, snapshot_root, cancellation, sink });
        return switch (self.*) {
            .logical => |*snapshot| try snapshot.materializeWithSink(alloc, io, snapshot_root, cancellation, sink),
            .lsm => |*snapshot| blk: {
                const destination = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot_root, primary_lsm_checkpoint_directory_name });
                defer alloc.free(destination);
                break :blk try snapshot.materializeWithSink(io, destination, cancellation, sink);
            },
        };
    }

    pub fn artifactFormat(self: *const PinnedStoreSnapshot) []const u8 {
        return switch (self.*) {
            .logical => logical_store_artifact_format,
            .lsm => "antfly-lsm-checkpoint",
        };
    }

    pub fn artifactVersion(self: *const PinnedStoreSnapshot) u32 {
        return switch (self.*) {
            .logical => logical_store_artifact_version,
            .lsm => |*checkpoint| checkpoint.artifactVersion(),
        };
    }
};

fn importStreamingStoreSnapshot(
    alloc: Allocator,
    store: *docstore_mod.DocStore,
    reader: *const @import("../backup_codec.zig").FileReader,
    cancellation: types.CancellationToken,
) !void {
    var batch = std.ArrayListUnmanaged(docstore_mod.OwnedKVPair).empty;
    defer {
        freeStoreSnapshotBatch(alloc, batch.items);
        batch.deinit(alloc);
    }
    var batch_bytes: usize = 0;
    var offset: u64 = store_snapshot_v2_magic.len;
    while (offset < reader.size) {
        try cancellation.check();
        if (reader.size - offset < 16) return error.InvalidTableFile;
        var lengths: [16]u8 = undefined;
        if (try reader.readAt(&lengths, offset) != lengths.len)
            return error.InvalidTableFile;
        offset += lengths.len;
        const key_len_u64 = std.mem.readInt(u64, lengths[0..8], .little);
        const value_len_u64 = std.mem.readInt(u64, lengths[8..16], .little);
        if (key_len_u64 > store_snapshot_max_field_bytes or value_len_u64 > store_snapshot_max_field_bytes)
            return error.InvalidTableFile;
        const record_len = std.math.add(u64, key_len_u64, value_len_u64) catch
            return error.InvalidTableFile;
        if (record_len > reader.size - offset) return error.InvalidTableFile;
        const key_len = std.math.cast(usize, key_len_u64) orelse return error.InvalidTableFile;
        const value_len = std.math.cast(usize, value_len_u64) orelse return error.InvalidTableFile;
        const key = try alloc.alloc(u8, key_len);
        var key_owned = true;
        errdefer if (key_owned) alloc.free(key);
        if (try reader.readAt(key, offset) != key.len) return error.InvalidTableFile;
        offset += key_len_u64;
        if (@import("../artifact_footprint.zig").isKey(key)) {
            // Never import source-local certification/cursors into a different
            // physical store. Actual imported family mutations update ours.
            alloc.free(key);
            key_owned = false;
            offset += value_len_u64;
            continue;
        }
        const value = try alloc.alloc(u8, value_len);
        var value_owned = true;
        errdefer if (value_owned) alloc.free(value);
        if (try reader.readAt(value, offset) != value.len) return error.InvalidTableFile;
        offset += value_len_u64;
        try batch.append(alloc, .{ .key = key, .value = value });
        key_owned = false;
        value_owned = false;
        const record_bytes = std.math.add(usize, key_len, value_len) catch
            return error.InvalidTableFile;
        batch_bytes = std.math.add(usize, batch_bytes, record_bytes) catch
            return error.InvalidTableFile;
        if (batch.items.len >= store_snapshot_batch_entries or batch_bytes >= store_snapshot_batch_bytes) {
            try flushStoreSnapshotBatch(store, batch.items);
            freeStoreSnapshotBatch(alloc, batch.items);
            batch.clearRetainingCapacity();
            batch_bytes = 0;
        }
    }
    if (batch.items.len > 0) {
        try flushStoreSnapshotBatch(store, batch.items);
        freeStoreSnapshotBatch(alloc, batch.items);
        batch.clearRetainingCapacity();
    }
    try store.sync(true);
}

fn flushStoreSnapshotBatch(store: *docstore_mod.DocStore, entries: anytype) !void {
    // This is installation of a complete physical image into the restore
    // caller's unpublished generation, not logical mutation replay. Running
    // DocStore capture here would mint retained effects / derived mutations
    // while source authority, namespace and replay records are only partially
    // imported, and incorrectly rejects a valid control+namespace batch.
    // The shared importer validates the image before publication and rebuilds
    // the destination-local footprint certificate after the complete stream.
    var batch = try store.runtime_store.beginBatch();
    errdefer batch.abort();
    for (entries) |entry| {
        if (@import("../artifact_footprint.zig").isKey(entry.key)) continue;
        try batch.put(entry.key, entry.value);
    }
    // Raw installation must invalidate owner-local hints even if the backend
    // reports an ambiguous commit. They are not durable restore evidence.
    store.retained_effects_cache.store(0, .release);
    store.replay_index_state.store(0, .release);
    store.next_replay_sequence_cached.store(0, .release);
    store.committed_replay_next_cached.store(0, .release);
    _ = store.query_generation_revision.fetchAdd(1, .acq_rel);
    _ = store.columnar_revision.fetchAdd(1, .acq_rel);
    try batch.commit();
}

fn freeStoreSnapshotBatch(alloc: Allocator, entries: []const docstore_mod.OwnedKVPair) void {
    for (entries) |entry| {
        alloc.free(entry.key);
        alloc.free(entry.value);
    }
}

fn threadedIo() if (builtin.os.tag == .freestanding or builtin.os.tag == .wasi) void else std.Io.Threaded {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .wasi) return;
    return std.Io.Threaded.init(std.heap.page_allocator, .{});
}

fn writeFileAbsolute(path: []const u8, data: []const u8) !void {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    const io = io_impl.io();

    var file = try fs_paths.createFilePortable(io, path, .{ .truncate = true });
    defer file.close(io);

    var writer_buf: [1024]u8 = undefined;
    var writer = file.writer(io, &writer_buf);
    try writer.interface.writeAll(data);
    try writer.flush();
}

test "core close retires cached text readers before draining a recovery-fenced store" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var backend = mem_backend_mod.Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var manager = try index_manager_mod.IndexManager.init(a, path);
    defer manager.deinit();
    manager.setIo(std.testing.io);
    manager.updateRange(.{ .start = "", .end = "" });
    try manager.addAllNoBackfill(&store, &.{.{ .name = "text", .kind = .full_text, .config_json = "{}" }});
    const entry = manager.textIndexEntry("text").?;
    const revision = store.lastReplaySequence(0);
    entry.requestCut(a, &store, .{
        .root = 1,
        .schema = 1,
        .version = null,
        .projection = 1,
        .instance = entry.instance_id,
    }, revision, 0, 0);
    try std.testing.expectEqual(@as(?u64, revision), entry.pendingRevision());
    store.requirePortableImportRecovery();
    const thread = try std.Thread.spawn(.{}, drainPrimaryReadersForClose, .{ &store, &manager });
    defer thread.join();
    // Unblock the worker even if a regression leaves the cache pin in place.
    defer manager.releaseTextCuts();
    const clock = @import("antfly_platform").time;
    const deadline = clock.monotonicNs() + std.time.ns_per_s;
    while (!store.portableImportPublicationInProgress() and clock.monotonicNs() < deadline) clock.yieldNow();
    try std.testing.expect(store.portableImportPublicationInProgress());
    try std.testing.expect(entry.pendingRevision() == null);
}

test "store snapshot import restores legacy and streaming v2 records" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Memory = @import("../mem_backend.zig").Backend;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var source_backend = Memory.init(a, .{});
    defer source_backend.close();
    var source = try docstore_mod.DocStore.openRuntime(a, try source_backend.runtimeStore(a, .{}));
    defer source.close();
    try source.put("key", "value");
    // One ALSMTBL3 logical snapshot written with the v11 encoder from
    // 86292a7974. Keep these bytes independent of today's table writer.
    const legacy_hex =
        "414c534d54424c330b0000000100000015000000000000000003000000050000006b6579" ++
        "76616c7565414c534d4f46463100001c00000041424c4f4f4d3101000000400000000a08" ++
        "00000008000080888888880100000000000000150000000000000001000000ffffffff03" ++
        "0000006b6579010000001c00000041424c4f4f4d3101000000400000000a080000000800" ++
        "008088888888010000000000000001000000000000001500000000000000e62a18530100" ++
        "0000ffffffff030000006b6579010000001400000041424c4f4f4d310100000000000000" ++
        "0a00000000010000001400000041424c4f4f4d3101000000000000000a00000000414c53" ++
        "4d494458330b000000000000002900000000000000d00000000000000001000000150000" ++
        "009c768ed7506c3b8f";
    const Format = enum { frozen, current, streaming };
    for ([_]Format{ .frozen, .current, .streaming }) |format| {
        const streaming = format == .streaming;
        if (format == .frozen) {
            var raw: [legacy_hex.len / 2]u8 = undefined;
            try tmp.dir.writeFile(io, .{ .sub_path = store_snapshot_file_name, .data = try std.fmt.hexToBytes(&raw, legacy_hex) });
        } else if (streaming) {
            var snapshot: LogicalPinnedStoreSnapshot = .{ .txn = try source.beginReadTxn() };
            defer snapshot.deinit();
            _ = try snapshot.materialize(a, io, root, .none);
        } else {
            const raw = try lsm_table_file.encodeAlloc(a, &.{.{ .key = "key", .value = "value" }});
            defer a.free(raw);
            try tmp.dir.writeFile(io, .{ .sub_path = store_snapshot_file_name, .data = raw });
        }
        var target_backend = Memory.init(a, .{});
        defer target_backend.close();
        var target = try docstore_mod.DocStore.openRuntime(a, try target_backend.runtimeStore(a, .{}));
        defer target.close();
        try std.testing.expectEqual(streaming, try importStoreSnapshotWithIo(a, io, &target, root, .none));
        var read = try target.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqualStrings("value", try read.get("key"));
    }
}
