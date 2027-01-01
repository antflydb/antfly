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

//! Storage-free facade for the compiled metadata-Raft apply/projection owner.
//! Each projection crosses as one owned control-plane JSON envelope; backend
//! transactions, cursors, and individual records remain inside the kernel.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const abi = @import("kernel_owner_abi");
const error_identity = @import("kernel_error_identity");
const contract = @import("../metadata/storage/raft_apply_contract.zig");
const metadata = @import("../metadata/domain.zig");
const metadata_incarnation = @import("antfly_local_sources").metadata_incarnation;
const metadata_table_manager = @import("../metadata/table_manager.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const metadata_reconciler = @import("../metadata/reconciler.zig");
const application = @import("../replication/application.zig");
const checkpoint_storage = @import("replication_checkpoint");
const extension_domain = @import("../extensions/mod.zig");
const restore_staging = @import("../metadata/restore_staging.zig");
const physical_metadata = @import("../metadata/storage/apply_store.zig");
const feed = @import("../metadata/changefeed_control.zig");
const source = @import("../metadata/source_control.zig");
const source_scope = @import("../metadata/source_scope_capture.zig");
const publication = @import("../metadata/pg_publication.zig");
const index_delivery = @import("../metadata/relational_index/delivery_journal.zig");
const sql_settings = @import("antfly_local_sources").system_catalog_settings;
const sql_policies = @import("antfly_local_sources").system_catalog_policies;
const fk_generation_publication = @import("../metadata/fk_generation_publication.zig");
const fk_initial_retirement_wire = @import("../metadata/fk_initial_retirement_wire.zig");

pub const RaftApplyStoreConfig = struct {
    borrowed_store: ?*@import("antfly_local_sources").storage_backend_erased.Store = null,
    require_protected_borrowed_store: bool = false,
    directory_keyring: ?physical_metadata.DirectoryKeyringOptions = null,
    root_dir: []const u8,
    map_size: usize = 16 * 1024 * 1024,
    no_sync: bool = false,
    read_only: bool = false,
    flush_threshold: usize = 64,
    context: ?*anyopaque = null,
};

pub const AppliedMetadataCheckpoint = contract.AppliedMetadataCheckpoint;
pub const TableTransitionFence = contract.TableTransitionFence;
pub const TableRestoreAdmission = contract.TableRestoreAdmission;
pub const TableDropProjection = contract.TableDropProjection;
pub const ProjectionSignalKind = contract.ProjectionSignalKind;
pub const ProjectionSignal = contract.ProjectionSignal;
pub const ProjectionListener = contract.ProjectionListener;
pub const CommittedKeySignal = contract.CommittedKeySignal;
pub const CommittedKeyListener = contract.CommittedKeyListener;

pub const MaintenanceStats = struct {
    mutable_bytes: u64 = 0,
    immutable_bytes: u64 = 0,
    total_run_bytes: u64 = 0,
    wal_retained_bytes: u64 = 0,
    wal_retained_segments: u64 = 0,
    active_readers: u64 = 0,
    obsolete_paths: u64 = 0,
    obsolete_paths_pinned_by_readers: u64 = 0,
    obsolete_paths_pinned_by_versions: u64 = 0,
    bulk_ingest_current_scan_clone_active_bytes: u64 = 0,
};

pub const CatalogProjectionSnapshot = contract.CatalogProjectionSnapshot;
pub const CatalogCursor = contract.CatalogCursor;

pub const LifecycleListenerRegistration = @import("../metadata/storage/raft_apply_contract.zig").LifecycleListenerRegistration;

const ListenerRegistration = struct {
    id: u64 = 0,
    projection: ?ProjectionListener = null,
    committed_key: ?CommittedKeyListener = null,
};

pub const RaftApplyStore = struct {
    frontier_admission: physical_metadata.FrontierAdmission = .{},
    alloc: std.mem.Allocator,
    handle: ?*anyopaque,
    listeners: std.ArrayListUnmanaged(*ListenerRegistration) = .empty,
    listeners_mutex: std.Io.Mutex = .init,
    hot_standby_adapter: ?*@import("metadata_hot_standby_adapter.zig").Adapter = null,
    pub fn openSessionRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64) !@import("antfly_local_sources").storage_backend_erased.ReadTxn {
        return @import("metadata_session_read_client.zig").open(alloc, self.handle, group);
    }

    pub const RestoreJobRow = struct {
        key: []u8,
        value: []u8,
    };

    pub fn init(alloc: std.mem.Allocator, cfg: RaftApplyStoreConfig) !RaftApplyStore {
        _ = cfg.map_size;
        _ = cfg.flush_threshold;
        var handle: ?*anyopaque = null;
        const request: abi.MetadataApplyOpenRequest = .{
            .no_sync = @intFromBool(cfg.no_sync),
            .read_only = @intFromBool(cfg.read_only),
            .require_protected_borrowed_store = @intFromBool(cfg.require_protected_borrowed_store),
            .context = cfg.context,
            .root_dir = .fromSlice(cfg.root_dir),
            .system_store = if (cfg.borrowed_store) |store| try @import("kernel_system_store_client.zig").nativeHandle(store) else null,
        };
        const status = if (cfg.directory_keyring) |keys|
            abi.antfly_metadata_apply_store_open_managed(&.{
                .base = request,
                .create_if_missing = @intFromBool(keys.create_if_missing),
                .owner = .fromSlice(keys.owner),
                .keyring_path = .fromSlice(keys.keyring_path),
            }, &handle)
        else
            abi.antfly_metadata_apply_store_open(&request, &handle);
        try statusToError(status);
        return .{
            .alloc = alloc,
            .handle = handle orelse return error.StorageKernelFailure,
        };
    }

    pub fn deinit(self: *RaftApplyStore) void {
        abi.antfly_metadata_apply_store_close(self.handle);
        if (self.hot_standby_adapter) |adapter| {
            adapter.io_impl.deinit();
            self.alloc.destroy(adapter);
        }
        for (self.listeners.items) |listener| self.alloc.destroy(listener);
        self.listeners.deinit(self.alloc);
        self.* = undefined;
    }

    fn bindMetadataAdmission(ptr: *anyopaque, group: u64) !@import("raft_engine").core.ProposalAdmission {
        const self: *RaftApplyStore = @ptrCast(@alignCast(ptr));
        return self.frontier_admission.bind(self, group);
    }

    pub fn snapshotBuilder(self: *RaftApplyStore) application.SnapshotBuilder {
        return .{ .ptr = self, .vtable = &.{
            .proposal_admission = bindMetadataAdmission,
            .build_snapshot = buildSnapshot,
            .prepare_snapshot = prepareSnapshot,
            .install_snapshot = installSnapshot,
            .apply_batch = applyBatch,
            .is_apply_retryable = isApplyRetryable,
        } };
    }

    fn applyBatch(ptr: *anyopaque, batch: application.ApplyBatch) !void {
        const self: *RaftApplyStore = @ptrCast(@alignCast(ptr));
        // A batch can durably commit an earlier relation-proof cut. The
        // next call may carry only the remaining suffix, so refresh the
        // local admission fence even when the ABI reports a later failure.
        errdefer self.frontier_admission.afterApply(self, batch.group_id, 0, null);
        try statusToError(abi.antfly_metadata_apply_store_apply_batch(self.handle, &.{
            .group_id = batch.group_id,
            .commit_index = batch.commit_index,
            .entries = .fromSlice(batch.entries_bytes),
        }));
        self.frontier_admission.afterApply(self, batch.group_id, batch.commit_index, batch.entries_bytes);
    }

    pub fn enrollQuePaxaGroup(self: *RaftApplyStore, group: u64) !void {
        try statusToError(abi.antfly_metadata_apply_store_enroll_quepaxa_group(self.handle, &.{ .group_id = group }));
    }

    pub fn applyQuePaxaEntry(self: *RaftApplyStore, group: u64, index: u64, entries: []const u8, prior: [32]u8, next: [32]u8) !void {
        try statusToError(abi.antfly_metadata_apply_store_apply_quepaxa_entry(self.handle, &.{
            .group_id = group,
            .commit_index = index,
            .entries = .fromSlice(entries),
        }, &prior, &next));
        self.frontier_admission.afterApply(self, group, index, entries);
    }

    fn isApplyRetryable(_: *anyopaque, _: u64, err: anyerror) bool {
        return err == error.CatalogPublicationProofPending;
    }

    fn buildSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        const self: *RaftApplyStore = @ptrCast(@alignCast(ptr));
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_build_snapshot(self.handle, &.{
            .group_id = group_id,
        }, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try alloc.dupe(u8, response.slice());
    }

    pub fn installQuePaxaSnapshot(self: *RaftApplyStore, _: std.mem.Allocator, group: u64, index: u64, bytes: []const u8, prior: ?[32]u8, next: [32]u8) !void {
        try statusToError(abi.antfly_metadata_apply_store_install_quepaxa_snapshot(self.handle, &.{
            .group_id = group,
            .commit_index = index,
            .snapshot = .fromSlice(bytes),
        }, if (prior) |*p| p else null, &next));
        self.frontier_admission.afterApply(self, group, 0, null);
    }

    fn installSnapshot(
        ptr: *anyopaque,
        _: std.mem.Allocator,
        group_id: u64,
        commit_index: u64,
        snapshot: []const u8,
    ) !void {
        const self: *RaftApplyStore = @ptrCast(@alignCast(ptr));
        try statusToError(abi.antfly_metadata_apply_store_install_snapshot(self.handle, &.{
            .group_id = group_id,
            .commit_index = commit_index,
            .snapshot = .fromSlice(snapshot),
        }));
        self.frontier_admission.afterApply(self, group_id, 0, null);
    }

    const PreparedSnapshot = struct {
        handle: ?*anyopaque,

        fn source(self: *PreparedSnapshot) checkpoint_storage.Pin {
            return .{ .ptr = self, .vtable = &.{
                .materialize = materialize,
                .cancel = cancel,
                .deinit = destroy,
            } };
        }

        fn materialize(ptr: *anyopaque, alloc: std.mem.Allocator) !checkpoint_storage.Materialization {
            const self: *PreparedSnapshot = @ptrCast(@alignCast(ptr));
            var response: abi.OwnedBytes = .{};
            try statusToError(abi.antfly_metadata_apply_prepared_snapshot_materialize(self.handle, &response));
            defer abi.antfly_storage_owner_buffer_destroy(&response);
            return .{ .bytes = try alloc.dupe(u8, response.slice()) };
        }

        fn cancel(ptr: *anyopaque) void {
            const self: *PreparedSnapshot = @ptrCast(@alignCast(ptr));
            std.debug.assert(abi.antfly_metadata_apply_prepared_snapshot_cancel(self.handle) == .ok);
        }

        fn destroy(ptr: *anyopaque) void {
            const self: *PreparedSnapshot = @ptrCast(@alignCast(ptr));
            abi.antfly_metadata_apply_prepared_snapshot_destroy(self.handle);
            std.heap.page_allocator.destroy(self);
        }
    };

    fn prepareSnapshot(ptr: *anyopaque, group_id: u64, applied_index: u64) !?checkpoint_storage.Pin {
        const self: *RaftApplyStore = @ptrCast(@alignCast(ptr));
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_metadata_apply_store_prepare_snapshot(self.handle, &.{
            .group_id = group_id,
            .applied_index = applied_index,
        }, &handle));
        const value = handle orelse return null;
        errdefer abi.antfly_metadata_apply_prepared_snapshot_destroy(value);
        const prepared = try std.heap.page_allocator.create(PreparedSnapshot);
        prepared.* = .{ .handle = value };
        return prepared.source();
    }

    fn projection(self: *RaftApplyStore, comptime T: type, request: abi.MetadataProjectionRequest) !T {
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &request, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return record_reader.parseFromSliceLeaky(T, self.alloc, response.slice(), .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch |err| switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            else => error.StorageKernelFailure,
        };
    }

    fn parsedProjection(self: *RaftApplyStore, comptime T: type, alloc: std.mem.Allocator, request: abi.MetadataProjectionRequest) !?std.json.Parsed(T) {
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &request, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (std.mem.eql(u8, response.slice(), "null")) return null;
        return try record_reader.parseFromSlice(T, alloc, response.slice(), .{ .allocate = .alloc_always });
    }

    pub fn bindHotStandby(self: *RaftApplyStore, gate: ?@import("antfly_local_sources").storage_db_replication_contract.WriteGate, mirror: ?@import("antfly_local_sources").storage_db_replication_contract.AsyncEffectMirror) !void {
        const Adapter = @import("metadata_hot_standby_adapter.zig").Adapter;
        const next = try self.alloc.create(Adapter);
        errdefer self.alloc.destroy(next);
        next.* = .{ .alloc = self.alloc, .io_impl = std.Io.Threaded.init(self.alloc, .{}), .gate = gate, .mirror = mirror };
        errdefer next.io_impl.deinit();
        const port = next.asPort();
        try statusToError(abi.antfly_metadata_apply_store_bind_ha(self.handle, &.{ .port = &port }));
        if (self.hot_standby_adapter) |old| {
            old.io_impl.deinit();
            self.alloc.destroy(old);
        }
        self.hot_standby_adapter = next;
    }
    pub fn pollHotStandbyOutbox(self: *RaftApplyStore) !void {
        _ = try self.projection(bool, .{ .kind = .poll_ha_outbox });
    }
    pub fn flushHotStandbyOutbox(self: *RaftApplyStore) !void {
        _ = try self.projection(bool, .{ .kind = .flush_ha_outbox });
    }
    pub fn applyHotStandbyRecord(self: *RaftApplyStore, record: @import("antfly_local_sources").storage_db_replication_record.RecordView) !void {
        const bytes = try @import("antfly_local_sources").storage_db_replication_record.encodeAlloc(self.alloc, record);
        defer self.alloc.free(bytes);
        _ = try self.projection(bool, .{ .kind = .apply_ha_record, .key = .fromSlice(bytes) });
    }
    pub fn exportHotStandbyCheckpoint(self: *RaftApplyStore, io: std.Io, path: []const u8) !@import("hot_standby/metadata_effects.zig").CheckpointArtifact {
        _ = io; // IO is performed by the owning native metadata runtime.
        return self.projection(@import("hot_standby/metadata_effects.zig").CheckpointArtifact, .{ .kind = .export_ha_checkpoint, .key = .fromSlice(path) });
    }
    pub fn exportProtectedHotStandbyCheckpoint(self: *RaftApplyStore, io: std.Io, path: []const u8, generation: []const u8, keyring_path: []const u8) !@import("hot_standby/metadata_effects.zig").CheckpointArtifact {
        _ = io;
        return self.catalogProjection(@import("hot_standby/metadata_effects.zig").CheckpointArtifact, self.alloc, 0, .{ .export_protected_ha_checkpoint = .{
            .path = path,
            .generation = generation,
            .keyring_path = keyring_path,
        } });
    }
    pub fn copyHotStandbyCheckpoint(self: *RaftApplyStore, io: std.Io, donor: *RaftApplyStore) !void {
        _ = io;
        try statusToError(abi.antfly_metadata_apply_store_copy_ha_checkpoint(self.handle, donor.handle));
    }
    pub fn importHotStandbyCheckpoint(self: *RaftApplyStore, io: std.Io, path: []const u8, size_bytes: u64) !void {
        _ = io;
        _ = try self.projection(bool, .{ .kind = .import_ha_checkpoint, .key = .fromSlice(path), .arg0 = size_bytes });
    }
    pub fn migrateStandaloneRestoreJobs(self: *RaftApplyStore, rows: []const RestoreJobRow) !void {
        var encoded: std.Io.Writer.Allocating = .init(self.alloc);
        defer encoded.deinit();
        var stream: std.json.Stringify = .{ .writer = &encoded.writer, .options = .{} };
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(rows, &stream);
        _ = try self.projection(bool, .{ .kind = .migrate_standalone_restore_jobs, .key = .fromSlice(encoded.written()) });
    }

    pub fn getBackupCohort(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, job_id: u64) !?[]u8 {
        return self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .backup_cohort, .group_id = group_id, .arg0 = job_id });
    }
    pub fn getLakeIndexLifecycle(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64) ![]u8 {
        return self.projectionWithAllocator([]u8, alloc, .{ .kind = .lake_index_lifecycle, .group_id = group_id, .arg0 = table_id });
    }
    pub fn getLakeSourceOwner(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64) ![]u8 {
        return self.projectionWithAllocator([]u8, alloc, .{ .kind = .lake_source_owner, .group_id = group_id, .arg0 = table_id });
    }
    pub fn lakeIndexLifecycleWork(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, after: ?u64) ![]u8 {
        return self.projectionWithAllocator([]u8, alloc, .{ .kind = .lake_index_lifecycle_work, .group_id = group_id, .arg0 = after orelse 0, .arg1 = @intFromBool(after != null) });
    }
    pub fn getBackupCohortProgress(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, job_id: u64) !?[]u8 {
        return self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .backup_cohort_progress, .group_id = group_id, .arg0 = job_id });
    }
    pub fn listBackupCohorts(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, after: ?[]const u8, limit: usize) ![]@import("antfly_local_sources").storage_docstore.OwnedKVPair {
        return self.projectionWithAllocator([]@import("antfly_local_sources").storage_docstore.OwnedKVPair, alloc, .{ .kind = .backup_cohorts, .group_id = group_id, .arg0 = limit, .arg1 = @intFromBool(after != null), .key = .fromSlice(after orelse "") });
    }
    pub fn loadRestoreStaging(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, id: restore_staging.Id) !?std.json.Parsed(restore_staging.Job) {
        return self.parsedProjection(restore_staging.Job, alloc, .{ .kind = .restore_staging_job, .group_id = group_id, .key = .fromSlice(&id) });
    }
    pub fn loadRestoreStagingForOwner(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, owner_group: u64) !?std.json.Parsed(restore_staging.Job) {
        return self.parsedProjection(restore_staging.Job, alloc, .{ .kind = .restore_staging_owner_job, .group_id = group_id, .arg0 = owner_group });
    }
    pub fn loadRestoreStagingProgress(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, id: restore_staging.Id) !?restore_staging.Progress {
        return self.projectionWithAllocator(?restore_staging.Progress, alloc, .{ .kind = .restore_staging_progress, .group_id = group_id, .key = .fromSlice(&id) });
    }
    pub fn restoreStagingAuthorityAllowed(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, id: restore_staging.Id, node_id: u64, owner_group: ?u64) !bool {
        if (owner_group == 0) return false;
        return self.projectionWithAllocator(bool, alloc, .{ .kind = .restore_staging_authority_allowed, .group_id = group_id, .key = .fromSlice(&id), .arg0 = node_id, .arg1 = owner_group orelse 0 });
    }
    pub fn loadRestoreStagingReceipt(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, id: restore_staging.Id, state: restore_staging.State, owner_group: u64) !?[]u8 {
        return self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .restore_staging_receipt, .group_id = group_id, .key = .fromSlice(&id), .arg0 = @backingInt(state), .arg1 = owner_group });
    }
    pub fn loadRestoreStagingReceiptIdentity(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, id: restore_staging.Id, phase: restore_staging.State, owner: u64) !?[]u8 {
        return self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .restore_staging_receipt, .group_id = group, .key = .fromSlice(&id), .arg0 = @as(u64, @backingInt(phase)) | restore_staging.receipt_identity_projection_flag, .arg1 = owner });
    }
    pub fn captureProvisioningCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !restore_staging.ProvisioningProjection {
        return self.projectionWithAllocator(restore_staging.ProvisioningProjection, alloc, .{ .kind = .provisioning_catalog, .group_id = group_id });
    }
    pub fn captureReconciliationCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !contract.ReconciliationCatalog {
        return self.projectionWithAllocator(contract.ReconciliationCatalog, alloc, .{ .kind = .provisioning_catalog, .group_id = group_id, .arg0 = 2 });
    }
    pub fn capturePrivateProvisioningCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !restore_staging.ProvisioningProjection {
        return self.projectionWithAllocator(restore_staging.ProvisioningProjection, alloc, .{ .kind = .provisioning_catalog, .group_id = group_id, .arg0 = 1 });
    }
    pub fn initialGroupReservation(self: *RaftApplyStore, metadata_group_id: u64, range_group_id: u64) !?fk_generation_publication.InitialGroupReservation {
        return self.projection(?fk_generation_publication.InitialGroupReservation, .{
            .kind = .fk_initial_group_reservation,
            .group_id = metadata_group_id,
            .arg0 = range_group_id,
        });
    }
    pub fn getRelationalTopologyProtocolActivationVersion(self: *RaftApplyStore, group_id: u64) !u16 {
        return self.projection(u16, .{ .kind = .relational_topology_protocol_activation_version, .group_id = group_id });
    }
    pub fn getSchemaReaderFloor(self: *RaftApplyStore, group_id: u64) !metadata_table_manager.SchemaReaderFloor {
        return self.catalogProjection(metadata_table_manager.SchemaReaderFloor, self.alloc, group_id, .schema_reader_floor);
    }
    pub fn resolveTableCreateIdentity(self: *RaftApplyStore, group_id: u64, initial: u64) !u64 {
        return self.projection(u64, .{ .kind = .resolve_table_create_identity, .group_id = group_id, .arg0 = initial });
    }
    pub fn applyStandaloneCommand(self: *RaftApplyStore, group_id: u64, command: physical_metadata.TransitionCommand) !void {
        defer if (command == .prepare_statement_timeline or command == .activate_statement_timeline) self.frontier_admission.afterApply(self, group_id, 0, null);
        const encoded = try physical_metadata.encodeTransitionCommand(self.alloc, command);
        defer self.alloc.free(encoded);
        _ = try self.projection(bool, .{ .kind = .standalone_command, .group_id = group_id, .key = .fromSlice(encoded) });
    }
    pub fn loadStandaloneCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator) !?[]u8 {
        return self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .standalone_catalog });
    }
    pub fn loadStandaloneCatalogSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator) !?[]u8 {
        return self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .standalone_catalog, .arg0 = 1 });
    }
    pub fn exportStandalonePortableCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator) ![]u8 {
        return self.catalogProjection([]u8, alloc, @import("antfly_local_sources").common_group_ids.main_metadata_group_id, .{ .catalog_export_standalone_portable = {} });
    }
    pub fn standaloneRevision(self: *RaftApplyStore) !u64 {
        return self.projection(u64, .{ .kind = .standalone_revision });
    }
    pub const StandaloneRevisionState = contract.StandaloneRevisionState;
    pub fn standaloneRevisionState(self: *RaftApplyStore) !StandaloneRevisionState {
        return self.catalogProjection(StandaloneRevisionState, self.alloc, 0, .standalone_revision_state);
    }
    pub fn replaceStandaloneCatalog(self: *RaftApplyStore, group_id: u64, expected_revision: u64, tables: []const metadata.TableRecord, ranges: []const metadata.RangeRecord, auxiliary_json: []const u8) !void {
        return self.updateStandaloneCatalog(group_id, expected_revision, .{ .replace = true, .tables = tables, .ranges = ranges, .auxiliary_json = auxiliary_json });
    }

    pub fn updateStandaloneCatalog(self: *RaftApplyStore, group_id: u64, expected_revision: u64, update: contract.StandaloneCatalogUpdate) !void {
        var encoded: std.Io.Writer.Allocating = .init(self.alloc);
        defer encoded.deinit();
        var stream: std.json.Stringify = .{ .writer = &encoded.writer, .options = .{} };
        try @import("antfly_local_sources").storage_db_relational_integrity_json.writeCompact(update, &stream);
        _ = try self.projection(bool, .{ .kind = .replace_standalone_catalog, .group_id = group_id, .arg0 = expected_revision, .key = .fromSlice(encoded.written()) });
    }

    fn projectionWithAllocator(self: *RaftApplyStore, comptime T: type, alloc: std.mem.Allocator, request: abi.MetadataProjectionRequest) !T {
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &request, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return record_reader.parseFromSliceLeaky(T, alloc, response.slice(), .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch |err| switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            else => error.StorageKernelFailure,
        };
    }

    pub fn ownerReadiness(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/api.zig").OwnerReadinessRequest, budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget) !@import("../metadata/api.zig").OwnerReadiness {
        return self.controlledProjection(@import("../metadata/api.zig").OwnerReadiness, alloc, group_id, .{ .owner_readiness = request }, budget);
    }

    const StatementBase = @import("../metadata/storage/statement_activation.zig").Base;
    const ProjectionBudget = @import("antfly_local_sources").api_routing_budget.RoutingBudget;

    pub fn statementProtocol(self: *RaftApplyStore, group: u64, budget: ProjectionBudget) !contract.StatementProtocolObservation {
        return self.controlledProjection(contract.StatementProtocolObservation, self.alloc, group, .statement_protocol, budget);
    }

    pub fn statementBase(self: *RaftApplyStore, group: u64, incarnation: [32]u8, table: u64, ids: []const u64, ranges: []StatementBase.Range, budget: ProjectionBudget) !?StatementBase {
        if (ids.len == 0 or ids.len > 4096 or ids.len != ranges.len) return null;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        var base = try self.controlledProjection(?StatementBase, arena.allocator(), group, .{ .statement_base = .{ .incarnation = incarnation, .table = table, .ids = ids } }, budget) orelse return null;
        if (base.ranges.len != ids.len) return error.StorageKernelFailure;
        for (ids, base.ranges) |id, entry| if (id != entry.group) return error.StorageKernelFailure;
        @memcpy(ranges, base.ranges);
        base.ranges = ranges;
        return base;
    }

    pub fn statementSignerPin(self: *RaftApplyStore, group: u64, claim: @import("../metadata/storage/statement_activation.zig").SignerClaim, budget: ProjectionBudget) !?@import("../metadata/storage/statement_activation.zig").StatementPin {
        return self.controlledProjection(?@import("../metadata/storage/statement_activation.zig").StatementPin, self.alloc, group, .{ .statement_signer_pin = claim }, budget);
    }

    pub fn verifyStatementOwner(self: *RaftApplyStore, group: u64, table: u64, shard: u64, challenge: [32]u8, proof: @import("../metadata/storage/statement_activation.zig").OwnerProof, budget: ProjectionBudget) !void {
        const status = try self.controlledProjection(contract.StatementOwnerStatus, self.alloc, group, .{ .statement_owner_proof = .{
            .table = table,
            .shard = shard,
            .challenge = challenge,
            .proof = &proof,
        } }, budget);
        switch (status) {
            .verified => {},
            .invalid => return error.InvalidTimelineOwner,
            .enrollment_required => return error.StatementStoreRootEnrollmentRequired,
        }
    }

    pub fn requireStatementActivation(self: *RaftApplyStore, group: u64, intent: @import("../metadata/storage/statement_activation.zig").Intent, budget: ProjectionBudget) !void {
        const receipt = @import("../metadata/storage/statement_activation.zig").Receipt.from(intent).encode();
        if (!try self.controlledProjection(bool, self.alloc, group, .{ .statement_activation_matches = .{ .table = intent.table, .receipt = receipt } }, budget))
            return error.InvalidTableTransitionFence;
    }

    pub fn nextFreshStatement(self: *RaftApplyStore, group: u64, after: *u64, budget: ProjectionBudget) !?u64 {
        return self.statementPage(group, after, .{ .statement_fresh_page = after.* }, budget);
    }

    pub fn nextDecidedStatementSplit(self: *RaftApplyStore, group: u64, after: *u64, budget: ProjectionBudget) !?u64 {
        return self.statementPage(group, after, .{ .statement_split_page = after.* }, budget);
    }

    const StatementSplit = @import("../metadata/storage/statement_activation.zig").Split;

    pub fn statementSplitBase(self: *RaftApplyStore, group: u64, table: u64, ids: []const u64, ranges: []StatementBase.Range, budget: ProjectionBudget) !?contract.StatementSplitBase {
        if (ids.len == 0 or ids.len > 4096 or ids.len != ranges.len) return null;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const input = contract.CatalogProjectionRequest{ .statement_split_base = .{ .table = table, .ids = ids } };
        var base = try self.controlledProjection(?contract.StatementSplitBase, arena.allocator(), group, input, budget) orelse return null;
        if (base.ranges.len != ids.len) return error.StorageKernelFailure;
        for (ids, base.ranges) |id, item| if (item.group != id) return error.StorageKernelFailure;
        const activation = @import("../metadata/storage/statement_activation.zig");
        const receipt = try activation.Receipt.read(&base.receipt) orelse return error.StorageKernelFailure;
        if (receipt.table != table or !std.meta.eql(receipt.digest, activation.Intent.cutDigest(receipt.incarnation, receipt.definition, group, table, receipt.generation, receipt.baseline, base.ranges))) return error.StorageKernelFailure;
        @memcpy(ranges, base.ranges);
        base.ranges = ranges;
        return base;
    }

    pub fn pendingStatementFreeze(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, table: u64, budget: ProjectionBudget) !?[]u8 {
        var response = try self.controlledProjection(abi.OwnedBytes, self.alloc, group, .{ .statement_split_freeze = table }, budget);
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len == 0) return null;
        const bytes = response.slice();
        if (bytes.len > 4 * 1024 * 1024 or !StatementSplit.Freeze.hasHeader(bytes)) return error.StorageKernelFailure;
        return try alloc.dupe(u8, bytes);
    }

    pub fn decidedStatementSplit(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, table: u64, budget: ProjectionBudget) !?[]u8 {
        var response = try self.controlledProjection(abi.OwnedBytes, self.alloc, group, .{ .statement_split_decision = table }, budget);
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len == 0) return null;
        const bytes = response.slice();
        if (bytes.len > 4 * 1024 * 1024 or !StatementSplit.Decision.hasHeader(bytes)) return error.StorageKernelFailure;
        return try alloc.dupe(u8, bytes);
    }

    pub fn statementSplitDelivery(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, table: u64, receiver: u64, expected: [32]u8, budget: ProjectionBudget) !StatementSplit.Delivery {
        var response = try self.controlledProjection(abi.OwnedBytes, self.alloc, group, .{ .statement_split_delivery = .{ .table = table, .receiver = receiver, .expected = expected } }, budget);
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        try budget.checkpoint();
        return StatementSplit.Delivery.decodeProjection(alloc, response.slice(), expected);
    }

    pub fn statementSplitParents(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, input: @FieldType(contract.CatalogProjectionRequest, "statement_split_parents"), budget: ProjectionBudget) !?[]const @import("../metadata/storage/statement_activation.zig").SplitParent {
        const Parent = @import("../metadata/storage/statement_activation.zig").SplitParent;
        var scratch = std.heap.ArenaAllocator.init(self.alloc);
        defer scratch.deinit();
        const parents = try self.controlledProjection(?[]const Parent, scratch.allocator(), group, .{ .statement_split_parents = input }, budget) orelse return null;
        if (parents.len != input.ids.len) return error.StorageKernelFailure;
        for (parents, input.ids) |parent, id| if (parent.group != id) return error.StorageKernelFailure;
        return try alloc.dupe(Parent, parents);
    }

    pub fn statementSplitBasis(self: *RaftApplyStore, group: u64, table: u64, budget: ProjectionBudget) !?contract.SplitBasis {
        return self.controlledProjection(?contract.SplitBasis, self.alloc, group, .{ .statement_split_basis = table }, budget);
    }

    pub fn statementSplitMatches(self: *RaftApplyStore, group: u64, expected: contract.StatementSplitStepCheck, budget: ProjectionBudget) !bool {
        return self.controlledProjection(bool, self.alloc, group, .{ .statement_split_matches = expected }, budget);
    }

    pub fn statementSplitPublished(self: *RaftApplyStore, group: u64, table: u64, decision: [32]u8, budget: ProjectionBudget) !bool {
        return self.controlledProjection(bool, self.alloc, group, .{ .statement_split_published = .{ .table = table, .decision = decision } }, budget);
    }

    fn statementPage(self: *RaftApplyStore, group: u64, after: *u64, request: contract.CatalogProjectionRequest, budget: ProjectionBudget) !?u64 {
        const page = try self.controlledProjection(contract.PendingStatementPage, self.alloc, group, request, budget);
        if (page.table) |table| if (table == 0 or table != page.after) return error.StorageKernelFailure;
        after.* = page.after;
        return page.table;
    }

    pub fn statementPageMatches(self: *RaftApplyStore, group: u64, bytes: []const u8, budget: ProjectionBudget) !bool {
        try budget.checkpoint();
        const probe = try @import("../metadata/storage/statement_evidence.zig").PageProbe.init(group, bytes);
        return self.controlledProjection(bool, self.alloc, group, .{ .statement_page_matches = probe }, budget);
    }

    pub fn statementPreparationMatches(self: *RaftApplyStore, group: u64, check: contract.StatementPreparationCheck, budget: ProjectionBudget) !bool {
        return self.controlledProjection(bool, self.alloc, group, .{ .statement_preparation_matches = check }, budget);
    }

    pub fn getStatementPreparationForInstall(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, selection: contract.StatementPreparationSelection, budget: ProjectionBudget) !?[]u8 {
        // Already validated inside one projection. Return the original bytes
        // without JSON-escaping the full range vector across the owner ABI.
        var response = try self.controlledProjection(abi.OwnedBytes, self.alloc, group, .{ .statement_preparation_for_install = selection }, budget);
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len == 0) return null;
        if (response.len > @import("../metadata/storage/statement_activation.zig").max_encoded_bytes) return error.StorageKernelFailure;
        return try alloc.dupe(u8, response.slice());
    }

    pub fn getStatementPreparationWithBudget(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, table: u64, budget: ProjectionBudget) !?[]u8 {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const bytes = try self.controlledProjection(?[]u8, arena.allocator(), group, .{ .statement_preparation = table }, budget) orelse return null;
        return try alloc.dupe(u8, bytes);
    }

    fn controlledProjection(self: *RaftApplyStore, comptime T: type, alloc: std.mem.Allocator, group_id: u64, request: contract.CatalogProjectionRequest, budget: ProjectionBudget) !T {
        try budget.checkpoint();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(budget);
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(bytes);
        const input = abi.MetadataProjectionRequest{
            .kind = .system_catalog,
            .group_id = group_id,
            .key = .fromSlice(bytes),
            .control = .{ .execution_deadline_ns = deadline orelse 0, .has_execution_deadline = @intFromBool(deadline != null), .cancellation_ctx = @ptrCast(@constCast(&budget.cancellation)), .cancellation_fn = Callback.cancelled },
        };
        if (T == abi.OwnedBytes) {
            var raw: abi.OwnedBytes = .{};
            try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &input, &raw));
            errdefer abi.antfly_storage_owner_buffer_destroy(&raw);
            try budget.checkpoint();
            return raw;
        }
        // JSON may allocate temporary base64 strings even when the decoded
        // value contains only inline arrays. Discard the decoder's scratch
        // before returning these value projections, including on cancellation.
        const pin = @import("../metadata/storage/statement_activation.zig").StatementPin;
        const result = if (T == ?pin or T == ?contract.SplitBasis or T == contract.StatementProtocolObservation) blk: {
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            break :blk try self.projectionWithAllocator(T, scratch.allocator(), input);
        } else try self.projectionWithAllocator(T, alloc, input);
        try budget.checkpoint();
        return result;
    }

    pub fn decisionAdmission(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/api.zig").DecisionAdmissionRequest, budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget) !@import("../metadata/api.zig").DecisionAdmission {
        try budget.checkpoint();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(budget);
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .decision_admission = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator(@import("../metadata/api.zig").DecisionAdmission, alloc, .{
            .kind = .system_catalog,
            .group_id = group_id,
            .key = .fromSlice(bytes),
            .control = .{ .execution_deadline_ns = deadline orelse 0, .has_execution_deadline = @intFromBool(deadline != null), .cancellation_ctx = @ptrCast(@constCast(&budget.cancellation)), .cancellation_fn = Callback.cancelled },
        });
        try budget.checkpoint();
        return result;
    }

    pub fn ownerReadinessTransitions(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/api.zig").OwnerReadinessRequest, budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget) ![]@import("../metadata/api.zig").OwnerTransitionCheck {
        try budget.checkpoint();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(budget);
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .owner_readiness_transitions = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]@import("../metadata/api.zig").OwnerTransitionCheck, alloc, .{
            .kind = .system_catalog,
            .group_id = group_id,
            .key = .fromSlice(bytes),
            .control = .{ .execution_deadline_ns = deadline orelse 0, .has_execution_deadline = @intFromBool(deadline != null), .cancellation_ctx = @ptrCast(@constCast(&budget.cancellation)), .cancellation_fn = Callback.cancelled },
        });
        errdefer alloc.free(result);
        try budget.checkpoint();
        return result;
    }

    pub fn readControlStores(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, groups: []const u64) ![]metadata.StoreRecord {
        return self.catalogProjection([]metadata.StoreRecord, alloc, group_id, .{ .read_control_stores = groups });
    }
    pub fn readStore(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, store_id: u64, reports: bool) !?metadata.StoreRecord {
        return self.catalogProjection(?metadata.StoreRecord, alloc, group_id, .{ .read_store = .{ .store_id = store_id, .reports = reports } });
    }
    pub fn readStoreGroupFacts(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, store_id: u64) !?metadata.StoreRecord {
        return self.catalogProjection(?metadata.StoreRecord, alloc, group_id, .{ .read_store_group_facts = store_id });
    }
    pub fn readStoreReportTargetsWithRuntime(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, update: store_report_update.Update, include_runtime: bool) !?metadata.StoreRecord {
        var ids: std.ArrayListUnmanaged(u64) = .empty;
        defer ids.deinit(alloc);
        if (update.base != null) {
            for (update.report.group_statuses) |item| try ids.append(alloc, item.group_id);
            for (update.report.runtime_statuses) |item| try ids.append(alloc, item.group_id);
            try ids.appendSlice(alloc, update.removed_groups);
        }
        return self.catalogProjection(?metadata.StoreRecord, alloc, group_id, .{ .read_store_report_targets = .{ .store_id = update.report.store_id, .group_ids = ids.items, .full = update.base == null, .include_runtime = include_runtime } });
    }
    pub fn graphAuthority(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/server_call.zig").GraphAuthority) !@import("../system_catalog/server_call.zig").GraphAuthorityResult {
        return self.catalogProjection(@import("../system_catalog/server_call.zig").GraphAuthorityResult, alloc, group_id, .{ .catalog_graph_authority = request });
    }
    pub fn policyCreateHasCapacity(self: *RaftApplyStore, group_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, group_id, .policy_create_has_capacity);
    }

    pub fn requireMetadataIncarnation(self: *RaftApplyStore, group: u64, expected: ?[32]u8) !void {
        const incarnation = expected orelse return;
        const actual = (try self.getMetadataIncarnation(group)) orelse return error.CatalogGenerationChanged;
        if (!std.mem.eql(u8, &incarnation, &actual)) return error.CatalogGenerationChanged;
    }

    pub fn policyDefinitionRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.PolicyRead) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_policy_definition = request });
    }
    pub fn systemCatalogRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.Read) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_read = request });
    }
    pub fn exportSystemCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_export = {} });
    }
    pub fn captureHotStandbyCatalogCheckpoint(self: *RaftApplyStore, alloc: std.mem.Allocator, io: std.Io, group_id: u64, path: []const u8) !@import("../system_catalog/projection.zig").CatalogCheckpoint {
        _ = io; // The native owner performs filesystem IO on its runtime.
        return self.catalogProjection(@import("../system_catalog/projection.zig").CatalogCheckpoint, alloc, group_id, .{ .catalog_checkpoint = path });
    }
    pub fn captureProtectedHotStandbyCatalogCheckpoint(self: *RaftApplyStore, alloc: std.mem.Allocator, io: std.Io, group_id: u64, path: []const u8, generation: []const u8, keyring_path: []const u8) !@import("../system_catalog/projection.zig").CatalogCheckpoint {
        _ = io;
        return self.catalogProjection(@import("../system_catalog/projection.zig").CatalogCheckpoint, alloc, group_id, .{ .protected_catalog_checkpoint = .{
            .path = path,
            .generation = generation,
            .keyring_path = keyring_path,
        } });
    }
    pub fn projectHotStandbyCheckpointCatalog(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, checkpoint: @import("hot_standby/metadata_effects.zig").CheckpointArtifact) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_checkpoint_projection = checkpoint });
    }
    pub fn sqlPopulationLineage(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/server_call.zig").SqlPopulationLineageRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_population_lineage = request });
    }

    pub fn sqlSnapshotCohort(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/server_call.zig").SqlSnapshotCohortRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_snapshot_cohort = request });
    }
    pub fn listSystemCatalogTables(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.TableList) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_list_tables = request });
    }
    pub fn listPublishedSystemCatalogTables(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.TableList) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_list_published_tables = request });
    }
    pub fn systemCatalogMeta(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !system_catalog.Meta {
        return self.catalogProjection(system_catalog.Meta, alloc, group_id, .{ .catalog_meta = {} });
    }
    pub fn systemCatalogAdmission(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.Mutation) !contract.CatalogAdmission {
        return self.catalogProjection(contract.CatalogAdmission, alloc, group_id, .{ .catalog_admission = request });
    }
    pub fn systemCatalogAdmissionWithBinding(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.Mutation, binding: ?system_catalog.RelationMutationGuard) !contract.CatalogAdmission {
        if (binding) |guard| return self.catalogProjection(contract.CatalogAdmission, alloc, group_id, .{ .catalog_admission_bound = .{ .mutation = request, .binding_guard = guard } });
        return self.systemCatalogAdmission(alloc, group_id, request);
    }
    pub fn sqlCollationSnapshot(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("antfly_local_sources").sql_catalog.collations.SnapshotRequest) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, a, group, .{ .sql_collation_snapshot = request });
    }
    pub fn sqlSelinuxAuthority(self: *RaftApplyStore, group: u64) !@import("../system_catalog/storage.zig").SelinuxAuthorityState {
        return self.catalogProjection(@import("../system_catalog/storage.zig").SelinuxAuthorityState, self.alloc, group, .{ .catalog_selinux_authority = {} });
    }
    pub fn prepareSqlSecurityLabel(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../system_catalog/catalog_mutations.zig").Preparation) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .catalog_security_label_prepare = request });
    }
    pub fn prepareSystemCatalogResult(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, command: contract.SystemCatalogCommand) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_prepare = command });
    }
    pub fn prepareColumnSequenceHandoffs(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/column_sequence_handoff.zig").Request) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .catalog_column_sequence_handoffs = request });
    }
    pub fn bindTableColumnSequences(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, command: contract.SystemCatalogCommand) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_bind_column_sequences = command });
    }
    pub fn sqlSequenceAdmissionHead(self: *RaftApplyStore, group_id: u64) !u64 {
        return self.catalogProjection(u64, self.alloc, group_id, .{ .sql_sequence_admission_head = {} });
    }
    pub fn getSqlIndexAnnotations(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("antfly_local_sources").system_catalog_domain.object_annotations.IndexDescriptionsRead) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .sql_index_annotations = request });
    }
    pub fn validateRelationReplacement(self: *RaftApplyStore, group: u64, guard: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard, expected: metadata.TableRecord, replacement: metadata.TableRecord) !void {
        const ready = try self.catalogProjection(bool, self.alloc, group, .{ .relation_replacement_check = .{ .guard = guard, .expected = expected, .replacement = replacement } });
        if (!ready) return error.InvalidCatalogRecord;
    }
    pub fn getSqlObjectAnnotation(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("antfly_local_sources").system_catalog_domain.ObjectAnnotationRead) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .sql_object_annotation = request });
    }
    /// The real metadata owner captures policy source, capability and layout
    /// in one read transaction. This facade transports its owned control result;
    /// it never prepares catalog state from a local mirror or imports storage.
    pub fn prepareTriggerPolicySchema(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, before: metadata.TableRecord, after: *metadata.TableRecord) !?sql_policies.SchemaPair {
        if (before.table_id != after.table_id or !std.mem.eql(u8, before.name, after.name)) return error.InvalidCatalogMutation;
        const prepared = try self.catalogProjection(contract.TriggerPolicySchemaPreparation, alloc, group, .{ .trigger_policy_schema = .{ .before = before, .after = after.* } });
        var expected = after.*;
        if (prepared.policy_pair) |pair| {
            if (!std.mem.eql(u8, pair.before_schema_json, before.schema_json) or !std.mem.eql(u8, pair.after_schema_json, after.schema_json)) return error.InvalidCatalogRecord;
            expected.read_schema_json = before.schema_json;
            expected.schema_reader_requirements = prepared.after.schema_reader_requirements;
        }
        if (!metadata.table_manager.tableDefinitionsEqual(expected, prepared.after)) return error.InvalidCatalogRecord;
        after.* = prepared.after;
        return prepared.policy_pair;
    }

    pub fn getSqlColumnIdentities(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, guard: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard) !std.json.Parsed(@import("antfly_local_sources").system_catalog_column_identities.State) {
        const bytes = try self.catalogProjection([]u8, alloc, group, .{ .sql_column_identities = guard });
        defer alloc.free(bytes);
        return @import("antfly_local_sources").system_catalog_column_identities.State.decode(alloc, bytes);
    }
    pub fn sqlTypeBindings(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/named_types.zig").BindingsRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_type_bindings = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlPreparedRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/prepared_transactions.zig").Read, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_prepared_read = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlLockRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/lock_authority.zig").Query, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_lock_read = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlLockOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/lock_authority.zig").Request) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_lock_outcome = request });
    }
    pub fn prepareSqlPreparedTransaction(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/prepared_transactions.zig").Mutation) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_prepared_prepare = request });
    }
    pub fn sqlPreparedOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/prepared_transactions.zig").Mutation) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_prepared_outcome = request });
    }
    pub fn sqlAuthorizationRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/authorization.zig").Read, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_authorization_read = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlAuthorizationOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/authorization.zig").Observation) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_authorization_outcome = request });
    }
    pub fn sqlTypeSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/named_types.zig").SnapshotRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_type_snapshot = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlTypeOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/named_types.zig").OutcomeRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_type_outcome = request });
    }
    pub fn sqlCastSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/casts.zig").SnapshotRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_cast_snapshot = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlCastOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/casts.zig").OutcomeRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_cast_outcome = request });
    }
    pub fn sqlNativeIndexPrepare(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/native_indexes.zig").Preparation) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_native_index_prepare = request });
    }
    pub fn sqlCatalogOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/catalog_mutations.zig").Observation) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_catalog_outcome = request });
    }
    pub fn sqlNativeIndexOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/native_indexes.zig").OutcomeRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_native_index_outcome = request });
    }
    pub fn sqlPublicationCaptureWork(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/replication/installation.zig").WorkRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_publication_capture_work = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlGraphPreparationRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/graph_preparation.zig").Source, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_graph_preparation_read = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlGraphPreparationOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/graph_preparation.zig").Observation) ![]u8 {
        try request.validate(alloc);
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_graph_preparation_outcome = request });
    }
    pub fn sqlTriggerSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/trigger_snapshot.zig").Request, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_trigger_snapshot = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlExtensionSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sql_extensions.zig").SnapshotRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_extension_snapshot = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlExtensionOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sql_extensions.zig").OutcomeRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_extension_outcome = request });
    }
    pub fn sqlRoutineSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/routines.zig").SnapshotRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, contract.CatalogProjectionRequest{ .sql_routine_snapshot = request }, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlRoutineOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/routines.zig").OutcomeRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_routine_outcome = request });
    }
    fn sequenceSnapshotProjection(request: @import("../system_catalog/sequence_catalog.zig").SnapshotRequest, context: @import("antfly_local_sources").api_operation.RequestContext) !contract.CatalogProjectionRequest {
        try context.ensureActive();
        try request.validate();
        if (request.prepare_retirement) {
            if (!context.setting_admin or !context.schema_validation_authority) return error.Forbidden;
            return .{ .sql_sequence_retirement_snapshot = request };
        }
        return .{ .sql_sequence_snapshot = request };
    }

    pub fn sqlSequenceSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sequence_catalog.zig").SnapshotRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try context.ensureActive();
        try request.validate();
        const deadline = (@import("antfly_local_sources").api_routing_budget.RoutingBudget{}).deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        const bytes = try std.json.Stringify.valueAlloc(alloc, try sequenceSnapshotProjection(request, context), .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes), .control = .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&context.cancellation)),
            .cancellation_fn = Callback.cancelled,
        } });
        errdefer alloc.free(result);
        try context.ensureActive();
        return result;
    }
    pub fn sqlSequencePreflight(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sequence_catalog.zig").Mutation) !@import("../system_catalog/sequence_catalog.zig").Outcome {
        return self.catalogProjection(@import("../system_catalog/sequence_catalog.zig").Outcome, alloc, group_id, .{ .sql_sequence_preflight = request });
    }
    pub fn sqlSequenceOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sequence_catalog.zig").Mutation) !@import("../system_catalog/sequence_catalog.zig").Outcome {
        return self.catalogProjection(@import("../system_catalog/sequence_catalog.zig").Outcome, alloc, group_id, .{ .sql_sequence_outcome = request });
    }
    pub fn sqlSequenceCounterPreflight(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sequence_catalog.zig").CounterRequest) !@import("../system_catalog/sequence_catalog.zig").CounterAdmission {
        return self.catalogProjection(@import("../system_catalog/sequence_catalog.zig").CounterAdmission, alloc, group_id, .{ .sql_sequence_counter_preflight = request });
    }
    pub fn sqlSequenceCounterOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../system_catalog/sequence_catalog.zig").CounterRequest) !?@import("../system_catalog/sequence_catalog.zig").CounterOutcome {
        return self.catalogProjection(?@import("../system_catalog/sequence_catalog.zig").CounterOutcome, alloc, group_id, .{ .sql_sequence_counter_outcome = request });
    }
    pub fn resolveSystemCatalogTable(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, target: system_catalog.Target) !?metadata.TableRecord {
        return self.catalogProjection(?metadata.TableRecord, alloc, group_id, .{ .catalog_resolve_table = target });
    }
    pub fn resolveSystemCatalogIdentity(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, target: system_catalog.Target) !?system_catalog.ResolvedTable {
        return self.catalogProjection(?system_catalog.ResolvedTable, alloc, group_id, .{ .catalog_resolve_identity = target });
    }
    pub fn resolveSystemCatalogIdentities(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.ResolveMany) !system_catalog.ResolvedMany {
        return self.resolveSystemCatalogIdentitiesWithContext(alloc, group_id, request, .{});
    }

    fn resolveManyProjection(request: system_catalog.ResolveMany, context: @import("antfly_local_sources").api_operation.RequestContext) !contract.CatalogProjectionRequest {
        try context.ensureActive();
        if ((request.include_storage_policy_status or request.storage_definition_ids.len != 0) and !context.row_policy_install_authority) return error.Forbidden;
        try request.validateStoragePolicyRequest();
        if (request.include_storage_policy_status) return .{ .catalog_storage_policy_status = request };
        return .{ .catalog_resolve_many = request };
    }

    pub fn resolveSystemCatalogIdentitiesWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: system_catalog.ResolveMany, context: @import("antfly_local_sources").api_operation.RequestContext) !system_catalog.ResolvedMany {
        return self.resolveSystemCatalogIdentitiesWithCapture(alloc, group_id, request, context, .{});
    }

    pub fn resolveSystemCatalogIdentitiesWithCapture(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        request: system_catalog.ResolveMany,
        context: @import("antfly_local_sources").api_operation.RequestContext,
        captured: @import("antfly_local_sources").api_operation.CatalogCapture,
    ) !system_catalog.ResolvedMany {
        const selected = try resolveManyProjection(request, captured.beforePin(context));
        const budget: ProjectionBudget = .{ .deadline_ns = context.deadline_ns, .io = context.deadline_io, .cancellation = context.cancellation };
        const bytes = try std.json.Stringify.valueAlloc(alloc, selected, .{});
        defer alloc.free(bytes);
        const result = try self.projectionWithAllocator(system_catalog.ResolvedMany, alloc, .{
            .kind = .system_catalog,
            .group_id = group_id,
            .key = .fromSlice(bytes),
            .control = projectionControl(&budget),
            .captured_ctx = captured.ctx,
            .captured_fn = captured.notify,
        });
        errdefer result.deinit(alloc);
        try context.ensureActive();
        try result.validateAuthority(alloc, request);
        try result.validateRelations(request);
        return result;
    }
    pub fn tableWriteValidation(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .catalog_write_validation = name });
    }
    pub fn writeValidationRevision(self: *RaftApplyStore, group_id: u64) !u64 {
        return self.catalogProjection(u64, self.alloc, group_id, .catalog_write_validation_revision);
    }
    pub fn queryTableDefinition(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8) !?system_catalog.QueryDefinition {
        return self.catalogProjection(?system_catalog.QueryDefinition, alloc, group_id, .{ .catalog_query_definition = name });
    }
    pub fn topologyActivation(self: *RaftApplyStore, group_id: u64) !?topology_protocol.Activation {
        return self.catalogProjection(?topology_protocol.Activation, self.alloc, group_id, .{ .topology_activation = {} });
    }
    pub fn relationSourceTrackingActive(self: *RaftApplyStore, group_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, group_id, .relation_source_tracking);
    }
    pub fn relationReconciliationWork(self: *RaftApplyStore, group_id: u64) !@import("antfly_local_sources").system_catalog_relation_reconciliation.Work {
        return self.catalogProjection(@import("antfly_local_sources").system_catalog_relation_reconciliation.Work, self.alloc, group_id, .relation_reconciliation_work);
    }

    pub fn stepRelationPublicationProof(self: *RaftApplyStore, state: @import("antfly_local_sources").system_catalog_relation_reconciliation.State, now_ns: u64) !?contract.RelationPublicationEvidence {
        const encoded = try state.encode();
        var result: abi.MetadataRelationPublicationResult = .{};
        try statusToError(abi.antfly_metadata_apply_store_relation_publication(self.handle, &.{
            .group_id = state.group_id,
            .now_ns = now_ns,
            .expected_state = .fromSlice(&encoded),
        }, &result));
        if (result.ready > 1 or result.has_root > 1 or !std.mem.allEqual(u8, &result._reserved, 0)) return error.StorageKernelFailure;
        if (result.ready == 0) {
            if (result.has_root != 0 or result.applied_index != 0 or !std.mem.allEqual(u8, &result.root, 0)) return error.StorageKernelFailure;
            return null;
        }
        const root = if (result.has_root == 1) try @import("antfly_local_sources").system_catalog_relation_reconciliation.Generation.decode(&result.root) else null;
        if (root) |value| {
            if (value.group_id != state.group_id) return error.StorageKernelFailure;
        } else if (!std.mem.allEqual(u8, &result.root, 0)) return error.StorageKernelFailure;
        return .{ .state = state, .applied_index = result.applied_index, .root = root };
    }
    pub fn cancelRelationPublicationProof(self: *RaftApplyStore, group: u64) !void {
        var result: abi.MetadataRelationPublicationResult = .{};
        try statusToError(abi.antfly_metadata_apply_store_relation_publication(self.handle, &.{ .operation = .cancel, .group_id = group }, &result));
    }
    pub fn closeRelationPublicationProof(self: *RaftApplyStore, group: u64) void {
        var result: abi.MetadataRelationPublicationResult = .{};
        // Fixed-layout teardown performs no serialization or allocation.
        const status = abi.antfly_metadata_apply_store_relation_publication(self.handle, &.{ .operation = .close, .group_id = group }, &result);
        std.debug.assert(status == .ok);
    }
    pub fn expireRelationPublicationProofs(self: *RaftApplyStore, now_ns: u64) !void {
        var result: abi.MetadataRelationPublicationResult = .{};
        try statusToError(abi.antfly_metadata_apply_store_relation_publication(self.handle, &.{ .operation = .expire, .now_ns = now_ns }, &result));
    }
    pub fn reportBaselineProgress(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/store_report_baseline.zig").Request) !@import("../metadata/store_report_baseline.zig").Progress {
        return self.reportBaselineProgressForKey(group_id, try request.progressQuery());
    }
    pub fn reportBaselineProgressForKey(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/store_report_baseline.zig").ProgressQuery) !@import("../metadata/store_report_baseline.zig").Progress {
        return self.catalogProjection(@import("../metadata/store_report_baseline.zig").Progress, self.alloc, group_id, .{ .report_baseline_progress = request });
    }
    pub fn admitBaselineFragment(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/store_report_baseline.zig").Request) !u16 {
        return self.catalogProjection(u16, self.alloc, group_id, .{ .report_baseline_fragment_admission = request });
    }
    pub fn reportCursor(self: *RaftApplyStore, group_id: u64, store_id: u64) !?store_report_update.Cursor {
        return self.catalogProjection(?store_report_update.Cursor, self.alloc, group_id, .{ .report_cursor = store_id });
    }
    pub fn readStoreReportTargets(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, update: store_report_update.Update) !?metadata.StoreRecord {
        return self.readStoreReportTargetsWithRuntime(alloc, group_id, update, true);
    }
    pub fn validateSystemCatalog(self: *RaftApplyStore, group_id: u64, command: contract.SystemCatalogCommand) !void {
        const result = try self.prepareSystemCatalogResult(self.alloc, group_id, command);
        self.alloc.free(result);
    }
    pub fn systemCatalogSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !system_catalog.OwnedState {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const value = try self.catalogProjection(struct { meta: system_catalog.Meta, value: system_catalog.State }, arena.allocator(), group_id, .{ .catalog_snapshot = {} });
        return .{ .arena = arena, .meta = value.meta, .value = value.value };
    }
    pub fn sqlSettingSnapshotJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, scope: sql_settings.Scope) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_setting_snapshot = scope });
    }
    pub const SqlSettingMutationCut = struct {
        arena: std.heap.ArenaAllocator,
        meta: system_catalog.Meta,
        records: []const sql_settings.Record,
        database_exists: bool,
        database_id: ?u64,
        pub fn deinit(self: *@This()) void {
            self.arena.deinit();
            self.* = undefined;
        }
    };
    pub fn sqlSettingMutationCut(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, database: ?[]const u8) !SqlSettingMutationCut {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const value = try self.catalogProjection(struct { meta: system_catalog.Meta, records: []const sql_settings.Record, database_exists: bool, database_id: ?u64 }, arena.allocator(), group_id, .{ .sql_setting_mutation_cut = database });
        return .{ .arena = arena, .meta = value.meta, .records = value.records, .database_exists = value.database_exists, .database_id = value.database_id };
    }
    pub fn sqlPolicySnapshotJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64, principal: []const u8, database: []const u8, roles: []const []const u8) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_policy_snapshot = .{ .table_id = table_id, .principal = principal, .database = database, .roles = roles } });
    }
    pub fn sqlPolicyInstallSnapshotJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: sql_policies.InstallRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_policy_install_snapshot = request });
    }
    pub fn sqlPolicyPublicationStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_policy_publication_status = table_id });
    }
    pub fn sqlPolicyPublicationWorkJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, after_table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_policy_publication_work = after_table_id });
    }
    pub fn sqlPolicyBeginCommandJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: sql_policies.BeginRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .sql_policy_begin_command = request });
    }
    pub fn sqlPolicyDefinitionCommandJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, command: sql_policies.Command) ![]u8 {
        var output: std.Io.Writer.Allocating = .init(alloc);
        defer output.deinit();
        var stream: std.json.Stringify = .{ .writer = &output.writer, .options = .{} };
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(contract.CatalogProjectionRequest{ .sql_policy_definition_command = command }, &stream);
        return self.projectionWithAllocator([]u8, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(output.written()) });
    }

    pub fn hasIndexAliases(self: *RaftApplyStore, group_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, group_id, .has_index_aliases);
    }
    pub fn hasIndexAliasLifecycleState(self: *RaftApplyStore, group_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, group_id, .has_index_alias_lifecycle_state);
    }
    pub fn validateTableIndexMutation(self: *RaftApplyStore, group_id: u64, before: metadata.TableRecord, after: metadata.TableRecord) !void {
        const result = try self.catalogProjection(contract.TableIndexMutationValidation, self.alloc, group_id, .{ .validate_table_index_mutation = .{ .before = before, .after = after } });
        try result.requireValid();
    }
    pub fn requirePolicyIndexMutationAllowed(self: *RaftApplyStore, group_id: u64, table_id: u64) !void {
        const value = try self.catalogProjection(bool, self.alloc, group_id, .{ .require_policy_index_mutation_allowed = table_id });
        if (!value) return error.RowPolicyUnsupported;
    }
    pub fn requirePolicyTopologyMutationAllowed(self: *RaftApplyStore, group_id: u64, table_id: u64) !void {
        const value = try self.catalogProjection(bool, self.alloc, group_id, .{ .require_policy_topology_mutation_allowed = table_id });
        if (!value) return error.RowPolicyUnsupported;
    }
    pub fn preflightSqlCompletionReference(self: *RaftApplyStore, group: u64, bytes: []const u8) !void {
        if (!try self.catalogProjection(bool, self.alloc, group, .{ .sql_completion_reference_preflight = bytes })) return error.MetadataMutationOutcomeUnknown;
    }
    pub fn sqlCompletionReferenceJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, reference: [16]u8) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .sql_completion_reference = reference });
    }
    pub fn fkPublicationCompletionJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.CompletionRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_publication_completion = request });
    }
    pub fn fkGenerationPublicationStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, child_table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_generation_publication_status = child_table_id });
    }
    pub fn fkGenerationPublicationWorkJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, after_child_table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_generation_publication_work = after_child_table_id });
    }
    pub fn fkGenerationPublicationDecisionJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.DecisionRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_generation_publication_decision = request });
    }
    pub fn fkGenerationPublicationSourceDecisionJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.SourceDecisionRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_generation_publication_source_decision = request });
    }
    pub fn relationalIndexStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").StatusRequest) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_status = request });
    }
    pub fn relationalIndexPlacementDecoder(self: *RaftApplyStore, group_id: u64, table_id: u64) !u16 {
        return self.catalogProjection(u16, self.alloc, group_id, .{ .relational_index_placement_decoder = table_id });
    }

    pub fn relationalIndexPrepareCutJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").PrepareRequest) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_prepare = request });
    }
    pub fn standaloneNativeOwnerBinding(self: *RaftApplyStore, group_id: u64) !?@import("../metadata/standalone_native_owner.zig").Binding {
        return self.catalogProjection(?@import("../metadata/standalone_native_owner.zig").Binding, self.alloc, group_id, .standalone_native_owner_binding);
    }
    pub fn consensusMemberPin(self: *RaftApplyStore, group_id: u64, incarnation: [32]u8, member: @import("../metadata/initial_placement.zig").Genesis.Member) !?[32]u8 {
        return self.catalogProjection(?[32]u8, self.alloc, group_id, .{ .consensus_member_pin = .{ .incarnation = incarnation, .member = member } });
    }
    pub fn consensusQuorumEnrolled(self: *RaftApplyStore, group_id: u64, incarnation: [32]u8, members: []const @import("../metadata/initial_placement.zig").Genesis.Member) !bool {
        return self.catalogProjection(bool, self.alloc, group_id, .{ .consensus_quorum_enrolled = .{ .incarnation = incarnation, .members = members } });
    }
    pub fn nativeReporterPqKeyId(self: *RaftApplyStore, group_id: u64, identity: @import("../metadata/store_root_enrollment.zig").Identity) !?[32]u8 {
        return self.catalogProjection(?[32]u8, self.alloc, group_id, .{ .standalone_native_reporter_pq_key_id = identity });
    }
    pub fn nativeReporterRestartProgress(self: *RaftApplyStore, group_id: u64, store_id: u64) !?@import("../metadata/standalone_native_owner.zig").RestartProgress {
        return self.catalogProjection(?@import("../metadata/standalone_native_owner.zig").RestartProgress, self.alloc, group_id, .{ .standalone_native_reporter_progress = store_id });
    }
    pub fn observeStandaloneNativeReporter(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/standalone_native_owner.zig").Registration) !@import("../metadata/standalone_native_owner.zig").RestartObservation {
        try request.validate();
        return self.catalogProjection(@import("../metadata/standalone_native_owner.zig").RestartObservation, self.alloc, group_id, .{ .standalone_native_reporter_observation = request });
    }
    pub fn relationalIndexAdmissionStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").AdmissionRequest) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_admission_status = request });
    }
    pub fn validateRelationalIndexBegin(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/relational_index/publication.zig").BeginRequest, prepared: *const @import("../metadata/relational_index/publication.zig").Prepared) !void {
        _ = try request.observation(prepared);
        if (!try self.catalogProjection(bool, self.alloc, group_id, .{ .relational_index_begin_preflight = request })) return error.InvalidGenerationPublication;
    }
    pub fn validateRelationalIndexPublicationDecision(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/relational_index/publication.zig").DecidePublish) !void {
        try request.validate();
        if (!try self.catalogProjection(bool, self.alloc, group_id, .{ .relational_index_publish_preflight = request })) return error.InvalidGenerationPublication;
    }
    pub fn relationalIndexPublicationDecisionStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").DecidePublish) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_publish_status = request });
    }
    pub fn validateRelationalIndexCancellation(self: *RaftApplyStore, group_id: u64, request: @import("../metadata/relational_index/publication.zig").CancelDecision) !void {
        try request.validate();
        if (!try self.catalogProjection(bool, self.alloc, group_id, .{ .relational_index_cancel_preflight = request })) return error.InvalidGenerationPublication;
    }
    pub fn relationalIndexCancellationStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").CancelDecision) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_cancel_status = request });
    }

    pub fn schemaValidationPreflightJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, command: []const u8) ![]u8 {
        if (command.len == 0 or command.len > 64 * 1024 * 1024) return error.InvalidGenerationPublication;
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &.{ .kind = .schema_validation_preflight, .group_id = group_id, .key = .fromSlice(command) }, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len == 0 or response.len > 16 * 1024) return error.StorageKernelFailure;
        return alloc.dupe(u8, response.slice());
    }

    pub fn schemaValidationDiscover(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/schema_validation/read.zig").DiscoveryRequest) ![]u8 {
        try request.validate();
        if (request.group != group_id) return error.InvalidGenerationPublication;
        return self.rawCatalogProjection(alloc, group_id, .{ .schema_validation_discover = request }, 1024);
    }

    pub fn schemaValidationPublicationProjection(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, lookup: @import("../metadata/schema_validation/read.zig").Lookup) !std.json.Parsed(@import("../metadata/schema_validation/read.zig").PublicationProjection) {
        if (lookup.group != group) return error.InvalidGenerationPublication;
        const Projection = @import("../metadata/schema_validation/read.zig").PublicationProjection;
        const bytes = try self.rawCatalogProjection(alloc, group, .{ .schema_validation_publication_projection = lookup }, Projection.max_wire_bytes);
        defer alloc.free(bytes);
        return record_reader.parseFromSlice(Projection, alloc, bytes, .{ .allocate = .alloc_always });
    }

    pub fn schemaValidationWork(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/schema_validation/work.zig").Query) ![]u8 {
        try request.validate();
        if (request.group != group_id) return error.InvalidGenerationPublication;
        return self.rawCatalogProjection(alloc, group_id, .{ .schema_validation_work = request }, @import("../metadata/schema_validation/work.zig").max_wire_bytes);
    }

    pub fn schemaValidationPrepareCut(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/schema_validation/admission.zig").Request) ![]u8 {
        try request.validate();
        return self.rawCatalogProjection(alloc, group_id, .{ .schema_validation_prepare = request }, @import("../metadata/schema_validation/admission.zig").max_wire_bytes);
    }

    pub fn schemaValidationOwnerRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/schema_validation/read.zig").OwnerReadRequest) ![]u8 {
        try request.validate();
        if (request.lookup.group != group_id) return error.InvalidGenerationPublication;
        return self.rawCatalogProjection(alloc, group_id, .{ .schema_validation_owner_read = request }, request.responseLimit());
    }
    fn rawCatalogProjection(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: contract.CatalogProjectionRequest, limit: usize) ![]u8 {
        const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(bytes);
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &.{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes) }, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len > limit) return error.StorageKernelFailure;
        return alloc.dupe(u8, response.slice());
    }
    pub fn schemaValidationOwnerControlJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, lookup: @import("../metadata/schema_validation/read.zig").Lookup, ordinal: u16, action: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Action) ![]u8 {
        return self.schemaValidationOwnerRead(alloc, group_id, .{ .lookup = lookup, .ordinal = ordinal, .action = action });
    }
    pub fn schemaValidationOwnerInputBytes(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, lookup: @import("../metadata/schema_validation/read.zig").Lookup, ordinal: u16) ![]u8 {
        return self.schemaValidationOwnerRead(alloc, group_id, .{ .lookup = lookup, .ordinal = ordinal, .projection = .inputs });
    }

    pub fn schemaValidationParentJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, lookup: @import("../metadata/schema_validation/read.zig").Lookup, image: @import("../metadata/schema_validation/read.zig").ImageIdentity) ![]u8 {
        return self.schemaValidationOwnerRead(alloc, group_id, .{ .lookup = lookup, .ordinal = 0, .projection = .parent, .source_image = image });
    }

    pub fn schemaValidationRecoveryInputBytes(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, lookup: @import("../metadata/schema_validation/read.zig").Lookup, ordinal: u16, image: @import("../metadata/schema_validation/read.zig").ImageIdentity) ![]u8 {
        return self.schemaValidationOwnerRead(alloc, group_id, .{ .lookup = lookup, .ordinal = ordinal, .projection = .recovery_inputs, .source_image = image });
    }

    pub fn schemaValidationStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/schema_validation/admission.zig").StatusRequest) ![]u8 {
        try request.validate();
        if (request.lookup.group != group_id) return error.InvalidGenerationPublication;
        return self.rawCatalogProjection(alloc, group_id, .{ .schema_validation_status = request }, @import("../metadata/schema_validation/admission.zig").Status.max_wire_bytes);
    }

    pub fn schemaValidationReceiptJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/schema_validation/receipt.zig").Request) ![]u8 {
        try request.validate();
        if (request.lookup.group != group_id) return error.InvalidGenerationPublication;
        return self.rawCatalogProjection(alloc, group_id, .{ .schema_validation_receipt_read = request }, 16 * 1024);
    }

    pub fn relationalIndexOwnerDecisionJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").OwnerRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_owner_decision = request });
    }
    pub fn relationalIndexOwnerAckStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/publication.zig").Ack) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_owner_ack_status = request });
    }
    pub fn validateRelationalIndexOwnerAck(self: *RaftApplyStore, group_id: u64, bytes: []const u8) !void {
        const index_publication = @import("../metadata/relational_index/publication.zig");
        if (bytes.len == 0 or bytes.len > index_publication.max_ack_bytes) return error.InvalidGenerationPublication;
        const valid = try self.catalogProjection(bool, self.alloc, group_id, .{ .relational_index_owner_ack_preflight = bytes });
        if (!valid) return error.InvalidIndexOwnerReceipt;
    }
    pub fn relationalIndexWorkJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/work.zig").Query) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_work = request });
    }
    pub fn relationalIndexSourceAcceptanceStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relational_index/delivery_journal.zig").Query) ![]u8 {
        try request.validate();
        return self.catalogProjection([]u8, alloc, group_id, .{ .relational_index_source_accept_status = request });
    }
    pub fn validateRelationalIndexSourceAcceptance(self: *RaftApplyStore, group_id: u64, bytes: []const u8) !index_delivery.Preflight {
        const journal = @import("../metadata/relational_index/delivery_journal.zig");
        if (bytes.len == 0 or bytes.len > journal.max_command_bytes) return error.InvalidGenerationPublication;
        return self.catalogProjection(index_delivery.Preflight, self.alloc, group_id, .{ .relational_index_source_accept_preflight = bytes });
    }
    pub fn validateRelationalIndexSourceCompletion(self: *RaftApplyStore, group_id: u64, bytes: []const u8) !index_delivery.Preflight {
        if (bytes.len == 0 or bytes.len > @import("../metadata/relational_index/delivery_journal.zig").max_completion_bytes) return error.InvalidGenerationPublication;
        return self.catalogProjection(index_delivery.Preflight, self.alloc, group_id, .{ .relational_index_source_complete_preflight = bytes });
    }
    pub fn prepareRelationCreateJsonWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/relation_create.zig").Request, purpose: @import("../metadata/relation_create.zig").Purpose, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        const normalized = try context.platformDeadline();
        const bytes = try self.catalogProjection([]u8, alloc, group_id, .{ .relation_create_prepare = .{ .request = request, .purpose = purpose, .deadline_ns = normalized.deadline_ns } });
        errdefer alloc.free(bytes);
        try context.ensureActive();
        return bytes;
    }
    pub fn fkInitialCreatePrepareJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.InitialCreatePrepareRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_create_prepare = request });
    }
    pub fn fkInitialCreatePrepareJsonWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.InitialCreatePrepareRequest, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        const normalized = try context.platformDeadline();
        const bytes = try self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_create_prepare_with_deadline = .{ .request = request, .deadline_ns = normalized.deadline_ns } });
        errdefer alloc.free(bytes);
        try context.ensureActive();
        return bytes;
    }
    pub fn tableRetirementQueueJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, value: u64) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .table_retirement_queue = value }, 32768);
    }
    pub fn tableRetirementEffectsJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, value: @import("../metadata/retirement/table/ledger.zig").Lookup) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .table_retirement_effects = value }, @import("../metadata/retirement/table/manifest.zig").max_bytes);
    }
    pub fn tableRetirementPreflightJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, value: []const u8) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .table_retirement_preflight = value }, 32768);
    }
    pub fn tableRetirementPublicationProjectionJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, value: @import("../metadata/retirement/table/ledger.zig").Lookup) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .table_retirement_publication_projection = value }, 128 * 1024);
    }
    pub fn tableRetirementReceiptJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/retirement/table/receipt.zig").Request) ![]u8 {
        try request.validate();
        return self.rawCatalogProjection(a, group, .{ .table_retirement_receipt = request }, 32768);
    }
    pub fn schemaValidationPublicationProjectionJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, lookup: @import("../metadata/schema_validation/read.zig").Lookup) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .schema_validation_publication_projection = lookup }, @import("../metadata/schema_validation/read.zig").PublicationProjection.max_wire_bytes);
    }
    pub fn tableRetirementReceipt(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/retirement/table/receipt.zig").Request) !std.json.Parsed(@import("../metadata/retirement/table/receipt.zig").Observation) {
        try request.validate();
        const bytes = try self.rawCatalogProjection(a, group, .{ .table_retirement_receipt = request }, 32768);
        defer a.free(bytes);
        var parsed = try record_reader.parseFromSlice(@import("../metadata/retirement/table/receipt.zig").Observation, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        try parsed.value.requireFor(request);
        return parsed;
    }
    pub fn tableRetirementWorkJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, lookup: @import("../metadata/retirement/table/ledger.zig").Lookup) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .table_retirement_work = lookup }, 32768);
    }
    pub fn scopeRetirementWorkJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, after: u64) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .scope_retirement_work = after }, 8192);
    }
    pub fn storeReportBasis(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, store_id: u64) !?@import("../metadata/sql/relation_lifecycle/boots.zig").ReportBasis {
        return self.catalogProjection(?@import("../metadata/sql/relation_lifecycle/boots.zig").ReportBasis, a, group, .{ .store_report_basis = store_id });
    }
    pub fn nativeSchemaMigrationReady(self: *RaftApplyStore, group: u64, table_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, group, .{ .native_schema_migration_ready = table_id });
    }
    pub fn nativeReturnCutoverDigest(self: *RaftApplyStore, metadata_group: u64, group: u64) !?[32]u8 {
        return self.catalogProjection(?[32]u8, self.alloc, metadata_group, .{ .native_return_cutover_digest = group });
    }
    pub fn nativeReturnReservationDigest(self: *RaftApplyStore, metadata_group: u64, group: u64, epoch: u64) !?[32]u8 {
        return self.catalogProjection(?[32]u8, self.alloc, metadata_group, .{ .native_return_reservation_digest = .{ .group = group, .epoch = epoch } });
    }
    pub fn quepaxaReplacementCandidateJson(self: *RaftApplyStore, a: std.mem.Allocator, metadata_group: u64, group: u64, query: @import("../metadata/quepaxa_successor_plan.zig").RepairQuery) ![]u8 {
        const request: contract.CatalogProjectionRequest = if (query.pools.len == 0)
            .{ .quepaxa_replacement_candidate = group }
        else
            .{ .quepaxa_pool_candidate = .{ .group = group, .query = query } };
        return self.rawCatalogProjection(a, metadata_group, request, @import("../metadata/quepaxa_successor_plan.zig").max_bytes);
    }
    pub fn quepaxaRepairCandidatePageJson(self: *RaftApplyStore, a: std.mem.Allocator, metadata_group: u64, query: @import("../metadata/quepaxa_successor_plan.zig").RepairQuery) ![]u8 {
        const successor = @import("../metadata/quepaxa_successor_plan.zig");
        return self.rawCatalogProjection(a, metadata_group, .{ .quepaxa_repair_candidate_page = query }, successor.max_bytes + successor.PlanPage.max_cursor_bytes + 128);
    }
    pub fn quepaxaStoreProbePageJson(self: *RaftApplyStore, a: std.mem.Allocator, metadata_group: u64, after: ?[]const u8) ![]u8 {
        const successor = @import("../metadata/quepaxa_successor_plan.zig");
        return self.rawCatalogProjection(a, metadata_group, .{ .quepaxa_store_probe_page = after }, successor.ProbePage.max_wire_bytes);
    }
    pub fn pendingQuePaxaSuccessorJson(self: *RaftApplyStore, a: std.mem.Allocator, metadata_group: u64, after: ?[]const u8) ![]u8 {
        const successor = @import("../metadata/quepaxa_successor_plan.zig");
        return self.rawCatalogProjection(a, metadata_group, .{ .quepaxa_pending_successor = after }, successor.max_bytes + successor.PlanPage.max_cursor_bytes + 128);
    }
    pub fn quepaxaPlacementReserved(self: *RaftApplyStore, metadata_group: u64, group: u64) !bool {
        return self.catalogProjection(bool, self.alloc, metadata_group, .{ .quepaxa_placement_reserved = group });
    }
    pub fn tableHasPendingQuePaxaSuccessor(self: *RaftApplyStore, metadata_group: u64, table_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, metadata_group, .{ .quepaxa_table_has_pending_successor = table_id });
    }

    pub fn hasPendingQuePaxaSuccessor(self: *RaftApplyStore, metadata_group: u64, group: u64) !bool {
        return self.catalogProjection(bool, self.alloc, metadata_group, .{ .quepaxa_has_pending_successor = group });
    }
    pub fn getQuePaxaSuccessorPlan(self: *RaftApplyStore, a: std.mem.Allocator, metadata_group: u64, group: u64, epoch: u64) !?std.json.Parsed(@import("../metadata/quepaxa_successor_plan.zig").Plan) {
        const successor = @import("../metadata/quepaxa_successor_plan.zig");
        const bytes = try self.rawCatalogProjection(a, metadata_group, .{ .quepaxa_successor_plan = .{ .group = group, .predecessor_epoch = epoch } }, successor.max_bytes);
        defer a.free(bytes);
        if (std.mem.eql(u8, bytes, "null")) return null;
        return try successor.Plan.decode(a, bytes);
    }
    pub fn quepaxaSuccessorReadyCut(self: *RaftApplyStore, metadata_group: u64, group: u64, epoch: u64) !?@import("../metadata/quepaxa_successor_plan.zig").ReadyCut {
        return self.catalogProjection(?@import("../metadata/quepaxa_successor_plan.zig").ReadyCut, self.alloc, metadata_group, .{ .quepaxa_successor_ready_cut = .{ .group = group, .predecessor_epoch = epoch } });
    }
    pub fn quepaxaSuccessorActiveCut(self: *RaftApplyStore, metadata_group: u64, group: u64, epoch: u64) !?@import("../metadata/quepaxa_successor_plan.zig").ReadyCut {
        return self.catalogProjection(?@import("../metadata/quepaxa_successor_plan.zig").ReadyCut, self.alloc, metadata_group, .{ .quepaxa_successor_ready_cut = .{ .group = group, .predecessor_epoch = epoch, .active = true } });
    }
    pub fn quepaxaReplicaAdmissionJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/initial_placement.zig").AdmissionRequest) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .quepaxa_replica_admission = request }, @import("../metadata/initial_placement.zig").Admission.max_wire_bytes);
    }
    pub fn sqlRelationBootJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, query: @import("../metadata/sql/relation_lifecycle/boots.zig").Query) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .sql_relation_boot = query }, if (query.recovery_capture != null) @import("../system_catalog/trigger_snapshot.zig").max_snapshot_bytes else 64 * 1024);
    }
    pub fn sqlRelationBootPreflightJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, bytes: []const u8) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .sql_relation_boot_preflight = bytes }, 64 * 1024);
    }
    pub fn sqlRelationLifetimesJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, selection: @import("../metadata/sql/relation_lifecycle/lifetimes.zig").Selection, after: ?u64, limit: u16, include_hidden: bool) ![]u8 {
        if (limit == 0 or limit > 128) return error.InvalidSqlRelationPersistence;
        return self.rawCatalogProjection(a, group, .{ .sql_relation_lifetimes = .{ .selection = selection, .after = after, .limit = limit, .include_hidden = include_hidden } }, if (include_hidden) @import("../metadata/sql/relation_lifecycle/recovery_work.zig").max_wire_bytes else 128 * @import("../metadata/sql/relation_lifecycle/lifetimes.zig").max_record_bytes);
    }
    pub fn scopeRetirementManifestJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, lookup: @import("../metadata/retirement/scope/ledger.zig").Lookup) ![]u8 {
        try lookup.validate();
        return self.rawCatalogProjection(a, group, .{ .scope_retirement_manifest = lookup }, @import("antfly_local_sources").system_catalog_domain.scope_retirement.max_manifest_bytes);
    }
    pub fn scopeRetirementPreflightJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, bytes: []const u8) ![]u8 {
        return self.rawCatalogProjection(a, group, .{ .scope_retirement_preflight = bytes }, 8192);
    }
    pub fn scopeRetirementObservationJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, query: @import("../metadata/retirement/scope/wire.zig").Query) ![]u8 {
        try query.validate();
        const bytes = try self.rawCatalogProjection(a, group, .{ .scope_retirement_observation = query }, 16384);
        errdefer a.free(bytes);
        var parsed = try record_reader.parseFromSlice(@import("../metadata/retirement/scope/wire.zig").Observation, a, bytes, .{});
        defer parsed.deinit();
        try parsed.value.requireFor(query);
        return bytes;
    }
    pub fn prepareScopeRetirementManifestJsonWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("antfly_local_sources").system_catalog_domain.scope_retirement.Prepare, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        try request.validate();
        const normalized = try context.platformDeadline();
        const bytes = try self.rawCatalogProjection(alloc, group_id, .{ .scope_retirement_prepare = .{ .request = request, .deadline_ns = normalized.deadline_ns } }, @import("antfly_local_sources").system_catalog_domain.scope_retirement.max_manifest_bytes);
        errdefer alloc.free(bytes);
        try context.ensureActive();
        return bytes;
    }
    pub fn prepareTableRetirementManifestJsonWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, guard: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        const normalized = try context.platformDeadline();
        const bytes = try self.rawCatalogProjection(alloc, group_id, .{ .table_retirement_prepare = .{ .guard = guard, .deadline_ns = normalized.deadline_ns } }, @import("../metadata/retirement/table/manifest.zig").max_bytes);
        errdefer alloc.free(bytes);
        try context.ensureActive();
        return bytes;
    }
    pub fn prepareConstraintNamesJsonWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("antfly_local_sources").system_catalog_domain.ConstraintNamePreparation, context: @import("antfly_local_sources").api_operation.RequestContext) ![]u8 {
        const normalized = try context.platformDeadline();
        const bytes = try self.catalogProjection([]u8, alloc, group_id, .{ .constraint_name_prepare = .{ .request = request, .deadline_ns = normalized.deadline_ns } });
        errdefer alloc.free(bytes);
        try context.ensureActive();
        return bytes;
    }
    pub fn checkConstraintNamesWithContext(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("antfly_local_sources").system_catalog_domain.ConstraintNameCheck, context: @import("antfly_local_sources").api_operation.RequestContext) !void {
        const normalized = try context.platformDeadline();
        const ready = try self.catalogProjection(bool, alloc, group_id, .{ .constraint_name_check = .{ .request = request, .deadline_ns = normalized.deadline_ns } });
        try context.ensureActive();
        if (!ready) return error.InvalidCatalogRecord;
    }
    pub fn preflightFkGenerationNameAdmission(self: *RaftApplyStore, group_id: u64, plan: fk_generation_publication.Plan) !void {
        if (plan.constraint_name_guard == null) return;
        const ready = try self.catalogProjection(bool, self.alloc, group_id, .{ .fk_generation_name_admission = plan });
        if (!ready) return error.InvalidCatalogRecord;
    }
    pub fn preflightFkInitialCreateCommand(self: *RaftApplyStore, group_id: u64, bytes: []const u8) !fk_generation_publication.InitialConfirmation {
        const result = try self.projection(contract.InitialFkPreflight, .{
            .kind = .fk_initial_create_preflight,
            .group_id = group_id,
            .key = .fromSlice(bytes),
        });
        return switch (result) {
            .ready => |digest| .{ .digest = digest },
            .generation_changed => error.GenerationPublicationChanged,
            .catalog_exists => error.CatalogAlreadyExists,
            .table_transition_active => error.TableTransitionActive,
        };
    }
    pub fn fkInitialChildDecisionJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.InitialChildDecisionRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_child_decision = request });
    }
    pub fn fkInitialCreateStatusJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, child_table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_create_status = child_table_id });
    }
    pub fn fkGenerationTableLockedJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_generation_table_locked = table_id });
    }
    pub fn fkInitialCreateWorkJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, after_child_table_id: u64) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_create_work = after_child_table_id });
    }
    pub fn fkInitialRetirementTicketPageJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_initial_retirement_wire.PageRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_retirement_page = request });
    }
    pub fn prepareManagedTableReservation(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_table_birth.zig").Request) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .prepare_managed_table_reservation = request });
    }

    pub fn managedTableReservationControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .managed_table_reservation_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn managedRangeAuthorityJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, data_group: u64) !?[]u8 {
        return self.catalogProjection(?[]u8, alloc, group, .{ .managed_range_authority = data_group });
    }

    pub fn managedTableReadiness(self: *RaftApplyStore, group: u64, request: @import("../metadata/managed_table_birth.zig").ReadyRequest) !?@import("../metadata/managed_table_birth.zig").Ready {
        return self.catalogProjection(?@import("../metadata/managed_table_birth.zig").Ready, self.alloc, group, .{ .managed_table_readiness = request });
    }

    pub fn nextManagedEnrollmentWorkJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, after_table: ?u64) !?[]u8 {
        return self.catalogProjection(?[]u8, alloc, group, .{ .next_managed_enrollment_work = after_table });
    }

    pub fn managedTableSetupPage(self: *RaftApplyStore, group: u64, request: @import("../metadata/managed_table_birth.zig").AdvanceRequest) !?@import("../metadata/managed_table_birth.zig").SetupPage {
        return self.catalogProjection(?@import("../metadata/managed_table_birth.zig").SetupPage, self.alloc, group, .{ .managed_table_setup_page = request });
    }

    pub fn managedTableEnrollmentStatus(self: *RaftApplyStore, group: u64, request: @import("../metadata/managed_table_birth.zig").EnrollmentStatusRequest) !?@import("../metadata/managed_table_birth.zig").EnrollmentStatus {
        return self.catalogProjection(?@import("../metadata/managed_table_birth.zig").EnrollmentStatus, self.alloc, group, .{ .managed_table_enrollment_status = request });
    }

    pub fn managedTablePointRouteJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_table_birth.zig").PointRouteRequest) !?[]u8 {
        return self.catalogProjection(?[]u8, alloc, group, .{ .managed_table_point_route = request });
    }

    pub fn managedTableRangePlanJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_table_birth.zig").RangePlanRequest) !?[]u8 {
        return self.catalogProjection(?[]u8, alloc, group, .{ .managed_table_range_plan = request });
    }

    pub fn managedTablePublishControl(self: *RaftApplyStore, group: u64, publish: @import("../metadata/managed_table_birth.zig").Publish, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .managed_table_publish_control = .{ .publish = publish, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn managedTableGrantControl(self: *RaftApplyStore, group: u64, update: @import("../metadata/managed_table_birth.zig").GrantRevisionUpdate, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .managed_table_grant_control = .{ .update = update, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn managedTableSealControl(self: *RaftApplyStore, group: u64, ready: @import("../metadata/managed_table_birth.zig").Ready, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .managed_table_seal_control = .{ .ready = ready, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn managedFileWorkPageJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_table_file.zig").WorkRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .managed_file_work_page = request });
    }

    pub fn managedFileOfferAssignment(self: *RaftApplyStore, group: u64, request: @import("../metadata/managed_table_file.zig").TicketRequest) !@import("../metadata/managed_table_file.zig").OfferRequest {
        return self.catalogProjection(@import("../metadata/managed_table_file.zig").OfferRequest, self.alloc, group, .{ .managed_file_offer_assignment = request });
    }

    pub fn managedCohortFileWorkJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_replica_cohort.zig").AssemblyRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .managed_cohort_file_work = request });
    }

    pub fn managedCohortAssemblyPageJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, query: @import("../metadata/managed_replica_cohort.zig").CandidateQuery) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .managed_cohort_assembly_page = query });
    }

    pub fn managedCohortAttestationScope(self: *RaftApplyStore, group: u64, request: @import("../metadata/managed_table_file.zig").TicketRequest) !@import("../metadata/managed_replica_cohort.zig").Scope {
        return self.catalogProjection(@import("../metadata/managed_replica_cohort.zig").Scope, self.alloc, group, .{ .managed_cohort_attestation_scope = request });
    }

    pub fn managedFileProvisionTicketJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_table_file.zig").TicketRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .managed_file_provision_ticket = request });
    }

    pub fn managedRaftBootstrapTicketJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, request: @import("../metadata/managed_table_file.zig").TicketRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group, .{ .managed_raft_bootstrap_ticket = request });
    }

    pub fn managedReplicaCohortControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .managed_replica_cohort_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativePrimaryPublicationPlan(self: *RaftApplyStore, group: u64, table_id: u64) !@import("../metadata/native_primary_birth.zig").Publication {
        const Publication = @import("../metadata/native_primary_birth.zig").Publication;
        return self.catalogProjection(Publication, self.alloc, group, .{ .native_primary_publication_plan = table_id });
    }

    pub fn nativePrimaryPublicationControl(self: *RaftApplyStore, group: u64, serving: @import("../metadata/native_primary_birth.zig").Publication, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_publication_control = .{ .publication = serving, .observe = observe } });
        if (!ok) return error.InvalidNativePrimaryReadiness;
    }

    pub fn nativeRestoreRangeControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_restore_range_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativeRestorePublicationPlan(self: *RaftApplyStore, group: u64, request: @import("../metadata/native_primary_birth.zig").RestorePublicationRequest) !@import("../metadata/native_primary_birth.zig").Publication {
        const Publication = @import("../metadata/native_primary_birth.zig").Publication;
        return self.catalogProjection(Publication, self.alloc, group, .{ .native_restore_publication_plan = request });
    }

    pub fn nativeRestorePublicationControl(self: *RaftApplyStore, group: u64, serving: @import("../metadata/native_primary_birth.zig").Publication, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_restore_publication_control = .{ .publication = serving, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn observeNativeRestorePublication(self: *RaftApplyStore, group: u64, request: @import("../metadata/native_primary_birth.zig").RestorePublicationLookup) !?@import("../metadata/native_primary_birth.zig").Publication {
        const Publication = @import("../metadata/native_primary_birth.zig").Publication;
        return self.catalogProjection(?Publication, self.alloc, group, .{ .observe_native_restore_publication = request });
    }

    pub fn nativePrimaryRetirementControl(self: *RaftApplyStore, group: u64, serving: @import("../metadata/native_primary_birth.zig").Publication, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_retirement_control = .{ .publication = serving, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativePrimaryDrainEndpointsJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, serving: @import("../metadata/native_primary_birth.zig").Publication) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_drain_endpoints = serving });
    }

    pub fn nativePrimaryReleaseControl(self: *RaftApplyStore, group: u64, serving: @import("../metadata/native_primary_birth.zig").Publication, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_release_control = .{ .publication = serving, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativePrimaryDrainedStoreControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_drained_store_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativeCanceledRestoreDrainedControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_canceled_restore_drained_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativePrimaryDrainScopeJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").Retirement.DrainRequest) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_drain_scope = request });
    }

    pub fn nativePrimaryRetirementProgressJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, serving: @import("../metadata/native_primary_birth.zig").Publication) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_retirement_progress = serving });
    }

    pub fn nativePrimaryFencedRange(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) !?@import("../metadata/native_primary_readiness.zig").RetirementFenceReceipt {
        const Receipt = @import("../metadata/native_primary_readiness.zig").RetirementFenceReceipt;
        return self.catalogProjection(?Receipt, a, group, .{ .native_primary_fenced_range = data_group });
    }

    pub fn nativePrimaryFencedRangeControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_fenced_range_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn verifyNativePrimaryRetirementSupport(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, proof: @import("../metadata/native_primary_readiness.zig").RetirementSupport) !void {
        const ok = try self.catalogProjection(bool, a, group, .{ .native_primary_verify_retirement_support = proof });
        if (!ok) return error.InvalidNativePrimaryReadiness;
    }

    pub fn nativePrimaryRetirementRouteJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_retirement_route = data_group });
    }

    pub fn nextCanceledRestoreWork(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, after: ?@import("../metadata/native_primary_birth.zig").CanceledRestoreRange.WorkCursor) !?@import("../metadata/native_primary_birth.zig").CanceledRestoreRange.WorkItem {
        return self.catalogProjection(?@import("../metadata/native_primary_birth.zig").CanceledRestoreRange.WorkItem, a, group, .{ .native_primary_canceled_restore_work = after });
    }

    pub fn nativeCanceledRestoreRangeJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_canceled_restore_range = data_group });
    }

    pub fn nativeCanceledRestoreMountCutJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_canceled_restore_mount = data_group });
    }

    pub fn nativePrimaryPointRouteJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").PointRouteRequest) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_point_route = request });
    }

    pub fn nativePrimaryBackupRouteJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").BackupRouteRequest) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_backup_route = request });
    }

    pub fn nativePrimaryBackupPlanJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, table: []const u8) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_backup_plan = table });
    }

    pub fn nativePrimaryRestoreRouteJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").RestoreRouteRequest) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_restore_route = request });
    }

    pub fn nativePrimaryDropTarget(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, name: []const u8) !?@import("../metadata/native_primary_birth.zig").Publication {
        return self.catalogProjection(?@import("../metadata/native_primary_birth.zig").Publication, a, group, .{ .native_primary_drop_target = name });
    }

    pub fn nativePrimaryMountReadiness(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, table_id: u64) !@import("../metadata/native_primary_readiness.zig").TableStatus {
        const Status = @import("../metadata/native_primary_readiness.zig").TableStatus;
        return self.catalogProjection(Status, a, group, .{ .native_primary_mount_readiness = table_id });
    }

    pub fn nativePrimaryMountControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_mount_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.InvalidNativePrimaryReadiness;
    }

    pub fn nativePrimaryTableReadiness(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, table_id: u64) !@import("../metadata/native_primary_readiness.zig").TableStatus {
        const Status = @import("../metadata/native_primary_readiness.zig").TableStatus;
        return self.catalogProjection(Status, a, group, .{ .native_primary_table_readiness = table_id });
    }

    pub fn nativePrimaryBirthControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_birth_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn nativePrimaryCreatePlanJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, table: @import("../metadata/table_manager.zig").TableRecord) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_create_plan = table });
    }

    pub fn nativePrimaryRestorePlanJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").RestorePlanRequest) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_restore_plan = request });
    }

    pub fn nativePrimaryWriterResumeCutJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_writer_resume_cut = data_group });
    }

    pub fn nativePrimaryWriterCutJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_writer_cut = data_group });
    }

    pub fn nativePrimaryReclaimCut(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").Retirement.ReclaimRequest) !?@import("../metadata/native_primary_birth.zig").Retirement.ReclaimCut {
        return self.catalogProjection(?@import("../metadata/native_primary_birth.zig").Retirement.ReclaimCut, a, group, .{ .native_primary_reclaim_cut = request });
    }

    pub fn nativeCanceledRestoreReclaimCutJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, request: @import("../metadata/native_primary_birth.zig").Retirement.ReclaimRequest) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_canceled_restore_reclaim_cut = request });
    }

    pub fn nativePrimaryPreparationCutJson(self: *RaftApplyStore, a: std.mem.Allocator, group: u64, data_group: u64) ![]u8 {
        return self.catalogProjection([]u8, a, group, .{ .native_primary_preparation_cut = data_group });
    }

    pub fn nativePrimaryReadinessControl(self: *RaftApplyStore, group: u64, bytes: []const u8, observe: bool) !void {
        const ok = try self.catalogProjection(bool, self.alloc, group, .{ .native_primary_readiness_control = .{ .bytes = bytes, .observe = observe } });
        if (!ok) return error.MetadataMutationOutcomeUnknown;
    }

    pub fn managedTableFileControlJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: @import("../metadata/managed_table_file.zig").Control) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .managed_table_file = request });
    }

    pub fn storeRootControlJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_initial_retirement_wire.Control) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .store_root_control = request });
    }
    pub fn validateStoreRootEnrollmentProtocol(self: *RaftApplyStore, group_id: u64) !void {
        const valid = try self.catalogProjection(bool, self.alloc, group_id, .validate_store_root_enrollment_protocol);
        if (!valid) return error.TableTopologyProtocolUpgradeRequired;
    }
    pub fn fkInitialParentDecisionJson(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: fk_generation_publication.DecisionRequest) ![]u8 {
        return self.catalogProjection([]u8, alloc, group_id, .{ .fk_initial_parent_decision = request });
    }
    pub fn getChangefeedControl(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, id: feed.Id) ![]u8 {
        return self.catalogProjection([]u8, a, group_id, .{ .changefeed_control = id });
    }

    pub fn getChangefeedAuthority(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64) !?feed.Stamp {
        return self.catalogProjection(?feed.Stamp, a, group_id, .{ .changefeed_authority = {} });
    }

    pub fn scanChangefeedMaintenance(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, now: u64, after: ?feed.Id) !feed.MaintenanceScan {
        return self.catalogProjection(feed.MaintenanceScan, a, group_id, .{ .changefeed_maintenance = .{ .now = now, .after = after } });
    }

    pub fn scanChangefeedCandidates(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, now: u64, after: ?feed.Id, pressure: bool) !feed.MaintenanceScan {
        if (!pressure) return self.scanChangefeedMaintenance(a, group_id, now, after);
        return self.catalogProjection(feed.MaintenanceScan, a, group_id, .{ .changefeed_pressure = .{ .now = now, .after = after } });
    }

    pub fn getSourceControl(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, table_id: u64, source_id: source.Digest) ![]u8 {
        return self.catalogProjection([]u8, a, group_id, .{ .source_control = .{ .table_id = table_id, .source_id = source_id } });
    }

    pub fn sourceCheckpointActors(self: *RaftApplyStore, group_id: u64, owner_group: u64, after: ?@import("../metadata/source_legacy_intake.zig").CheckpointActor) !@import("../metadata/source_legacy_intake.zig").CheckpointPage {
        return self.sourceCheckpointActorsFiltered(group_id, owner_group, after, false);
    }

    pub fn sourceCheckpointActorsFiltered(self: *RaftApplyStore, group_id: u64, owner_group: u64, after: ?@import("../metadata/source_legacy_intake.zig").CheckpointActor, unprepared: bool) !@import("../metadata/source_legacy_intake.zig").CheckpointPage {
        const index = @import("../metadata/source_legacy_intake.zig");
        const actors = try self.catalogProjection([]index.CheckpointActor, self.alloc, group_id, .{ .source_checkpoint_actors = .{ .owner_group = owner_group, .after = after, .unprepared = unprepared } });
        defer self.alloc.free(actors);
        var page: index.CheckpointPage = .{};
        if (actors.len > page.actors.len) return error.InvalidSourceControl;
        @memcpy(page.actors[0..actors.len], actors);
        page.len = actors.len;
        return page;
    }

    pub fn legacyReplicationSourceIntakeAllowed(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, table_id: u64, ordinal: u32, definition: source.Digest) !bool {
        return self.catalogProjection(bool, a, group_id, .{ .legacy_source_intake = .{ .table_id = table_id, .ordinal = ordinal, .definition = definition } });
    }

    pub fn nativeSourceRecoveryScope(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, table_id: u64, ordinal: u32, definition: source.Digest) !?source.Scope {
        return self.catalogProjection(?source.Scope, a, group_id, .{ .native_source_recovery_scope = .{ .table_id = table_id, .ordinal = ordinal, .definition = definition } });
    }

    pub fn captureSourceScope(self: *RaftApplyStore, a: std.mem.Allocator, query: source_scope.Query) !source_scope.Snapshot {
        return self.catalogProjection(source_scope.Snapshot, a, query.metadata_group_id, .{ .capture_source_scope = query });
    }

    pub fn getPgPublication(self: *RaftApplyStore, a: std.mem.Allocator, group_id: u64, database: feed.Digest, name: []const u8) !?std.json.Parsed(publication.Record) {
        const bytes = try self.catalogProjection(?[]u8, a, group_id, .{ .pg_publication = .{ .database = database, .name = name } }) orelse return null;
        defer a.free(bytes);
        return try publication.parseRecord(a, bytes);
    }

    fn catalogProjection(self: *RaftApplyStore, comptime T: type, alloc: std.mem.Allocator, group_id: u64, request: contract.CatalogProjectionRequest) !T {
        const bytes = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(bytes);
        return self.projectionWithAllocator(T, alloc, .{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(bytes) });
    }

    pub fn latestCheckpoint(self: *RaftApplyStore, group_id: u64) !?AppliedMetadataCheckpoint {
        return self.projection(?AppliedMetadataCheckpoint, .{ .kind = .latest_checkpoint, .group_id = group_id });
    }

    pub fn getMetadataIncarnation(self: *RaftApplyStore, group_id: u64) !?metadata_incarnation.MetadataClusterIncarnation {
        return try self.projection(?metadata_incarnation.MetadataClusterIncarnation, .{ .kind = .metadata_incarnation, .group_id = group_id });
    }

    pub fn getDenseNativeStorageProtocolActivationVersion(self: *RaftApplyStore, group_id: u64) !u16 {
        return try self.projection(u16, .{ .kind = .dense_native_storage_protocol_activation_version, .group_id = group_id });
    }

    pub fn getRuntimeStatusProtocolActivationVersion(self: *RaftApplyStore, group_id: u64) !u16 {
        return try self.projection(u16, .{ .kind = .runtime_status_protocol_activation_version, .group_id = group_id });
    }

    pub fn listPlacementVersionFences(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) ![]metadata_reconciler.PlacementVersionFence {
        return try self.projectionWithAllocator(
            []metadata_reconciler.PlacementVersionFence,
            alloc,
            .{ .kind = .placement_version_fences, .group_id = group_id },
        );
    }

    pub fn nextActiveSplitTransition(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, after: u64) !?metadata.SplitTransitionRecord {
        return (try self.nextActiveRangeTransition(alloc, group, after, false)).split;
    }

    pub fn nextActiveRangeTransition(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, after: u64, include_merge: bool) !contract.RangeWork {
        return try self.projectionWithAllocator(contract.RangeWork, alloc, .{ .kind = .next_active_range_transition, .group_id = group, .arg0 = after, .arg1 = @intFromBool(include_merge) });
    }

    pub fn listShardPlacementIntents(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, shard: u64) ![]raft_reconciler.PlacementIntent {
        return try self.projectionWithAllocator([]raft_reconciler.PlacementIntent, alloc, .{ .kind = .shard_placement_intents, .group_id = group, .arg0 = shard });
    }

    pub fn listSplitTransitions(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.SplitTransitionRecord {
        return try self.projectionWithAllocator([]metadata.SplitTransitionRecord, alloc, .{ .kind = .split_transitions, .group_id = group_id });
    }

    pub fn listPlacementIntents(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]raft_reconciler.PlacementIntent {
        return try self.projectionWithAllocator([]raft_reconciler.PlacementIntent, alloc, .{ .kind = .placement_intents, .group_id = group_id });
    }

    pub fn listLocalPlacementIntents(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, node_id: u64) ![]raft_reconciler.PlacementIntent {
        return try self.projectionWithAllocator([]raft_reconciler.PlacementIntent, alloc, .{ .kind = .local_placement_intents, .group_id = group_id, .arg0 = node_id });
    }

    pub fn freePlacementIntents(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []raft_reconciler.PlacementIntent) void {
        for (values) |value| raft_reconciler.freeIntentOwned(alloc, value);
        alloc.free(values);
    }

    pub fn listNodes(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.NodeRecord {
        return try self.projectionWithAllocator([]metadata.NodeRecord, alloc, .{ .kind = .nodes, .group_id = group_id });
    }

    pub fn freeNodes(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.NodeRecord) void {
        for (values) |value| metadata_table_manager.freeNode(alloc, value);
        alloc.free(values);
    }

    pub fn listStores(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.StoreRecord {
        return try self.projectionWithAllocator([]metadata.StoreRecord, alloc, .{ .kind = .stores, .group_id = group_id });
    }

    pub fn freeStores(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.StoreRecord) void {
        for (values) |value| metadata_table_manager.freeStore(alloc, value);
        alloc.free(values);
    }

    pub fn listMergeTransitions(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.MergeTransitionRecord {
        return try self.projectionWithAllocator([]metadata.MergeTransitionRecord, alloc, .{ .kind = .merge_transitions, .group_id = group_id });
    }

    pub fn getMergeTransition(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, transition_id: u64) !?metadata.MergeTransitionRecord {
        return self.projectionWithAllocator(?metadata.MergeTransitionRecord, alloc, .{ .kind = .merge_transition, .group_id = group_id, .arg0 = transition_id });
    }

    pub fn nextPrivacyTable(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, now: i64) !?metadata.TableRecord {
        return self.catalogProjection(?metadata.TableRecord, alloc, group_id, .{ .privacy_due_table = now }) catch |err| switch (err) {
            error.InvalidArgument => error.InvalidDerivedCatalogIndex,
            else => err,
        };
    }

    pub fn tableByName(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8) !?metadata.TableRecord {
        return self.catalogProjection(?metadata.TableRecord, alloc, group_id, .{ .table_by_name = name }) catch |err| switch (err) {
            error.InvalidArgument => error.InvalidDerivedCatalogIndex,
            else => err,
        };
    }

    pub fn listPlanningTables(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.TableRecord {
        return self.catalogProjection([]metadata.TableRecord, alloc, group_id, .planning_tables);
    }

    pub fn listTables(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.TableRecord {
        return try self.projectionWithAllocator([]metadata.TableRecord, alloc, .{ .kind = .tables, .group_id = group_id });
    }

    pub fn captureCatalogProjection(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        deadline_ns: ?u64,
    ) !CatalogProjectionSnapshot {
        return self.captureCatalogProjectionWithBudget(alloc, group_id, .{ .deadline_ns = deadline_ns });
    }

    pub fn captureCatalogProjectionWithBudget(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, budget: ProjectionBudget) !CatalogProjectionSnapshot {
        return self.captureCatalogWithBudget(alloc, group_id, .catalog_projection, "", budget);
    }

    fn projectionControl(budget: *const ProjectionBudget) abi.ControlledJsonOperationRequest {
        const deadline = (ProjectionBudget{}).deadlineFrom(budget.*);
        const Callback = struct {
            fn canceled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        return .{
            .execution_deadline_ns = deadline orelse 0,
            .has_execution_deadline = @intFromBool(deadline != null),
            .cancellation_ctx = @ptrCast(@constCast(&budget.cancellation)),
            .cancellation_fn = if (budget.cancellation.is_cancelled_fn != null) Callback.canceled else null,
        };
    }

    fn captureCatalogWithBudget(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, kind: abi.MetadataProjectionKind, name: []const u8, budget: ProjectionBudget) !CatalogProjectionSnapshot {
        try budget.checkpoint();
        const control = projectionControl(&budget);
        // Older providers still take the native deadline in arg0. The
        // synchronous request borrows only a nonblocking probe.
        const snapshot = self.projectionWithAllocator(CatalogProjectionSnapshot, alloc, .{
            .kind = kind,
            .group_id = group_id,
            .key = .fromSlice(name),
            .arg0 = control.execution_deadline_ns,
            .control = control,
        }) catch |err| return switch (err) {
            error.InvalidArgument => if (kind == .catalog_projection) err else error.InvalidDerivedCatalogIndex,
            error.Timeout => error.CatalogRoutingSnapshotTimeout,
            else => err,
        };
        errdefer {
            self.freeTables(alloc, snapshot.tables);
            self.freeRanges(alloc, snapshot.ranges);
        }
        try budget.checkpoint();
        return snapshot;
    }

    pub fn captureCatalogTableProjection(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8, deadline_ns: ?u64) !CatalogProjectionSnapshot {
        return self.captureCatalogTablePoint(alloc, group_id, name, .init(deadline_ns), false);
    }

    pub fn captureCatalogTableDefinition(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8, deadline_ns: ?u64) !CatalogProjectionSnapshot {
        return self.captureCatalogTablePoint(alloc, group_id, name, .init(deadline_ns), true);
    }

    pub fn captureCatalogTablePoint(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8, budget: ProjectionBudget, comptime with_definition: bool) !CatalogProjectionSnapshot {
        return self.captureCatalogWithBudget(alloc, group_id, if (with_definition) .catalog_table_definition else .catalog_table_projection, name, budget);
    }

    pub fn captureCatalogCursor(self: *RaftApplyStore, group_id: u64) !CatalogCursor {
        return try self.projection(CatalogCursor, .{
            .kind = .catalog_cursor,
            .group_id = group_id,
        });
    }

    pub fn freeTables(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.TableRecord) void {
        for (values) |value| metadata_table_manager.freeTable(alloc, value);
        alloc.free(values);
    }

    pub fn getTable(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64) !?metadata.TableRecord {
        return try self.projectionWithAllocator(?metadata.TableRecord, alloc, .{ .kind = .table, .group_id = group_id, .arg0 = table_id });
    }

    pub fn resolverCatalogRead(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, input: @import("../metadata/resolver_catalog_read.zig").Request) ![]u8 {
        return self.resolverCatalogReadWithBudget(alloc, group_id, input, .{}, .{});
    }

    pub fn resolverCatalogReadWithBudget(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        input: @import("../metadata/resolver_catalog_read.zig").Request,
        budget: ProjectionBudget,
        captured: @import("antfly_local_sources").api_operation.CatalogCapture,
    ) ![]u8 {
        const bytes = try std.json.Stringify.valueAlloc(alloc, input, .{});
        defer alloc.free(bytes);
        var response: abi.OwnedBytes = .{};
        statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &.{
            .kind = .resolver_catalog_read,
            .group_id = group_id,
            .key = .fromSlice(bytes),
            .control = projectionControl(&budget),
            .captured_ctx = captured.ctx,
            .captured_fn = captured.notify,
        }, &response)) catch |err| return if (err == error.Timeout) error.CatalogRoutingSnapshotTimeout else err;
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return alloc.dupe(u8, response.slice());
    }
    pub fn resolverProjectionValid(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table: metadata.TableRecord) !bool {
        const bytes = try std.json.Stringify.valueAlloc(alloc, table, .{});
        defer alloc.free(bytes);
        return self.projectionWithAllocator(bool, alloc, .{ .kind = .resolver_projection_valid, .group_id = group_id, .key = .fromSlice(bytes) });
    }
    pub fn pendingResolverNamespaceWork(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, standalone: bool) !?@import("../metadata/resolver_authority.zig").ReplayWork {
        return self.projectionWithAllocator(?@import("../metadata/resolver_authority.zig").ReplayWork, alloc, .{ .kind = .resolver_namespace_work, .group_id = group_id, .arg0 = 3, .arg1 = @intFromBool(standalone) });
    }
    pub fn pendingResolverNamespaceTable(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !?metadata.TableRecord {
        return self.projectionWithAllocator(?metadata.TableRecord, alloc, .{ .kind = .resolver_namespace_work, .group_id = group_id });
    }
    pub fn pendingResolverNamespaceDrop(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !?u64 {
        return self.projectionWithAllocator(?u64, alloc, .{ .kind = .resolver_namespace_work, .group_id = group_id, .arg0 = 2 });
    }
    pub fn pendingResolverNamespaceSources(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.TableRecord {
        return self.projectionWithAllocator([]metadata.TableRecord, alloc, .{ .kind = .resolver_namespace_work, .group_id = group_id, .arg0 = 1 });
    }
    pub fn tableDefinitionReplacementOutcome(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, term: u64, index: u64, expected: metadata.TableRecord, replacement: metadata.TableRecord) !metadata_table_manager.TableDefinitionApplyOutcome {
        const bytes = try std.json.Stringify.valueAlloc(alloc, .{ .current = expected, .replacement = replacement, .term = term, .index = index }, .{});
        defer alloc.free(bytes);
        return self.projectionWithAllocator(metadata_table_manager.TableDefinitionApplyOutcome, alloc, .{ .kind = .resolver_namespace_replacement_matches, .group_id = group_id, .arg0 = 1, .key = .fromSlice(bytes) });
    }
    pub fn resolverNamespaceReplacementMatches(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, current: metadata.TableRecord, replacement: metadata.TableRecord) !bool {
        const bytes = try std.json.Stringify.valueAlloc(alloc, .{ .current = current, .replacement = replacement }, .{});
        defer alloc.free(bytes);
        return self.projectionWithAllocator(bool, alloc, .{ .kind = .resolver_namespace_replacement_matches, .group_id = group_id, .key = .fromSlice(bytes) });
    }

    pub fn raftSnapshotPolicy(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, target: u64) !@import("../metadata/api.zig").RaftSnapshotPolicy {
        return self.projectionWithAllocator(@import("../metadata/api.zig").RaftSnapshotPolicy, alloc, .{ .kind = .raft_snapshot_policy, .group_id = group, .arg0 = target });
    }

    pub fn getRange(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, range_group_id: u64) !?metadata.RangeRecord {
        return try self.projectionWithAllocator(?metadata.RangeRecord, alloc, .{
            .kind = .range,
            .group_id = group_id,
            .arg0 = range_group_id,
        });
    }

    pub fn captureTableDropProjection(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_name: []const u8,
    ) !?TableDropProjection {
        return self.projectionWithAllocator(?TableDropProjection, alloc, .{
            .kind = .table_drop_projection,
            .group_id = group_id,
            .key = .fromSlice(table_name),
        }) catch |err| switch (err) {
            error.InvalidArgument => error.InvalidDerivedCatalogIndex,
            else => err,
        };
    }

    pub fn captureTableCreateGeneration(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        table_id: u64,
    ) !u64 {
        _ = alloc;
        return self.projection(u64, .{
            .kind = .table_create_generation,
            .group_id = group_id,
            .arg0 = table_id,
        }) catch |err| switch (err) {
            error.InvalidArgument => error.InvalidDerivedCatalogIndex,
            else => err,
        };
    }

    pub fn captureTableRestoreAdmission(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected_table: metadata.TableRecord,
    ) !TableRestoreAdmission {
        const request_json = try std.json.Stringify.valueAlloc(alloc, expected_table, .{});
        defer alloc.free(request_json);
        return self.projection(TableRestoreAdmission, .{
            .kind = .table_restore_admission,
            .group_id = group_id,
            .key = .fromSlice(request_json),
        }) catch |err| switch (err) {
            error.InvalidArgument => error.InvalidDerivedCatalogIndex,
            else => err,
        };
    }

    pub fn verifyTableCreateProjectionExact(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected_table: metadata.TableRecord,
        expected_ranges: []const metadata.RangeRecord,
    ) !void {
        const request_json = try std.json.Stringify.valueAlloc(alloc, .{
            .table = expected_table,
            .ranges = expected_ranges,
        }, .{});
        defer alloc.free(request_json);
        _ = self.projection(bool, .{
            .kind = .verify_table_create_projection,
            .group_id = group_id,
            .key = .fromSlice(request_json),
        }) catch |err| switch (err) {
            error.InvalidArgument => return error.InvalidDerivedCatalogIndex,
            else => return err,
        };
    }

    pub fn getTableTransitionFence(self: *RaftApplyStore, group_id: u64, table_id: u64) !TableTransitionFence {
        return try self.projection(TableTransitionFence, .{ .kind = .table_transition_fence, .group_id = group_id, .arg0 = table_id });
    }

    pub fn listSchemaProgress(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.SchemaProgressRecord {
        return try self.projectionWithAllocator([]metadata.SchemaProgressRecord, alloc, .{ .kind = .schema_progress, .group_id = group_id });
    }

    pub fn freeSchemaProgress(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.SchemaProgressRecord) void {
        alloc.free(values);
    }

    pub fn listRestoreProgress(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.RestoreProgressRecord {
        return try self.projectionWithAllocator([]metadata.RestoreProgressRecord, alloc, .{ .kind = .restore_progress, .group_id = group_id });
    }

    pub fn listActiveRestoreRanges(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.RangeRecord {
        return self.projectionWithAllocator(
            []metadata.RangeRecord,
            alloc,
            .{ .kind = .active_restore_ranges, .group_id = group_id },
        ) catch |err| switch (err) {
            error.InvalidArgument => error.InvalidDerivedCatalogIndex,
            else => err,
        };
    }

    pub fn ensureQueryCatalogIndexes(self: *RaftApplyStore, group_id: u64) !void {
        _ = try self.projection(bool, .{ .kind = .verify_query_catalog_indexes, .group_id = group_id });
    }

    pub fn ensureDerivedCatalogIndexes(self: *RaftApplyStore, group_id: u64) !void {
        _ = try self.projection(bool, .{ .kind = .ensure_derived_catalog_indexes, .group_id = group_id });
    }

    pub fn rebuildDerivedCatalogIndexes(self: *RaftApplyStore, group_id: u64) !void {
        _ = try self.projection(bool, .{ .kind = .rebuild_derived_catalog_indexes, .group_id = group_id });
    }

    pub fn freeRestoreProgress(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.RestoreProgressRecord) void {
        for (values) |value| metadata_table_manager.freeRestoreProgress(alloc, value);
        alloc.free(values);
    }

    pub fn listReplicationSourceStatuses(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.ReplicationSourceStatusRecord {
        return try self.projectionWithAllocator([]metadata.ReplicationSourceStatusRecord, alloc, .{ .kind = .replication_source_statuses, .group_id = group_id });
    }

    pub fn freeReplicationSourceStatuses(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.ReplicationSourceStatusRecord) void {
        for (values) |value| metadata_table_manager.freeReplicationSourceStatus(alloc, value);
        alloc.free(values);
    }

    pub fn nativeRootProducerCohortSealed(self: *RaftApplyStore, group_id: u64, destination: []const u8, binding: [32]u8) !bool {
        if (destination.len == 0 or destination.len > 255) return error.InvalidSourceControl;
        var key: [32 + 255]u8 = undefined;
        @memcpy(key[0..32], &binding);
        @memcpy(key[32..][0..destination.len], destination);
        return try self.projection(bool, .{ .kind = .native_root_producer_cohort_sealed, .group_id = group_id, .key = .fromSlice(key[0 .. 32 + destination.len]) });
    }

    pub fn nativeRootProducerCohortReady(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, destination: []const u8) !bool {
        return try self.projectionWithAllocator(bool, alloc, .{ .kind = .native_root_producer_cohort, .group_id = group_id, .key = .fromSlice(destination) });
    }

    pub fn observeNativeSnapshotCapture(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, record: metadata.ReplicationSourceStatusRecord, offset: u64, require_sealed: bool) !?metadata.CapturedNativeSnapshotPage {
        var key: [9]u8 = undefined;
        std.mem.writeInt(u64, key[0..8], offset, .little);
        key[8] = @intFromBool(require_sealed);
        return try self.projectionWithAllocator(?metadata.CapturedNativeSnapshotPage, alloc, .{
            .kind = .native_snapshot_capture,
            .group_id = group_id,
            .arg0 = record.table_id,
            .arg1 = record.source_ordinal,
            .key = .fromSlice(&key),
        });
    }

    pub fn getNativeSnapshotRows(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64, ordinal: u32) !?[]u8 {
        return try self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .native_snapshot_rows, .group_id = group_id, .arg0 = table_id, .arg1 = ordinal });
    }

    pub fn getReplicationSourceStatus(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, table_id: u64, ordinal: u32) !?metadata.ReplicationSourceStatusRecord {
        return try self.projectionWithAllocator(?metadata.ReplicationSourceStatusRecord, alloc, .{ .kind = .replication_source_status, .group_id = group_id, .arg0 = table_id, .arg1 = ordinal });
    }

    pub fn listExtensionPackages(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]extension_domain.PackageManifest {
        return try self.projectionWithAllocator([]extension_domain.PackageManifest, alloc, .{ .kind = .extension_packages, .group_id = group_id });
    }

    pub fn freeExtensionPackages(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []extension_domain.PackageManifest) void {
        for (values) |*value| value.deinitOwned(alloc);
        alloc.free(values);
    }

    pub fn prepareExtensionPackageRegistration(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, record: extension_domain.PackageManifest) !void {
        _ = try self.catalogProjection(bool, alloc, group_id, .{ .sql_extension_registration_preflight = record });
    }

    pub fn prepareSqlExtensionDefault(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: extension_domain.sql_package.Promotion) !extension_domain.sql_package.PromotionReceipt {
        return self.catalogProjection(extension_domain.sql_package.PromotionReceipt, alloc, group_id, .{ .sql_extension_default_preflight = request });
    }

    pub fn getSqlExtensionControl(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, name: []const u8) !?extension_domain.sql_package.PackageControl {
        return self.catalogProjection(?extension_domain.sql_package.PackageControl, alloc, group_id, .{ .sql_extension_control = name });
    }

    pub fn listSqlExtensionControls(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]extension_domain.sql_package.PackageControl {
        return self.catalogProjection([]extension_domain.sql_package.PackageControl, alloc, group_id, .sql_extension_controls);
    }

    pub fn freeSqlExtensionControls(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []extension_domain.sql_package.PackageControl) void {
        for (values) |*value| value.deinitOwned(alloc);
        alloc.free(values);
    }

    pub fn listInstalledExtensions(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]extension_domain.InstalledExtension {
        return try self.projectionWithAllocator([]extension_domain.InstalledExtension, alloc, .{ .kind = .installed_extensions, .group_id = group_id });
    }

    pub fn freeInstalledExtensions(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []extension_domain.InstalledExtension) void {
        for (values) |*value| value.deinitOwned(alloc);
        alloc.free(values);
    }

    pub fn listExtensionMembers(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]extension_domain.ExtensionMember {
        return try self.projectionWithAllocator([]extension_domain.ExtensionMember, alloc, .{ .kind = .extension_members, .group_id = group_id });
    }

    pub fn freeExtensionMembers(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []extension_domain.ExtensionMember) void {
        for (values) |*value| value.deinitOwned(alloc);
        alloc.free(values);
    }

    pub fn listExtensionDependencies(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]extension_domain.ExtensionDependency {
        return try self.projectionWithAllocator([]extension_domain.ExtensionDependency, alloc, .{ .kind = .extension_dependencies, .group_id = group_id });
    }

    pub fn extensionLifecycleDeltaApplied(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        delta: anytype,
    ) !bool {
        const request_json = try std.json.Stringify.valueAlloc(alloc, delta, .{});
        defer alloc.free(request_json);
        return try self.projection(bool, .{
            .kind = .extension_lifecycle_delta_applied,
            .group_id = group_id,
            .key = .fromSlice(request_json),
        });
    }

    pub fn freeExtensionDependencies(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []extension_domain.ExtensionDependency) void {
        for (values) |*value| value.deinitOwned(alloc);
        alloc.free(values);
    }

    pub fn listShuffleJoinLeases(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.ShuffleJoinLeaseRecord {
        return try self.projectionWithAllocator([]metadata.ShuffleJoinLeaseRecord, alloc, .{ .kind = .shuffle_join_leases, .group_id = group_id });
    }

    pub fn freeShuffleJoinLeases(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.ShuffleJoinLeaseRecord) void {
        alloc.free(values);
    }

    pub fn listRanges(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]metadata.RangeRecord {
        return try self.projectionWithAllocator([]metadata.RangeRecord, alloc, .{ .kind = .ranges, .group_id = group_id });
    }

    pub fn freeRanges(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.RangeRecord) void {
        for (values) |value| metadata_table_manager.freeRange(alloc, value);
        alloc.free(values);
    }

    pub fn freeSplitTransitions(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.SplitTransitionRecord) void {
        for (values) |value| metadata_table_manager.freeSplitTransitionRecord(alloc, value);
        alloc.free(values);
    }

    pub fn freeMergeTransitions(_: *RaftApplyStore, alloc: std.mem.Allocator, values: []metadata.MergeTransitionRecord) void {
        for (values) |value| metadata_table_manager.freeMergeTransitionRecord(alloc, value);
        alloc.free(values);
    }

    pub fn getReconcileLease(self: *RaftApplyStore, group_id: u64) !?metadata.ReconcileLeaseRecord {
        return try self.projection(?metadata.ReconcileLeaseRecord, .{ .kind = .reconcile_lease, .group_id = group_id });
    }

    pub fn getReallocationRequest(self: *RaftApplyStore, group_id: u64) !?metadata.ReallocationRequestRecord {
        return try self.projection(?metadata.ReallocationRequestRecord, .{ .kind = .reallocation_request, .group_id = group_id });
    }

    pub fn getShuffleJoinLease(self: *RaftApplyStore, group_id: u64, job_id: u64) !?metadata.ShuffleJoinLeaseRecord {
        return try self.projection(?metadata.ShuffleJoinLeaseRecord, .{ .kind = .shuffle_join_lease, .group_id = group_id, .arg0 = job_id });
    }

    pub fn listRestoreJobRows(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]RestoreJobRow {
        return try self.projectionWithAllocator([]RestoreJobRow, alloc, .{ .kind = .restore_job_rows, .group_id = group_id });
    }

    pub fn nativeRestoreManifestRequired(self: *RaftApplyStore, group_id: u64) !bool {
        return self.catalogProjection(bool, self.alloc, group_id, .native_restore_manifest_required);
    }

    pub fn getSecretCollection(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, scope: []const u8) !?[]u8 {
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &.{ .kind = .secret_collection, .group_id = group_id, .key = .fromSlice(scope) }, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len == 0) return null;
        return try alloc.dupe(u8, response.slice());
    }

    pub fn getRestoreJobRecord(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, logical_key: []const u8) !?[]u8 {
        // arg0 selects the compact row for checkpoint acknowledgement without
        // transporting or hashing the immutable inputs again.
        return try self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .restore_job_value, .group_id = group_id, .key = .fromSlice(logical_key), .arg0 = 1 });
    }

    pub fn getRestoreJobValue(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, key: []const u8) !?[]u8 {
        return try self.projectionWithAllocator(?[]u8, alloc, .{ .kind = .restore_job_value, .group_id = group_id, .key = .fromSlice(key) });
    }

    // Job values are opaque bytes; the kernel returns them directly rather
    // than encoding ciphertext or checkpoints as JSON strings a second time.
    fn jobStateBytes(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, request: contract.CatalogProjectionRequest) !?[]u8 {
        const encoded = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(encoded);
        var response: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_metadata_apply_store_projection(self.handle, &.{ .kind = .system_catalog, .group_id = group_id, .key = .fromSlice(encoded) }, &response));
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return if (response.len == 0) null else try alloc.dupe(u8, response.slice());
    }
    pub fn getJobState(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, key: []const u8) !?[]u8 {
        return self.jobStateBytes(alloc, group_id, .{ .job_state_get = key });
    }
    pub fn scanJobState(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, after: ?[]const u8) ![]u8 {
        return (try self.jobStateBytes(alloc, group_id, .{ .job_state_scan = after })) orelse error.StorageKernelFailure;
    }
    pub fn getJobOwnerCount(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, owner: []const u8) !u64 {
        return self.catalogProjection(u64, alloc, group_id, .{ .job_owner_count = owner });
    }

    pub fn freeRestoreJobRows(_: *RaftApplyStore, alloc: std.mem.Allocator, rows: []RestoreJobRow) void {
        for (rows) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
        }
        alloc.free(rows);
    }

    pub fn snapshotMaintenanceStats(self: *const RaftApplyStore) MaintenanceStats {
        return @constCast(self).projection(MaintenanceStats, .{ .kind = .maintenance_stats }) catch .{};
    }

    fn projectionCallback(context: ?*anyopaque, signal: *const abi.MetadataProjectionSignal) callconv(.c) void {
        const registration: *ListenerRegistration = @ptrCast(@alignCast(context orelse return));
        const listener = registration.projection orelse return;
        listener.onProjectionSignal(.{
            .kind = switch (signal.kind) {
                .metadata_incarnation => .metadata_incarnation,
                .table => .table,
                .range => .range,
                .store => .store,
                .placement_intent => .placement_intent,
                .reconcile_lease => .reconcile_lease,
                .shuffle_join_lease => .shuffle_join_lease,
                .split_transition => .split_transition,
                .merge_transition => .merge_transition,
                .schema_progress => .schema_progress,
                .restore_progress => .restore_progress,
                .restore_job => .restore_job,
                .replication_source_status => .replication_source_status,
            },
            .metadata_group_id = signal.metadata_group_id,
            .table_name = if (signal.table_name.len == 0) null else signal.table_name.slice(),
            .table_id = signal.table_id,
            .group_id = signal.group_id,
            .store_id = signal.store_id,
            .node_id = signal.node_id,
            .store_reports_changed = signal.store_reports_changed != 0,
            .store_runtime_changed = signal.store_runtime_changed != 0,
            .store_group_ids = if (signal.has_store_group_ids != 0) (if (signal.store_group_ids) |ids| ids[0..signal.store_group_ids_len] else &.{}) else null,
        });
    }

    fn beforeProjectionCommitCallback(context: ?*anyopaque) callconv(.c) void {
        const registration: *ListenerRegistration = @ptrCast(@alignCast(context orelse return));
        const listener = registration.projection orelse return;
        listener.beginCommitBarrier();
    }

    fn afterProjectionCommitCallback(context: ?*anyopaque) callconv(.c) void {
        const registration: *ListenerRegistration = @ptrCast(@alignCast(context orelse return));
        const listener = registration.projection orelse return;
        listener.endCommitBarrier();
    }

    fn committedKeyCallback(context: ?*anyopaque, group_id: u64, key: abi.BorrowedBytes) callconv(.c) void {
        const registration: *ListenerRegistration = @ptrCast(@alignCast(context orelse return));
        const listener = registration.committed_key orelse return;
        listener.onCommittedKey(.{ .metadata_group_id = group_id, .key = key.slice() });
    }

    fn addListeners(self: *RaftApplyStore, projection_listener: ?ProjectionListener, committed_listener: ?CommittedKeyListener) !LifecycleListenerRegistration {
        if (projection_listener) |listener| try listener.validate();
        self.listeners_mutex.lockUncancelable(std.Options.debug_io);
        defer self.listeners_mutex.unlock(std.Options.debug_io);
        try self.listeners.ensureUnusedCapacity(self.alloc, 1);
        const registration = try self.alloc.create(ListenerRegistration);
        errdefer self.alloc.destroy(registration);
        registration.* = .{ .projection = projection_listener, .committed_key = committed_listener };
        const commit_barrier_kind = if (projection_listener) |listener| listener.commit_barrier_kind else null;
        try statusToError(abi.antfly_metadata_apply_store_add_listeners(self.handle, &.{
            .context = registration,
            .projection_fn = if (projection_listener != null) projectionCallback else null,
            .committed_key_fn = if (committed_listener != null) committedKeyCallback else null,
            .commit_barrier_kind = if (commit_barrier_kind) |kind| switch (kind) {
                .metadata_incarnation => .metadata_incarnation,
                .table => .table,
                .range => .range,
                .store => .store,
                .placement_intent => .placement_intent,
                .reconcile_lease => .reconcile_lease,
                .shuffle_join_lease => .shuffle_join_lease,
                .split_transition => .split_transition,
                .merge_transition => .merge_transition,
                .schema_progress => .schema_progress,
                .restore_progress => .restore_progress,
                .restore_job => .restore_job,
                .replication_source_status => .replication_source_status,
            } else .table,
            .has_commit_barrier_kind = @intFromBool(commit_barrier_kind != null),
            .before_projection_commit_fn = if (commit_barrier_kind != null) beforeProjectionCommitCallback else null,
            .after_projection_commit_fn = if (commit_barrier_kind != null) afterProjectionCommitCallback else null,
        }, &registration.id));
        self.listeners.appendAssumeCapacity(registration);
        return .{ .id = registration.id };
    }

    pub fn addProjectionListener(self: *RaftApplyStore, listener: ProjectionListener) !void {
        _ = try self.addListeners(listener, null);
    }

    pub fn addCommittedKeyListener(self: *RaftApplyStore, listener: CommittedKeyListener) !void {
        _ = try self.addListeners(null, listener);
    }

    pub fn addLifecycleListeners(self: *RaftApplyStore, projection_listener: ProjectionListener, committed_listener: CommittedKeyListener) !LifecycleListenerRegistration {
        return try self.addListeners(projection_listener, committed_listener);
    }
    pub fn removeLifecycleListeners(self: *RaftApplyStore, token: LifecycleListenerRegistration) bool {
        self.listeners_mutex.lockUncancelable(std.Options.debug_io);
        defer self.listeners_mutex.unlock(std.Options.debug_io);
        for (self.listeners.items, 0..) |registration, index| {
            if (registration.id != token.id) continue;
            if (abi.antfly_metadata_apply_store_remove_listeners(self.handle, token.id) == 0) return false;
            _ = self.listeners.orderedRemove(index);
            self.alloc.destroy(registration);
            return true;
        }
        return false;
    }
};

fn statusToError(status: abi.Status) !void {
    return error_identity.statusToError(status);
}

const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const store_report_update = @import("../metadata/store_report_update.zig");
const topology_protocol = @import("../metadata/topology_protocol.zig");

pub const consumer_tests = consumerTests();

fn consumerTests() type {
    const implementation_only = @hasDecl(@import("antfly_source_root"), "implementation_tests_only") and @import("antfly_source_root").implementation_tests_only;
    if (!(@import("builtin").is_test and !implementation_only)) return struct {};
    const Suite = struct {
        test "system catalog storage policy status crosses only the dedicated storage owner projection" {
            const a = std.testing.allocator;
            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/storage-policy-cabi", .{tmp.sub_path});
            defer a.free(root);
            var store = try RaftApplyStore.init(a, .{ .root_dir = root });
            defer store.deinit();
            const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
            const activation: topology_protocol.Activation = .{ .version = topology_protocol.current_version, .incarnation = @splat('7'), .member_count = 1, .membership_fingerprint = @splat(7) };
            try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = activation.incarnation });
            const enabled = try std.json.Stringify.valueAlloc(a, activation, .{});
            defer a.free(enabled);
            try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = enabled });
            var adoption = activation;
            adoption.version = topology_protocol.constraint_occupancy_version;
            const tracking = try (@import("../metadata/relation_reconciliation_command.zig").Command{ .adopt = adoption }).encodeAlloc(a);
            defer a.free(tracking);
            try store.applyStandaloneCommand(group, .{ .apply_relation_reconciliation = tracking });
            try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 7, .name = "rows", .schema_json = "{\"version\":1}" } });

            const request: system_catalog.ResolveMany = .{
                .include_storage_policy_status = true,
                .include_storage_bindings = true,
                .include_source_epoch = true,
                .storage_names = &.{"rows"},
                .storage_definition_ids = &.{7},
            };
            try std.testing.expectError(error.Forbidden, store.resolveSystemCatalogIdentities(a, group, request));
            try std.testing.expectError(error.Forbidden, store.resolveSystemCatalogIdentitiesWithContext(a, group, request, .{ .setting_admin = true }));
            const grant: @import("antfly_local_sources").api_operation.RequestContext = .{ .row_policy_install_authority = true };
            const cut = try store.resolveSystemCatalogIdentitiesWithContext(a, group, request, grant);
            defer cut.deinit(a);
            try std.testing.expectEqual(@as(u64, 7), cut.storage_tables[0].?.query_definition.?.table_id);
            try std.testing.expect(cut.storage_policy_status[0].?.inactive);
            try std.testing.expectEqual(@as(u64, 7), cut.storage_policy_status[0].?.table_id);
            var ordinary = request;
            ordinary.include_storage_policy_status = false;
            try std.testing.expectError(error.InvalidCatalogMutation, store.resolveSystemCatalogIdentitiesWithContext(a, group, ordinary, grant));
            ordinary.storage_definition_ids = &.{};
            const plain = try store.resolveSystemCatalogIdentitiesWithContext(a, group, ordinary, grant);
            defer plain.deinit(a);
            try std.testing.expect(plain.storage_tables[0].?.query_definition == null);
            try std.testing.expectEqual(@as(usize, 0), plain.storage_policy_status.len);

            // Exercise the packaged receiver directly. Sending the private
            // fields on the ordinary tag cannot confer policy authority, and
            // a mismatched or malformed private projection cannot run.
            const wrong_tag = try std.json.Stringify.valueAlloc(a, contract.CatalogProjectionRequest{ .catalog_resolve_many = request }, .{});
            defer a.free(wrong_tag);
            const wrong_mode = try std.json.Stringify.valueAlloc(a, contract.CatalogProjectionRequest{ .catalog_storage_policy_status = ordinary }, .{});
            defer a.free(wrong_mode);
            const mixed =
                \\{"catalog_storage_policy_status":{"storage_names":["rows"],"include_storage_policy_status":true,"include_storage_bindings":true,"include_source_epoch":true,"name_allocation":true}}
            ;
            for ([_][]const u8{ wrong_tag, wrong_mode, mixed }) |raw| {
                var result: abi.OwnedBytes = .{};
                defer abi.antfly_storage_owner_buffer_destroy(&result);
                try std.testing.expectEqual(.invalid_argument, abi.antfly_metadata_apply_store_projection(store.handle, &.{ .kind = .system_catalog, .group_id = group, .key = .fromSlice(raw) }, &result));
                try std.testing.expectEqual(@as(usize, 0), result.slice().len);
            }
        }

        test "SQL extension native adapter preserves control rejection identities and owned cold receipts" {
            const a = std.testing.allocator;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            var directory = std.testing.tmpDir(.{});
            defer directory.cleanup();
            const root = try std.fmt.allocPrint(scratch, ".zig-cache/tmp/{s}/extension-controls-cabi", .{directory.sub_path});
            const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
            const Factory = struct {
                fn package(version: []const u8, digest: []const u8) extension_domain.PackageManifest {
                    return .{
                        .name = "vector",
                        .version = version,
                        .digest = digest,
                        .relocatable = true,
                        .artifacts = &.{.{ .kind = .wasm, .path = "module.wasm", .digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }},
                        .install = .{ .scopes_supported = &.{.embedded_db}, .runtimes = &.{.{ .name = "sql", .mode = .wasm, .artifact = "module.wasm" }} },
                        .sql = .{ .default_version = "1", .exports = &.{.{ .name = "control_marker", .runtime = "sql", .export_name = "control_marker", .arguments = &.{.{ .type = .{ .scalar = .int64 } }}, .result = .{ .scalar = .int64 }, .strict = true, .volatility = .immutable }} },
                    };
                }
            };
            const one = Factory.package("1", "1111111111111111111111111111111111111111111111111111111111111111");
            const two = Factory.package("2", "2222222222222222222222222222222222222222222222222222222222222222");
            for ([_]bool{ false, true }) |cold| {
                var store = try RaftApplyStore.init(a, .{ .root_dir = root });
                defer store.deinit();
                if (!cold) {
                    const incarnation = "01010101010101010101010101010101".*;
                    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = incarnation });
                    try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = try std.json.Stringify.valueAlloc(scratch, topology_protocol.Activation{ .version = topology_protocol.sql_extension_version, .incarnation = incarnation, .member_count = 1, .membership_fingerprint = @splat(7) }, .{}) });
                    try store.prepareExtensionPackageRegistration(scratch, group, one);
                    try store.applyStandaloneCommand(group, .{ .upsert_extension_package = one });
                    try store.prepareExtensionPackageRegistration(scratch, group, two);
                    try store.applyStandaloneCommand(group, .{ .upsert_extension_package = two });
                }
                var changed = one;
                changed.digest = two.digest;
                try std.testing.expectError(error.InvalidSqlExtensionPackageMutation, store.prepareExtensionPackageRegistration(scratch, group, changed));
                var current = (try store.getSqlExtensionControl(a, group, "vector")).?;
                defer current.deinitOwned(a);
                const request: extension_domain.sql_package.Promotion = .{ .name = "vector", .identity = current.identity, .expected_generation = 1, .version = "2", .package_digest = try extension_domain.sql_package.digest(two.digest), .nonce = @splat(9) };
                const predicted = try store.prepareSqlExtensionDefault(scratch, group, request);
                if (!cold) try store.applyStandaloneCommand(group, .{ .promote_sql_extension_default = request });
                var stale = request;
                stale.nonce = @splat(10);
                try std.testing.expectError(error.SqlExtensionControlConflict, store.prepareSqlExtensionDefault(scratch, group, stale));
                var changed_nonce = request;
                changed_nonce.version = "1";
                changed_nonce.package_digest = try extension_domain.sql_package.digest(one.digest);
                try std.testing.expectError(error.SqlExtensionPromotionNonceConflict, store.prepareSqlExtensionDefault(scratch, group, changed_nonce));
                const controls = try store.listSqlExtensionControls(a, group);
                defer store.freeSqlExtensionControls(a, controls);
                try std.testing.expectEqual(@as(usize, 1), controls.len);
                try controls[0].validate();
                try std.testing.expectEqualStrings("2", controls[0].default_version);
                try std.testing.expectEqualDeep(predicted, controls[0].promotions[0]);
                try std.testing.expect((try store.getSqlExtensionControl(scratch, group, "missing")) == null);
            }
        }
        test "standalone catalog stores ordinary table settings across the production storage boundary" {
            const a = std.testing.allocator;
            var directory = std.testing.tmpDir(.{});
            defer directory.cleanup();
            const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/table-settings", .{directory.sub_path});
            defer a.free(root);
            const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
            const table: metadata.TableRecord = .{ .table_id = 7, .name = "patients", .indexes_json = "{}", .storage = .{ .dense_embeddings = .vector_store } };
            {
                var store = try RaftApplyStore.init(a, .{ .root_dir = root });
                defer store.deinit();
                try store.updateStandaloneCatalog(group, 0, .{ .auxiliary_json = "{}" });
                try store.updateStandaloneCatalog(group, 1, .{ .tables = &.{table} });
            }
            var reopened = try RaftApplyStore.init(a, .{ .root_dir = root });
            defer reopened.deinit();
            const stored = (try reopened.getTable(a, group, table.table_id)).?;
            defer metadata.table_manager.freeTable(a, stored);
            try std.testing.expectEqualStrings(table.name, stored.name);
            try std.testing.expectEqualDeep(table.storage, stored.storage);
        }

        test "linked metadata owner resolves a Raft snapshot format after reopen" {
            const a = std.testing.allocator;
            var directory = std.testing.tmpDir(.{});
            defer directory.cleanup();
            const path = try directory.dir.realPathFileAlloc(std.testing.io, ".", a);
            defer a.free(path);
            const group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
            const identity = "01010101010101010101010101010101".*;
            {
                var store = try RaftApplyStore.init(a, .{ .root_dir = path });
                defer store.deinit();
                try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = identity });
                try store.applyStandaloneCommand(group, .{ .upsert_table = .{ .table_id = 7, .name = "weather" } });
                try store.applyStandaloneCommand(group, .{ .upsert_range = .{ .group_id = 27, .table_id = 7, .start_key = "" } });
            }
            var reopened = try RaftApplyStore.init(a, .{ .root_dir = path });
            defer reopened.deinit();
            var clock = RaftApplyStore.ProjectionBudget.initIo(null, std.testing.io);
            clock.deadline_ns = clock.nowNs() +| 5 * std.time.ns_per_s;
            var stopped = std.atomic.Value(bool).init(false);
            clock.cancellation = .fromAtomic(&stopped);
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            inline for (.{ false, true }) |with_definition| {
                const point = try reopened.captureCatalogTablePoint(arena.allocator(), group, "weather", clock, with_definition);
                try std.testing.expectEqual(@as(usize, 1), point.tables.len);
                try std.testing.expectEqual(@as(u64, 7), point.tables[0].table_id);
                try std.testing.expectEqual(@as(usize, 1), point.ranges.len);
                try std.testing.expectEqual(@as(u64, 27), point.ranges[0].group_id);
            }
            stopped.store(true, .release);
            try std.testing.expectError(error.Canceled, reopened.captureCatalogTablePoint(arena.allocator(), group, "weather", clock, true));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, reopened.captureCatalogTablePoint(arena.allocator(), group, "weather", .init(0), false));
            try std.testing.expectError(error.InvalidArgument, reopened.nativePrimaryReadinessControl(group, "{}", false));
            try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, reopened.nativePrimaryTableReadiness(a, group, 7));
            for ([_]@FieldType(@import("../metadata/api.zig").RaftSnapshotPolicy, "format"){ .ordinary, .unassigned }, 27..) |format, target| {
                const policy = try reopened.raftSnapshotPolicy(a, group, target);
                try policy.validate(target);
                try std.testing.expectEqual(format, policy.format);
                try std.testing.expectEqual(identity, policy.metadata_incarnation);
            }
        }

        test "native metadata job state projections preserve CAS quotas cursors and cold ownership" {
            const a = std.testing.allocator;
            var directory = std.testing.tmpDir(.{});
            defer directory.cleanup();
            const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/native-job-state", .{directory.sub_path});
            defer a.free(root);
            const key = "documents/native-boundary";
            const value = "{\"owner\":\"alice\",\"state\":\"queued\"}";
            for ([_]bool{ false, true }) |cold| {
                var store = try RaftApplyStore.init(a, .{ .root_dir = root });
                defer store.deinit();
                if (!cold) {
                    try std.testing.expect((try store.getJobState(a, 41, key)) == null);
                    try store.applyStandaloneCommand(41, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = value } });
                    // A duplicate create must not replace the admitted owner or move
                    // quota to the competing principal across the compiled boundary.
                    try store.applyStandaloneCommand(41, .{ .compare_and_set_job_state = .{ .key = key, .expected_hash = "", .value = "{\"owner\":\"mallory\",\"state\":\"queued\"}" } });
                }
                const current = (try store.getJobState(a, 41, key)).?;
                defer a.free(current);
                try std.testing.expectEqualStrings(value, current);
                try std.testing.expectEqual(@as(u64, 1), try store.getJobOwnerCount(a, 41, "alice"));
                try std.testing.expectEqual(@as(u64, 0), try store.getJobOwnerCount(a, 41, "mallory"));
                const bytes = try store.scanJobState(a, 41, null);
                defer a.free(bytes);
                var page = try std.json.parseFromSlice(@import("../metadata/job_state.zig").Page, a, bytes, .{});
                defer page.deinit();
                try std.testing.expectEqual(@as(usize, 1), page.value.rows.len);
                try std.testing.expectEqualStrings(key, page.value.rows[0].key);
                try std.testing.expectEqualStrings(value, page.value.rows[0].value);
                try std.testing.expectError(error.InvalidDocumentCheckpoint, store.scanJobState(a, 41, ""));
                try std.testing.expectError(error.InvalidDocumentCheckpoint, store.scanJobState(a, 41, "../invalid"));
            }
        }
    };
    return Suite;
}

test "schema validation publication sequence snapshot private projection preserves both required authorities" {
    const Request = @import("../system_catalog/sequence_catalog.zig").SnapshotRequest;
    const Context = @import("antfly_local_sources").api_operation.RequestContext;
    var request: Request = .{ .targets = &.{.{ .table = "counter" }} };
    try std.testing.expect((try RaftApplyStore.sequenceSnapshotProjection(request, .{})) == .sql_sequence_snapshot);
    request.prepare_retirement = true;
    for ([_]Context{ .{}, .{ .setting_admin = true }, .{ .schema_validation_authority = true } }) |context|
        try std.testing.expectError(error.Forbidden, RaftApplyStore.sequenceSnapshotProjection(request, context));
    const allowed: Context = .{ .setting_admin = true, .schema_validation_authority = true };
    const selected = try RaftApplyStore.sequenceSnapshotProjection(request, allowed);
    try std.testing.expect(selected == .sql_sequence_retirement_snapshot);
    try std.testing.expect(selected.sql_sequence_retirement_snapshot.prepare_retirement);
    var expired = allowed;
    expired.deadline_ns = 0;
    try std.testing.expectError(error.DeadlineExceeded, RaftApplyStore.sequenceSnapshotProjection(request, expired));
    var cancelled = std.atomic.Value(bool).init(true);
    var stopped = allowed;
    stopped.cancellation = @import("antfly_local_sources").api_operation.CancellationToken.fromAtomic(&cancelled);
    try std.testing.expectError(error.Canceled, RaftApplyStore.sequenceSnapshotProjection(request, stopped));
}
