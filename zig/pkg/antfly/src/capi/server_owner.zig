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

//! Private server storage-provider operations, separate from public C exports.
const server_group_metadata = @import("../storage/server_group_metadata.zig");
const server_document_child_range = @import("../storage/server_document_child_range.zig");
pub const storage_root = @import("antfly_source_root");
pub const antfly = @import("../capi_root.zig");
const handles = @import("antfly_local_sources").capi_handles;
pub const std = handles.std;
const record_reader = @import("antfly-json").records;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
pub const builtin = handles.builtin;
pub const local_write = handles.local_write;
pub const capi = handles.capi;
pub const kernel_owner_abi = handles.kernel_owner_abi;
pub const local_query_client = handles.local_query_client;
pub const storageQueryExecutionIssue = @import("../storage/local_query_provider.zig").issue;
pub const capi_build_options = handles.capi_build_options;
pub const db_mod = handles.db_mod;
pub const read_consistency = handles.read_consistency;
pub const transactions_mod = handles.transactions_mod;
pub const aggregations_mod = handles.aggregations_mod;
pub const search_agg_mod = handles.search_agg_mod;
pub const geo_mod = handles.geo_mod;
pub const lite_backend = handles.lite_backend;
pub const batch_api = antfly.capi_dependencies.api_internal_batch;
pub const query_api = handles.query_api;
pub const tables_api = handles.tables_api;
pub const table_reads_api = handles.table_reads_api;
pub const inference_provider = handles.inference_provider;
pub const managed_embedder = handles.managed_embedder;
pub const Allocator = handles.Allocator;
pub const abi_version = handles.abi_version;
pub const Handle = handles.Handle;
pub const stopLiteEmbeddedInference = handles.stopLiteEmbeddedInference;
pub const closeHandle = handles.closeHandle;
pub const liteOpenModeCanWrite = handles.liteOpenModeCanWrite;
pub const currentIdentityReadGenerationForHandle = handles.currentIdentityReadGenerationForHandle;
pub const stampSearchRequestIdentityGeneration = handles.stampSearchRequestIdentityGeneration;
pub const ReadableLeaseHookFn = handles.ReadableLeaseHookFn;
pub const ReadableLeaseHook = handles.ReadableLeaseHook;
pub const asHandle = handles.asHandle;
pub const HandleRegistryOf = handles.HandleRegistryOf;
pub const HandleRegistry = handles.HandleRegistry;
pub const handle_registry = &handles.handle_registry;
pub const handleRegistry = handles.handleRegistry;
pub const closeHandleId = handles.closeHandleId;
pub const handleLockIo = handles.handleLockIo;
pub const dupBytes = handles.dupBytes;
pub const JsonSearchAggregationRequest = handles.JsonSearchAggregationRequest;
pub const JsonNumericRangeRequest = handles.JsonNumericRangeRequest;
pub const JsonDateRangeRequest = handles.JsonDateRangeRequest;
pub const JsonDistanceRangeRequest = handles.JsonDistanceRangeRequest;
pub const JsonSearchAggregationBucket = handles.JsonSearchAggregationBucket;
pub const JsonSearchAggregationResult = handles.JsonSearchAggregationResult;
pub const freeAggregationRequests = handles.freeAggregationRequests;
pub const freeRawBuffer = handles.freeRawBuffer;
pub const computeSearchAggregations = handles.computeSearchAggregations;
pub const computeSingleAggregation = handles.computeSingleAggregation;
pub const NumericMetricKind = handles.NumericMetricKind;
pub const computeNumericMetricAggregation = handles.computeNumericMetricAggregation;
pub const computeCardinalityAggregation = handles.computeCardinalityAggregation;
pub const computeTermsAggregation = handles.computeTermsAggregation;
pub const computeHistogramAggregation = handles.computeHistogramAggregation;
pub const computeDateHistogramAggregation = handles.computeDateHistogramAggregation;
pub const computeRangeAggregation = handles.computeRangeAggregation;
pub const matchesNumericRangeValue = handles.matchesNumericRangeValue;
pub const matchesDateRangeValue = handles.matchesDateRangeValue;
pub const matchesGeoDistanceValue = handles.matchesGeoDistanceValue;
pub const accumulateNumericJsonValue = handles.accumulateNumericJsonValue;
pub const collectCardinalityValues = handles.collectCardinalityValues;
pub const appendTermAggregationValuesZig = handles.appendTermAggregationValuesZig;
pub const jsonValueToTermKey = handles.jsonValueToTermKey;
pub const stringifyJsonValueCompact = handles.stringifyJsonValueCompact;
pub const distanceToMeters = handles.distanceToMeters;
pub const extractGeoPointFieldFromStoredJson = handles.extractGeoPointFieldFromStoredJson;
pub const jsonValueToF64 = handles.jsonValueToF64;
pub const fillHistogramBucketKeys = handles.fillHistogramBucketKeys;
pub const fillDateHistogramBucketKeys = handles.fillDateHistogramBucketKeys;
pub const nextDateHistogramBucketKey = handles.nextDateHistogramBucketKey;
pub const addCalendarMonths = handles.addCalendarMonths;
pub const addCalendarYears = handles.addCalendarYears;
pub const civilDateToBucketNs = handles.civilDateToBucketNs;
pub const extractNumericFieldFromStoredJson = handles.extractNumericFieldFromStoredJson;
pub const extractTimestampFieldFromStoredJson = handles.extractTimestampFieldFromStoredJson;
pub const parseDateInterval = handles.parseDateInterval;
pub const parseRfc3339ToNs = handles.parseRfc3339ToNs;
pub const daysFromCivil = handles.daysFromCivil;
pub const formatRfc3339Bucket = handles.formatRfc3339Bucket;
pub const civilFromDays = handles.civilFromDays;
pub const extractValueAtPath = handles.extractValueAtPath;
pub const replication_ingress = antfly.capi_dependencies.storage_db_replication_ingress;
pub const raft_engine = @import("raft_engine");
const checkpoint_storage = @import("replication_checkpoint");
pub const kernel_error_identity = @import("kernel_error_identity");
pub const kernel_wal_owner = antfly.kernel_wal_owner;

pub const storageWalOpen = kernel_wal_owner.open;
pub const storageWalClose = kernel_wal_owner.close;
pub const storageWalAbandon = kernel_wal_owner.abandon;
pub const storageWalAppend = kernel_wal_owner.append;
pub const storageWalAdmitAppendBytes = kernel_wal_owner.admitAppendBytes;
pub const storageWalAppendIdempotent = kernel_wal_owner.appendIdempotent;
pub const storageWalSync = kernel_wal_owner.sync;
pub const storageWalTruncatePrefix = kernel_wal_owner.truncatePrefix;
pub const storageWalTruncateSuffix = kernel_wal_owner.truncateSuffix;
pub const storageWalIterate = kernel_wal_owner.iterate;
pub const storageWalRead = kernel_wal_owner.read;
pub const storageWalStatsSnapshot = kernel_wal_owner.statsSnapshot;
pub const storageWalDirectoryStoreId = kernel_wal_owner.directoryStoreId;
pub const storageWalLastLsn = kernel_wal_owner.lastLsn;

pub const backend_types = antfly.storage_backend;
pub const raft_mod = antfly.raft;
pub const hot_standby_seed_activation = antfly.hot_standby_seed_activation;
pub const aggregations_contract = aggregations_mod.contract;
pub const runtime_status = antfly.public_api.runtime_status;
pub const shard_state_store = antfly.data_snapshot;
pub const data_raft_apply = antfly.data_raft_apply;
pub const metadata_raft_apply = antfly.metadata_raft_apply;
pub const metadata_table_manager = antfly.metadata_table_manager;
pub const metadata_table_provisioner = antfly.metadata_table_provisioner;
pub const data_raft_projection_wire = antfly.data_raft_projection_wire;
pub const backups_api = antfly.public_api.backups;
pub const backup_restore = antfly.raft.storage.backup_restore;
pub const common_config = antfly.common_config;
pub const common_secrets = antfly.common_secrets;
pub const scraping = antfly.scraping;
pub const raft_catalog = antfly.raft_catalog;
pub const kernel_runtime_services = antfly.kernel_runtime_services;

const OwnerSlabs = @import("antfly_local_sources").storage_resource_manager.OwnerSlabs;
const AllocationProbe = @import("antfly_local_sources").storage_resource_manager.LinkedAllocationProbe;

pub const StorageOwnerContext = struct {
    owner_slabs: ?*OwnerSlabs = null,
    allocation_probe: ?*AllocationProbe = null,
    native_queries: ?*@import("../api/native_query_repository.zig").Repository = null,
    allocator_bridge: ?kernel_runtime_services.memory.Allocator = null,
    io_receiver: ?kernel_runtime_services.executor.Receiver = null,
    alloc: Allocator,
    resources: antfly.physical_resources.PhysicalStorageResources,
    backend_runtime: db_mod.background_runtime.BackendRuntimeHandle,
    inference_lifetime: ?inference_provider.EmbeddedInferenceProviderLifetime = null,
    remote_content_source: ?kernel_runtime_services.RemoteContentSource = null,
    remote_content_acquire_if_changed: ?kernel_runtime_services.CachedRemoteContentSource.AcquireIfChanged = null,
    remote_content_probe: ?kernel_runtime_services.CachedRemoteContentSource.Probe = null,
    remote_content_snapshot: ?*RemoteContentSnapshot = null,
    remote_content_snapshot_mutex: std.atomic.Mutex = .unlocked,
    remote_content_build_mutex: std.atomic.Mutex = .unlocked,
    remote_content_security: ?std.json.Parsed(scraping.ContentSecurityConfig) = null,
    // An unconfigured facade denies destinations; acquisition errors propagate.
    remote_content: scraping.RemoteContentConfig = .{ .security = .{ .allowed_hosts = &.{}, .allowed_paths = &.{} } },
    secret_store: ?*common_secrets.FileStore = null,
    /// Node-level default inference endpoint and unresolved credential
    /// reference. Storage-owned enrichment inherits them exactly as the API
    /// server does; the key resolves through `secret_store` per request.
    inference_api_url: ?[]u8 = null,
    inference_api_key: ?[]u8 = null,
    inference_connections: ?*const common_config.Config.ConnectionsConfig = null,
    lite_backend: ?lite_backend.Handle = null,
    lite_file_keyring: ?@import("antfly_local_sources").common_secret_keyring.Keyring = null,
    table_directory_keys: ?TableDirectoryKeys = null,
    auth_protection: @import("../storage/auth_directory.zig").Protection = .{},
    auth_backend: ?antfly.lsm_backend.BackendHandle = null,
    auth_users_store: ?antfly.storage_backend_erased.Store = null,
    auth_casbin_store: ?antfly.storage_backend_erased.Store = null,
    mutex: std.atomic.Mutex = .unlocked,
    active_owners: usize = 0,
    execution_instance: [16]u8 = @splat(0),
    lifetime_owners: std.AutoHashMapUnmanaged(usize, bool) = .empty,
    lifetime_opening: u64 = 0,
    lifetime_failed_closes: u64 = 0,
    lifetime_admission_closed: bool = false,

    fn beginLifetimeOpen(self: *StorageOwnerContext) !void {
        self.lock();
        defer self.mutex.unlock();
        if (self.lifetime_admission_closed) return error.SqlRelationOwnerChanged;
        self.lifetime_opening = try std.math.add(u64, self.lifetime_opening, 1);
    }
    const LifetimeStage = enum { prepare, open, configure, restore, publish, replace, unverified_close };

    // The aggregate is part of the drain proof. Also record the first
    // cause, since teardown can happen much later than the failed open.
    fn reportIncomplete(stage: LifetimeStage, cause: ?anyerror) void {
        std.log.warn("native SQL owner proof incomplete stage={s} err={s}", .{
            @tagName(stage), if (cause) |err| @errorName(err) else "Unconfirmed",
        });
    }

    fn finishLifetimeOpen(self: *StorageOwnerContext, success: bool, stage: LifetimeStage, cause: ?anyerror) void {
        self.lock();
        std.debug.assert(self.lifetime_opening > 0);
        self.lifetime_opening -= 1;
        const first = !success and self.lifetime_failed_closes == 0;
        if (!success) self.lifetime_failed_closes +|= 1;
        self.mutex.unlock();
        if (first) reportIncomplete(stage, cause);
    }
    fn registerLifetimeOwner(self: *StorageOwnerContext, handle: *Handle) !void {
        self.lock();
        defer self.mutex.unlock();
        const value = try self.lifetime_owners.getOrPut(self.alloc, @intFromPtr(handle));
        if (value.found_existing) return error.SqlRelationOwnerChanged;
        value.value_ptr.* = false;
    }
    fn proveLifetimeOwnerClosed(self: *StorageOwnerContext, handle: *Handle, success: bool) void {
        self.lock();
        defer self.mutex.unlock();
        if (self.lifetime_owners.getPtr(@intFromPtr(handle))) |value| value.* = success;
    }
    fn removeLifetimeOwner(self: *StorageOwnerContext, handle: *Handle) void {
        self.lock();
        const dirty = if (self.lifetime_owners.fetchRemove(@intFromPtr(handle))) |entry| !entry.value else false;
        const first = dirty and self.lifetime_failed_closes == 0;
        if (dirty) self.lifetime_failed_closes +|= 1;
        self.mutex.unlock();
        if (first) reportIncomplete(.unverified_close, null);
    }

    pub fn lock(self: *StorageOwnerContext) void {
        antfly.platform_sync.lockYielding(&self.mutex);
    }

    pub fn acquire(self: *StorageOwnerContext) void {
        self.lock();
        defer self.mutex.unlock();
        self.active_owners += 1;
    }

    pub fn release(self: *StorageOwnerContext) void {
        self.lock();
        defer self.mutex.unlock();
        std.debug.assert(self.active_owners > 0);
        self.active_owners -= 1;
    }

    pub fn antflyProvider(self: *StorageOwnerContext) ?managed_embedder.AntflyProvider {
        const lifetime = if (self.inference_lifetime) |*value| value else return null;
        return inference_provider.inferenceBoundaryProvider(lifetime);
    }

    pub fn inferenceDefaults(self: *const StorageOwnerContext) local_write.InferenceDefaults {
        return .{ .api_url = self.inference_api_url, .api_key = self.inference_api_key, .connections = self.inference_connections, .secret_store = self.secret_store };
    }

    fn clearInferenceDefaults(self: *StorageOwnerContext) void {
        if (self.inference_api_url) |value| self.alloc.free(value);
        if (self.inference_api_key) |value| self.alloc.free(value);
        self.inference_api_url = null;
        self.inference_api_key = null;
    }

    pub fn remoteContent(self: *const StorageOwnerContext) ?*const scraping.RemoteContentConfig {
        return if (self.remote_content_security != null or self.remote_content_source != null) &self.remote_content else null;
    }

    // A DB's close marker precedes destruction of these shared resources.
    // Keep this diagnostic independent of table names, paths and addresses.
    fn closeStage(id: u64, comptime stage: []const u8) void {
        if (id != 0) std.log.info("antfly_owner_close stage={s} sequence={d}", .{ stage, id });
    }

    pub fn deinitIfIdle(self: *StorageOwnerContext) bool {
        self.lock();
        if (self.active_owners != 0) {
            self.mutex.unlock();
            return false;
        }
        self.mutex.unlock();
        const trace_id = if (@import("antfly_platform").env.getenvBool("ANTFLY_BENCH_OWNER_CLOSE"))
            db_mod.types.write_stall_trace.nextId()
        else
            0;
        closeStage(trace_id, "begin");
        if (self.inference_lifetime) |*lifetime| lifetime.quiesce();
        closeStage(trace_id, "stores");
        if (self.auth_casbin_store) |*store| store.deinit();
        if (self.auth_users_store) |*store| store.deinit();
        if (self.auth_backend) |*backend| backend.close();
        self.auth_protection.deinit();
        if (self.lite_backend) |*backend| backend.deinit();
        if (self.lite_file_keyring) |ring| self.alloc.free(ring.path);
        if (self.table_directory_keys) |keys| {
            keys.mount.deinit();
            self.alloc.free(keys.root);
        }
        if (self.remote_content_security) |*parsed| parsed.deinit();
        if (self.remote_content_snapshot) |snapshot| RemoteContentSnapshot.release(snapshot);
        self.clearInferenceDefaults();
        closeStage(trace_id, "queries");
        if (self.native_queries) |repository| {
            self.backend_runtime.ptr().query_cut_repository = null;
            repository.deinit();
            self.alloc.destroy(repository);
        }
        closeStage(trace_id, "runtime");
        self.backend_runtime.deinit();
        closeStage(trace_id, "caches");
        self.resources.deinit();
        closeStage(trace_id, "allocator");
        // The standard allocator adapter points into this context. Copy its
        // table before poisoning/freeing the object that contains the adapter.
        const bridge = self.allocator_bridge;
        // The context itself predates the optional allocator wrapper.
        const alloc = if (bridge) |*value| value.asStd() else std.heap.c_allocator;

        std.debug.assert(self.lifetime_owners.count() == 0 and self.lifetime_opening == 0);
        self.lifetime_owners.deinit(self.alloc);
        if (self.allocation_probe) |probe| {
            probe.releaseOrigins(std.heap.page_allocator);
            std.heap.page_allocator.destroy(probe);
        }
        if (self.owner_slabs) |slabs| {
            if (trace_id != 0) {
                if (slabs.construction) |pool| {
                    std.log.info("antfly_owner_construction peak_bytes={d} pool_misses={d} sequence={d}", .{ slabs.construction_peak.load(.monotonic), pool.misses.load(.monotonic), trace_id });
                }
            }
            slabs.deinit();
            if (trace_id != 0) {
                std.log.info("antfly_owner_slabs remaining_bytes={d} sequence={d}", .{ slabs.committed.load(.monotonic), trace_id });
            }
            std.heap.page_allocator.destroy(slabs);
        }
        closeStage(trace_id, "context");
        self.* = undefined;
        alloc.destroy(self);
        closeStage(trace_id, "end");
        return true;
    }
};

pub const SystemStoreHandle = struct {
    store: *antfly.storage_backend_erased.Store,
    context: *StorageOwnerContext,
    refs: std.atomic.Value(usize) = .init(1),
};

pub const SystemReadTxnHandle = struct {
    alloc: Allocator,
    txn: antfly.storage_backend_erased.ReadTxn,
};

pub const SystemCurrentScanTxnHandle = struct {
    alloc: Allocator,
    txn: antfly.storage_backend_erased.CurrentScanTxn,
};

pub const SystemWriteTxnHandle = struct {
    alloc: Allocator,
    txn: antfly.storage_backend_erased.WriteTxn,
};

pub const SystemCursorHandle = struct {
    alloc: Allocator,
    cursor: antfly.storage_backend_erased.Cursor,
};

pub const DataApplyStoreHandle = struct {
    alloc: Allocator,
    store: data_raft_apply.RaftApplyStore,
    context: ?*StorageOwnerContext,
};

pub const MetadataApplyStoreHandle = struct {
    alloc: Allocator,
    store: metadata_raft_apply.RaftApplyStore,
    context: ?*StorageOwnerContext,
    system_store: ?*SystemStoreHandle = null,
    listener_bridges: std.ArrayListUnmanaged(*MetadataListenerBridge) = .empty,
    listener_mutex: std.Io.Mutex = .init,
};

pub const MetadataPreparedSnapshotHandle = struct {
    source: checkpoint_storage.Pin,
};

pub const MetadataListenerBridge = struct {
    registration_id: u64 = 0,
    request: kernel_owner_abi.MetadataListenerRequest,

    const projection_vtable = metadata_raft_apply.ProjectionListener.VTable{
        .on_projection_signal = onProjection,
    };
    const projection_barrier_vtable = metadata_raft_apply.ProjectionListener.VTable{
        .on_projection_signal = onProjection,
        .before_projection_commit = beforeProjectionCommit,
        .after_projection_commit = afterProjectionCommit,
    };
    const committed_key_vtable = metadata_raft_apply.CommittedKeyListener.VTable{
        .matches_key = matchesKey,
        .on_committed_key = onCommittedKey,
    };

    pub fn projectionKindToAbi(kind: metadata_raft_apply.ProjectionSignalKind) kernel_owner_abi.MetadataProjectionSignalKind {
        return switch (kind) {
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
        };
    }

    pub fn projectionKindFromAbi(kind: kernel_owner_abi.MetadataProjectionSignalKind) metadata_raft_apply.ProjectionSignalKind {
        return switch (kind) {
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
        };
    }

    pub fn onProjection(ptr: *anyopaque, signal: metadata_raft_apply.ProjectionSignal) void {
        const self: *MetadataListenerBridge = @ptrCast(@alignCast(ptr));
        const callback = self.request.projection_fn orelse return;
        const value = kernel_owner_abi.MetadataProjectionSignal{
            .kind = projectionKindToAbi(signal.kind),
            .metadata_group_id = signal.metadata_group_id,
            .table_name = .fromSlice(signal.table_name orelse ""),
            .table_id = signal.table_id,
            .group_id = signal.group_id,
            .store_id = signal.store_id,
            .node_id = signal.node_id,
            .store_reports_changed = @intFromBool(signal.store_reports_changed),
            .store_runtime_changed = @intFromBool(signal.store_runtime_changed),
            .has_store_group_ids = @intFromBool(signal.store_group_ids != null),
            .store_group_ids = if (signal.store_group_ids) |ids| ids.ptr else null,
            .store_group_ids_len = if (signal.store_group_ids) |ids| ids.len else 0,
        };
        callback(self.request.context, &value);
    }

    pub fn beforeProjectionCommit(ptr: *anyopaque) void {
        const self: *MetadataListenerBridge = @ptrCast(@alignCast(ptr));
        if (self.request.before_projection_commit_fn) |callback| callback(self.request.context);
    }

    pub fn afterProjectionCommit(ptr: *anyopaque) void {
        const self: *MetadataListenerBridge = @ptrCast(@alignCast(ptr));
        if (self.request.after_projection_commit_fn) |callback| callback(self.request.context);
    }

    pub fn matchesKey(_: *anyopaque, _: metadata_raft_apply.CommittedKeySignal) bool {
        return true;
    }

    pub fn onCommittedKey(ptr: *anyopaque, signal: metadata_raft_apply.CommittedKeySignal) void {
        const self: *MetadataListenerBridge = @ptrCast(@alignCast(ptr));
        const callback = self.request.committed_key_fn orelse return;
        callback(self.request.context, signal.metadata_group_id, .fromSlice(signal.key));
    }
};

pub const DataApplyGroupTransitionHandle = struct {
    transition: data_raft_apply.RaftApplyStore.ActiveGroupTransition,
    active: bool = true,
};

pub const DataApplyPreparedSnapshotHandle = struct {
    prepared: *data_raft_apply.RaftApplyStore.PreparedSnapshot,
    materialized: bool = false,
    portable_backend: ?TableDirectoryKeys.Backend = null,
};

pub const StorageOwnerTransactionRecovery = struct {
    timeline_table: ?[]u8 = null,
    alloc: Allocator,
    config: kernel_owner_abi.TransactionRecoveryConfig,
    owner_id: []u8,
    group_id: u64 = 0,

    pub fn init(
        alloc: Allocator,
        config: kernel_owner_abi.TransactionRecoveryConfig,
    ) !StorageOwnerTransactionRecovery {
        return .{
            .alloc = alloc,
            .config = config,
            .owner_id = try alloc.dupe(u8, config.owner_id.slice()),
        };
    }

    pub fn deinit(self: *StorageOwnerTransactionRecovery) void {
        if (self.timeline_table) |table| self.alloc.free(table);
        self.alloc.free(self.owner_id);
        self.* = undefined;
    }

    pub fn callbackStatus(status: kernel_owner_abi.Status) !void {
        return kernel_error_identity.statusToError(status);
    }

    pub fn resolveParticipant(
        ptr: *anyopaque,
        txn_id: transactions_mod.TxnId,
        participant: []const u8,
        status: transactions_mod.TxnStatus,
        commit_version: u64,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.config.resolve_participant_fn orelse return error.MissingParticipantResolver;
        const abi_txn_id = kernel_owner_abi.TxnId{ .bytes = txn_id };
        try callbackStatus(callback(
            self.config.callback_ctx,
            &abi_txn_id,
            .fromSlice(participant),
            switch (status) {
                .pending => .pending,
                .committed => .committed,
                .aborted => .aborted,
            },
            commit_version,
        ));
    }

    pub fn resolveExternalParticipant(ptr: *anyopaque, txn: transactions_mod.TxnId, participant: []const u8, status: transactions_mod.TxnStatus, version: u64, owner: transactions_mod.ExternalDecisionOwner) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return @import("../storage/transaction_recovery_callback.zig").resolveExternal(self.config, txn, participant, status, version, owner);
    }

    pub fn ownsRecovery(ptr: *anyopaque, owner_participant: []const u8) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.config.owns_recovery_fn orelse return false;
        return callback(self.config.callback_ctx, .fromSlice(owner_participant)) != 0;
    }

    pub fn acknowledgeParticipant(
        ptr: *anyopaque,
        txn_id: transactions_mod.TxnId,
        owner_participant: []const u8,
        participant: []const u8,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.config.acknowledge_participant_fn orelse return error.MissingReplicatedRecoveryHooks;
        const abi_txn_id = kernel_owner_abi.TxnId{ .bytes = txn_id };
        try callbackStatus(callback(
            self.config.callback_ctx,
            &abi_txn_id,
            .fromSlice(owner_participant),
            .fromSlice(participant),
        ));
    }

    pub fn acknowledgeParticipants(ptr: *anyopaque, txn_id: transactions_mod.TxnId, owner_participant: []const u8, participants: []const []const u8) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.config.acknowledge_participants_fn orelse return error.UnsupportedOperation;
        if (participants.len == 0 or participants.len > 64) return error.InvalidParticipant;
        var members: [64]kernel_owner_abi.BorrowedBytes = undefined;
        for (participants, members[0..participants.len]) |participant, *member| member.* = .fromSlice(participant);
        const abi_txn_id = kernel_owner_abi.TxnId{ .bytes = txn_id };
        try callbackStatus(callback(self.config.callback_ctx, &abi_txn_id, .fromSlice(owner_participant), &members, participants.len));
    }

    pub fn cleanupTransaction(
        ptr: *anyopaque,
        txn_id: transactions_mod.TxnId,
        owner_participant: []const u8,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.config.cleanup_transaction_fn orelse return error.MissingReplicatedRecoveryHooks;
        const abi_txn_id = kernel_owner_abi.TxnId{ .bytes = txn_id };
        try callbackStatus(callback(
            self.config.callback_ctx,
            &abi_txn_id,
            .fromSlice(owner_participant),
            cutoff_timestamp,
            retained_cutoff_timestamp,
        ));
    }

    fn enqueueCompletion(ptr: *anyopaque, request: @import("antfly_local_sources").storage_history_recovery_wire.Request) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.config.enqueue_completion_fn orelse return error.ChangefeedCapabilityUnsupported;
        try request.validate();
        const raw = try std.json.Stringify.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(raw);
        if (raw.len > @import("antfly_local_sources").storage_history_recovery_wire.max_bytes) return error.InvalidTxnRecord;
        try callbackStatus(callback(self.config.completion_ctx orelse self.config.callback_ctx, .fromSlice(raw)));
    }

    fn openScope(ptr: *anyopaque, owner: []const u8) !?@import("../storage/server_transaction_recovery_contract.zig").Scope {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const scope = try self.alloc.create(StorageOwnerTransactionRecovery);
        errdefer self.alloc.destroy(scope);
        var scoped_ctx: ?*anyopaque = null;
        try callbackStatus(self.config.open_scope_fn.?(self.config.callback_ctx, self.group_id, .fromSlice(owner), &scoped_ctx));
        const ctx = scoped_ctx orelse {
            self.alloc.destroy(scope);
            return null;
        };
        scope.* = self.*;
        scope.config.callback_ctx = ctx;
        return .{ .ctx = scope, .close = closeScope };
    }

    fn closeScope(ptr: *anyopaque) void {
        const scope: *@This() = @ptrCast(@alignCast(ptr));
        scope.config.close_scope_fn.?(scope.config.callback_ctx.?);
        scope.alloc.destroy(scope);
    }

    // A queue hint never acknowledges delivery. Keep the scan eligible
    // until the ordered owner observes full retirement and performs GC.
    fn enqueueTimeline(ptr: *anyopaque, owner: transactions_mod.RecoveryOwner, decision: transactions_mod.CoordinatorDecision, retry_cut: u64) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (!std.meta.eql(owner, decision.owner) or decision.participants.len == 0 or decision.participants.len > 64 or
            decision.finalized_at != decision.resolutionTimestamp() or (decision.status == .committed) != (decision.logical != null))
            return error.InvalidTimelineDecision;
        var result: kernel_owner_abi.StatementParticipantResult = .{
            .phase = switch (decision.status) {
                .pending => return error.InvalidTimelineDecision,
                .committed => .committed,
                .aborted => .aborted,
            },
            .count = @intCast(decision.participants.len),
            .timestamp = decision.resolutionTimestamp(),
            .certified = @intFromBool(decision.certified),
            .retired = @intFromBool(decision.retired),
        };
        if (decision.logical) |value| std.mem.writeInt(u128, &result.logical, @backingInt(value), .big);
        try self.submitTimeline(owner, decision.id, decision.participants, result, retry_cut);
    }

    fn enqueuePending(ptr: *anyopaque, owner: transactions_mod.RecoveryOwner, id: transactions_mod.TxnId, state: transactions_mod.ParticipantState) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (state.ordinal != 0 or state.created_at == 0 or state.certified or state.retired or state.members.len == 0 or state.members.len > 64)
            return error.InvalidTimelineDecision;
        var result: kernel_owner_abi.StatementParticipantResult = .{
            .phase = switch (state.phase) {
                .begun => .begun,
                .prepared => .prepared,
                else => return error.InvalidTimelineDecision,
            },
            .count = @intCast(state.members.len),
            .timestamp = state.timestamp,
            .created_at = state.created_at,
        };
        if (state.logical) |value| std.mem.writeInt(u128, &result.logical, @backingInt(value), .big);
        try self.submitTimeline(owner, id, state.members, result, 0);
    }

    fn submitTimeline(self: *@This(), owner: transactions_mod.RecoveryOwner, id: transactions_mod.TxnId, members: []const []const u8, hint: kernel_owner_abi.StatementParticipantResult, retry_cut: u64) !void {
        const callback = self.config.enqueue_timeline_fn orelse return;
        const table = self.timeline_table orelse return error.InvalidTimelineOwner;
        const contract = @import("antfly_local_sources").api_local_transaction_contract;
        var result = hint;
        try contract.resolveStatementRoster(self.alloc, table, members, &result.groups, &result.lineages);
        try result.requireLineage(self.group_id, owner.lineage);
        const request: kernel_owner_abi.StatementParticipantRequest = .{
            .table_name = .fromSlice(table),
            .group_id = self.group_id,
            .lineage = owner.lineage,
            .domain = owner.incarnation,
            .id = id,
        };
        try callbackStatus(callback(self.config.timeline_ctx, &request, &result, retry_cut));
    }

    pub fn dbConfig(self: *StorageOwnerTransactionRecovery) db_mod.transaction_runtime.Config {
        return @import("../storage/server_transaction_recovery.zig").configFor(StorageOwnerTransactionRecovery, self, serverConfig);
    }

    fn serverConfig(self: *StorageOwnerTransactionRecovery) @import("../storage/server_transaction_recovery.zig").Config {
        const notify = self.config.enqueue_timeline_fn != null and self.config.replicated_metadata != 0;
        return .{
            .enabled = true,
            .lease_owned = self.config.lease_owned != 0,
            .owner_id = self.owner_id,
            .interval_ms = self.config.interval_ms,
            .cutoff_ns = self.config.cutoff_ns,
            .resolver_ctx = self,
            .resolve_participant_fn = resolveParticipant,
            .enqueue_pending_fn = if (notify) enqueuePending else null,
            .enqueue_timeline_fn = if (notify) enqueueTimeline else null,
            .resolve_external_participant_fn = if (self.config.resolve_external_participant_fn != null) resolveExternalParticipant else null,
            .replicated_metadata = self.config.replicated_metadata != 0,
            .owns_recovery_fn = if (self.config.replicated_metadata != 0) ownsRecovery else null,
            .open_scope_fn = if (self.config.open_scope_fn != null) openScope else null,
            .acknowledge_participant_fn = if (self.config.replicated_metadata != 0) acknowledgeParticipant else null,
            .acknowledge_participants_fn = if (self.config.replicated_metadata != 0 and self.config.acknowledge_participants_fn != null) acknowledgeParticipants else null,
            .cleanup_transaction_fn = if (self.config.replicated_metadata != 0) cleanupTransaction else null,
            .enqueue_completion_fn = if (self.config.enqueue_completion_fn != null) enqueueCompletion else null,
        };
    }
};

pub const StorageOwnerRuntimeHooks = struct {
    pub fn coordinatedTtlPort(self: *StorageOwnerRuntimeHooks) ?antfly.capi_dependencies.storage_coordinated_ttl.Port {
        if (self.config.coordinated_ttl_enqueue_fn == null) return null;
        return .{ .ptr = self, .expire_fn = enqueueCoordinatedTtl };
    }

    pub fn enqueueCoordinatedTtl(ptr: *anyopaque, request: antfly.capi_dependencies.storage_coordinated_ttl.Request) !u32 {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.coordinated_ttl_enqueue_fn orelse return error.CoordinatedTtlBackpressure;
        if (request.candidates.len > kernel_owner_abi.coordinated_ttl_page_capacity) return error.CoordinatedTtlBackpressure;
        var candidates: [kernel_owner_abi.coordinated_ttl_page_capacity]kernel_owner_abi.CoordinatedTtlCandidate = undefined;
        for (request.candidates, candidates[0..request.candidates.len]) |source, *dest| {
            dest.* = .{ .key = .fromSlice(source.key), .row_version = source.row_version, .ttl_timestamp_ns = source.ttl_timestamp_ns, .expected_content_digest = source.expected_content_digest };
        }
        const wire = kernel_owner_abi.CoordinatedTtlRequest{
            .table_id = request.table_id,
            .group_id = self.group_id,
            .schema_version = request.schema_version,
            .ttl_duration_ns = request.ttl_duration_ns,
            .ttl_field = .fromSlice(request.ttl_field),
            .observed_at_unix_ns = request.observed_at_unix_ns,
            .grace_period_ns = request.grace_period_ns,
            .candidates = &candidates,
            .candidate_count = @intCast(request.candidates.len),
        };
        if (callback(self.config.coordinated_ttl_ctx, &wire) != 0) return error.CoordinatedTtlBackpressure;
        // Accepted for coordination; no row is reported deleted here.
        return 0;
    }

    pub fn nativeAuthorityPermitted(ptr: *const anyopaque) bool {
        const self: *const StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.native_authority_fn orelse return false;
        return callback(self.config.native_authority_ctx) != 0;
    }

    /// Context-source host for this group's DB (Raft owners): replicated
    /// dependency commands, leadership, cross-group delivery, routed reads,
    /// and the table topology, all through one host callback.
    pub fn contextHostConfig(self: *StorageOwnerRuntimeHooks) ?db_mod.DB.ContextHostConfig {
        if (self.config.context.call_fn == null) return null;
        self.context_host = .{ .call = .{ .ptr = self, .call_fn = contextCall } };
        return .{
            .table_id = "",
            .read_source = self.context_host.readSource(),
            .dispatcher = self.context_host.dispatcher(),
            .replication = self.context_host.replication(),
            .topology = self.context_host.topology(),
        };
    }

    fn contextCall(ptr: *anyopaque, alloc: Allocator, op: @import("antfly_local_sources").storage_db_context_host_json.Op, request: []const u8) anyerror![]u8 {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const call = self.config.context.call_fn orelse return error.ContextSourceTableUnavailable;
        const Collect = struct {
            alloc: Allocator,
            out: ?[]u8 = null,
            failed: bool = false,
            fn consume(p: ?*anyopaque, bytes: kernel_owner_abi.BorrowedBytes) callconv(.c) kernel_owner_abi.Status {
                const c: *@This() = @ptrCast(@alignCast(p.?));
                if (c.out) |old| c.alloc.free(old);
                c.out = c.alloc.dupe(u8, bytes.slice()) catch {
                    c.failed = true;
                    return .out_of_memory;
                };
                return .ok;
            }
        };
        var collect = Collect{ .alloc = alloc };
        errdefer if (collect.out) |bytes| alloc.free(bytes);
        try kernel_error_identity.statusToError(call(self.config.context.callback_ctx, @backingInt(op), self.group_id, .fromSlice(self.table_name), .fromSlice(request), &collect, Collect.consume));
        if (collect.failed) return error.OutOfMemory;
        return collect.out orelse try alloc.dupe(u8, "");
    }

    pub fn nativeMigrationPolicy(self: *const StorageOwnerRuntimeHooks) ?db_mod.DenseNativeMigrationPolicySource {
        if (self.config.native_authority_fn == null) return null;
        return .{ .ptr = self, .authority_permitted = nativeAuthorityPermitted };
    }

    config: kernel_owner_abi.RuntimeHooksConfig,
    group_id: u64,
    /// Borrowed from the owner handle (set once the handle exists).
    table_name: []const u8 = "",
    context_host: @import("antfly_local_sources").storage_db_context_host_json.Host = undefined,
    artifact_upload_recovery: @import("../storage/artifact_upload_recovery.zig").Scheduler = .{},

    pub fn artifactPublicationDispatcher(self: *StorageOwnerRuntimeHooks) ?db_mod.ArtifactPublicationDispatcher {
        if (self.config.artifact_publication_enqueue_fn == null) return null;
        return .{
            .ptr = self,
            .catalog_revision = self.config.artifact_catalog_revision,
            .enqueue_status = enqueueArtifactPublicationStatus,
            .enqueue_tracked_status = if (self.config.artifact_publication_enqueue_tracked_fn != null) enqueueTrackedArtifactPublicationStatus else null,
            .applied_fn = if (self.config.artifact_publication_applied_fn != null) artifactPublicationApplied else null,
            .acquire_work_status = if (self.config.artifact_work.acquire != null) acquireArtifactWorkStatus else null,
            .enqueue_owned_status = if (self.config.artifact_work.enqueue != null) enqueueOwnedArtifactPublicationStatus else null,
            .upload_recovery = .{ .recover = recoverArtifactUploads, .should_poll = shouldRecoverArtifactUploads },
        };
    }

    fn shouldRecoverArtifactUploads(ptr: *anyopaque, tick: @import("antfly_local_sources").storage_db_artifact_publication.UploadRecoveryTick) bool {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        return self.artifact_upload_recovery.shouldPoll(tick);
    }

    fn recoverArtifactUploads(ptr: *anyopaque, invocation: @import("antfly_local_sources").storage_db_artifact_publication.UploadRecoveryInvocation) !bool {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        return self.artifact_upload_recovery.advance(self.artifactPublicationDispatcher().?, invocation);
    }

    pub fn enqueueArtifactPublication(ptr: *anyopaque, namespace: [24]u8, command: []const u8) !void {
        try kernel_error_identity.statusToError(enqueueArtifactPublicationStatus(ptr, &namespace, command.ptr, command.len));
    }

    pub fn enqueueArtifactPublicationStatus(ptr: *anyopaque, namespace: *const [24]u8, command: [*]const u8, command_len: usize) callconv(.c) kernel_owner_abi.Status {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const enqueue = self.config.artifact_publication_enqueue_fn orelse return .artifact_catalog_drift;
        return enqueue(self.config.artifact_publication_ctx, self.group_id, namespace, .fromSlice(command[0..command_len]));
    }

    fn enqueueTrackedArtifactPublicationStatus(ptr: *anyopaque, namespace: *const [24]u8, command: [*]const u8, command_len: usize, receipt: *kernel_owner_abi.ArtifactDispatchReceipt) callconv(.c) kernel_owner_abi.Status {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const enqueue = self.config.artifact_publication_enqueue_tracked_fn orelse return .artifact_catalog_drift;
        return enqueue(self.config.artifact_publication_ctx, self.group_id, namespace, .fromSlice(command[0..command_len]), receipt);
    }

    fn acquireArtifactWorkStatus(ptr: *anyopaque, out: *kernel_owner_abi.ArtifactWorkToken) callconv(.c) kernel_owner_abi.Status {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const capture = self.config.artifact_work.acquire orelse return .invalid_argument;
        return capture(self.config.artifact_publication_ctx, self.group_id, out);
    }

    fn enqueueOwnedArtifactPublicationStatus(ptr: *anyopaque, namespace: *const [24]u8, command: [*]const u8, command_len: usize, token: *const kernel_owner_abi.ArtifactWorkToken, receipt: *kernel_owner_abi.ArtifactDispatchReceipt) callconv(.c) kernel_owner_abi.Status {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const enqueue = self.config.artifact_work.enqueue orelse return .invalid_argument;
        return enqueue(self.config.artifact_publication_ctx, self.group_id, namespace, .fromSlice(command[0..command_len]), token, receipt);
    }

    fn artifactPublicationApplied(ptr: *anyopaque, out: *kernel_owner_abi.ArtifactDispatchReceipt.Applied) callconv(.c) void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const observe = self.config.artifact_publication_applied_fn orelse return;
        observe(self.config.artifact_publication_ctx, self.group_id, out);
    }

    const CandidateCapture = struct {
        alloc: Allocator,
        value: ?[]u8 = null,

        pub fn consume(
            ptr: ?*anyopaque,
            _: kernel_owner_abi.BorrowedBytes,
            value: kernel_owner_abi.BorrowedBytes,
        ) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            if (self.value != null) return .invalid_argument;
            self.value = self.alloc.dupe(u8, value.slice()) catch return .out_of_memory;
            return .ok;
        }
    };

    const CandidateConsumerBridge = struct {
        ctx: *anyopaque,
        consume: db_mod.CandidateSource.Consume,

        pub fn forward(
            ptr: ?*anyopaque,
            entity_key: kernel_owner_abi.BorrowedBytes,
            value: kernel_owner_abi.BorrowedBytes,
        ) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
            self.consume(self.ctx, entity_key.slice(), value.slice()) catch |err|
                return kernel_error_identity.statusFromError(err);
            return .ok;
        }
    };

    pub fn candidateSource(self: *StorageOwnerRuntimeHooks) !?db_mod.CandidateSource {
        const config = self.config.resolution_candidates;
        if (try db_mod.CandidateSource.receiveNative(config.native_view.slice(), config.native_view_contract.slice())) |source| return source;
        if (self.config.resolution_candidates.get_fn == null) return null;
        return .{ .ptr = self, .vtable = &candidate_vtable };
    }

    const candidate_vtable = db_mod.CandidateSource.VTable{
        .begin_batch = candidateBeginBatch,
        .bound_table = candidateBoundTable,
        .get_many = candidateGetMany,
        .get = candidateGet,
        .scan_prefix = candidateScanPrefix,
        .nearest = candidateNearest,
    };

    const CandidateBatch = struct {
        alloc: Allocator,
        hooks: StorageOwnerRuntimeHooks,
    };

    fn candidateBeginBatch(ptr: *anyopaque, alloc: Allocator, tables: []const []const u8) anyerror!db_mod.CandidateSource.Batch {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.resolution_candidates.begin_batch_fn orelse return .{ .source = (try self.candidateSource()) orelse return error.MissingResolutionCandidateSource };
        const encoded = try alloc.alloc(kernel_owner_abi.BorrowedBytes, tables.len);
        defer alloc.free(encoded);
        for (tables, encoded) |table, *out| out.* = .fromSlice(table);
        var config: kernel_owner_abi.ResolutionCandidateConfig = .{};
        try kernel_error_identity.statusToError(callback(self.config.resolution_candidates.callback_ctx, if (encoded.len == 0) null else encoded.ptr, encoded.len, &config));
        errdefer if (config.release_fn) |release| release(config.callback_ctx);
        if (config.release_fn == null) return error.InvalidArgument;
        const batch = try alloc.create(CandidateBatch);
        errdefer alloc.destroy(batch);
        batch.* = .{ .alloc = alloc, .hooks = .{ .config = .{ .resolution_candidates = config }, .group_id = self.group_id } };
        const source = (try batch.hooks.candidateSource()) orelse return error.MissingResolutionCandidateSource;
        return .{ .source = source, .release = candidateReleaseBatch, .release_context = &batch.hooks };
    }

    fn candidateReleaseBatch(ptr: *anyopaque, _: Allocator) void {
        const hooks: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const batch: *CandidateBatch = @fieldParentPtr("hooks", hooks);
        const alloc = batch.alloc;
        hooks.config.resolution_candidates.release_fn.?(hooks.config.resolution_candidates.callback_ctx);
        alloc.destroy(batch);
    }

    fn candidateBoundTable(ptr: *anyopaque, table: []const u8) anyerror!?[]const u8 {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.resolution_candidates.bound_table_fn orelse return null;
        var physical: kernel_owner_abi.BorrowedBytes = .{};
        const status = callback(self.config.resolution_candidates.callback_ctx, .fromSlice(table), &physical);
        if (status == .not_found) return null;
        try kernel_error_identity.statusToError(status);
        return physical.slice();
    }

    fn candidateGetMany(ptr: *anyopaque, alloc: Allocator, table: []const u8, keys: []const []const u8, ctx: *anyopaque, consume: db_mod.CandidateSource.Consume) anyerror!void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        if (keys.len == 0) return;
        const callback = self.config.resolution_candidates.get_many_fn orelse {
            for (keys) |key| if (try candidateGet(ptr, alloc, table, key)) |raw| {
                defer alloc.free(raw);
                try consume(ctx, key, raw);
            };
            return;
        };
        // Bound the cross-boundary scratch space without imposing a limit on
        // the resolver's complete candidate set.
        const encoded = try alloc.alloc(kernel_owner_abi.BorrowedBytes, @min(keys.len, 4096));
        defer alloc.free(encoded);
        var bridge = CandidateConsumerBridge{ .ctx = ctx, .consume = consume };
        var offset: usize = 0;
        while (offset < keys.len) {
            const count = @min(encoded.len, keys.len - offset);
            for (keys[offset..][0..count], encoded[0..count]) |key, *out| out.* = .fromSlice(key);
            try kernel_error_identity.statusToError(callback(self.config.resolution_candidates.callback_ctx, .fromSlice(table), encoded.ptr, count, &bridge, CandidateConsumerBridge.forward));
            offset += count;
        }
    }

    pub fn candidateGet(
        ptr: *anyopaque,
        alloc: Allocator,
        table: []const u8,
        key: []const u8,
    ) anyerror!?[]u8 {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.resolution_candidates.get_fn orelse return error.MissingResolutionCandidateSource;
        var capture = CandidateCapture{ .alloc = alloc };
        const status = callback(
            self.config.resolution_candidates.callback_ctx,
            .fromSlice(table),
            .fromSlice(key),
            &capture,
            CandidateCapture.consume,
        );
        if (status == .not_found) return null;
        try kernel_error_identity.statusToError(status);
        return capture.value orelse return error.InvalidArgument;
    }

    pub fn candidateScanPrefix(
        ptr: *anyopaque,
        _: Allocator,
        table: []const u8,
        prefix: []const u8,
        opts: db_mod.CandidateSource.ScanOptions,
        ctx: *anyopaque,
        consume: db_mod.CandidateSource.Consume,
    ) anyerror!void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.resolution_candidates.scan_prefix_fn orelse return error.ScanUnsupported;
        var bridge = CandidateConsumerBridge{ .ctx = ctx, .consume = consume };
        try kernel_error_identity.statusToError(callback(
            self.config.resolution_candidates.callback_ctx,
            .fromSlice(table),
            .fromSlice(prefix),
            @intCast(opts.limit),
            &bridge,
            CandidateConsumerBridge.forward,
        ));
    }

    pub fn candidateNearest(
        ptr: *anyopaque,
        _: Allocator,
        table: []const u8,
        query: db_mod.CandidateSource.NearestQuery,
        ctx: *anyopaque,
        consume: db_mod.CandidateSource.Consume,
    ) anyerror!void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        if (query.lexical != null) return error.NearestUnsupported;
        const callback = self.config.resolution_candidates.nearest_fn orelse return error.NearestUnsupported;
        var bridge = CandidateConsumerBridge{ .ctx = ctx, .consume = consume };
        try kernel_error_identity.statusToError(callback(
            self.config.resolution_candidates.callback_ctx,
            .fromSlice(table),
            .fromSlice(query.index_name),
            if (query.embedding.len == 0) null else query.embedding.ptr,
            @intCast(query.embedding.len),
            @intCast(query.k),
            &bridge,
            CandidateConsumerBridge.forward,
        ));
    }

    pub fn entitySink(self: *StorageOwnerRuntimeHooks) ?db_mod.EntitySink {
        if (self.config.entity_sink.upsert_fn == null) return null;
        return .{ .ptr = self, .vtable = &entity_sink_vtable };
    }

    const entity_sink_vtable = db_mod.EntitySink.VTable{
        .upsert = entityUpsert,
        .upsert_batch = entityUpsertBatch,
        .supports_curation = entitySupportsCuration,
        .acquire_promotion_work = acquireEntityPromotionWork,
        .upsert_owned_batch = entityUpsertOwnedBatch,
    };

    fn acquireEntityPromotionWork(ptr: *anyopaque) !?db_mod.EntitySink.WorkToken {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.entity_sink.acquire_work_fn orelse return null;
        var token: kernel_owner_abi.ArtifactWorkToken = undefined;
        try kernel_error_identity.statusToError(callback(self.config.entity_sink.callback_ctx, self.group_id, &token));
        if (std.mem.allEqual(u8, &token, 0)) return error.NotLeader;
        return token;
    }

    fn entityUpsertOwnedBatch(ptr: *anyopaque, alloc: Allocator, entries: []const db_mod.EntityUpsert, source: db_mod.EntitySink.PromotionSource) !void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.entity_sink.upsert_owned_batch_fn orelse return error.EntityPromotionAtomicCommitUnavailable;
        const encoded = try encodeEntityUpserts(alloc, entries);
        defer alloc.free(encoded);
        try kernel_error_identity.statusToError(callback(
            self.config.entity_sink.callback_ctx,
            self.group_id,
            .fromSlice(self.table_name),
            .fromSlice(source.key),
            &source.work,
            if (encoded.len == 0) null else encoded.ptr,
            @intCast(encoded.len),
        ));
    }

    fn entitySupportsCuration(ptr: *anyopaque) anyerror!bool {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.entity_sink.supports_curation_fn orelse return false;
        var supported: u8 = 0;
        try kernel_error_identity.statusToError(callback(self.config.entity_sink.callback_ctx, &supported));
        return supported != 0;
    }

    pub fn entityUpsert(
        ptr: *anyopaque,
        _: Allocator,
        table: []const u8,
        key: []const u8,
        doc_json: []const u8,
    ) anyerror!void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.entity_sink.upsert_fn orelse return error.MissingEntitySink;
        try kernel_error_identity.statusToError(callback(
            self.config.entity_sink.callback_ctx,
            .fromSlice(table),
            .fromSlice(key),
            .fromSlice(doc_json),
        ));
    }

    pub fn entityUpsertBatch(
        ptr: *anyopaque,
        alloc: Allocator,
        entries: []const db_mod.EntityUpsert,
    ) anyerror!void {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.entity_sink.upsert_batch_fn orelse {
            for (entries) |entry| if (entry.storage_table != null or entry.delete or entry.skip_if_missing) return error.EntityPromotionAtomicCommitUnavailable;
            for (entries) |entry| try entityUpsert(ptr, alloc, entry.table, entry.key, entry.doc_json);
            return;
        };
        const encoded = try encodeEntityUpserts(alloc, entries);
        defer alloc.free(encoded);
        try kernel_error_identity.statusToError(callback(
            self.config.entity_sink.callback_ctx,
            if (encoded.len == 0) null else encoded.ptr,
            @intCast(encoded.len),
        ));
    }

    fn encodeEntityUpserts(alloc: Allocator, entries: []const db_mod.EntityUpsert) ![]kernel_owner_abi.EntityUpsert {
        const encoded = try alloc.alloc(kernel_owner_abi.EntityUpsert, entries.len);
        for (entries, encoded) |source, *destination| destination.* = .{
            .table = .fromSlice(source.table),
            .storage_table = .fromSlice(source.storage_table orelse ""),
            .key = .fromSlice(source.key),
            .doc_json = .fromSlice(source.doc_json),
            .delete = @intFromBool(source.delete),
            .skip_if_missing = @intFromBool(source.skip_if_missing),
        };
        return encoded;
    }

    pub fn promotionOwner(self: *StorageOwnerRuntimeHooks) ?db_mod.PromotionOwner {
        if (self.config.promotion_owner_fn == null) return null;
        return .{ .ptr = self, .vtable = &promotion_owner_vtable };
    }

    const promotion_owner_vtable = db_mod.PromotionOwner.VTable{ .is_local_owner = isLocalPromotionOwner };

    pub fn isLocalPromotionOwner(ptr: *anyopaque) bool {
        const self: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(ptr));
        const callback = self.config.promotion_owner_fn orelse return true;
        return callback(self.config.promotion_owner_ctx, self.group_id) != 0;
    }
};

pub const StorageSnapshot = struct {
    alloc: Allocator,
    preparation: db_mod.generation_lifecycle.PreparationTransition,
    staged: db_mod.generation_lifecycle.StagedGeneration,
    transition: ?db_mod.generation_lifecycle.ExclusiveTransition = null,
    restore_live_path: ?[]u8 = null,
    publish_directory_enrollment: bool = false,
    promoted: bool = false,
    published: bool = false,
    finalized: bool = false,

    pub fn deinit(self: *StorageSnapshot) void {
        self.staged.deinit();
        if (self.transition) |*transition| transition.deinit();
        self.preparation.deinit();
        if (self.restore_live_path) |path| self.alloc.free(path);
        const alloc = self.alloc;
        self.* = undefined;
        alloc.destroy(self);
    }
};

pub fn asStorageOwnerContext(ptr: ?*anyopaque) ?*StorageOwnerContext {
    const raw = ptr orelse return null;
    return @ptrCast(@alignCast(raw));
}

pub fn storageOwnerContextCreate(
    request: *const kernel_owner_abi.ContextRequest,
    out_context: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_context.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    out_context.* = createStorageOwnerContext(.{ .context = request.* }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageOwnerContextCreateWithRuntime(
    request: *const kernel_runtime_services.Request,
    out_context: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_context.* = null;
    if ((request.version != 1 and request.version != kernel_runtime_services.abi_version) or request._reserved != 0 or request.context.version != kernel_owner_abi.abi_version) return .invalid_abi;
    // V1 ends after the borrowed executor. Never read the appended field.
    const services: kernel_runtime_services.Request = if (request.version == 1)
        .{ .context = request.context, .memory_limit_bytes = request.memory_limit_bytes, .allocator = request.allocator, .io = request.io }
    else
        request.*;
    out_context.* = createStorageOwnerContext(services) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

/// Keep fallible construction in an error union: errdefer does not run when
/// an ABI function returns a scalar failure status.
pub fn createStorageOwnerContext(services: kernel_runtime_services.Request) !*StorageOwnerContext {
    const request = services.context;
    const key_locator = services.lite_file_keyring;
    if ((key_locator.ptr == null) != (key_locator.len == 0) or key_locator.len > std.fs.max_path_bytes) return error.InvalidArgument;
    const bridge = if (services.allocator) |value| blk: {
        if (!value.valid()) return error.InvalidArgument;
        break :blk value.*;
    } else null;
    const receiver = if (services.io) |io| try io.receive() else null;
    const bootstrap_alloc = if (bridge) |*value| value.asStd() else std.heap.c_allocator;
    const context = try bootstrap_alloc.create(StorageOwnerContext);
    errdefer bootstrap_alloc.destroy(context);
    context.* = .{
        .allocator_bridge = bridge,
        .io_receiver = receiver,
        .alloc = undefined,
        .resources = undefined,
        .backend_runtime = undefined,
    };
    const profile_allocations = builtin.os.tag == .linux and @import("antfly_platform").env.getenvBool("ANTFLY_BENCH_OWNER_ALLOCATIONS");
    var cache_only = false;
    // Only the built-in Linux owner opts in. A caller-supplied allocator
    // remains authoritative for every byte and for fault injection.
    if (builtin.os.tag == .linux and bridge == null) {
        const env = @import("antfly_platform").env;
        const all_scopes = env.getenvBool("ANTFLY_EXPERIMENT_OWNER_SLABS");
        const construction = env.getenvBool("ANTFLY_EXPERIMENT_CONSTRUCTION_SLABS");
        const storage = env.getenvBool("ANTFLY_EXPERIMENT_STORAGE_SLABS");
        cache_only = env.getenvBool("ANTFLY_EXPERIMENT_LSM_CACHE_SLABS");
        if ((all_scopes and construction) or (storage and (all_scopes or construction))) return error.InvalidArgument;
        // A single allocator probe cannot report split ownership accurately.
        if (cache_only and (all_scopes or construction or storage or profile_allocations)) return error.InvalidArgument;
        if (all_scopes or construction or storage or cache_only) {
            const slabs = try std.heap.page_allocator.create(OwnerSlabs);
            errdefer std.heap.page_allocator.destroy(slabs);
            slabs.* = .{ .pages = std.heap.page_allocator, .fallback = std.heap.c_allocator };
            if (construction) try slabs.useConstructionPool(OwnerSlabs.ConstructionPool.capacity, db_mod.DB.physicalAllocationScope());
            if (storage) try slabs.useStoragePool(db_mod.DB.physicalAllocationScope());
            context.owner_slabs = slabs;
        } else if (env.getenv("ANTFLY_EXPERIMENT_CONSTRUCTION_SLABS") == null) {
            context.owner_slabs = OwnerSlabs.defaultConstruction(db_mod.DB.physicalAllocationScope());
        }
    }
    errdefer if (context.owner_slabs) |slabs| {
        slabs.deinit();
        std.heap.page_allocator.destroy(slabs);
    };
    const backing = if (context.allocator_bridge) |*value|
        value.asStd()
    else if (!cache_only and context.owner_slabs != null)
        context.owner_slabs.?.allocator()
    else
        std.heap.c_allocator;
    if (profile_allocations) {
        const probe = try std.heap.page_allocator.create(AllocationProbe);
        probe.* = .{ .backing = backing, .physical_origin = db_mod.DB.physicalAllocationScope() };
        probe.enableOrigins(std.heap.page_allocator) catch |err| {
            std.heap.page_allocator.destroy(probe);
            return err;
        };
        context.allocation_probe = probe;
    }
    errdefer if (context.allocation_probe) |probe| {
        probe.releaseOrigins(std.heap.page_allocator);
        std.heap.page_allocator.destroy(probe);
    };
    const alloc = if (context.allocation_probe) |probe| probe.allocator() else backing;
    context.alloc = alloc;
    const memory_budget = antfly.memory_budget;
    const memory_limit = std.math.cast(usize, services.memory_limit_bytes) orelse return error.InvalidArgument;
    const budgets = if (services.io != null)
        memory_budget.smartResourceBudgetsResolved(memory_limit, if (memory_limit == 0) .unavailable else .explicit)
    else
        memory_budget.smartResourceBudgets(memory_limit);
    // The owner releases these slabs only after workers, stores, all cache
    // handles and the resource manager are gone. Leave query scratch alone.
    const cache_alloc = if (cache_only) context.owner_slabs.?.allocator() else alloc;
    context.resources = try .initWithCacheAllocator(alloc, cache_alloc, budgets);
    errdefer context.resources.deinit();
    var runtime_config = db_mod.background_runtime.Config{};
    if (context.io_receiver) |*io| runtime_config = .{
        .backend = .manual,
        .borrowed_io = .{ .general = io.io() },
    };
    context.backend_runtime = try db_mod.background_runtime.BackendRuntimeHandle.init(alloc, runtime_config);
    errdefer context.backend_runtime.deinit();
    const instance_io = context.backend_runtime.ptr().io() orelse return error.StorageIoUnavailable;
    while (std.mem.allEqual(u8, &context.execution_instance, 0)) try instance_io.randomSecure(&context.execution_instance);
    context.resources.attachResourceManager();
    errdefer if (context.lite_file_keyring) |ring| alloc.free(ring.path);
    switch (request.storage_kind) {
        .directory => if (request.storage_path.len != 0 or key_locator.len != 0) return error.InvalidArgument,
        .lite => {
            const path = request.storage_path.slice();
            if (path.len == 0) return error.InvalidArgument;
            if (key_locator.len != 0) {
                const key_path = key_locator.slice();
                if (std.mem.indexOfScalar(u8, key_path, 0) != null) return error.InvalidArgument;
                context.lite_file_keyring = .{ .alloc = alloc, .io = instance_io, .path = try alloc.dupe(u8, key_path) };
                try context.lite_file_keyring.?.validate();
            }
            context.lite_backend = try lite_backend.Handle.openOrCreate(alloc, path, .{
                .no_sync = request.no_sync != 0,
                .file_key_provider = if (context.lite_file_keyring) |*ring| ring.provider() else null,
                .resource_manager = &context.resources.resource_manager,
                .io = if (context.io_receiver) |*io| io.io() else null,
            });
        },
    }
    errdefer if (context.lite_backend) |*backend| backend.deinit();
    const auth_storage_path = request.auth_storage_path.slice();
    if (auth_storage_path.len != 0) {
        context.auth_protection = try @import("../storage/auth_directory.zig").Protection.init(alloc, instance_io, auth_storage_path, if (context.lite_file_keyring) |ring| ring.path else null);
        errdefer context.auth_protection.deinit();
        context.auth_backend = try antfly.lsm_backend.BackendHandle.open(alloc, auth_storage_path, .{
            .directory_key = context.auth_protection.key(),
            .storage = context.backend_runtime.ptr().storage(),
        });
        errdefer context.auth_backend.?.close();
        context.auth_users_store = try context.auth_backend.?.backend.runtimeStore(alloc, .{ .name = "usermgr_users" });
        errdefer context.auth_users_store.?.deinit();
        context.auth_casbin_store = try context.auth_backend.?.backend.runtimeStore(alloc, .{ .name = "usermgr_casbin" });
    }
    return context;
}

pub fn storageOwnerContextCheckpointRelay(context: ?*anyopaque, target: *anyopaque, wake: ?*const fn (*anyopaque) callconv(.c) void) callconv(.c) kernel_owner_abi.Status {
    const owner = asStorageOwnerContext(context) orelse return .invalid_argument;
    const signal = &owner.resources.resource_manager.dense_checkpoint_ready;
    if (wake) |callback| {
        owner.acquire();
        signal.attachRelay(owner.alloc, target, callback) catch |err| {
            owner.release();
            return if (err == error.OutOfMemory) .out_of_memory else .busy;
        };
    } else {
        if (!signal.detachRelay(owner.alloc, target)) return .invalid_argument;
        owner.release();
    }
    return .ok;
}

pub fn storageOwnerContextTrimDuringQueries(context: ?*anyopaque) callconv(.c) u64 {
    const owner = asStorageOwnerContext(context) orelse return 0;
    const manager = &owner.resources.resource_manager;
    const trimmed = manager.trimDuringQueries();
    if (owner.owner_slabs) |slabs| {
        if (manager.lifetimes.underPressure()) slabs.releaseSpares();
    }
    // Keep this counter specific to the existing cache trim contract.
    return trimmed;
}

pub fn storageOwnerContextStopPhysicalMaintenance(context: ?*anyopaque) callconv(.c) void {
    const owner_context = asStorageOwnerContext(context) orelse return;
    owner_context.resources.resource_manager.physical_maintenance_stopping.store(true, .release);
}

pub fn storageOwnerContextDestroy(context: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .ok;
    return if (owner_context.deinitIfIdle()) .ok else .busy;
}

pub fn storageContextAttachInferenceProvider(
    context: ?*anyopaque,
    inference_handle: ?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    const handle = inference_handle orelse return .invalid_argument;
    owner_context.lock();
    defer owner_context.mutex.unlock();
    if (owner_context.active_owners != 0) return .busy;
    if (owner_context.inference_lifetime) |*lifetime| lifetime.quiesce();
    owner_context.inference_lifetime = .{ .handle = handle };
    return .ok;
}

/// The resolver is a borrowed process capability and must outlive all owners.
pub fn storageOwnerContextConfigureSecrets(context: ?*anyopaque, store: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    owner_context.lock();
    defer owner_context.mutex.unlock();
    if (owner_context.active_owners != 0) return .busy;
    owner_context.secret_store = if (store) |ptr| @ptrCast(@alignCast(ptr)) else null;
    return .ok;
}

const initial_fk_retirement = @import("../metadata/fk_initial_retirement_contract.zig");

const TableDirectoryKeys = struct {
    const Backend = @import("../storage/replica_protection.zig").Backend;
    backend: Backend,
    root: []u8,
    mount: *@import("antfly_local_sources").common_directory_key_mount.Mount,
    const Scope = @import("../storage/replica_protection.zig").TableScope;
    const TablePath = @import("../storage/replica_protection.zig").TablePath;

    const enrolled = TablePath.isEnrolled;

    fn publishEnrollment(io: std.Io, path: []const u8) !void {
        const dir = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path).?, .{ .follow_symlinks = false });
        defer dir.close(io);
        var buffer: TablePath.Marker = undefined;
        const marker = TablePath.markerName(path, &buffer) orelse return error.InvalidManagedApplyIdentity;
        const file = dir.createFile(io, marker, .{ .exclusive = true }) catch |err| switch (err) {
            error.PathAlreadyExists => {
                if (!try TablePath.enrollmentPresent(io, dir, marker)) return error.InvalidReplicaEnrollment;
                return fs_paths.syncDirectoryHandlePortable(io, dir);
            },
            else => return err,
        };
        defer file.close(io);
        try file.sync(io);
        try fs_paths.syncDirectoryHandlePortable(io, dir);
    }

    fn configure(self: TableDirectoryKeys, path: []const u8, expected_group: ?u64, scope: *Scope, options: *db_mod.OpenOptions) !void {
        return self.configureOwner(path, expected_group, null, scope, options);
    }

    fn configureOwner(self: TableDirectoryKeys, path: []const u8, expected_group: ?u64, frozen_import: ?[32]u8, scope: *Scope, options: *db_mod.OpenOptions) !void {
        const table = try TablePath.resolve(self.root, path, expected_group, frozen_import);
        try scope.bind(self.backend, self.mount, table.group, table.frozen, options);
    }

    /// A crash between rename and the unlinked receipt leaves the original
    /// owner in trash. Only the exact prepared ticket can inspect it. Normal
    /// opens, bootstrap reads and cancellation still require the live path.
    fn configureRetirement(self: TableDirectoryKeys, alloc: Allocator, io: std.Io, path: []const u8, ticket: initial_fk_retirement.Ticket, scope: *Scope, options: *db_mod.OpenOptions) !void {
        if (options.open_mode != .query_readonly or !options.primary_only_readonly) return error.InitialChildPublicationChanged;
        var owner_buf: [80]u8 = undefined;
        const owner = try self.backend.tableRoot(&owner_buf, ticket.replica.store_root_incarnation);
        if (!std.mem.eql(u8, owner, self.mount.owner)) return error.InitialChildPublicationChanged;
        const group = ticket.replica.group_id;
        if (TablePath.resolve(self.root, path, group, null)) |_| {
            return scope.bind(self.backend, self.mount, group, false, options);
        } else |err| if (err != error.InvalidManagedApplyIdentity) return err;

        const digest = std.fmt.bytesToHex(try ticket.digest(), .lower);
        const expected = try std.fs.path.join(alloc, &.{ self.root, initial_fk_retirement.trash_name, &digest, "table-db" });
        defer alloc.free(expected);
        if (!std.mem.eql(u8, path, expected)) return error.InitialChildPublicationChanged;
        const root = try std.Io.Dir.cwd().openDir(io, self.root, .{ .follow_symlinks = false });
        defer root.close(io);
        const journal = try root.openDir(io, initial_fk_retirement.journal_name, .{ .follow_symlinks = false });
        defer journal.close(io);
        var name_buf: [128]u8 = undefined;
        const intent = (try initial_fk_retirement.Intent.loadFromDir(alloc, io, journal, ticket.intentName(&name_buf))) orelse return error.InitialChildPublicationChanged;
        if (intent.phase != .prepared or !std.meta.eql(intent.ticket, ticket)) return error.InitialChildPublicationChanged;
        const trash = try root.openDir(io, initial_fk_retirement.trash_name, .{ .follow_symlinks = false });
        defer trash.close(io);
        const generation = try trash.openDir(io, &digest, .{ .follow_symlinks = false });
        defer generation.close(io);
        try scope.bind(self.backend, self.mount, group, false, options);
    }
};

pub fn storageOwnerContextConfigureTableDirectoryKeys(context: ?*anyopaque, root: kernel_owner_abi.BorrowedBytes, keyring: kernel_owner_abi.BorrowedBytes) callconv(.c) kernel_owner_abi.Status {
    return configureDirectoryContext(context, root, keyring, .quepaxa);
}

pub fn storageOwnerContextConfigureRaftTableDirectoryKeys(context: ?*anyopaque, root: kernel_owner_abi.BorrowedBytes, keyring: kernel_owner_abi.BorrowedBytes) callconv(.c) kernel_owner_abi.Status {
    return configureDirectoryContext(context, root, keyring, .raft);
}

fn configureDirectoryContext(context: ?*anyopaque, root: kernel_owner_abi.BorrowedBytes, keyring: kernel_owner_abi.BorrowedBytes, backend: TableDirectoryKeys.Backend) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    if (!borrowedBytesValid(root) or !borrowedBytesValid(keyring) or root.len == 0 or keyring.len == 0) return .invalid_argument;
    configureTableDirectoryKeys(owner_context, root.slice(), keyring.slice(), backend) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

fn configureTableDirectoryKeys(context: *StorageOwnerContext, root: []const u8, keyring: []const u8, backend: TableDirectoryKeys.Backend) !void {
    context.lock();
    defer context.mutex.unlock();
    if (context.lite_backend != null) return error.InvalidArgument;
    if (context.table_directory_keys) |current| {
        if (current.backend != backend or !std.mem.eql(u8, current.root, root) or !std.mem.eql(u8, current.mount.keyring.path, keyring)) return error.InvalidArgument;
        return;
    }
    const local = @import("antfly_local_sources");
    const io = context.backend_runtime.ptr().filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const identity = try local.storage_db_root_identity.loadOrCreate(context.alloc, io, root);
    var owner_buffer: [80]u8 = undefined;
    const owner = try backend.tableRoot(&owner_buffer, identity.incarnation);
    const owned_root = try context.alloc.dupe(u8, root);
    errdefer context.alloc.free(owned_root);
    const mount = try local.common_directory_key_mount.Mount.init(context.alloc, .{
        .owner = owner,
        .keyring_path = keyring,
        .index_format = local.common_directory_key.IndexFormat.current,
    });
    errdefer mount.deinit();
    try mount.keyring.validate();
    context.table_directory_keys = .{ .backend = backend, .root = owned_root, .mount = mount };
}

/// Copies the node-level default inference endpoint and credential reference.
/// Empty values clear them. Configure before opening any table owner.
pub fn storageOwnerContextConfigureInferenceDefaults(
    context: ?*anyopaque,
    api_url: kernel_owner_abi.BorrowedBytes,
    api_key: kernel_owner_abi.BorrowedBytes,
) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    owner_context.lock();
    defer owner_context.mutex.unlock();
    if (owner_context.active_owners != 0) return .busy;
    const next_url: ?[]u8 = if (api_url.slice().len == 0) null else owner_context.alloc.dupe(u8, api_url.slice()) catch |err| return storageOwnerStatusFromError(err);
    const next_key: ?[]u8 = if (api_key.slice().len == 0) null else owner_context.alloc.dupe(u8, api_key.slice()) catch |err| {
        if (next_url) |value| owner_context.alloc.free(value);
        return storageOwnerStatusFromError(err);
    };
    owner_context.clearInferenceDefaults();
    owner_context.inference_api_url = next_url;
    owner_context.inference_api_key = next_key;
    return .ok;
}

pub fn storageOwnerContextConfigureInferenceConnections(context: ?*anyopaque, connections: ?*const anyopaque) callconv(.c) kernel_owner_abi.Status {
    const owner = asStorageOwnerContext(context) orelse return .invalid_argument;
    owner.lock();
    defer owner.mutex.unlock();
    if (owner.active_owners != 0) return .busy;
    owner.inference_connections = if (connections) |map| @ptrCast(@alignCast(map)) else null;
    return .ok;
}

pub fn storageOwnerContextConfigureNativeQueries(context: ?*anyopaque, setup: kernel_owner_abi.BorrowedBytes) callconv(.c) kernel_owner_abi.Status {
    const owner = asStorageOwnerContext(context) orelse return .invalid_argument;
    owner.lock();
    defer owner.mutex.unlock();
    if (owner.active_owners != 0) return .busy;
    const Repository = @import("../api/native_query_repository.zig").Repository;
    const next = owner.alloc.create(Repository) catch |err| return storageOwnerStatusFromError(err);
    next.* = Repository.initFromSetup(owner.alloc, setup.slice(), owner.secret_store) catch |err| {
        owner.alloc.destroy(next);
        return storageOwnerStatusFromError(err);
    };
    next.attachResources(&owner.resources.resource_manager);
    if (owner.native_queries) |previous| {
        previous.deinit();
        owner.alloc.destroy(previous);
    }
    owner.native_queries = next;
    owner.backend_runtime.ptr().query_cut_repository = next.capability();
    return .ok;
}

/// A stable facade acquires the current policy for each fetch. In-flight
/// fetches own their parsed snapshot, so reload cannot invalidate their paths.
pub fn storageOwnerContextConfigureRemoteContentSource(
    context: ?*anyopaque,
    source: *const kernel_runtime_services.RemoteContentSource,
) callconv(.c) kernel_owner_abi.Status {
    const owner = asStorageOwnerContext(context) orelse return .invalid_argument;
    if ((source.version != 1 and source.version != 2 and source.version != 3) or source._reserved != 0) return .invalid_argument;
    owner.lock();
    defer owner.mutex.unlock();
    if (owner.active_owners != 0) return .busy;
    if (owner.remote_content_security) |*previous| previous.deinit();
    owner.remote_content_security = null;
    if (owner.remote_content_snapshot) |snapshot| RemoteContentSnapshot.release(snapshot);
    owner.remote_content_snapshot = null;
    owner.remote_content_acquire_if_changed = if (source.version == 3)
        @as(*const kernel_runtime_services.CachedRemoteContentSource, @ptrCast(source)).acquire_if_changed
    else
        null;
    owner.remote_content_probe = if (source.version == 3)
        @as(*const kernel_runtime_services.CachedRemoteContentSource, @ptrCast(source)).probe
    else
        null;
    owner.remote_content.security = .{ .allowed_hosts = &.{}, .allowed_paths = &.{} };
    owner.remote_content_source = source.*;
    owner.remote_content.runtime = .{ .context = owner, .acquire_fn = acquireRemoteContent };
    return .ok;
}

const RemoteContentSnapshot = struct {
    refs: std.atomic.Value(usize) = .init(1),
    revision: [32]u8 = @splat(0),
    parsed: std.json.Parsed(scraping.RemoteContentSnapshotData),
    config: scraping.RemoteContentConfig,
    fn acquire(self: *@This()) scraping.RemoteContentConfig.Snapshot {
        _ = self.refs.fetchAdd(1, .monotonic);
        return .{ .config = &self.config, .revision = self.revision, .context = self, .release_fn = release };
    }
    fn release(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        scraping.RemoteContentSnapshotData.deinitConfig(&self.config, std.heap.smp_allocator);
        self.parsed.deinit();
        std.heap.smp_allocator.destroy(self);
    }
};

fn acquireRemoteContent(raw: *anyopaque, output: *scraping.RemoteContentConfig.Snapshot) callconv(.c) scraping.RemoteContentConfig.RemoteContentRuntime.AcquireStatus {
    output.* = acquireRemoteContentImpl(raw) catch |err| return switch (err) {
        error.OutOfMemory => .out_of_memory,
        error.Timeout => .timeout,
        error.Canceled => .canceled,
        else => .unavailable,
    };
    return .ok;
}

fn acquireRemoteContentImpl(raw: *anyopaque) !scraping.RemoteContentConfig.Snapshot {
    const owner: *StorageOwnerContext = @ptrCast(@alignCast(raw));
    const source = owner.remote_content_source.?;
    if (owner.remote_content_acquire_if_changed) |acquire_if_changed| {
        // A probe may refresh a file-backed publisher. Never hold a consumer
        // lock across it: other readers must be able to acquire the publisher's
        // current publication while one request checks a slow replacement.
        var revision: kernel_runtime_services.CachedRemoteContentSource.Revision = .{};
        try remoteContentSourceStatus(owner.remote_content_probe.?(source.context, &revision));
        if (revision.known > 1) return error.InvalidRemoteContentConfig;
        if (revision.known == 1) {
            antfly.platform_sync.lockYielding(&owner.remote_content_snapshot_mutex);
            defer owner.remote_content_snapshot_mutex.unlock();
            if (owner.remote_content_snapshot) |held| {
                if (std.mem.eql(u8, &held.revision, &revision.value)) return held.acquire();
            }
        }
        // Only cold or changed revisions wait for the builder. The second
        // acquisition checks the latest publication, so a delayed probe cannot
        // overwrite a newer cached revision with its older observation.
        antfly.platform_sync.lockYielding(&owner.remote_content_build_mutex);
        defer owner.remote_content_build_mutex.unlock();
        const previous_revision: ?[32]u8 = blk: {
            antfly.platform_sync.lockYielding(&owner.remote_content_snapshot_mutex);
            defer owner.remote_content_snapshot_mutex.unlock();
            break :blk if (owner.remote_content_snapshot) |held| held.revision else null;
        };
        var update: kernel_runtime_services.CachedRemoteContentSource.Update = .{};
        try remoteContentSourceStatus(acquire_if_changed(source.context, if (previous_revision) |*held| held else null, &update));
        if (update.bytes.ptr == null) {
            if (update.bytes.len != 0) return error.InvalidRemoteContentConfig;
            antfly.platform_sync.lockYielding(&owner.remote_content_snapshot_mutex);
            defer owner.remote_content_snapshot_mutex.unlock();
            const held = owner.remote_content_snapshot orelse return error.InvalidRemoteContentConfig;
            if (!std.mem.eql(u8, &held.revision, &update.revision)) return error.InvalidRemoteContentConfig;
            return held.acquire();
        }
        defer source.release(source.context, update.bytes);
        const next = try parseRemoteContentSnapshot(source.version, update.bytes);
        next.revision = update.revision;
        antfly.platform_sync.lockYielding(&owner.remote_content_snapshot_mutex);
        const previous = owner.remote_content_snapshot;
        owner.remote_content_snapshot = next;
        const lease = next.acquire();
        owner.remote_content_snapshot_mutex.unlock();
        if (previous) |held| RemoteContentSnapshot.release(held);
        return lease;
    }
    var bytes: kernel_owner_abi.OwnedBytes = .{};
    try remoteContentSourceStatus(source.acquire(source.context, &bytes));
    defer source.release(source.context, bytes);
    const snapshot = try parseRemoteContentSnapshot(source.version, bytes);
    return .{ .config = &snapshot.config, .context = snapshot, .release_fn = RemoteContentSnapshot.release };
}

fn remoteContentSourceStatus(status: kernel_owner_abi.Status) !void {
    switch (status) {
        .ok => {},
        .out_of_memory => return error.OutOfMemory,
        .timeout => return error.Timeout,
        .cancelled => return error.Canceled,
        else => return error.ResourceTemporarilyUnavailable,
    }
}

fn parseRemoteContentSnapshot(version: u32, bytes: kernel_owner_abi.OwnedBytes) !*RemoteContentSnapshot {
    const alloc = std.heap.smp_allocator;
    const snapshot = try alloc.create(RemoteContentSnapshot);
    errdefer alloc.destroy(snapshot);
    var parsed = if (version == 1) blk: {
        const legacy = try record_reader.parseFromSlice(scraping.ContentSecurityConfig, alloc, bytes.slice(), .{ .allocate = .alloc_always });
        break :blk std.json.Parsed(scraping.RemoteContentSnapshotData){
            .arena = legacy.arena,
            .value = .{ .security = legacy.value },
        };
    } else try record_reader.parseFromSlice(scraping.RemoteContentSnapshotData, alloc, bytes.slice(), .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    snapshot.* = .{ .parsed = parsed, .config = try parsed.value.configAlloc(alloc) };
    return snapshot;
}

pub fn storageOwnerContextConfigureRemoteContentSecurity(
    context: ?*anyopaque,
    security_json: kernel_owner_abi.BorrowedBytes,
) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    const encoded = security_json.slice();
    var parsed: ?std.json.Parsed(scraping.ContentSecurityConfig) = if (encoded.len == 0)
        null
    else
        record_reader.parseFromSlice(scraping.ContentSecurityConfig, owner_context.alloc, encoded, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = false,
        }) catch return .invalid_argument;

    owner_context.lock();
    if (owner_context.active_owners != 0) {
        owner_context.mutex.unlock();
        if (parsed) |*value| value.deinit();
        return .busy;
    }
    var previous = owner_context.remote_content_security;
    owner_context.remote_content_source = null;
    owner_context.remote_content_acquire_if_changed = null;
    owner_context.remote_content_probe = null;
    if (owner_context.remote_content_snapshot) |snapshot| RemoteContentSnapshot.release(snapshot);
    owner_context.remote_content_snapshot = null;
    owner_context.remote_content.runtime = null;
    owner_context.remote_content_security = parsed;
    owner_context.remote_content.security = if (owner_context.remote_content_security) |*value| value.value else null;
    owner_context.mutex.unlock();
    if (previous) |*value| value.deinit();
    return .ok;
}

pub fn storageOwnerContextCacheKindStats(stats: anytype) kernel_owner_abi.ContextCacheKindStats {
    return .{
        .hits = stats.hits,
        .misses = stats.misses,
        .inserts = stats.inserts,
        .policy_bypasses = stats.policy_bypasses,
        .transient_serves = stats.transient_serves,
        .peak_used_bytes = @intCast(stats.peak_used_bytes),
        .evictions = stats.evictions,
        .invalidations = stats.invalidations,
        .waits = stats.waits,
        .used_bytes = @intCast(stats.used_bytes),
    };
}

pub fn storageOwnerContextMetrics(
    context: ?*anyopaque,
    out_result: *kernel_owner_abi.ContextMetricsResult,
) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    // The result has grown across ABI versions. Read only the leading version
    // word, which every revision shares, and reject a caller built against
    // another layout before writing: it may have reserved a smaller struct.
    if (out_result.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const stats = owner_context.resources.lsm_cache.snapshotStats();
    out_result.* = .{
        .lsm_cache_used_bytes = @intCast(stats.used_bytes),
        .lsm_cache_peak_used_bytes = @intCast(stats.peak_used_bytes),
        .lsm_cache_data_block_used_bytes = @intCast(stats.data_block_used_bytes),
        .lsm_cache_data_block_peak_used_bytes = @intCast(stats.data_block_peak_used_bytes),
        .lsm_cache_entry_count = @intCast(stats.entry_count),
        .lsm_run_state = storageOwnerContextCacheKindStats(stats.run_state),
        .lsm_run_table_raw = storageOwnerContextCacheKindStats(stats.run_table_raw),
        .lsm_run_table_index = storageOwnerContextCacheKindStats(stats.run_table_index),
        .lsm_run_table_block = storageOwnerContextCacheKindStats(stats.run_table_block),
        .lsm_run_table_physical_block = storageOwnerContextCacheKindStats(stats.run_table_physical_block),
        .execution_instance = owner_context.execution_instance,
    };
    const resources = owner_context.resources.resource_manager.snapshot();
    const physical = db_mod.DB.physicalPostingMemory();
    const posting = antfly.hbc.postingMemory();
    out_result.posting_blobs = posting[0] +| physical[0];
    out_result.posting_roots = posting[1] +| physical[1];
    out_result.posting_overlays = posting[2] +| physical[2];
    out_result.posting_superseded = posting[3] +| physical[3];
    out_result.hot_posting = antfly.hbc.hotPostingBytes() +| physical[4];
    out_result.idle_workspace = antfly.hbc.retainedWorkspaceBytes() +| physical[5];
    out_result.ordinal_forward = resources.ordinal_forward;
    out_result.ordinal_reverse = resources.ordinal_reverse;
    out_result.ordinal_limit = resources.ordinal_limit;
    out_result.ordinal_bypasses = resources.ordinal_bypasses;
    if (owner_context.allocation_probe) |probe| {
        const sample = probe.snapshot();
        out_result.probe_enabled = 1;
        out_result.probe_live = sample.live;
        out_result.probe_origins = sample.origins;
        out_result.origin_missed = sample.origin_missed;
        out_result.probe_sizes = sample.by_size;
        out_result.probe_sampled = sample.sampled;
        out_result.probe_idle_resident = sample.idle_resident;
    }
    out_result.scratch_current = resources.lifetime.current;
    out_result.scratch_peak = resources.lifetime.peak;
    out_result.scratch_acquired = resources.lifetime.acquired;
    out_result.scratch_declined = resources.lifetime.declined;
    out_result.scratch_spills = resources.lifetime.spills;
    out_result.file_pressured = resources.lifetime.pressured;
    out_result.file_faults = resources.lifetime.faults;
    out_result.pressure_events = resources.lifetime.events;
    out_result.admission_level = resources.lifetime.admission_level;
    out_result.file_refaults = resources.lifetime.refaults;
    out_result.read_trim_bytes = resources.read_trim_bytes;
    out_result.serving_wal_nodes = resources.serving_wal.nodes;
    out_result.serving_wal_pooled_nodes = resources.serving_wal.pooled_nodes;
    out_result.serving_wal_chunks = resources.serving_wal.chunks;
    out_result.serving_wal_replay = resources.serving_wal.replay;
    out_result.serving_wal_pool = resources.serving_wal.pool;
    out_result.resource_memory = kernel_owner_abi.ContextResourceBudgetStats.fromResourceStats(resources.memory);
    comptime std.debug.assert(@import("antfly_local_sources").storage_resource_manager.slice_count <= kernel_owner_abi.context_resource_slice_capacity);
    const slice_count = resources.slices.len;
    out_result.resource_slice_count = @intCast(slice_count);
    for (resources.slices[0..slice_count], out_result.resource_slices[0..slice_count]) |slice, *out| {
        out.* = kernel_owner_abi.ContextResourceBudgetStats.fromResourceStats(slice);
    }
    return .ok;
}

pub fn storageOwnerContextInvalidateCaches(context: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const owner_context = asStorageOwnerContext(context) orelse return .invalid_argument;
    // Generation publication is rare and can replace every inode below one
    // table root. Cache implementations retain active borrowers safely while
    // making all subsequent lookups miss, so invalidating the process-wide
    // context does not disturb owners of unrelated groups.
    owner_context.resources.lsm_cache.invalidatePrefix("");
    owner_context.resources.hbc_cache.clear();
    return .ok;
}

pub fn storageOwnerContextRelationLifetime(context: ?*anyopaque, request: *const kernel_owner_abi.RelationLifetimeContextRequest, out_result: *kernel_owner_abi.RelationLifetimeContextResult) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version or out_result.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!std.mem.allEqual(u8, &request._reserved, 0)) return .invalid_argument;
    const native = asStorageOwnerContext(context) orelse return .invalid_argument;
    native.lock();
    defer native.mutex.unlock();
    if (!std.mem.eql(u8, &native.execution_instance, &request.execution_instance)) return storageOwnerStatusFromError(error.SqlRelationOwnerChanged);
    switch (request.action) {
        .observe => {},
        .begin_drain => native.lifetime_admission_closed = true,
        else => return .invalid_argument,
    }
    out_result.* = .{
        .execution_instance = native.execution_instance,
        .admission_closed = @intFromBool(native.lifetime_admission_closed),
        .live_owners = native.lifetime_owners.count(),
        .opening_owners = native.lifetime_opening,
        .failed_closes = native.lifetime_failed_closes,
    };
    if (native.lifetime_admission_closed and native.lifetime_owners.count() == 0 and native.lifetime_opening == 0 and native.lifetime_failed_closes == 0) {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/sql-relation-boot/native-clean-context/v1\x00");
        hash.update(&native.execution_instance);
        hash.final(&out_result.clean_digest);
    }
    return .ok;
}

pub fn asSystemStore(ptr: ?*anyopaque) ?*SystemStoreHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asSystemReadTxn(ptr: ?*anyopaque) ?*SystemReadTxnHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asSystemCurrentScanTxn(ptr: ?*anyopaque) ?*SystemCurrentScanTxnHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asSystemWriteTxn(ptr: ?*anyopaque) ?*SystemWriteTxnHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asSystemCursor(ptr: ?*anyopaque) ?*SystemCursorHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn storageContextSystemStoreOpen(
    context_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.SystemStoreOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_store.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const context = asStorageOwnerContext(context_ptr) orelse return .invalid_argument;
    const namespace = request.namespace.slice();
    if (namespace.len == 0) return .invalid_argument;
    const store = if (std.mem.eql(u8, namespace, "system/auth-users"))
        if (context.auth_users_store) |*value| value else return .invalid_argument
    else if (std.mem.eql(u8, namespace, "system/auth-casbin"))
        if (context.auth_casbin_store) |*value| value else return .invalid_argument
    else blk: {
        const backend = if (context.lite_backend) |*value| value else return .invalid_argument;
        break :blk backend.runtimeStoreForNamespace(namespace) catch |err|
            return storageOwnerStatusFromError(err);
    };
    const handle = context.alloc.create(SystemStoreHandle) catch return .out_of_memory;
    context.acquire();
    handle.* = .{ .store = store, .context = context };
    out_store.* = handle;
    return .ok;
}

pub fn storageSystemStoreClose(store_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asSystemStore(store_ptr) orelse return;
    if (handle.refs.fetchSub(1, .acq_rel) != 1) return;
    const context = handle.context;
    context.alloc.destroy(handle);
    context.release();
}

pub fn storageSystemStoreSync(store_ptr: ?*anyopaque, force: u8) callconv(.c) kernel_owner_abi.Status {
    const handle = asSystemStore(store_ptr) orelse return .invalid_argument;
    handle.store.sync(force != 0) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageSystemStoreBeginRead(
    store_ptr: ?*anyopaque,
    out_txn: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_txn.* = null;
    const handle = asSystemStore(store_ptr) orelse return .invalid_argument;
    const txn = handle.store.beginRead() catch |err| return storageOwnerStatusFromError(err);
    const wrapper = handle.context.alloc.create(SystemReadTxnHandle) catch {
        var owned = txn;
        owned.abort();
        return .out_of_memory;
    };
    wrapper.* = .{ .alloc = handle.context.alloc, .txn = txn };
    out_txn.* = wrapper;
    return .ok;
}

pub fn storageSystemStoreBeginCurrentScan(
    store_ptr: ?*anyopaque,
    out_txn: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_txn.* = null;
    const handle = asSystemStore(store_ptr) orelse return .invalid_argument;
    const txn = handle.store.beginCurrentScan() catch |err| return storageOwnerStatusFromError(err);
    const wrapper = handle.context.alloc.create(SystemCurrentScanTxnHandle) catch {
        var owned = txn;
        owned.abort();
        return .out_of_memory;
    };
    wrapper.* = .{ .alloc = handle.context.alloc, .txn = txn };
    out_txn.* = wrapper;
    return .ok;
}

pub fn storageSystemStoreWritesSerialized(store_ptr: ?*anyopaque) callconv(.c) u8 {
    const handle = asSystemStore(store_ptr) orelse return 0;
    return @intFromBool(handle.store.writeSerialization() == .intrinsic);
}

pub fn storageSystemStoreBeginWrite(
    store_ptr: ?*anyopaque,
    out_txn: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_txn.* = null;
    const handle = asSystemStore(store_ptr) orelse return .invalid_argument;
    const txn = handle.store.beginWrite() catch |err| return storageOwnerStatusFromError(err);
    const wrapper = handle.context.alloc.create(SystemWriteTxnHandle) catch {
        var owned = txn;
        owned.abort();
        return .out_of_memory;
    };
    wrapper.* = .{ .alloc = handle.context.alloc, .txn = txn };
    out_txn.* = wrapper;
    return .ok;
}

pub fn storageSystemReadGet(
    txn_ptr: ?*anyopaque,
    key: kernel_owner_abi.BorrowedBytes,
    out_value: *kernel_owner_abi.BorrowedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_value.* = .{};
    const handle = asSystemReadTxn(txn_ptr) orelse return .invalid_argument;
    const value = handle.txn.get(key.slice()) catch |err| return storageOwnerStatusFromError(err);
    out_value.* = .fromSlice(value);
    return .ok;
}

pub fn storageSystemReadOpenCursor(
    txn_ptr: ?*anyopaque,
    out_cursor: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_cursor.* = null;
    const handle = asSystemReadTxn(txn_ptr) orelse return .invalid_argument;
    const cursor = handle.txn.openCursor() catch |err| return storageOwnerStatusFromError(err);
    const wrapper = handle.alloc.create(SystemCursorHandle) catch {
        var owned = cursor;
        owned.close();
        return .out_of_memory;
    };
    wrapper.* = .{ .alloc = handle.alloc, .cursor = cursor };
    out_cursor.* = wrapper;
    return .ok;
}

pub fn storageSystemReadAbort(txn_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asSystemReadTxn(txn_ptr) orelse return;
    const alloc = handle.alloc;
    handle.txn.abort();
    alloc.destroy(handle);
}

pub fn storageSystemCurrentScanOpenCursor(
    txn_ptr: ?*anyopaque,
    out_cursor: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_cursor.* = null;
    const handle = asSystemCurrentScanTxn(txn_ptr) orelse return .invalid_argument;
    const cursor = handle.txn.openCursor() catch |err| return storageOwnerStatusFromError(err);
    const wrapper = handle.txn.allocator.create(SystemCursorHandle) catch {
        var owned = cursor;
        owned.close();
        return .out_of_memory;
    };
    wrapper.* = .{ .alloc = handle.alloc, .cursor = cursor };
    out_cursor.* = wrapper;
    return .ok;
}

pub fn storageSystemCurrentScanAbort(txn_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asSystemCurrentScanTxn(txn_ptr) orelse return;
    const alloc = handle.alloc;
    handle.txn.abort();
    alloc.destroy(handle);
}

pub fn storageSystemWriteGet(
    txn_ptr: ?*anyopaque,
    key: kernel_owner_abi.BorrowedBytes,
    out_value: *kernel_owner_abi.BorrowedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_value.* = .{};
    const handle = asSystemWriteTxn(txn_ptr) orelse return .invalid_argument;
    const value = handle.txn.get(key.slice()) catch |err| return storageOwnerStatusFromError(err);
    out_value.* = .fromSlice(value);
    return .ok;
}

pub fn storageSystemWritePut(
    txn_ptr: ?*anyopaque,
    key: kernel_owner_abi.BorrowedBytes,
    value: kernel_owner_abi.BorrowedBytes,
) callconv(.c) kernel_owner_abi.Status {
    const handle = asSystemWriteTxn(txn_ptr) orelse return .invalid_argument;
    handle.txn.put(key.slice(), value.slice()) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageSystemWriteDelete(
    txn_ptr: ?*anyopaque,
    key: kernel_owner_abi.BorrowedBytes,
) callconv(.c) kernel_owner_abi.Status {
    const handle = asSystemWriteTxn(txn_ptr) orelse return .invalid_argument;
    handle.txn.delete(key.slice()) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageSystemWriteOpenCursor(
    txn_ptr: ?*anyopaque,
    out_cursor: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_cursor.* = null;
    const handle = asSystemWriteTxn(txn_ptr) orelse return .invalid_argument;
    const cursor = handle.txn.openCursor() catch |err| return storageOwnerStatusFromError(err);
    const wrapper = handle.alloc.create(SystemCursorHandle) catch {
        var owned = cursor;
        owned.close();
        return .out_of_memory;
    };
    wrapper.* = .{ .alloc = handle.alloc, .cursor = cursor };
    out_cursor.* = wrapper;
    return .ok;
}

pub fn storageSystemWriteCommit(txn_ptr: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const handle = asSystemWriteTxn(txn_ptr) orelse return .invalid_argument;
    const alloc = handle.alloc;
    handle.txn.commit() catch |err| return storageOwnerStatusFromError(err);
    alloc.destroy(handle);
    return .ok;
}

pub fn storageSystemWriteAbort(txn_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asSystemWriteTxn(txn_ptr) orelse return;
    const alloc = handle.alloc;
    handle.txn.abort();
    alloc.destroy(handle);
}

pub fn storageSystemCursorMove(
    cursor_ptr: ?*anyopaque,
    operation: kernel_owner_abi.SystemCursorSeek,
    key: kernel_owner_abi.BorrowedBytes,
    out_entry: *kernel_owner_abi.SystemEntryResult,
) callconv(.c) kernel_owner_abi.Status {
    out_entry.* = .{};
    const handle = asSystemCursor(cursor_ptr) orelse return .invalid_argument;
    const entry = switch (operation) {
        .first => handle.cursor.first(),
        .last => handle.cursor.last(),
        .next => handle.cursor.next(),
        .previous => handle.cursor.prev(),
        .at_or_after => handle.cursor.seekAtOrAfter(key.slice()),
        .at_or_before => handle.cursor.seekAtOrBefore(key.slice()),
    } catch |err| return storageOwnerStatusFromError(err);
    if (entry) |row| out_entry.* = .{
        .key = .fromSlice(row.key),
        .value = .fromSlice(row.value),
        .present = 1,
    };
    return .ok;
}

pub fn storageSystemCursorClose(cursor_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asSystemCursor(cursor_ptr) orelse return;
    const alloc = handle.alloc;
    handle.cursor.close();
    alloc.destroy(handle);
}

pub fn contextLiteBackend(context_ptr: ?*anyopaque) ?*lite_backend.Handle {
    const context = asStorageOwnerContext(context_ptr) orelse return null;
    return if (context.lite_backend) |*backend| backend else null;
}

pub fn storageContextLiteAdoptionProbe(
    context_ptr: ?*anyopaque,
    out_result: *kernel_owner_abi.LiteAdoptionProbeResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    const backend = contextLiteBackend(context_ptr) orelse return .invalid_argument;
    out_result.* = .{
        .is_embedded_artifact = @intFromBool(backend.isEmbeddedArtifact() catch |err|
            return storageOwnerStatusFromError(err)),
        .embedded_root_has_user_documents = @intFromBool(backend.embeddedRootHasUserDocuments() catch |err|
            return storageOwnerStatusFromError(err)),
    };
    return .ok;
}

pub fn storageContextLiteAdoptAndVerify(
    context_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.LiteAdoptionRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const context = asStorageOwnerContext(context_ptr) orelse return .invalid_argument;
    const backend = if (context.lite_backend) |*value| value else return .invalid_argument;
    const namespace = request.namespace.slice();
    if (namespace.len == 0) return .invalid_argument;
    const target_identity = db_mod.DocIdentityNamespace{
        .table_id = request.identity_table_id,
        .shard_id = request.identity_shard_id,
        .range_id = request.identity_range_id,
    };
    if (!target_identity.eql(antfly.lite.connection.embeddedRootIdentity()))
        return .identity_namespace_mismatch;
    // Validate before publishing the durable alias; failed adoption must not
    // transfer catalog ownership or prevent the embedded client from repair.
    var definition = @import("antfly_local_sources").storage_lite_portable_metadata.embeddedTableDefinition(context.alloc, backend.native_runtime_store.?) catch |err|
        return storageOwnerStatusFromError(err);
    defer definition.deinit(context.alloc);
    backend.adoptEmbeddedRootAsNamespace(namespace) catch |err| return storageOwnerStatusFromError(err);
    var db_opts = db_mod.OpenOptions{
        .open_mode = .writer_no_replay,
        .start_index_workers = false,
        .start_optional_runtimes = false,
        .ttl_cleanup = .{ .enabled = false },
        .identity_namespace = target_identity,
    };
    backend.configureDbOpenOptionsForNamespace(&db_opts, namespace) catch |err|
        return storageOwnerStatusFromError(err);
    var adopted_db = db_mod.DB.open(context.alloc, namespace, db_opts) catch |err|
        return storageOwnerStatusFromError(err);
    defer adopted_db.close();
    if (!adopted_db.core.identity_namespace.eql(target_identity)) return .identity_namespace_mismatch;
    return .ok;
}

pub fn storageContextLiteMarkStandalone(context_ptr: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const backend = contextLiteBackend(context_ptr) orelse return .invalid_argument;
    backend.markStandaloneArtifact() catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageContextMaintenanceStatus(
    context_ptr: ?*anyopaque,
    out_result: *kernel_owner_abi.ContextMaintenanceStatus,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    const backend = contextLiteBackend(context_ptr) orelse {
        out_result.* = .{ .engine = .fromSlice("local") };
        return .ok;
    };
    const status = backend.maintenanceSource().status();
    out_result.* = .{
        .check = @intFromBool(status.maintenance.check),
        .compact = @intFromBool(status.maintenance.compact),
        .vacuum = @intFromBool(status.maintenance.vacuum),
        .online = @intFromBool(status.maintenance.online),
        .asynchronous = @intFromBool(status.maintenance.asynchronous),
        .has_fsync = @intFromBool(status.fsync != null),
        .fsync = @intFromBool(status.fsync orelse false),
        .engine = .fromSlice(status.engine),
        .format = .fromSlice(status.format orelse ""),
    };
    return .ok;
}

pub fn storageContextMaintenanceRun(
    context_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.ContextMaintenanceRequest,
    out_result: *kernel_owner_abi.ContextMaintenanceResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const backend = contextLiteBackend(context_ptr) orelse return .invalid_argument;
    var local_cancel: antfly.storage_maintenance.CancelToken = .{};
    const cancel: *const antfly.storage_maintenance.CancelToken = if (request.cancel_token) |raw|
        @ptrCast(@alignCast(raw))
    else
        &local_cancel;
    const result = backend.maintenanceSource().run(switch (request.operation) {
        .check => .check,
        .compact => .compact,
        .vacuum => .vacuum,
    }, cancel) catch |err| return storageOwnerStatusFromError(err);
    var present_mask: u16 = 0;
    if (result.file_size != null) present_mask |= 1 << 0;
    if (result.valid_prefix_size != null) present_mask |= 1 << 1;
    if (result.reclaimable_bytes != null) present_mask |= 1 << 2;
    if (result.before_size != null) present_mask |= 1 << 3;
    if (result.after_size != null) present_mask |= 1 << 4;
    if (result.reclaimed_bytes != null) present_mask |= 1 << 5;
    if (result.live_file_count != null) present_mask |= 1 << 6;
    if (result.live_bytes != null) present_mask |= 1 << 7;
    out_result.* = .{
        .has_valid = @intFromBool(result.valid != null),
        .valid = @intFromBool(result.valid orelse false),
        .issue = .fromSlice(result.issue orelse ""),
        .file_size = result.file_size orelse 0,
        .valid_prefix_size = result.valid_prefix_size orelse 0,
        .reclaimable_bytes = result.reclaimable_bytes orelse 0,
        .before_size = result.before_size orelse 0,
        .after_size = result.after_size orelse 0,
        .reclaimed_bytes = result.reclaimed_bytes orelse 0,
        .live_file_count = result.live_file_count orelse 0,
        .live_bytes = result.live_bytes orelse 0,
        .present_mask = present_mask,
    };
    return .ok;
}

pub fn asDataApplyStore(ptr: ?*anyopaque) ?*DataApplyStoreHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asMetadataApplyStore(ptr: ?*anyopaque) ?*MetadataApplyStoreHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asMetadataPreparedSnapshot(ptr: ?*anyopaque) ?*MetadataPreparedSnapshotHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asDataApplyGroupTransition(ptr: ?*anyopaque) ?*DataApplyGroupTransitionHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn asDataApplyPreparedSnapshot(ptr: ?*anyopaque) ?*DataApplyPreparedSnapshotHandle {
    return @ptrCast(@alignCast(ptr orelse return null));
}

pub fn metadataProjectionJson(
    alloc: Allocator,
    out_json: *kernel_owner_abi.OwnedBytes,
    value: anytype,
) kernel_owner_abi.Status {
    const encoded = std.json.Stringify.valueAlloc(alloc, value, .{}) catch |err|
        return storageOwnerStatusFromError(err);
    out_json.* = .{
        .ptr = if (encoded.len == 0) null else encoded.ptr,
        .len = @intCast(encoded.len),
    };
    return .ok;
}

pub fn metadataProjectionBytes(alloc: Allocator, out: *kernel_owner_abi.OwnedBytes, value: []const u8) kernel_owner_abi.Status {
    out.* = .{};
    const bytes = alloc.dupe(u8, value) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = if (bytes.len == 0) null else bytes.ptr, .len = @intCast(bytes.len) };
    return .ok;
}

pub fn metadataProjectionStatusFromError(err: anyerror) kernel_owner_abi.Status {
    if (err == error.InvalidDerivedCatalogIndex)
        return storageOwnerStatusFromError(error.InvalidArgument);
    return storageOwnerStatusFromError(err);
}

pub fn metadataApplyStoreOpen(
    request: *const kernel_owner_abi.MetadataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return openMetadataApplyStore(request, null, out_store);
}

pub fn metadataApplyStoreOpenManaged(
    request: *const kernel_owner_abi.ManagedMetadataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_store.* = null;
    if (request.base.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.create_if_missing > 1 or request.base.system_store != null or request.base.no_sync != 0 or
        !borrowedBytesValid(request.owner) or !borrowedBytesValid(request.keyring_path)) return .invalid_argument;
    return openMetadataApplyStore(&request.base, .{
        .owner = request.owner.slice(),
        .keyring_path = request.keyring_path.slice(),
        .create_if_missing = request.create_if_missing == 1,
    }, out_store);
}

fn openMetadataApplyStore(
    request: *const kernel_owner_abi.MetadataApplyOpenRequest,
    directory_keyring: ?metadata_raft_apply.DirectoryKeyringOptions,
    out_store: *?*anyopaque,
) kernel_owner_abi.Status {
    out_store.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const root_dir = request.root_dir.slice();
    if (root_dir.len == 0 or request.require_protected_borrowed_store > 1) return .invalid_argument;
    const alloc = std.heap.c_allocator;
    const context = asStorageOwnerContext(request.context);
    if (context) |value| value.acquire();
    var context_borrowed = context != null;
    defer if (context_borrowed) context.?.release();
    const handle = alloc.create(MetadataApplyStoreHandle) catch return .out_of_memory;
    const system_store = asSystemStore(request.system_store);
    const store = metadata_raft_apply.RaftApplyStore.init(alloc, .{
        .root_dir = root_dir,
        .no_sync = request.no_sync != 0,
        .read_only = request.read_only != 0,
        .borrowed_store = if (system_store) |system| system.store else null,
        .require_protected_borrowed_store = request.require_protected_borrowed_store != 0,
        .directory_keyring = directory_keyring,
    }) catch |err| {
        alloc.destroy(handle);
        return storageOwnerStatusFromError(err);
    };
    if (system_store) |system| _ = system.refs.fetchAdd(1, .monotonic);
    handle.* = .{ .alloc = alloc, .store = store, .context = context, .system_store = system_store };
    context_borrowed = false;
    out_store.* = handle;
    return .ok;
}

pub fn metadataApplyStoreClose(store_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asMetadataApplyStore(store_ptr) orelse return;
    const alloc = handle.alloc;
    const context = handle.context;
    handle.store.deinit();
    if (handle.system_store) |system| storageSystemStoreClose(system);
    for (handle.listener_bridges.items) |bridge| alloc.destroy(bridge);
    handle.listener_bridges.deinit(alloc);
    handle.* = undefined;
    alloc.destroy(handle);
    if (context) |value| value.release();
}

pub fn metadataApplyStoreRelationPublication(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataRelationPublicationRequest,
    out_result: *kernel_owner_abi.MetadataRelationPublicationResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    if (request.operation != .step and request.expected_state.len != 0) return .invalid_argument;
    switch (request.operation) {
        .step => {
            const r = @import("antfly_local_sources").system_catalog_relation_reconciliation;
            if (request.expected_state.len != r.State.encoded_len or request.expected_state.ptr == null) return .invalid_argument;
            const state = r.State.decode(request.expected_state.slice()) catch return .invalid_argument;
            if (state.group_id != request.group_id) return .invalid_argument;
            const proof = handle.store.stepRelationPublicationProof(state, request.now_ns) catch |err| return storageOwnerStatusFromError(err);
            if (proof) |value| {
                const root = if (value.root) |generation| generation.encode() catch |err| return storageOwnerStatusFromError(err) else @as([30]u8, @splat(0));
                out_result.* = .{ .ready = 1, .has_root = @intFromBool(value.root != null), .applied_index = value.applied_index, .root = root };
            }
        },
        .cancel => handle.store.cancelRelationPublicationProof(request.group_id) catch |err| return storageOwnerStatusFromError(err),
        .close => handle.store.closeRelationPublicationProof(request.group_id),
        .expire => handle.store.expireRelationPublicationProofs(request.now_ns) catch |err| return storageOwnerStatusFromError(err),
        _ => return .invalid_argument,
    }
    return .ok;
}

pub fn metadataApplyStoreApplyBatch(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataApplyBatchRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    handle.store.snapshotBuilder().applyBatch(.{
        .group_id = request.group_id,
        .commit_index = request.commit_index,
        .entries_bytes = request.entries.slice(),
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn metadataApplyStoreEnrollQuePaxaGroup(store_ptr: ?*anyopaque, request: *const kernel_owner_abi.MetadataApplyGroupRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    handle.store.enrollQuePaxaGroup(request.group_id) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn metadataApplyStoreApplyQuePaxaEntry(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataApplyBatchRequest,
    prior: *const [32]u8,
    next: *const [32]u8,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    handle.store.applyQuePaxaEntry(request.group_id, request.commit_index, request.entries.slice(), prior.*, next.*) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn metadataApplyStoreBuildSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataApplyGroupRequest,
    out_snapshot: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_snapshot.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const snapshot = handle.store.snapshotBuilder().buildSnapshot(handle.alloc, request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    out_snapshot.* = .{ .ptr = if (snapshot.len == 0) null else snapshot.ptr, .len = @intCast(snapshot.len) };
    return .ok;
}

pub fn metadataApplyStoreInstallQuePaxaSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataApplySnapshotRequest,
    prior: ?*const [32]u8,
    next: *const [32]u8,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    handle.store.installQuePaxaSnapshot(handle.alloc, request.group_id, request.commit_index, request.snapshot.slice(), if (prior) |p| p.* else null, next.*) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn metadataApplyStoreInstallSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataApplySnapshotRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const installed = handle.store.snapshotBuilder().installSnapshot(
        handle.alloc,
        request.group_id,
        request.commit_index,
        request.snapshot.slice(),
    ) catch |err| return storageOwnerStatusFromError(err);
    return if (installed) .ok else .internal;
}

pub fn metadataApplyStorePrepareSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_prepared.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const source = handle.store.snapshotBuilder().prepareSnapshot(request.group_id, request.applied_index) catch |err|
        return storageOwnerStatusFromError(err);
    const value = source orelse return .ok;
    const prepared = handle.alloc.create(MetadataPreparedSnapshotHandle) catch {
        value.deinit();
        return .out_of_memory;
    };
    prepared.* = .{ .source = value };
    out_prepared.* = prepared;
    return .ok;
}

pub fn metadataApplyPreparedSnapshotMaterialize(
    prepared_ptr: ?*anyopaque,
    out_snapshot: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_snapshot.* = .{};
    const prepared = asMetadataPreparedSnapshot(prepared_ptr) orelse return .invalid_argument;
    const alloc = std.heap.c_allocator;
    var materialized = prepared.source.materialize(alloc) catch |err| return storageOwnerStatusFromError(err);
    switch (materialized) {
        .bytes => |bytes| {
            out_snapshot.* = .{ .ptr = if (bytes.len == 0) null else bytes.ptr, .len = @intCast(bytes.len) };
            materialized = undefined;
        },
        .artifact => |artifact| {
            const bytes = artifact.readAll(alloc) catch |err| {
                materialized.deinit(alloc);
                return storageOwnerStatusFromError(err);
            };
            materialized.deinit(alloc);
            out_snapshot.* = .{ .ptr = if (bytes.len == 0) null else bytes.ptr, .len = @intCast(bytes.len) };
        },
    }
    return .ok;
}

pub fn metadataApplyPreparedSnapshotCancel(prepared_ptr: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const prepared = asMetadataPreparedSnapshot(prepared_ptr) orelse return .invalid_argument;
    prepared.source.cancel();
    return .ok;
}

pub fn metadataApplyPreparedSnapshotDestroy(prepared_ptr: ?*anyopaque) callconv(.c) void {
    const prepared = asMetadataPreparedSnapshot(prepared_ptr) orelse return;
    prepared.source.deinit();
    std.heap.c_allocator.destroy(prepared);
}

pub fn metadataApplyStoreAddListeners(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataListenerRequest,
    out_registration_id: *u64,
) callconv(.c) kernel_owner_abi.Status {
    out_registration_id.* = 0;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.projection_fn == null and request.committed_key_fn == null) return .invalid_argument;
    if (request.has_commit_barrier_kind > 1) return .invalid_argument;
    const has_commit_barrier = request.has_commit_barrier_kind != 0;
    if ((request.before_projection_commit_fn != null) != has_commit_barrier or
        (request.after_projection_commit_fn != null) != has_commit_barrier or
        (has_commit_barrier and request.projection_fn == null)) return .invalid_argument;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const io = handle.store.io_impl.io();
    handle.listener_mutex.lockUncancelable(io);
    defer handle.listener_mutex.unlock(io);
    handle.listener_bridges.ensureUnusedCapacity(handle.alloc, 1) catch return .out_of_memory;
    const bridge = handle.alloc.create(MetadataListenerBridge) catch return .out_of_memory;
    errdefer handle.alloc.destroy(bridge);
    bridge.* = .{ .request = request.* };
    const projection = metadata_raft_apply.ProjectionListener{
        .ptr = bridge,
        .vtable = if (has_commit_barrier)
            &MetadataListenerBridge.projection_barrier_vtable
        else
            &MetadataListenerBridge.projection_vtable,
        .commit_barrier_kind = if (has_commit_barrier)
            MetadataListenerBridge.projectionKindFromAbi(request.commit_barrier_kind)
        else
            null,
    };
    const committed = metadata_raft_apply.CommittedKeyListener{
        .ptr = bridge,
        .vtable = &MetadataListenerBridge.committed_key_vtable,
    };
    const registration = handle.store.addLifecycleListeners(projection, committed) catch |err|
        return storageOwnerStatusFromError(err);
    bridge.registration_id = registration.id;
    out_registration_id.* = registration.id;
    handle.listener_bridges.appendAssumeCapacity(bridge);
    return .ok;
}

pub fn metadataApplyStoreRemoveListeners(store_ptr: ?*anyopaque, registration_id: u64) callconv(.c) u8 {
    const handle = asMetadataApplyStore(store_ptr) orelse return 0;
    const io = handle.store.io_impl.io();
    handle.listener_mutex.lockUncancelable(io);
    defer handle.listener_mutex.unlock(io);
    for (handle.listener_bridges.items, 0..) |bridge, index| {
        if (bridge.registration_id != registration_id) continue;
        if (!handle.store.removeLifecycleListeners(.{ .id = registration_id })) return 0;
        // Physical detach drains dispatch before either side releases context.
        _ = handle.listener_bridges.orderedRemove(index);
        handle.alloc.destroy(bridge);
        return 1;
    }
    return 0;
}

pub fn metadataApplyStoreCopyHotStandbyCheckpoint(store_ptr: ?*anyopaque, donor_ptr: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const target = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const donor = asMetadataApplyStore(donor_ptr) orelse return .invalid_argument;
    if (target == donor) return .invalid_argument;
    target.store.copyHotStandbyCheckpoint(target.store.io_impl.io(), &donor.store) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn metadataApplyStoreBindHotStandby(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataHABindRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const port: ?antfly.capi_dependencies.storage_metadata_hot_standby_port.Port = if (request.port) |ptr| @as(*const antfly.capi_dependencies.storage_metadata_hot_standby_port.Port, @ptrCast(@alignCast(ptr))).* else null;
    handle.store.bindHotStandbyPort(port) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn metadataApplyStoreProjection(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.MetadataProjectionRequest,
    out_json: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_json.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const alloc = handle.alloc;
    return switch (request.kind) {
        .fk_initial_create_preflight => blk: {
            if (request.key.len == 0 or request.key.len > 2 * 1024 * 1024) break :blk .invalid_argument;
            const result: antfly.capi_dependencies.metadata_storage_raft_apply_contract.InitialFkPreflight = result: {
                const expected = handle.store.preflightFkInitialCreateCommand(request.group_id, request.key.slice()) catch |err| break :result switch (err) {
                    error.GenerationPublicationChanged => .generation_changed,
                    error.CatalogAlreadyExists => .catalog_exists,
                    error.TableTransitionActive => .table_transition_active,
                    else => break :blk storageOwnerStatusFromError(err),
                };
                break :result .{ .ready = expected.digest };
            };
            break :blk metadataProjectionJson(alloc, out_json, result);
        },
        .poll_ha_outbox => blk: {
            handle.store.pollHotStandbyOutbox() catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .flush_ha_outbox => blk: {
            handle.store.flushHotStandbyOutbox() catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .apply_ha_record => blk: {
            if (request.key.len > 2 * 1024 * 1024) break :blk .invalid_argument;
            const record = antfly.capi_dependencies.storage_hot_standby_replication_record.decode(request.key.slice()) catch |err| break :blk storageOwnerStatusFromError(err);
            handle.store.applyHotStandbyRecord(record) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .export_ha_checkpoint, .import_ha_checkpoint => blk: {
            const path = request.key.slice();
            if (path.len == 0 or path.len > 4096 or std.mem.indexOfScalar(u8, path, 0) != null) break :blk .invalid_argument;
            const io = handle.store.io_impl.io();
            if (request.kind == .export_ha_checkpoint) {
                const value = handle.store.exportHotStandbyCheckpoint(io, path) catch |err| break :blk storageOwnerStatusFromError(err);
                break :blk metadataProjectionJson(alloc, out_json, value);
            }
            handle.store.importHotStandbyCheckpoint(io, path, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .migrate_standalone_restore_jobs => blk: {
            if (request.key.len > 64 * 1024 * 1024) break :blk .invalid_argument;
            var rows = record_reader.parseFromSlice([]const metadata_raft_apply.RaftApplyStore.RestoreJobRow, alloc, request.key.slice(), .{}) catch |err| break :blk storageOwnerStatusFromError(err);
            defer rows.deinit();
            handle.store.migrateStandaloneRestoreJobs(rows.value) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .job_owner_count => blk: {
            const count = handle.store.getJobOwnerCount(alloc, request.group_id, request.key.slice()) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, count);
        },
        .job_state => blk: {
            const value = handle.store.getJobState(alloc, request.group_id, request.key.slice()) catch |err| break :blk storageOwnerStatusFromError(err);
            defer if (value) |bytes| alloc.free(bytes);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .job_state_scan => blk: {
            if (request.arg1 > 1) break :blk .invalid_argument;
            const value = handle.store.scanJobState(alloc, request.group_id, if (request.arg1 == 0) null else request.key.slice()) catch |err| break :blk storageOwnerStatusFromError(err);
            defer alloc.free(value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .backup_cohort => blk: {
            const value = handle.store.getBackupCohort(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            defer if (value) |bytes| alloc.free(bytes);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .lake_index_lifecycle => blk: {
            const value = handle.store.getLakeIndexLifecycle(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            defer alloc.free(value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .lake_source_owner => blk: {
            const value = handle.store.getLakeSourceOwner(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            defer alloc.free(value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .lake_index_lifecycle_work => blk: {
            const value = handle.store.lakeIndexLifecycleWork(alloc, request.group_id, if (request.arg1 != 0) request.arg0 else null) catch |err| break :blk storageOwnerStatusFromError(err);
            defer alloc.free(value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .backup_cohort_progress => blk: {
            const value = handle.store.getBackupCohortProgress(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            defer if (value) |bytes| alloc.free(bytes);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .backup_cohorts => blk: {
            if (request.arg1 > 1) break :blk .invalid_argument;
            const value = handle.store.listBackupCohorts(alloc, request.group_id, if (request.arg1 == 0) null else request.key.slice(), std.math.cast(usize, request.arg0) orelse break :blk .invalid_argument) catch |err| break :blk storageOwnerStatusFromError(err);
            defer antfly.capi_dependencies.storage_docstore.DocStore.freeResults(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .provisioning_catalog => blk: {
            if (request.arg0 == 2) {
                var catalog = handle.store.captureReconciliationCatalog(alloc, request.group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                defer catalog.deinit(alloc);
                break :blk metadataProjectionJson(alloc, out_json, catalog);
            }
            if (request.arg0 > 1) break :blk .invalid_argument;
            var value = handle.store.captureProvisioningCatalogWithScope(alloc, request.group_id, if (request.arg0 == 0) .all else .private) catch |err| break :blk storageOwnerStatusFromError(err);
            defer value.deinit(alloc);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .fk_initial_group_reservation => blk: {
            const value = handle.store.initialGroupReservation(request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .relational_topology_protocol_activation_version => blk: {
            const value = handle.store.getRelationalTopologyProtocolActivationVersion(request.group_id) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .resolve_table_create_identity => blk: {
            const value = handle.store.resolveTableCreateIdentity(request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .standalone_catalog => blk: {
            const value = (if (request.arg0 == 1) handle.store.loadStandaloneCatalogSnapshot(alloc) else handle.store.loadStandaloneCatalog(alloc)) catch |err| break :blk storageOwnerStatusFromError(err);
            defer if (value) |bytes| alloc.free(bytes);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .standalone_revision => blk: {
            const value = handle.store.standaloneRevision() catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .restore_staging_job => blk: {
            if (request.key.len != 16) break :blk .invalid_argument;
            var value = (handle.store.loadRestoreStaging(alloc, request.group_id, request.key.slice()[0..16].*) catch |err| break :blk storageOwnerStatusFromError(err)) orelse break :blk metadataProjectionJson(alloc, out_json, @as(?u8, null));
            defer value.deinit();
            break :blk metadataProjectionJson(alloc, out_json, value.value);
        },
        .restore_staging_owner_job => blk: {
            var value = (handle.store.loadRestoreStagingForOwner(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err)) orelse break :blk metadataProjectionJson(alloc, out_json, @as(?u8, null));
            defer value.deinit();
            break :blk metadataProjectionJson(alloc, out_json, value.value);
        },
        .restore_staging_authority_allowed => blk: {
            if (request.key.len != 16) break :blk .invalid_argument;
            const owner_group: ?u64 = if (request.arg1 == 0) null else request.arg1;
            const value = handle.store.restoreStagingAuthorityAllowed(alloc, request.group_id, request.key.slice()[0..16].*, request.arg0, owner_group) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .restore_staging_progress, .restore_staging_receipt => blk: {
            if (request.key.len != 16) break :blk .invalid_argument;
            const id = request.key.slice()[0..16].*;
            if (request.kind == .restore_staging_progress) {
                const value = handle.store.loadRestoreStagingProgress(alloc, request.group_id, id) catch |err| break :blk storageOwnerStatusFromError(err);
                break :blk metadataProjectionJson(alloc, out_json, value);
            }
            const staging = antfly.capi_dependencies.metadata_restore_staging;
            const flag = staging.receipt_identity_projection_flag;
            const state = std.enums.fromInt(staging.State, request.arg0 & ~flag) orelse break :blk .invalid_argument;
            const value = (if (request.arg0 & flag != 0)
                handle.store.loadRestoreStagingReceiptIdentity(alloc, request.group_id, id, state, request.arg1)
            else
                handle.store.loadRestoreStagingReceipt(alloc, request.group_id, id, state, request.arg1)) catch |err| break :blk storageOwnerStatusFromError(err);
            defer if (value) |bytes| alloc.free(bytes);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .standalone_command => blk: {
            const physical = antfly.capi_dependencies.metadata_storage_apply_store;
            if (request.key.len > 32 * 1024 * 1024) break :blk .invalid_argument;
            var command = (physical.decodeTransitionCommand(alloc, request.key.slice()) catch |err| break :blk storageOwnerStatusFromError(err)) orelse break :blk .invalid_argument;
            defer command.deinit(alloc);
            handle.store.applyStandaloneCommand(request.group_id, command) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .replace_standalone_catalog => blk: {
            if (request.key.len > 64 * 1024 * 1024) break :blk .invalid_argument;
            const Input = antfly.capi_dependencies.metadata_storage_raft_apply_contract.StandaloneCatalogUpdate;
            var input = record_reader.parseFromSlice(Input, alloc, request.key.slice(), .{}) catch |err| break :blk storageOwnerStatusFromError(err);
            defer input.deinit();
            handle.store.updateStandaloneCatalog(request.group_id, request.arg0, input.value) catch |err| {
                std.log.warn("standalone catalog update failed bytes={} err={s}", .{ request.key.len, @errorName(err) });
                break :blk storageOwnerStatusFromError(err);
            };
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .schema_validation_preflight => blk: {
            if (request.key.len == 0 or request.key.len > 64 * 1024 * 1024) break :blk .invalid_argument;
            const bytes = handle.store.schemaValidationPreflightJson(alloc, request.group_id, request.key.slice()) catch |err| break :blk storageOwnerStatusFromError(err);
            defer alloc.free(bytes);
            break :blk metadataProjectionBytes(alloc, out_json, bytes);
        },
        .system_catalog => blk: {
            const contract = metadata_raft_apply.apply_contract;
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const input_request = record_reader.parseFromSliceLeaky(contract.CatalogProjectionRequest, a, request.key.slice(), .{}) catch |err| break :blk storageOwnerStatusFromError(err);
            const group_id = request.group_id;
            switch (input_request) {
                .job_state_get => |key| {
                    const value = handle.store.getJobState(alloc, group_id, key) catch |err| break :blk storageOwnerStatusFromError(err);
                    out_json.* = if (value) |bytes| .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) } else .{};
                    break :blk .ok;
                },
                .job_state_scan => |after| {
                    const bytes = handle.store.scanJobState(alloc, group_id, after) catch |err| break :blk storageOwnerStatusFromError(err);
                    out_json.* = .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) };
                    break :blk .ok;
                },
                .job_owner_count => |owner| {
                    const value = handle.store.getJobOwnerCount(a, group_id, owner) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .schema_reader_floor => {
                    const value = handle.store.getSchemaReaderFloor(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .standalone_revision_state => {
                    const value = handle.store.standaloneRevisionState() catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .read_store => |input| {
                    const value = handle.store.readStore(a, group_id, input.store_id, input.reports) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .read_store_group_facts => |input| {
                    const value = handle.store.readStoreGroupFacts(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .read_store_report_targets => |input| {
                    const value = handle.store.readStoreReportTargetsWithRuntime(a, group_id, .{ .sequence = 1, .report = .{ .store_id = input.store_id }, .base = if (input.full) null else .{ .reporter_incarnation = 0, .sequence = 0, .digest = @splat(0) }, .removed_groups = input.group_ids }, input.include_runtime) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_graph_authority => |input| {
                    const value = handle.store.graphAuthority(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_policy_definition => |input| {
                    const value = handle.store.policyDefinitionRead(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_read => |input| {
                    const value = handle.store.systemCatalogRead(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_export => {
                    const value = handle.store.exportSystemCatalog(a, group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_checkpoint => |path| {
                    if (path.len == 0 or path.len > 4096 or std.mem.indexOfScalar(u8, path, 0) != null) break :blk .invalid_argument;
                    const value = handle.store.captureHotStandbyCatalogCheckpoint(a, handle.store.io_impl.io(), group_id, path) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .protected_catalog_checkpoint => |target| {
                    if (!target.valid()) break :blk .invalid_argument;
                    const value = handle.store.captureProtectedHotStandbyCatalogCheckpoint(a, handle.store.io_impl.io(), group_id, target.path, target.generation, target.keyring_path) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .export_protected_ha_checkpoint => |target| {
                    if (!target.valid()) break :blk .invalid_argument;
                    const value = handle.store.exportProtectedHotStandbyCheckpoint(handle.store.io_impl.io(), target.path, target.generation, target.keyring_path) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_checkpoint_projection => |checkpoint| {
                    const value = handle.store.projectHotStandbyCheckpointCatalog(a, group_id, checkpoint) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_export_standalone_portable => {
                    if (group_id != @import("antfly_local_sources").common_group_ids.main_metadata_group_id) break :blk .invalid_argument;
                    const value = handle.store.exportStandalonePortableCatalog(a) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_population_lineage => |input| {
                    const value = handle.store.sqlPopulationLineage(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_snapshot_cohort => |cohort_request| {
                    const value = handle.store.sqlSnapshotCohort(a, group_id, cohort_request) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_list_tables => |input| {
                    const value = handle.store.listSystemCatalogTables(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_list_published_tables => |input| {
                    const value = handle.store.listPublishedSystemCatalogTables(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .privacy_due_table => |now| {
                    const value = handle.store.nextPrivacyTable(a, group_id, now) catch |err| break :blk metadataProjectionStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .table_by_name => |name| {
                    const value = handle.store.tableByName(a, group_id, name) catch |err| break :blk metadataProjectionStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_meta => {
                    const value = handle.store.systemCatalogMeta(a, group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_admission => |input| {
                    const value = handle.store.systemCatalogAdmission(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_admission_bound => |input| {
                    const value = handle.store.systemCatalogAdmissionWithBinding(a, group_id, input.mutation, input.binding_guard) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_column_sequence_handoffs => |input| {
                    const value = handle.store.prepareColumnSequenceHandoffs(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_bind_column_sequences => |input| {
                    const value = handle.store.bindTableColumnSequences(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_collation_snapshot => |input| {
                    const value = handle.store.sqlCollationSnapshot(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_selinux_authority => {
                    const value = handle.store.sqlSelinuxAuthority(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_security_label_prepare => |input| {
                    const value = handle.store.prepareSqlSecurityLabel(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.NoSecurityLabelProviders, error.SecurityLabelProviderNotLoaded, error.SecurityLabelProviderRequired, error.InvalidSecurityLabel, error.InvalidSecurityLabelProvider, error.SecurityLabelTooLarge => error.SqlInvalidParameterValue,
                        error.InvalidSecurityLabelRecord => error.InvalidCatalogMutation,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_prepare => |input| {
                    const value = handle.store.prepareSystemCatalogResult(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_admission_head => {
                    const value = handle.store.sqlSequenceAdmissionHead(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_index_annotations => |input| {
                    const bytes = handle.store.getSqlIndexAnnotations(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, bytes);
                },
                .trigger_policy_schema => |input| {
                    if (input.before.table_id != input.after.table_id or !std.mem.eql(u8, input.before.name, input.after.name)) break :blk storageOwnerStatusFromError(error.InvalidCatalogMutation);
                    var after = input.after;
                    const pair = handle.store.prepareTriggerPolicySchema(a, group_id, input.before, &after) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, @import("../metadata/storage/raft_apply_contract.zig").TriggerPolicySchemaPreparation{ .after = after, .policy_pair = pair });
                },
                .relation_replacement_check => |input| {
                    handle.store.validateRelationReplacement(group_id, input.guard, input.expected, input.replacement) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .sql_object_annotation => |input| {
                    const bytes = handle.store.getSqlObjectAnnotation(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, bytes);
                },
                .sql_column_identities => |guard| {
                    var state = handle.store.getSqlColumnIdentities(a, group_id, guard) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer state.deinit();
                    const bytes = state.value.encode(a) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, bytes);
                },
                .sql_type_bindings => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlTypeBindings(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_prepared_prepare => |input| {
                    const value = handle.store.prepareSqlPreparedTransaction(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_lock_outcome => |input| {
                    const value = handle.store.sqlLockOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_lock_read => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .setting_admin = true, .schema_validation_authority = input.database_work != null or input.abandoned_private != null, .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlLockRead(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.InvalidLockRecord => error.InvalidCatalogRecord,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_prepared_outcome => |input| {
                    const value = handle.store.sqlPreparedOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_prepared_read => |input| {
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .setting_admin = true, .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlPreparedRead(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_authorization_read => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlAuthorizationRead(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_authorization_outcome => |input| {
                    const value = handle.store.sqlAuthorizationOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_type_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlTypeSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_type_outcome => |input| {
                    const value = handle.store.sqlTypeOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_cast_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlCastSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_cast_outcome => |input| {
                    const value = handle.store.sqlCastOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_native_index_prepare => |input| {
                    const value = handle.store.sqlNativeIndexPrepare(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_catalog_outcome => |input| {
                    const value = handle.store.sqlCatalogOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_native_index_outcome => |input| {
                    const value = handle.store.sqlNativeIndexOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_publication_capture_work => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .setting_admin = true, .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlPublicationCaptureWork(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_graph_preparation_read => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .setting_admin = true, .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlGraphPreparationRead(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_graph_preparation_outcome => |input| {
                    const value = handle.store.sqlGraphPreparationOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_trigger_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlTriggerSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_extension_registration_preflight => |input| {
                    handle.store.prepareExtensionPackageRegistration(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .sql_extension_default_preflight => |input| {
                    const value = handle.store.prepareSqlExtensionDefault(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_extension_control => |name| {
                    const value = handle.store.getSqlExtensionControl(a, group_id, name) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer if (value) |control| {
                        var owned = control;
                        owned.deinitOwned(a);
                    };
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_extension_controls => {
                    const value = handle.store.listSqlExtensionControls(a, group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer handle.store.freeSqlExtensionControls(a, value);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_extension_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlExtensionSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_extension_outcome => |input| {
                    const value = handle.store.sqlExtensionOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_routine_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlRoutineSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_routine_outcome => |input| {
                    const value = handle.store.sqlRoutineOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
                    const value = handle.store.sqlSequenceSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_retirement_snapshot => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    // Only the trusted metadata host can select this private
                    // projection after authorizing both retirement grants.
                    // A distinct tag makes older kernels reject it explicitly.
                    if (!input.prepare_retirement) break :blk storageOwnerStatusFromError(error.InvalidCatalogMutation);
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
                        .setting_admin = true,
                        .schema_validation_authority = true,
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.sqlSequenceSnapshot(a, group_id, input, context) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_preflight => |input| {
                    const value = handle.store.sqlSequencePreflight(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_counter_preflight => |input| {
                    const value = handle.store.sqlSequenceCounterPreflight(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_counter_outcome => |input| {
                    const value = handle.store.sqlSequenceCounterOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_sequence_outcome => |input| {
                    const value = handle.store.sqlSequenceOutcome(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(switch (err) {
                        error.SequenceAdmissionExpired, error.SequenceAdmissionConflict => error.MetadataMutationOutcomeUnknown,
                        else => err,
                    });
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_resolve_table => |input| {
                    const value = handle.store.resolveSystemCatalogTable(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_resolve_identity => |input| {
                    const value = handle.store.resolveSystemCatalogIdentity(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_resolve_many, .catalog_storage_policy_status => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    // Only the trusted host may select this private projection.
                    // The ordinary resolver payload cannot grant itself policy
                    // access, and the private opcode accepts no other read.
                    const policy_status = input_request == .catalog_storage_policy_status;
                    if (input.include_storage_policy_status != policy_status) break :blk .invalid_argument;
                    input.validateStoragePolicyRequest() catch break :blk .invalid_argument;
                    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
                        .row_policy_install_authority = policy_status,
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.resolveSystemCatalogIdentitiesWithCapture(a, group_id, input, context, .{
                        .ctx = request.captured_ctx,
                        .notify = request.captured_fn,
                    }) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_write_validation => |name| {
                    const value = handle.store.tableWriteValidation(a, group_id, name) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_write_validation_revision => {
                    const value = handle.store.writeValidationRevision(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_query_definition => |input| {
                    const value = handle.store.queryTableDefinition(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relation_source_tracking => {
                    const value = handle.store.relationSourceTrackingActive(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relation_reconciliation_work => {
                    const value = handle.store.relationReconciliationWork(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .topology_activation => {
                    const value = handle.store.topologyActivation(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .report_baseline_fragment_admission => |input| {
                    const value = handle.store.admitBaselineFragment(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .report_baseline_progress => |input| {
                    const value = handle.store.reportBaselineProgressForKey(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .decision_admission => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.decisionAdmission(a, group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .statement_protocol => {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.statementProtocol(group_id, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .statement_base => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    if (input.ids.len == 0 or input.ids.len > 4096) break :blk .invalid_argument;
                    const ranges = a.alloc(@import("../metadata/storage/statement_activation.zig").Base.Range, input.ids.len) catch |err| break :blk storageOwnerStatusFromError(err);
                    const value = handle.store.statementBase(group_id, input.incarnation, input.table, input.ids, ranges, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .statement_split_basis, .statement_split_parents, .statement_split_base, .statement_fresh_page, .statement_activation_matches, .statement_page_matches, .statement_preparation_for_install, .statement_preparation_matches, .statement_signer_pin, .statement_owner_proof, .statement_split_page, .statement_split_freeze, .statement_split_decision, .statement_split_delivery, .statement_split_matches, .statement_split_published => {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    switch (input_request) {
                        .statement_fresh_page => |start| {
                            var after = start;
                            const table = handle.store.nextFreshStatement(group_id, &after, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, .{ .after = after, .table = table });
                        },
                        .statement_split_page => |start| {
                            var after = start;
                            const table = handle.store.nextDecidedStatementSplit(group_id, &after, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, contract.PendingStatementPage{ .after = after, .table = table });
                        },
                        .statement_split_basis => |table| {
                            const basis = handle.store.statementSplitBasis(group_id, table, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, basis);
                        },
                        .statement_split_parents => |input| {
                            const value = handle.store.statementSplitParents(a, group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, value);
                        },
                        .statement_split_base => |input| {
                            if (input.ids.len == 0 or input.ids.len > 4096) break :blk .invalid_argument;
                            const ranges = a.alloc(@import("../metadata/storage/statement_activation.zig").Base.Range, input.ids.len) catch |err| break :blk storageOwnerStatusFromError(err);
                            const value = handle.store.statementSplitBase(group_id, input.table, input.ids, ranges, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, value);
                        },
                        .statement_split_freeze => |table| {
                            const value = handle.store.pendingStatementFreeze(a, group_id, table, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionBytes(alloc, out_json, value orelse break :blk .ok);
                        },
                        .statement_split_decision => |table| {
                            const value = handle.store.decidedStatementSplit(a, group_id, table, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionBytes(alloc, out_json, value orelse break :blk .ok);
                        },
                        .statement_split_delivery => |input| {
                            const value = handle.store.statementSplitDelivery(a, group_id, input.table, input.receiver, input.expected, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            const bytes = value.encodeProjection(alloc) catch |err| break :blk storageOwnerStatusFromError(err);
                            out_json.* = .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) };
                            break :blk .ok;
                        },
                        .statement_split_matches => |input| {
                            const matches = handle.store.statementSplitMatches(group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, matches);
                        },
                        .statement_split_published => |input| {
                            const published = handle.store.statementSplitPublished(group_id, input.table, input.decision, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, published);
                        },
                        .statement_signer_pin => |input| {
                            const pin = handle.store.statementSignerPin(group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, pin);
                        },
                        .statement_owner_proof => |input| {
                            // Resolve enrollment, current placement and the signer together
                            // in the storage owner's metadata read transaction.
                            const Status = @import("../metadata/storage/raft_apply_contract.zig").StatementOwnerStatus;
                            handle.store.verifyStatementOwner(group_id, input.table, input.shard, input.challenge, input.proof.*, budget) catch |err| switch (err) {
                                error.InvalidTimelineOwner => break :blk metadataProjectionJson(alloc, out_json, Status.invalid),
                                error.StatementStoreRootEnrollmentRequired => break :blk metadataProjectionJson(alloc, out_json, Status.enrollment_required),
                                else => break :blk storageOwnerStatusFromError(err),
                            };
                            break :blk metadataProjectionJson(alloc, out_json, Status.verified);
                        },
                        .statement_preparation_for_install => |selection| {
                            const bytes = handle.store.getStatementPreparationForInstall(a, group_id, selection, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionBytes(alloc, out_json, bytes orelse "");
                        },
                        .statement_preparation_matches => |check| {
                            const matches = handle.store.statementPreparationMatches(group_id, check, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, matches);
                        },
                        .statement_page_matches => |probe| {
                            const matches = handle.store.statementPageMatchesProbe(group_id, probe, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, matches);
                        },
                        .statement_activation_matches => |input| {
                            const matches = handle.store.statementActivationMatches(group_id, input.table, input.receipt, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                            break :blk metadataProjectionJson(alloc, out_json, matches);
                        },
                        else => unreachable,
                    }
                },
                .statement_preparation => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.getStatementPreparationWithBudget(a, group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .owner_readiness => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.ownerReadiness(a, group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .owner_readiness_transitions => |input| {
                    if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
                    const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                        .cancellation = ownerQueryCancellation(&request.control),
                    };
                    const value = handle.store.ownerReadinessTransitions(a, group_id, input, budget) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .planning_tables => {
                    const value = handle.store.listPlanningTables(a, group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .read_control_stores => |groups| {
                    const value = handle.store.readControlStores(a, group_id, groups) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .report_cursor => |input| {
                    const value = handle.store.reportCursor(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .catalog_snapshot => {
                    var value = handle.store.systemCatalogSnapshot(a, group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer value.deinit();
                    break :blk metadataProjectionJson(alloc, out_json, .{ .meta = value.meta, .value = value.value });
                },
                .sql_setting_mutation_cut => |database| {
                    var value = handle.store.sqlSettingMutationCut(a, group_id, database) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer value.deinit();
                    break :blk metadataProjectionJson(alloc, out_json, .{ .meta = value.meta, .records = value.records, .database_exists = value.database_exists, .database_id = value.database_id });
                },
                .sql_setting_snapshot => |input| {
                    const value = handle.store.sqlSettingSnapshotJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_policy_snapshot => |input| {
                    const value = handle.store.sqlPolicySnapshotJson(a, group_id, input.table_id, input.principal, input.database, input.roles) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_policy_install_snapshot => |input| {
                    const value = handle.store.sqlPolicyInstallSnapshotJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_policy_publication_status => |input| {
                    const value = handle.store.sqlPolicyPublicationStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_policy_publication_work => |input| {
                    const value = handle.store.sqlPolicyPublicationWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_policy_begin_command => |input| {
                    const value = handle.store.sqlPolicyBeginCommandJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_policy_definition_command => |input| {
                    const value = handle.store.sqlPolicyDefinitionCommandJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .has_index_aliases => {
                    const value = handle.store.hasIndexAliases(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .has_index_alias_lifecycle_state => {
                    const value = handle.store.hasIndexAliasLifecycleState(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .validate_table_index_mutation => |input| {
                    const Validation = @import("../metadata/storage/raft_apply_contract.zig").TableIndexMutationValidation;
                    const result: Validation = result: {
                        handle.store.validateTableIndexMutation(group_id, input.before, input.after) catch |err| {
                            break :result Validation.fromError(err) orelse break :blk storageOwnerStatusFromError(err);
                        };
                        break :result .valid;
                    };
                    break :blk metadataProjectionJson(alloc, out_json, result);
                },
                .policy_create_has_capacity => {
                    const available = handle.store.policyCreateHasCapacity(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, available);
                },
                .native_restore_manifest_required => {
                    const required = handle.store.nativeRestoreManifestRequired(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, required);
                },
                .require_policy_index_mutation_allowed => |input| {
                    handle.store.requirePolicyIndexMutationAllowed(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .require_policy_topology_mutation_allowed => |input| {
                    handle.store.requirePolicyTopologyMutationAllowed(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .sql_completion_reference_preflight => |bytes| {
                    handle.store.preflightSqlCompletionReference(group_id, bytes) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .sql_completion_reference => |reference| {
                    const value = handle.store.sqlCompletionReferenceJson(a, group_id, reference) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_publication_completion => |input| {
                    const value = handle.store.fkPublicationCompletionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_generation_publication_status => |input| {
                    const value = handle.store.fkGenerationPublicationStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_generation_publication_work => |input| {
                    const value = handle.store.fkGenerationPublicationWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_generation_publication_decision => |input| {
                    const value = handle.store.fkGenerationPublicationDecisionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .changefeed_control => |input| {
                    const value = handle.store.getChangefeedControl(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .changefeed_authority => {
                    const value = handle.store.getChangefeedAuthority(a, group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .changefeed_maintenance => |input| {
                    const value = handle.store.scanChangefeedMaintenance(a, group_id, input.now, input.after) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .changefeed_pressure => |input| {
                    const value = handle.store.scanChangefeedCandidates(a, group_id, input.now, input.after, true) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .source_control => |input| {
                    const value = handle.store.getSourceControl(a, group_id, input.table_id, input.source_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .source_checkpoint_actors => |input| {
                    const page = handle.store.sourceCheckpointActorsFiltered(group_id, input.owner_group, input.after, input.unprepared) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, page.items());
                },
                .legacy_source_intake => |input| {
                    const value = handle.store.legacyReplicationSourceIntakeAllowed(a, group_id, input.table_id, input.ordinal, input.definition) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_source_recovery_scope => |input| {
                    const value = handle.store.nativeSourceRecoveryScope(a, group_id, input.table_id, input.ordinal, input.definition) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .capture_source_scope => |input| {
                    if (input.metadata_group_id != group_id) break :blk storageOwnerStatusFromError(error.InvalidSourceControl);
                    var value = handle.store.captureSourceScope(a, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer value.deinit(a);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .pg_publication => |input| {
                    var value = handle.store.getPgPublication(a, group_id, input.database, input.name) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer if (value) |*parsed| parsed.deinit();
                    const encoded = if (value) |parsed|
                        std.json.Stringify.valueAlloc(a, parsed.value, .{}) catch |err| break :blk storageOwnerStatusFromError(err)
                    else
                        null;
                    break :blk metadataProjectionJson(alloc, out_json, encoded);
                },
                .fk_generation_publication_source_decision => |input| {
                    const value = handle.store.fkGenerationPublicationSourceDecisionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_owner_decision => |input| {
                    const value = handle.store.relationalIndexOwnerDecisionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .schema_validation_publication_projection => |input| {
                    const value = handle.store.schemaValidationPublicationProjectionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .schema_validation_work => |input| {
                    const value = handle.store.schemaValidationWork(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .schema_validation_status => |input| {
                    const value = handle.store.schemaValidationStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .schema_validation_prepare => |input| {
                    const value = handle.store.schemaValidationPrepareCut(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .schema_validation_discover => |input| {
                    const value = handle.store.schemaValidationDiscover(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .schema_validation_owner_read => |input| {
                    input.validate() catch |err| break :blk storageOwnerStatusFromError(err);
                    const value = handle.store.schemaValidationOwnerRead(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    // Unlike older catalog projections, this operation is
                    // explicitly raw. ASVI cannot pass through JSON strings
                    // or numeric byte arrays at the isolated-owner boundary.
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .schema_validation_receipt_read => |input| {
                    const value = handle.store.schemaValidationReceiptJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .relational_index_status => |input| {
                    const value = handle.store.relationalIndexStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_prepare => |input| {
                    const value = handle.store.relationalIndexPrepareCutJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_placement_decoder => |input| {
                    const value = handle.store.relationalIndexPlacementDecoder(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .standalone_native_owner_binding => {
                    const value = handle.store.standaloneNativeOwnerBinding(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .consensus_member_pin => |input| {
                    const value = handle.store.consensusMemberPin(group_id, input.incarnation, input.member) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .consensus_quorum_enrolled => |input| {
                    const value = handle.store.consensusQuorumEnrolled(group_id, input.incarnation, input.members) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .standalone_native_reporter_pq_key_id => |identity| {
                    const value = handle.store.nativeReporterPqKeyId(group_id, identity) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .standalone_native_reporter_progress => |store_id| {
                    const value = handle.store.nativeReporterRestartProgress(group_id, store_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .standalone_native_reporter_observation => |input| {
                    const value = handle.store.observeStandaloneNativeReporter(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_admission_status => |input| {
                    const value = handle.store.relationalIndexAdmissionStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_begin_preflight => |input| {
                    var prepared = input.begin.plan.prepare(a) catch |err| break :blk storageOwnerStatusFromError(err);
                    defer prepared.deinit();
                    handle.store.validateRelationalIndexBegin(group_id, input, &prepared) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .relational_index_publish_preflight => |input| {
                    handle.store.validateRelationalIndexPublicationDecision(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .relational_index_publish_status => |input| {
                    const value = handle.store.relationalIndexPublicationDecisionStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_cancel_preflight => |input| {
                    handle.store.validateRelationalIndexCancellation(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .relational_index_cancel_status => |input| {
                    const value = handle.store.relationalIndexCancellationStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_owner_ack_status => |input| {
                    const value = handle.store.relationalIndexOwnerAckStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_owner_ack_preflight => |input| {
                    handle.store.validateRelationalIndexOwnerAck(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .relational_index_source_accept_status => |input| {
                    const value = handle.store.relationalIndexSourceAcceptanceStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .relational_index_source_accept_preflight => |input| {
                    const preflight = handle.store.validateRelationalIndexSourceAcceptance(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, preflight);
                },
                .relational_index_source_complete_preflight => |input| {
                    const preflight = handle.store.validateRelationalIndexSourceCompletion(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, preflight);
                },
                .relational_index_work => |input| {
                    const value = handle.store.relationalIndexWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_initial_create_prepare => |input| {
                    const value = handle.store.fkInitialCreatePrepareJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .table_retirement_queue => |input| {
                    const value = handle.store.tableRetirementQueueJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .table_retirement_effects => |input| {
                    const value = handle.store.tableRetirementEffectsJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .table_retirement_preflight => |input| {
                    const value = handle.store.tableRetirementPreflightJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .table_retirement_publication_projection => |input| {
                    const value = handle.store.tableRetirementPublicationProjectionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .table_retirement_receipt => |input| {
                    const value = handle.store.tableRetirementReceiptJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .table_retirement_work => |input| {
                    const value = handle.store.tableRetirementWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .scope_retirement_work => |input| {
                    const value = handle.store.scopeRetirementWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .store_report_basis => |store_id| {
                    if (store_id == 0) break :blk storageOwnerStatusFromError(error.InvalidStoreReporterFence);
                    const value = handle.store.storeReportBasis(a, group_id, store_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_schema_migration_ready => |table_id| {
                    const value = handle.store.nativeSchemaMigrationReady(group_id, table_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_return_cutover_digest => |group| {
                    const value = handle.store.nativeReturnCutoverDigest(group_id, group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_return_reservation_digest => |input| {
                    const value = handle.store.nativeReturnReservationDigest(group_id, input.group, input.epoch) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .quepaxa_replacement_candidate => |group| {
                    const bytes = handle.store.quepaxaReplacementCandidateJson(a, group_id, group, .{}) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, bytes);
                },
                .quepaxa_pool_candidate => |candidate| {
                    const bytes = handle.store.quepaxaReplacementCandidateJson(a, group_id, candidate.group, candidate.query) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, bytes);
                },
                .quepaxa_repair_candidate_page => |after| {
                    const bytes = handle.store.quepaxaRepairCandidatePageJson(a, group_id, after) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, bytes);
                },
                .quepaxa_store_probe_page => |after| {
                    const bytes = handle.store.quepaxaStoreProbePageJson(a, group_id, after) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, bytes);
                },
                .quepaxa_pending_successor => |after| {
                    const bytes = handle.store.pendingQuePaxaSuccessorJson(a, group_id, after) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, bytes);
                },
                .quepaxa_placement_reserved => |shard| {
                    const value = handle.store.quepaxaPlacementReserved(group_id, shard) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .quepaxa_table_has_pending_successor => |table_id| {
                    const value = handle.store.tableHasPendingQuePaxaSuccessor(group_id, table_id) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .quepaxa_has_pending_successor => |group| {
                    const value = handle.store.hasPendingQuePaxaSuccessor(group_id, group) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .quepaxa_successor_plan => |input| {
                    var found = (handle.store.getQuePaxaSuccessorPlan(a, group_id, input.group, input.predecessor_epoch) catch |err|
                        break :blk storageOwnerStatusFromError(err)) orelse
                        break :blk metadataProjectionJson(alloc, out_json, null);
                    defer found.deinit();
                    break :blk metadataProjectionJson(alloc, out_json, found.value);
                },
                .quepaxa_replica_admission => |input| {
                    const value = handle.store.quepaxaReplicaAdmissionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .quepaxa_successor_ready_cut => |input| {
                    const value = (if (input.active)
                        handle.store.quepaxaSuccessorActiveCut(group_id, input.group, input.predecessor_epoch)
                    else
                        handle.store.quepaxaSuccessorReadyCut(group_id, input.group, input.predecessor_epoch)) catch |err|
                        break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .sql_relation_boot => |input| {
                    const value = handle.store.sqlRelationBootJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .sql_relation_boot_preflight => |input| {
                    const value = handle.store.sqlRelationBootPreflightJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .sql_relation_lifetimes => |input| {
                    const value = handle.store.sqlRelationLifetimesJson(a, group_id, input.selection, input.after, input.limit, input.include_hidden) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .scope_retirement_manifest => |input| {
                    const value = handle.store.scopeRetirementManifestJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .scope_retirement_preflight => |input| {
                    const value = handle.store.scopeRetirementPreflightJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .scope_retirement_observation => |input| {
                    const value = handle.store.scopeRetirementObservationJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .scope_retirement_prepare => |input| {
                    const value = handle.store.prepareScopeRetirementManifestJsonWithContext(a, group_id, input.request, .{ .deadline_ns = input.deadline_ns }) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .table_retirement_prepare => |input| {
                    const value = handle.store.prepareTableRetirementManifestJsonWithContext(a, group_id, input.guard, .{ .deadline_ns = input.deadline_ns }) catch |err| break :blk storageOwnerStatusFromError(if (err == error.InvalidTableRetirementManifest) error.InvalidGenerationPublication else err);
                    break :blk metadataProjectionBytes(alloc, out_json, value);
                },
                .fk_generation_name_admission => |input| {
                    handle.store.preflightFkGenerationNameAdmission(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .relation_create_prepare => |input| {
                    const value = handle.store.prepareRelationCreateJsonWithContext(a, group_id, input.request, input.purpose, .{ .deadline_ns = input.deadline_ns }) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_initial_create_prepare_with_deadline => |input| {
                    const value = handle.store.fkInitialCreatePrepareJsonWithContext(a, group_id, input.request, .{ .deadline_ns = input.deadline_ns }) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .constraint_name_prepare => |input| {
                    const value = handle.store.prepareConstraintNamesJsonWithContext(a, group_id, input.request, .{ .deadline_ns = input.deadline_ns }) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .constraint_name_check => |input| {
                    handle.store.checkConstraintNamesWithContext(a, group_id, input.request, .{ .deadline_ns = input.deadline_ns }) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .fk_initial_child_decision => |input| {
                    const value = handle.store.fkInitialChildDecisionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_initial_create_status => |input| {
                    const value = handle.store.fkInitialCreateStatusJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_generation_table_locked => |input| {
                    const value = handle.store.fkGenerationTableLockedJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_initial_create_work => |input| {
                    const value = handle.store.fkInitialCreateWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .fk_initial_retirement_page => |input| {
                    const value = handle.store.fkInitialRetirementTicketPageJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .prepare_managed_table_reservation => |input| {
                    const value = handle.store.prepareManagedTableReservation(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_reservation_control => |input| {
                    handle.store.managedTableReservationControl(group_id, input.bytes, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .managed_range_authority => |input| {
                    const value = handle.store.managedRangeAuthorityJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_readiness => |input| {
                    const value = handle.store.managedTableReadiness(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .next_managed_enrollment_work => |input| {
                    const value = handle.store.nextManagedEnrollmentWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_setup_page => |input| {
                    const value = handle.store.managedTableSetupPage(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_enrollment_status => |input| {
                    const value = handle.store.managedTableEnrollmentStatus(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_point_route => |input| {
                    const value = handle.store.managedTablePointRouteJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_range_plan => |input| {
                    const value = handle.store.managedTableRangePlanJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_table_publish_control => |input| {
                    handle.store.managedTablePublishControl(group_id, input.publish, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .managed_table_grant_control => |input| {
                    handle.store.managedTableGrantControl(group_id, input.update, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .managed_table_seal_control => |input| {
                    handle.store.managedTableSealControl(group_id, input.ready, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .managed_file_offer_assignment => |input| {
                    const value = handle.store.managedFileOfferAssignment(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_cohort_file_work => |input| {
                    const value = handle.store.managedCohortFileWorkJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_cohort_assembly_page => |input| {
                    const value = handle.store.managedCohortAssemblyPageJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_cohort_attestation_scope => |input| {
                    const value = handle.store.managedCohortAttestationScope(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_file_work_page => |input| {
                    const value = handle.store.managedFileWorkPageJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_file_provision_ticket => |input| {
                    const value = handle.store.managedFileProvisionTicketJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_raft_bootstrap_ticket => |input| {
                    const value = handle.store.managedRaftBootstrapTicketJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .managed_replica_cohort_control => |input| {
                    handle.store.managedReplicaCohortControl(group_id, input.bytes, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_publication_plan => |table_id| {
                    const publication = handle.store.nativePrimaryPublicationPlan(group_id, table_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, publication);
                },
                .native_primary_publication_control => |input| {
                    handle.store.nativePrimaryPublicationControl(group_id, input.publication, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_restore_range_control => |input| {
                    handle.store.nativeRestoreRangeControl(group_id, input.bytes, input.observe) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_restore_publication_plan => |input| {
                    const publication = handle.store.nativeRestorePublicationPlan(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, publication);
                },
                .native_restore_publication_control => |input| {
                    handle.store.nativeRestorePublicationControl(group_id, input.publication, input.observe) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .observe_native_restore_publication => |input| {
                    const publication = handle.store.observeNativeRestorePublication(group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, publication);
                },
                .native_primary_retirement_control => |input| {
                    handle.store.nativePrimaryRetirementControl(group_id, input.publication, input.observe) catch |err| {
                        if (err == error.MetadataMutationOutcomeUnknown) break :blk metadataProjectionJson(alloc, out_json, false);
                        break :blk storageOwnerStatusFromError(err);
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_drain_endpoints => |serving| {
                    const value = handle.store.nativePrimaryDrainEndpointsJson(a, group_id, serving) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_release_control => |control| {
                    handle.store.nativePrimaryReleaseControl(group_id, control.publication, control.observe) catch |err| {
                        if (err == error.MetadataMutationOutcomeUnknown) break :blk metadataProjectionJson(alloc, out_json, false);
                        break :blk storageOwnerStatusFromError(err);
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_drained_store_control => |control| {
                    handle.store.nativePrimaryDrainedStoreControl(group_id, control.bytes, control.observe) catch |err| {
                        if (err == error.MetadataMutationOutcomeUnknown) break :blk metadataProjectionJson(alloc, out_json, false);
                        break :blk storageOwnerStatusFromError(err);
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_canceled_restore_drained_control => |control| {
                    handle.store.nativeCanceledRestoreDrainedControl(group_id, control.bytes, control.observe) catch |err| {
                        if (err == error.MetadataMutationOutcomeUnknown) break :blk metadataProjectionJson(alloc, out_json, false);
                        break :blk storageOwnerStatusFromError(err);
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_drain_scope => |drain| {
                    const value = handle.store.nativePrimaryDrainScopeJson(a, group_id, drain) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_retirement_progress => |publication| {
                    const value = handle.store.nativePrimaryRetirementProgressJson(a, group_id, publication) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_fenced_range => |data_group| {
                    const receipt = handle.store.nativePrimaryFencedRange(a, group_id, data_group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, receipt);
                },
                .native_primary_fenced_range_control => |input| {
                    handle.store.nativePrimaryFencedRangeControl(group_id, input.bytes, input.observe) catch |err| {
                        if (err == error.MetadataMutationOutcomeUnknown) break :blk metadataProjectionJson(alloc, out_json, false);
                        break :blk storageOwnerStatusFromError(err);
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_verify_retirement_support => |proof| {
                    handle.store.verifyNativePrimaryRetirementSupport(a, group_id, proof) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_retirement_route => |data_group| {
                    const value = handle.store.nativePrimaryRetirementRouteJson(a, group_id, data_group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_canceled_restore_work => |after| {
                    const value = handle.store.nextCanceledRestoreWork(a, group_id, after) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_canceled_restore_range => |data_group| {
                    const value = handle.store.nativeCanceledRestoreRangeJson(a, group_id, data_group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_canceled_restore_mount => |data_group| {
                    const value = handle.store.nativeCanceledRestoreMountCutJson(a, group_id, data_group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_point_route => |lookup| {
                    const route = handle.store.nativePrimaryPointRouteJson(a, group_id, lookup) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, route);
                },
                .native_primary_backup_route => |lookup| {
                    const route = handle.store.nativePrimaryBackupRouteJson(a, group_id, lookup) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, route);
                },
                .native_primary_backup_plan => |name| {
                    const plan = handle.store.nativePrimaryBackupPlanJson(a, group_id, name) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, plan);
                },
                .native_primary_restore_route => |lookup| {
                    const route = handle.store.nativePrimaryRestoreRouteJson(a, group_id, lookup) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, route);
                },
                .native_primary_drop_target => |name| {
                    const target = handle.store.nativePrimaryDropTarget(a, group_id, name) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, target);
                },
                .native_primary_mount_readiness => |table_id| {
                    var status = handle.store.nativePrimaryMountReadiness(a, group_id, table_id) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    defer status.deinit(a);
                    break :blk metadataProjectionJson(alloc, out_json, status);
                },
                .native_primary_mount_control => |input| {
                    handle.store.nativePrimaryMountControl(group_id, input.bytes, input.observe) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_table_readiness => |table_id| {
                    var status = handle.store.nativePrimaryTableReadiness(a, group_id, table_id) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    defer status.deinit(a);
                    break :blk metadataProjectionJson(alloc, out_json, status);
                },
                .native_primary_birth_control => |input| {
                    handle.store.nativePrimaryBirthControl(group_id, input.bytes, input.observe) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .native_primary_create_plan => |table| {
                    const value = handle.store.nativePrimaryCreatePlanJson(a, group_id, table) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_restore_plan => |restore_plan| {
                    const value = handle.store.nativePrimaryRestorePlanJson(a, group_id, restore_plan) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_writer_resume_cut => |data_group| {
                    const value = handle.store.nativePrimaryWriterResumeCutJson(a, group_id, data_group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_writer_cut => |data_group| {
                    const value = handle.store.nativePrimaryWriterCutJson(a, group_id, data_group) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_canceled_restore_reclaim_cut => |query| {
                    const value = handle.store.nativeCanceledRestoreReclaimCutJson(a, group_id, query) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_reclaim_cut => |query| {
                    const value = handle.store.nativePrimaryReclaimCut(a, group_id, query) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_preparation_cut => |data_group| {
                    const value = handle.store.nativePrimaryPreparationCutJson(a, group_id, data_group) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .native_primary_readiness_control => |input| {
                    handle.store.nativePrimaryReadinessControl(group_id, input.bytes, input.observe) catch |err| break :blk switch (err) {
                        error.InvalidNativePrimaryReadiness, error.InvalidPrimaryKeyPolicyBinding, error.ManagedPrimaryKeyPolicyUnavailable => .invalid_argument,
                        else => storageOwnerStatusFromError(err),
                    };
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .managed_table_file => |input| {
                    const value = handle.store.managedTableFileControlJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .store_root_control => |input| {
                    const value = handle.store.storeRootControlJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
                .validate_store_root_enrollment_protocol => {
                    handle.store.validateStoreRootEnrollmentProtocol(group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, true);
                },
                .fk_initial_parent_decision => |input| {
                    const value = handle.store.fkInitialParentDecisionJson(a, group_id, input) catch |err| break :blk storageOwnerStatusFromError(err);
                    break :blk metadataProjectionJson(alloc, out_json, value);
                },
            }
        },
        .latest_checkpoint => blk: {
            const value = handle.store.latestCheckpoint(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .metadata_incarnation => blk: {
            const value = handle.store.getMetadataIncarnation(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .dense_native_storage_protocol_activation_version => blk: {
            const value = handle.store.getDenseNativeStorageProtocolActivationVersion(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .runtime_status_protocol_activation_version => blk: {
            const value = handle.store.getRuntimeStatusProtocolActivationVersion(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .next_active_range_transition => blk: {
            const work = handle.store.nextActiveRangeTransition(alloc, request.group_id, request.arg0, request.arg1 != 0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer work.deinit(alloc);
            break :blk metadataProjectionJson(alloc, out_json, work);
        },
        .shard_placement_intents => blk: {
            const value = handle.store.listShardPlacementIntents(alloc, request.group_id, request.arg0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freePlacementIntents(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .split_transitions => blk: {
            const value = handle.store.listSplitTransitions(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeSplitTransitions(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .placement_intents => blk: {
            const value = handle.store.listPlacementIntents(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freePlacementIntents(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .placement_version_fences => blk: {
            const value = handle.store.listPlacementVersionFences(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer alloc.free(value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .local_placement_intents => blk: {
            const value = handle.store.listLocalPlacementIntents(alloc, request.group_id, request.arg0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freePlacementIntents(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .nodes => blk: {
            const value = handle.store.listNodes(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeNodes(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .stores => blk: {
            const value = handle.store.listStores(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeStores(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .merge_transitions => blk: {
            const value = handle.store.listMergeTransitions(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeMergeTransitions(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .merge_transition => blk: {
            const value = handle.store.getMergeTransition(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            defer if (value) |record| metadata_table_manager.freeMergeTransitionRecord(alloc, record);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .tables => blk: {
            const value = handle.store.listTables(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeTables(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .catalog_projection => blk: {
            if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
            const value = handle.store.captureCatalogProjectionWithBudget(alloc, request.group_id, .{
                .deadline_ns = if (request.arg0 == 0) null else request.arg0,
                .cancellation = ownerQueryCancellation(&request.control),
            }) catch |err| break :blk if (err == error.CatalogRoutingSnapshotTimeout)
                .timeout
            else
                storageOwnerStatusFromError(err);
            defer handle.store.freeTables(alloc, value.tables);
            defer handle.store.freeRanges(alloc, value.ranges);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .catalog_table_projection, .catalog_table_definition => blk: {
            if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
            const budget: @import("antfly_local_sources").api_routing_budget.RoutingBudget = .{
                .deadline_ns = if (request.arg0 == 0) null else request.arg0,
                .cancellation = ownerQueryCancellation(&request.control),
            };
            const name = request.key.slice();
            const observation = if (request.kind == .catalog_table_definition)
                handle.store.captureCatalogTablePoint(alloc, request.group_id, name, budget, true)
            else
                handle.store.captureCatalogTablePoint(alloc, request.group_id, name, budget, false);
            const value = observation catch |err| break :blk if (err == error.CatalogRoutingSnapshotTimeout)
                .timeout
            else
                metadataProjectionStatusFromError(err);
            defer handle.store.freeTables(alloc, value.tables);
            defer handle.store.freeRanges(alloc, value.ranges);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .raft_snapshot_policy => blk: {
            const value = handle.store.raftSnapshotPolicy(alloc, request.group_id, request.arg0) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .resolver_catalog_read => blk: {
            const Read = @import("../metadata/resolver_catalog_read.zig").Request;
            var parsed = record_reader.parseFromSlice(Read, alloc, request.key.slice(), .{}) catch |err| break :blk storageOwnerStatusFromError(err);
            defer parsed.deinit();
            if (request.control.version != kernel_owner_abi.query_abi_version) break :blk .invalid_abi;
            const value = handle.store.resolverCatalogReadWithBudget(alloc, request.group_id, parsed.value, .{
                .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
                .cancellation = ownerQueryCancellation(&request.control),
            }, .{
                .ctx = request.captured_ctx,
                .notify = request.captured_fn,
            }) catch |err| break :blk if (err == error.CatalogRoutingSnapshotTimeout) .timeout else storageOwnerStatusFromError(err);
            out_json.* = .{ .ptr = value.ptr, .len = @intCast(value.len) };
            break :blk .ok;
        },
        .resolver_projection_valid => blk: {
            var parsed = record_reader.parseFromSlice(metadata_table_manager.TableRecord, alloc, request.key.slice(), .{}) catch |err| break :blk storageOwnerStatusFromError(err);
            defer parsed.deinit();
            const value = handle.store.resolverProjectionValid(alloc, request.group_id, parsed.value) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .resolver_namespace_work => blk: {
            if (request.arg0 == 3) {
                var arena = std.heap.ArenaAllocator.init(alloc);
                defer arena.deinit();
                const value = handle.store.pendingResolverNamespaceWork(arena.allocator(), request.group_id, request.arg1 != 0) catch |err| break :blk storageOwnerStatusFromError(err);
                break :blk metadataProjectionJson(alloc, out_json, value);
            }
            if (request.arg0 == 2) {
                const value = handle.store.pendingResolverNamespaceDrop(alloc, request.group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                break :blk metadataProjectionJson(alloc, out_json, value);
            }
            if (request.arg0 == 1) {
                var arena = std.heap.ArenaAllocator.init(alloc);
                defer arena.deinit();
                const value = handle.store.pendingResolverNamespaceSources(arena.allocator(), request.group_id) catch |err| break :blk storageOwnerStatusFromError(err);
                break :blk metadataProjectionJson(alloc, out_json, value);
            }
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const value = handle.store.pendingResolverNamespaceTable(arena.allocator(), request.group_id) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .resolver_namespace_replacement_matches => blk: {
            const Input = struct { current: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord, term: u64 = 0, index: u64 = 0 };
            var parsed = record_reader.parseFromSlice(Input, alloc, request.key.slice(), .{}) catch |err| break :blk storageOwnerStatusFromError(err);
            defer parsed.deinit();
            if (request.arg0 == 1) {
                const outcome = handle.store.tableDefinitionReplacementOutcome(alloc, request.group_id, parsed.value.term, parsed.value.index, parsed.value.current, parsed.value.replacement) catch |err| break :blk storageOwnerStatusFromError(err);
                break :blk metadataProjectionJson(alloc, out_json, outcome);
            }
            const value = handle.store.resolverNamespaceReplacementMatches(alloc, request.group_id, parsed.value.current, parsed.value.replacement) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .catalog_cursor => blk: {
            const value = handle.store.captureCatalogCursor(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .table => blk: {
            const value = handle.store.getTable(alloc, request.group_id, request.arg0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer if (value) |record| metadata_table_manager.freeTable(alloc, record);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .range => blk: {
            const value = handle.store.getRange(alloc, request.group_id, request.arg0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer if (value) |record| metadata_table_manager.freeRange(alloc, record);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .table_drop_projection => blk: {
            var value = handle.store.captureTableDropProjection(
                alloc,
                request.group_id,
                request.key.slice(),
            ) catch |err| break :blk metadataProjectionStatusFromError(err);
            defer if (value) |*projection| projection.deinit(alloc);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .table_create_generation => blk: {
            const value = handle.store.captureTableCreateGeneration(
                alloc,
                request.group_id,
                request.arg0,
            ) catch |err| break :blk metadataProjectionStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .table_restore_admission => blk: {
            var parsed = record_reader.parseFromSlice(
                metadata_table_manager.TableRecord,
                alloc,
                request.key.slice(),
                .{},
            ) catch |err| break :blk switch (err) {
                error.OutOfMemory => .out_of_memory,
                else => .invalid_argument,
            };
            defer parsed.deinit();
            const value = handle.store.captureTableRestoreAdmission(
                alloc,
                request.group_id,
                parsed.value,
            ) catch |err| break :blk metadataProjectionStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .verify_table_create_projection => blk: {
            const Payload = struct {
                table: metadata_table_manager.TableRecord,
                ranges: []const metadata_table_manager.RangeRecord,
            };
            var parsed = record_reader.parseFromSlice(Payload, alloc, request.key.slice(), .{}) catch |err|
                break :blk switch (err) {
                    error.OutOfMemory => .out_of_memory,
                    else => .invalid_argument,
                };
            defer parsed.deinit();
            handle.store.verifyTableCreateProjectionExact(
                alloc,
                request.group_id,
                parsed.value.table,
                parsed.value.ranges,
            ) catch |err| break :blk metadataProjectionStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .table_transition_fence => blk: {
            const value = handle.store.getTableTransitionFence(request.group_id, request.arg0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .schema_progress => blk: {
            const value = handle.store.listSchemaProgress(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeSchemaProgress(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .restore_progress => blk: {
            const value = handle.store.listRestoreProgress(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeRestoreProgress(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .active_restore_ranges => blk: {
            const value = handle.store.listActiveRestoreRanges(alloc, request.group_id) catch |err|
                break :blk metadataProjectionStatusFromError(err);
            defer handle.store.freeRanges(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .verify_query_catalog_indexes => blk: {
            handle.store.ensureQueryCatalogIndexes(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .ensure_derived_catalog_indexes => blk: {
            handle.store.ensureDerivedCatalogIndexes(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .rebuild_derived_catalog_indexes => blk: {
            handle.store.rebuildDerivedCatalogIndexes(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, true);
        },
        .replication_source_statuses => blk: {
            const value = handle.store.listReplicationSourceStatuses(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeReplicationSourceStatuses(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .native_root_producer_cohort_sealed => blk: {
            const key = request.key.slice();
            if (key.len <= 32 or key.len > 32 + 255) break :blk .invalid_argument;
            const sealed = handle.store.nativeRootProducerCohortSealed(request.group_id, key[32..], key[0..32].*) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, sealed);
        },
        .native_root_producer_cohort => blk: {
            if (request.key.len == 0 or request.key.len > 255) break :blk .invalid_argument;
            const ready = handle.store.nativeRootProducerCohortReady(alloc, request.group_id, request.key.slice()) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, ready);
        },
        .native_snapshot_capture => blk: {
            const ordinal = std.math.cast(u32, request.arg1) orelse break :blk .invalid_argument;
            const key = request.key.slice();
            if (key.len != 9 or key[8] > 1) break :blk .invalid_argument;
            const record = (handle.store.getReplicationSourceStatus(alloc, request.group_id, request.arg0, ordinal) catch |err|
                break :blk storageOwnerStatusFromError(err)) orelse break :blk metadataProjectionJson(alloc, out_json, @as(?u8, null));
            defer metadata_table_manager.freeReplicationSourceStatus(alloc, record);
            const page = (handle.store.observeNativeSnapshotCapture(alloc, request.group_id, record, std.mem.readInt(u64, key[0..8], .little), key[8] != 0) catch |err|
                break :blk storageOwnerStatusFromError(err)) orelse break :blk metadataProjectionJson(alloc, out_json, @as(?u8, null));
            defer page.deinit(alloc);
            break :blk metadataProjectionJson(alloc, out_json, page);
        },
        .native_snapshot_rows => blk: {
            const ordinal = std.math.cast(u32, request.arg1) orelse break :blk .invalid_argument;
            const value = handle.store.getNativeSnapshotRows(alloc, request.group_id, request.arg0, ordinal) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer if (value) |rows| alloc.free(rows);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .replication_source_status => blk: {
            const ordinal = std.math.cast(u32, request.arg1) orelse break :blk .invalid_argument;
            const value = handle.store.getReplicationSourceStatus(alloc, request.group_id, request.arg0, ordinal) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer if (value) |record| metadata_table_manager.freeReplicationSourceStatus(alloc, record);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .extension_packages => blk: {
            const value = handle.store.listExtensionPackages(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeExtensionPackages(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .installed_extensions => blk: {
            const value = handle.store.listInstalledExtensions(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeInstalledExtensions(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .extension_members => blk: {
            const value = handle.store.listExtensionMembers(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeExtensionMembers(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .extension_dependencies => blk: {
            const value = handle.store.listExtensionDependencies(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeExtensionDependencies(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .extension_lifecycle_delta_applied => blk: {
            var parsed = record_reader.parseFromSlice(
                metadata_raft_apply.ExtensionLifecycleDelta,
                alloc,
                request.key.slice(),
                .{},
            ) catch |err| break :blk switch (err) {
                error.OutOfMemory => .out_of_memory,
                else => .invalid_argument,
            };
            defer parsed.deinit();
            const applied = handle.store.extensionLifecycleDeltaApplied(
                alloc,
                request.group_id,
                parsed.value,
            ) catch |err| break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, applied);
        },
        .shuffle_join_leases => blk: {
            const value = handle.store.listShuffleJoinLeases(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeShuffleJoinLeases(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .ranges => blk: {
            const value = handle.store.listRanges(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeRanges(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .reconcile_lease => blk: {
            const value = handle.store.getReconcileLease(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .reallocation_request => blk: {
            const value = handle.store.getReallocationRequest(request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .shuffle_join_lease => blk: {
            const value = handle.store.getShuffleJoinLease(request.group_id, request.arg0) catch |err|
                break :blk storageOwnerStatusFromError(err);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .restore_job_rows => blk: {
            const value = handle.store.listRestoreJobRows(alloc, request.group_id) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer handle.store.freeRestoreJobRows(alloc, value);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .secret_collection => blk: {
            const value = handle.store.getSecretCollection(alloc, request.group_id, request.key.slice()) catch |err|
                break :blk storageOwnerStatusFromError(err);
            // This projection is opaque binary, never a JSON UTF-8 string.
            // Empty means absent; a persisted collection always has a header.
            out_json.* = if (value) |bytes| .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) } else .{};
            break :blk .ok;
        },
        .restore_job_value => blk: {
            const value = (if (request.arg0 == 1)
                handle.store.getRestoreJobRecord(alloc, request.group_id, request.key.slice())
            else
                handle.store.getRestoreJobValue(alloc, request.group_id, request.key.slice())) catch |err|
                break :blk storageOwnerStatusFromError(err);
            defer if (value) |bytes| alloc.free(bytes);
            break :blk metadataProjectionJson(alloc, out_json, value);
        },
        .maintenance_stats => blk: {
            const stats = handle.store.snapshotMaintenanceStats();
            break :blk metadataProjectionJson(alloc, out_json, .{
                .mutable_bytes = stats.mutable_bytes,
                .immutable_bytes = stats.immutable_bytes,
                .total_run_bytes = stats.total_run_bytes,
                .wal_retained_bytes = stats.wal_retained_bytes,
                .wal_retained_segments = stats.wal_retained_segments,
                .active_readers = stats.active_readers,
                .obsolete_paths = stats.obsolete_paths,
                .obsolete_paths_pinned_by_readers = stats.obsolete_paths_pinned_by_readers,
                .obsolete_paths_pinned_by_versions = stats.obsolete_paths_pinned_by_versions,
                .bulk_ingest_current_scan_clone_active_bytes = stats.bulk_ingest_current_scan_clone_active_bytes,
            });
        },
    };
}

const MetadataSessionRead = struct {
    alloc: Allocator,
    txn: antfly.capi_dependencies.storage_docstore.DocStore.Txn,
    prefix: []u8,
    group: u64,
    refs: std.atomic.Value(usize) = .init(1),
};
pub fn metadataSessionReadOpen(store_ptr: ?*anyopaque, request: *const kernel_owner_abi.MetadataApplyGroupRequest, out_read: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out_read.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const owner = asMetadataApplyStore(store_ptr) orelse return .invalid_argument;
    const read = owner.alloc.create(MetadataSessionRead) catch return .out_of_memory;
    var buf: [96]u8 = undefined;
    const prefix = @import("../metadata/transaction_session_record.zig").prefixForGroup(&buf, request.group_id) catch {
        owner.alloc.destroy(read);
        return .invalid_argument;
    };
    const owned = owner.alloc.dupe(u8, prefix) catch {
        owner.alloc.destroy(read);
        return .out_of_memory;
    };
    const txn = owner.store.store.beginReadTxn() catch |err| {
        owner.alloc.free(owned);
        owner.alloc.destroy(read);
        return storageOwnerStatusFromError(err);
    };
    read.* = .{ .alloc = owner.alloc, .txn = txn, .prefix = owned, .group = request.group_id };
    out_read.* = read;
    return .ok;
}
pub fn metadataSessionReadClose(read_ptr: ?*anyopaque) callconv(.c) void {
    const read: *MetadataSessionRead = @ptrCast(@alignCast(read_ptr orelse return));
    if (read.refs.fetchSub(1, .acq_rel) != 1) return;
    const alloc = read.alloc;
    read.txn.abort();
    alloc.free(read.prefix);
    alloc.destroy(read);
}
pub fn metadataSessionReadInvoke(read_ptr: ?*anyopaque, request: *const kernel_owner_abi.MetadataSessionReadRequest, out_value: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_value.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const read: *MetadataSessionRead = @ptrCast(@alignCast(read_ptr orelse return .invalid_argument));
    const key = request.key.slice();
    var upper: [96]u8 = undefined;
    @memcpy(upper[0..read.prefix.len], read.prefix);
    upper[read.prefix.len - 1] += 1;
    const upper_bound = upper[0..read.prefix.len];
    if (request.operation == .prefix_page) {
        if (request.offset > key.len or request.length > 128) return .invalid_argument;
        const prefix_len: usize = @intCast(request.offset);
        const prefix = key[0..prefix_len];
        const after = key[prefix_len..];
        if (!std.mem.startsWith(u8, prefix, read.prefix) or prefix.len > read.prefix.len + 512 or
            (after.len != 0 and (!std.mem.startsWith(u8, after, prefix) or after.len > read.prefix.len + 512))) return .invalid_argument;
        metadataSessionReadPrefixPage(read, prefix, after, request.length, out_value) catch |err| return storageOwnerStatusFromError(err);
        return .ok;
    }
    const bounded = switch (request.operation) {
        .get, .get_range, .probe_prefix, .count_prefix, .next, .prev, .seek_at_or_after, .seek_at_or_before => true,
        else => false,
    };
    const upper_seek = request.operation == .seek_at_or_before and std.mem.eql(u8, key, upper_bound);
    if (bounded and ((!std.mem.startsWith(u8, key, read.prefix) and !upper_seek) or key.len > read.prefix.len + 512)) return .invalid_argument;
    if (request.operation == .count_prefix) {
        const count = read.txn.countPrefix(key) catch |err| return storageOwnerStatusFromError(err);
        const bytes = read.alloc.alloc(u8, 8) catch return .out_of_memory;
        std.mem.writeInt(u64, bytes[0..8], count, .little);
        out_value.* = .{ .ptr = bytes.ptr, .len = 8 };
        return .ok;
    }
    if (request.operation == .probe_prefix and (request.offset != 0 or request.length > 128)) return .invalid_argument;
    if (request.operation == .get or request.operation == .get_range or request.operation == .probe_prefix) {
        var scope = if (request.operation != .get) read.txn.openReadScope(read.alloc) catch |err| return storageOwnerStatusFromError(err) else null;
        defer if (scope) |*s| s.close();
        const value = if (scope) |*s| blk: {
            if (request.length > kernel_owner_abi.metadata_session_max_value_bytes) return .invalid_argument;
            const session_record = @import("../metadata/transaction_session_record.zig");
            const logical = key[read.prefix.len..];
            const mode: session_record.RangeRead = if (request.operation == .probe_prefix) .bounded_probe else .ordinary;
            break :blk session_record.readRange(s, read.alloc, read.group, key, logical, request.offset, request.length, mode) catch |err| return storageOwnerStatusFromError(err);
        } else read.txn.get(key) catch |err| return storageOwnerStatusFromError(err);
        if (value.len > kernel_owner_abi.metadata_session_max_value_bytes) return .invalid_argument;
        const copy = read.alloc.dupe(u8, value) catch return .out_of_memory;
        out_value.* = .{ .ptr = if (copy.len == 0) null else copy.ptr, .len = @intCast(copy.len) };
        return .ok;
    }
    var cursor = read.txn.openCursor() catch |err| return storageOwnerStatusFromError(err);
    defer cursor.close();
    var entry = switch (request.operation) {
        .get, .get_range, .probe_prefix, .count_prefix, .prefix_page => unreachable,
        .first => cursor.seekAtOrAfter(read.prefix),
        .last => cursor.seekAtOrBefore(upper_bound),
        .next, .seek_at_or_after => cursor.seekAtOrAfter(key),
        .prev, .seek_at_or_before => cursor.seekAtOrBefore(key),
    } catch |err| return storageOwnerStatusFromError(err);
    if (entry) |current| {
        if ((request.operation == .last or upper_seek) and std.mem.eql(u8, current.key, upper_bound)) entry = cursor.prev() catch |err| return storageOwnerStatusFromError(err);
        if ((request.operation == .next or request.operation == .prev) and std.mem.eql(u8, current.key, key)) entry = (if (request.operation == .next) cursor.next() else cursor.prev()) catch |err| return storageOwnerStatusFromError(err);
    }
    const current = entry orelse return .not_found;
    if (!std.mem.startsWith(u8, current.key, read.prefix)) return .not_found;
    return encodeMetadataSessionCursorEntry(read, current, out_value);
}

fn metadataSessionReadPrefixPage(read: *MetadataSessionRead, prefix: []const u8, after: []const u8, length: usize, out: *kernel_owner_abi.OwnedBytes) !void {
    var cursor = try read.txn.openPhysicalKeyCursorAdapter();
    defer cursor.close();
    var scope = try read.txn.openReadScope(read.alloc);
    defer scope.close();
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(read.alloc);
    const Encoder = struct {
        alloc: std.mem.Allocator,
        output: *std.ArrayList(u8),

        pub fn add(self: @This(), key: []const u8, value: []const u8) !void {
            var lengths: [4]u8 = undefined;
            std.mem.writeInt(u16, lengths[0..2], std.math.cast(u16, key.len) orelse return error.InvalidTransactionSessionRecord, .little);
            std.mem.writeInt(u16, lengths[2..4], @intCast(value.len), .little);
            try self.output.appendSlice(self.alloc, &lengths);
            try self.output.appendSlice(self.alloc, key);
            try self.output.appendSlice(self.alloc, value);
        }
    };
    const page: @import("../metadata/transaction_session_record.zig").PrefixPage = .{
        .group = read.group,
        .prefix = prefix,
        .after = if (after.len == 0) null else after,
        .length = length,
    };
    try page.visit(read.alloc, &cursor, &scope, Encoder{ .alloc = read.alloc, .output = &bytes });
    const owned = try bytes.toOwnedSlice(read.alloc);
    out.* = .{ .ptr = if (owned.len == 0) null else owned.ptr, .len = @intCast(owned.len) };
}

const MetadataSessionCursor = struct {
    read: *MetadataSessionRead,
    cursor: antfly.capi_dependencies.storage_docstore.DocStore.Txn.CursorAdapter,
    keys_only: ?bool = null,
};

pub fn metadataSessionCursorOpen(read_ptr: ?*anyopaque, out_cursor: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out_cursor.* = null;
    const read: *MetadataSessionRead = @ptrCast(@alignCast(read_ptr orelse return .invalid_argument));
    const state = read.alloc.create(MetadataSessionCursor) catch return .out_of_memory;
    const cursor = read.txn.openPhysicalCursorAdapter() catch |err| {
        read.alloc.destroy(state);
        return storageOwnerStatusFromError(err);
    };
    _ = read.refs.fetchAdd(1, .monotonic);
    state.* = .{ .read = read, .cursor = cursor };
    out_cursor.* = state;
    return .ok;
}

pub fn metadataSessionCursorClose(ptr: ?*anyopaque) callconv(.c) void {
    const state: *MetadataSessionCursor = @ptrCast(@alignCast(ptr orelse return));
    const read = state.read;
    state.cursor.close();
    read.alloc.destroy(state);
    metadataSessionReadClose(read);
}

pub fn metadataSessionCursorInvoke(ptr: ?*anyopaque, request: *const kernel_owner_abi.MetadataSessionReadRequest, out_value: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_value.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const state: *MetadataSessionCursor = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
    const read = state.read;
    const key = request.key.slice();
    var upper: [96]u8 = undefined;
    @memcpy(upper[0..read.prefix.len], read.prefix);
    upper[read.prefix.len - 1] += 1;
    const upper_bound = upper[0..read.prefix.len];
    if (request.operation == .seek_at_or_after or request.operation == .seek_at_or_before) {
        const at_upper = request.operation == .seek_at_or_before and std.mem.eql(u8, key, upper_bound);
        if ((!std.mem.startsWith(u8, key, read.prefix) and !at_upper) or key.len > read.prefix.len + 512) return .invalid_argument;
    }
    if (request.length > 1) return .invalid_argument;
    const keys_only = request.length == 1;
    if (state.keys_only) |selected| {
        if (selected != keys_only) return .invalid_argument;
    } else {
        if (keys_only) state.cursor.setKeysOnly();
        state.keys_only = keys_only;
    }
    var entry = switch (request.operation) {
        .first => state.cursor.seekAtOrAfter(read.prefix),
        .last => state.cursor.seekAtOrBefore(upper_bound),
        .next => state.cursor.next(),
        .prev => state.cursor.prev(),
        .seek_at_or_after => state.cursor.seekAtOrAfter(key),
        .seek_at_or_before => state.cursor.seekAtOrBefore(key),
        else => return .invalid_argument,
    } catch |err| return storageOwnerStatusFromError(err);
    if (entry) |row| {
        if ((request.operation == .last or request.operation == .seek_at_or_before) and std.mem.eql(u8, row.key, upper_bound))
            entry = state.cursor.prev() catch |err| return storageOwnerStatusFromError(err);
    }
    var row = entry orelse return .not_found;
    if (!std.mem.startsWith(u8, row.key, read.prefix)) return .not_found;
    if (keys_only) row.value = &.{};
    return encodeMetadataSessionCursorEntry(read, row, out_value);
}

fn encodeMetadataSessionCursorEntry(read: *MetadataSessionRead, current: @import("antfly_local_sources").storage_backend_erased.Entry, out_value: *kernel_owner_abi.OwnedBytes) kernel_owner_abi.Status {
    const size = current.key.len +| current.value.len +| 4;
    if (size > kernel_owner_abi.metadata_session_max_value_bytes + 1024) return .invalid_argument;
    const output = read.alloc.alloc(u8, size) catch return .out_of_memory;
    std.mem.writeInt(u32, output[0..4], @intCast(current.key.len), .little);
    @memcpy(output[4..][0..current.key.len], current.key);
    @memcpy(output[4 + current.key.len ..], current.value);
    out_value.* = .{ .ptr = output.ptr, .len = @intCast(output.len) };
    return .ok;
}

pub fn metadataReconcileReplicaRoot(
    request: *const kernel_owner_abi.MetadataReplicaRootReconcileRequest,
    out_summary: *kernel_owner_abi.MetadataProvisionSummary,
) callconv(.c) kernel_owner_abi.Status {
    out_summary.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const replica_root_dir = request.replica_root_dir.slice();
    if (replica_root_dir.len == 0 or request.request_json.len == 0) return .invalid_argument;
    const context = if (request.context) |_| asStorageOwnerContext(request.context) orelse return .invalid_argument else null;
    if (context) |value| value.acquire();
    defer if (context) |value| value.release();

    const Payload = struct {
        group_ids: []const u64,
        tables: []const metadata_table_manager.TableRecord,
        ranges: []const metadata_table_manager.RangeRecord,
    };
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const payload = record_reader.parseFromSliceLeaky(Payload, alloc, request.request_json.slice(), .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    }) catch |err| return switch (err) {
        error.OutOfMemory => .out_of_memory,
        else => .invalid_argument,
    };
    const summary = metadata_table_provisioner.reconcileReplicaRoot(
        alloc,
        replica_root_dir,
        request.metadata_group_id,
        payload.group_ids,
        payload.tables,
        payload.ranges,
    ) catch |err| return storageOwnerStatusFromError(err);
    out_summary.* = .{
        .groups_considered = @intCast(summary.groups_considered),
        .dbs_opened = @intCast(summary.dbs_opened),
        .indexes_added = @intCast(summary.indexes_added),
        .indexes_removed = @intCast(summary.indexes_removed),
        .indexes_pending = @intCast(summary.indexes_pending),
        .enrichments_added = @intCast(summary.enrichments_added),
        .enrichments_updated = @intCast(summary.enrichments_updated),
        .enrichments_removed = @intCast(summary.enrichments_removed),
        .resolvers_added = @intCast(summary.resolvers_added),
        .resolvers_updated = @intCast(summary.resolvers_updated),
        .resolvers_removed = @intCast(summary.resolvers_removed),
    };
    return .ok;
}

pub fn dataApplyStoreOpen(
    request: *const kernel_owner_abi.DataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return openDataApplyStore(request, null, null, out_store);
}

pub fn dataApplyStoreOpenManaged(
    request: *const kernel_owner_abi.ManagedDataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return openDataApplyStore(&request.base, request, null, out_store);
}

const native_primary = @import("../storage/native_primary_prepare.zig");

fn nativePrimaryRequestValid(request: *const kernel_owner_abi.NativePrimaryPrepareRequest) bool {
    if (request.create > 1) return false;
    for ([_]kernel_owner_abi.BorrowedBytes{ request.path, request.keyring_path }) |path| {
        if (path.ptr == null or path.len == 0 or path.len >= std.fs.max_path_bytes or
            std.mem.indexOfScalar(u8, path.slice(), 0) != null) return false;
    }
    return borrowedBytesValid(request.range_start) and borrowedBytesValid(request.range_end) and
        borrowedBytesValid(request.schema_json);
}

pub fn nativePrimaryPrepare(
    request: *const kernel_owner_abi.NativePrimaryPrepareRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!nativePrimaryRequestValid(request)) return .invalid_argument;
    const context = asStorageOwnerContext(request.context) orelse return .invalid_argument;
    context.acquire();
    defer context.release();
    native_primary.prepare(std.heap.c_allocator, context.backend_runtime.ptr(), request) catch |err|
        return nativePrimaryStatus(err);
    return .ok;
}

fn nativePrimaryStatus(err: anyerror) kernel_owner_abi.Status {
    return switch (err) {
        error.InvalidPrimaryKeyPolicyBinding => .invalid_argument,
        else => storageOwnerStatusFromError(err),
    };
}

pub fn nativePrimaryOpen(
    request: *const kernel_owner_abi.NativePrimaryOpenRequest,
    out_owner: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return openNativePrimary(request, null, out_owner);
}

pub fn nativePrimaryResume(
    request: *const kernel_owner_abi.NativePrimaryResumeRequest,
    out_owner: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_owner.* = null;
    if (request.writer.primary.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (std.mem.allEqual(u8, &request.restore_plan_digest, 0)) return .invalid_argument;
    return openNativePrimary(&request.writer, request.restore_plan_digest, out_owner);
}

fn openNativePrimary(
    request: *const kernel_owner_abi.NativePrimaryOpenRequest,
    restore_plan: ?[32]u8,
    out_owner: *?*anyopaque,
) kernel_owner_abi.Status {
    out_owner.* = null;
    const primary = &request.primary;
    if (primary.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!nativePrimaryRequestValid(primary) or primary.create != 0 or
        !borrowedBytesValid(request.table_name) or request.table_name.len == 0 or
        request.lsm_root_generation == 0) return .invalid_argument;
    const context = asStorageOwnerContext(primary.context) orelse return .invalid_argument;
    if (context.lite_backend != null) return .invalid_argument;
    return storageOwnerOpenImpl(&.{
        .context = primary.context,
        .path = primary.path,
        .table_name = request.table_name,
        .group_id = primary.group_id,
        .lsm_root_generation = request.lsm_root_generation,
        .has_identity_namespace = 1,
        .identity_table_id = primary.table_id,
        .identity_shard_id = primary.shard_id,
        .identity_range_id = primary.range_id,
        .historical_raft_apply = 1,
        .catalog_mode = .durable_only,
    }, primary, restore_plan, out_owner);
}

pub fn dataApplyStoreOpenScoped(
    request: *const kernel_owner_abi.ScopedDataApplyOpenRequest,
    out_store: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return openDataApplyStore(&request.managed.base, &request.managed, request, out_store);
}

const managed_file_wire = @import("../metadata/managed_table_file.zig");
const managed_file_replica = @import("../data/managed_replica.zig");

const ManagedFileHandle = struct {
    context: *StorageOwnerContext,
    node: managed_file_replica.Node,
    owner: *managed_file_replica.ManagedFileOwner,
    refs: std.atomic.Value(usize) = .init(1),

    fn release(self: *ManagedFileHandle) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const a = std.heap.c_allocator;
        const context = self.context;
        self.owner.deinit();
        a.free(self.node.replica_root_dir);
        a.destroy(self);
        context.release();
    }
};

fn validManagedFileProofInput(ticket: kernel_owner_abi.BorrowedBytes, secret: kernel_owner_abi.BorrowedBytes) bool {
    return ticket.ptr != null and ticket.len != 0 and ticket.len <= managed_file_wire.max_ticket_bytes and
        secret.ptr != null and secret.len >= 32 and secret.len <= 4096;
}

fn managedFileNode(request: *const kernel_owner_abi.ManagedFilePrepareRequest) ?managed_file_replica.Node {
    if (!validManagedFileProofInput(request.ticket, request.operator_secret)) return null;
    for ([_]kernel_owner_abi.BorrowedBytes{ request.replica_root, request.primary_keyring_registry, request.field_keyring }) |path| {
        if (path.ptr == null or path.len == 0 or path.len >= std.fs.max_path_bytes or
            std.mem.indexOfScalar(u8, path.slice(), 0) != null) return null;
    }
    return .{
        .node_id = request.node_id,
        .store_id = request.store_id,
        .replica_root_dir = request.replica_root.slice(),
        .registry = .{ .directory = request.primary_keyring_registry.slice() },
    };
}

pub fn managedFilePrepare(
    request: *const kernel_owner_abi.ManagedFilePrepareRequest,
    out_receipt: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_receipt.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.has_selection_generation > 1) return .invalid_argument;
    const node = managedFileNode(request) orelse return .invalid_argument;
    const context = asStorageOwnerContext(request.context) orelse return .invalid_argument;
    context.acquire();
    defer context.release();
    const io = context.backend_runtime.ptr().filesystemIo() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable);
    const a = std.heap.c_allocator;
    const parsed = record_reader.parseFromSlice(managed_file_wire.Ticket, a, request.ticket.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    const receipt = managed_file_replica.prepareManagedFileWithKeyring(a, io, node, parsed.value, request.operator_secret.slice(), request.field_keyring.slice(), if (request.has_selection_generation == 1) request.selection_generation else null) catch |err| return storageOwnerStatusFromError(err);
    return metadataProjectionJson(a, out_receipt, receipt);
}

fn openManagedFileHandle(request: *const kernel_owner_abi.ManagedFilePrepareRequest, context: *StorageOwnerContext, open_node: managed_file_replica.Node, grant_secret: ?[]const u8, checkpoint_path: ?[]const u8, incoming: ?[]const u8) !*ManagedFileHandle {
    context.acquire();
    errdefer context.release();
    const io = context.backend_runtime.ptr().filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const a = std.heap.c_allocator;
    const ticket = try record_reader.parseFromSlice(managed_file_wire.Ticket, a, request.ticket.slice(), .{});
    defer ticket.deinit();
    const approval = if (incoming) |bytes|
        try record_reader.parseFromSlice(managed_file_replica.IncomingAuthorization, a, bytes, .{ .duplicate_field_behavior = .@"error" })
    else
        null;
    defer if (approval) |parsed| parsed.deinit();
    const handle = try a.create(ManagedFileHandle);
    errdefer a.destroy(handle);
    var node = open_node;
    node.replica_root_dir = try a.dupe(u8, open_node.replica_root_dir);
    errdefer a.free(node.replica_root_dir);
    const owner = try managed_file_replica.ManagedFileOwner.open(a, io, node, ticket.value, request.operator_secret.slice(), request.field_keyring.slice(), .{
        .grant_secret = grant_secret,
        .create_if_missing = checkpoint_path == null,
        .checkpoint_path = checkpoint_path,
        .incoming = if (approval) |*parsed| &parsed.value else null,
    });
    // The mounted providers retain their selected paths. Subsequent proof
    // requests only reload the enrolled signer from the owned replica root.
    node.registry = .{};
    handle.* = .{ .owner = owner, .context = context, .node = node };
    return handle;
}

pub fn managedFileOpen(request: *const kernel_owner_abi.ManagedFilePrepareRequest, out_owner: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    return managedFileOpenImpl(request, null, null, out_owner);
}

pub fn managedFileOpenWithGrant(request: *const kernel_owner_abi.ManagedFilePrepareRequest, grant_secret: kernel_owner_abi.BorrowedBytes, out_owner: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out_owner.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (grant_secret.ptr == null or grant_secret.len < 32 or grant_secret.len > 4096) return .invalid_argument;
    return managedFileOpenImpl(request, grant_secret.slice(), null, out_owner);
}

pub fn managedFileOpenCheckpoint(request: *const kernel_owner_abi.ManagedFilePrepareRequest, path: kernel_owner_abi.BorrowedBytes, grant_secret: kernel_owner_abi.BorrowedBytes, out_owner: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out_owner.* = null;
    if (!validCheckpointPath(path) or (grant_secret.len != 0 and (grant_secret.ptr == null or grant_secret.len < 32 or grant_secret.len > 4096))) return .invalid_argument;
    return managedFileOpenImpl(request, if (grant_secret.len == 0) null else grant_secret.slice(), path.slice(), out_owner);
}

fn managedFileOpenImpl(request: *const kernel_owner_abi.ManagedFilePrepareRequest, grant_secret: ?[]const u8, checkpoint_path: ?[]const u8, out_owner: *?*anyopaque) kernel_owner_abi.Status {
    out_owner.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.has_selection_generation != 0 or request.selection_generation != 0) return .invalid_argument;
    var input = request.*;
    const Reservation = managed_file_replica.IncomingAuthorization;
    const limit: usize = if (checkpoint_path != null and grant_secret == null) Reservation.max_reopen_bytes else managed_file_wire.max_ticket_bytes;
    if (input.ticket.ptr == null or input.ticket.len == 0 or input.ticket.len > limit) return .invalid_argument;
    const bytes = input.ticket.slice();
    const incoming: ?[]const u8 = if (std.mem.indexOfScalar(u8, bytes, 0)) |end| auth: {
        // A private reopen accepts no caller-selected grant. The storage
        // owner rechecks the complete reservation and the private path.
        if (checkpoint_path == null or grant_secret != null or end == 0 or end > managed_file_wire.max_ticket_bytes)
            return .invalid_argument;
        const approval = bytes[end + 1 ..];
        if (approval.len == 0 or approval.len > Reservation.max_bytes or std.mem.indexOfScalar(u8, approval, 0) != null)
            return .invalid_argument;
        input.ticket = .fromSlice(bytes[0..end]);
        break :auth approval;
    } else null;
    const node = managedFileNode(&input) orelse return .invalid_argument;
    const context = asStorageOwnerContext(input.context) orelse return .invalid_argument;
    out_owner.* = openManagedFileHandle(&input, context, node, grant_secret, checkpoint_path, incoming) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileAcknowledge(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileAcknowledgeRequest, out_receipt: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_receipt.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!validManagedFileProofInput(request.ticket, request.operator_secret)) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    const a = std.heap.c_allocator;
    const ticket = record_reader.parseFromSlice(managed_file_wire.Ticket, a, request.ticket.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer ticket.deinit();
    const receipt = handle.owner.acknowledgment(handle.node, ticket.value, request.operator_secret.slice(), request.selection_generation) catch |err| return storageOwnerStatusFromError(err);
    return metadataProjectionJson(a, out_receipt, receipt);
}

pub fn managedFileAdvanceGrant(owner: ?*anyopaque, revision: u64) callconv(.c) kernel_owner_abi.Status {
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.advanceGrantRevision(revision) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileAuthorizeRows(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileAuthorizeRowsRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.command.ptr == null or request.command.len == 0 or request.token.ptr == null or request.token.len == 0)
        return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.authorizeRows(request.token.slice(), request.command.slice()) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileApplyRows(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileApplyRowsRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.command.ptr == null or request.command.len == 0 or request.term == 0 or request.index == 0)
        return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.applyRows(request.term, request.index, request.command.slice()) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileApplyVersionedRows(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileApplyRowsRequest, durable_applied: u64, out_result: *kernel_owner_abi.ManagedFileApplyResult) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.command.ptr == null or request.command.len == 0 or request.term == 0 or request.index == 0)
        return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    const result = handle.owner.applyVersionedRows(request.term, request.index, request.command.slice(), durable_applied) catch |err| return storageOwnerStatusFromError(err);
    out_result.* = .{ .digest = result.digest, .outcome = if (result.outcome) |outcome| @backingInt(outcome) else 0 };
    return .ok;
}

pub fn managedFileAppliedReceipt(owner: ?*anyopaque, out_receipt: *kernel_owner_abi.ManagedFileAppliedReceipt) callconv(.c) kernel_owner_abi.Status {
    out_receipt.* = .{};
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    const receipt = (handle.owner.appliedReceipt() catch |err| return storageOwnerStatusFromError(err)) orelse return .ok;
    out_receipt.* = .{ .term = receipt.term, .index = receipt.index };
    if (receipt.proof) |proof| out_receipt.proof = .{ .digest = proof.digest, .outcome = @backingInt(proof.outcome) };
    return .ok;
}

pub fn managedFileCopyArchive(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileArchiveRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if ((request.term == 0) != (request.index == 0) or request.destination.ptr == null or
        request.destination.len == 0 or request.destination.len >= std.fs.max_path_bytes or
        request.operator_secret.ptr == null or request.operator_secret.len < 32 or request.operator_secret.len > 4096)
        return .invalid_argument;
    const destination = request.destination.slice();
    if (!std.fs.path.isAbsolute(destination) or std.mem.indexOfScalar(u8, destination, 0) != null) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.copyArchive(request.operator_secret.slice(), destination, if (request.index == 0) null else .{
        .term = request.term,
        .index = request.index,
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

fn validCheckpointPath(path: kernel_owner_abi.BorrowedBytes) bool {
    return path.ptr != null and path.len != 0 and path.len < std.fs.max_path_bytes and std.fs.path.isAbsolute(path.slice()) and
        std.mem.indexOfScalar(u8, path.slice(), 0) == null;
}

fn checkpointRequestError(request: kernel_owner_abi.ManagedFileCheckpointRequest) ?kernel_owner_abi.Status {
    const archive = request.archive;
    if (archive.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if ((archive.term == 0) != (archive.index == 0) or archive.operator_secret.ptr == null or
        archive.operator_secret.len < 32 or archive.operator_secret.len > 4096) return .invalid_argument;
    if (!validCheckpointPath(archive.destination) or !validCheckpointPath(request.snapshot_keyring)) return .invalid_argument;
    return null;
}

pub fn managedFileExportCheckpoint(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileCheckpointRequest) callconv(.c) kernel_owner_abi.Status {
    if (checkpointRequestError(request.*)) |status| return status;
    const archive = request.archive;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.exportCheckpoint(archive.operator_secret.slice(), archive.destination.slice(), if (archive.index == 0) null else .{
        .term = archive.term,
        .index = archive.index,
    }, .{
        .group = request.group_id,
        .term = request.cut_term,
        .index = request.cut_index,
        .donor = request.donor,
        .cohort = request.cohort,
    }, .{
        .scope = request.snapshot_scope,
        .keyring_path = request.snapshot_keyring.slice(),
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileStageCheckpoint(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileStageCheckpointRequest) callconv(.c) kernel_owner_abi.Status {
    return managedFileStageCheckpointImpl(owner, request, null);
}

pub fn managedFileStageInheritedCheckpoint(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileStageCheckpointRequest, wrapping_digest: *const [32]u8) callconv(.c) kernel_owner_abi.Status {
    return managedFileStageCheckpointImpl(owner, request, wrapping_digest.*);
}

fn managedFileStageCheckpointImpl(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileStageCheckpointRequest, inherited_digest: ?[32]u8) kernel_owner_abi.Status {
    const checkpoint = request.checkpoint;
    if (checkpointRequestError(checkpoint)) |status| return status;
    const archive = checkpoint.archive;
    if (!validCheckpointPath(request.primary_path) or request.primary_bytes == 0 or (archive.index == 0 and request.receipt_proof.outcome != 0)) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    const outcome_type = @import("antfly_local_sources").storage_managed_operation.Outcome;
    const outcome = if (request.receipt_proof.outcome == 0) null else (std.enums.fromInt(outcome_type, request.receipt_proof.outcome) orelse return .invalid_argument);
    handle.owner.stageCheckpoint(archive.operator_secret.slice(), archive.destination.slice(), request.primary_path.slice(), .{
        .bytes = request.primary_bytes,
        .sha256 = request.primary_sha256,
    }, if (archive.index == 0) null else .{
        .position = .{ .term = archive.term, .index = archive.index },
        .command_digest = request.receipt_proof.digest,
        .conditional_outcome = outcome,
    }, .{
        .group = checkpoint.group_id,
        .term = checkpoint.cut_term,
        .index = checkpoint.cut_index,
        .donor = checkpoint.donor,
        .cohort = checkpoint.cohort,
    }, .{
        .scope = checkpoint.snapshot_scope,
        .keyring_path = checkpoint.snapshot_keyring.slice(),
    }, inherited_digest) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileImportLearner(request: *const kernel_owner_abi.ManagedFilePrepareRequest, incoming: *const kernel_owner_abi.ManagedFileIncomingRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.has_selection_generation != 0 or request.selection_generation != 0 or
        !validCheckpointPath(incoming.root) or !validCheckpointPath(incoming.primary_path) or !validCheckpointPath(incoming.snapshot_registry) or
        incoming.authorization.ptr == null or incoming.authorization.len == 0 or incoming.authorization.len > managed_file_replica.IncomingAuthorization.max_bytes or
        incoming.sealed_manifest.ptr == null or incoming.sealed_manifest.len == 0 or
        incoming.sealed_manifest.len > @import("raft_engine").runtime.storage_iface.SnapshotArtifact.max_application_manifest_bytes)
        return .invalid_argument;
    var node = managedFileNode(request) orelse return .invalid_argument;
    node.snapshot_registry = .{ .directory = incoming.snapshot_registry.slice() };
    const context = asStorageOwnerContext(request.context) orelse return .invalid_argument;
    context.acquire();
    defer context.release();
    const io = context.backend_runtime.ptr().filesystemIo() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable);
    const a = std.heap.c_allocator;
    const ticket = record_reader.parseFromSlice(managed_file_wire.Ticket, a, request.ticket.slice(), .{ .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(err);
    defer ticket.deinit();
    const authorization = record_reader.parseFromSlice(managed_file_replica.IncomingAuthorization, a, incoming.authorization.slice(), .{ .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(err);
    defer authorization.deinit();
    node.importIncomingPrimary(a, io, ticket.value, request.operator_secret.slice(), request.field_keyring.slice(), &authorization.value, incoming.root.slice(), incoming.sealed_manifest.slice(), incoming.primary_path.slice()) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileStageRotation(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileStageRotationRequest) callconv(.c) kernel_owner_abi.Status {
    const checkpoint = request.checkpoint;
    if (checkpointRequestError(checkpoint)) |status| return status;
    const archive = checkpoint.archive;
    // The sealed manifest supplies the primary receipt.
    if (archive.term != 0 or archive.index != 0 or request.sequence == 0 or
        !validCheckpointPath(request.primary_path) or request.ticket.ptr == null or request.sealed_manifest.ptr == null or
        request.file_key_id.ptr == null or request.field_key_id.ptr == null) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.stageAuthorizedRotation(archive.operator_secret.slice(), request.ticket.slice(), .{
        .sequence = request.sequence,
        .cut = .{
            .group = checkpoint.group_id,
            .term = checkpoint.cut_term,
            .index = checkpoint.cut_index,
            .donor = checkpoint.donor,
            .cohort = checkpoint.cohort,
        },
        .sealed_manifest = request.sealed_manifest.slice(),
        .primary_path = request.primary_path.slice(),
        .destination = archive.destination.slice(),
        .transfer_keys = .{ .scope = checkpoint.snapshot_scope, .keyring_path = checkpoint.snapshot_keyring.slice() },
        .file_key_id = request.file_key_id.slice(),
        .field_key_id = request.field_key_id.slice(),
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileVerifyCheckpoint(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileVerifyCheckpointRequest, out_receipt: *kernel_owner_abi.ManagedFileAppliedReceipt) callconv(.c) kernel_owner_abi.Status {
    return managedFileVerifyCheckpointImpl(owner, request, .none, out_receipt);
}

pub fn managedFileVerifyInheritedCheckpoint(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileVerifyCheckpointRequest, wrapping_digest: *const [32]u8, out_receipt: *kernel_owner_abi.ManagedFileAppliedReceipt) callconv(.c) kernel_owner_abi.Status {
    return managedFileVerifyCheckpointImpl(owner, request, .{ .require_digest = wrapping_digest.* }, out_receipt);
}

pub fn managedFileVerifyRotation(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileVerifyRotationRequest, out_receipt: *kernel_owner_abi.ManagedFileAppliedReceipt) callconv(.c) kernel_owner_abi.Status {
    const max = @import("antfly_local_sources").common_secret_contract.max_identity_bytes;
    if (request.file_key_id.ptr == null or request.field_key_id.ptr == null or
        request.file_key_id.len == 0 or request.file_key_id.len > max or
        request.field_key_id.len == 0 or request.field_key_id.len > max)
    {
        out_receipt.* = .{};
        return .invalid_argument;
    }
    return managedFileVerifyCheckpointImpl(owner, &request.checkpoint, .{ .require_ids = .{ .file = request.file_key_id.slice(), .field = request.field_key_id.slice() } }, out_receipt);
}

fn managedFileVerifyCheckpointImpl(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileVerifyCheckpointRequest, wrapping: managed_file_replica.ReplicaCheckpointWrapping, out_receipt: *kernel_owner_abi.ManagedFileAppliedReceipt) kernel_owner_abi.Status {
    out_receipt.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!validCheckpointPath(request.path) or request.operator_secret.ptr == null or request.operator_secret.len < 32 or request.operator_secret.len > 4096) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    const receipt = (handle.owner.verifyCheckpoint(request.operator_secret.slice(), request.path.slice(), wrapping) catch |err| return storageOwnerStatusFromError(err)) orelse return .ok;
    out_receipt.* = .{ .term = receipt.term, .index = receipt.index };
    if (receipt.proof) |proof| out_receipt.proof = .{ .digest = proof.digest, .outcome = @backingInt(proof.outcome) };
    return .ok;
}

pub fn managedFileRequireWrappingDigest(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileWrappingDigestRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.operator_secret.ptr == null or request.operator_secret.len < 32 or request.operator_secret.len > 4096) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    handle.owner.requireWrappingDigest(request.operator_secret.slice(), request.digest) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn managedFileRead(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileReadRequest, out_row: *kernel_owner_abi.ManagedFileReadResult) callconv(.c) kernel_owner_abi.Status {
    return managedFileReadImpl(owner, request, out_row, null);
}

pub fn managedFileReadOperation(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileOperationReadRequest, result: *kernel_owner_abi.ManagedFileOperationReadResult) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.token.ptr == null or request.token.len == 0 or request.applied_index == 0) return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    const operation = @import("antfly_local_sources").storage_managed_operation.Operation.decode(&request.operation) catch |err|
        return storageOwnerStatusFromError(err);
    const observation = handle.owner.readOperation(request.token.slice(), operation, request.applied_index) catch |err|
        return storageOwnerStatusFromError(err);
    observation.encode(&result.bytes);
    return .ok;
}

pub fn managedFileReadVersioned(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileReadRequest, out_row: *kernel_owner_abi.ManagedFileReadResult, out_version: *kernel_owner_abi.ManagedFileReadVersion) callconv(.c) kernel_owner_abi.Status {
    out_version.* = .{};
    return managedFileReadImpl(owner, request, out_row, out_version);
}

fn managedFileReadImpl(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileReadRequest, out_row: *kernel_owner_abi.ManagedFileReadResult, out_version: ?*kernel_owner_abi.ManagedFileReadVersion) kernel_owner_abi.Status {
    out_row.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.decrypt > 1 or request.token.ptr == null or request.token.len == 0 or request.key.ptr == null or request.key.len == 0 or request.key.len > 1024 or
        request.has_execution_deadline > 1 or (request.has_execution_deadline == 0 and request.execution_deadline_ns != 0) or
        (request.cancellation_ctx == null) != (request.cancellation_fn == null) or (request.checkpoint_fn != null and request.cancellation_fn == null))
        return .invalid_argument;
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    var cancellation = ownerCancellation(request);
    if (request.checkpoint_fn != null) cancellation.check_fn = struct {
        fn check(raw: *const anyopaque) !void {
            const control: *const kernel_owner_abi.ManagedFileReadRequest = @ptrCast(@alignCast(raw));
            try kernel_error_identity.statusToError(control.checkpoint_fn.?(control.cancellation_ctx));
        }
    }.check;
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
        .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else null,
        .cancellation = cancellation,
    };
    const a = std.heap.c_allocator;
    const row = (handle.owner.readRow(a, request.token.slice(), request.key.slice(), request.decrypt == 1, out_version != null, &context) catch |err|
        return storageOwnerStatusFromError(err)) orelse return .ok;
    if (out_version) |version| if (row.version) |observed| {
        version.* = .{ .present = 1, .value = observed };
    };
    out_row.found = 1;
    out_row.json = .{ .ptr = if (row.json.bytes.len != 0) row.json.bytes.ptr else null, .len = row.json.bytes.len };
    if (row.private_value) |value| {
        out_row.has_private_value = 1;
        out_row.private_value = .{ .ptr = if (value.bytes.len != 0) value.bytes.ptr else null, .len = value.bytes.len };
    }
    return .ok;
}

pub fn managedFileReadResultDestroy(out_row: *kernel_owner_abi.ManagedFileReadResult) callconv(.c) void {
    for ([_]*kernel_owner_abi.OwnedBytes{ &out_row.json, &out_row.private_value }) |buffer| {
        std.crypto.secureZero(u8, @constCast(buffer.slice()));
        storageOwnerBufferDestroy(buffer);
    }
    out_row.* = .{};
}

const ManagedRangeTable = @import("antfly_local_sources").storage_lite_protected_documents.ColumnTable;
const ManagedRangeHandle = struct {
    owner: *ManagedFileHandle,
    cursor: *ManagedRangeTable.RangeCursor,
    failed: bool = false,
};

fn validRangeBytes(value: kernel_owner_abi.BorrowedBytes, max: u64) bool {
    return value.len <= max and (value.len == 0 or value.ptr != null);
}

pub fn managedFileOpenRange(owner: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileRangeRequest, out_cursor: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out_cursor.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const max_fields = @import("antfly_local_sources").storage_lite_protected_documents.definition.max_protected_fields;
    if (request.token.ptr == null or request.token.len == 0 or request.lower_inclusive > 1 or request.upper_inclusive > 1 or
        !validRangeBytes(request.lower, 1024) or !validRangeBytes(request.upper, 1024) or
        request.private_count > max_fields or (request.private_count != 0 and request.private_columns == null) or
        request.project_public > 1 or request.public_count > ManagedRangeTable.RangeOptions.max_public_columns or
        (request.public_count != 0 and (request.project_public == 0 or request.public_columns == null)) or
        (request.public_count == 0 and request.public_columns != null) or
        !validRangeBytes(request.candidate_column, 256) or request.candidate_descending > 1 or
        (request.candidate_count == 0 and (request.candidate_column.len != 0 or request.candidate_descending != 0)) or
        (request.candidate_count != 0 and (request.candidate_column.len == 0 or
            request.candidate_count > ManagedRangeTable.RangeOptions.Candidates.max_rows or
            request.public_primary_key_count != 0 or request.private_count == 0)) or
        request.public_primary_key_count > ManagedRangeTable.RangeOptions.max_public_keys or
        (request.public_primary_key_count != 0 and request.public_primary_keys == null) or
        request.condition_count > ManagedRangeTable.RangeOptions.max_conditions or (request.condition_count != 0 and request.conditions == null)) return .invalid_argument;
    const parent: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return .invalid_argument));
    var columns: [max_fields][]const u8 = undefined;
    const requested = columns[0..request.private_count];
    if (request.private_columns) |names| for (names[0..requested.len], requested) |name, *out| {
        if (name.len == 0 or !validRangeBytes(name, 1024)) return .invalid_argument;
        out.* = name.slice();
    };
    var projected: [ManagedRangeTable.RangeOptions.max_public_columns][]const u8 = undefined;
    const public_columns = projected[0..request.public_count];
    if (request.public_columns) |input| for (input[0..public_columns.len], public_columns) |name, *out| {
        if (name.len == 0 or !validRangeBytes(name, 1024)) return .invalid_argument;
        out.* = name.slice();
    };
    var keys: [ManagedRangeTable.RangeOptions.max_public_keys][]const u8 = undefined;
    const public_keys = keys[0..request.public_primary_key_count];
    if (request.public_primary_keys) |input| for (input[0..public_keys.len], public_keys) |key, *out| {
        if (key.len == 0 or !validRangeBytes(key, 1024)) return .invalid_argument;
        out.* = key.slice();
    };
    if (!ManagedRangeTable.RangeOptions.validPublicKeys(public_keys)) return .invalid_argument;
    const Condition = ManagedRangeTable.RangeOptions.Condition;
    var budget: ManagedRangeTable.RangeOptions.PredicateBudget = .{};
    var conditions: [ManagedRangeTable.RangeOptions.max_conditions]Condition = undefined;
    const filters = conditions[0..request.condition_count];
    if (request.conditions) |input| for (input[0..filters.len], filters) |condition, *out| {
        if (condition.column.len == 0 or !validRangeBytes(condition.column, 1024) or
            !validRangeBytes(condition.collation, 1024) or !validRangeBytes(condition.text, budget.remaining) or
            !budget.charge(condition.column.len, condition.collation.len, condition.text.len)) return .invalid_argument;
        out.* = .{
            .column = condition.column.slice(),
            .collation = if (condition.collation.len != 0) condition.collation.slice() else null,
            .op = std.enums.fromInt(@FieldType(Condition, "op"), condition.comparison) orelse return .invalid_argument,
            .value = switch (condition.value) {
                .null => .null,
                .text => .{ .string = condition.text.slice() },
                .integer => .{ .integer = condition.integer },
                .boolean => .{ .boolean = switch (condition.integer) {
                    0 => false,
                    1 => true,
                    else => return .invalid_argument,
                } },
                _ => return .invalid_argument,
            },
        };
    };
    const a = std.heap.c_allocator;
    const cursor = parent.owner.openRange(request.token.slice(), .{
        .lower = if (request.lower.len != 0) .{ .key = request.lower.slice(), .inclusive = request.lower_inclusive != 0 } else null,
        .upper = if (request.upper.len != 0) .{ .key = request.upper.slice(), .inclusive = request.upper_inclusive != 0 } else null,
        .private_columns = requested,
        .public_columns = if (request.project_public != 0) public_columns else null,
        .conditions = filters,
        .public_primary_keys = public_keys,
        .public_candidates = if (request.candidate_count == 0) null else .{
            .column = request.candidate_column.slice(),
            .descending = request.candidate_descending == 1,
            .count = request.candidate_count,
        },
    }) catch |err| return storageOwnerStatusFromError(err);
    const handle = a.create(ManagedRangeHandle) catch {
        cursor.close();
        return .out_of_memory;
    };
    _ = parent.refs.fetchAdd(1, .monotonic);
    handle.* = .{ .owner = parent, .cursor = cursor };
    out_cursor.* = handle;
    return .ok;
}

pub fn managedFileRangePosition(cursor: ?*anyopaque, out: *kernel_owner_abi.ManagedFileRangePosition) callconv(.c) kernel_owner_abi.Status {
    const handle: *ManagedRangeHandle = @ptrCast(@alignCast(cursor orelse return .invalid_argument));
    out.* = if (handle.cursor.orderedApplyReceipt()) |position| .{ .term = position.term, .index = position.index } else .{};
    return .ok;
}

pub fn managedFileRangeNext(cursor: ?*anyopaque, request: *const kernel_owner_abi.ManagedFileRangeBudget, context: ?*anyopaque, consume: kernel_owner_abi.ManagedFileRangeConsumeFn) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.token.ptr == null or request.token.len == 0) return .invalid_argument;
    const handle: *ManagedRangeHandle = @ptrCast(@alignCast(cursor orelse return .invalid_argument));
    if (handle.failed) return .invalid_argument;
    const a = std.heap.c_allocator;
    var page = handle.cursor.next(a, request.token.slice(), .{
        .rows = request.rows,
        .records = request.records,
        .output_bytes = request.output_bytes,
        .target_bytes = request.target_bytes,
        .time_ns = request.time_ns,
    }) catch |err| return switch (err) {
        error.InvalidProtectedRangeCursor, error.InvalidRelationalRowsBudget => .invalid_argument,
        else => storageOwnerStatusFromError(err),
    };
    defer page.deinit(a);
    const rows = a.alloc(kernel_owner_abi.ManagedFileRangeRow, page.rows.len) catch {
        handle.failed = true;
        return .out_of_memory;
    };
    defer a.free(rows);
    for (page.rows, rows) |entry, *out| {
        out.* = .{
            .key = .fromSlice(entry.key),
            .version = entry.version,
            .public_json = .fromSlice(entry.row.public_json),
        };
        if (entry.row.private_value) |value| {
            out.has_private_value = 1;
            out.private_value = .fromSlice(value.bytes);
        }
    }
    const status = consume(context, if (rows.len == 0) null else rows.ptr, @intCast(rows.len), @intFromBool(page.more), &.{
        .records_examined = page.work.records_examined,
        .primary_lookups = page.work.primary_lookups,
        .public_scores = page.work.public_scores,
        .projected_bytes = page.work.projected_bytes,
    });
    if (status != .ok) handle.failed = true;
    return status;
}

pub fn managedFileRangeClose(cursor: ?*anyopaque) callconv(.c) void {
    const handle: *ManagedRangeHandle = @ptrCast(@alignCast(cursor orelse return));
    handle.cursor.close();
    handle.owner.release();
    std.heap.c_allocator.destroy(handle);
}

pub fn managedFileClose(owner: ?*anyopaque) callconv(.c) void {
    const handle: *ManagedFileHandle = @ptrCast(@alignCast(owner orelse return));
    handle.release();
}

fn openDataApplyStore(
    request: *const kernel_owner_abi.DataApplyOpenRequest,
    managed: ?*const kernel_owner_abi.ManagedDataApplyOpenRequest,
    scoped: ?*const kernel_owner_abi.ScopedDataApplyOpenRequest,
    out_store: *?*anyopaque,
) kernel_owner_abi.Status {
    out_store.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (managed) |keys| {
        if (keys.require_existing > 1 or (keys.wrapping_key_id.len != 0 and
            (keys.wrapping_key_id.ptr == null or keys.wrapping_key_id.len > @import("antfly_local_sources").common_secret_contract.max_identity_bytes))) return .invalid_argument;
        if (keys.group_id == 0 and (scoped == null or !std.mem.allEqual(u8, &keys.node_scope, 0))) return .invalid_argument;
    }
    if (request.native_source_delegate > 1) return .invalid_argument;
    const root_dir = request.root_dir.slice();
    if (root_dir.len == 0) return .invalid_argument;
    const alloc = std.heap.c_allocator;
    const context = asStorageOwnerContext(request.context);
    if (context) |value| value.acquire();
    var context_borrowed = context != null;
    defer if (context_borrowed) context.?.release();
    const cfg: data_raft_apply.RaftApplyStoreConfig = .{
        .create_if_missing = if (managed) |keys| keys.require_existing == 0 else true,
        .wrapping_key_id = if (managed) |keys| if (keys.wrapping_key_id.len != 0) keys.wrapping_key_id.slice() else null else null,
        .root_dir = root_dir,
        .no_sync = request.no_sync != 0,
        .read_only = request.read_only != 0,
        .native_source_delegate = request.native_source_delegate != 0,
        .resource_manager = if (context) |value| &value.resources.resource_manager else null,
        .backend_runtime = if (context) |value| value.backend_runtime.ptr() else null,
        .io = if (context) |value| value.backend_runtime.ptr().filesystemIo() else null,
    };
    const handle = alloc.create(DataApplyStoreHandle) catch return .out_of_memory;
    const store = (if (scoped) |keys| blk: {
        const transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring = .{
            .scope = keys.snapshot_scope,
            .keyring_path = keys.snapshot_keyring_path.slice(),
        };
        if (keys.managed.group_id == 0)
            break :blk data_raft_apply.RaftApplyStore.initNodeWithSnapshot(alloc, cfg, if (keys.managed.keyring_path.len == 0) null else keys.managed.keyring_path.slice(), transfer);
        break :blk data_raft_apply.RaftApplyStore.initManagedKeyringWithSnapshot(alloc, cfg, keys.managed.group_id, keys.managed.node_scope, keys.managed.keyring_path.slice(), transfer);
    } else if (managed) |keys|
        data_raft_apply.RaftApplyStore.initManagedKeyring(alloc, cfg, keys.group_id, keys.node_scope, keys.keyring_path.slice())
    else
        data_raft_apply.RaftApplyStore.init(alloc, cfg)) catch |err| {
        alloc.destroy(handle);
        return storageOwnerStatusFromError(err);
    };
    handle.* = .{
        .alloc = alloc,
        .store = store,
        .context = context,
    };
    context_borrowed = false;
    out_store.* = handle;
    return .ok;
}

pub fn dataApplyStoreClose(store_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asDataApplyStore(store_ptr) orelse return;
    const alloc = handle.alloc;
    const context = handle.context;
    handle.store.deinit();
    handle.* = undefined;
    alloc.destroy(handle);
    if (context) |value| value.release();
}

pub fn dataApplyStoreApplyBatch(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyBatchRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    handle.store.snapshotBuilder().applyBatch(.{
        .group_id = request.group_id,
        .commit_index = request.commit_index,
        .entries_bytes = request.entries.slice(),
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn dataApplyStoreIdentifiedEntry(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyIdentifiedRequest,
    out_result: *kernel_owner_abi.DataApplyIdentifiedResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.group_id == 0 or request.term == 0 or request.index == 0 or
        request.entry.ptr == null or request.entry.len == 0 or
        request.entry.len > data_raft_projection_wire.max_committed_entry_bytes or
        !std.mem.allEqual(u8, &request._reserved, 0)) return .invalid_argument;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const entry: raft_engine.core.Entry = .{
        .term = request.term,
        .index = request.index,
        .data = @constCast(request.entry.slice()),
    };
    switch (request.operation) {
        0 => {
            if (!std.mem.allEqual(u8, &request.result, 0)) return .invalid_argument;
            const decision = handle.store.inspectIdentifiedRows(request.group_id, entry) catch |err|
                return storageOwnerStatusFromError(err);
            switch (decision) {
                .execute => {},
                .replay => |value| {
                    out_result.decision = 1;
                    out_result.result = value.bytes;
                },
                .durable => |value| {
                    out_result.decision = 2;
                    out_result.result = value.bytes;
                },
                .reject => |value| {
                    out_result.decision = 3;
                    out_result.result = value.bytes;
                },
            }
        },
        1 => handle.store.completeIdentifiedRows(request.group_id, entry, .{ .bytes = request.result }) catch |err|
            return storageOwnerStatusFromError(err),
        else => return .invalid_argument,
    }
    return .ok;
}

pub fn dataApplyStoreBuildSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupRequest,
    out_snapshot: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_snapshot.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const snapshot = handle.store.snapshotBuilder().buildSnapshot(handle.alloc, request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    out_snapshot.* = .{
        .ptr = if (snapshot.len == 0) null else snapshot.ptr,
        .len = @intCast(snapshot.len),
    };
    return .ok;
}

pub fn dataApplyStoreInstallSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplySnapshotRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const installed = handle.store.snapshotBuilder().installSnapshot(
        handle.alloc,
        request.group_id,
        request.commit_index,
        request.snapshot.slice(),
    ) catch |err| return storageOwnerStatusFromError(err);
    if (!installed) return .internal;
    return .ok;
}

pub fn dataApplyStoreStageCohort(store_ptr: ?*anyopaque, request: *const kernel_owner_abi.DataApplyStageCohortRequest) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!validCheckpointPath(request.projection) or request.group_id == 0 or request.term == 0 or request.index == 0 or request.projection_bytes == 0)
        return .invalid_argument;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    handle.store.stageCohortProjection(handle.alloc, request.group_id, .{ .term = request.term, .index = request.index }, request.projection.slice(), request.projection_bytes, request.projection_sha256) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn dataApplyStorePrepareSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return dataApplyStorePrepareSnapshotImpl(store_ptr, request, out_prepared);
}

pub fn dataApplyStorePinSnapshot(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return dataApplyStorePrepareSnapshotImpl(store_ptr, request, out_prepared);
}

fn awaitingQuePaxaSnapshotBarrier(backend: ?TableDirectoryKeys.Backend, portable: bool, native: bool, version: u16) bool {
    return backend == .quepaxa and portable and native and
        version < @import("../common/data_raft_protocol.zig").quepaxa_portable_native_snapshot_protocol_version;
}

test "only protected QuePaxa native handoff waits for the portable snapshot barrier" {
    const required = @import("../common/data_raft_protocol.zig").quepaxa_portable_native_snapshot_protocol_version;
    try std.testing.expect(awaitingQuePaxaSnapshotBarrier(.quepaxa, true, true, required - 1));
    try std.testing.expect(!awaitingQuePaxaSnapshotBarrier(.quepaxa, true, true, required));
    try std.testing.expect(!awaitingQuePaxaSnapshotBarrier(.raft, true, true, required - 1));
    try std.testing.expect(!awaitingQuePaxaSnapshotBarrier(null, true, true, required - 1));
    try std.testing.expect(!awaitingQuePaxaSnapshotBarrier(.quepaxa, false, true, required - 1));
    try std.testing.expect(!awaitingQuePaxaSnapshotBarrier(.quepaxa, true, false, required - 1));
}

fn dataApplyStorePrepareSnapshotImpl(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyPrepareSnapshotRequest,
    out_prepared: *?*anyopaque,
) kernel_owner_abi.Status {
    out_prepared.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const retain = kernel_owner_abi.DataApplyPrepareSnapshotRequest.retain_source_history;
    const portable = kernel_owner_abi.DataApplyPrepareSnapshotRequest.quepaxa_portable_native;
    if (request.flags & ~(retain | portable) != 0 or
        (request.flags & portable != 0 and request.flags & retain == 0)) return .invalid_argument;
    const prepared = handle.store.prepareSnapshotHandle(request.group_id, request.applied_index) catch |err|
        return storageOwnerStatusFromError(err);
    const value = prepared orelse return .ok;
    const backend: ?TableDirectoryKeys.Backend = if (handle.context) |context| if (context.table_directory_keys) |keys| keys.backend else null else null;
    // Use the pinned projection's protocol. Before activation, a sealed peer
    // can offer its complete WAL, but cannot export the protected primary.
    // Returning no pin also leaves mandatory snapshot requests unavailable.
    if (awaitingQuePaxaSnapshotBarrier(backend, request.flags & portable != 0, value.requires_native, value.group_protocol_version)) {
        value.destroy();
        return .ok;
    }
    const owned = handle.alloc.create(DataApplyPreparedSnapshotHandle) catch {
        value.destroy();
        return .out_of_memory;
    };
    owned.* = .{ .prepared = value, .portable_backend = if (backend == .raft) .raft else if (request.flags & portable != 0) .quepaxa else null };
    out_prepared.* = owned;
    return .ok;
}

pub fn dataApplyPreparedSnapshotMaterialize(
    prepared_ptr: ?*anyopaque,
    out_result: *kernel_owner_abi.DataApplyPreparedSnapshotResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    const handle = asDataApplyPreparedSnapshot(prepared_ptr) orelse return .invalid_argument;
    if (handle.materialized) return .invalid_argument;
    const materialized = handle.prepared.materializeFile(std.heap.c_allocator) catch |err|
        return storageOwnerStatusFromError(err);
    handle.materialized = true;
    out_result.* = .{
        .path = .{
            .ptr = if (materialized.path.len == 0) null else materialized.path.ptr,
            .len = @intCast(materialized.path.len),
        },
        .size = materialized.size,
        .application_manifest = .{ .ptr = if (materialized.application_manifest.len == 0) null else materialized.application_manifest.ptr, .len = @intCast(materialized.application_manifest.len) },
    };
    return .ok;
}

pub fn dataApplyPreparedSnapshotCancel(prepared_ptr: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const handle = asDataApplyPreparedSnapshot(prepared_ptr) orelse return .invalid_argument;
    handle.prepared.cancel();
    return .ok;
}

pub fn dataApplyPreparedSnapshotDestroy(prepared_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asDataApplyPreparedSnapshot(prepared_ptr) orelse return;
    handle.prepared.destroy();
    std.heap.c_allocator.destroy(handle);
}

pub fn dataApplyStoreLatest(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupRequest,
    out_result: *kernel_owner_abi.DataApplyLatestResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const latest = handle.store.latestBatch(request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    const value = latest orelse return .ok;
    out_result.* = .{
        .present = 1,
        .commit_index = value.commit_index,
        .entry_count = @intCast(value.entry_count),
        .normal_entry_count = @intCast(value.normal_entry_count),
        .admin_entry_count = @intCast(value.admin_entry_count),
        .last_entry_term = value.last_entry_term,
        .last_entry_index = value.last_entry_index,
    };
    return .ok;
}

pub fn dataApplyStoreLatestForTransition(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupRequest,
    out_result: *kernel_owner_abi.DataApplyLatestResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const latest = handle.store.latestBatchForTransition(request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    out_result.* = dataApplyLatestResult(latest);
    return .ok;
}

pub fn dataApplyStoreRaftBatchProtocolVersion(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupRequest,
    out_version: *u16,
) callconv(.c) kernel_owner_abi.Status {
    out_version.* = 0;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    out_version.* = handle.store.raftBatchProtocolVersionForRequest(request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn dataApplyStoreLegacyBatchAdmission(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupRequest,
    out_version: *u16,
    out_admitted: *u8,
) callconv(.c) kernel_owner_abi.Status {
    out_version.* = 0;
    out_admitted.* = 0;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.group_id == 0 or request._reserved0 != 0) return .invalid_argument;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    out_version.* = handle.store.legacyBatchProtocolVersionForRequest(request.group_id) catch |err| switch (err) {
        error.TopologyChanged => return .ok,
        else => return storageOwnerStatusFromError(err),
    };
    out_admitted.* = 1;
    return .ok;
}

pub fn dataApplyStoreProjection(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyProjectionRequest,
    out_result: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.expected.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const alloc = handle.alloc;
    const encoded = switch (request.kind) {
        .prepare_native_return, .verify_staged_native_return => blk: {
            const verify = request.kind == .verify_staged_native_return;
            if (request.group_id == 0 or request.after_sequence < 2 or (request.through_sequence != 0) != verify or
                request.after_key.ptr == null or request.after_key.len == 0 or
                request.after_key.len > @import("../data/native_raft_return.zig").TransferRequest.max_metadata or
                (verify and request.after_key.len != data_raft_projection_wire.ReturnVerification.encodedLen(true)) or
                request.range_start.ptr == null or request.range_start.len == 0 or
                request.range_start.len > @import("../replication/return_image.zig").max_staged_snapshot_bytes or
                request.range_end.ptr == null or request.range_end.len == 0 or
                request.range_end.len > @import("../replication/return_image.zig").max_manifest_bytes or
                request.max_entries != 0 or request.max_bytes != 0 or
                !std.meta.eql(request.expected, kernel_owner_abi.DataApplyLatestResult{}) or
                !std.mem.allEqual(u8, &request.root_incarnation_le, 0)) return .invalid_argument;
            break :blk protectedNativeReturn(handle, request) catch |err| {
                if (verify) return encodeRaftReturnProjectionFailure(alloc, out_result, err);
                return storageOwnerStatusFromError(err);
            };
        },
        .statement_baseline => blk: {
            if (request.group_id == 0 or !std.meta.eql(request.*, kernel_owner_abi.DataApplyProjectionRequest{
                .kind = .statement_baseline,
                .group_id = request.group_id,
            })) return .invalid_argument;
            break :blk handle.store.installedStatementRouteBytes(alloc, request.group_id) catch |err| switch (err) {
                error.MissingTimelineBaseline => return .ok,
                else => return storageOwnerStatusFromError(err),
            };
        },
        .statement_route, .statement_predecessor, .check_statement_successor => blk: {
            if (request.after_key.ptr == null or request.after_key.len == 0 or
                request.after_key.len > @import("../data/statement_entry.zig").max_bytes or
                !std.meta.eql(request.*, kernel_owner_abi.DataApplyProjectionRequest{
                    .kind = request.kind,
                    .group_id = request.group_id,
                    .after_sequence = request.after_sequence,
                    .through_sequence = request.through_sequence,
                    .after_key = request.after_key,
                })) return .invalid_argument;
            if (request.kind == .check_statement_successor) {
                handle.store.checkStatementHandoff(alloc, request.group_id, request.through_sequence, request.after_sequence, request.after_key.slice()) catch |err| return storageOwnerStatusFromError(err);
                return .ok;
            }
            break :blk handle.store.projectStatementEntry(alloc, request.group_id, request.through_sequence, request.after_sequence, request.after_key.slice(), if (request.kind == .statement_predecessor) .predecessor else .route) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .verify_native_raft_import => blk: {
            if (request.group_id == 0 or request.after_sequence == 0 or request.after_key.ptr == null or request.after_key.len != 32 or
                request.through_sequence != 0 or request.max_entries != 0 or request.max_bytes != 0 or
                !std.meta.eql(request.expected, kernel_owner_abi.DataApplyLatestResult{}) or
                !std.mem.allEqual(u8, &request.root_incarnation_le, 0) or
                !std.meta.eql(request.range_start, kernel_owner_abi.BorrowedBytes{}) or
                !std.meta.eql(request.range_end, kernel_owner_abi.BorrowedBytes{})) return .invalid_argument;
            const origin = request.after_key.slice()[0..32].*;
            handle.store.verifyNativeRaftImportOrigin(request.group_id, request.after_sequence, origin) catch |err|
                return encodeRaftReturnProjectionFailure(alloc, out_result, err);
            verifyImportedNativePrimary(alloc, &handle.store, request.group_id, origin) catch |err|
                return encodeRaftReturnProjectionFailure(alloc, out_result, err);
            break :blk alloc.dupe(u8, &.{@backingInt(data_raft_projection_wire.ReturnStatus.ok)}) catch return .out_of_memory;
        },
        .verify_raft_return_receipts, .verify_native_raft_return, .raft_return_receipt => blk: {
            const protected = request.kind == .verify_native_raft_return and handle.store.snapshot_authority != null;
            const expected_len = if (request.kind == .raft_return_receipt)
                data_raft_projection_wire.ReturnLookup.encoded_len
            else
                data_raft_projection_wire.ReturnVerification.encodedLen(protected);
            if (request.group_id == 0 or request.after_key.ptr == null or request.after_key.len != expected_len or
                request.max_entries != 0 or request.max_bytes != 0 or
                !std.meta.eql(request.expected, kernel_owner_abi.DataApplyLatestResult{}) or
                !std.mem.allEqual(u8, &request.root_incarnation_le, 0) or
                !std.meta.eql(request.range_start, kernel_owner_abi.BorrowedBytes{}) or
                !std.meta.eql(request.range_end, kernel_owner_abi.BorrowedBytes{})) return .invalid_argument;

            if (request.kind != .raft_return_receipt) {
                if (request.after_sequence == 0) return .invalid_argument;
                const approval = data_raft_projection_wire.ReturnVerification.decode(request.after_key.slice(), protected) catch return .invalid_argument;
                const required = handle.store.verifyRaftReturnReceipts(request.group_id, request.after_sequence, approval.plan, request.through_sequence, approval.expected_receipts) catch |err|
                    return encodeRaftReturnProjectionFailure(alloc, out_result, err);
                if (request.kind == .verify_native_raft_return) {
                    if (!handle.store.native_source_delegate) return encodeRaftReturnProjectionFailure(alloc, out_result, error.WrongHandoffApplication);
                    const floor = required orelse return encodeRaftReturnProjectionFailure(alloc, out_result, error.MissingHandoffOrigin);
                    verifyReturnedNativePrimary(alloc, handle, request.group_id, floor) catch |err|
                        return encodeRaftReturnProjectionFailure(alloc, out_result, err);
                }
                break :blk alloc.dupe(u8, &.{@backingInt(data_raft_projection_wire.ReturnStatus.ok)}) catch return .out_of_memory;
            }

            if (request.after_sequence != 0 or request.through_sequence != 0) return .invalid_argument;
            const lookup = data_raft_projection_wire.ReturnLookup.decode(request.after_key.slice()) catch return .invalid_argument;
            const found = handle.store.raftReturnReceiptMatching(alloc, request.group_id, lookup.plan, lookup.request, lookup.match) catch |err|
                return encodeRaftReturnProjectionFailure(alloc, out_result, err);
            const receipt = found orelse return .ok;
            defer receipt.deinit(alloc);
            const value: data_raft_projection_wire.ReturnReceipt = .{
                .index = receipt.index,
                .outcome = receipt.outcome()[0..4].*,
                .fingerprint = receipt.fingerprint,
            };
            if (lookup.match == .history) break :blk alloc.dupe(u8, &value.encodeHistory()) catch return .out_of_memory;
            break :blk alloc.dupe(u8, &value.encode()) catch return .out_of_memory;
        },
        .compact_snapshot_history => {
            if (request.group_id == 0 or request.after_sequence == 0 or request.after_sequence > request.through_sequence or
                request.max_entries != 0 or request.max_bytes != 0 or !std.meta.eql(request.expected, kernel_owner_abi.DataApplyLatestResult{}) or
                !std.mem.allEqual(u8, &request.root_incarnation_le, 0) or request.range_start.len != 0 or
                request.range_end.len != 0 or request.after_key.len != 0 or request.range_start.ptr != null or
                request.range_end.ptr != null or request.after_key.ptr != null) return .invalid_argument;
            if (handle.context) |context| if (context.table_directory_keys) |keys| {
                if (keys.backend == .quepaxa) return .invalid_argument;
            };
            handle.store.compactSnapshotHistory(request.group_id, request.after_sequence, request.through_sequence) catch |err|
                return storageOwnerStatusFromError(err);
            return .ok;
        },
        .quepaxa_work_assignment => blk: {
            const assignment = handle.store.workAssignment(request.group_id) catch |err| return storageOwnerStatusFromError(err);
            if (assignment) |holder| break :blk alloc.dupe(u8, &holder.encode()) catch |err| return storageOwnerStatusFromError(err);
            return .ok;
        },
        .committed_normal_entry => blk: {
            if (request.max_entries != 0 or !std.meta.eql(request.expected, kernel_owner_abi.DataApplyLatestResult{}) or
                !std.mem.allEqual(u8, &request.root_incarnation_le, 0) or request.range_start.len != 0 or
                request.range_end.len != 0 or request.after_key.len != 0 or request.range_start.ptr != null or
                request.range_end.ptr != null or request.after_key.ptr != null) return .invalid_argument;
            const maximum = std.math.cast(usize, request.max_bytes) orelse return .invalid_argument;
            break :blk handle.store.committedNormalEntry(alloc, request.group_id, request.through_sequence, request.after_sequence, maximum) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .merge_membership => blk: {
            const value = handle.store.observeMergeMembership(alloc, request.group_id) catch |err|
                return storageOwnerStatusFromError(err);
            break :blk std.json.Stringify.valueAlloc(alloc, value, .{}) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .topology_rejection => blk: {
            const value = handle.store.topologyRejection(alloc, request.group_id, request.after_sequence) catch |err|
                return storageOwnerStatusFromError(err);
            break :blk std.json.Stringify.valueAlloc(alloc, value, .{}) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .current_merge_source => blk: {
            const value = handle.store.currentMergeSourceState(alloc, request.group_id) catch |err|
                return storageOwnerStatusFromError(err);
            break :blk std.json.Stringify.valueAlloc(alloc, value, .{}) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .current_merge_receiver => blk: {
            var value = handle.store.currentMergeReceiverState(alloc, request.group_id) catch |err|
                return storageOwnerStatusFromError(err);
            defer if (value) |*state| state.deinit(alloc);
            break :blk std.json.Stringify.valueAlloc(alloc, value, .{}) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .observe_split_control => blk: {
            var observation = handle.store.observeSplitControl(alloc, request.group_id) catch |err|
                return storageOwnerStatusFromError(err);
            defer observation.deinit(alloc);
            break :blk data_raft_projection_wire.encodeSplitControlAlloc(alloc, observation) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .observe_batch_admission => blk: {
            if (request.group_id == 0 or !std.meta.eql(request.*, kernel_owner_abi.DataApplyProjectionRequest{
                .kind = .observe_batch_admission,
                .group_id = request.group_id,
            })) return .invalid_argument;
            var observation = handle.store.observeBatchAdmission(alloc, request.group_id) catch |err|
                return storageOwnerStatusFromError(err);
            defer observation.deinit(alloc);
            break :blk observation.encode(alloc) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .current_range => blk: {
            const byte_range = handle.store.currentRange(alloc, request.group_id) catch |err|
                return storageOwnerStatusFromError(err);
            defer {
                if (byte_range.start.len > 0) alloc.free(@constCast(byte_range.start));
                if (byte_range.end.len > 0) alloc.free(@constCast(byte_range.end));
            }
            break :blk data_raft_projection_wire.encodeRangeAlloc(alloc, byte_range) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .group_state_page, .group_state_keys_page => blk: {
            const max_entries = std.math.cast(usize, request.max_entries) orelse return .invalid_argument;
            const max_bytes = std.math.cast(usize, request.max_bytes) orelse return .invalid_argument;
            if (max_entries == 0 or max_bytes == 0) return .invalid_argument;
            var page = (if (request.kind == .group_state_keys_page) handle.store.groupStateKeysPageInRange(
                alloc,
                request.group_id,
                .{ .start = request.range_start.slice(), .end = request.range_end.slice() },
                if (request.after_key.len == 0) null else request.after_key.slice(),
                max_entries,
                max_bytes,
            ) else handle.store.groupStatePageInRange(
                alloc,
                request.group_id,
                .{ .start = request.range_start.slice(), .end = request.range_end.slice() },
                if (request.after_key.len == 0) null else request.after_key.slice(),
                max_entries,
                max_bytes,
            )) catch |err| return storageOwnerStatusFromError(err);
            defer page.deinit(alloc);
            break :blk data_raft_projection_wire.encodeGroupStatePageAlloc(alloc, page) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .split_deltas_page => blk: {
            const max_entries = std.math.cast(usize, request.max_entries) orelse return .invalid_argument;
            const max_bytes = std.math.cast(usize, request.max_bytes) orelse return .invalid_argument;
            if (max_entries == 0 or max_bytes == 0) return .invalid_argument;
            const deltas = handle.store.listSplitDeltasPage(
                alloc,
                request.group_id,
                request.after_sequence,
                request.through_sequence,
                max_entries,
                max_bytes,
            ) catch |err| return storageOwnerStatusFromError(err);
            defer antfly.shard.freeDeltas(alloc, deltas);
            break :blk data_raft_projection_wire.encodeSplitDeltasAlloc(alloc, deltas) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .capture_verified_handoff_metadata => blk: {
            const expected = (dataApplyExpectedBatch(request.expected) catch return .invalid_argument) orelse
                return .invalid_argument;
            const root_incarnation = std.mem.readInt(u128, &request.root_incarnation_le, .little);
            const handoff = handle.store.captureVerifiedSplitHandoffMetadataAtRootIncarnation(
                alloc,
                request.group_id,
                expected,
                root_incarnation,
            ) catch |err| return storageOwnerStatusFromError(err);
            const value = handoff orelse return .not_found;
            defer antfly.data_snapshot.freeHandoffMetadata(alloc, value);
            break :blk data_raft_projection_wire.encodeHandoffMetadataAlloc(alloc, value) catch |err|
                return storageOwnerStatusFromError(err);
        },
    };
    out_result.* = .{
        .ptr = if (encoded.len == 0) null else encoded.ptr,
        .len = @intCast(encoded.len),
    };
    return .ok;
}

const native_import_origin_filename = "antfly-quepaxa-import-origin.v1";

fn nativeImportOriginRecord(origin: [32]u8, root_incarnation: u128) [48]u8 {
    var bytes: [48]u8 = undefined;
    bytes[0..32].* = origin;
    std.mem.writeInt(u128, bytes[32..48], root_incarnation, .little);
    return bytes;
}

fn persistNativeImportOrigin(alloc: std.mem.Allocator, io: std.Io, db: *const db_mod.DB, origin: [32]u8) !void {
    const path = try std.fs.path.join(alloc, &.{ db.core.path, native_import_origin_filename });
    defer alloc.free(path);
    const file = try std.Io.Dir.cwd().createFile(io, path, .{ .exclusive = true });
    defer file.close(io);
    try file.writeStreamingAll(io, &nativeImportOriginRecord(origin, db.root_incarnation));
    try file.sync(io);
    try fs_paths.syncDirPortable(io, db.core.path);
}

fn verifyImportedNativePrimary(alloc: std.mem.Allocator, store: *data_raft_apply.RaftApplyStore, group: u64, origin: [32]u8) !void {
    const path = try backup_restore.groupDbPathFromReplicaRoot(alloc, store.root_dir, group);
    defer alloc.free(path);
    try checkNativeImportPrimary(alloc, store, path, origin, false);
}

fn checkNativeImportPrimary(alloc: std.mem.Allocator, store: *data_raft_apply.RaftApplyStore, path: []const u8, origin: [32]u8, allow_missing: bool) !void {
    const io = if (store.backend_runtime) |runtime|
        runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable
    else
        std.Options.debug_io;
    std.Io.Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => if (allow_missing) return else return error.MissingHandoffOrigin,
        else => return err,
    };
    var db = db_mod.DB.open(alloc, path, .{
        .backend_runtime = store.backend_runtime,
        .resource_manager = store.resource_manager,
        .open_mode = .query_readonly,
        .primary_only_readonly = true,
        .start_index_workers = false,
        .start_optional_runtimes = false,
    }) catch |err| switch (err) {
        error.FileNotFound => if (allow_missing) return else return error.MissingHandoffOrigin,
        else => return err,
    };
    defer db.close();
    const proof_path = try std.fs.path.join(alloc, &.{ db.core.path, native_import_origin_filename });
    defer alloc.free(proof_path);
    var buffer: [49]u8 = undefined;
    const proof = std.Io.Dir.cwd().readFile(io, proof_path, &buffer) catch |err| switch (err) {
        error.FileNotFound => return error.ConflictingHandoff,
        else => return err,
    };
    if (!std.mem.eql(u8, proof, &nativeImportOriginRecord(origin, db.root_incarnation)))
        return error.ConflictingHandoff;
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(path) orelse ".");
}

const ReturnCheckpointReader = struct {
    request: *const kernel_owner_abi.DataApplyReturnCheckpoint,
    remaining: u64,
    interface: std.Io.Reader,

    fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *@This() = @alignCast(@fieldParentPtr("interface", r));
        if (self.remaining == 0) return error.EndOfStream;
        if (limit == .nothing) return 0;
        var block: [16 * 1024]u8 = undefined;
        const n: usize = @intCast(@min(self.remaining, limit.sliceConst(&block).len));
        const count = self.request.read.?(self.request.context, &block, n);
        if (count == 0 or count > n) return error.ReadFailed;
        try w.writeAll(block[0..count]);
        self.remaining -= count;
        return count;
    }
};

pub fn dataApplyVerifyReturnCheckpoint(store: ?*anyopaque, request: *const kernel_owner_abi.DataApplyReturnCheckpoint) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store) orelse return .invalid_argument;
    const payload = @import("../raft/storage/snapshot_payload_store.zig");
    if (request.group_id == 0 or request.index == 0 or request.term == 0 or
        request.payload_len == 0 or request.payload_len > payload.max_payload_bytes or request.read == null or request.context == null or
        request.manifest.ptr == null or request.manifest.len == 0 or request.manifest.len > payload.max_application_manifest_bytes)
        return .invalid_argument;
    switch (request.kind) {
        .native_return => if (request.cut < 2 or request.index <= request.cut or std.mem.allEqual(u8, &request.plan, 0))
            return .invalid_argument,
        .directory => if (request.cut != 0 or !std.mem.allEqual(u8, &request.plan, 0) or !std.mem.allEqual(u8, &request.expected_receipts, 0))
            return .invalid_argument,
        else => return .invalid_argument,
    }
    const keys = protectedReturnKeys(handle) catch |err| return storageOwnerStatusFromError(err);
    const authority = handle.store.snapshot_authority.?;
    var buffer: [16 * 1024]u8 = undefined;
    var input: ReturnCheckpointReader = .{
        .request = request,
        .remaining = request.payload_len,
        .interface = .{ .vtable = &.{ .stream = ReturnCheckpointReader.stream }, .buffer = &buffer, .seek = 0, .end = 0 },
    };
    const io = keys.mount.keyring.io;
    const verification = switch (request.kind) {
        .native_return => authority.verifyReturnTransfer(handle.alloc, io, request.group_id, request.cut, request.plan, request.index, request.term, &input.interface, request.manifest.slice(), request.payload_len, request.expected_receipts),
        .directory => authority.verifyDirectoryTransfer(handle.alloc, io, request.group_id, request.index, request.term, &input.interface, request.manifest.slice(), request.payload_len),
        else => unreachable,
    };
    verification catch |err| return storageOwnerStatusFromError(err);
    if (input.remaining != 0 or input.interface.seek != input.interface.end) return storageOwnerStatusFromError(error.InvalidSnapshot);
    return .ok;
}

fn protectedReturnKeys(handle: *DataApplyStoreHandle) !TableDirectoryKeys {
    const ctx = handle.context orelse return error.UnsupportedRaftReturnHost;
    const keys = ctx.table_directory_keys orelse return error.UnsupportedRaftReturnHost;
    if (!handle.store.native_source_delegate or handle.store.no_sync or handle.store.managed_keys == null or
        handle.store.snapshot_authority == null or keys.backend != .raft) return error.UnsupportedRaftReturnHost;
    return keys;
}

fn protectedNativeReturn(handle: *DataApplyStoreHandle, request: *const kernel_owner_abi.DataApplyProjectionRequest) ![]u8 {
    const alloc = handle.alloc;
    const keys = try protectedReturnKeys(handle);
    const authority = handle.store.snapshot_authority.?;
    const image = @import("../replication/return_image.zig").Image{ .bytes = request.range_start.slice(), .manifest = request.range_end.slice() };
    const transfer = @import("../data/storage/native_return_transfer.zig");
    if (request.kind == .verify_staged_native_return) {
        const approval = try data_raft_projection_wire.ReturnVerification.decode(request.after_key.slice(), true);
        try transfer.verifyStaged(alloc, authority, request.group_id, request.after_sequence, request.through_sequence, approval.plan, image, approval.expected_receipts.?);
        return alloc.dupe(u8, &.{@backingInt(data_raft_projection_wire.ReturnStatus.ok)});
    }
    if (image.bytes.len > @import("../replication/return_image.zig").max_source_snapshot_bytes)
        return error.HandoffSnapshotTooLarge;
    const metadata = try std.json.parseFromSlice(@import("../data/native_raft_return.zig").TransferRequest, alloc, request.after_key.slice(), .{});
    defer metadata.deinit();
    const proof = metadata.value;
    if (proof.plan.target_group != request.group_id or proof.plan.cut != request.after_sequence)
        return error.InvalidHandoffPlan;
    const prepared = try transfer.derive(alloc, keys.mount.keyring.io, authority, proof.plan, proof.approved, image, proof.rows);
    defer prepared.deinit(alloc);
    return (data_raft_projection_wire.NativeReturn{ .term = prepared.term, .bytes = prepared.image.bytes, .manifest = prepared.image.manifest }).encode(alloc);
}

fn verifyReturnedNativePrimary(alloc: std.mem.Allocator, handle: *DataApplyStoreHandle, group: u64, requirement: @import("../data/storage/raft_return_receipts.zig").NativeRequirement) !void {
    const store = &handle.store;
    const path = try backup_restore.groupDbPathFromReplicaRoot(alloc, store.root_dir, group);
    defer alloc.free(path);
    const io = if (store.backend_runtime) |runtime|
        runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable
    else
        std.Options.debug_io;
    std.Io.Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return error.MissingHandoffOrigin,
        else => return err,
    };
    var options = db_mod.OpenOptions{
        .backend_runtime = store.backend_runtime,
        .resource_manager = store.resource_manager,
        .open_mode = .query_readonly,
        .primary_only_readonly = true,
        .start_index_workers = false,
        .start_optional_runtimes = false,
    };
    // Read-only recovery must open the recipient's enrolled primary. Never
    // create an enrollment marker, key or directory while attesting the floor.
    var scope: TableDirectoryKeys.Scope = undefined;
    const enrolled = try TableDirectoryKeys.enrolled(io, path);
    const mount = if (handle.context) |ctx| ctx.table_directory_keys else null;
    if (mount) |keys| {
        if (keys.backend != .raft or !enrolled or store.managed_keys == null or store.snapshot_authority == null)
            return error.UnsupportedRaftReturnHost;
        try keys.configure(path, group, &scope, &options);
    } else if (enrolled or store.managed_keys != null or store.snapshot_authority != null) return error.UnsupportedRaftReturnHost;
    var db = db_mod.DB.open(alloc, path, options) catch |err| switch (err) {
        error.FileNotFound => return error.MissingHandoffOrigin,
        else => return err,
    };
    defer db.close();
    const identity = antfly.capi_dependencies.storage_db_doc_identity;
    const stored = blk: {
        var state = try db.core.store.beginReadTxn();
        defer state.abort();
        break :blk (try identity.loadNamespaceTxn(&state)) orelse return error.MissingHandoffOrigin;
    };
    var namespace: [24]u8 = undefined;
    identity.encodeNamespace(&namespace, stored);
    const receipt = try db.orderedApplyReceipt();
    try requirement.require(namespace, if (receipt) |value| value.index else 0, if (receipt) |value| value.term else 0);
}

fn encodeRaftReturnProjectionFailure(alloc: std.mem.Allocator, out: *kernel_owner_abi.OwnedBytes, err: anyerror) kernel_owner_abi.Status {
    const status = data_raft_projection_wire.ReturnStatus.fromError(err) orelse return storageOwnerStatusFromError(err);
    const bytes = alloc.dupe(u8, &.{@backingInt(status)}) catch return .out_of_memory;
    out.* = .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) };
    return .ok;
}

pub fn dataApplyStoreReconcileOwner(
    store_ptr: ?*anyopaque,
    owner_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyReconcileRequest,
    out_result: *kernel_owner_abi.DataApplyReconcileResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version or
        request.expected.version != kernel_owner_abi.abi_version)
        return .invalid_abi;
    const apply_handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const owner = asHandle(owner_ptr) orelse return .invalid_argument;
    if (owner.storage_owner_group_id != request.group_id) return .invalid_argument;
    const max_entries = std.math.cast(usize, request.max_page_entries) orelse return .invalid_argument;
    const max_bytes = std.math.cast(usize, request.max_page_bytes) orelse return .invalid_argument;
    if (max_entries == 0 or max_bytes == 0) return .invalid_argument;
    if (request.capture_handoff > 1) return .invalid_argument;
    const capture_handoff = request.capture_handoff != 0;
    const expected = dataApplyExpectedBatch(request.expected) catch return .invalid_argument;
    if (capture_handoff and expected == null) return .invalid_argument;
    if (owner.db.hasTopologySensitiveTransactions() catch |err| return storageOwnerStatusFromError(err))
        return .transaction_topology_busy;
    const root_incarnation = owner.db.durableRootIncarnation() catch |err|
        return storageOwnerStatusFromError(err);
    const alloc = apply_handle.alloc;

    if (capture_handoff) {
        const handoff = apply_handle.store.captureVerifiedSplitHandoffMetadataAtRootIncarnation(
            alloc,
            request.group_id,
            expected.?,
            root_incarnation,
        ) catch |err| return storageOwnerStatusFromError(err);
        if (handoff) |value| {
            defer antfly.data_snapshot.freeHandoffMetadata(alloc, value);
            const encoded = data_raft_projection_wire.encodeHandoffMetadataAlloc(alloc, value) catch |err|
                return storageOwnerStatusFromError(err);
            out_result.* = .{
                .state = .handoff,
                .handoff_metadata = .{
                    .ptr = if (encoded.len == 0) null else encoded.ptr,
                    .len = @intCast(encoded.len),
                },
            };
            return .ok;
        }
    }

    const active_split = apply_handle.store.currentSplitState(alloc, request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    defer if (active_split) |state| antfly.data_snapshot.freeSplitState(alloc, state);
    const split_terminal = apply_handle.store.currentSplitTerminal(alloc, request.group_id) catch |err|
        return storageOwnerStatusFromError(err);
    defer if (split_terminal) |terminal| antfly.data_snapshot.freeSplitTerminal(alloc, terminal);
    var projected_range: ?data_raft_apply.AppliedDataRange = null;
    defer if (projected_range) |range| {
        if (range.start.len > 0) alloc.free(@constCast(range.start));
        if (range.end.len > 0) alloc.free(@constCast(range.end));
    };
    const byte_range = if (active_split) |state| blk: {
        const current = apply_handle.store.currentRange(alloc, request.group_id) catch |err|
            return storageOwnerStatusFromError(err);
        projected_range = current;
        break :blk data_raft_apply.AppliedDataRange{
            .start = current.start,
            .end = state.original_range_end,
        };
    } else if (split_terminal != null) blk: {
        // The replicated terminal owns the final range even while the physical
        // document delegate is still applying finalization after restart.
        const current = apply_handle.store.currentRange(alloc, request.group_id) catch |err|
            return storageOwnerStatusFromError(err);
        projected_range = current;
        break :blk current;
    } else owner.db.getRange();

    if (expected) |watermark| {
        const reconciled = apply_handle.store.reconcileGroupSnapshotFromAuthoritativeStoreAtRootIncarnation(
            alloc,
            request.group_id,
            watermark,
            root_incarnation,
            byte_range,
            owner.db.core.store,
            max_entries,
            max_bytes,
        ) catch |err| return storageOwnerStatusFromError(err);
        if (!reconciled) {
            out_result.state = .advanced;
            return .ok;
        }
        if (!capture_handoff) {
            out_result.state = .reconciled;
            return .ok;
        }
        const handoff = apply_handle.store.captureVerifiedSplitHandoffMetadataAtRootIncarnation(
            alloc,
            request.group_id,
            watermark,
            root_incarnation,
        ) catch |err| return storageOwnerStatusFromError(err);
        const value = handoff orelse {
            out_result.state = .advanced;
            return .ok;
        };
        defer antfly.data_snapshot.freeHandoffMetadata(alloc, value);
        const encoded = data_raft_projection_wire.encodeHandoffMetadataAlloc(alloc, value) catch |err|
            return storageOwnerStatusFromError(err);
        out_result.* = .{
            .state = .handoff,
            .handoff_metadata = .{
                .ptr = if (encoded.len == 0) null else encoded.ptr,
                .len = @intCast(encoded.len),
            },
        };
        return .ok;
    }
    const seeded = apply_handle.store.seedGroupSnapshotFromAuthoritativeStoreIfAbsent(
        alloc,
        request.group_id,
        root_incarnation,
        byte_range,
        owner.db.core.store,
        max_entries,
        max_bytes,
    ) catch |err| return storageOwnerStatusFromError(err);
    out_result.state = if (seeded) .reconciled else .advanced;
    return .ok;
}

pub fn dataApplyLatestResult(latest: ?data_raft_apply.AppliedDataBatch) kernel_owner_abi.DataApplyLatestResult {
    const value = latest orelse return .{};
    return .{
        .present = 1,
        .commit_index = value.commit_index,
        .entry_count = @intCast(value.entry_count),
        .normal_entry_count = @intCast(value.normal_entry_count),
        .admin_entry_count = @intCast(value.admin_entry_count),
        .last_entry_term = value.last_entry_term,
        .last_entry_index = value.last_entry_index,
    };
}

pub fn dataApplyExpectedBatch(value: kernel_owner_abi.DataApplyLatestResult) !?data_raft_apply.AppliedDataBatch {
    if (value.present == 0) return null;
    if (value.present != 1) return error.InvalidArgument;
    return .{
        .commit_index = value.commit_index,
        .entry_count = std.math.cast(usize, value.entry_count) orelse return error.InvalidArgument,
        .normal_entry_count = std.math.cast(usize, value.normal_entry_count) orelse return error.InvalidArgument,
        .admin_entry_count = std.math.cast(usize, value.admin_entry_count) orelse return error.InvalidArgument,
        .last_entry_term = value.last_entry_term,
        .last_entry_index = value.last_entry_index,
    };
}

pub fn dataApplyStoreRetainGroups(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupsRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const groups = request.slice() orelse return .invalid_argument;
    handle.store.retainActiveGroups(groups) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn dataApplyStoreBeginGroupTransition(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupsRequest,
    out_transition: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_transition.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    const groups = request.slice() orelse return .invalid_argument;
    var transition = handle.store.beginActiveGroupTransition(groups) catch |err|
        return storageOwnerStatusFromError(err);
    const owned = handle.alloc.create(DataApplyGroupTransitionHandle) catch {
        transition.deinit();
        return .out_of_memory;
    };
    owned.* = .{ .transition = transition };
    out_transition.* = owned;
    return .ok;
}

pub fn dataApplyStoreBeginStagedGroup(
    store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.DataApplyGroupRequest,
    out_transition: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_transition.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asDataApplyStore(store_ptr) orelse return .invalid_argument;
    if (request.group_id == 0) return .invalid_argument;
    const owned = handle.alloc.create(DataApplyGroupTransitionHandle) catch return .out_of_memory;
    const transition = handle.store.beginStagedGroup(request.group_id) catch |err| {
        handle.alloc.destroy(owned);
        return storageOwnerStatusFromError(err);
    };
    owned.* = .{ .transition = transition };
    out_transition.* = owned;
    return .ok;
}

pub fn dataApplyStoreCommitGroupTransition(
    transition_ptr: ?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    const handle = asDataApplyGroupTransition(transition_ptr) orelse return .invalid_argument;
    if (!handle.active or handle.transition.temporary) return .invalid_argument;
    handle.transition.commit();
    handle.active = false;
    return .ok;
}

pub fn dataApplyStoreAbortGroupTransition(
    transition_ptr: ?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    const handle = asDataApplyGroupTransition(transition_ptr) orelse return .invalid_argument;
    if (!handle.active) return .ok;
    handle.transition.abort();
    handle.active = false;
    return .ok;
}

pub fn dataApplyStoreDestroyGroupTransition(transition_ptr: ?*anyopaque) callconv(.c) void {
    const handle = asDataApplyGroupTransition(transition_ptr) orelse return;
    if (handle.active) handle.transition.abort();
    handle.transition.deinit();
    std.heap.c_allocator.destroy(handle);
}

pub fn releaseBorrowedTransitionOwner(_: *anyopaque) void {}

pub fn validateLocalTransitionOwner(
    handle: *const Handle,
    group_id: u64,
    table_name: []const u8,
    table_id: u64,
    shard_id: u64,
    range_id: u64,
    allow_same_table_identity: bool,
) !void {
    if (handle.storage_owner_group_id != group_id or
        !std.mem.eql(u8, handle.storage_owner_table_name orelse return error.InvalidArgument, table_name) or
        handle.storage_owner_path == null)
    {
        return error.InvalidArgument;
    }
    const identity = handle.db.core.identity_namespace;
    if (identity.table_id != table_id) return error.DocIdentityNamespaceMismatch;
    if (!allow_same_table_identity and
        (identity.shard_id != shard_id or identity.range_id != range_id))
    {
        return error.DocIdentityNamespaceMismatch;
    }
}

pub fn localTransitionIdentity(
    request: *const kernel_owner_abi.LocalTransitionRequest,
    target: bool,
) db_mod.DocIdentityNamespace {
    return .{
        .table_id = request.table_id,
        .shard_id = if (target) request.target_identity_shard_id else request.source_identity_shard_id,
        .range_id = if (target) request.target_identity_range_id else request.source_identity_range_id,
    };
}

pub fn localTransitionSplitResult(status: anytype) kernel_owner_abi.LocalTransitionResult {
    return .{
        .kind = .split,
        .phase = @fromBackingInt(@backingInt(status.phase)),
        .has_source_split_phase = @intFromBool(status.source_split_phase != null),
        .source_split_phase = if (status.source_split_phase) |phase| @backingInt(phase) else 0,
        .bootstrapped = @intFromBool(status.bootstrapped),
        .replay_required = @intFromBool(status.replay_required),
        .replay_caught_up = @intFromBool(status.replay_caught_up),
        .cutover_ready = @intFromBool(status.cutover_ready),
        .peer_ready_for_reads = @intFromBool(status.destination_ready_for_reads),
        .primary_delta_sequence = status.source_delta_sequence,
        .secondary_delta_sequence = status.dest_delta_sequence,
    };
}

pub fn localTransitionMergeResult(status: anytype) kernel_owner_abi.LocalTransitionResult {
    return .{
        .kind = .merge,
        .phase = @fromBackingInt(@backingInt(status.phase)),
        .bootstrapped = @intFromBool(status.bootstrapped),
        .replay_required = @intFromBool(status.replay_required),
        .replay_caught_up = @intFromBool(status.replay_caught_up),
        .cutover_ready = @intFromBool(status.cutover_ready),
        .peer_ready_for_reads = @intFromBool(status.receiver_ready_for_reads),
        .receiver_accepts_donor_range = @intFromBool(status.receiver_accepts_donor_range),
        .allow_doc_identity_reassignment = @intFromBool(status.allow_doc_identity_reassignment),
        .primary_group_id = status.donor_group_id,
        .secondary_group_id = status.receiver_group_id,
        .primary_delta_sequence = status.donor_delta_sequence,
        .secondary_delta_sequence = status.receiver_delta_sequence,
        .receiver_identity_table_id = status.receiver_identity_reassignment_namespace_table_id,
        .receiver_identity_shard_id = status.receiver_identity_reassignment_namespace_shard_id,
        .receiver_identity_range_id = status.receiver_identity_reassignment_namespace_range_id,
    };
}

/// Execute one complete local transition phase against two resident opaque DB
/// owners. No database, backend, or per-record representation crosses the ABI.
pub fn storageOwnerLocalTransition(
    primary_owner_ptr: ?*anyopaque,
    secondary_owner_ptr: ?*anyopaque,
    apply_store_ptr: ?*anyopaque,
    request: *const kernel_owner_abi.LocalTransitionRequest,
    out_result: *kernel_owner_abi.LocalTransitionResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.transition_id == 0 or request.primary_group_id == 0 or
        request.secondary_group_id == 0 or request.primary_group_id == request.secondary_group_id or
        request.table_id == 0 or request.table_name.slice().len == 0 or
        request.indexes_json.slice().len == 0 or request.allow_doc_identity_reassignment > 1 or
        request.has_source_range_end > 1)
    {
        return .invalid_argument;
    }
    const primary = asHandle(primary_owner_ptr) orelse return .invalid_argument;
    const secondary = asHandle(secondary_owner_ptr) orelse return .invalid_argument;
    const table_name = request.table_name.slice();
    const is_merge = switch (request.action) {
        .observe_merge,
        .accept_merge_receiver,
        .catch_up_merge_receiver,
        .finalize_merge,
        .rollback_merge,
        => true,
        else => false,
    };
    validateLocalTransitionOwner(
        primary,
        request.primary_group_id,
        table_name,
        request.table_id,
        request.source_identity_shard_id,
        request.source_identity_range_id,
        false,
    ) catch |err| return storageOwnerStatusFromError(err);
    validateLocalTransitionOwner(
        secondary,
        request.secondary_group_id,
        table_name,
        request.table_id,
        request.target_identity_shard_id,
        request.target_identity_range_id,
        is_merge and request.allow_doc_identity_reassignment != 0,
    ) catch |err| return storageOwnerStatusFromError(err);
    if ((primary.db.hasTopologySensitiveTransactions() catch |err|
        return storageOwnerStatusFromError(err)) or
        (secondary.db.hasTopologySensitiveTransactions() catch |err|
            return storageOwnerStatusFromError(err)))
    {
        return .transaction_topology_busy;
    }
    const primary_path = primary.storage_owner_path.?;
    const secondary_path = secondary.storage_owner_path.?;
    const apply_store = if (apply_store_ptr != null)
        &(asDataApplyStore(apply_store_ptr) orelse return .invalid_argument).store
    else
        null;
    const alloc = std.heap.c_allocator;

    switch (request.action) {
        .observe_split,
        .prepare_split_source,
        .start_split_source,
        .bootstrap_split_destination,
        .catch_up_split_destination,
        .finalize_split_source,
        .rollback_split,
        => {
            if (request.attempt_epoch == 0 or request.allow_doc_identity_reassignment != 0)
                return .invalid_argument;
            var runtime = raft_mod.SplitCoordinatorRuntime.init(alloc, .{
                .transition_id = request.transition_id,
                .attempt_epoch = request.attempt_epoch,
                .source_root_dir = primary_path,
                .dest_root_dir = secondary_path,
                .source_group_id = request.primary_group_id,
                .dest_group_id = request.secondary_group_id,
                .source_store = apply_store,
                .source_lease = .{
                    .db = &primary.db,
                    .ctx = primary,
                    .release_fn = releaseBorrowedTransitionOwner,
                },
                .dest = .{
                    .root_dir = secondary_path,
                    .db = .{ .identity_namespace = localTransitionIdentity(request, true) },
                },
                .dest_lease = .{
                    .db = &secondary.db,
                    .ctx = secondary,
                    .release_fn = releaseBorrowedTransitionOwner,
                },
            }) catch |err| return storageOwnerStatusFromError(err);
            defer runtime.deinit();
            const transition = runtime.runtime();
            switch (request.action) {
                .observe_split => {
                    const status = transition.observeStatus(
                        request.transition_id,
                        request.attempt_epoch,
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                    out_result.* = localTransitionSplitResult(status);
                },
                .prepare_split_source => _ = transition.prepareSource(
                    request.transition_id,
                    request.attempt_epoch,
                    request.primary_group_id,
                    request.secondary_group_id,
                    request.split_key.slice(),
                    if (request.has_source_range_end != 0) request.source_range_end.slice() else null,
                ) catch |err| return storageOwnerStatusFromError(err),
                .start_split_source => _ = transition.startSource(
                    request.transition_id,
                    request.attempt_epoch,
                    request.primary_group_id,
                    request.secondary_group_id,
                ) catch |err| return storageOwnerStatusFromError(err),
                .bootstrap_split_destination => _ = transition.bootstrapDestination(
                    request.transition_id,
                    request.attempt_epoch,
                    request.primary_group_id,
                    request.secondary_group_id,
                ) catch |err| return storageOwnerStatusFromError(err),
                .catch_up_split_destination => _ = transition.catchUpDestination(
                    request.transition_id,
                    request.attempt_epoch,
                    request.primary_group_id,
                    request.secondary_group_id,
                ) catch |err| return storageOwnerStatusFromError(err),
                .finalize_split_source => _ = transition.finalizeSource(
                    request.transition_id,
                    request.attempt_epoch,
                    request.primary_group_id,
                    request.secondary_group_id,
                ) catch |err| return storageOwnerStatusFromError(err),
                .rollback_split => _ = transition.rollbackSource(
                    request.transition_id,
                    request.attempt_epoch,
                    request.primary_group_id,
                    request.secondary_group_id,
                ) catch |err| return storageOwnerStatusFromError(err),
                else => unreachable,
            }
        },
        .observe_merge,
        .accept_merge_receiver,
        .catch_up_merge_receiver,
        .finalize_merge,
        .rollback_merge,
        => {
            var runtime = raft_mod.MergeCoordinatorRuntime.init(alloc, .{
                .donor_root_dir = primary_path,
                .receiver_root_dir = secondary_path,
                .donor_group_id = request.primary_group_id,
                .receiver_group_id = request.secondary_group_id,
                .donor_store = apply_store,
                .donor_lease = .{
                    .db = &primary.db,
                    .ctx = primary,
                    .release_fn = releaseBorrowedTransitionOwner,
                },
                .receiver = .{
                    .root_dir = secondary_path,
                    .db = .{
                        .identity_namespace = localTransitionIdentity(request, true),
                        .prefer_existing_identity_namespace = true,
                    },
                },
                .receiver_lease = .{
                    .db = &secondary.db,
                    .ctx = secondary,
                    .release_fn = releaseBorrowedTransitionOwner,
                },
                .receiver_identity_reassignment_namespace = localTransitionIdentity(request, true),
            }) catch |err| return storageOwnerStatusFromError(err);
            defer runtime.deinit();
            const transition = runtime.runtime();
            switch (request.action) {
                .observe_merge => {
                    const status = transition.observeStatus(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                    out_result.* = localTransitionMergeResult(status);
                },
                .accept_merge_receiver => {
                    if (request.allow_doc_identity_reassignment != 0) transition.recordDocIdentityReassignment(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                    transition.acceptReceiver(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                },
                .catch_up_merge_receiver => {
                    if (request.allow_doc_identity_reassignment != 0) transition.recordDocIdentityReassignment(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                    _ = transition.catchUpReceiver(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                },
                .finalize_merge => {
                    if (request.allow_doc_identity_reassignment != 0) transition.recordDocIdentityReassignment(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                    _ = transition.finalizeMerge(
                        request.primary_group_id,
                        request.secondary_group_id,
                    ) catch |err| return storageOwnerStatusFromError(err);
                },
                .rollback_merge => _ = transition.rollbackMerge(
                    request.primary_group_id,
                    request.secondary_group_id,
                ) catch |err| return storageOwnerStatusFromError(err),
                else => unreachable,
            }
        },
    }
    return .ok;
}

pub fn storageOwnerTargetAdvanced(
    ptr: *anyopaque,
    event: db_mod.QueryVisibilityEvent,
) void {
    const handle: *Handle = @ptrCast(@alignCast(ptr));
    forwardStorageVisibility(
        handle.alloc,
        handle.storage_owner_target_observer,
        handle.storage_owner_table_name orelse "",
        handle.storage_owner_group_id,
        event,
    );
}

fn forwardStorageVisibility(
    alloc: std.mem.Allocator,
    observer: kernel_owner_abi.TargetObserver,
    table_name: []const u8,
    group_id: u64,
    event: db_mod.QueryVisibilityEvent,
) void {
    if (event.change != .target_advanced) {
        // Artifact adoption can persist new repair work without a later
        // structural handoff. Queue it before publishing the status wake.
        if (observer.repair_debt) |notify| {
            if (event.repairDebt()) |edge|
                notify(observer.ctx, .fromSlice(table_name), group_id, @intFromBool(edge == .created));
        }
        // Activity is telemetry-only. Every durable visibility/publication
        // edge can change readiness and must wake a fresh owner observation.
        if (event.change != .activity) {
            if (observer.status_changed) |notify| notify(observer.ctx, .fromSlice(table_name));
        }
        return;
    }
    const notify = observer.notify orelse return;
    const identities_json = if (event.target_scope_known)
        std.json.Stringify.valueAlloc(alloc, event.target_indexes, .{}) catch null
    else
        null;
    defer if (identities_json) |json| alloc.free(json);
    notify(observer.ctx, .fromSlice(table_name), group_id, event.target_sequence orelse 0, @intFromBool(event.target_sequence != null), .fromSlice(identities_json orelse ""));
}

test "storage owner forwards durable repair intent before the status wake" {
    const Observer = struct {
        const Event = enum { created, observed, status };
        events: [8]Event = undefined,
        count: usize = 0,

        fn record(ptr: ?*anyopaque, name: kernel_owner_abi.BorrowedBytes, edge: Event) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            std.debug.assert(std.mem.eql(u8, name.slice(), "docs"));
            self.events[self.count] = edge;
            self.count += 1;
        }

        fn status(ptr: ?*anyopaque, name: kernel_owner_abi.BorrowedBytes) callconv(.c) void {
            record(ptr, name, .status);
        }

        fn repair(ptr: ?*anyopaque, name: kernel_owner_abi.BorrowedBytes, group: u64, created: u8) callconv(.c) void {
            std.debug.assert(group == 7001);
            record(ptr, name, if (created == 1) .created else .observed);
        }
    };
    var observer: Observer = .{};
    const target: kernel_owner_abi.TargetObserver = .{
        .ctx = &observer,
        .status_changed = Observer.status,
        .repair_debt = Observer.repair,
    };
    var event: db_mod.QueryVisibilityEvent = .{
        .change = .index_repair_pending,
        .repair = .{ .index_name = "body", .created = true, .revision = 1 },
    };
    forwardStorageVisibility(std.testing.allocator, target, "docs", 7001, event);
    event.repair.?.created = false;
    forwardStorageVisibility(std.testing.allocator, target, "docs", 7001, event);
    forwardStorageVisibility(std.testing.allocator, target, "docs", 7001, .{ .change = .index_repair_progress });
    forwardStorageVisibility(std.testing.allocator, target, "docs", 7001, .{ .change = .activity });
    forwardStorageVisibility(std.testing.allocator, target, "docs", 7001, .{ .change = .status });
    try std.testing.expectEqualSlices(Observer.Event, &.{ .created, .status, .observed, .status, .observed, .status, .status }, observer.events[0..observer.count]);
}

const OpeningLookupBridge = struct {
    const Observer = @typeInfo(@FieldType(db_mod.OpenOptions, "primary_open_observer")).optional.child;

    alloc: std.mem.Allocator,
    table: []const u8,
    observer: kernel_owner_abi.OpeningLookupObserver,
    reader: ?Observer.Reader = null,

    fn change(ptr: *anyopaque, reader: ?*const Observer.Reader) callconv(.c) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (reader) |available| {
            self.reader = available.*;
            self.observer.change.?(self.observer.ctx, self, lookup);
        } else {
            self.observer.change.?(self.observer.ctx, null, null);
            self.reader = null;
        }
    }

    fn lookup(ptr: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.VersionedOwnedBytes) callconv(.c) kernel_owner_abi.Status {
        out.* = .{};
        const self: *@This() = @ptrCast(@alignCast(ptr orelse return .invalid_argument));
        if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
        if (!std.mem.eql(u8, self.table, request.table_name.slice())) return .invalid_argument;
        const reader = self.reader orelse return storageOwnerStatusFromError(error.StorageReadTemporarilyUnavailable);
        var parsed = record_reader.parseFromSlice(table_reads_api.StorageKernelLookupWireRequest, self.alloc, request.request_json.slice(), .{}) catch return .invalid_argument;
        defer parsed.deinit();
        var result = (reader.lookup(self.alloc, parsed.value.key, parsed.value.options()) catch |err| return storageOwnerStatusFromError(err)) orelse return .not_found;
        defer result.deinit(self.alloc);
        const bytes = dupBytes(result.json) catch return .out_of_memory;
        out.* = .{ .buffer = .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) }, .version = result.version orelse 0 };
        return .ok;
    }
};

pub fn storageOwnerOpen(
    request: *const kernel_owner_abi.OpenRequest,
    out_owner: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    return storageOwnerOpenImpl(request, null, null, out_owner);
}

fn storageOwnerOpenImpl(
    request: *const kernel_owner_abi.OpenRequest,
    primary: ?*const kernel_owner_abi.NativePrimaryPrepareRequest,
    native_restore_plan: ?[32]u8,
    out_owner: *?*anyopaque,
) kernel_owner_abi.Status {
    out_owner.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.graph_replay) |replay| {
        if (request.historical_raft_apply != 2 or request.catalog_mode != .descriptor or
            request.has_identity_namespace != 1 or replay.index == 0 or replay.term == 0)
            return .invalid_argument;
        replay.covered = 0;
    }
    const lifetime_recovery = request.catalog_mode == .lifetime_recovery;
    const durable_catalog = switch (request.catalog_mode) {
        .descriptor => false,
        .durable_only, .lifetime_recovery => true,
        _ => return .invalid_argument,
    };
    if (request._reserved0 != 0 or !std.mem.allEqual(u8, &request._reserved1, 0) or
        !std.mem.allEqual(u8, &request._restore_reserved, 0) or request.replicated_leann > 1 or
        (request.replicated_leann != 0 and (request.online_source_authority != 1 or request.has_identity_namespace != 1))) return .invalid_argument;
    if (durable_catalog and !lifetime_recovery and (request.historical_raft_apply != 1 or request.has_identity_namespace != 1 or
        request.online_source_authority != 1 or request.dense_embedding_storage != .persisted or request.schema_json.len != 0 or request.indexes_json.len != 0 or
        request.restore_bootstrap_json.len != 0 or request.initial_child_bootstrap_json.len != 0 or
        request.has_initial_range != 0 or request.restore_cancel_recovery != 0 or request.restore_ha_replay != 0 or
        request.sql_persistence_json.len != 0 or request.sql_persistence_context_json.len != 0 or request.persistence_boot_json.len != 0)) return .invalid_argument;
    if (lifetime_recovery and (request.historical_raft_apply != 0 or request.has_identity_namespace != 1 or
        request.online_source_authority != 2 or request.dense_embedding_storage != .persisted or
        request.schema_json.len != 0 or request.indexes_json.len != 0 or request.restore_bootstrap_json.len != 0 or
        request.has_initial_range != 0 or
        request.restore_cancel_recovery != 0 or request.restore_ha_replay != 0 or request.sql_persistence_json.len == 0 or
        request.sql_persistence_context_json.len == 0 or request.persistence_boot_json.len == 0)) return .invalid_argument;
    const path = request.path.slice();
    const table_name = request.table_name.slice();
    if (path.len == 0 or table_name.len == 0) return .invalid_argument;

    const identity_namespace: ?db_mod.DocIdentityNamespace = if (request.has_identity_namespace != 0)
        .{
            .table_id = request.identity_table_id,
            .shard_id = request.identity_shard_id,
            .range_id = request.identity_range_id,
        }
    else
        null;
    const owner_context = asStorageOwnerContext(request.context);
    const alloc = if (owner_context) |context| context.alloc else std.heap.c_allocator;
    // A metadata restore intent can become visible before Raft bootstrap has
    // imported this replica. Do not create an empty DB and retain its reader
    // lease: that would prevent bootstrap from ever publishing the import.
    // Pin the validated generation until DB.open acquires its own read lease.
    var restore_io_impl: std.Io.Threaded = undefined;
    var owns_restore_io = false;
    defer if (owns_restore_io) restore_io_impl.deinit();
    var restore_lease: ?db_mod.generation_lifecycle.ReadLease = null;
    defer if (restore_lease) |*lease| lease.deinit();
    if (request.restore.required != 0) {
        const io = if (owner_context) |context|
            context.backend_runtime.ptr().filesystemIo() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable)
        else io: {
            restore_io_impl = std.Io.Threaded.init(alloc, .{});
            owns_restore_io = true;
            break :io restore_io_impl.io();
        };
        restore_lease = antfly.restore_admission.acquire(alloc, io, path, request.group_id, .{
            .backup_id = request.restore.backup_id.slice(),
            .location = request.restore.location.slice(),
            .snapshot_path = request.restore.snapshot_path.slice(),
            .artifact_sha256 = request.restore.artifact_sha256.slice(),
            .native_manifest_size_bytes = request.restore.native_manifest_size_bytes,
            .native_manifest_sha256 = request.restore.native_manifest_sha256.slice(),
        }) catch |err| return storageOwnerStatusFromError(err);
    }
    if ((request.target_observer.ctx != null) != request.target_observer.active())
        return .invalid_argument;
    const recovery_config = request.transaction_recovery;
    if ((recovery_config.timeline_ctx == null) != (recovery_config.enqueue_timeline_fn == null) or
        (recovery_config.enqueue_timeline_fn != null and (recovery_config.enabled == 0 or recovery_config.replicated_metadata == 0)))
        return .invalid_argument;
    if ((recovery_config.open_scope_fn == null) != (recovery_config.close_scope_fn == null) or
        (recovery_config.open_scope_fn != null and (recovery_config.enabled == 0 or recovery_config.replicated_metadata == 0)))
        return .invalid_argument;
    if (recovery_config.enabled != 0) {
        if (recovery_config.callback_ctx == null or recovery_config.resolve_participant_fn == null)
            return .invalid_argument;
        if (recovery_config.replicated_metadata != 0 and
            (recovery_config.owns_recovery_fn == null or
                recovery_config.acknowledge_participant_fn == null or
                recovery_config.cleanup_transaction_fn == null))
            return .invalid_argument;
    }
    const runtime_hooks_config = request.runtime_hooks;
    if ((runtime_hooks_config.artifact_publication_ctx == null) != (runtime_hooks_config.artifact_publication_enqueue_fn == null) or
        ((runtime_hooks_config.artifact_publication_enqueue_tracked_fn != null or runtime_hooks_config.artifact_publication_applied_fn != null) and
            runtime_hooks_config.artifact_publication_enqueue_fn == null))
        return .invalid_argument;
    if ((runtime_hooks_config.artifact_work.acquire == null) != (runtime_hooks_config.artifact_work.enqueue == null) or
        (runtime_hooks_config.artifact_work.acquire != null and runtime_hooks_config.artifact_publication_enqueue_fn == null))
        return .invalid_argument;
    if ((runtime_hooks_config.coordinated_ttl_ctx == null) != (runtime_hooks_config.coordinated_ttl_enqueue_fn == null))
        return .invalid_argument;
    const candidate_configured = runtime_hooks_config.resolution_candidates.native_view.len != 0 or runtime_hooks_config.resolution_candidates.native_view_contract.len != 0 or runtime_hooks_config.resolution_candidates.get_fn != null or
        runtime_hooks_config.resolution_candidates.scan_prefix_fn != null or
        runtime_hooks_config.resolution_candidates.nearest_fn != null or
        runtime_hooks_config.resolution_candidates.get_many_fn != null or
        runtime_hooks_config.resolution_candidates.begin_batch_fn != null or
        runtime_hooks_config.resolution_candidates.bound_table_fn != null;
    if (candidate_configured and
        (runtime_hooks_config.resolution_candidates.callback_ctx == null or
            runtime_hooks_config.resolution_candidates.get_fn == null))
        return .invalid_argument;
    const entity_sink = runtime_hooks_config.entity_sink;
    const entity_sink_configured = entity_sink.upsert_fn != null or entity_sink.upsert_batch_fn != null or
        entity_sink.supports_curation_fn != null or entity_sink.upsert_owned_batch_fn != null;
    if ((entity_sink.acquire_work_fn == null) != (entity_sink.upsert_owned_batch_fn == null))
        return .invalid_argument;
    if (entity_sink_configured and (entity_sink.callback_ctx == null or entity_sink.upsert_fn == null))
        return .invalid_argument;
    if ((runtime_hooks_config.native_authority_ctx == null) != (runtime_hooks_config.native_authority_fn == null))
        return .invalid_argument;
    if ((runtime_hooks_config.promotion_owner_ctx == null) !=
        (runtime_hooks_config.promotion_owner_fn == null))
        return .invalid_argument;
    var success = false;
    var recovery: ?*StorageOwnerTransactionRecovery = null;
    if (recovery_config.enabled != 0) {
        recovery = alloc.create(StorageOwnerTransactionRecovery) catch return .out_of_memory;
        recovery.?.* = StorageOwnerTransactionRecovery.init(alloc, recovery_config) catch {
            alloc.destroy(recovery.?);
            return .out_of_memory;
        };
        recovery.?.group_id = request.group_id;
    }
    defer if (!success) if (recovery) |value| {
        value.deinit();
        alloc.destroy(value);
    };
    if (recovery) |value| {
        if (recovery_config.enqueue_timeline_fn != null)
            value.timeline_table = alloc.dupe(u8, table_name) catch return .out_of_memory;
    }
    var runtime_hooks: ?*StorageOwnerRuntimeHooks = null;
    if (candidate_configured or entity_sink_configured or runtime_hooks_config.promotion_owner_fn != null or runtime_hooks_config.native_authority_fn != null or runtime_hooks_config.coordinated_ttl_enqueue_fn != null or runtime_hooks_config.artifact_publication_enqueue_fn != null or runtime_hooks_config.context.call_fn != null) {
        runtime_hooks = alloc.create(StorageOwnerRuntimeHooks) catch return .out_of_memory;
        runtime_hooks.?.* = .{ .config = runtime_hooks_config, .group_id = request.group_id };
    }
    defer if (!success) if (runtime_hooks) |value| alloc.destroy(value);
    if (owner_context) |context| context.acquire();
    var context_borrowed = owner_context != null;
    defer if (context_borrowed) owner_context.?.release();
    const prepared_schema = local_write.prepareOwnerSchemaBeforeIndexLoad(alloc, request.schema_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer local_write.freeOwnerSchemaBeforeIndexLoad(alloc, prepared_schema);
    if (request.restore_cancel_recovery > 1 or request.restore_ha_replay > 1 or
        request.historical_raft_apply > 2 or
        (request.restore_cancel_recovery != 0 and request.restore_ha_replay != 0) or
        ((request.restore_cancel_recovery != 0 or request.restore_ha_replay != 0) and request.restore_bootstrap_json.len == 0) or request.restore_bootstrap_json.len > 16 * 1024 * 1024 or
        request.initial_child_bootstrap_json.len > 4096 or
        (request.initial_child_bootstrap_json.len != 0 and (request.restore_bootstrap_json.len != 0 or request.schema_json.len != 0 or request.indexes_json.len != 0))) return .invalid_argument;
    var restore_bootstrap: ?std.json.Parsed(antfly.capi_dependencies.storage_db_restore_staging_contract.OwnerBootstrap) = null;
    defer if (restore_bootstrap) |*parsed| parsed.deinit();
    if (request.restore_bootstrap_json.len != 0) {
        restore_bootstrap = record_reader.parseFromSlice(antfly.capi_dependencies.storage_db_restore_staging_contract.OwnerBootstrap, alloc, request.restore_bootstrap_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| return storageOwnerStatusFromError(err);
        const bootstrap = restore_bootstrap.?.value;
        bootstrap.validate() catch |err| return storageOwnerStatusFromError(err);
        const namespace = identity_namespace orelse return .invalid_argument;
        if (!namespace.eql(bootstrap.scope.target_namespace) or !std.mem.eql(u8, bootstrap.table_name, table_name) or !std.mem.eql(u8, bootstrap.schema_json, request.schema_json.slice()))
            return storageOwnerStatusFromError(error.RestoreStagingScopeChanged);
        if (!std.mem.eql(u8, bootstrap.indexes_json, request.indexes_json.slice())) {
            // The immutable bootstrap binds the full metadata definition.
            // A storage owner receives its cached physical projection, which
            // excludes aliases, receipts and other metadata-only controls.
            const aliases = @import("antfly_local_sources").api_index_metadata.aliases;
            const physical = (aliases.physicalProjectionIfNeeded(alloc, bootstrap.indexes_json) catch |err| return storageOwnerStatusFromError(err)) orelse
                return storageOwnerStatusFromError(error.RestoreStagingScopeChanged);
            defer alloc.free(physical);
            if (!std.mem.eql(u8, physical, request.indexes_json.slice()))
                return storageOwnerStatusFromError(error.RestoreStagingScopeChanged);
        }
    }
    var initial_child_bootstrap: ?std.json.Parsed(antfly.capi_dependencies.storage_db_relational_initial_child_publication.Bootstrap) = null;
    defer if (initial_child_bootstrap) |*parsed| parsed.deinit();
    if (request.initial_child_bootstrap_json.len != 0) {
        initial_child_bootstrap = record_reader.parseFromSlice(antfly.capi_dependencies.storage_db_relational_initial_child_publication.Bootstrap, alloc, request.initial_child_bootstrap_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| switch (err) {
            error.OutOfMemory => return storageOwnerStatusFromError(err),
            else => return .invalid_argument,
        };
        initial_child_bootstrap.?.value.validate() catch |err| return storageOwnerStatusFromError(err);
        const namespace = identity_namespace orelse return .invalid_argument;
        if (!namespace.eql(initial_child_bootstrap.?.value.namespace)) return storageOwnerStatusFromError(error.InvalidInitialChildPublication);
    }
    const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
    var lifetime: ?std.json.Parsed(persistence.Descriptor) = null;
    defer if (lifetime) |*parsed| parsed.deinit();
    var lifetime_context: ?std.json.Parsed(persistence.Context) = null;
    defer if (lifetime_context) |*parsed| parsed.deinit();
    var lifetime_boot: ?std.json.Parsed(persistence.Boot) = null;
    defer if (lifetime_boot) |*parsed| parsed.deinit();
    var lifetime_open_reserved = false;
    var lifetime_stage: StorageOwnerContext.LifetimeStage = .prepare;
    var lifetime_cause: ?anyerror = null;
    defer if (lifetime_open_reserved) owner_context.?.finishLifetimeOpen(success, lifetime_stage, lifetime_cause);
    if (request.sql_persistence_json.len != 0) {
        if (request.sql_persistence_json.len > 2048 or request.sql_persistence_context_json.len == 0 or
            request.sql_persistence_context_json.len > 2048 or request.persistence_boot_json.len == 0 or
            request.persistence_boot_json.len > 4096 or request.historical_raft_apply != 0 or request.online_source_authority != 2)
            return .invalid_argument;
        lifetime = record_reader.parseFromSlice(persistence.Descriptor, alloc, request.sql_persistence_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
        lifetime_context = record_reader.parseFromSlice(persistence.Context, alloc, request.sql_persistence_context_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
        lifetime_boot = record_reader.parseFromSlice(persistence.Boot, alloc, request.persistence_boot_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
        if (lifetime_recovery != (lifetime_boot.?.value.adoption != null)) return .invalid_argument;
        if (lifetime_boot.?.value.adoption) |adoption|
            if (adoption.hidden_fk != null and initial_child_bootstrap == null) return .invalid_argument;
        if (initial_child_bootstrap != null and lifetime_boot.?.value.initializing and lifetime_boot.?.value.uninitialized == null)
            return storageOwnerStatusFromError(error.SqlRelationRecoveryIncomplete);
        const native = owner_context orelse return storageOwnerStatusFromError(error.SqlRelationOwnerChanged);
        if (std.mem.allEqual(u8, &native.execution_instance, 0) or
            !std.mem.eql(u8, &native.execution_instance, &lifetime_context.?.value.execution_instance) or
            !std.mem.eql(u8, &native.execution_instance, &lifetime_boot.?.value.instance))
            return storageOwnerStatusFromError(error.SqlRelationOwnerChanged);
        native.beginLifetimeOpen() catch |err| return storageOwnerStatusFromError(err);
        lifetime_open_reserved = true;
    } else if (request.sql_persistence_context_json.len != 0 or request.persistence_boot_json.len != 0)
        return .invalid_argument;
    // Pin the host authority once for the lifetime of the physical owner.
    // SQL lifetime relations never publish into the replicated history.
    const replication = @import("antfly_local_sources").storage_db_replication_contract.ContextAssetReplication.receiveNative(
        runtime_hooks_config.context_replication.slice(),
        runtime_hooks_config.context_replication_contract.slice(),
    ) catch return .invalid_abi;
    const logged = lifetime == null;
    // A cold standby prepares its catalog before installing the client
    // gate. Staged restores must first install their reservation. Neither
    // preparation may publish an application mutation or start a worker.
    const private_bootstrap = logged and replication.gate != null and
        (replication.mirror == null or restore_bootstrap != null);
    const replicate = logged and !private_bootstrap and restore_bootstrap == null;
    var open_options = db_mod.OpenOptions{
        .require_existing_catalog = durable_catalog,
        .sql_persistence = if (lifetime) |parsed| parsed.value else null,
        .sql_persistence_context = if (lifetime_context) |parsed| parsed.value else null,
        .persistence_boot = if (lifetime_boot) |parsed| parsed.value else null,
        .open_mode = if (durable_catalog) .writer_no_replay else .writer,
        .online_source_authority = std.enums.fromInt(antfly.capi_dependencies.storage_source_authority.Kind, request.online_source_authority) orelse return .invalid_argument,
        .table_storage = switch (request.dense_embedding_storage) {
            .persisted => null,
            .primary_lsm => .{ .dense_embeddings = .primary_lsm },
            .vector_store => .{ .dense_embeddings = .vector_store },
            _ => return .invalid_argument,
        },
        .schema_before_index_load = prepared_schema,
        .reject_stale_schema_before_index_load = request.historical_raft_apply == 0 and restore_bootstrap == null,
        .preserve_same_version_schema_before_index_load = request.historical_raft_apply != 0,
        .lsm_cache = if (owner_context) |context| &context.resources.lsm_cache else null,
        .hbc_cache = if (owner_context) |context| &context.resources.hbc_cache else null,
        .lsm_root_generation = request.lsm_root_generation,
        .resource_manager = if (owner_context) |context| &context.resources.resource_manager else null,
        .backend_runtime = if (owner_context) |context| context.backend_runtime.ptr() else null,
        .identity_namespace = identity_namespace,
        .initial_child_bootstrap = if (lifetime_recovery) null else if (initial_child_bootstrap) |value| value.value else null,
        .prefer_existing_identity_namespace = !durable_catalog and identity_namespace != null,
        .transaction_recovery = if (recovery) |value| value.dbConfig() else .{},
        .resolution_candidate_source = if (runtime_hooks) |value| value.candidateSource() catch |err| return storageOwnerStatusFromError(err) else null,
        .artifact_publication_dispatcher = if (runtime_hooks) |value| value.artifactPublicationDispatcher() else null,
        .context_replication = if (logged) replication else .{},
        .replication_async_batch_mirror = if (replicate) replication.mirror else null,
        .replication_async_effect_mirror = if (replicate) replication.mirror else null,
        .replication_async_metadata_mirror = if (replicate) replication.mirror else null,
        .replication_write_gate = if (replicate) replication.gate else null,
        .entity_sink = if (runtime_hooks) |value| value.entitySink() else null,
        .promotion_owner = if (runtime_hooks) |value| value.promotionOwner() else null,
        // Reconcile the authoritative resolver catalog before autonomous
        // replay can hold its catalog fence or invoke distributed callbacks.
        .start_resolver_workers = false,
        .index_backends = .{
            .dense_native_migration_policy_source = if (runtime_hooks) |value| value.nativeMigrationPolicy() else null,
            .leann_replication = request.replicated_leann != 0,
        },
        .load_sql_preparation_from_secret_store = false,
        .secret_store = if (owner_context) |context| context.secret_store else null,
        .remote_content = if (owner_context) |context| context.remoteContent() else null,
        .start_optional_runtimes = !durable_catalog and !private_bootstrap and restore_bootstrap == null and initial_child_bootstrap == null,
        .start_index_workers = !durable_catalog and !private_bootstrap and restore_bootstrap == null and initial_child_bootstrap == null,
        .background_derived_replay_on_open = !private_bootstrap and owner_context != null and owner_context.?.lite_backend == null and
            restore_bootstrap == null and initial_child_bootstrap == null and request.historical_raft_apply == 0,
    };
    if (request.initial_range_control.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    if (request.has_initial_range > 1 or request.initial_range_control.has_execution_deadline > 1) return .invalid_argument;
    if (request.has_initial_range != 0) {
        if (identity_namespace == null or request.initial_range_start.len > 1024 * 1024 or request.initial_range_end.len > 1024 * 1024) return .invalid_argument;
        // Private restore bootstrap supplies its own exact durable range;
        // ordinary descriptors only initialize an absent initial owner range.
        if (restore_bootstrap != null) return .invalid_argument;
        open_options.initial_owner_range = .{
            .range = .{ .start = request.initial_range_start.slice(), .end = request.initial_range_end.slice() },
            .namespace = identity_namespace.?,
            .cancellation = ownerQueryCancellation(&request.initial_range_control),
            .deadline_ns = if (request.initial_range_control.has_execution_deadline != 0) request.initial_range_control.execution_deadline_ns else null,
        };
    } else if (request.initial_range_start.len != 0 or request.initial_range_end.len != 0) return .invalid_argument;
    const primary_keys = if (primary) |selected| keys: {
        const io = owner_context.?.backend_runtime.ptr().filesystemIo() orelse
            return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable);
        break :keys native_primary.Keys.init(alloc, io, selected) catch |err| return storageOwnerStatusFromError(err);
    } else null;
    defer if (!success) if (primary_keys) |keys| keys.deinit(alloc);
    if (primary_keys) |keys| {
        keys.configure(&open_options, false);
        open_options.start_independent_maintenance = false;
    }
    var directory_scope: ?*TableDirectoryKeys.Scope = null;
    var publish_directory_enrollment = false;
    defer if (!success) if (directory_scope) |scope| alloc.destroy(scope);
    if (primary_keys == null) if (owner_context) |context| {
        const io = context.backend_runtime.ptr().filesystemIo() orelse std.Options.debug_io;
        const enrolled = TableDirectoryKeys.enrolled(io, path) catch |err| return storageOwnerStatusFromError(err);
        if (context.table_directory_keys) |keys| {
            const scope = alloc.create(TableDirectoryKeys.Scope) catch return .out_of_memory;
            directory_scope = scope;
            const frozen_import: ?[32]u8 = if (restore_bootstrap) |bootstrap| frozen: {
                const target = bootstrap.value.scope;
                const population = target.population orelse break :frozen null;
                const rows = population.transaction_rows orelse break :frozen null;
                break :frozen if (rows.image == .frozen) target.digest() else null;
            } else null;
            keys.configureOwner(path, request.group_id, frozen_import, scope, &open_options) catch |err| return storageOwnerStatusFromError(err);
            open_options.primary_backend.lsm.backend.create_if_missing = !enrolled;
            publish_directory_enrollment = !enrolled;
        } else if (enrolled) return storageOwnerStatusFromError(error.LsmDirectoryKeyRequired);
    };
    if (owner_context) |context| if (context.lite_backend) |*backend|
        backend.configureDbOpenOptionsForNamespace(&open_options, path) catch |err|
            return storageOwnerStatusFromError(err);
    const owned_path = alloc.dupe(u8, path) catch return .out_of_memory;
    defer if (!success) alloc.free(owned_path);
    const owned_table_name = alloc.dupe(u8, table_name) catch return .out_of_memory;
    defer if (!success) alloc.free(owned_table_name);
    if ((request.row_policy_authority_secret.len != 0 and request.row_policy_authority_secret.ptr == null) or
        (request.row_policy_authority_issuer.len != 0 and request.row_policy_authority_issuer.ptr == null) or
        (request.row_policy_authority_secret.len == 0) != (request.row_policy_authority_issuer.len == 0) or
        request.row_policy_authority_secret.len > 4096 or request.row_policy_authority_issuer.len > 256)
        return .invalid_argument;
    const owned_policy_secret = if (request.row_policy_authority_secret.len != 0)
        alloc.dupe(u8, request.row_policy_authority_secret.slice()) catch return .out_of_memory
    else
        null;
    defer if (!success) if (owned_policy_secret) |secret| {
        @memset(secret, 0);
        alloc.free(secret);
    };
    const owned_policy_issuer = if (request.row_policy_authority_issuer.len != 0)
        alloc.dupe(u8, request.row_policy_authority_issuer.slice()) catch return .out_of_memory
    else
        null;
    defer if (!success) if (owned_policy_issuer) |issuer| alloc.free(issuer);
    if ((request.sql_preparation_secret.len != 0 and request.sql_preparation_secret.ptr == null) or
        (request.sql_preparation_issuer.len != 0 and request.sql_preparation_issuer.ptr == null) or
        (request.sql_preparation_secret.len == 0) != (request.sql_preparation_issuer.len == 0) or
        request.sql_preparation_secret.len > 4096 or request.sql_preparation_issuer.len > 256) return .invalid_argument;
    const owned_sql_secret = if (request.sql_preparation_secret.len != 0) alloc.dupe(u8, request.sql_preparation_secret.slice()) catch return .out_of_memory else null;
    defer if (!success) if (owned_sql_secret) |value| {
        @memset(value, 0);
        alloc.free(value);
    };
    const owned_sql_issuer = if (request.sql_preparation_issuer.len != 0) alloc.dupe(u8, request.sql_preparation_issuer.slice()) catch return .out_of_memory else null;
    defer if (!success) if (owned_sql_issuer) |value| alloc.free(value);
    const handle = alloc.create(Handle) catch return .out_of_memory;
    defer if (!success) alloc.destroy(handle);
    var opening_bridge: OpeningLookupBridge = .{ .alloc = alloc, .table = table_name, .observer = request.opening_lookup };
    if (request.opening_lookup.change != null and open_options.background_derived_replay_on_open and request.restore.required == 0 and request.sql_persistence_json.len == 0 and request.persistence_boot_json.len == 0) {
        if (identity_namespace) |ns| open_options.primary_open_observer = .{
            .ptr = &opening_bridge,
            .change = OpeningLookupBridge.change,
            .table = table_name,
            .policy_secret = owned_policy_secret,
            .policy_issuer = owned_policy_issuer,
            .namespace = ns,
            .root_generation = request.lsm_root_generation,
            .schema_json = request.schema_json.slice(),
            .indexes_json = request.indexes_json.slice(),
        };
    }
    lifetime_stage = .open;
    handle.* = .{
        .alloc = alloc,
        .db = db_mod.DB.open(alloc, path, open_options) catch |err| {
            lifetime_cause = err;
            if (primary != null) return nativePrimaryStatus(err);
            // A descriptor captured before structural reconciliation can outlive
            // the owner that installed a newer durable schema. Reject the stale
            // open without making Raft apply fatal; its next attempt reloads the
            // catalog descriptor. Keep exact restore bootstrap failures strict.
            if (err == error.SchemaVersionRegression and restore_bootstrap == null)
                return storageOwnerStatusFromError(error.StorageBusy);
            // Stopping the process intentionally cancels unpublished owners.
            // Preserve the cancellation status and report unrelated failures.
            if ((err == error.Canceled or err == error.Cancelled) and open_options.primary_open_observer != null) {
                if (open_options.resource_manager) |manager| {
                    if (manager.physical_maintenance_stopping.load(.acquire)) {
                        std.log.debug("storage owner open canceled during shutdown", .{});
                        return storageOwnerStatusFromError(err);
                    }
                }
            }
            std.log.err("storage owner open failed table={s} group_id={} err={s}", .{
                table_name, request.group_id, @errorName(err),
            });
            return storageOwnerStatusFromError(err);
        },
        .storage_owner_path = owned_path,
        .storage_owner_lifetime_recovery = lifetime_recovery or (lifetime_boot != null and lifetime_boot.?.value.initializing),
        .storage_owner_table_name = owned_table_name,
        .sql_preparation_secret = owned_sql_secret,
        .sql_preparation_issuer = owned_sql_issuer,
        .row_policy_authority_secret = owned_policy_secret,
        .row_policy_authority_issuer = owned_policy_issuer,
        .storage_owner_group_id = request.group_id,
        .storage_owner_root_generation = request.lsm_root_generation,
        .storage_owner_context = owner_context,
        .storage_owner_directory_keys = directory_scope,
        .storage_owner_transaction_recovery = recovery,
        .storage_owner_runtime_hooks = runtime_hooks,
        .storage_owner_native_primary_keys = primary_keys,
        .storage_owner_native_restore_plan = native_restore_plan,
        .server_cleanup = cleanupServerHandle,
        .server_context_release = releaseServerContext,
        .storage_owner_target_observer = request.target_observer,
    };
    defer if (!success) handle.db.close();
    lifetime_stage = .configure;
    if (publish_directory_enrollment) {
        handle.db.sync(true) catch |err| return storageOwnerStatusFromError(err);
        TableDirectoryKeys.publishEnrollment(owner_context.?.table_directory_keys.?.mount.keyring.io, path) catch |err| return storageOwnerStatusFromError(err);
    }
    if (primary) |selected| native_primary.requirePrepared(alloc, &handle.db, selected) catch |err|
        return nativePrimaryStatus(err);
    handle.db.local_execution.sql_preparation_secret = owned_sql_secret orelse owned_policy_secret;
    handle.db.local_execution.sql_preparation_issuer = owned_sql_issuer orelse owned_policy_issuer;
    handle.db.local_execution.row_policy_authority_secret = owned_policy_secret;
    handle.db.local_execution.row_policy_authority_issuer = owned_policy_issuer;
    handle.db.local_execution.row_policy_table_name = owned_table_name;
    if (runtime_hooks) |hooks| handle.db.setCoordinatedTtl(hooks.coordinatedTtlPort());
    if (runtime_hooks) |hooks| {
        hooks.table_name = owned_table_name;
        if (hooks.contextHostConfig()) |config| handle.db.installContextHost(config) catch |err| {
            std.log.err("storage owner context host install failed table={s} group_id={} err={s}", .{ table_name, request.group_id, @errorName(err) });
            return storageOwnerStatusFromError(err);
        };
    }
    if (request.target_observer.active()) handle.db.setQueryVisibilityHook(.{
        .ptr = handle,
        .on_change = storageOwnerTargetAdvanced,
    });
    // Configuration can start DB-owned workers. Publish their pointers only
    // after the DB occupies its final address, and drain them on failure.
    if (durable_catalog) {
        // DB.open loaded the actual row/layout/index state. Compact committed
        // controls carry no public descriptor and authorize no reconciliation.
        if (native_restore_plan) |plan| {
            refreshNativeRestoreCheckpoint(handle, plan) catch |err| return nativePrimaryStatus(err);
        } else if (handle.db.local_execution.restore_staging_required.load(.acquire)) {
            lifetime_cause = error.RestoreStagingScopeChanged;
            return storageOwnerStatusFromError(error.RestoreStagingScopeChanged);
        }
        if (initial_child_bootstrap) |expected| {
            // Lifetime recovery is binding-only. Never pass this expectation
            // into DB.open as authority to initialize a missing private image.
            if (!lifetime_recovery) return .invalid_argument;
            const record = (handle.db.readInitialChildPublicationRecord() catch |err| return storageOwnerStatusFromError(err)) orelse
                return storageOwnerStatusFromError(error.InitialChildPublicationChanged);
            if (record.phase == .canceled or !expected.value.matches(record))
                return storageOwnerStatusFromError(error.InitialChildPublicationChanged);
        } else if (handle.db.local_execution.initial_child_hidden.load(.acquire)) {
            return storageOwnerStatusFromError(error.InitialChildNotPublished);
        }
        if (request.owner_catalog_deferred_out) |out| out.* = 1;
    } else if (restore_bootstrap) |bootstrap| {
        lifetime_stage = .restore;
        local_write.configureRestoreOwnerDb(alloc, &handle.db, bootstrap.value, request.restore_cancel_recovery != 0, request.restore_ha_replay != 0) catch |err| {
            lifetime_cause = err;
            return storageOwnerStatusFromError(err);
        };
    } else {
        // A restart can replay an old entry after the graph was dropped.
        // Resolve coverage on this physical root before asking the catalog
        // to install an index that retirement is already reclaiming.
        var catalog_apply = request.historical_raft_apply;
        if (request.graph_replay) |replay| {
            const covered = handle.db.orderedMutationAlreadyApplied(.{ .term = replay.term, .index = replay.index }) catch |err| {
                lifetime_cause = err;
                return storageOwnerStatusFromError(err);
            };
            if (covered) {
                replay.covered = 1;
                catalog_apply = 1;
            }
        }
        const deferred = local_write.configureStorageKernelOwnerDbAtOpen(
            alloc,
            &handle.db,
            table_name,
            request.schema_json.slice(),
            request.indexes_json.slice(),
            if (owner_context) |context| context.backend_runtime.ptr() else null,
            if (owner_context) |context| context.antflyProvider() else null,
            if (owner_context) |context| context.secret_store else null,
            if (owner_context) |context| context.remoteContent() else null,
            if (owner_context) |context| context.inferenceDefaults() else .{},
            &handle.storage_owner_managed_config,
            catalog_apply,
        ) catch |err| {
            lifetime_cause = err;
            return storageOwnerStatusFromError(err);
        };
        if (request.owner_catalog_deferred_out) |out| out.* = @intFromBool(deferred);
        if (request.missing_graph_index_out) |out| out.* = @intFromBool(handle.storage_owner_managed_config.missing_graph_index);
    }
    if (private_bootstrap) {
        handle.db.installReplicatedOwnerAdmission(replication.gate.?);
    }
    if (logged and restore_bootstrap != null and request.restore_ha_replay == 0 and replication.mirror != null and
        handle.db.local_execution.restore_staging_required.load(.acquire))
    {
        handle.db.attachRestoreStagingReplicationMirror(replication.mirror) catch |err| return storageOwnerStatusFromError(err);
    }
    handle.db.enqueueGeneratedArtifactCatalog() catch |err| switch (err) {
        error.NotLeader, error.ResourceLimitExceeded, error.ResourceBudgetExceeded, error.ResourceTemporarilyUnavailable => {},
        else => return storageOwnerStatusFromError(err),
    };
    // DB.open returns by value. Only now is the compiled owner's DB at its
    // permanent address with configuration installed; use the same startup as
    // resident caches so relational builds, retirement and durable outboxes
    // make progress. Hidden restore owners must remain unpublished/quiescent.
    if (!durable_catalog and restore_bootstrap == null and !(lifetime_boot != null and lifetime_boot.?.value.initializing)) {
        handle.db.activateResolverReplayRuntimes() catch |err| {
            return storageOwnerStatusFromError(err);
        };
        handle.db.startResidentBackgroundWorkersIfNeeded();
    }
    // Register as the last fallible step: on failure the defers above close
    // the DB and release the borrowed context exactly once, as for every
    // earlier failure. (publishHandle's close-on-failure would release the
    // context a second time.)
    lifetime_stage = .publish;
    if (lifetime_open_reserved) owner_context.?.registerLifetimeOwner(handle) catch |err| return storageOwnerStatusFromError(err);
    defer if (!success and lifetime_open_reserved) owner_context.?.removeLifetimeOwner(handle);
    const owner_id = handleRegistry().register(handle) catch |err| return storageOwnerStatusFromError(err);
    success = true;
    out_owner.* = owner_id;
    context_borrowed = false;
    return .ok;
}

pub fn storageOwnerClose(owner: ?*anyopaque) callconv(.c) void {
    closeHandleId(owner);
}

pub fn storageOwnerCloseFallible(owner: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const handle = asHandle(owner) orelse return .invalid_argument;
    const context = asStorageOwnerContext(handle.storage_owner_context);
    const failure: ?anyerror = if (handle.db_live) blk: {
        handle.db.closeFallible() catch |err| break :blk err;
        break :blk null;
    } else null;
    if (failure) |err| {
        if (context) |native| native.proveLifetimeOwnerClosed(handle, false);
        return storageOwnerStatusFromError(err);
    }
    handle.db_live = false;
    if (context) |native| native.proveLifetimeOwnerClosed(handle, true);
    closeHandleId(owner);
    return .ok;
}

pub fn storageOwnerConfigure(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ConfigureRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    local_write.configureStorageKernelOwnerDb(
        handle.alloc,
        &handle.db,
        request.table_name.slice(),
        request.schema_json.slice(),
        request.indexes_json.slice(),
        if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.backend_runtime.ptr() else null,
        if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.antflyProvider() else null,
        if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.secret_store else null,
        if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.remoteContent() else null,
        if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.inferenceDefaults() else .{},
        &handle.storage_owner_managed_config,
    ) catch |err| {
        std.log.err("storage owner configure failed table={s} err={s}", .{
            handle.storage_owner_table_name orelse "",
            @errorName(err),
        });
        return storageOwnerStatusFromError(err);
    };
    return .ok;
}

pub const OwnerRepairControls = struct {
    wire: kernel_owner_abi.RepairControls,
    pub fn cancelled(ptr: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return if (self.wire.cancelled) |check| check(self.wire.context) != 0 else false;
    }
    pub fn yieldRequested(ptr: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return if (self.wire.yield_requested) |check| check(self.wire.context) != 0 else false;
    }
    pub fn activationAllowed(ptr: *anyopaque) anyerror!bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return if (self.wire.activation_allowed) |check| check(self.wire.context) != 0 else true;
    }
    pub fn options(self: *@This()) db_mod.types.ArtifactRepairRunOptions {
        return .{
            .cancel_check = if (self.wire.cancelled != null) .{ .ptr = self, .is_requested = cancelled } else null,
            .yield_check = if (self.wire.yield_requested != null) .{ .ptr = self, .is_requested = yieldRequested } else null,
            .activation_check = if (self.wire.activation_allowed != null) .{ .ptr = self, .is_current_owner = activationAllowed } else null,
            .owner_epoch = self.wire.owner_epoch,
            .replica_local_only = self.wire.replica_local_only != 0,
            .capacity_domain_id = (@as(u128, self.wire.capacity_domain_hi) << 64) | self.wire.capacity_domain_lo,
            .estimated_candidate_bytes = self.wire.estimated_candidate_bytes,
            .max_activation_gap_sequences = self.wire.max_activation_gap_sequences,
            .max_convergence_rounds = self.wire.max_convergence_rounds,
            .max_activation_pause_ms = self.wire.max_activation_pause_ms,
        };
    }
};

pub fn storageOwnerReconcile(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ReconcileRequest,
    out_result: *kernel_owner_abi.ReconcileResult,
) callconv(.c) kernel_owner_abi.Status {
    const staged = request.version == kernel_owner_abi.staged_reconcile_version;
    if (staged and (request.repair_controls.activation_allowed == null or request.repair_only != 0)) return .invalid_argument;
    const inspect = request.version == kernel_owner_abi.inspect_reconcile_version;
    if (inspect and (request.repair_only != 1 or request.advance_index_repair != 0 or
        request.schema_json.len == 0 or request.target_index_name.len != 0)) return .invalid_argument;
    const backup_repair = request.version == kernel_owner_abi.backup_repair_version;
    if (backup_repair and (request.repair_only != 1 or request.advance_index_repair != 1 or
        request.repair_controls.replica_local_only != 1 or request.repair_controls.activation_allowed == null or
        request.schema_json.len != 0 or request.indexes_json.len != 0)) return .invalid_argument;
    if (!staged and !inspect and !backup_repair and request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    out_result.* = .{};
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (inspect) {
        // A current catalog token cannot rule out a durable child or restore
        // fence. Leave those transitions to a normal exclusive turn.
        const blocked = handle.db.ownerReconcileMustDefer(request.schema_json.slice()) catch |err| return storageOwnerStatusFromError(err);
        const restore = handle.db.restoreRuntimeRepairNeeded() catch |err| return storageOwnerStatusFromError(err);
        if (blocked or restore) {
            out_result.restore_repair_pending = @intFromBool(restore);
            out_result.state = .busy;
            return .ok;
        }
    }
    var controls = OwnerRepairControls{ .wire = request.repair_controls };
    if (backup_repair) {
        out_result.state = .busy;
        if (!(handle.db.backupAllowsReplicaRepair() catch |err| return storageOwnerStatusFromError(err))) return .ok;
        if (handle.db.restoreRuntimeRepairNeeded() catch |err| return storageOwnerStatusFromError(err)) return .ok;
        if (OwnerRepairControls.cancelled(&controls) or OwnerRepairControls.yieldRequested(&controls) or
            !(OwnerRepairControls.activationAllowed(&controls) catch |err| return storageOwnerStatusFromError(err))) return .ok;
    }
    const reconciled = if (request.repair_only != 0)
        local_write.repairStorageKernelOwnerDb(handle.alloc, &handle.db, if (request.target_index_name.slice().len == 0) null else request.target_index_name.slice(), request.advance_index_repair != 0, controls.options()) catch |err| return storageOwnerStatusFromError(err)
    else
        local_write.reconcileStorageKernelOwnerDbControlled(
            handle.alloc,
            &handle.db,
            request.table_name.slice(),
            request.schema_json.slice(),
            request.indexes_json.slice(),
            if (request.target_index_name.slice().len == 0) null else request.target_index_name.slice(),
            request.advance_index_repair != 0,
            if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.backend_runtime.ptr() else null,
            if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.antflyProvider() else null,
            if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.inferenceDefaults() else .{},
            &handle.storage_owner_managed_config,
            controls.options(),
            staged,
        ) catch |err| return storageOwnerStatusFromError(err);
    if (reconciled.state != .busy and controls.wire.replica_local_only == 0) handle.db.enqueueGeneratedArtifactCatalog() catch |err| switch (err) {
        error.NotLeader, error.ResourceLimitExceeded, error.ResourceBudgetExceeded, error.ResourceTemporarilyUnavailable => {},
        else => return storageOwnerStatusFromError(err),
    };
    out_result.* = .{
        .state = switch (reconciled.state) {
            .complete => .complete,
            .repair_pending => .repair_pending,
            .busy => .busy,
            .degraded => .degraded,
            .restore_repair_pending => .restore_repair_pending,
        },
        .indexes_added = @intCast(reconciled.indexes_added),
        .indexes_removed = @intCast(reconciled.indexes_removed),
        .indexes_pending = @intCast(reconciled.indexes_pending),
        .repair_discovered = @intCast(reconciled.repair_discovered),
        .repair_attempted = @intCast(reconciled.repair_attempted),
        .repair_repaired = @intCast(reconciled.repair_repaired),
        .repair_remaining = @intCast(reconciled.repair_remaining),
        .repair_terminal = @intCast(reconciled.repair_terminal),
        .repair_paused = @intCast(reconciled.repair_paused),
        .repair_busy = @intCast(reconciled.repair_busy),
        .repair_continuation = @intFromBool(reconciled.repair_continuation),
        .repair_disk_waits = @intCast(reconciled.repair_disk_waits),
        .next_retry_at_ms = reconciled.next_retry_at_ms,
        .restore_repair_attempted = @intCast(reconciled.restore_repair_attempted),
        .restore_repair_progressed = @intCast(reconciled.restore_repair_progressed),
        .restore_repair_pending = @intCast(reconciled.restore_repair_pending),
    };
    return .ok;
}

pub fn storageOwnerPreflightWriteAdmission(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.WriteAdmissionRequest,
    out_has_groups: *u8,
) callconv(.c) kernel_owner_abi.Status {
    out_has_groups.* = 0;
    const plan_probe = request.version == kernel_owner_abi.plan_admission_version;
    if (!plan_probe and request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (handle.db.denseRepairWriteBackpressured()) return .dense_repair_backpressure;
    if (handle.db.core.index_manager.hasSeedMappings()) out_has_groups.* |= kernel_owner_abi.write_admission_has_seed_mappings;
    if (plan_probe) {
        const local = @import("antfly_local_sources");
        if (request.request_json.len == 0 or request.request_json.len > 512) return .invalid_argument;
        const expected = record_reader.parseFromSlice(local.storage_db_artifact_publication.Authority, handle.alloc, request.request_json.slice(), .{}) catch return .invalid_argument;
        defer expected.deinit();
        var read = handle.db.core.store.beginReadTxn() catch |err| return storageOwnerStatusFromError(err);
        defer read.abort();
        const namespace = local.storage_db_online_source_contract.namespaceBytes(handle.db.core.identity_namespace);
        local.storage_db_artifact_inventory.preflightPlanAuthority(&read, namespace, expected.value) catch |err| return storageOwnerStatusFromError(err);
        return .ok;
    }
    if (request.document_input != 0) {
        handle.db.requireVectorIngressAuthority() catch |err| return storageOwnerStatusFromError(err);
    }
    if (!handle.db.core.index_manager.hasGroupSources()) return .ok;
    out_has_groups.* |= kernel_owner_abi.write_admission_has_groups;
    if (request.request_json.len == 0) return .ok;
    var batch = batch_api.parseInternalBatchRequest(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer batch.deinit(handle.alloc);
    local_write.validateGroupedSourceBatch(handle.alloc, &handle.db, batch.req.writes, batch.req.deletes, batch.req.transforms) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageOwnerPrepareEnrichments(owner: ?*anyopaque, request: *const kernel_owner_abi.WriteAdmissionRequest, out_command: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_command.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var owned = batch_api.parseOwnerBatchRequest(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer owned.deinit(handle.alloc);
    const Adapter = struct {
        fn canceled(ptr: *const anyopaque) bool {
            const input: *const kernel_owner_abi.WriteAdmissionRequest = @ptrCast(@alignCast(ptr));
            return if (input.cancellation_fn) |callback| callback(input.cancellation_ctx) != 0 else false;
        }
    };
    const command = handle.db.prepareDirectEnrichmentsWithContext(owner_buffer_allocator, owned.req, .{ .io = handle.db.backend_runtime.io() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable), .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else null, .cancellation = .{ .ptr = request, .is_cancelled_fn = Adapter.canceled } }) catch |err| return storageOwnerStatusFromError(err);
    out_command.* = .{ .ptr = command.ptr, .len = @intCast(command.len) };
    return .ok;
}

pub fn storageOwnerFindMedianKey(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.TableRequest,
    out_key: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_key.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    // OwnedBytes is released by storageOwnerBufferDestroy using the C allocator.
    const key = handle.db.findMedianKey(std.heap.c_allocator) catch |err| switch (err) {
        error.NotFound => return .not_found,
        else => return storageOwnerStatusFromError(err),
    };
    out_key.* = .{ .ptr = key.ptr, .len = @intCast(key.len) };
    return .ok;
}

pub const StorageOwnerBulkCallbacks = struct {
    request: *const kernel_owner_abi.BulkFinishRequest,

    pub fn progress(ptr: *anyopaque, progress_value: backend_types.BulkIngestFinishOptions.Progress) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.request.progress_fn orelse return;
        const abi_progress = kernel_owner_abi.BulkProgress{
            .phase = switch (progress_value.phase) {
                .begin => .begin,
                .split => .split,
                .publish => .publish,
                .complete => .complete,
            },
            .publish_window = progress_value.publish_window,
            .split_steps = progress_value.split_steps,
            .deferred_leaf_splits = progress_value.deferred_leaf_splits,
            .elapsed_ns = progress_value.elapsed_ns,
        };
        callback(self.request.callback_ctx, &abi_progress);
    }

    pub fn admission(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.request.admission_fn orelse return;
        return kernel_error_identity.statusToError(callback(self.request.callback_ctx));
    }
};

pub fn storageOwnerBulkBegin(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.TableRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    handle.db.beginBulkIngestSession() catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageOwnerBulkFinish(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.BulkFinishRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const max_deferred_l0_runs = if (request.has_max_deferred_l0_runs != 0)
        std.math.cast(usize, request.max_deferred_l0_runs) orelse return .invalid_argument
    else
        null;
    const max_foreground_compaction_steps = std.math.cast(usize, request.max_foreground_compaction_steps) orelse
        return .invalid_argument;
    const max_deferred_hbc_leaf_splits_per_publish = if (request.has_max_deferred_hbc_leaf_splits_per_publish != 0)
        std.math.cast(usize, request.max_deferred_hbc_leaf_splits_per_publish) orelse return .invalid_argument
    else
        null;
    const max_deferred_hbc_leaf_split_members_per_publish = if (request.has_max_deferred_hbc_leaf_split_members_per_publish != 0)
        std.math.cast(usize, request.max_deferred_hbc_leaf_split_members_per_publish) orelse return .invalid_argument
    else
        null;
    const bulk_rebuild_hbc_leaf_min_members = if (request.has_bulk_rebuild_hbc_leaf_min_members != 0)
        std.math.cast(usize, request.bulk_rebuild_hbc_leaf_min_members) orelse return .invalid_argument
    else
        null;
    var callbacks = StorageOwnerBulkCallbacks{ .request = request };
    handle.db.finishBulkIngestSessionWithOptions(.{
        .compact = request.compact != 0,
        .flush = request.flush != 0,
        .max_deferred_l0_runs = max_deferred_l0_runs,
        .max_foreground_compaction_steps = max_foreground_compaction_steps,
        .max_foreground_compaction_input_bytes = if (request.has_max_foreground_compaction_input_bytes != 0)
            request.max_foreground_compaction_input_bytes
        else
            null,
        .max_foreground_compaction_ns = if (request.has_max_foreground_compaction_ns != 0)
            request.max_foreground_compaction_ns
        else
            null,
        .max_deferred_hbc_leaf_splits_per_publish = max_deferred_hbc_leaf_splits_per_publish,
        .max_deferred_hbc_leaf_split_members_per_publish = max_deferred_hbc_leaf_split_members_per_publish,
        .bulk_rebuild_hbc_leaf_min_members = bulk_rebuild_hbc_leaf_min_members,
        .progress_ctx = if (request.progress_fn != null) &callbacks else null,
        .progress_fn = if (request.progress_fn != null) StorageOwnerBulkCallbacks.progress else null,
        .admission_ctx = if (request.admission_fn != null) &callbacks else null,
        .admission_fn = if (request.admission_fn != null) StorageOwnerBulkCallbacks.admission else null,
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageOwnerBulkAbort(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.TableRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    handle.db.abortBulkIngestSession();
    return .ok;
}

pub fn storageOwnerOperationTableName(
    handle: *const Handle,
    request: *const kernel_owner_abi.JsonOperationRequest,
) ?[]const u8 {
    if (handle.storage_owner_lifetime_recovery) return null;
    return storageOwnerTableName(handle, request.table_name);
}

pub fn storageHotStandbySeedFailure(
    err: anyerror,
    operation: kernel_owner_abi.HASeedOperation,
    out_failure: *kernel_owner_abi.FailureIdentity,
) kernel_owner_abi.Status {
    out_failure.* = kernel_error_identity.failureFromError(
        err,
        .storage_owner,
        kernel_owner_abi.abi_version,
        @backingInt(operation),
    );
    return out_failure.status;
}

pub fn validateHotStandbySeedRequest(
    request: *const kernel_owner_abi.HASeedJsonRequest,
    expected_operation: kernel_owner_abi.HASeedOperation,
) ![]const u8 {
    if (request.version != kernel_owner_abi.abi_version)
        return error.InvalidAbiVersion;
    if (request.operation != expected_operation)
        return error.InvalidArgument;
    const json = request.request_json.slice();
    if (json.len == 0) return error.InvalidArgument;
    return json;
}

pub fn storageHotStandbySeedActivateJson(
    request: *const kernel_owner_abi.HASeedJsonRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const operation = kernel_owner_abi.HASeedOperation.activate;
    const request_json = validateHotStandbySeedRequest(request, operation) catch |err|
        return storageHotStandbySeedFailure(err, operation, out_failure);
    const alloc = std.heap.c_allocator;
    var parsed = record_reader.parseFromSlice(hot_standby_seed_activation.ActivateRequest, alloc, request_json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = false,
    }) catch return storageHotStandbySeedFailure(error.InvalidArgument, operation, out_failure);
    defer parsed.deinit();
    var result = hot_standby_seed_activation.activate(alloc, parsed.value) catch |err|
        return storageHotStandbySeedFailure(err, operation, out_failure);
    alloc.free(result.generation_path);
    const response = result.active_receipt_json;
    result = undefined;
    out_response.* = .{
        .ptr = if (response.len == 0) null else response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

pub fn storageHotStandbySeedValidateJson(
    request: *const kernel_owner_abi.HASeedJsonRequest,
    out_result: *kernel_owner_abi.HASeedValidationResult,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    out_failure.* = .{};
    const operation = kernel_owner_abi.HASeedOperation.validate_activated_generation;
    const request_json = validateHotStandbySeedRequest(request, operation) catch |err|
        return storageHotStandbySeedFailure(err, operation, out_failure);
    const alloc = std.heap.c_allocator;
    var parsed = record_reader.parseFromSlice(hot_standby_seed_activation.StartupExpectation, alloc, request_json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = false,
    }) catch return storageHotStandbySeedFailure(error.InvalidArgument, operation, out_failure);
    defer parsed.deinit();
    out_result.checkpoint_lsn = hot_standby_seed_activation.validateActivatedGeneration(alloc, parsed.value) catch |err|
        return storageHotStandbySeedFailure(err, operation, out_failure);
    return .ok;
}

pub fn storageHotStandbySeedPruneJson(
    request: *const kernel_owner_abi.HASeedJsonRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const operation = kernel_owner_abi.HASeedOperation.prune_activated_generations;
    const request_json = validateHotStandbySeedRequest(request, operation) catch |err|
        return storageHotStandbySeedFailure(err, operation, out_failure);
    const alloc = std.heap.c_allocator;
    var parsed = record_reader.parseFromSlice(hot_standby_seed_activation.ActivatedGenerationGCRequest, alloc, request_json, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = false,
    }) catch return storageHotStandbySeedFailure(error.InvalidArgument, operation, out_failure);
    defer parsed.deinit();
    var result = hot_standby_seed_activation.pruneActivatedGenerations(alloc, parsed.value) catch |err|
        return storageHotStandbySeedFailure(err, operation, out_failure);
    const response = result.result_json;
    result = undefined;
    out_response.* = .{
        .ptr = if (response.len == 0) null else response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

pub const StorageOwnerDocumentChildRangeDispatch = struct {
    callback_ctx: ?*anyopaque,
    callback_fn: kernel_owner_abi.DocumentChildRangeDispatchFn,

    pub fn dispatcher(self: *@This()) db_mod.DocumentArtifactChildRangeDispatcher {
        return .{ .ptr = self, .select_destination = server_document_child_range.selectPersistedDestination, .apply = apply };
    }

    pub fn apply(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        dispatch: db_mod.DocumentArtifactChildRangeDispatch,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const request_json = try local_write.encodeStorageKernelArtifactChildRangeBatchRequest(
            alloc,
            dispatch.doc_key,
            dispatch.artifact_name,
            dispatch.child_batch,
        );
        defer alloc.free(request_json);
        try storageOwnerCallbackStatusToError(self.callback_fn(
            self.callback_ctx,
            dispatch.owner_group_id,
            .fromSlice(request_json),
        ));
    }
};

pub fn storageOwnerCallbackStatusToError(status: kernel_owner_abi.Status) !void {
    return kernel_error_identity.statusToError(status);
}

pub fn storageOwnerTableName(handle: *const Handle, table_name: kernel_owner_abi.BorrowedBytes) ?[]const u8 {
    // Recovery leases expose only their native durable binding observation.
    // All ordinary data, schema, maintenance and artifact controls share this
    // admission point, including batch requests with a distinct wire type.
    if (handle.storage_owner_lifetime_recovery) return null;
    return storageOwnerRawTableName(handle, table_name);
}

fn storageOwnerRawTableName(handle: *const Handle, table_name: kernel_owner_abi.BorrowedBytes) ?[]const u8 {
    const requested = table_name.slice();
    const owned = handle.storage_owner_table_name orelse return null;
    if (!std.mem.eql(u8, requested, owned)) return null;
    return requested;
}

pub fn storageOwnerBatchJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.BatchJsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if ((request.document_child_range_dispatch_ctx == null) !=
        (request.document_child_range_dispatch_fn == null)) return .invalid_argument;
    if (request.receipt_only > 1 or (request.receipt_only != 0 and request.client == null)) return .invalid_argument;
    var dispatch = if (request.document_child_range_dispatch_fn) |callback_fn|
        StorageOwnerDocumentChildRangeDispatch{
            .callback_ctx = request.document_child_range_dispatch_ctx,
            .callback_fn = callback_fn,
        }
    else
        null;
    var response: capi.Buffer = .{};
    const status = batchStorageKernelJson(handle, .{
        .ptr = request.request_json.ptr,
        .len = @intCast(request.request_json.len),
    }, if (dispatch) |*value| value.dispatcher() else null, if (request.client) |receipt|
        .{ .key = receipt.key, .digest = receipt.digest }
    else
        null, request.receipt_only != 0, ownerCancellation(request), &response);
    if (status != .ok) return status;
    out_response.* = .{
        .ptr = response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

pub fn storageOwnerBatchBorrowedDocuments(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.BorrowedDocumentBatchRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    var operation: kernel_owner_abi.BorrowedBatchOperation = .validate;
    borrowedDocumentBatch(owner, request, out_response, &operation) catch |err| {
        out_failure.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, @backingInt(operation));
        return out_failure.status;
    };
    return .ok;
}

fn borrowedBytesValid(bytes: kernel_owner_abi.BorrowedBytes) bool {
    return bytes.len <= std.math.maxInt(usize) and (bytes.len == 0 or bytes.ptr != null);
}

fn borrowedDocumentBatch(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.BorrowedDocumentBatchRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    operation: *kernel_owner_abi.BorrowedBatchOperation,
) !void {
    if (request.version != kernel_owner_abi.abi_version) return error.InvalidAbiVersion;
    const handle = asHandle(owner) orelse return error.InvalidArgument;
    if (!borrowedBytesValid(request.table_name)) return error.InvalidArgument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return error.InvalidArgument;
    if (request.write_count > std.math.maxInt(u32) or request.delete_count > std.math.maxInt(u32)) return error.InvalidArgument;
    if ((request.write_count != 0 and request.writes == null) or (request.delete_count != 0 and request.deletes == null)) return error.InvalidArgument;
    const sync_level: db_mod.types.SyncLevel = switch (request.sync_level) {
        .propose => .propose,
        .write => .write,
        .full_text => .full_text,
        .enrichments => .enrichments,
        .full_index => .full_index,
        _ => return error.InvalidArgument,
    };
    const writes = try handle.alloc.alloc(db_mod.types.BatchWrite, @intCast(request.write_count));
    defer handle.alloc.free(writes);
    for (writes, 0..) |*write, i| {
        const input = request.writes.?[i];
        if (!borrowedBytesValid(input.key) or !borrowedBytesValid(input.document_json)) return error.InvalidArgument;
        // Validate ordinary documents without copying keys or their numeric
        // spellings into a serialized enclosing batch. Nothing mutates until
        // every descriptor and document has been validated.
        var parsed = std.json.parseFromSlice(std.json.Value, handle.alloc, input.document_json.slice(), .{
            .parse_numbers = false,
            .max_value_len = @import("antfly_public_limits").max_json_value_len,
        }) catch |err| switch (err) {
            error.ValueTooLong => return error.ValueTooLong,
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidBatchRequest,
        };
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidBatchRequest;
        write.* = .{ .key = input.key.slice(), .value = input.document_json.slice() };
    }
    const deletes = try handle.alloc.alloc([]const u8, @intCast(request.delete_count));
    defer handle.alloc.free(deletes);
    for (deletes, 0..) |*key, i| {
        const input = request.deletes.?[i];
        if (!borrowedBytesValid(input)) return error.InvalidArgument;
        key.* = input.slice();
    }
    operation.* = .commit;
    try handle.db.batch(.{ .writes = writes, .deletes = deletes, .sync_level = sync_level, .timestamp_ns = request.timestamp_ns });
    operation.* = .response;
    const response = try batch_api.encodeBatchResponse(std.heap.c_allocator, .{ .inserted = @intCast(writes.len), .deleted = @intCast(deletes.len) });
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
}

pub fn storageOwnerReplicatedBatchJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerOperationTableName(handle, request) orelse return .invalid_argument;
    var response: capi.Buffer = .{};
    const status = replicatedBatchStorageKernelJson(handle, .{
        .ptr = request.request_json.ptr,
        .len = @intCast(request.request_json.len),
    }, &response);
    if (status != .ok) return status;
    out_response.* = .{
        .ptr = response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

pub fn storageOwnerStatementParticipant(owner: ?*anyopaque, request: *const kernel_owner_abi.StatementParticipantRequest, out: *kernel_owner_abi.StatementParticipantResult) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    out.* = .{};
    if (request.local_replay_sequence) |sequence| sequence.* = 0;
    if (request.ordinary_begin) |proof| {
        proof.* = 0;
        if (request.local_replay_sequence != null or request.external_authority != null) return .invalid_argument;
    }
    const handle = asHandle(owner) orelse return .invalid_argument;
    if (request.group_id == 0 or request.group_id != handle.storage_owner_group_id or !borrowedBytesValid(request.table_name)) return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const domain = handle.db.statementBinding().domain() orelse return .invalid_argument;
    if (!std.meta.eql(domain, request.domain)) return .invalid_argument;
    const modules = @import("antfly_local_sources");
    const contract = modules.api_local_transaction_contract;
    if (request.external_authority) |bytes| {
        if (request.local_replay_sequence != null) return .invalid_argument;
        const authority = modules.storage_transactions.ExternalDecisionOwner.decode(bytes) catch return .invalid_argument;
        var manager = handle.db.core.initTxnManager() catch |err| return storageOwnerStatusFromError(err);
        defer manager.deinit();
        const vote = (manager.readExternalTimelineVote(request.id, authority, .{
            .lineage = request.lineage,
            .incarnation = domain,
        }) catch |err| return storageOwnerStatusFromError(err)) orelse return storageOwnerStatusFromError(error.InvalidTimelineVote);
        std.mem.writeInt(u128, &out.logical, @backingInt(vote), .big);
        return .ok;
    }
    const table = request.table_name.slice();
    const destination = contract.participantIdForGroup(handle.alloc, table, request.group_id) catch |err| return storageOwnerStatusFromError(err);
    defer handle.alloc.free(destination);
    // Only this owner's exact name in either roster format may match.
    // The same primary read authenticates its lineage and incarnation.
    const local_member: contract.StatementMember = .{ .lineage = request.lineage, .group_id = request.group_id };
    const alternate = local_member.allocId(handle.alloc) catch |err| return storageOwnerStatusFromError(err);
    defer handle.alloc.free(alternate);
    var read = handle.db.core.store.beginReadTxn() catch |err| return storageOwnerStatusFromError(err);
    defer read.abort();
    const state = modules.storage_transactions.ParticipantState.readMatching(handle.alloc, &read, .{ .lineage = request.lineage, .incarnation = domain }, request.id, destination, alternate) catch |err| switch (err) {
        error.TxnNotFound => return .ok,
        else => return storageOwnerStatusFromError(err),
    };
    defer state.deinit(handle.alloc);
    if (request.ordinary_begin) |proof| {
        if (state.phase == .begun and state.ordinal == 0 and state.members.len >= 2)
            proof.* = @intFromBool(modules.storage_transactions.ParticipantState.ordinaryCoordinatorBegin(&read, request.id) catch |err| return storageOwnerStatusFromError(err));
    }
    var result: kernel_owner_abi.StatementParticipantResult = .{
        .phase = switch (state.phase) {
            .begun => .begun,
            .prepared => .prepared,
            .committed => .committed,
            .aborted => .aborted,
        },
        .ordinal = state.ordinal,
        .count = @intCast(state.members.len),
        .timestamp = state.timestamp,
        .created_at = state.created_at,
        .certified = @intFromBool(state.certified),
        .retired = @intFromBool(state.retired),
    };
    if (state.logical) |value| std.mem.writeInt(u128, &result.logical, @backingInt(value), .big);
    contract.resolveStatementRoster(handle.alloc, table, state.members, &result.groups, &result.lineages) catch |err| switch (err) {
        error.InvalidTimelineDecision => return .invalid_argument,
        else => return storageOwnerStatusFromError(err),
    };
    result.requireLineage(request.group_id, request.lineage) catch return .invalid_argument;
    if (request.local_replay_sequence) |sequence| {
        if (state.replay_sequence != 0) {
            // Bind the participant to the journal in this exact primary
            // snapshot. A best-effort live head can be stale or unavailable.
            const through = handle.db.core.store.lastReplaySequenceFromTxn(&read, 0) catch |err| return storageOwnerStatusFromError(err);
            if (state.replay_sequence > through) return storageOwnerStatusFromError(error.CorruptReplayMetadata);
            sequence.* = state.replay_sequence;
        }
    }
    out.* = result;
    return .ok;
}

pub fn storageOwnerStatementSuccessor(owner: ?*anyopaque, input: *const kernel_owner_abi.StatementSuccessorRequest, out: *kernel_owner_abi.StatementProgressResult) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    const request = &input.header;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if ((request.operation != .install and request.operation != .verify_install and request.operation != .check_successor) or
        !std.mem.allEqual(u8, &request.baseline, 0) or input.count == 0 or input.count > input.parents.len or
        input.retained > input.count or request.term == 0 or request.index <= request.predecessor or
        std.mem.allEqual(u8, &request.bounds, 0)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    if (request.group_id == 0 or request.group_id != handle.storage_owner_group_id or !borrowedBytesValid(request.table_name)) return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const binding = handle.db.statementBinding();
    if (!std.meta.eql(binding.domain() orelse return .invalid_argument, request.domain)) return .invalid_argument;
    const vis = @import("antfly_local_sources").storage_db_apply_receipts.visibility;
    const entry: vis.Entry = .{ .owner = .{ .lineage = request.lineage, .incarnation = request.domain }, .term = request.term, .index = request.index, .predecessor = request.predecessor };
    var points: [2]vis.Progress = undefined;
    const parents = points[0..input.count];
    for (input.parents[0..input.count], parents) |row, *point| {
        point.* = .{ .owner = .{ .lineage = request.lineage, .incarnation = row.domain }, .position = .{ .term = row.term, .index = row.index }, .last = @fromBackingInt(std.mem.readInt(u128, &row.last, .big)), .closed = @fromBackingInt(std.mem.readInt(u128, &row.closed, .big)), .seal = .{ .plan = row.plan, .bounds = row.bounds, .copy = row.copy } };
    }
    for (input.parents[input.count..]) |unused| if (!std.meta.eql(unused, kernel_owner_abi.StatementSuccessorRequest.Parent{})) return .invalid_argument;
    const receiver: vis.Receiver = blk: {
        const empty_bounds = std.meta.eql(input.split_key, kernel_owner_abi.BorrowedBytes{}) and
            std.meta.eql(input.original_end, kernel_owner_abi.BorrowedBytes{});
        if (input.retained != 0) {
            if (!empty_bounds or !std.meta.eql(input.copy, kernel_owner_abi.StatementSuccessorRequest.Copy{})) return .invalid_argument;
            const producer = input.producer;
            if (producer.transition != 0) {
                if (input.count != 1) return .invalid_argument;
                const scope: @FieldType(vis.Receiver, "merge_producer") = .{
                    .transition = producer.transition,
                    .donor_group = producer.donor_group,
                    .receiver_group = producer.receiver_group,
                    .donor = .{ .table_id = producer.table, .shard_id = producer.donor_shard, .range_id = producer.donor_range },
                    .receiver = .{ .table_id = producer.table, .shard_id = producer.receiver_shard, .range_id = producer.receiver_range },
                };
                scope.requireProducer(request.group_id, binding.namespace) catch return .invalid_argument;
                break :blk .{ .merge_producer = scope };
            }
            if (!std.meta.eql(producer, kernel_owner_abi.StatementSuccessorRequest.Producer{})) return .invalid_argument;
            break :blk .{ .retained = input.retained - 1 };
        }
        if (!std.meta.eql(input.producer, kernel_owner_abi.StatementSuccessorRequest.Producer{})) return .invalid_argument;
        const copy = input.copy;
        if (input.count != 1 or copy.transition == 0 or copy.attempt == 0 or
            copy.source == 0 or copy.destination == 0 or copy.source == copy.destination) return .invalid_argument;
        const cut: @FieldType(vis.Receiver, "split_destination") = .{
            .marker = .{
                .transition_id = copy.transition,
                .attempt_epoch = copy.attempt,
                .source_group_id = copy.source,
                .destination_group_id = copy.destination,
                .bootstrap_complete = true,
            },
            .sequence = copy.sequence,
        };
        if (request.group_id == copy.destination) {
            if (!empty_bounds) return .invalid_argument;
            break :blk .{ .split_destination = cut };
        }
        if (request.group_id != copy.source or !borrowedBytesValid(input.split_key) or !borrowedBytesValid(input.original_end) or
            input.split_key.len == 0 or input.split_key.len +| input.original_end.len > 4 * 1024 * 1024 or
            (input.original_end.len == 0 and input.original_end.ptr != null)) return .invalid_argument;
        const boundary = input.split_key.slice();
        const upper = input.original_end.slice();
        if (upper.len != 0 and !std.mem.lessThan(u8, boundary, upper)) return .invalid_argument;
        break :blk .{ .split_source = .{ .cut = cut, .key = boundary, .end = upper } };
    };
    if (request.operation == .check_successor) {
        handle.db.checkOrderedTimelineSuccessor(entry, request.bounds, parents, receiver) catch |err| return storageOwnerStatusFromError(err);
        return .ok;
    }
    const installed = (if (request.operation == .install)
        handle.db.applyOrderedTimelineSuccessor(entry, request.bounds, parents, receiver)
    else
        handle.db.verifyOrderedTimelineSuccessor(entry, request.bounds, parents, receiver)) catch |err| return storageOwnerStatusFromError(err);
    const point = installed.progress;
    out.* = .{ .table_id = installed.binding.namespace.table_id, .shard_id = installed.binding.namespace.shard_id, .range_id = installed.binding.namespace.range_id, .term = point.position.term, .index = point.position.index };
    std.mem.writeInt(u128, &out.root, installed.binding.root, .big);
    std.mem.writeInt(u128, &out.last, @backingInt(point.last), .big);
    std.mem.writeInt(u128, &out.closed, @backingInt(point.closed), .big);
    return .ok;
}

pub fn storageOwnerStatementParent(owner: ?*anyopaque, request: *const kernel_owner_abi.StatementProgressRequest, out: *kernel_owner_abi.StatementParentResult) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    switch (request.operation) {
        .history_probe => if (!std.mem.allEqual(u8, &request.bounds, 0)) return .invalid_argument,
        .probe, .replay_probe => if (std.mem.allEqual(u8, &request.bounds, 0)) return .invalid_argument,
        else => return .invalid_argument,
    }
    return readStatementProgress(owner, request, &out.progress, out);
}

pub fn storageOwnerStatementProgress(owner: ?*anyopaque, request: *const kernel_owner_abi.StatementProgressRequest, out: *kernel_owner_abi.StatementProgressResult) callconv(.c) kernel_owner_abi.Status {
    return readStatementProgress(owner, request, out, null);
}

fn readStatementProgress(owner: ?*anyopaque, request: *const kernel_owner_abi.StatementProgressRequest, out: *kernel_owner_abi.StatementProgressResult, parent: ?*kernel_owner_abi.StatementParentResult) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.client_key != null and (request.operation != .probe or parent != null)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    if (request.group_id == 0 or request.group_id != handle.storage_owner_group_id or !borrowedBytesValid(request.table_name)) return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const binding = handle.db.statementBinding();
    const domain = binding.domain() orelse return .invalid_argument;
    var result: kernel_owner_abi.StatementProgressResult = .{
        .table_id = binding.namespace.table_id,
        .shard_id = binding.namespace.shard_id,
        .range_id = binding.namespace.range_id,
    };
    std.mem.writeInt(u128, &result.root, binding.root, .big);
    const instant = std.mem.readInt(u128, &request.baseline, .big);
    if (request.operation != .install and request.operation != .verify_install and ((parent == null and request.operation != .replay_probe and !std.mem.allEqual(u8, &request.bounds, 0)) or instant != 0 or request.term != 0 or request.index != 0 or request.predecessor != 0)) return .invalid_argument;
    if (request.operation == .binding) {
        if (!std.mem.allEqual(u8, &request.domain, 0) or !std.mem.allEqual(u8, &request.lineage, 0)) return .invalid_argument;
        out.* = result;
        return .ok;
    }
    if (request.operation == .predecessor) {
        if (!std.meta.eql(domain, request.domain) or !std.mem.allEqual(u8, &request.lineage, 0))
            return .invalid_argument;
        const marker = handle.db.probeStatementPredecessor(domain) catch |err| return storageOwnerStatusFromError(err);
        if (marker) |position| {
            result.term = position.term;
            result.index = position.index;
        }
        out.* = result;
        return .ok;
    }
    if (!std.meta.eql(domain, request.domain) or std.mem.allEqual(u8, &request.lineage, 0)) return .invalid_argument;
    if (request.operation == .row_clock) {
        if (parent != null) return .invalid_argument;
        const at = handle.db.probeCommittedRowTime(request.lineage, request.domain) catch |err| switch (err) {
            error.TimelineSealed => return storageOwnerStatusFromError(error.StorageBusy),
            else => return storageOwnerStatusFromError(err),
        };
        std.mem.writeInt(u128, &result.last, at, .big);
        out.* = result;
        return .ok;
    }
    const progress = switch (request.operation) {
        .probe, .replay_probe, .history_probe => blk: {
            if (request.operation == .history_probe and parent == null) return .invalid_argument;
            if (parent != null and request.operation == .probe) {
                const point = handle.db.captureOrderedTimelineParent(.{ .lineage = request.lineage, .incarnation = domain }, request.bounds) catch |err| switch (err) {
                    // Distinguish transient apply admission from a durable
                    // outstanding participant that requires resolution.
                    error.StorageBusy => return storageOwnerStatusFromError(error.RaftApplyWriterUnavailable),
                    error.TimelineDrainRequired => return storageOwnerStatusFromError(error.StorageBusy),
                    else => return storageOwnerStatusFromError(err),
                };
                break :blk point;
            }
            const sample = handle.db.probeStatementAdmission(request.lineage, if (request.operation == .replay_probe) request.bounds else null, if (request.client_key) |key| key.* else null) catch |err| return storageOwnerStatusFromError(err);
            const observed = sample orelse return storageOwnerStatusFromError(error.StorageBusy);
            if (!std.meta.eql(observed.binding, binding)) return .invalid_argument;
            // The ordinary probe ABI cannot carry the transition plan.
            // Never present a frozen owner as eligible for new proposals.
            if (request.operation == .probe and observed.progress.seal != null) return storageOwnerStatusFromError(error.StorageBusy);
            result.client_history = observed.client_history.encode();
            break :blk observed.progress;
        },
        .verify_install => blk: {
            if (request.term == 0 or request.index == 0 or request.predecessor != 0 or instant == 0) return .invalid_argument;
            const installed = handle.db.verifyOrderedTimelineBaseline(.{
                .owner = .{ .lineage = request.lineage, .incarnation = domain },
                .term = request.term,
                .index = request.index,
                .predecessor = 0,
            }, @fromBackingInt(instant), request.bounds) catch |err| return storageOwnerStatusFromError(err);
            break :blk installed.progress;
        },
        .install => blk: {
            if (request.term == 0 or request.index == 0 or request.predecessor >= request.index or instant == 0) return .invalid_argument;
            const installed = handle.db.applyOrderedTimelineBaseline(.{
                .owner = .{ .lineage = request.lineage, .incarnation = domain },
                .term = request.term,
                .index = request.index,
                .predecessor = request.predecessor,
            }, @fromBackingInt(instant), request.bounds) catch |err| return storageOwnerStatusFromError(err);
            break :blk installed.progress;
        },
        else => return .invalid_argument,
    };
    // Replay needs the exact frozen predecessor, but must use the
    // receipt-checked replay read rather than fresh drain admission.
    if (parent) |receipt| {
        if (progress.seal) |seal| {
            receipt.plan = seal.plan;
            receipt.bounds = seal.bounds;
            receipt.copy = seal.copy;
            if (seal.drain) |cut| cut.encode(&receipt.drain);
        }
    }
    result.term = progress.position.term;
    result.index = progress.position.index;
    std.mem.writeInt(u128, &result.last, @backingInt(progress.last), .big);
    std.mem.writeInt(u128, &result.closed, @backingInt(progress.closed), .big);
    out.* = result;
    return .ok;
}

pub fn storageOwnerStatementAtRaftEntry(owner: ?*anyopaque, request: *const kernel_owner_abi.StatementAtRaftEntryRequest) callconv(.c) kernel_owner_abi.Status {
    const entry = request.entry;
    if (entry.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.local_row_commit) |out| out.* = @splat(0);
    const ordered = @import("../data/statement_entry.zig");
    const Stamp = @import("../data/statement_close.zig").Stamp;
    const Fence = @import("antfly_local_sources").metadata_catalog_route_contract.CatalogRouteFence;
    if (entry._reserved0 & ~kernel_owner_abi.StatementAtRaftEntryRequest.worker_flag != 0 or entry.raft_term == 0 or entry.raft_index == 0 or
        request.fence_json.len == 0 or request.fence_json.len > 1024 * 1024 or
        !borrowedBytesValid(entry.table_name) or entry.request_json.len > ordered.max_bytes or !borrowedBytesValid(entry.request_json) or
        !borrowedBytesValid(request.fence_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, entry.table_name) orelse return .invalid_argument;
    const expected = record_reader.parseFromSlice(Fence, handle.alloc, request.fence_json.slice(), .{ .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(err);
    defer expected.deinit();
    const fence = &expected.value;
    if (fence.route.group_id != handle.storage_owner_group_id) return .invalid_argument;
    const payload = Stamp.decode(&request.stamp, fence) catch |err| return storageOwnerStatusFromError(err);
    if (request.client != null and payload != .rows and payload != .close) return .invalid_argument;
    if (payload == .merge_copy) {
        ordered.applyMergeCopy(handle.alloc, &handle.db, fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, entry.request_json.slice(), true, entry._reserved0 != 0) catch |err|
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        return .ok;
    }
    if (payload == .seal) {
        ordered.applySeal(handle.alloc, &handle.db, fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, entry.request_json.slice()) catch |err|
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        return .ok;
    }
    if (payload == .registry) {
        ordered.applyRegistry(handle.alloc, &handle.db, entry.table_name.slice(), fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, entry.request_json.slice(), entry._reserved0 != 0) catch |err|
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        return .ok;
    }
    if (payload == .participant) {
        ordered.applyParticipantWithAdmission(handle.alloc, &handle.db, entry.table_name.slice(), fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, entry.request_json.slice(), entry._reserved0 != 0) catch |err| {
            if (comptime @hasDecl(@import("root"), "trace_ordered_projection") and @import("root").trace_ordered_projection)
                std.log.warn("ordered participant apply group={d} index={d} result={s}", .{ handle.storage_owner_group_id, entry.raft_index, @errorName(err) });
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        };
        return .ok;
    }
    if (payload == .owner_control) {
        ordered.applyOwnerControl(handle.alloc, &handle.db, entry.table_name.slice(), fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, entry.request_json.slice(), true) catch |err|
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        return .ok;
    }
    if (payload == .topology) {
        ordered.applyTopology(handle.alloc, &handle.db, fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, entry.request_json.slice(), true) catch |err|
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        return .ok;
    }
    const rows = ordered.decodeRows(handle.alloc, payload, if (entry.request_json.len == 0) null else entry.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer ordered.freeRows(handle.alloc, rows);
    const committed = ordered.applyMutationWithAdmission(&handle.db, fence, .{ .term = entry.raft_term, .index = entry.raft_index }, &request.stamp, if (rows) |r| r.req else null, true, .{
        .worker = entry._reserved0 != 0,
        .client = if (request.client) |identity| .{ .key = identity.key, .digest = identity.digest } else null,
    }) catch |err| {
        return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedBatchApplyError(err, if (rows) |r| &r.req else null));
    };
    if (request.local_row_commit) |out| {
        if (committed) |at| out.* = at;
    }
    return .ok;
}

pub fn storageOwnerReplicatedBatchAtRaftEntryJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.raft_term == 0 or request.raft_index == 0) return .invalid_argument;
    var response: capi.Buffer = .{};
    const status = replicatedBatchStorageKernelJsonAtRaftEntry(handle, .{
        .ptr = request.request_json.ptr,
        .len = @intCast(request.request_json.len),
    }, .{
        .term = request.raft_term,
        .index = request.raft_index,
    }, &response);
    if (status != .ok) return status;
    out_response.* = .{
        .ptr = response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

/// Read-only facts from one owner snapshot. The actual group comes from the
/// handle; identity, cancellation and bounds cannot select an apply position.
pub fn storageOwnerRaftIndexObservationJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.RaftIndexOwnerObservationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerObservationRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
    if (request.identity_json.ptr == null or request.identity_json.len == 0 or request.identity_json.len > contract.Identity.max_json_bytes or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    var parsed = record_reader.parseFromSlice(contract.Identity, handle.alloc, request.identity_json.slice(), .{ .ignore_unknown_fields = false }) catch |err|
        return Failure.result(if (err == error.OutOfMemory) err else error.InvalidArgument, out_failure);
    defer parsed.deinit();
    const result = handle.db.raftIndexOwnerObservation(handle.storage_owner_group_id, parsed.value) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    var response = BoundedOwnerJsonResponse(contract.Observation.max_json_bytes).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const used = response.encode(result) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

/// Advisory compilation against the actual owner, never a catalog mutation.
/// Raw inputs stay borrowed across the synchronous call; output is binding-only.
pub fn storageOwnerRaftIndexPreparationJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.RaftIndexOwnerPreparationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerPreparationRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
    const limits = contract.AdmissionPreparation;
    if (request.admission_json.ptr == null or request.admission_json.len == 0 or request.admission_json.len > limits.max_header_json_bytes or
        request.manifest.ptr == null or request.manifest.len == 0 or request.manifest.len > limits.max_manifest_bytes or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    var parsed = record_reader.parseFromSlice(contract.Admission, handle.alloc, request.admission_json.slice(), .{ .ignore_unknown_fields = false }) catch |err|
        return Failure.result(if (err == error.OutOfMemory) err else error.InvalidArgument, out_failure);
    defer parsed.deinit();
    const result = handle.db.raftIndexOwnerAdmissionPreparation(handle.storage_owner_group_id, parsed.value, request.manifest.slice()) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    var response = BoundedOwnerJsonResponse(limits.max_json_bytes).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const used = response.encode(result) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerRaftIndexBuildJson(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftIndexOwnerBuildRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerBuildRequest.operation);
            return out.status;
        }
        fn emit(value: contract.BuildPreparation, input: contract.BuildRequest, context: @import("antfly_local_sources").api_operation.RequestContext, output: *kernel_owner_abi.OwnedBytes) !void {
            try value.validateFor(input);
            try context.ensureActive();
            var response = try BoundedOwnerJsonResponse(contract.BuildPreparation.max_response_bytes).initSized(value);
            defer response.deinit();
            const used = try response.encode(value);
            try context.ensureActive();
            output.* = response.detach(used);
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.prepare > 2 or request.request_json.ptr == null or request.request_json.len == 0 or request.request_json.len > contract.BuildPreparation.max_request_bytes or
        request.audit_root_json.len > @import("antfly_local_sources").storage_db_relational_index_owner_control.AuditRoot.max_wire_bytes or
        (request.prepare == 2) != (request.audit_root_json.len != 0) or (request.audit_root_json.len != 0 and request.audit_root_json.ptr == null) or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    const table_name = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const resources = @import("antfly_local_sources").storage_resource_manager;
    var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
    defer if (budget) |*value| value.deinit();
    const alloc = if (budget) |*value| value.allocator() else handle.alloc;
    var parsed = record_reader.parseFromSlice(contract.BuildRequest, alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(if (err == error.OutOfMemory) err else error.InvalidArgument, out_failure);
    };
    defer parsed.deinit();
    if (parsed.value.target_expectation != null) {
        if (request.prepare == 2) {
            const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
            var root = record_reader.parseFromSlice(native.AuditRoot, alloc, request.audit_root_json.slice(), .{ .ignore_unknown_fields = false, .max_value_len = native.AuditRoot.max_wire_bytes }) catch |err| return Failure.result(err, out_failure);
            defer root.deinit();
            root.value.validate() catch |err| return Failure.result(err, out_failure);
            const progress = handle.db.raftIndexOwnerValidationProgress(alloc, handle.storage_owner_group_id, table_name, parsed.value, context) catch |err| return Failure.result(err, out_failure);
            progress.requireReady() catch |err| return Failure.result(err, out_failure);
            const summary = handle.db.stepRaftIndexOwnerAudit(handle.storage_owner_group_id, table_name, parsed.value, root.value.root_dir, root.value.root_incarnation, context) catch |err| return Failure.result(err, out_failure);
            const ready = summary.inventory.phase == .ready and summary.generation != null and summary.generation.?.phase == .ready;
            const audit: contract.AuditProgress = .{ .outcome = .{ .binding = progress.binding, .expected = parsed.value.target_expectation.?, .audit = summary }, .seal = if (ready) progress.seal else null };
            Failure.emit(.{ .audit = audit }, parsed.value, context, out_response) catch |err| return Failure.result(err, out_failure);
            return .ok;
        }
        if (request.prepare == 1) {
            var prepared = handle.db.prepareRaftIndexOwnerValidation(alloc, handle.storage_owner_group_id, table_name, parsed.value, context) catch |err| {
                if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
                return Failure.result(err, out_failure);
            };
            defer prepared.deinit();
            Failure.emit(prepared.view(), parsed.value, context, out_response) catch |err| return Failure.result(err, out_failure);
            return .ok;
        }
        const progress = handle.db.raftIndexOwnerValidationProgress(alloc, handle.storage_owner_group_id, table_name, parsed.value, context) catch |err| return Failure.result(err, out_failure);
        Failure.emit(.{ .validation = progress }, parsed.value, context, out_response) catch |err| return Failure.result(err, out_failure);
        return .ok;
    }
    if (request.prepare == 2) return Failure.result(error.InvalidArgument, out_failure);
    if (request.prepare != 0) {
        var prepared = handle.db.prepareRaftIndexOwnerBuild(alloc, handle.storage_owner_group_id, table_name, parsed.value, context) catch |err| {
            if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
            return Failure.result(err, out_failure);
        };
        defer if (prepared) |*value| value.deinit();
        if (prepared) |*value| {
            Failure.emit(.{ .page = value.command }, parsed.value, context, out_response) catch |err| return Failure.result(err, out_failure);
            return .ok;
        }
    }
    const progress = handle.db.raftIndexOwnerBuildProgress(handle.storage_owner_group_id, table_name, parsed.value, context) catch |err| return Failure.result(err, out_failure);
    Failure.emit(.{ .progress = progress }, parsed.value, context, out_response) catch |err| return Failure.result(err, out_failure);
    return .ok;
}

pub fn storageOwnerRaftIndexSourceJson(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftIndexOwnerSourceRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerSourceRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.consumed_only > 1 or !std.mem.allEqual(u8, &request._reserved, 0) or request.identity_json.ptr == null or request.identity_json.len == 0 or request.identity_json.len > native.Identity.max_json_bytes or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const resources = @import("antfly_local_sources").storage_resource_manager;
    var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
    defer if (budget) |*value| value.deinit();
    const alloc = if (budget) |*value| value.allocator() else handle.alloc;
    var parsed = record_reader.parseFromSlice(native.Identity, alloc, request.identity_json.slice(), .{ .ignore_unknown_fields = false }) catch |err|
        return Failure.result(if (err == error.OutOfMemory) err else error.InvalidArgument, out_failure);
    defer parsed.deinit();
    var result = handle.db.readRaftIndexSourceProjected(alloc, handle.storage_owner_group_id, parsed.value, context, request.consumed_only != 0) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    };
    defer result.deinit();
    const encoded = if (result.batch) |batch| alloc.alloc(u8, std.base64.standard.Encoder.calcSize(batch.payload.len)) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    } else null;
    defer if (encoded) |bytes| alloc.free(bytes);
    if (encoded) |bytes| _ = std.base64.standard.Encoder.encode(bytes, result.batch.?.payload);
    const wire: native.SourceWire = .{ .binding = result.binding, .header = if (result.batch) |batch| batch.header else null, .payload_b64 = encoded, .consumed = result.consumed };
    wire.requireRaftIdentity(parsed.value) catch |err| return Failure.result(err, out_failure);
    var response = BoundedOwnerJsonResponse(native.SourceWire.max_wire_bytes).initSized(wire) catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const used = response.encode(wire) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerRaftIndexClaimsJson(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftIndexOwnerClaimsRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerClaimsRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.command_json.ptr == null or request.command_json.len == 0 or request.command_json.len > native.max_claim_wire_bytes or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const resources = @import("antfly_local_sources").storage_resource_manager;
    var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
    defer if (budget) |*value| value.deinit();
    const alloc = if (budget) |*value| value.allocator() else handle.alloc;
    var parsed = record_reader.parseFromSlice(native.ClaimCommand, alloc, request.command_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(if (err == error.OutOfMemory) err else error.InvalidArgument, out_failure);
    };
    defer parsed.deinit();
    const result = handle.db.observeRaftIndexClaims(alloc, handle.storage_owner_group_id, parsed.value, context) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    };
    var response = BoundedOwnerJsonResponse(native.max_response_bytes).initSized(result) catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const used = response.encode(result) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerRaftIndexLifecycleJson(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftIndexOwnerLifecycleRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_index_raft_contract;
    const native = local.storage_db_relational_index_owner_control;
    const validation = local.storage_db_relational_index_validation;
    const release = contract.Release;
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerLifecycleRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.prepare > 1 or request.request_json.ptr == null or request.request_json.len == 0 or request.request_json.len > contract.LifecyclePreparation.max_request_bytes or
        request.audit_root_json.len > native.AuditRoot.max_wire_bytes or (request.audit_root_json.len != 0 and request.audit_root_json.ptr == null) or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: local.api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    const table_name = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const resources = local.storage_resource_manager;
    var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
    defer if (budget) |*value| value.deinit();
    const alloc = if (budget) |*value| value.allocator() else handle.alloc;
    const Work = struct {
        fn run(a: std.mem.Allocator, h: *Handle, table: []const u8, req: *const kernel_owner_abi.RaftIndexOwnerLifecycleRequest, ctx: local.api_operation.RequestContext, output: *kernel_owner_abi.OwnedBytes) !void {
            var parsed = record_reader.parseFromSlice(contract.LifecycleRequest, a, req.request_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidArgument;
            defer parsed.deinit();
            try parsed.value.validate();
            const b = parsed.value.binding();
            _ = try h.db.raftIndexOwnerObservation(h.storage_owner_group_id, .{ .id = b.id, .plan_digest = b.plan_digest, .owner_digest = b.owner_digest, .ordinal = b.ordinal, .namespace = b.fence.namespace, .owner_group_id = b.fence.owner_group_id });
            if ((parsed.value == .install and req.prepare == 1) != (req.audit_root_json.len != 0)) return error.InvalidArgument;
            var result: contract.LifecyclePreparation = undefined;
            var gc_page: ?release.Gc.Page = null;
            defer if (gc_page) |*value| value.deinit();
            switch (parsed.value) {
                .install => |input| {
                    var progress: contract.InstallationProgress = .{};
                    {
                        var read = try h.db.core.store.beginReadTxn();
                        defer read.abort();
                        progress.installed = try validation.Installed.load(a, &read, b);
                        if (progress.installed) |installed| {
                            if (!std.meta.eql(installed.command.intent(), input.intent)) return error.InvalidPrivateIndexNativeReceipt;
                            try installed.requireCurrent(a, &read);
                        }
                    }
                    if (req.prepare == 1) {
                        var root = record_reader.parseFromSlice(native.AuditRoot, a, req.audit_root_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidArgument;
                        defer root.deinit();
                        try root.value.validate();
                        const audit = try h.db.stepRaftIndexOwnerInstallationAudit(h.storage_owner_group_id, table, input.intent, input.budget, root.value.root_dir, root.value.root_incarnation, ctx);
                        progress.physical = .{ .binding = b, .expected = input.intent.validation.command.expected, .audit = audit };
                        if (audit.inventory.phase == .ready and audit.generation != null and audit.generation.?.phase == .ready) {
                            var prepared = try native.PreparedInstall.initIntent(a, h.db.core, input.intent, ctx);
                            defer prepared.deinit();
                            progress.command = prepared.command;
                        }
                    }
                    result = .{ .progress = .{ .install = progress } };
                },
                .release => |intent| {
                    var read = try h.db.core.store.beginReadTxn();
                    defer read.abort();
                    const record = try release.Record.load(a, &read, intent);
                    var progress: contract.ReleaseProgress = .{ .record = record };
                    if (record != null) {
                        try release.Record.verifyRecovery(a, &read);
                        const pending = try release.Record.pending(a, &read);
                        progress.retired = pending == null;
                        if (pending) |value| {
                            if (!std.meta.eql(value, record.?)) return error.InvalidPrivateIndexNativeReceipt;
                            if (req.prepare == 1) gc_page = try release.Gc.Page.prepare(a, null, &read);
                        }
                    } else try intent.requireInstalled(a, &read);
                    result = .{ .progress = .{ .release = progress }, .gc = if (gc_page) |value| value.command else null };
                },
            }
            try result.validateFor(parsed.value);
            try ctx.ensureActive();
            var response = try BoundedOwnerJsonResponse(contract.LifecyclePreparation.max_response_bytes).initSized(result);
            defer response.deinit();
            const used = try response.encode(result);
            try ctx.ensureActive();
            output.* = response.detach(used);
        }
    };
    Work.run(alloc, handle, table_name, request, context, out_response) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    };
    return .ok;
}

pub fn storageOwnerTimestampedBatchAtRaftEntry(owner: ?*anyopaque, request: *const kernel_owner_abi.TimestampedBatchAtRaftEntryRequest) callconv(.c) kernel_owner_abi.Status {
    const entry = request.entry;
    if (entry.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (entry._reserved0 != 0 or entry.raft_term == 0 or entry.raft_index == 0 or request.committed_at_ns <= 0 or
        entry.request_json.len == 0 or entry.request_json.len > 16 * 1024 * 1024 or
        !borrowedBytesValid(entry.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, entry.table_name) orelse return .invalid_argument;
    var parsed = batch_api.parseInternalBatchRequest(handle.alloc, entry.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit(handle.alloc);
    // Match ordinary Raft apply. The coordinator owns the client wait.
    // Replicas install the ordered write and its publication obligations.
    var apply_req = parsed.req;
    apply_req.sync_level = .write;
    handle.db.applyOrderedTimestampedMutation(apply_req, .{ .term = entry.raft_term, .index = entry.raft_index }, request.committed_at_ns, true) catch |err| {
        return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    };
    return .ok;
}

pub fn storageOwnerRaftIndexCancellationJson(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftIndexOwnerCancellationRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_index_raft_contract;
    const gc = local.storage_db_relational_index_gc;
    const claims = local.storage_db_relational_index_owner_job.private_claims;
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftIndexOwnerCancellationRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.prepare > 1 or request.request_json.ptr == null or request.request_json.len == 0 or request.request_json.len > contract.CancellationPreparation.max_request_bytes or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return Failure.result(error.InvalidArgument, out_failure);
    const context: local.api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const resources = local.storage_resource_manager;
    var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
    defer if (budget) |*value| value.deinit();
    const alloc = if (budget) |*value| value.allocator() else handle.alloc;
    const Work = struct {
        fn run(a: std.mem.Allocator, h: *Handle, req: *const kernel_owner_abi.RaftIndexOwnerCancellationRequest, ctx: local.api_operation.RequestContext, output: *kernel_owner_abi.OwnedBytes) !void {
            var parsed = record_reader.parseFromSlice(contract.CancellationRequest, a, req.request_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidArgument;
            defer parsed.deinit();
            try parsed.value.validate();
            const state = try h.db.raftIndexOwnerCancellationState(h.storage_owner_group_id, parsed.value.identity());
            var result: contract.CancellationPreparation = undefined;
            var physical_page: ?gc.Page = null;
            defer if (physical_page) |*value| value.deinit();
            var claim_page: ?claims.GcPage = null;
            defer if (claim_page) |*value| value.deinit();
            switch (parsed.value) {
                .cancel => |intent| {
                    result = .{ .progress = .{ .cancel = state } };
                    if (req.prepare == 1 and state.completed == null) {
                        if (state.intent == null) {
                            result.command = .{ .cancel_intent = intent };
                        } else if (state.binding) |binding| {
                            if (state.fenced == null or state.reserved == null) {
                                var original = binding;
                                original.phase = .fencing;
                                result.command = .{ .cancel_control = .{ .effect = if (state.fenced == null) .fenced else .reserved, .binding = original } };
                            } else if (state.cleanup == null) {
                                result.command = .{ .cancel_cleanup = binding };
                            } else if (!state.artifacts_retired) {
                                physical_page = try gc.Page.prepareGeneration(a, null, h.db.core, binding.index);
                                result.command = .{ .cancel_artifacts = try (physical_page orelse return error.PrivateIndexCancellationPending).command(binding) };
                            } else if (!state.claims_retired) {
                                var read = try h.db.core.store.beginReadTxn();
                                defer read.abort();
                                claim_page = try claims.GcPage.prepare(a, null, &read, binding);
                                result.command = .{ .cancel_claims = try (claim_page orelse return error.PrivateIndexCancellationPending).command() };
                            } else result.command = .{ .cancel_complete = binding };
                        }
                        // An untouched owner needs immutable admission inputs.
                        // Return only its state; the receiver uses the existing
                        // raw-manifest/binding-only preparation entry point.
                    }
                },
                .release => |intent| {
                    var read = try h.db.core.store.beginReadTxn();
                    defer read.abort();
                    const record = try contract.Release.CancellationRecord.load(&read, intent);
                    if (record == null) try intent.requireCurrent(&read) else try contract.Release.CancellationRecord.verifyRecovery(&read);
                    result = .{ .progress = .{ .release = record }, .command = if (req.prepare == 1 and record == null) .{ .cancel_release = intent } else null };
                },
            }
            try result.validateFor(parsed.value);
            try ctx.ensureActive();
            var response = try BoundedOwnerJsonResponse(contract.CancellationPreparation.max_response_bytes).initSized(result);
            defer response.deinit();
            const used = try response.encode(result);
            try ctx.ensureActive();
            output.* = response.detach(used);
        }
    };
    Work.run(alloc, handle, request, context, out_response) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    };
    return .ok;
}

const RaftSchemaPreparation = struct {
    owner_id: *anyopaque,
    owner: *Handle,
    owner_slot: *HandleRegistry.Slot,
    root_generation: u64,
    term: u64,
    index: u64,
    prepared: @import("antfly_local_sources").storage_read_session_types.contract.Handle,
    applying: std.atomic.Mutex = .unlocked,
};
const RaftSchemaPreparationRegistry = HandleRegistryOf(RaftSchemaPreparation);
var raft_schema_preparations: RaftSchemaPreparationRegistry = .{};

fn raftSchemaRequestContext(request: *const kernel_owner_abi.RaftSchemaOwnerApplyRequest) !@import("antfly_local_sources").api_operation.RequestContext {
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version)
        return error.InvalidAbiVersion;
    const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
    if (request._reserved != 0 or request.table_name.len == 0 or request.table_name.ptr == null or
        request.table_name.len > std.math.maxInt(usize) or request.command.ptr == null or
        request.command.len < 48 or request.command.len > contract.Command.max_raft_wire_bytes or
        request.term == 0 or request.index == 0 or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0)
        return error.InvalidArgument;
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    try context.ensureActive();
    return context;
}

fn prepareRaftSchemaControl(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftSchemaOwnerApplyRequest) !kernel_owner_abi.RaftSchemaOwnerPreparationResult {
    const context = try raftSchemaRequestContext(request);
    const entered = handleRegistry().enter(owner) orelse return error.InvalidArgument;
    errdefer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return error.InvalidArgument;
    const physical_root = try handle.db.durableRootIncarnation();
    if (handle.storage_owner_schema_preparing.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return error.StorageBusy;
    errdefer handle.storage_owner_schema_preparing.store(false, .release);
    const schema_protocol = @import("antfly_local_sources").storage_read_session_types.contract;
    const prepared = try handle.db.retainRaftSchemaOwnerPreparation(request.command.slice(), handle.storage_owner_group_id, .{ .term = request.term, .index = request.index }, context);
    errdefer schema_protocol.call("close", .schema_preparation, prepared, .{prepared}) catch @panic("incompatible schema preparation owner");
    try context.ensureActive();
    const ticket = try handle.alloc.create(RaftSchemaPreparation);
    errdefer handle.alloc.destroy(ticket);
    ticket.* = .{ .owner_id = owner.?, .owner = handle, .owner_slot = entered[1], .root_generation = handle.storage_owner_root_generation, .term = request.term, .index = request.index, .prepared = prepared };
    var result: kernel_owner_abi.RaftSchemaOwnerPreparationResult = .{ .prepared = try raft_schema_preparations.register(ticket), .root_generation = handle.storage_owner_root_generation };
    std.mem.writeInt(u128, &result.physical_root_incarnation_le, physical_root, .little);
    return result;
}

/// Heavy preparation and registration happen on control, never node progress.
/// An exact owner registry pin prevents close/free until worker destruction.
pub fn storageOwnerPrepareRaftSchemaControl(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftSchemaOwnerApplyRequest, out_prepared: *kernel_owner_abi.RaftSchemaOwnerPreparationResult, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_prepared.* = .{};
    out_failure.* = .{};
    out_prepared.* = prepareRaftSchemaControl(owner, request) catch |err| {
        out_failure.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftSchemaOwnerApplyRequest.operation);
        return out_failure.status;
    };
    return .ok;
}

fn applyPreparedRaftSchemaControl(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftSchemaOwnerPreparedApplyRequest) !void {
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return error.InvalidAbiVersion;
    if (request._reserved != 0 or request.term == 0 or request.index == 0 or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0) return error.InvalidArgument;
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    try context.ensureActive();
    const entered = raft_schema_preparations.enter(request.prepared) orelse return error.InvalidArgument;
    defer RaftSchemaPreparationRegistry.leave(entered[1]);
    const ticket = entered[0];
    if (owner != ticket.owner_id or request.term != ticket.term or request.index != ticket.index) return error.InvalidArgument;
    const owner_entered = handleRegistry().enter(owner) orelse return error.InvalidArgument;
    defer HandleRegistry.leave(owner_entered[1]);
    if (owner_entered[0] != ticket.owner or ticket.root_generation != ticket.owner.storage_owner_root_generation) return error.SchemaValidationJobChanged;
    // Concurrent misuse never blocks progress behind another apply invocation.
    if (!ticket.applying.tryLock()) return error.StorageBusy;
    defer ticket.applying.unlock();
    const protocol = @import("antfly_local_sources").storage_read_session_types.contract;
    try protocol.call("apply_schema", .schema_preparation, ticket.prepared, .{ ticket.prepared, request.term, request.index, context });
    // Leave retained buffers to the control worker. No fallible post-commit
    // acknowledgement or caller callback can turn this commit into an error.
}

pub fn storageOwnerApplyPreparedRaftSchemaControl(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftSchemaOwnerPreparedApplyRequest, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_failure.* = .{};
    applyPreparedRaftSchemaControl(owner, request) catch |err| {
        out_failure.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftSchemaOwnerPreparedApplyRequest.operation);
        return out_failure.status;
    };
    return .ok;
}

pub fn storageOwnerDestroyRaftSchemaPreparation(prepared: ?*anyopaque) callconv(.c) void {
    const closed = raft_schema_preparations.beginClose(prepared) orelse return;
    const ticket = closed[0];
    const slot = ticket.owner_slot;
    const protocol = @import("antfly_local_sources").storage_read_session_types.contract;
    protocol.call("close", .schema_preparation, ticket.prepared, .{ticket.prepared}) catch @panic("incompatible schema preparation owner");
    ticket.owner.storage_owner_schema_preparing.store(false, .release);
    ticket.owner.alloc.destroy(ticket);
    HandleRegistry.leave(slot);
    raft_schema_preparations.finishClose(closed[1]);
}

/// Private applying-state-machine port. No ordinary batch parser or metadata
/// hint may select the separate committed position accepted here.
pub fn storageOwnerApplyRaftSchemaControl(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.RaftSchemaOwnerApplyRequest,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftSchemaOwnerApplyRequest.operation);
            return out.status;
        }
    };
    const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
    const context = raftSchemaRequestContext(request) catch |err| return Failure.result(err, out_failure);
    const handle = asHandle(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const command = contract.Command.decodeRaft(request.command.slice()) catch |err| return Failure.result(err, out_failure);
    handle.db.applyRaftSchemaOwnerCommand(command, handle.storage_owner_group_id, .{ .term = request.term, .index = request.index }, context) catch |err|
        return Failure.result(err, out_failure);
    return .ok;
}

/// Read-only native schema observation; no caller-selected commit position.
pub fn storageOwnerNativeSchemaObservationJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.NativeSchemaOwnerObservationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.table_name.len == 0 or request.table_name.ptr == null or
        request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0 or
        request.binding_json.len == 0 or request.binding_json.ptr == null or request.binding_json.len > 8192)
        return .invalid_argument;
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    context.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    const entered = handleRegistry().enter(owner) orelse return .invalid_argument;
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const job = @import("antfly_local_sources").storage_db_relational_nullability_job;
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const binding = record_reader.parseFromSliceLeaky(job.Binding, fixed.allocator(), request.binding_json.slice(), .{ .ignore_unknown_fields = false }) catch return .invalid_argument;
    binding.validate() catch return .invalid_argument;
    if (binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
    const result = handle.db.observeNativeSchemaOwner(binding, context) catch |err| return storageOwnerStatusFromError(err);
    var response = BoundedOwnerJsonResponse(db_mod.DB.NativeSchemaOwnerControl.Observation.max_wire_bytes).init() catch |err| return storageOwnerStatusFromError(err);
    defer response.deinit();
    return response.finish(result, out_response);
}

pub fn storageOwnerRaftSchemaObservationJson(owner: ?*anyopaque, request: *const kernel_owner_abi.RaftSchemaOwnerObservationRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.RaftSchemaOwnerObservationRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.table_name.len == 0 or request.table_name.ptr == null or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0 or
        request.binding_json.len == 0 or request.binding_json.ptr == null or request.binding_json.len > 8192) return Failure.result(error.InvalidArgument, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const entered = handleRegistry().enter(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const binding = record_reader.parseFromSliceLeaky(contract.Binding, fixed.allocator(), request.binding_json.slice(), .{ .ignore_unknown_fields = false }) catch return Failure.result(error.InvalidArgument, out_failure);
    const result = handle.db.observeRaftSchemaOwner(binding, handle.storage_owner_group_id, context) catch |err| return Failure.result(err, out_failure);
    var response = BoundedOwnerJsonResponse(contract.RaftObservation.max_wire_bytes).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const used = response.encode(result) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerSchemaAuditJson(owner: ?*anyopaque, request: *const kernel_owner_abi.SchemaOwnerAuditRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.SchemaOwnerAuditRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_schema_owner_contract;
    const wire = local.storage_db_relational_schema_root_contract;
    if (request.table_name.len == 0 or request.table_name.ptr == null or request.table_name.len > std.math.maxInt(usize) or
        request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0 or
        request.binding_json.len == 0 or request.binding_json.ptr == null or request.binding_json.len > contract.max_header or
        (request.inputs.len != 0 and request.inputs.ptr == null) or request.inputs.len > contract.max_input_bytes or
        request.signing_root_dir.len == 0 or request.signing_root_dir.ptr == null or request.signing_root_dir.len > 4096 or
        std.mem.allEqual(u8, &request.signing_root_incarnation_le, 0)) return Failure.result(error.InvalidArgument, out_failure);
    const budget: wire.AuditBudget = .{ .records = request.records, .time_ns = request.time_ns };
    budget.validate() catch |err| return Failure.result(err, out_failure);
    const context: local.api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const entered = handleRegistry().enter(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const binding = record_reader.parseFromSliceLeaky(contract.Binding, fixed.allocator(), request.binding_json.slice(), .{ .ignore_unknown_fields = false }) catch return Failure.result(error.InvalidArgument, out_failure);
    binding.validate() catch |err| return Failure.result(err, out_failure);
    if (!binding.fence.namespace.eql(handle.db.core.identity_namespace)) return Failure.result(error.IdentityNamespaceMismatch, out_failure);
    if (binding.fence.owner_group_id != handle.storage_owner_group_id) return Failure.result(error.SchemaValidationJobChanged, out_failure);
    if (std.mem.indexOfScalar(u8, request.signing_root_dir.slice(), 0) != null) return Failure.result(error.InvalidArgument, out_failure);
    if (handle.storage_owner_schema_preparing.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return Failure.result(error.StorageBusy, out_failure);
    defer handle.storage_owner_schema_preparing.store(false, .release);
    var response = BoundedOwnerJsonResponse(wire.AuditResult.max_wire_bytes).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const result = handle.db.stepSchemaOwnerRowAudit(handle.storage_owner_group_id, binding, request.inputs.slice(), .{ .records = budget.records, .time_ns = budget.time_ns }, request.signing_root_dir.slice(), std.mem.readInt(u128, &request.signing_root_incarnation_le, .little), context) catch |err| return Failure.result(err, out_failure);
    const used = response.encode(result) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerSchemaPreparationJson(owner: ?*anyopaque, request: *const kernel_owner_abi.SchemaOwnerPreparationRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.SchemaOwnerPreparationRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_schema_owner_contract;
    if (request.table_name.len == 0 or request.table_name.ptr == null or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0 or
        request.descriptor_json.len == 0 or request.descriptor_json.ptr == null or request.descriptor_json.len > contract.max_header or
        request.inputs.len == 0 or request.inputs.ptr == null or request.inputs.len > contract.max_input_bytes) return Failure.result(error.InvalidArgument, out_failure);
    const context: local.api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const entered = handleRegistry().enter(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const descriptor = record_reader.parseFromSliceLeaky(contract.PreparationDescriptor, fixed.allocator(), request.descriptor_json.slice(), .{ .ignore_unknown_fields = false }) catch return Failure.result(error.InvalidArgument, out_failure);
    descriptor.validate() catch |err| return Failure.result(err, out_failure);
    if (!descriptor.fence.namespace.eql(handle.db.core.identity_namespace)) return Failure.result(error.IdentityNamespaceMismatch, out_failure);
    if (descriptor.fence.owner_group_id != handle.storage_owner_group_id) return Failure.result(error.SchemaValidationJobChanged, out_failure);
    if (handle.storage_owner_schema_preparing.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return Failure.result(error.StorageBusy, out_failure);
    defer handle.storage_owner_schema_preparing.store(false, .release);
    const resources = local.storage_resource_manager;
    var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
    defer if (budget) |*value| value.deinit();
    const task_alloc = if (budget) |*value| value.allocator() else handle.alloc;

    const Check = struct {
        fn active(raw: ?*anyopaque) anyerror!void {
            const value: *const local.api_operation.RequestContext = @ptrCast(@alignCast(raw.?));
            try value.ensureActive();
        }
    };
    var candidate = local.storage_db_relational_nullability_job.Candidate.fromPreparationInputs(task_alloc, request.inputs.slice(), descriptor.fence.namespace.table_id, descriptor.purpose, .{ .context = @constCast(&context), .checkpoint = Check.active }) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    };
    defer candidate.deinit();
    if (!std.mem.eql(u8, candidate.inputs, request.inputs.slice())) return Failure.result(error.InvalidSchemaValidationJob, out_failure);
    if (candidate.tableName()) |name| if (!std.mem.eql(u8, name, request.table_name.slice())) return Failure.result(error.SchemaValidationJobChanged, out_failure);
    const observed = handle.db.prepareSchemaOwnerObservation(&candidate, descriptor.id, descriptor.provisional_plan, descriptor.fence, descriptor.authority, context) catch |err| {
        if (budget) |value| if (value.denied()) return Failure.result(error.ResourceBudgetExceeded, out_failure);
        return Failure.result(err, out_failure);
    };
    var response = BoundedOwnerJsonResponse(contract.Preparation.max_wire_bytes).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const used = response.encode(observed) catch |err| return Failure.result(err, out_failure);
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

fn prepareSchemaProposal(owner: ?*anyopaque, request: *const kernel_owner_abi.SchemaOwnerProposalRequest) !kernel_owner_abi.SchemaOwnerProposalResult {
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_schema_owner_contract;
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return error.InvalidAbiVersion;
    if (request.table_name.len == 0 or request.table_name.ptr == null or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0 or
        request.descriptor_json.len == 0 or request.descriptor_json.ptr == null or request.descriptor_json.len > contract.max_header or
        request.records == 0 or request.records > 65_536 or request.time_ns == 0 or request.time_ns > std.time.ns_per_s) return error.InvalidArgument;
    const context: local.api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    try context.ensureActive();
    const entered = handleRegistry().enter(owner) orelse return error.InvalidArgument;
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return error.InvalidArgument;
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const descriptor = record_reader.parseFromSliceLeaky(contract.CommandDescriptor, fixed.allocator(), request.descriptor_json.slice(), .{ .ignore_unknown_fields = false }) catch return error.InvalidArgument;
    try descriptor.binding.validate();
    if (descriptor.binding.authority != .raft) return error.InvalidControlReceiptPosition;
    if (descriptor.binding.fence.owner_group_id != handle.storage_owner_group_id) return error.SchemaValidationJobChanged;
    if (!descriptor.binding.fence.namespace.eql(handle.db.core.identity_namespace)) return error.IdentityNamespaceMismatch;
    if (descriptor.action != .page and descriptor.action != .reconcile_transactions) return error.InvalidArgument;
    if (handle.storage_owner_schema_preparing.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return error.StorageBusy;
    defer handle.storage_owner_schema_preparing.store(false, .release);
    const prepared = try handle.db.prepareSchemaOwnerProposalBytes(std.heap.c_allocator, descriptor, .{ .records = request.records, .time_ns = request.time_ns }, context);
    errdefer if (prepared) |bytes| std.heap.c_allocator.free(bytes);
    var result: kernel_owner_abi.SchemaOwnerProposalResult = .{ .root_generation = handle.storage_owner_root_generation };
    std.mem.writeInt(u128, &result.physical_root_incarnation_le, try handle.db.durableRootIncarnation(), .little);
    if (prepared) |bytes| result.command = .{ .ptr = bytes.ptr, .len = @intCast(bytes.len) };
    try context.ensureActive();
    return result;
}

/// Producer-side reads are separate from committed apply tickets. In
/// particular, no borrowed callback or row snapshot survives this invocation.
pub fn storageOwnerPrepareSchemaProposal(owner: ?*anyopaque, request: *const kernel_owner_abi.SchemaOwnerProposalRequest, out_response: *kernel_owner_abi.SchemaOwnerProposalResult, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    out_response.* = prepareSchemaProposal(owner, request) catch |err| {
        out_failure.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.SchemaOwnerProposalRequest.operation);
        return out_failure.status;
    };
    return .ok;
}

pub fn storageOwnerNativeSchemaControlJson(owner: ?*anyopaque, request: *const kernel_owner_abi.NativeSchemaOwnerControlRequest, out_response: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.NativeSchemaOwnerControlRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    const local = @import("antfly_local_sources");
    const contract = local.storage_db_relational_schema_owner_contract;
    if (request.table_name.len == 0 or request.table_name.ptr == null or request.control.has_execution_deadline > 1 or
        request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0) or
        request.control.table_name.len != 0 or request.control.request_json.len != 0 or
        request.descriptor_json.len == 0 or request.descriptor_json.ptr == null or request.descriptor_json.len > contract.max_header or
        request.payload.len > contract.max_input_bytes or (request.payload.len != 0 and request.payload.ptr == null) or
        request.records == 0 or request.records > 65_536 or request.time_ns == 0 or request.time_ns > std.time.ns_per_s) return Failure.result(error.InvalidArgument, out_failure);
    const context: local.api_operation.RequestContext = .{
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const entered = handleRegistry().enter(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    var scratch: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const descriptor = record_reader.parseFromSliceLeaky(contract.CommandDescriptor, fixed.allocator(), request.descriptor_json.slice(), .{ .ignore_unknown_fields = false }) catch return Failure.result(error.InvalidArgument, out_failure);
    if (descriptor.binding.fence.owner_group_id != handle.storage_owner_group_id) return Failure.result(error.SchemaValidationJobChanged, out_failure);
    if (descriptor.binding.authority != .native) return Failure.result(error.InvalidControlReceiptPosition, out_failure);
    if (handle.storage_owner_schema_preparing.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) return Failure.result(error.StorageBusy, out_failure);
    defer handle.storage_owner_schema_preparing.store(false, .release);
    // Own response memory BEFORE admission. Cancellation/allocation failure
    // after commit must never masquerade as a rolled-back native mutation.
    var response = BoundedOwnerJsonResponse(contract.NativeObservation.max_wire_bytes).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const outcome = handle.db.executeNativeSchemaOwnerControl(.{ .binding = descriptor.binding, .action = descriptor.action, .payload = request.payload.slice() }, .{ .records = request.records, .time_ns = request.time_ns }, context) catch |err| return Failure.result(err, out_failure);
    const used = response.encode(outcome) catch |err| return Failure.result(err, out_failure);
    out_response.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerNativeIndexControlJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.NativeIndexOwnerControlRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.operation == .claims) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        if (request.manifest.len != 0 or request.request_json.len == 0 or request.request_json.ptr == null or
            request.request_json.len > native.max_claim_wire_bytes) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerClaimCommand, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer parsed.deinit();
        if (parsed.value.binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var prepared_claims = handle.db.prepareNativeIndexOwnerClaims(parsed.value) catch |err| return storageOwnerStatusFromError(err);
        defer prepared_claims.deinit();
        return applyNativeIndexPreparedResponse(handle, &prepared_claims, out_response);
    }
    // Headers/bindings contain only fixed-size identities. Large schema inputs
    // remain raw borrowed bytes rather than another JSON/base64 representation.
    if (request.request_json.len == 0 or request.request_json.ptr == null or request.request_json.len > 32 * 1024) return .invalid_argument;
    if (request.operation == .consume) {
        if (request.manifest.len != 0 or request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
            request.control.table_name.len != 0 or request.control.request_json.len != 0) return .invalid_argument;
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        const resources = @import("antfly_local_sources").storage_resource_manager;
        var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
        defer if (budget) |*value| value.deinit();
        const alloc = if (budget) |*value| value.allocator() else handle.alloc;
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
        context.ensureActive() catch |err| return storageOwnerStatusFromError(err);
        var parsed = record_reader.parseFromSlice(native.ConsumeCommand, alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always }) catch |err| {
            if (budget) |value| if (value.denied()) return storageOwnerStatusFromError(error.ResourceBudgetExceeded);
            return storageOwnerStatusFromError(err);
        };
        defer parsed.deinit();
        if (parsed.value.binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var prepared = handle.db.prepareNativeIndexSourceConsumptionControlled(alloc, parsed.value, context) catch |err| {
            if (budget) |value| if (value.denied()) return storageOwnerStatusFromError(error.ResourceBudgetExceeded);
            return storageOwnerStatusFromError(err);
        };
        defer prepared.deinit();
        const status = applyNativeIndexPreparedResponse(handle, &prepared, out_response);
        // Mirrored payload preparation also uses this working-set allocator.
        // Never relabel a successfully committed response as an admission error.
        if (status != .ok) if (budget) |value| if (value.denied()) return storageOwnerStatusFromError(error.ResourceBudgetExceeded);
        return status;
    }
    if (request.operation == .source) {
        if (request.manifest.len != 0 or request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
            request.control.table_name.len != 0 or request.control.request_json.len != 0) return .invalid_argument;
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        var parsed = record_reader.parseFromSlice(native.Identity, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always }) catch |err| return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        const resources = @import("antfly_local_sources").storage_resource_manager;
        var budget = if (handle.db.core.index_manager.resource_manager) |manager| resources.BudgetedAllocator.initReclaiming(manager, .relational_preparation_working_set, handle.alloc, 1) else null;
        defer if (budget) |*value| value.deinit();
        const alloc = if (budget) |*value| value.allocator() else handle.alloc;
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
        var result = handle.db.readNativeIndexClaimSource(alloc, parsed.value, context) catch |err| {
            if (budget) |value| if (value.denied()) return storageOwnerStatusFromError(error.ResourceBudgetExceeded);
            return storageOwnerStatusFromError(err);
        };
        defer result.deinit();
        const encoded = if (result.batch) |batch| alloc.alloc(u8, std.base64.standard.Encoder.calcSize(batch.payload.len)) catch |err| {
            if (budget) |value| if (value.denied()) return storageOwnerStatusFromError(error.ResourceBudgetExceeded);
            return storageOwnerStatusFromError(err);
        } else null;
        defer if (encoded) |bytes| alloc.free(bytes);
        if (encoded) |bytes| _ = std.base64.standard.Encoder.encode(bytes, result.batch.?.payload);
        const wire: native.SourceWire = .{ .binding = result.binding, .header = if (result.batch) |batch| batch.header else null, .payload_b64 = encoded, .consumed = result.consumed, .replication_pending = result.replication_pending, .error_name = result.error_name };
        context.ensureActive() catch |err| return storageOwnerStatusFromError(err);
        const response = std.json.Stringify.valueAlloc(std.heap.c_allocator, wire, .{}) catch |err| return storageOwnerStatusFromError(err);
        if (response.len > native.SourceWire.max_wire_bytes) {
            std.heap.c_allocator.free(response);
            return .invalid_argument;
        }
        out_response.* = .{ .ptr = response.ptr, .len = response.len };
        return .ok;
    }
    if (request.operation == .build) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        if (request.manifest.len > native.AuditRoot.max_wire_bytes or (request.manifest.len != 0 and request.manifest.ptr == null) or request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
            request.control.table_name.len != 0 or request.control.request_json.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerBuildRequest, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer parsed.deinit();
        if (parsed.value.identity.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var root_scope: ?std.json.Parsed(native.AuditRoot) = null;
        defer if (root_scope) |*value| value.deinit();
        if (parsed.value.target_expectation != null) {
            if (request.manifest.len == 0) return .invalid_argument;
            root_scope = record_reader.parseFromSlice(native.AuditRoot, handle.alloc, request.manifest.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always, .max_value_len = native.AuditRoot.max_wire_bytes }) catch |err| return switch (err) {
                error.OutOfMemory => .out_of_memory,
                else => .invalid_argument,
            };
            root_scope.?.value.validate() catch return .invalid_argument;
        } else if (request.manifest.len != 0) return .invalid_argument;
        var response = NativeIndexResponse.init() catch |err| return storageOwnerStatusFromError(err);
        defer response.deinit();
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{
            .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
            .cancellation = ownerQueryCancellation(&request.control),
        };
        const result = handle.db.stepNativeIndexOwnerBuild(request.table_name.slice(), parsed.value, context) catch |err| return storageOwnerStatusFromError(err);
        // A newly committed canonical page consumes this turn. Only an inert
        // observation of ready progress can advance one root-local audit page.
        if (result == .generation and result.generation.duplicate and !result.generation.replication_pending and result.generation.record.fields.phase == .ready) {
            const root = root_scope.?.value;
            const summary = handle.db.stepNativeIndexOwnerAudit(request.table_name.slice(), parsed.value, root.root_dir, root.root_incarnation, context) catch |err| return nativeIndexValidationStatus(err);
            const physical: native.AuditOutcome = .{ .binding = result.generation.binding, .expected = result.generation.record.expected, .audit = summary };
            // A complete root-local audit can seal one constant-sized logical
            // cut. Pending mirroring/signing is reported with the committed
            // outcome, never as an apparent rollback of that cut.
            const outcome: native.BuildResponse = if (summary.generation != null and summary.generation.?.phase == .ready) .{ .validated = .{ .physical = physical, .logical = handle.db.sealNativeIndexOwnerValidationAudited(parsed.value, physical, context) catch |err| return nativeIndexValidationStatus(err) } } else .{ .audit = physical };
            outcome.validateFor(parsed.value) catch |err| return storageOwnerStatusFromError(err);
            return response.finish(outcome, out_response);
        }
        return response.finish(result, out_response);
    }
    if (request.operation == .install) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        if (request.manifest.len == 0 or request.manifest.len > native.AuditRoot.max_wire_bytes or request.manifest.ptr == null or
            request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
            request.control.table_name.len != 0 or request.control.request_json.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(native.InstallationRequest, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer parsed.deinit();
        if (parsed.value.intent.validation.command.binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var root_scope = record_reader.parseFromSlice(native.AuditRoot, handle.alloc, request.manifest.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always, .max_value_len = native.AuditRoot.max_wire_bytes }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer root_scope.deinit();
        root_scope.value.validate() catch return .invalid_argument;
        // Allocate the response before an installation can durably commit.
        var response = NativeIndexResponse.init() catch |err| return storageOwnerStatusFromError(err);
        defer response.deinit();
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{
            .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
            .cancellation = ownerQueryCancellation(&request.control),
        };
        const result = handle.db.stepNativeIndexOwnerInstallation(request.table_name.slice(), parsed.value, root_scope.value.root_dir, root_scope.value.root_incarnation, context) catch |err| return nativeIndexValidationStatus(err);
        return response.finish(result, out_response);
    }
    inline for (.{ kernel_owner_abi.NativeIndexOwnerOperation.release, kernel_owner_abi.NativeIndexOwnerOperation.cancel_release }) |operation| if (request.operation == operation) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        if (request.manifest.len == 0 or request.manifest.len > native.AuditRoot.max_wire_bytes or request.manifest.ptr == null or
            request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
            request.control.table_name.len != 0 or request.control.request_json.len != 0) return .invalid_argument;
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{
            .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
            .cancellation = ownerQueryCancellation(&request.control),
        };
        context.ensureActive() catch |err| return storageOwnerStatusFromError(err);
        const Outcome = if (operation == .release) native.ReleaseOutcome else native.CancellationReleaseOutcome;
        var parsed = record_reader.parseFromSlice(@FieldType(Outcome, "intent"), handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer parsed.deinit();
        const binding = if (operation == .release) parsed.value.installed.command.validation.command.binding else parsed.value.canceled.binding;
        if (binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var root_scope = record_reader.parseFromSlice(native.AuditRoot, handle.alloc, request.manifest.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always, .max_value_len = native.AuditRoot.max_wire_bytes }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer root_scope.deinit();
        root_scope.value.validate() catch return .invalid_argument;
        const root = @import("antfly_local_sources").storage_db_root_signing_identity.loadPublic(handle.alloc, handle.db.backend_runtime.io() orelse std.Options.debug_io, root_scope.value.root_dir) catch |err| return nativeIndexValidationStatus(err);
        if (root.root_incarnation != root_scope.value.root_incarnation) return nativeIndexValidationStatus(error.PrivateIndexRootRecoveryRequired);
        var prepared = (if (operation == .release) handle.db.prepareNativeIndexOwnerRelease(parsed.value, context) else handle.db.prepareNativeIndexOwnerCancellationRelease(parsed.value, context)) catch |err| return storageOwnerStatusFromError(err);
        defer prepared.deinit();
        return applyNativeIndexPreparedResponse(handle, &prepared, out_response);
    };
    if (request.operation == .cancel_complete) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        if (request.manifest.len == 0 or request.manifest.len > native.AuditRoot.max_wire_bytes or request.manifest.ptr == null or
            request.control.version != kernel_owner_abi.query_abi_version or request.control.has_execution_deadline > 1 or
            request.control.table_name.len != 0 or request.control.request_json.len != 0) return .invalid_argument;
        const context: @import("antfly_local_sources").api_operation.RequestContext = .{
            .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
            .cancellation = ownerQueryCancellation(&request.control),
        };
        context.ensureActive() catch |err| return storageOwnerStatusFromError(err);
        var parsed = record_reader.parseFromSlice(native.Identity, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always, .max_value_len = 128 }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer parsed.deinit();
        parsed.value.validate() catch return .invalid_argument;
        if (parsed.value.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var root_scope = record_reader.parseFromSlice(native.AuditRoot, handle.alloc, request.manifest.slice(), .{ .ignore_unknown_fields = false, .allocate = .alloc_always, .max_value_len = native.AuditRoot.max_wire_bytes }) catch |err| return switch (err) {
            error.OutOfMemory => .out_of_memory,
            else => .invalid_argument,
        };
        defer root_scope.deinit();
        root_scope.value.validate() catch return .invalid_argument;
        const root = @import("antfly_local_sources").storage_db_root_signing_identity.loadPublic(handle.alloc, handle.db.backend_runtime.io() orelse std.Options.debug_io, root_scope.value.root_dir) catch |err| return nativeIndexValidationStatus(err);
        if (root.root_incarnation != root_scope.value.root_incarnation) return nativeIndexValidationStatus(error.PrivateIndexRootRecoveryRequired);
        var prepared = handle.db.prepareNativeIndexOwnerCancellationCompletion(parsed.value, context) catch |err| return storageOwnerStatusFromError(err);
        defer prepared.deinit();
        return applyNativeIndexPreparedResponse(handle, &prepared, out_response);
    }
    if (request.operation == .receipt) {
        if (request.manifest.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerReceiptRequest, handle.alloc, request.request_json.slice(), .{}) catch |err|
            return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.identity.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        const state = handle.db.nativeIndexOwnerReceipt(parsed.value) catch |err| return storageOwnerStatusFromError(err);
        const response = std.json.Stringify.valueAlloc(std.heap.c_allocator, state, .{}) catch |err| return storageOwnerStatusFromError(err);
        out_response.* = .{ .ptr = response.ptr, .len = response.len };
        return .ok;
    }
    if (request.operation == .inspect) {
        if (request.manifest.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerIdentity, handle.alloc, request.request_json.slice(), .{}) catch |err|
            return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        const state = handle.db.nativeIndexOwnerState(parsed.value) catch |err| return storageOwnerStatusFromError(err);
        const response = std.json.Stringify.valueAlloc(std.heap.c_allocator, state, .{}) catch |err| return storageOwnerStatusFromError(err);
        out_response.* = .{ .ptr = response.ptr, .len = response.len };
        return .ok;
    }
    if (request.operation == .cancel_inspect) {
        if (request.manifest.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerIdentity, handle.alloc, request.request_json.slice(), .{}) catch |err|
            return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        const state = handle.db.nativeIndexOwnerCancellationState(parsed.value) catch |err|
            return storageOwnerStatusFromError(err);
        var response = NativeIndexResponse.init() catch |err| return storageOwnerStatusFromError(err);
        defer response.deinit();
        return response.finish(state, out_response);
    }
    if (request.operation == .cancel_admit or request.operation == .cancel_fence or request.operation == .cancel_reserve) {
        var prepared = if (request.operation == .cancel_admit) blk: {
            if (request.manifest.len == 0 or request.manifest.len > db_mod.DB.PreparedNativeIndexOwnerControl.max_manifest_bytes) return .invalid_argument;
            var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerAdmission, handle.alloc, request.request_json.slice(), .{}) catch |err|
                return storageOwnerStatusFromError(err);
            defer parsed.deinit();
            if (parsed.value.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
            break :blk handle.db.prepareNativeIndexOwnerCancellationAdmission(parsed.value, request.manifest.slice()) catch |err|
                return storageOwnerStatusFromError(err);
        } else blk: {
            if (request.manifest.len != 0) return .invalid_argument;
            var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerCommand, handle.alloc, request.request_json.slice(), .{}) catch |err|
                return storageOwnerStatusFromError(err);
            defer parsed.deinit();
            const effect: @FieldType(db_mod.DB.NativeIndexOwnerCommand, "effect") = if (request.operation == .cancel_fence) .fenced else .reserved;
            if (parsed.value.effect != effect or parsed.value.inputs_b64 != null or
                parsed.value.binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
            break :blk handle.db.prepareNativeIndexOwnerCancellationControl(parsed.value) catch |err|
                return storageOwnerStatusFromError(err);
        };
        defer prepared.deinit();
        return applyNativeIndexPreparedResponse(handle, &prepared, out_response);
    }
    if (request.operation == .cancel_gc_page or request.operation == .cancel_claim_gc_page) {
        if (request.manifest.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerIdentity, handle.alloc, request.request_json.slice(), .{}) catch |err|
            return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var response = NativeIndexResponse.init() catch |err| return storageOwnerStatusFromError(err);
        defer response.deinit();
        if (request.operation == .cancel_claim_gc_page) {
            const outcome = handle.db.collectCanceledNativeIndexClaimsStep(parsed.value) catch |err|
                return storageOwnerStatusFromError(err);
            return response.finish(outcome, out_response);
        }
        const outcome = handle.db.collectCanceledNativeIndexGarbageStep(parsed.value) catch |err|
            return storageOwnerStatusFromError(err);
        return response.finish(outcome, out_response);
    }
    if (request.operation == .cancel_cleanup) {
        if (request.manifest.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerIdentity, handle.alloc, request.request_json.slice(), .{}) catch |err|
            return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var cleanup = handle.db.prepareNativeIndexOwnerCleanup(parsed.value) catch |err|
            return storageOwnerStatusFromError(err);
        defer cleanup.deinit();
        return applyNativeIndexPreparedResponse(handle, &cleanup, out_response);
    }
    if (request.operation == .cancel_intent) {
        if (request.manifest.len != 0) return .invalid_argument;
        var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerAdmission, handle.alloc, request.request_json.slice(), .{}) catch |err|
            return storageOwnerStatusFromError(err);
        defer parsed.deinit();
        if (parsed.value.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        var cancellation = handle.db.prepareNativeIndexOwnerCancellation(parsed.value) catch |err|
            return storageOwnerStatusFromError(err);
        defer cancellation.deinit();
        return applyNativeIndexPreparedResponse(handle, &cancellation, out_response);
    }
    var prepared = switch (request.operation) {
        .admit => blk: {
            if (request.manifest.len == 0 or request.manifest.len > db_mod.DB.PreparedNativeIndexOwnerControl.max_manifest_bytes) return .invalid_argument;
            var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerAdmission, handle.alloc, request.request_json.slice(), .{}) catch |err|
                return storageOwnerStatusFromError(err);
            defer parsed.deinit();
            if (parsed.value.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
            break :blk handle.db.prepareNativeIndexOwnerAdmission(parsed.value, request.manifest.slice()) catch |err|
                return storageOwnerStatusFromError(err);
        },
        .fence, .reserve => blk: {
            if (request.manifest.len != 0) return .invalid_argument;
            var parsed = record_reader.parseFromSlice(db_mod.DB.NativeIndexOwnerCommand, handle.alloc, request.request_json.slice(), .{}) catch |err|
                return storageOwnerStatusFromError(err);
            defer parsed.deinit();
            const effect: @FieldType(db_mod.DB.NativeIndexOwnerCommand, "effect") = if (request.operation == .fence) .fenced else .reserved;
            if (parsed.value.effect != effect or parsed.value.inputs_b64 != null or
                parsed.value.binding.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
            break :blk handle.db.prepareNativeIndexOwnerControl(parsed.value) catch |err|
                return storageOwnerStatusFromError(err);
        },
        else => return .invalid_argument,
    };
    defer prepared.deinit();
    return applyNativeIndexPreparedResponse(handle, &prepared, out_response);
}

/// All bounded native-index mutation responses reserve ownership before commit.
/// Serialization and transfer do not allocate after the durable mutation.
fn nativeIndexValidationStatus(err: anyerror) kernel_owner_abi.Status {
    return storageOwnerStatusFromError(switch (err) {
        error.PrivateIndexAuditScopeChanged,
        error.InvalidRelationalIndexValidation,
        error.InvalidPrivateIndexClaimInventory,
        error.InvalidPrivateIndexNativeReceipt,
        error.InvalidRootSigningIdentity,
        error.RootSigningIdentityRootChanged,
        error.InsecureRootSigningIdentity,
        error.FileNotFound,
        => error.PrivateIndexRootRecoveryRequired,
        else => err,
    });
}

const NativeIndexResponse = BoundedOwnerJsonResponse(@import("antfly_local_sources").storage_db_relational_index_owner_control.max_response_bytes);

fn BoundedOwnerJsonResponse(comptime max_bytes: usize) type {
    return struct {
        buffer: ?[]u8,

        fn init() !@This() {
            return .{ .buffer = try std.heap.c_allocator.alloc(u8, max_bytes) };
        }

        /// Large bounded pages allocate their actual encoded size rather than
        /// their worst-case wire limit. Counting borrows the prepared page.
        fn initSized(outcome: anytype) !@This() {
            var scratch: [256]u8 = undefined;
            var count = std.Io.Writer.Discarding.init(&scratch);
            try std.json.Stringify.value(outcome, .{}, &count.writer);
            if (count.fullCount() > max_bytes) return error.TransactionTooLarge;
            return .{ .buffer = try std.heap.c_allocator.alloc(u8, @intCast(count.fullCount())) };
        }

        fn deinit(self: *@This()) void {
            if (self.buffer) |buffer| std.heap.c_allocator.free(buffer);
            self.* = undefined;
        }

        fn encode(self: *@This(), outcome: anytype) !usize {
            var writer: std.Io.Writer = .fixed(self.buffer.?);
            try std.json.Stringify.value(outcome, .{}, &writer);
            return writer.end;
        }

        fn detach(self: *@This(), used: usize) kernel_owner_abi.OwnedBytes {
            const buffer = self.buffer.?;
            // The C allocator guarantees in-place shrink, unlike general allocators.
            const resized = std.heap.c_allocator.resize(buffer, used);
            std.debug.assert(resized);
            self.buffer = null;
            return .{ .ptr = buffer.ptr, .len = used };
        }

        fn finish(self: *@This(), outcome: anytype, out_response: *kernel_owner_abi.OwnedBytes) kernel_owner_abi.Status {
            const used = self.encode(outcome) catch |err| return storageOwnerStatusFromError(err);
            out_response.* = self.detach(used);
            return .ok;
        }
    };
}

fn applyNativeIndexPreparedResponse(handle: anytype, prepared: anytype, out_response: *kernel_owner_abi.OwnedBytes) kernel_owner_abi.Status {
    var response = NativeIndexResponse.init() catch |err| return storageOwnerStatusFromError(err);
    defer response.deinit();
    const outcome = (if (comptime @TypeOf(prepared.*) == db_mod.DB.PreparedNativeIndexOwnerCancellationControl)
        handle.db.applyPreparedNativeIndexOwnerCancellationControl(prepared, null)
    else if (comptime @TypeOf(prepared.*) == db_mod.DB.PreparedNativeIndexOwnerCleanup)
        handle.db.applyPreparedNativeIndexOwnerCleanup(prepared, null)
    else if (comptime @TypeOf(prepared.*) == db_mod.DB.PreparedNativeIndexOwnerCancellation)
        handle.db.applyPreparedNativeIndexOwnerCancellation(prepared, null)
    else if (comptime @TypeOf(prepared.*) == db_mod.DB.PreparedNativeIndexOwnerClaims)
        handle.db.applyPreparedNativeIndexOwnerClaims(prepared, null)
    else if (comptime @TypeOf(prepared.*) == db_mod.DB.PreparedNativeIndexSourceConsumption)
        handle.db.applyPreparedNativeIndexSourceConsumption(prepared, null)
    else if (comptime @TypeOf(prepared.*) == @import("antfly_local_sources").storage_db_relational_index_owner_control.PreparedRelease)
        handle.db.applyPreparedNativeIndexOwnerRelease(prepared, null)
    else if (comptime @TypeOf(prepared.*) == @import("antfly_local_sources").storage_db_relational_index_owner_control.PreparedCancellationCompletion)
        handle.db.applyPreparedNativeIndexOwnerCancellationCompletion(prepared, null)
    else if (comptime @TypeOf(prepared.*) == @import("antfly_local_sources").storage_db_relational_index_owner_control.PreparedCancellationRelease)
        handle.db.applyPreparedNativeIndexOwnerCancellationRelease(prepared, null)
    else
        handle.db.applyPreparedNativeIndexOwnerControl(prepared, null)) catch |err|
        return storageOwnerStatusFromError(err);
    return response.finish(outcome, out_response);
}

const source_plan_wire = @import("antfly_local_sources").storage_source_plan_wire;
const source_plan_control = source_plan_wire.control;
fn sourcePlanInputStatus(err: anyerror) kernel_owner_abi.Status {
    return storageOwnerStatusFromError(switch (err) {
        error.OutOfMemory, error.InvalidSourceAdmission, error.SourcePayloadConflict, error.InvalidSourcePlanWire => err,
        else => error.InvalidSourcePlanWire,
    });
}
fn sourcePlanResponse(out: *kernel_owner_abi.OwnedBytes, value: anytype) kernel_owner_abi.Status {
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, value, .{}) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}
pub fn storageOwnerNativeSourcePlanControl(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > source_plan_wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var decoded = source_plan_wire.decode(handle.alloc, request.request_json.slice()) catch |err| return sourcePlanInputStatus(err);
    defer decoded.deinit();
    const result = handle.db.nativeSourcePlanControl(decoded.request) catch |err| return storageOwnerStatusFromError(err);
    return sourcePlanResponse(out, result);
}
pub fn storageOwnerOrderedSourcePlanControl(owner: ?*anyopaque, request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.raft_term == 0 or request.raft_index == 0 or request.request_json.len > source_plan_wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var decoded = source_plan_wire.decode(handle.alloc, request.request_json.slice()) catch |err| return sourcePlanInputStatus(err);
    defer decoded.deinit();
    const result = handle.db.applyOrderedSourcePlanControl(decoded.request, .{ .term = request.raft_term, .index = request.raft_index }, true) catch |err| return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    return sourcePlanResponse(out, result);
}
fn sourceScopeResponse(out: *kernel_owner_abi.OwnedBytes, command: @import("antfly_local_sources").storage_source_scope_control.Command, entry: @import("antfly_local_sources").storage_source_scope_control.scope.Cut, value: @import("antfly_local_sources").storage_source_scope_ordered.Outcome) kernel_owner_abi.Status {
    const bytes = @import("antfly_local_sources").storage_source_scope_ordered.encodeOutcome(std.heap.c_allocator, command, entry, value) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}
pub fn storageOwnerOrderedSourceScopeControl(owner: ?*anyopaque, request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const control = @import("antfly_local_sources").storage_source_scope_control;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.raft_term == 0 or request.raft_index == 0 or request.request_json.len > control.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const command = control.decodeCommand(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    const entry: db_mod.OrderedApplyReceipt = .{ .term = request.raft_term, .index = request.raft_index };
    const result = handle.db.applyOrderedSourceScopeControl(command, entry, true) catch |err| return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    return sourceScopeResponse(out, command, .{ .term = entry.term, .index = entry.index }, result);
}
pub fn storageOwnerOrderedSourceScopeOutcome(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const ordered = @import("antfly_local_sources").storage_source_scope_ordered;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > ordered.max_recovery_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const recovery = ordered.decodeRecovery(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    const result = handle.db.orderedSourceScopeOutcome(recovery) catch |err| return storageOwnerStatusFromError(err);
    return sourceScopeResponse(out, recovery.command, recovery.entry, result);
}
// Private apply-only boundary: the trusted Raft proposal path must obtain the
// coordinator observation independently before this command reaches storage.
// Apply-only: the term/index come from the actual committed Raft entry.
// This closes producer intake; it does not authorize first-strict activation.
pub fn storageOwnerOrderedLegacyTerminalResolution(owner: ?*anyopaque, request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    const ordered = @import("antfly_local_sources").storage_source_legacy_terminal_ordered;
    const policy = @import("antfly_local_sources").storage_source_producer_policy;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.raft_term == 0 or request.raft_index == 0 or request.request_json.len == 0 or request.request_json.len > policy.max_legacy_terminal_command_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const command = policy.decodeLegacyTerminalCommand(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    if (command.owner.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.HistoryResynchronizationRequired);
    const outcome = handle.db.resolveOrderedClosedLegacyTerminal(command.owner, command.proof, .{ .term = request.raft_term, .index = request.raft_index }) catch |err| return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    const bytes = ordered.encodeOutcome(std.heap.c_allocator, outcome) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerOrderedSourceProducerClosure(owner: ?*anyopaque, request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const policy = @import("antfly_local_sources").storage_source_producer_policy;
    const RoutedOwner = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.completion.RoutedOwner;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.raft_term == 0 or request.raft_index == 0 or request.request_json.len == 0 or request.request_json.len > 8192 or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(RoutedOwner, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    parsed.value.validate() catch |err| return storageOwnerStatusFromError(err);
    if (parsed.value.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.HistoryResynchronizationRequired);
    const result = handle.db.applyOrderedSourceProducerClosure(parsed.value, .{ .term = request.raft_term, .index = request.raft_index }, true) catch |err| return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, result, .{}) catch |err| return storageOwnerStatusFromError(err);
    if (bytes.len > policy.max_bytes) {
        std.heap.c_allocator.free(bytes);
        return storageOwnerStatusFromError(error.SourceAdmissionCorrupt);
    }
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}
pub fn storageOwnerOrderedSourceRetirement(owner: ?*anyopaque, request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const retirement = @import("antfly_local_sources").storage_source_scope_retirement;
    const ordered = @import("antfly_local_sources").storage_source_scope_retirement_ordered;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.raft_term == 0 or request.raft_index == 0 or request.request_json.len > retirement.max_command_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var command = retirement.decodeCommand(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer command.deinit();
    const result = handle.db.applyOrderedSourceRetirement(command.value, .{ .term = request.raft_term, .index = request.raft_index }, true) catch |err| return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    const bytes = ordered.encodeOutcome(std.heap.c_allocator, command.value, .{ .term = request.raft_term, .index = request.raft_index }, result) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}
pub fn storageOwnerSourceRetirementOutcome(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const ordered = @import("antfly_local_sources").storage_source_scope_retirement_ordered;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > ordered.max_query_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var query = ordered.decodeQuery(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    defer query.deinit();
    const result = handle.db.orderedSourceRetirementOutcome(query.value) catch |err| return storageOwnerStatusFromError(err);
    const bytes = ordered.encodeOutcome(std.heap.c_allocator, query.value.command, query.value.entry, result) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}
pub fn storageOwnerLegacyRecoveryInventory(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    const inventory = @import("antfly_local_sources").storage_source_legacy_inventory;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len == 0 or request.request_json.len > inventory.max_query_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const query = inventory.decodeQuery(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    if (query.owner.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.HistoryResynchronizationRequired);
    var result = handle.db.legacyRecoveryInventory(handle.alloc, query) catch |err| return storageOwnerStatusFromError(err);
    defer result.deinit(handle.alloc);
    const bytes = inventory.encodeObservation(std.heap.c_allocator, query, result) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerLegacyTerminalOutcome(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    const ordered = @import("antfly_local_sources").storage_source_legacy_terminal_ordered;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len == 0 or request.request_json.len > ordered.max_query_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const query = ordered.decodeQuery(handle.alloc, request.request_json.slice()) catch |err| return storageOwnerStatusFromError(err);
    if (query.owner.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.HistoryResynchronizationRequired);
    const result = handle.db.legacyTerminalOutcome(query) catch |err| return storageOwnerStatusFromError(err);
    const bytes = ordered.encodeObservation(std.heap.c_allocator, query, result) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerSourceProducerClosureObservation(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const wire = @import("antfly_local_sources").storage_source_producer_policy;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len == 0 or request.request_json.len > wire.max_query_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.Query, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(if (err == error.OutOfMemory) err else error.InvalidSourceAdmission);
    defer parsed.deinit();
    if (parsed.value.owner.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.HistoryResynchronizationRequired);
    const result = handle.db.sourceProducerClosureObservation(parsed.value) catch |err| return storageOwnerStatusFromError(err);
    const bytes = wire.encodeObservation(std.heap.c_allocator, parsed.value, result) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}
pub fn storageOwnerSourceScopeObservation(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const wire = @import("antfly_local_sources").storage_source_scope_control;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.Query, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(if (err == error.OutOfMemory) err else error.InvalidSourceAdmission);
    defer parsed.deinit();
    const result = handle.db.sourceScopeObservation(parsed.value) catch |err| return storageOwnerStatusFromError(err);
    result.validate(parsed.value) catch |err| return storageOwnerStatusFromError(err);
    return sourcePlanResponse(out, result);
}
pub fn storageOwnerSourceCheckpointObservation(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    const wire = @import("antfly_local_sources").storage_source_checkpoint_read;
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > wire.max_request_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.Request, handle.alloc, request.request_json.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return storageOwnerStatusFromError(if (err == error.OutOfMemory) err else error.InvalidSourceAdmission);
    defer parsed.deinit();
    const result = handle.db.sourceCheckpointObservation(parsed.value) catch |err| return storageOwnerStatusFromError(err);
    result.validate(parsed.value) catch |err| return storageOwnerStatusFromError(err);
    return sourcePlanResponse(out, result);
}
pub fn storageOwnerSourcePlanObservation(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > source_plan_wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(source_plan_control.Query, handle.alloc, request.request_json.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return sourcePlanInputStatus(err);
    defer parsed.deinit();
    const result = handle.db.sourcePlanObservation(parsed.value) catch |err| return storageOwnerStatusFromError(err);
    result.validate(parsed.value) catch return storageOwnerStatusFromError(error.SourceAdmissionCorrupt);
    return sourcePlanResponse(out, source_plan_wire.ObservationReply{ .version = 1, .query_digest = parsed.value.digest(), .observation = result });
}
pub fn storageOwnerSourcePlanChunk(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > source_plan_wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(source_plan_control.ReadRequest, handle.alloc, request.request_json.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return sourcePlanInputStatus(err);
    defer parsed.deinit();
    const result = handle.db.sourcePlanChunk(handle.alloc, parsed.value) catch |err| return storageOwnerStatusFromError(err);
    defer handle.alloc.free(result.bytes);
    result.observation.validate(parsed.value.query) catch return storageOwnerStatusFromError(error.SourceAdmissionCorrupt);
    const encoded = handle.alloc.alloc(u8, std.base64.standard.Encoder.calcSize(result.bytes.len)) catch |err| return storageOwnerStatusFromError(err);
    defer handle.alloc.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, result.bytes);
    return sourcePlanResponse(out, source_plan_wire.ChunkReply{ .version = 1, .request_digest = parsed.value.digest(), .observation = result.observation, .chunk_base64 = encoded });
}
pub fn storageOwnerOrderedSourcePlanOutcome(owner: ?*anyopaque, request: *const kernel_owner_abi.JsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0 or request.request_json.len > source_plan_wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(source_plan_wire.Recovery, handle.alloc, request.request_json.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return sourcePlanInputStatus(err);
    defer parsed.deinit();
    var decoded = source_plan_wire.fromCommand(handle.alloc, parsed.value.command) catch |err| return sourcePlanInputStatus(err);
    defer decoded.deinit();
    const result = handle.db.orderedSourcePlanOutcome(.{ .request = decoded.request, .entry = parsed.value.entry, .minimum_applied_index = parsed.value.minimum_applied_index }) catch |err| return storageOwnerStatusFromError(err);
    return sourcePlanResponse(out, result);
}

pub fn storageOwnerOrderedHistoryControlJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ReplicatedBatchAtRaftEntryRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.raft_term == 0 or request.raft_index == 0 or request.request_json.len > 4096 or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const Command = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.Command;
    var parsed = record_reader.parseFromSlice(Command, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    const outcome = handle.db.applyOrderedHistoryConsumerControl(parsed.value, .{ .term = request.raft_term, .index = request.raft_index }, true) catch |err| return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
    // Response allocation can fail after commit. The durable entry/result
    // receipt makes a retry of this exact command recover its original result.
    const response = std.json.Stringify.valueAlloc(std.heap.c_allocator, outcome, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerOrderedHistoryOutcome(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.request_json.len > 4096 or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const ordered = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_ordered;
    var parsed = record_reader.parseFromSlice(ordered.Lookup, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    const outcome = handle.db.orderedHistoryOutcome(handle.alloc, parsed.value) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, outcome, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerHistoryGrant(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_grant_wire;
    if (request.request_json.len > wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const parsed = wire.decodeRequest(handle.alloc, request.request_json.slice()) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    const observation = switch (parsed.authority) {
        .native => handle.db.nativeHistoryGrant(parsed.identity) catch |err| return storageOwnerStatusFromError(err),
        .raft => handle.db.orderedHistoryGrant(parsed.identity, parsed.minimum_applied_index) catch |err| return storageOwnerStatusFromError(err),
    };
    const reply = wire.Reply.init(parsed, observation) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, reply, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerHistoryDecision(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").storage_history_decision_wire;
    if (request.request_json.len > wire.max_request_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const query = wire.decodeQuery(handle.alloc, request.request_json.slice()) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    const bytes = handle.db.historyCompletionDecision(std.heap.c_allocator, query) catch |err| return storageOwnerStatusFromError(err);
    if (bytes.len > wire.max_reply_bytes) {
        std.heap.c_allocator.free(bytes);
        return storageOwnerStatusFromError(error.HistoryCorrupt);
    }
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerHistoryAdmission(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const history = @import("antfly_local_sources").storage_history_admission_wire;
    if (request.request_json.len > history.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const query = history.decodeQuery(handle.alloc, request.request_json.slice()) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    const reply = handle.db.historyAdmission(query) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, reply, .{}) catch |err| return storageOwnerStatusFromError(err);
    if (bytes.len > history.max_bytes) {
        std.heap.c_allocator.free(bytes);
        return storageOwnerStatusFromError(error.HistoryCorrupt);
    }
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerHistoryPublication(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const history = @import("antfly_local_sources").storage_history_publication_wire;
    if (request.request_json.len > history.publication_read_max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const query = history.decodeCompletionPublicationQuery(handle.alloc, request.request_json.slice()) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    const reply = handle.db.historyCompletionPublication(handle.alloc, query) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, reply, .{}) catch |err| return storageOwnerStatusFromError(err);
    if (bytes.len > history.publication_read_max_bytes) {
        std.heap.c_allocator.free(bytes);
        return storageOwnerStatusFromError(error.HistoryCorrupt);
    }
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerHistoryResolution(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire;
    if (request.request_json.len > wire.max_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const parsed = wire.decodeRequest(handle.alloc, request.request_json.slice()) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    const reply = handle.db.historyResolution(handle.alloc, parsed) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, reply, .{}) catch |err| return storageOwnerStatusFromError(err);
    if (bytes.len > wire.max_bytes) {
        std.heap.c_allocator.free(bytes);
        return storageOwnerStatusFromError(error.HistoryCorrupt);
    }
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerArtifactPublicationHistory(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").storage_db_artifact_publication;
    if (request.request_json.len > wire.max_history_read_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.OrderedHistoryRead, handle.alloc, request.request_json.slice(), .{}) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    const observed = handle.db.artifactPublicationHistory(handle.alloc, parsed.value.request, parsed.value.minimum_applied_index) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, observed, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

/// Reads the retained-history policy through the caller's leased split
/// source. This is a snapshot read, so it does not enter ordinary write
/// admission or append a history-control operation.
pub fn storageOwnerSplitImportProgress(
    owner: ?*anyopaque,
    expected_start: kernel_owner_abi.BorrowedBytes,
    expected_end: kernel_owner_abi.BorrowedBytes,
    out_progress: *kernel_owner_abi.SplitImportProgress,
) callconv(.c) kernel_owner_abi.Status {
    out_progress.* = .{};
    const handle = asHandle(owner) orelse return .invalid_argument;
    const progress = (handle.db.core.loadSplitImportProgress(std.heap.c_allocator, .{
        .start = expected_start.slice(),
        .end = expected_end.slice(),
    }) catch |err| return storageOwnerStatusFromError(err)) orelse return .ok;
    out_progress.* = .{
        .transition_id = progress.marker.transition_id,
        .attempt_epoch = progress.marker.attempt_epoch,
        .source_group_id = progress.marker.source_group_id,
        .destination_group_id = progress.marker.destination_group_id,
        .sequence = progress.sequence,
        .complete = @intFromBool(progress.marker.bootstrap_complete),
    };
    return .ok;
}

pub fn storageOwnerSplitHistoryPolicy(
    owner: ?*anyopaque,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    const handle = asHandle(owner) orelse return .invalid_argument;
    const local = @import("antfly_local_sources");
    var read = handle.db.core.store.beginReadTxn() catch |err| return storageOwnerStatusFromError(err);
    defer read.abort();
    const namespace = local.storage_db_online_source_contract.namespaceBytes(handle.db.core.identity_namespace);
    const consumers = local.api_local_table_writes.table_write_source.history_consumer;
    const policy = (consumers.splitPolicy(&read, namespace) catch |err| return storageOwnerStatusFromError(err)) orelse return .ok;
    if (!std.mem.eql(u8, &namespace, &policy.namespace)) return storageOwnerStatusFromError(error.HistoryResynchronizationRequired);
    _ = local.storage_source_authority.require(&read, .raft, namespace) catch |err| return storageOwnerStatusFromError(err);
    const raw = policy.encode() catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.heap.c_allocator.dupe(u8, &raw) catch return .out_of_memory;
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerSplitHistoryCut(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").storage_committed_history.SplitCut;
    if (request.request_json.len > wire.max_read_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.OrderedRead, handle.alloc, request.request_json.slice(), .{}) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    const observed = handle.db.orderedSplitHistoryCut(parsed.value.request, parsed.value.minimum_applied_index) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, observed, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerMergeHistoryCut(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").storage_committed_history.MergeCut;
    if (request.request_json.len > wire.max_read_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.OrderedRead, handle.alloc, request.request_json.slice(), .{}) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    const observed = handle.db.orderedMergeHistoryCut(parsed.value.request, parsed.value.minimum_applied_index) catch |err| return storageOwnerStatusFromError(err);
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, observed, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerOrderedHistoryPage(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_page_wire;
    if (request.request_json.len > wire.max_request_bytes or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    var parsed = record_reader.parseFromSlice(wire.OrderedRead, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    var page = handle.db.orderedHistoryPage(handle.alloc, parsed.value.request, parsed.value.minimum_applied_index) catch |err| return storageOwnerStatusFromError(err);
    defer page.deinit();
    const bytes = wire.encode(std.heap.c_allocator, page, parsed.value.request) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerOrderedHistoryBootstrapPage(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request._reserved0 != 0) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.request_json.len > 4096 or !borrowedBytesValid(request.request_json)) return .invalid_argument;
    const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_bootstrap_wire;
    var parsed = record_reader.parseFromSlice(wire.OrderedRead, handle.alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) storageOwnerStatusFromError(err) else .invalid_argument;
    defer parsed.deinit();
    var page = handle.db.historyBootstrapPage(handle.alloc, parsed.value.request, parsed.value.minimum_applied_index) catch |err| return storageOwnerStatusFromError(err);
    defer page.deinit();
    const bytes = wire.encode(std.heap.c_allocator, page, parsed.value.request) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn storageOwnerNativeFkGenerationControlJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.NativeFkGenerationControlRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var owned = batch_api.parseInternalBatchRequest(handle.alloc, request.request_json.slice()) catch |err|
        return storageOwnerStatusFromError(err);
    defer owned.deinit(handle.alloc);
    const command = owned.req.relational_topology orelse return .invalid_argument;
    if (command.fence.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IntegrityTopologyChanged);
    @import("antfly_local_sources").sql_catalog.trigger_native_admission.requireOwnerGroup(owned.req, handle.storage_owner_group_id) catch |err|
        return storageOwnerStatusFromError(err);
    if (owned.req.sql_lock) |lock_command| if (lock_command.admission.binding.namespace.group != handle.storage_owner_group_id)
        return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
    handle.db.batchNativeFkGenerationApply(owned.req) catch |err| return storageOwnerStatusFromError(err);
    const response = batch_api.encodeBatchResponse(std.heap.c_allocator, owned.result()) catch |err|
        return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerNativeInitialChildControlJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.NativeInitialChildControlRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerRawTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.operation_term != 1 or request.operation_index < 1 or request.operation_index > 3) return .invalid_argument;
    if (handle.storage_owner_lifetime_recovery and
        (handle.db.local_execution.initial_child_bootstrap == null or request.operation_index != 1))
        return storageOwnerStatusFromError(error.SqlRelationRecoveryIncomplete);
    var owned = batch_api.parseInternalBatchRequest(handle.alloc, request.request_json.slice()) catch |err|
        return storageOwnerStatusFromError(err);
    defer owned.deinit(handle.alloc);
    // Initializing owners may commit only the hidden provision operation.
    // Release, cancellation and ordinary writes need their own authority.
    if (handle.storage_owner_lifetime_recovery) {
        const command = owned.req.relational_topology orelse return .invalid_argument;
        if (command.action != .provision_initial_child) return .invalid_argument;
    }
    @import("antfly_local_sources").sql_catalog.trigger_native_admission.requireOwnerGroup(owned.req, handle.storage_owner_group_id) catch |err|
        return storageOwnerStatusFromError(err);
    if (owned.req.sql_lock) |lock_command| if (lock_command.admission.binding.namespace.group != handle.storage_owner_group_id)
        return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
    handle.db.batchNativeInitialChildApply(owned.req, .{
        .term = request.operation_term,
        .index = request.operation_index,
    }) catch |err| return storageOwnerStatusFromError(err);
    const response = batch_api.encodeBatchResponse(std.heap.c_allocator, owned.result()) catch |err|
        return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerTransactionStatus(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.TransactionStatusRequest,
    out_result: *kernel_owner_abi.TransactionStatusResult,
) callconv(.c) kernel_owner_abi.Status {
    // The old status result is smaller. Negotiate the fixed prefix before
    // touching any output byte owned by an older caller.
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    out_result.* = .{};
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    if (request.include_retention != 0) {
        if (request.include_retention != 1 or request.retention_group_id == 0 or request.retention_group_id != handle.storage_owner_group_id or request.external_owner.len == 0)
            return storageOwnerStatusFromError(error.ExternalTransactionDecisionChanged);
        const expected = @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner.decode(request.external_owner.slice()) catch |err| return storageOwnerStatusFromError(err);
        const pin = @import("antfly_local_sources").storage_transactions.NativePhysicalPin.decode(request.retention_native_pin.slice()) catch |err| return storageOwnerStatusFromError(err);
        var retained = handle.db.externalTransactionRetentionSnapshot(std.heap.c_allocator, request.txn_id.bytes, expected, pin) catch |err| return storageOwnerStatusFromError(err);
        defer retained.deinit(std.heap.c_allocator);
        const encoded = std.json.Stringify.valueAlloc(std.heap.c_allocator, retained.participants, .{}) catch |err| return storageOwnerStatusFromError(err);
        if (encoded.len > kernel_owner_abi.max_retention_participants_bytes) {
            std.heap.c_allocator.free(encoded);
            return storageOwnerStatusFromError(error.InvalidTxnRecord);
        }
        out_result.status = switch (retained.status) {
            .pending => .pending,
            .committed => .committed,
            .aborted => .aborted,
        };
        out_result.retention_included = 1;
        out_result.coordinator = @intFromBool(retained.coordinator);
        out_result.prepared = @intFromBool(retained.prepared);
        out_result.intents_resolved = @intFromBool(retained.intents_resolved);
        out_result.participant_count = @intCast(retained.participants.len);
        out_result.participants_json = .{ .ptr = encoded.ptr, .len = encoded.len };
        return .ok;
    }
    if (request.retention_group_id != 0 or request.retention_native_pin.len != 0) return storageOwnerStatusFromError(error.InvalidTxnRequest);
    const status = if (request.external_owner.len != 0) external: {
        const expected = @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner.decode(request.external_owner.slice()) catch |err| return storageOwnerStatusFromError(err);
        break :external handle.db.externalTransactionStatus(request.txn_id.bytes, expected) catch |err| return storageOwnerStatusFromError(err);
    } else handle.db.getTransactionStatus(request.txn_id.bytes) catch |err| return storageOwnerStatusFromError(err);
    out_result.status = switch (status) {
        .pending => .pending,
        .committed => .committed,
        .aborted => .aborted,
    };
    return .ok;
}

pub fn storageOwnerWaitForSync(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.SyncRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const sync_level: db_mod.types.SyncLevel = switch (request.sync_level) {
        @backingInt(kernel_owner_abi.SyncLevel.propose) => .propose,
        @backingInt(kernel_owner_abi.SyncLevel.write) => .write,
        @backingInt(kernel_owner_abi.SyncLevel.full_text) => .full_text,
        @backingInt(kernel_owner_abi.SyncLevel.enrichments) => .enrichments,
        @backingInt(kernel_owner_abi.SyncLevel.full_index) => .full_index,
        @backingInt(kernel_owner_abi.SyncLevel.quorum_read) => if (request.target != null) .full_index else return .invalid_argument,
        else => return .invalid_argument,
    };
    switch (sync_level) {
        .propose, .write => return .ok,
        .full_text, .enrichments, .full_index => {},
    }
    const Adapter = struct {
        pub fn cancelled(ptr: *const anyopaque) bool {
            const req: *const kernel_owner_abi.SyncRequest = @ptrCast(@alignCast(ptr));
            const callback = req.cancellation_fn orelse return false;
            return callback(req.cancellation_ctx) != 0;
        }
    };
    const cancellation = db_mod.types.CancellationToken{ .ptr = request, .is_cancelled_fn = Adapter.cancelled };
    if (request.target) |target| {
        const root = handle.db.durableRootIncarnation() catch |err| return storageOwnerStatusFromError(err);
        if (target.captured == 0) {
            // A missing hint can be a transient metadata read failure.
            // Only a successful read can certify an empty replay journal.
            const head = head: {
                const cached = handle.db.core.nextDerivedSequence();
                if (cached != 0 and cached >= target.sequence) break :head cached;
                var read = handle.db.core.store.beginReadTxn() catch |err| return storageOwnerStatusFromError(err);
                defer read.abort();
                break :head handle.db.core.store.lastReplaySequenceFromTxn(&read, 0) catch |err| return storageOwnerStatusFromError(err);
            };
            const timeout_ms = if (handle.db.enrichment_runtime) |runtime| runtime.syncWaitTimeoutMs() else 5 * std.time.ms_per_min;
            const phase: u8 = if (request.sync_level == @backingInt(kernel_owner_abi.SyncLevel.quorum_read))
                handle.db.quorumReadSyncPhase() catch |err| return storageOwnerStatusFromError(err)
            else
                1;
            const deadline = antfly.platform_time.monotonicNs() +| (std.math.mul(u64, timeout_ms, std.time.ns_per_ms) catch std.math.maxInt(u64));
            target.capture(root, head, deadline) catch |err| return storageOwnerStatusFromError(err);
            target.captured = phase;
        } else target.capture(root, 0, 0) catch |err| return storageOwnerStatusFromError(err);
        if (antfly.platform_time.monotonicNs() >= target.deadline_ns) return storageOwnerStatusFromError(error.Timeout);
        handle.db.waitForResolvedTransactionSyncTargetWithCancellation(sync_level, &target.sequence, &target.captured, cancellation) catch |err| return storageOwnerStatusFromError(err);
    } else handle.db.waitForCurrentSyncLevelWithCancellation(sync_level, cancellation) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub fn storageOwnerApplyHotStandbyReplicationRecord(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.HAReplicationRecordRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    replication_ingress.applyRecord(&handle.db, .{
        .kind = @fromBackingInt(request.record_kind),
        .payload_codec = @fromBackingInt(request.payload_codec),
        .flags = request.flags,
        .cluster_id = request.cluster_id,
        .shard_id = request.shard_id,
        .table_id = request.table_id,
        .timeline_id = request.timeline_id,
        .epoch = request.epoch,
        .lsn = request.lsn,
        .previous_lsn = request.previous_lsn,
        .commit_timestamp_ns = request.commit_timestamp_ns,
        .payload = request.payload.slice(),
    }) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

pub var backup_pin_diagnostic_gate: antfly.capi_dependencies.api_bounded_diagnostic_gate.Gate = .{};

pub fn storageOwnerOnlineMergeIoJson(owner: ?*anyopaque, request: *const kernel_owner_abi.ControlledJsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    if (request.request_json.len > antfly.capi_dependencies.storage_db_online_merge_io_contract.max_request_bytes) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const wire = antfly.capi_dependencies.storage_db_online_merge_io_contract;
    var parsed = record_reader.parseFromSlice(wire.Request, handle.alloc, request.request_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    parsed.value.validate() catch |err| return storageOwnerStatusFromError(err);
    if (parsed.value.ownerGroup() != handle.storage_owner_group_id) return .invalid_argument;
    const control: backups_api.BackupOperationControl = .{ .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else std.math.maxInt(u64), .cancellation = ownerQueryCancellation(request) };
    control.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    // OwnedBytes is destroyed with the C allocator even when the owner
    // borrows its working allocator from the host.
    const response = antfly.capi_dependencies.storage_db_online_merge_io.executeJson(&handle.db, owner_buffer_allocator, parsed.value, control.token()) catch |err| return storageOwnerStatusFromError(err);
    if (response.len > wire.max_response_bytes) {
        owner_buffer_allocator.free(response);
        return .invalid_argument;
    }
    out.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerSourceArtifactJson(owner: ?*anyopaque, request: *const kernel_owner_abi.ControlledJsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    if (request.request_json.len > 2 * 1024 * 1024) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const transfer = antfly.capi_dependencies.storage_db_source_artifact_transfer;
    var parsed = record_reader.parseFromSlice(transfer.Request, handle.alloc, request.request_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    const scope = parsed.value.scope();
    scope.validate() catch |err| return storageOwnerStatusFromError(err);
    if (scope.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
    const control: backups_api.BackupOperationControl = .{ .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else std.math.maxInt(u64), .cancellation = ownerQueryCancellation(request) };
    control.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    const response = transfer.executeJson(&handle.db, owner_buffer_allocator, parsed.value, control.token()) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerSourcePinPublicationJson(owner: ?*anyopaque, request: *const kernel_owner_abi.ControlledJsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    if (request.request_json.len > 4096) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(antfly.capi_dependencies.storage_db_online_source_contract.Scope, handle.alloc, request.request_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    parsed.value.validate() catch |err| return storageOwnerStatusFromError(err);
    if (parsed.value.fence.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
    const control: backups_api.BackupOperationControl = .{ .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else std.math.maxInt(u64), .cancellation = ownerQueryCancellation(request) };
    control.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    const certificate = handle.db.prepareOnlineSourcePublication(parsed.value, control.token()) catch |err| return storageOwnerStatusFromError(err);
    control.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, certificate, .{}) catch |err| return storageOwnerStatusFromError(err);
    out.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerBackupPinControlJson(owner: ?*anyopaque, request: *const kernel_owner_abi.ControlledJsonOperationRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    if (request.request_json.len > 16 * 1024) return .invalid_argument;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const seal = antfly.capi_dependencies.storage_db_native_backup_seal_contract;
    var parsed = record_reader.parseFromSlice(seal.Request, handle.alloc, request.request_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    const control: backups_api.BackupOperationControl = .{ .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else std.math.maxInt(u64), .cancellation = ownerQueryCancellation(request) };
    const response = antfly.capi_dependencies.storage_db_backup_pin_control.execute(owner_buffer_allocator, &handle.db, handle.storage_owner_group_id, parsed.value, control) catch |err| {
        if (backup_pin_diagnostic_gate.admit(@import("antfly_platform").time.monotonicNs()))
            std.log.warn("backup pin failed phase=native_capture action={s} group_id={d} class={s}", .{ @tagName(parsed.value), handle.storage_owner_group_id, @errorName(err) });
        return storageOwnerStatusFromError(err);
    };
    out.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

/// Exact-fence tombstoning remains available after the live table disappeared.
/// This operation never opens a writer cache or recreates a database.
pub fn storageBackupPinReclaimJson(context_ptr: ?*anyopaque, request: *const kernel_owner_abi.BackupPinReclaimRequest, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    if (request.control.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    if (request.control.request_json.len > 16 * 1024 or request.replica_root.len == 0 or request.group_id == 0) return .invalid_argument;
    const context = asStorageOwnerContext(context_ptr) orelse return .invalid_argument;
    const alloc = context.alloc;
    const io = context.backend_runtime.ptr().filesystemIo() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable);
    const seal = antfly.capi_dependencies.storage_db_native_backup_seal;
    var parsed = record_reader.parseFromSlice(seal.Request, alloc, request.control.request_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
    defer parsed.deinit();
    const fence = switch (parsed.value) {
        .seal => return .invalid_argument,
        .release => |proof| proof.fence,
        .cancel => |proof| proof,
    };
    if (fence.owner_group_id != request.group_id or fence.role != .backup_snapshot) return storageOwnerStatusFromError(error.InvalidBackupFence);
    const control: backups_api.BackupOperationControl = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else std.math.maxInt(u64), .cancellation = ownerQueryCancellation(&request.control) };
    control.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    const path = backup_restore.groupDbPathFromReplicaRoot(alloc, request.replica_root.slice(), request.group_id) catch |err| return storageOwnerStatusFromError(err);
    defer alloc.free(path);
    seal.reclaim(alloc, io, path, parsed.value, control.token()) catch |err| return storageOwnerStatusFromError(err);
    const response = owner_buffer_allocator.dupe(u8, "{}") catch return .out_of_memory;
    out.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerBackupJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.BackupRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const format: kernel_owner_abi.BackupFormat = switch (request.format) {
        @backingInt(kernel_owner_abi.BackupFormat.native) => .native,
        @backingInt(kernel_owner_abi.BackupFormat.portable) => .portable,
        else => return .invalid_argument,
    };
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const path = handle.storage_owner_path orelse return .invalid_argument;
    if (request.backup_root.slice().len == 0 or request.backup_id.slice().len == 0)
        return .invalid_argument;
    if (request.cohort_json.len > 4096 or request.sealed_handle_json.len > 8192) return .invalid_argument;
    var arena: std.heap.ArenaAllocator = .init(handle.alloc);
    defer arena.deinit();
    const cohort = if (request.cohort_json.len != 0) (record_reader.parseFromSlice(antfly.capi_dependencies.storage_db_relational_integrity_topology_contract.Fence, arena.allocator(), request.cohort_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err)).value else null;
    const sealed = if (request.sealed_handle_json.len != 0) (record_reader.parseFromSlice(antfly.capi_dependencies.storage_db_native_backup_seal_contract.Handle, arena.allocator(), request.sealed_handle_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err)).value else null;
    const RequestCancellation = struct {
        pub fn canceled(ptr: *const anyopaque) bool {
            const value: *const kernel_owner_abi.BackupRequest = @ptrCast(@alignCast(ptr));
            return if (value.cancellation_fn) |callback| callback(value.cancellation_ctx) != 0 else false;
        }
    };
    const control: backups_api.BackupOperationControl = .{ .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else std.math.maxInt(u64), .cancellation = .{ .ptr = request, .is_cancelled_fn = RequestCancellation.canceled } };
    const shards = local_write.backupStorageKernelOwnerDbWithControl(
        handle.alloc,
        &handle.db,
        path,
        handle.storage_owner_group_id,
        request.backup_root.slice(),
        request.backup_id.slice(),
        switch (format) {
            .native => .native,
            .portable => .portable,
        },
        cohort,
        sealed,
        control,
    ) catch |err| return storageOwnerStatusFromError(err);
    defer local_write.freeStorageKernelBackupShards(handle.alloc, shards);
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, shards, .{
        .emit_null_optional_fields = false,
    }) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

const NativePrimaryBackupHandle = struct {
    alloc: std.mem.Allocator,
    table: []const u8,
    snapshot: db_mod.DB.OrderedPrimaryBackup,
};

pub fn nativePrimaryBackupPin(owner: ?*anyopaque, request: *const kernel_owner_abi.NativePrimaryBackupPinRequest, out: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    if (!borrowedBytesValid(request.table_name) or storageOwnerTableName(handle, request.table_name) == null)
        return .invalid_argument;
    const raw_keys = handle.storage_owner_native_primary_keys orelse return .invalid_argument;
    const keys: *native_primary.Keys = @ptrCast(@alignCast(raw_keys));
    if ((request.document_term == 0) != (request.document_index == 0)) return .invalid_argument;
    const pin = handle.alloc.create(NativePrimaryBackupHandle) catch return .out_of_memory;
    const scope = keys.binding.role.table_primary;
    const snapshot = handle.db.pinOrderedPrimaryBackup(.{
        .namespace = .{ .table_id = scope.table_id, .shard_id = scope.shard_id, .range_id = scope.range_id },
        .receipt = if (request.document_index != 0) .{ .term = request.document_term, .index = request.document_index } else null,
    }) catch |err| {
        handle.alloc.destroy(pin);
        return storageOwnerStatusFromError(err);
    };
    pin.* = .{ .alloc = handle.alloc, .table = handle.storage_owner_table_name.?, .snapshot = snapshot };
    out.* = pin;
    return .ok;
}

pub fn nativePrimaryBackupRelease(raw: ?*anyopaque) callconv(.c) void {
    const pin: *NativePrimaryBackupHandle = @ptrCast(@alignCast(raw orelse return));
    pin.snapshot.deinit();
    pin.alloc.destroy(pin);
}

const NativeBackupCipher = @import("antfly_local_sources").storage_encrypted_backup.Cipher;

pub fn nativePrimaryBackupWriteAfe(raw: ?*anyopaque, request: *const kernel_owner_abi.NativePrimaryBackupWriteRequest, out: *kernel_owner_abi.NativePrimaryBackupArtifact) callconv(.c) kernel_owner_abi.Status {
    return writeNativePrimaryBackup(raw, request, null, out);
}

pub fn nativePrimaryBackupWriteAfeWithCipher(raw: ?*anyopaque, request: *const kernel_owner_abi.NativePrimaryBackupWriteRequest, cipher: u16, out: *kernel_owner_abi.NativePrimaryBackupArtifact) callconv(.c) kernel_owner_abi.Status {
    out.* = .{};
    const selected = std.enums.fromInt(NativeBackupCipher, cipher) orelse return .invalid_argument;
    return writeNativePrimaryBackup(raw, request, selected, out);
}

fn writeNativePrimaryBackup(raw: ?*anyopaque, request: *const kernel_owner_abi.NativePrimaryBackupWriteRequest, cipher: ?NativeBackupCipher, out: *kernel_owner_abi.NativePrimaryBackupArtifact) kernel_owner_abi.Status {
    out.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const pin: *NativePrimaryBackupHandle = @ptrCast(@alignCast(raw orelse return .invalid_argument));
    if (!borrowedBytesValid(request.backup_id)) return .invalid_argument;
    backups_api.validateBackupId(request.backup_id.slice()) catch return .invalid_argument;
    for ([_]kernel_owner_abi.BorrowedBytes{ request.output_path, request.wrapping_keyring_path }) |path| {
        if (!borrowedBytesValid(path) or path.len == 0 or path.len >= std.fs.max_path_bytes or
            std.mem.indexOfScalar(u8, path.slice(), 0) != null or !std.fs.path.isAbsolute(path.slice()))
            return .invalid_argument;
    }
    if (!std.mem.endsWith(u8, request.output_path.slice(), ".afe")) return .invalid_argument;
    const cancellation = struct {
        fn isCancelled(ptr: *const anyopaque) bool {
            const input: *const kernel_owner_abi.NativePrimaryBackupWriteRequest = @ptrCast(@alignCast(ptr));
            return if (input.cancellation_fn) |check| check(input.cancellation_ctx) != 0 else false;
        }
    };
    const control: backups_api.BackupOperationControl = .{
        .deadline_ns = request.execution_deadline_ns,
        .cancellation = .{ .ptr = request, .is_cancelled_fn = cancellation.isCancelled },
    };
    control.ensureActive() catch |err| return storageOwnerStatusFromError(err);
    const artifact = pin.snapshot.writeEncryptedFile(pin.table, request.backup_id.slice(), request.output_path.slice(), request.wrapping_keyring_path.slice(), cipher, control.token()) catch |err|
        return storageOwnerStatusFromError(err);
    out.* = .{ .size_bytes = artifact.size_bytes, .sha256 = artifact.sha256 };
    return .ok;
}

pub const RestoreRequestScope = struct {
    pub fn cancelled(ptr: *const anyopaque) bool {
        const request: *const kernel_owner_abi.RestorePrepareRequest = @ptrCast(@alignCast(ptr));
        const callback = request.cancellation_fn orelse return false;
        return callback(request.cancellation_ctx) != 0;
    }

    alloc: Allocator,
    manifest: std.json.Parsed(backups_api.TableBackupManifest),
    local_location: []u8,

    pub fn init(alloc: Allocator, request: *const kernel_owner_abi.RestorePrepareRequest) !RestoreRequestScope {
        const path = request.path.slice();
        const table_name = request.table_name.slice();
        const backup_root = request.backup_root.slice();
        if (path.len == 0 or table_name.len == 0 or backup_root.len == 0 or
            request.group_id == 0 or request.backup_id.slice().len == 0 or
            request.artifact_backup_id.slice().len == 0 or
            request.source_identity.slice().len == 0 or
            request.snapshot_path.slice().len == 0 or
            request.manifest_json.slice().len == 0)
        {
            return error.InvalidArgument;
        }
        var manifest = try record_reader.parseFromSlice(
            backups_api.TableBackupManifest,
            alloc,
            request.manifest_json.slice(),
            .{ .allocate = .alloc_always },
        );
        errdefer manifest.deinit();
        const local_location = try std.fmt.allocPrint(alloc, "file://{s}", .{backup_root});
        return .{
            .alloc = alloc,
            .manifest = manifest,
            .local_location = local_location,
        };
    }

    pub fn source(
        self: *const RestoreRequestScope,
        request: *const kernel_owner_abi.RestorePrepareRequest,
    ) backup_restore.RestoreSource {
        return .{
            .cancellation = .{ .ptr = request, .is_cancelled_fn = cancelled },
            .backup_id = request.backup_id.slice(),
            .artifact_backup_id = request.artifact_backup_id.slice(),
            .location = self.local_location,
            .identity_location = request.source_identity.slice(),
            .snapshot_path = request.snapshot_path.slice(),
            .authority = .staged_local,
            .expected_artifact_size_bytes = request.expected_artifact_size_bytes,
            .expected_artifact_sha256 = request.expected_artifact_sha256.slice(),
            .expected_native_manifest_size_bytes = request.expected_native_manifest_size_bytes,
            .expected_native_manifest_sha256 = request.expected_native_manifest_sha256.slice(),
            .manifest = &self.manifest.value,
        };
    }

    pub fn deinit(self: *RestoreRequestScope) void {
        self.alloc.free(self.local_location);
        self.manifest.deinit();
        self.* = undefined;
    }
};

const RestoreRecipient = struct {
    const Keys = @import("antfly_local_sources").storage_backup_restore.RestoreRecipientKeys;
    const envelope = @import("antfly_local_sources").common_directory_key;

    io: std.Io,
    keys: ?Keys,

    fn init(request: *const kernel_owner_abi.RestorePrepareRequest, labels: *TableDirectoryKeys.Scope) !RestoreRecipient {
        const context = asStorageOwnerContext(request.context) orelse return .{ .io = std.Options.debug_io, .keys = null };
        const mount = context.table_directory_keys orelse return error.LsmDirectoryKeyRequired;
        return forGroup(mount, request.path.slice(), request.group_id, labels);
    }

    fn forGroup(mount: TableDirectoryKeys, path: []const u8, group: u64, labels: *TableDirectoryKeys.Scope) !RestoreRecipient {
        if (mount.backend != .raft) return error.LsmDirectoryKeyRequired;
        var options: db_mod.OpenOptions = .{};
        try mount.configure(path, group, labels, &options);
        return .{
            .io = mount.mount.keyring.io,
            .keys = .{
                .primary = options.primary_backend.lsm.directory_key.?,
                .change_journal = options.change_journal_directory_key.?,
                .frozen = options.frozen_directory_key.?,
            },
        };
    }

    // Check the live owner under the generation lease. A matching restore
    // receipt alone must not authorize a missing or foreign directory key.
    fn verify(self: *const RestoreRecipient, alloc: Allocator, path: []const u8, required: bool) !void {
        const enrolled = try TableDirectoryKeys.enrolled(self.io, path);
        if (enrolled and self.keys == null) return error.LsmDirectoryKeyRequired;
        const primary = try std.fs.path.join(alloc, &.{ path, envelope.basename });
        defer alloc.free(primary);
        if (std.Io.Dir.cwd().statFile(self.io, primary, .{ .follow_symlinks = false })) |stat| {
            if (stat.kind != .file) return error.LsmDirectoryKeyMissing;
        } else |err| switch (err) {
            error.FileNotFound => {
                if (enrolled or (required and self.keys != null)) return error.LsmDirectoryKeyMissing;
                return;
            },
            else => return err,
        }
        const keys = self.keys orelse return error.LsmDirectoryKeyRequired;
        try self.verifyKey(alloc, primary, keys.primary);
        const journal = try std.fs.path.join(alloc, &.{ path, "change_journal", envelope.basename });
        defer alloc.free(journal);
        try self.verifyKey(alloc, journal, keys.change_journal);
    }

    fn verifyKey(self: *const RestoreRecipient, alloc: Allocator, path: []const u8, key: envelope.Managed) !void {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(self.io, path, alloc, .limited(envelope.max_envelope_bytes));
        defer alloc.free(bytes);
        var material = try envelope.open(alloc, key, bytes);
        defer material.deinit();
    }
};

pub fn prepareStorageRestore(
    request: *const kernel_owner_abi.RestorePrepareRequest,
) !?*StorageSnapshot {
    const alloc = std.heap.c_allocator;
    var scope = try RestoreRequestScope.init(alloc, request);
    defer scope.deinit();
    const restore_source = scope.source(request);
    const path = request.path.slice();
    const identity_namespace: ?db_mod.DocIdentityNamespace = if (request.has_identity_namespace != 0)
        .{
            .table_id = request.identity_table_id,
            .shard_id = request.identity_shard_id,
            .range_id = request.identity_range_id,
        }
    else
        null;

    var labels: TableDirectoryKeys.Scope = undefined;
    const recipient = try RestoreRecipient.init(request, &labels);
    var preparation = try db_mod.generation_lifecycle.beginProcessPreparationWithRuntime(path, null);
    var preparation_owned = true;
    errdefer if (preparation_owned) preparation.deinit();
    try recipient.verify(alloc, path, false);
    var staged = (try backup_restore.prepareRestoreSnapshotToPathWithPreparation(
        &preparation,
        alloc,
        path,
        request.group_id,
        restore_source,
        .{
            .recipient_keys = if (recipient.keys) |*keys| keys else null,
            .expected_table_name = request.table_name.slice(),
            .expected_identity_namespace = identity_namespace,
        },
    )) orelse {
        try recipient.verify(alloc, path, true);
        preparation.deinit();
        preparation_owned = false;
        return null;
    };
    var staged_owned = true;
    errdefer if (staged_owned) staged.deinit();

    var backend_runtime = try db_mod.background_runtime.BackendRuntimeHandle.init(alloc, .{
        .backend = .io_threaded,
    });
    defer backend_runtime.deinit();
    var db = try local_write.openStorageKernelRestoreDb(
        alloc,
        staged.path(),
        scope.manifest.value.schema_json,
        scope.manifest.value.indexes_json,
        request.lsm_root_generation,
        backend_runtime.ptr(),
        identity_namespace,
        &staged,
    );
    var db_open = true;
    defer if (db_open) db.close();
    try local_write.repairStorageKernelRestoreDb(
        alloc,
        &db,
        request.group_id,
        scope.manifest.value.schema_json,
        scope.manifest.value.indexes_json,
        restore_source.cancellation,
    );
    db.close();
    db_open = false;

    // The first owner proves the generation it has in memory. Reopen the
    // isolated candidate before sealing so publication is authorized by the
    // files a new process actually observes. A fresh owner can also repair
    // reopen-only dense debt (for example an incomplete HBC publication), but
    // its result must itself survive one more reopen.
    var durability_verified = false;
    for (0..3) |verification_attempt| {
        var verify_db = try local_write.openStorageKernelRestoreDb(
            alloc,
            staged.path(),
            scope.manifest.value.schema_json,
            scope.manifest.value.indexes_json,
            request.lsm_root_generation,
            backend_runtime.ptr(),
            identity_namespace,
            &staged,
        );
        defer verify_db.close();
        if (!try verify_db.prepareRestoreDurabilityRetryIfNeeded(alloc)) {
            durability_verified = true;
            break;
        }
        std.log.info("storage-kernel restore durability retry group_id={} attempt={}", .{
            request.group_id,
            verification_attempt + 1,
        });
        try local_write.repairStorageKernelRestoreDb(
            alloc,
            &verify_db,
            request.group_id,
            scope.manifest.value.schema_json,
            scope.manifest.value.indexes_json,
            restore_source.cancellation,
        );
    }
    if (!durability_verified) return error.RestoreDenseArtifactRebuildIncomplete;
    if (recipient.keys != null) try recipient.verify(alloc, staged.path(), true);
    try staged.seal();

    const restore_live_path = try alloc.dupe(u8, path);
    errdefer alloc.free(restore_live_path);
    const snapshot = try alloc.create(StorageSnapshot);
    snapshot.* = .{
        .alloc = alloc,
        .preparation = preparation,
        .staged = staged.takeStagedGeneration(),
        .publish_directory_enrollment = recipient.keys != null,
        .restore_live_path = restore_live_path,
    };
    preparation_owned = false;
    staged_owned = false;
    return snapshot;
}

pub fn storageRestorePrepare(
    request: *const kernel_owner_abi.RestorePrepareRequest,
    out_result: *kernel_owner_abi.RestorePrepareResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const snapshot = prepareStorageRestore(request) catch |err| {
        std.log.err("storage-kernel restore prepare failed group_id={} class={s}", .{
            request.group_id,
            @errorName(err),
        });
        return storageOwnerStatusFromError(err);
    };
    if (snapshot) |value| {
        out_result.* = .{ .state = .prepared, .snapshot = value };
    } else {
        out_result.* = .{ .state = .already_imported };
    }
    return .ok;
}

pub fn storageRestoreReconcile(
    request: *const kernel_owner_abi.RestorePrepareRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const alloc = std.heap.c_allocator;
    var scope = RestoreRequestScope.init(alloc, request) catch |err| return storageOwnerStatusFromError(err);
    defer scope.deinit();
    var labels: TableDirectoryKeys.Scope = undefined;
    const recipient = RestoreRecipient.init(request, &labels) catch |err| return storageOwnerStatusFromError(err);
    var transition = db_mod.generation_lifecycle.beginProcessExclusive(request.path.slice()) catch |err|
        return storageOwnerStatusFromError(err);
    defer transition.deinit();
    recipient.verify(alloc, request.path.slice(), true) catch |err| return storageOwnerStatusFromError(err);
    backup_restore.reconcileCommittedRestoreWithExclusiveTransition(
        &transition,
        alloc,
        request.path.slice(),
        request.group_id,
        scope.source(request),
    ) catch |err| return storageOwnerStatusFromError(err);
    if (recipient.keys != null) {
        recipient.verify(alloc, request.path.slice(), true) catch |err| return storageOwnerStatusFromError(err);
        TableDirectoryKeys.publishEnrollment(recipient.io, request.path.slice()) catch |err| return storageOwnerStatusFromError(err);
    }
    return .ok;
}

pub fn storageRestoreApplyBootstrap(
    request: *const kernel_owner_abi.RestoreBootstrapRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    for ([_]kernel_owner_abi.BorrowedBytes{
        request.replica_root_dir,    request.destination_table_name, request.backup_id,
        request.artifact_backup_id,  request.location,               request.snapshot_path,
        request.connection,          request.artifact_sha256,        request.native_manifest_sha256,
        request.required_capability,
    }) |bytes| if (!borrowedBytesValid(bytes)) return .invalid_argument;
    if (request.replica_root_dir.len == 0 or request.group_id == 0)
        return .invalid_argument;

    const secret_store: ?*common_secrets.FileStore = if (request.secret_store) |ptr|
        @ptrCast(@alignCast(ptr))
    else
        null;
    const node_config: ?*const common_config.Config = if (request.node_config) |ptr|
        @ptrCast(@alignCast(ptr))
    else
        null;
    const restore = raft_catalog.BackupRestoreBootstrapRecord{
        .destination_table_name = request.destination_table_name.slice(),
        .destination_table_id = request.destination_table_id,
        .destination_shard_id = request.destination_shard_id,
        .destination_range_id = request.destination_range_id,
        .backup_id = request.backup_id.slice(),
        .artifact_backup_id = request.artifact_backup_id.slice(),
        .location = request.location.slice(),
        .snapshot_path = request.snapshot_path.slice(),
        .connection = request.connection.slice(),
        .artifact_size_bytes = request.artifact_size_bytes,
        .artifact_sha256 = request.artifact_sha256.slice(),
        .native_manifest_size_bytes = request.native_manifest_size_bytes,
        .native_manifest_sha256 = request.native_manifest_sha256.slice(),
    };
    const alloc = std.heap.c_allocator;
    const path = backup_restore.groupDbPathFromReplicaRoot(alloc, request.replica_root_dir.slice(), request.group_id) catch |err| return storageOwnerStatusFromError(err);
    defer alloc.free(path);
    var labels: TableDirectoryKeys.Scope = undefined;
    const context = asStorageOwnerContext(request.context);
    const mount = if (context) |owner| owner.table_directory_keys else null;
    const recipient: RestoreRecipient = if (mount) |keys|
        RestoreRecipient.forGroup(keys, path, request.group_id, &labels) catch |err| return storageOwnerStatusFromError(err)
    else
        .{ .io = std.Options.debug_io, .keys = null };
    recipient.verify(alloc, path, false) catch |err| return storageOwnerStatusFromError(err);
    backup_restore.applyBackupRestoreFromRecordForRecipient(
        alloc,
        request.replica_root_dir.slice(),
        request.group_id,
        restore,
        .{
            .secret_store = secret_store,
            .node_config = node_config,
            .required_capability = request.required_capability.slice(),
        },
        if (recipient.keys) |*keys| keys else null,
    ) catch |err| return storageOwnerStatusFromError(err);
    if (recipient.keys != null) {
        recipient.verify(alloc, path, true) catch |err| return storageOwnerStatusFromError(err);
        TableDirectoryKeys.publishEnrollment(recipient.io, path) catch |err| return storageOwnerStatusFromError(err);
    }
    return .ok;
}

pub fn storageOwnerRestoreRepair(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.RestorePrepareRequest,
) callconv(.c) kernel_owner_abi.Status {
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const path = handle.storage_owner_path orelse return .invalid_argument;
    if (!std.mem.eql(u8, path, request.path.slice()) or
        handle.storage_owner_group_id != request.group_id)
    {
        return .invalid_argument;
    }
    var scope = RestoreRequestScope.init(handle.alloc, request) catch |err| return storageOwnerStatusFromError(err);
    defer scope.deinit();
    if (request.context != null and request.context != handle.storage_owner_context) return .invalid_argument;
    var labels: TableDirectoryKeys.Scope = undefined;
    const recipient = RestoreRecipient.init(request, &labels) catch |err| return storageOwnerStatusFromError(err);
    recipient.verify(handle.alloc, path, true) catch |err| return storageOwnerStatusFromError(err);
    backup_restore.validateImportedRestoreIdentity(
        handle.alloc,
        path,
        request.group_id,
        scope.source(request),
    ) catch |err| return storageOwnerStatusFromError(err);
    local_write.repairStorageKernelRestoreDb(
        handle.alloc,
        &handle.db,
        request.group_id,
        "",
        "",
        scope.source(request).cancellation,
    ) catch |err| return storageOwnerStatusFromError(err);
    return .ok;
}

const snapshot_receiver = @import("../raft/storage/native_snapshot_receiver.zig");

pub fn prepareStorageSnapshot(request: *const kernel_owner_abi.SnapshotPrepareRequest) !*StorageSnapshot {
    return prepareStorageSnapshotWithOrigin(request, null);
}

/// For a trusted storage host with both source unwrap and recipient wrap
/// authority. The public ABI does not derive this context from the request.
pub fn prepareManagedStorageSnapshot(request: *const kernel_owner_abi.SnapshotPrepareRequest, managed: snapshot_receiver.Managed) !*StorageSnapshot {
    return prepareStorageSnapshotWithContext(request, managed, null, null);
}

/// A retained recovery additionally joins the authenticated Raft payload and
/// native writer receipt to the caller's committed reference and term.
pub fn prepareRetainedManagedStorageSnapshot(request: *const kernel_owner_abi.SnapshotPrepareRequest, managed: snapshot_receiver.Managed, evidence: data_raft_apply.RaftApplyStore.RetainedEvidence) !*StorageSnapshot {
    return prepareStorageSnapshotWithContext(request, managed, evidence, null);
}

/// Prepare a native image inside an encrypted QuePaxa transfer. The host
/// supplies the verified cut, local directory policy and catalog bounds.
pub fn prepareQuePaxaEnrollmentSnapshot(
    request: *const kernel_owner_abi.SnapshotPrepareRequest,
    destination: @import("../raft/storage/native_snapshot.zig").ManagedCutKeys,
    bounds: shard_state_store.AppliedDataRange,
    witness: []const u8,
    committed_term: u64,
) !*StorageSnapshot {
    if (request.path.len == 0 or request.table_name.len == 0 or request.group_id == 0 or destination.change_journal == null)
        return error.InvalidArgument;
    const alloc = std.heap.c_allocator;
    const projection = asDataApplyStore(request.projection_store) orelse return error.InvalidSnapshot;
    var stream = try projection.store.openNativeTransfer(alloc, request.group_id, request.expected_applied_index, request.encoded_snapshot.slice(), .{
        .quepaxa = .{ .witness = witness, .term = committed_term },
    });
    defer stream.deinit();
    const state = stream.reader.state;
    const documents = try state.documentRange(request.group_id);
    if (!std.mem.eql(u8, documents.start, bounds.start) or !std.mem.eql(u8, documents.end, bounds.end)) return error.SnapshotRangeMismatch;
    const identity = stream.reader.expected;
    const authority = stream.owner.snapshot_authority.?;
    var scope: @TypeOf(authority).PortableNativeScope = undefined;
    var target = destination;
    if (identity.frozen_base == null) target.frozen = null;
    return prepareNativeStorageSnapshotWithContext(request, state, .{ .streamed = &stream }, .{
        .source = if (stream.reader.managed) try authority.transferNativeKeys(std.Options.debug_io, request.group_id, request.expected_applied_index, identity.frozen_base != null, &scope, .quepaxa) else null,
        .destination = target,
        .activated_protocol = stream.reader.projection_summary.protocol_version,
    }, null);
}

fn prepareStorageSnapshotWithOrigin(request: *const kernel_owner_abi.SnapshotPrepareRequest, origin: ?[32]u8) !*StorageSnapshot {
    return prepareStorageSnapshotWithContext(request, null, null, origin);
}

fn prepareStorageSnapshotWithContext(request: *const kernel_owner_abi.SnapshotPrepareRequest, managed: ?snapshot_receiver.Managed, evidence: ?data_raft_apply.RaftApplyStore.RetainedEvidence, origin: ?[32]u8) !*StorageSnapshot {
    const alloc = std.heap.c_allocator;
    const path = request.path.slice();
    const table_name = request.table_name.slice();
    if (path.len == 0 or table_name.len == 0 or request.group_id == 0) return error.InvalidArgument;

    const projection = asDataApplyStore(request.projection_store);
    const encoded = request.encoded_snapshot.slice();
    // A native receive consumes the immutable encrypted request directly.
    // Keep the complete logical decoder for ordinary projections and for
    // plaintext imports that have no outer transfer authority.
    var stream: ?data_raft_apply.RaftApplyStore.NativeTransfer = null;
    defer if (stream) |*transfer| transfer.deinit();
    if (request.raft_context != null or evidence != null or managed != null) {
        if (origin != null) return error.InvalidArgument;
        const handle = projection orelse return error.InvalidSnapshot;
        if (request.raft_context != null) {
            if (evidence != null or managed != null) return error.InvalidArgument;
            stream = try handle.store.openDirectoryTransfer(alloc, request.group_id, request.expected_applied_index, encoded);
        } else if (evidence != null or handle.store.snapshot_authority != null) {
            stream = try handle.store.openNativeTransfer(alloc, request.group_id, request.expected_applied_index, encoded, if (evidence) |retained| .{ .retained = retained } else .live);
        }
    }
    // A managed projection must also stage its primary under a local key.
    // Reject an unconfigured destination before opening the full snapshot.
    if (stream == null) if (projection) |handle| {
        if (handle.store.snapshot_authority != null and handle.store.managed_keys != null)
            return error.LsmDirectoryKeyRequired;
    };
    var input: ?data_raft_apply.RaftApplyStore.SnapshotInput = if (projection != null and stream == null)
        try projection.?.store.openSnapshotForInstall(alloc, request.group_id, request.expected_applied_index, encoded)
    else
        null;
    defer if (input) |*verified| verified.deinit(alloc);
    const state = if (stream) |transfer| transfer.reader.state else blk: {
        const full = try shard_state_store.GroupStateSnapshotStream.init(if (input) |verified| verified.bytes else encoded);
        try shard_state_store.validateGroupStateSnapshotStream(alloc, request.group_id, full);
        break :blk full;
    };
    if (request.raft_context) |raw| {
        if (!borrowedBytesValid(request.range_start) or !borrowedBytesValid(request.range_end)) return error.InvalidArgument;
        const context = asStorageOwnerContext(raw) orelse return error.InvalidArgument;
        if ((projection orelse return error.InvalidSnapshot).context != context) return error.InvalidArgument;
        const keys = context.table_directory_keys orelse return error.LsmDirectoryKeyRequired;
        if (keys.backend != .raft) return error.InvalidArgument;
        const transfer = if (stream) |*value| value else return error.ManagedApplySnapshotProtectionRequired;
        const documents = try state.documentRange(request.group_id);
        if (!std.mem.eql(u8, documents.start, request.range_start.slice()) or
            !std.mem.eql(u8, documents.end, request.range_end.slice())) return error.SnapshotRangeMismatch;
        const protocol = transfer.reader.projection_summary.protocol_version;
        if (!@import("../common/data_raft_protocol.zig").isRaftDirectoryMarker(protocol))
            return error.UnsupportedSnapshotFormat;
        const frozen = transfer.reader.expected.frozen_base != null;
        var destination_scope: TableDirectoryKeys.Scope = undefined;
        var options: db_mod.OpenOptions = .{};
        try keys.configure(path, request.group_id, &destination_scope, &options);
        var source_scope: @import("../data/storage/managed_apply_snapshot.zig").Authority.PortableNativeScope = undefined;
        const prepared = try prepareNativeStorageSnapshotWithContext(request, state, .{ .streamed = transfer }, .{
            .source = try transfer.owner.snapshot_authority.?.transferNativeKeys(std.Options.debug_io, request.group_id, request.expected_applied_index, frozen, &source_scope, .raft),
            .destination = .{
                .primary = options.primary_backend.lsm.directory_key.?,
                .frozen = if (frozen) options.frozen_directory_key else null,
                .change_journal = options.change_journal_directory_key,
            },
            .activated_protocol = protocol,
        }, null);
        prepared.publish_directory_enrollment = true;
        return prepared;
    }
    if (managed) |trusted| {
        const required = @import("../common/data_raft_protocol.zig").native_managed_snapshot_protocol_version;
        const version = if (stream) |transfer| transfer.reader.projection_summary.protocol_version else try state.batchProtocolVersion(request.group_id);
        if (trusted.activated_protocol < required or version < required or !state.hasNative())
            return error.UnsupportedSnapshotFormat;
    }
    if (stream) |*transfer| {
        if (managed == null) return error.LsmDirectoryKeyRequired;
        return prepareNativeStorageSnapshotWithContext(request, state, .{ .streamed = transfer }, managed, null);
    }
    if (state.native_primary != null) {
        const verified = if (input) |*value| value else return error.InvalidSnapshot;
        if (verified.protected) |protected| try protected.requireNativeIdentity(state);
        return prepareNativeStorageSnapshotWithContext(request, state, .{ .ordinary = verified }, managed, origin);
    }
    if (origin != null) return error.NativeSnapshotRequired;

    var preparation = try snapshot_receiver.beginPreparation(alloc, std.Options.debug_io, path, managed);
    var preparation_owned = true;
    errdefer if (preparation_owned) preparation.deinit();
    var staged = try preparation.beginStaging();
    var staged_owned = true;
    errdefer if (staged_owned) staged.deinit();

    var db = try db_mod.DB.open(alloc, staged.path(), .{
        .lsm_root_generation = request.lsm_root_generation,
        .staged_generation = &staged,
        .identity_namespace = .{
            .table_id = request.identity_table_id,
            .shard_id = request.identity_shard_id,
            .range_id = request.identity_range_id,
        },
        .prefer_existing_identity_namespace = true,
    });
    var db_open = true;
    defer if (db_open) db.close();
    try local_write.configureStorageKernelOwnerDb(
        alloc,
        &db,
        table_name,
        request.schema_json.slice(),
        request.indexes_json.slice(),
        null,
        null,
        null,
        null,
        .{},
        null,
    );

    var parsed_schema: ?tables_api.ParsedTableSchema = null;
    if (request.schema_json.len > 0)
        parsed_schema = try tables_api.parseValidatedTableSchema(alloc, request.schema_json.slice());
    defer if (parsed_schema) |*schema| schema.deinit(alloc);

    const max_chunk_entries = 512;
    const max_chunk_payload_bytes = 4 * 1024 * 1024;
    var writes_buffer: [max_chunk_entries]db_mod.types.BatchWrite = undefined;
    const documents = try state.documentRange(request.group_id);
    var entries = state.entries();
    var exhausted = false;
    while (!exhausted) {
        var chunk_len: usize = 0;
        var chunk_payload_bytes: usize = 0;
        while (chunk_len < writes_buffer.len) {
            var candidate_entries = entries;
            const entry = (try candidate_entries.next()) orelse {
                exhausted = true;
                break;
            };
            const entry_bytes = std.math.add(usize, entry.key.len, entry.value.len) catch return error.SnapshotTooLarge;
            if (chunk_len > 0 and entry_bytes > max_chunk_payload_bytes -| chunk_payload_bytes) break;
            entries = candidate_entries;
            writes_buffer[chunk_len] = .{ .key = entry.key, .value = entry.value };
            chunk_len += 1;
            chunk_payload_bytes = std.math.add(usize, chunk_payload_bytes, entry_bytes) catch return error.SnapshotTooLarge;
        }
        if (chunk_len == 0) break;
        const writes = writes_buffer[0..chunk_len];
        if (parsed_schema) |schema| try tables_api.validateWritesAgainstTableSchema(alloc, schema, writes);
        try db.appendStagedSnapshotDocuments(&staged, documents, writes);
    }
    try db.finishStagedSnapshotRange(&staged, documents);
    try db.sync(true);
    try db.syncIndexes(true);
    db.close();
    db_open = false;
    try staged.seal();

    const snapshot = try alloc.create(StorageSnapshot);
    snapshot.* = .{
        .alloc = alloc,
        .preparation = preparation,
        .staged = staged,
    };
    preparation_owned = false;
    staged_owned = false;
    return snapshot;
}

pub fn prepareNativeStorageSnapshot(request: *const kernel_owner_abi.SnapshotPrepareRequest, native: []const u8) !*StorageSnapshot {
    return prepareNativeStorageSnapshotWithOrigin(request, native, null);
}

fn prepareNativeStorageSnapshotWithOrigin(request: *const kernel_owner_abi.SnapshotPrepareRequest, native: []const u8, origin: ?[32]u8) !*StorageSnapshot {
    const alloc = std.heap.c_allocator;
    const projection = asDataApplyStore(request.projection_store) orelse return error.InvalidSnapshot;
    if (projection.store.snapshot_authority != null and projection.store.managed_keys != null) return error.LsmDirectoryKeyRequired;
    var input = try projection.store.openSnapshotForInstall(alloc, request.group_id, request.expected_applied_index, request.encoded_snapshot.slice());
    defer input.deinit(alloc);
    const state = try shard_state_store.GroupStateSnapshotStream.init(input.bytes);
    if (!std.mem.eql(u8, native, state.native_primary orelse return error.InvalidSnapshot)) return error.InvalidSnapshot;
    try shard_state_store.validateGroupStateSnapshotStream(std.heap.c_allocator, request.group_id, state);
    if (input.protected) |verified| try verified.requireNativeIdentity(state);
    return prepareNativeStorageSnapshotWithContext(request, state, .{ .ordinary = &input }, null, origin);
}

const NativePrimaryStage = struct {
    db: *db_mod.DB,
    preparation: *db_mod.generation_lifecycle.PreparationTransition,
    verification: *?db_mod.generation_lifecycle.ExclusiveTransition,
    staged: *db_mod.generation_lifecycle.StagedGeneration,
    group_id: u64,
    through_index: u64,
    managed: ?snapshot_receiver.Managed,
    closed: bool = false,

    fn close(self: *NativePrimaryStage) void {
        if (!self.closed) self.db.close();
        self.closed = true;
    }

    fn seal(raw: *anyopaque) !void {
        const self: *NativePrimaryStage = @ptrCast(@alignCast(raw));
        self.close();
        try self.staged.seal();
    }

    /// The incoming image and the installed primary must be the same cut.
    /// Authenticate the full incoming stream first, then check both origin
    /// records against their own physical roots. A newer ordered receipt
    /// commits the row effects (including deletes) in that same live store.
    fn verifyNewerReturn(raw: *anyopaque, requirement: @import("../data/storage/raft_return_receipts.zig").NativeRequirement) !void {
        const self: *NativePrimaryStage = @ptrCast(@alignCast(raw));
        const native = @import("../raft/storage/native_snapshot.zig");
        const alloc = std.heap.c_allocator;
        const io = std.Options.debug_io;
        const incoming = (try native.loadInstalledOrigin(alloc, io, self.staged.path(), self.group_id, requirement.floor.namespace, self.db.root_incarnation)) orelse return error.InvalidSnapshot;
        if (incoming.through_index != self.through_index or incoming.replicated_leann) return error.InvalidSnapshot;
        const at_cut = try self.db.orderedApplyReceipt();
        self.close();

        // The preparation already holds the live publication lock. Starting
        // another reconciliation here can conflict with our own staged read.
        // Keep this precise generation pinned through the comparison and
        // discard of the superseded candidate. Never publish the candidate.
        self.verification.* = try self.preparation.promote();
        var options: db_mod.OpenOptions = .{
            .exclusive_generation = &self.verification.*.?,
            .open_mode = .query_readonly,
            .primary_only_readonly = true,
            .start_index_workers = false,
            .start_optional_runtimes = false,
        };
        if (self.managed) |keys| {
            options.primary_backend.lsm.directory_key = keys.destination.primary;
            options.frozen_directory_key = keys.destination.frozen;
            options.change_journal_directory_key = keys.destination.change_journal;
        }
        const path = self.staged.livePath();
        var live = try db_mod.DB.open(alloc, path, options);
        defer live.close();
        const installed = (try native.loadInstalledOrigin(alloc, io, path, self.group_id, requirement.floor.namespace, live.root_incarnation)) orelse return error.InvalidSnapshot;
        if (installed.through_index != incoming.through_index or installed.replicated_leann or
            !std.meta.eql(installed.source, incoming.source) or
            !std.mem.eql(u8, &installed.stream_digest, &incoming.stream_digest)) return error.InvalidSnapshot;
        const receipt = try live.orderedApplyReceipt();
        try live.verifyTransferablePrimarySnapshot(requirement.floor.namespace, receipt);
        if (at_cut) |position| if (!try live.orderedMutationAlreadyApplied(position)) return error.InvalidSnapshot;
        try requirement.require(requirement.floor.namespace, if (receipt) |position| position.index else 0, if (receipt) |position| position.term else 0);
    }
};

const NativeSnapshotProjection = union(enum) {
    ordinary: *const data_raft_apply.RaftApplyStore.SnapshotInput,
    streamed: *data_raft_apply.RaftApplyStore.NativeTransfer,
};

fn prepareNativeStorageSnapshotWithContext(request: *const kernel_owner_abi.SnapshotPrepareRequest, state: shard_state_store.GroupStateSnapshotStream, projection: NativeSnapshotProjection, managed: ?snapshot_receiver.Managed, origin: ?[32]u8) !*StorageSnapshot {
    const alloc = std.heap.c_allocator;
    if (request.replicated_leann > 1 or (request.raft_context != null and request.replicated_leann != 0)) return error.InvalidArgument;
    // Enrollment and imports explicitly install on QuePaxa, including when
    // called directly through the kernel. Ordinary installs carry the target
    // selected by the local state machine, independently of donor format.
    const replicated_leann = (projection == .streamed and projection.streamed.enrollment) or origin != null or request.replicated_leann != 0;
    var namespace: [24]u8 = undefined;
    antfly.capi_dependencies.storage_db_doc_identity.encodeNamespace(&namespace, .{
        .table_id = request.identity_table_id,
        .shard_id = request.identity_shard_id,
        .range_id = request.identity_range_id,
    });
    const expected = switch (projection) {
        .ordinary => try @import("../raft/storage/native_snapshot.zig").identity(state.native_primary orelse return error.InvalidSnapshot),
        .streamed => |transfer| transfer.reader.expected,
    };
    if (!std.mem.eql(u8, &namespace, &expected.namespace)) return error.InvalidSnapshot;
    if (origin) |approved| {
        if (std.mem.allEqual(u8, &approved, 0)) return error.InvalidArgument;
        if (projection != .ordinary) return error.InvalidArgument;
        // A fresh destination has no published native primary. A retry may
        // find the same origin after either storage publication completed.
        try checkNativeImportPrimary(alloc, projection.ordinary.owner, request.path.slice(), approved, true);
    }
    const manifest = switch (projection) {
        .streamed => |transfer| transfer.reader.projection_summary.return_manifest,
        .ordinary => try state.returnManifest(),
    };
    if (manifest) |incoming| {
        if (incoming.native_floor) |floor| try floor.require(expected.namespace, expected.native_index, expected.native_term);
    }
    var preparation = try snapshot_receiver.beginPreparation(alloc, std.Options.debug_io, request.path.slice(), managed);
    var preparation_owned = true;
    errdefer if (preparation_owned) preparation.deinit();
    var verification: ?db_mod.generation_lifecycle.ExclusiveTransition = null;
    defer if (verification) |*transition| transition.deinit();
    var staged = try preparation.beginStaging();
    var staged_owned = true;
    errdefer if (staged_owned) staged.deinit();
    // Reserve the return handle before the projection can be published.
    const result = try alloc.create(StorageSnapshot);
    errdefer alloc.destroy(result);
    const io = std.Options.debug_io;
    var db: db_mod.DB = undefined;
    {
        // Replaying control pages invalidates the previous block. Keep only
        // the admission evidence and document bounds across staging.
        const incoming = try shard_state_store.snapshotStatementCut(alloc, request.group_id, state, expected.through_index);
        defer if (incoming) |cut| cut.deinit();
        var documents = try state.documentRangeOwned(alloc, request.group_id);
        defer documents.deinit(alloc);
        const statement_route = @import("../data/statement_route.zig");
        var installed = if (incoming) |cut| try statement_route.decode(alloc, request.group_id, cut.route) else null;
        defer if (installed) |*record| record.deinit();
        const receipt: snapshot_receiver.Receipt = .{
            .statement = if (incoming) |cut| .{
                .lineage = cut.lineage,
                .position = cut.effect,
                .seal = cut.seal,
                .bounds = installed.?.value.bounds,
            } else null,
            .group_id = request.group_id,
            .namespace = namespace,
            .applied_index = request.expected_applied_index,
            .range_start = documents.start,
            .range_end = documents.end,
            .root_generation = request.lsm_root_generation,
            .replicated_leann = replicated_leann,
        };
        db = switch (projection) {
            .ordinary => try snapshot_receiver.prepare(alloc, io, state.native_primary.?, receipt, &preparation, &staged, managed, .none),
            .streamed => |transfer| try snapshot_receiver.prepareStream(alloc, io, transfer.reader, receipt, &preparation, &staged, managed, .none),
        };
        errdefer db.close();
        try statement_route.verifyPrimary(if (installed) |*record| &record.value else null, request.group_id, expected.through_index, &db);
    }
    {
        var primary: NativePrimaryStage = .{ .db = &db, .preparation = &preparation, .verification = &verification, .staged = &staged, .group_id = request.group_id, .through_index = request.expected_applied_index, .managed = managed };
        defer primary.close();
        if (origin) |approved| try persistNativeImportOrigin(alloc, io, &db, approved);
        const seal: data_raft_apply.RaftApplyStore.PrimarySeal = .{
            .context = &primary,
            .finish = NativePrimaryStage.seal,
            .verify_newer_return = if (!replicated_leann and origin == null) NativePrimaryStage.verifyNewerReturn else null,
        };
        switch (projection) {
            .ordinary => |input| try input.installStaged(alloc, db.core.store, origin, seal),
            .streamed => |transfer| try transfer.installStaged(alloc, db.core.store, seal),
        }
        std.debug.assert(primary.closed);
    }
    result.* = .{ .alloc = alloc, .preparation = preparation, .staged = staged };
    preparation_owned = false;
    staged_owned = false;
    return result;
}

pub const NativeSnapshotCapture = struct {
    capture: antfly.capi_dependencies.storage_db_native_raft_snapshot.Capture,
    managed_source: ?antfly.capi_dependencies.storage_db_native_raft_snapshot.ManagedCutKeys = null,
    transfer: ?struct {
        backend: TableDirectoryKeys.Backend,
        authority: @import("../data/storage/managed_apply_snapshot.zig").Authority,
    } = null,
    lease_ctx: ?*anyopaque = null,
    release_lease: ?*const fn (?*anyopaque) callconv(.c) void = null,
    stream_receipt: ?antfly.capi_dependencies.storage_db_native_raft_snapshot.StreamReceipt = null,
};

pub fn storageOwnerSnapshotCapture(owner: ?*anyopaque, group_id: u64, through_index: u64, out_capture: *?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    out_capture.* = null;
    const handle = asHandle(owner) orelse return .invalid_argument;
    if (handle.storage_owner_lifetime_recovery) return .invalid_argument;
    if (handle.storage_owner_group_id != group_id) return .invalid_argument;
    const capture = std.heap.c_allocator.create(NativeSnapshotCapture) catch return .out_of_memory;
    const pinned = @import("../storage/server_db_adapter.zig").captureSnapshot(&handle.db, group_id, through_index) catch |err| {
        std.heap.c_allocator.destroy(capture);
        return storageOwnerStatusFromError(err);
    };
    capture.* = .{ .capture = pinned };
    if (handle.db.core.primary_store_owner.storageMount().directoryKeyForRead()) |key| capture.managed_source = .{
        .primary = key,
        .frozen = if (pinned.archive != null) handle.db.frozen_directory_key else null,
    };
    out_capture.* = capture;
    return .ok;
}

pub fn storageSnapshotCaptureDestroy(capture_ptr: ?*anyopaque) callconv(.c) void {
    const capture: *NativeSnapshotCapture = @ptrCast(@alignCast(capture_ptr orelse return));
    capture.capture.deinit();
    if (capture.release_lease) |release| release(capture.lease_ctx);
    std.heap.c_allocator.destroy(capture);
}

pub fn dataApplyPreparedSnapshotAttachNative(prepared_ptr: ?*anyopaque, capture_ptr: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const prepared = asDataApplyPreparedSnapshot(prepared_ptr) orelse return .invalid_argument;
    if (prepared.materialized) return .invalid_argument;
    const capture: *NativeSnapshotCapture = @ptrCast(@alignCast(capture_ptr orelse return .invalid_argument));
    if (prepared.portable_backend == .raft and capture.managed_source == null)
        return storageOwnerStatusFromError(error.LsmDirectoryKeyRequired);
    const protocol = @import("../common/data_raft_protocol.zig");
    const marker = prepared.prepared.group_protocol_version;
    const eligible = if (prepared.portable_backend == .raft)
        protocol.isRaftDirectoryMarker(marker)
    else
        protocol.isQuePaxaDirectoryMarker(marker);
    if (prepared.portable_backend != null and capture.managed_source != null and
        (capture.release_lease == null or prepared.prepared.owner.snapshot_authority == null or
            !eligible))
        return storageOwnerStatusFromError(error.UnsupportedSnapshotFormat);
    const Adapter = struct {
        pub fn measurePortable(ptr: *anyopaque) anyerror!u64 {
            const value: *NativeSnapshotCapture = @ptrCast(@alignCast(ptr));
            if (value.capture.portable == null) {
                const transfer = value.transfer orelse return error.ManagedApplySnapshotProtectionRequired;
                const authority = transfer.authority;
                var scope: @TypeOf(authority).PortableNativeScope = undefined;
                const identity = value.capture.identity;
                const target = try authority.transferNativeKeys(value.capture.io, identity.group_id, identity.through_index, value.capture.archive != null, &scope, transfer.backend);
                try value.capture.makePortable(value.managed_source orelse return error.LsmDirectoryKeyRequired, target);
            }
            return value.capture.encodedSize();
        }
        pub fn write(ptr: *anyopaque, writer: *std.Io.Writer, cancelled: *const std.atomic.Value(bool)) anyerror!void {
            const value: *NativeSnapshotCapture = @ptrCast(@alignCast(ptr));
            const Cancel = struct {
                pub fn check(raw: *const anyopaque) bool {
                    const flag: *const std.atomic.Value(bool) = @ptrCast(@alignCast(raw));
                    return flag.load(.acquire);
                }
            };
            value.stream_receipt = null;
            value.stream_receipt = try value.capture.writeWithReceipt(writer, .{ .ptr = cancelled, .is_cancelled_fn = Cancel.check });
        }
        pub fn applicationManifest(ptr: *anyopaque, alloc: std.mem.Allocator, native_offset: u64, payload_size: u64) anyerror![]u8 {
            const value: *NativeSnapshotCapture = @ptrCast(@alignCast(ptr));
            const receipt = value.stream_receipt orelse return error.InvalidSnapshot;
            // Legacy streams have no independently captured origin. Do not
            // relabel them as provenance-bearing artifacts after the fact.
            if (receipt.identity.origin == null) return &.{};
            if (native_offset > payload_size) return error.InvalidSnapshot;
            const witness: antfly.capi_dependencies.storage_db_native_raft_snapshot.MaterializationWitness = .{ .native_offset = native_offset, .native_size = payload_size - native_offset, .stream = receipt };
            try witness.validate(payload_size);
            var buffer: [checkpoint_storage.Artifact.max_application_manifest_bytes]u8 = undefined;
            var writer = std.Io.Writer.fixed(&buffer);
            try std.json.Stringify.value(witness, .{}, &writer);
            return alloc.dupe(u8, writer.buffered());
        }
        pub fn destroy(ptr: *anyopaque) void {
            storageSnapshotCaptureDestroy(ptr);
        }
    };
    const original_protocol = capture.capture.activated_protocol;
    capture.capture.activated_protocol = prepared.prepared.group_protocol_version;
    const original_origin = capture.capture.identity.origin;
    const original_header = capture.capture.identity.schema_header;
    if (!@import("../common/data_raft_protocol.zig").nativeSnapshotOriginEnabled(prepared.prepared.group_protocol_version)) {
        capture.capture.identity.origin = null;
        capture.capture.identity.schema_header = null;
    }
    capture.transfer = if (prepared.portable_backend != null and capture.managed_source != null) .{
        .backend = prepared.portable_backend.?,
        .authority = prepared.prepared.owner.snapshot_authority.?,
    } else null;
    const byte_size = capture.capture.encodedSize() catch |err| {
        capture.capture.activated_protocol = original_protocol;
        capture.capture.identity.origin = original_origin;
        capture.capture.identity.schema_header = original_header;
        return storageOwnerStatusFromError(err);
    };
    prepared.prepared.attachNative(.{
        .ptr = capture,
        .group_id = capture.capture.identity.group_id,
        .applied_index = capture.capture.identity.through_index,
        .size = byte_size,
        .byte_range = capture.capture.byte_range,
        .measure_protected = if (capture.transfer != null) Adapter.measurePortable else null,
        .write = Adapter.write,
        .application_manifest = Adapter.applicationManifest,
        .deinit = Adapter.destroy,
    }) catch |err| {
        capture.capture.activated_protocol = original_protocol;
        capture.capture.identity.origin = original_origin;
        capture.capture.identity.schema_header = original_header;
        return storageOwnerStatusFromError(err);
    };
    return .ok;
}

pub fn storageSnapshotCaptureBindLease(capture_ptr: ?*anyopaque, ctx: ?*anyopaque, release: ?*const fn (?*anyopaque) callconv(.c) void) callconv(.c) kernel_owner_abi.Status {
    const capture: *NativeSnapshotCapture = @ptrCast(@alignCast(capture_ptr orelse return .invalid_argument));
    if (release == null or capture.release_lease != null) return .invalid_argument;
    capture.lease_ctx = ctx;
    capture.release_lease = release;
    return .ok;
}

pub fn dataApplyPreparedSnapshotRequiresNative(prepared_ptr: ?*anyopaque) callconv(.c) bool {
    const prepared = asDataApplyPreparedSnapshot(prepared_ptr) orelse return false;
    return prepared.prepared.requires_native;
}

pub fn storageSnapshotPrepare(
    request: *const kernel_owner_abi.SnapshotPrepareRequest,
    out_snapshot: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_snapshot.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const snapshot = prepareStorageSnapshot(request) catch |err| return storageOwnerStatusFromError(err);
    out_snapshot.* = snapshot;
    return .ok;
}

pub fn storageSnapshotPrepareImport(
    request: *const kernel_owner_abi.SnapshotPrepareRequest,
    origin: *const [32]u8,
    out_snapshot: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_snapshot.* = null;
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const snapshot = prepareStorageSnapshotWithOrigin(request, origin.*) catch |err| return storageOwnerStatusFromError(err);
    out_snapshot.* = snapshot;
    return .ok;
}

pub fn storageSnapshotPrepareQuePaxaEnrollment(
    request: *const kernel_owner_abi.QuePaxaEnrollmentPrepareRequest,
    out_snapshot: *?*anyopaque,
) callconv(.c) kernel_owner_abi.Status {
    out_snapshot.* = null;
    const snapshot = &request.snapshot;
    if (snapshot.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (!borrowedBytesValid(snapshot.path) or !borrowedBytesValid(snapshot.table_name) or
        !borrowedBytesValid(snapshot.encoded_snapshot) or !borrowedBytesValid(request.range_start) or
        !borrowedBytesValid(request.range_end) or !borrowedBytesValid(request.witness) or
        request.committed_term == 0 or request.witness.len == 0) return .invalid_argument;
    const context = asStorageOwnerContext(request.context) orelse return .invalid_argument;
    const projection = asDataApplyStore(snapshot.projection_store) orelse return .invalid_argument;
    if (projection.context != context) return .invalid_argument;
    const keys = context.table_directory_keys orelse return storageOwnerStatusFromError(error.LsmDirectoryKeyRequired);
    if (keys.backend != .quepaxa) return .invalid_argument;
    var scope: TableDirectoryKeys.Scope = undefined;
    var options: db_mod.OpenOptions = .{};
    keys.configure(snapshot.path.slice(), snapshot.group_id, &scope, &options) catch |err| return storageOwnerStatusFromError(err);
    const prepared = prepareQuePaxaEnrollmentSnapshot(snapshot, .{
        .primary = options.primary_backend.lsm.directory_key.?,
        .frozen = options.frozen_directory_key,
        .change_journal = options.change_journal_directory_key,
    }, .{ .start = request.range_start.slice(), .end = request.range_end.slice() }, request.witness.slice(), request.committed_term) catch |err|
        return storageOwnerStatusFromError(err);
    prepared.publish_directory_enrollment = true;
    out_snapshot.* = prepared;
    return .ok;
}

pub fn storageSnapshotPublishPrepared(
    snapshot_handle: ?*anyopaque,
    out_result: *kernel_owner_abi.SnapshotPublishResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    const snapshot: *StorageSnapshot = @ptrCast(@alignCast(snapshot_handle orelse return .invalid_argument));
    if (!snapshot.promoted or snapshot.published or snapshot.finalized) return .invalid_argument;
    const outcome = snapshot.staged.publishPrepared() catch |err| return storageOwnerStatusFromError(err);
    snapshot.published = true;
    out_result.durability_uncertain = @intFromBool(outcome == .durability_uncertain);
    return .ok;
}

pub fn storageSnapshotPromote(snapshot_handle: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const snapshot: *StorageSnapshot = @ptrCast(@alignCast(snapshot_handle orelse return .invalid_argument));
    if (snapshot.promoted or snapshot.published or snapshot.finalized) return .invalid_argument;
    snapshot.transition = snapshot.preparation.promote() catch |err| return storageOwnerStatusFromError(err);
    snapshot.promoted = true;
    return .ok;
}

pub fn storageSnapshotCommit(snapshot_handle: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const snapshot: *StorageSnapshot = @ptrCast(@alignCast(snapshot_handle orelse return .invalid_argument));
    if (!snapshot.published or snapshot.finalized) return .invalid_argument;
    if (snapshot.publish_directory_enrollment) {
        // A fresh admitted voter must fail closed if its protected primary
        // later disappears. Publish the marker while the generation is fenced.
        TableDirectoryKeys.publishEnrollment(snapshot.staged.io orelse std.Options.debug_io, snapshot.staged.livePath()) catch |err|
            return storageOwnerStatusFromError(err);
    }
    snapshot.staged.commitPublication() catch |err| return storageOwnerStatusFromError(err);
    if (snapshot.restore_live_path) |path| {
        var io_impl = std.Io.Threaded.init(snapshot.alloc, .{});
        defer io_impl.deinit();
        backup_restore.cleanupSnapshotsForPublishedRestore(snapshot.alloc, snapshot.staged.io orelse io_impl.io(), path);
    }
    snapshot.finalized = true;
    return .ok;
}

pub fn storageSnapshotRollback(snapshot_handle: ?*anyopaque) callconv(.c) kernel_owner_abi.Status {
    const snapshot: *StorageSnapshot = @ptrCast(@alignCast(snapshot_handle orelse return .invalid_argument));
    if (!snapshot.published or snapshot.finalized) return .invalid_argument;
    snapshot.staged.rollbackPublication() catch |err| return storageOwnerStatusFromError(err);
    snapshot.finalized = true;
    return .ok;
}

pub fn storageSnapshotDestroy(snapshot_handle: ?*anyopaque) callconv(.c) void {
    const snapshot: *StorageSnapshot = @ptrCast(@alignCast(snapshot_handle orelse return));
    snapshot.deinit();
}

pub fn batchStorageKernelJson(
    handle: *Handle,
    request_json: capi.Slice,
    document_child_range_dispatcher: ?db_mod.DocumentArtifactChildRangeDispatcher,
    receipt: ?db_mod.types.ClientReceipt,
    receipt_only: bool,
    cancellation: db_mod.types.CancellationToken,
    out_buf: *capi.Buffer,
) kernel_owner_abi.Status {
    // The group-local owner accepts the internal batch dialect so split
    // replication state and the caller's requested sync level survive the
    // compiled boundary. Public CAPI parsing remains intentionally narrower.
    var owned = batch_api.parseOwnerBatchRequest(handle.alloc, request_json.bytes()) catch |err|
        return storageOwnerStatusFromError(err);
    defer owned.deinit(handle.alloc);
    @import("antfly_local_sources").sql_catalog.trigger_native_admission.requireOwnerGroup(owned.req, handle.storage_owner_group_id) catch |err|
        return storageOwnerStatusFromError(err);
    if (owned.req.sql_lock) |lock_command| if (lock_command.admission.binding.namespace.group != handle.storage_owner_group_id)
        return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
    // Transaction controls have a distinct dispatcher. DB.batch must never
    // turn a misrouted private BEGIN/PREPARE/ACK into a successful no-op.
    if (owned.req.transaction != null) return .invalid_argument;
    if (owned.req.row_policy_publication != null) return .invalid_argument;
    if (owned.req.relational_index_maintenance) |command| if (command.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.PreparedGenerationChanged);

    handle.db.applyDocumentBatch(owned.req, document_child_range_dispatcher, receipt, receipt_only, cancellation) catch |err|
        return storageOwnerStatusFromError(err);
    const response = batch_api.encodeBatchResponse(std.heap.c_allocator, owned.result()) catch |err|
        return storageOwnerStatusFromError(if (receipt != null) error.CommitDecisionUnknown else err);
    out_buf.* = .{
        .ptr = response.ptr,
        .len = response.len,
    };
    return .ok;
}

pub fn replicatedBatchStorageKernelJson(
    handle: *Handle,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) kernel_owner_abi.Status {
    var owned = batch_api.parseInternalBatchRequest(handle.alloc, request_json.bytes()) catch |err|
        return storageOwnerStatusFromError(err);
    defer owned.deinit(handle.alloc);
    @import("antfly_local_sources").sql_catalog.trigger_native_admission.requireOwnerGroup(owned.req, handle.storage_owner_group_id) catch |err|
        return storageOwnerStatusFromError(err);
    if (owned.req.sql_lock) |lock_command| if (lock_command.admission.binding.namespace.group != handle.storage_owner_group_id)
        return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
    if (owned.req.row_policy_publication != null) return .invalid_argument;
    if (owned.req.relational_index_maintenance) |command| if (command.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.PreparedGenerationChanged);

    @import("../storage/server_transaction_dispatch.zig").applyStorageKernelReplicatedBatch(
        handle.alloc,
        &handle.db,
        handle.storage_owner_table_name orelse return .invalid_argument,
        handle.storage_owner_group_id,
        owned.req,
    ) catch |err| return storageOwnerStatusFromError(err);
    const response = batch_api.encodeBatchResponse(std.heap.c_allocator, owned.result()) catch |err|
        return storageOwnerStatusFromError(err);
    out_buf.* = .{
        .ptr = response.ptr,
        .len = response.len,
    };
    return .ok;
}

fn requireNativeRestoreScope(handle: *const Handle, plan: [32]u8, scope: @import("antfly_local_sources").storage_db_restore_staging_contract.Scope) !void {
    if (!std.crypto.timing_safe.eql([32]u8, plan, scope.plan_digest) or
        !std.mem.eql(u8, plan[0..16], &scope.plan_id) or !scope.target_namespace.eql(handle.db.core.identity_namespace))
        return error.RestoreStagingScopeChanged;
}

fn refreshNativeRestoreCheckpoint(handle: *Handle, plan: [32]u8) !void {
    if (try handle.db.readRestoreStagingBootstrap(handle.alloc)) |value| {
        var bootstrap = value;
        bootstrap.deinit();
        return error.RestoreStagingScopeChanged;
    }
    if (try handle.db.restoreStagingStatus(handle.alloc)) |value| {
        var progress = value;
        defer progress.deinit();
        try requireNativeRestoreScope(handle, plan, progress.value.scope);
        switch (progress.value.phase) {
            .importing => {},
            .imported => {
                // The data owner's published-route check remains the serving
                // gate. This marker now serves only as replay evidence.
                handle.db.local_execution.restore_staging_required.store(false, .release);
            },
            else => return error.RestoreStagingScopeChanged,
        }
    } else if (handle.db.local_execution.restore_staging_required.load(.acquire)) {
        return error.RestoreStagingScopeChanged;
    }
}

pub fn replicatedBatchStorageKernelJsonAtRaftEntry(
    handle: *Handle,
    request_json: capi.Slice,
    raft_entry: db_mod.OrderedApplyReceipt,
    out_buf: *capi.Buffer,
) kernel_owner_abi.Status {
    var owned = batch_api.parseInternalBatchRequest(handle.alloc, request_json.bytes()) catch |err|
        return storageOwnerStatusFromError(err);
    defer owned.deinit(handle.alloc);
    @import("antfly_local_sources").sql_catalog.trigger_native_admission.requireOwnerGroup(owned.req, handle.storage_owner_group_id) catch |err|
        return storageOwnerStatusFromError(err);
    if (owned.req.sql_lock) |lock_command| if (lock_command.admission.binding.namespace.group != handle.storage_owner_group_id)
        return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
    if (owned.req.row_policy_publication) |publication| {
        if (publication.table_id != handle.db.core.identity_namespace.table_id or publication.owner_group_id != handle.storage_owner_group_id) return .invalid_argument;
        const bundle = owned.req.row_policy_install_bundle;
        // Bound the private ABI payload before crossing into the storage owner;
        // the owner independently checks the canonical bundle limit and shape.
        if (bundle.len == 0 or bundle.len > 4 * 1024 * 1024) return .invalid_argument;
        const receipt = handle.db.applyReplicatedRowPolicyPublication(bundle, publication, raft_entry) catch |err| {
            std.log.warn("native row policy phase apply failed table_id={} err={s}", .{ publication.table_id, @errorName(err) });
            return storageOwnerStatusFromError(@import("../storage/server_db_adapter.zig").normalizeOrderedApplyError(err));
        };
        var result = owned.result();
        result.row_policy_receipt = receipt;
        const response = batch_api.encodeBatchResponse(std.heap.c_allocator, result) catch |err|
            return storageOwnerStatusFromError(err);
        out_buf.* = .{ .ptr = response.ptr, .len = response.len };
        return .ok;
    }
    if (owned.req.relational_index_maintenance) |command| if (command.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.PreparedGenerationChanged);

    const native_import_complete = native: {
        if (handle.storage_owner_native_primary_keys == null) break :native false;
        const staging = owned.req.restore_staging orelse break :native false;
        const plan = handle.storage_owner_native_restore_plan orelse return storageOwnerStatusFromError(error.RestoreStagingScopeChanged);
        switch (staging) {
            .begin => |scope| {
                requireNativeRestoreScope(handle, plan, scope) catch |err| return nativePrimaryStatus(err);
                break :native false;
            },
            .import_page => |page| break :native page.timestamps.len == 0,
            else => return storageOwnerStatusFromError(error.RestoreStagingScopeChanged),
        }
    };
    @import("../storage/server_db_adapter.zig").applyStorageKernelReplicatedBatchAtRaftEntry(
        handle.alloc,
        &handle.db,
        handle.storage_owner_table_name orelse return .invalid_argument,
        handle.storage_owner_group_id,
        owned.req,
        raft_entry,
    ) catch |err| return storageOwnerStatusFromError(err);
    if (owned.req.restore_staging) |command| if (command == .finish) {
        antfly.capi_dependencies.storage_restore_owner.releaseAppliedSource(handle.alloc, &handle.db, command.finish, raft_entry) catch |err| {
            // Replay the already committed receipt after local generation
            // contention. Permanent errors must still stop this replica.
            return storageOwnerStatusFromError(switch (err) {
                error.GenerationTransitionActive, error.RestoreSourceDurabilityUncertain => error.RaftApplyWriterUnavailable,
                else => err,
            });
        };
    };
    if (native_import_complete)
        refreshNativeRestoreCheckpoint(handle, handle.storage_owner_native_restore_plan.?) catch |err| return nativePrimaryStatus(err);
    const response = batch_api.encodeBatchResponse(std.heap.c_allocator, owned.result()) catch |err|
        return storageOwnerStatusFromError(err);
    out_buf.* = .{
        .ptr = response.ptr,
        .len = response.len,
    };
    return .ok;
}

pub fn storageOwnerQueryJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.QueryOperationRequest,
    out_response: *kernel_owner_abi.QueryOwnedResponse,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.control.version != kernel_owner_abi.query_request_version)
        return localOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return localOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerTableName(handle, request.control.table_name) orelse
        return localOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const status = searchStorageKernelQueryJson(
        handle,
        table_name,
        request,
        out_response,
        out_failure,
    );
    return status;
}

pub fn storageOwnerLookupJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.VersionedOwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerOperationTableName(handle, request) orelse return .invalid_argument;

    var parsed = record_reader.parseFromSlice(
        table_reads_api.StorageKernelLookupWireRequest,
        handle.alloc,
        request.request_json.slice(),
        .{},
    ) catch return .invalid_argument;
    defer parsed.deinit();
    const opts = parsed.value.options();
    if (opts.include_json_null_fields and antfly.local_query_contract.integrityLookupMode(opts)) return .invalid_argument;
    const lock_query = opts.sql_lock_query_json;
    if (lock_query.len != 0) {
        const raw = lock_query;
        if (raw.len > 32768) return storageOwnerStatusFromError(error.InvalidLockRecord);
        const locks = @import("antfly_local_sources").storage_pessimistic_lock_control;
        const query = record_reader.parseFromSlice(locks.Query, handle.alloc, raw, .{}) catch |err| return storageOwnerStatusFromError(err);
        defer query.deinit();
        query.value.validate() catch |err| return storageOwnerStatusFromError(err);
        if (query.value.admission.binding.namespace.group != handle.storage_owner_group_id)
            return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
    }
    handle.prepareLookupRequest(parsed.value.key, opts) catch |err| return storageOwnerStatusFromError(err);
    var result = (handle.db.getDocument(handle.alloc, parsed.value.key, opts) catch |err| {
        return storageOwnerStatusFromError(err);
    }) orelse return .not_found;
    defer result.deinit(handle.alloc);
    const version = if (antfly.local_query_contract.integrityLookupMode(opts)) 0 else result.version orelse (handle.db.getTimestamp(handle.alloc, parsed.value.key) catch |err| return storageOwnerStatusFromError(err));
    const typed = if (opts.include_json_null_fields)
        antfly.local_query_contract.StorageKernelTypedLookup.encode(handle.alloc, result) catch |err| return storageOwnerStatusFromError(err)
    else
        null;
    defer if (typed) |bytes| handle.alloc.free(bytes);
    const response = dupBytes(typed orelse result.json) catch return .out_of_memory;
    out_response.* = .{
        .buffer = .{
            .ptr = response.ptr,
            .len = @intCast(response.len),
        },
        .version = version,
        .expected_content_digest = result.expected_content_digest orelse @splat(0),
        .has_expected_content_digest = @intFromBool(result.expected_content_digest != null),
    };
    return .ok;
}

pub fn storageOwnerRelationalReadProvider(
    owner: ?*anyopaque,
    contract: *const antfly.capi_dependencies.runtime_native_abi.TypeContract,
    output: *anyopaque,
) callconv(.c) antfly.capi_dependencies.runtime_error_abi.Status {
    const provider = antfly.capi_dependencies.relational_read_provider;
    const errors = antfly.capi_dependencies.runtime_error_abi;
    if (!contract.matches(.of(provider.Provider))) return errors.statusFromError(error.InvalidArgument);
    _ = asHandle(owner) orelse return errors.statusFromError(error.InvalidArgument);
    const out: *provider.Provider = @ptrCast(@alignCast(output));
    // Provider callbacks resolve the registry id on every call. Returning the
    // raw Handle here would fail that check and could outlive its generation.
    out.* = .{ .ptr = owner.?, .vtable = &.{ .open = StorageRelationalRead.open, .read_stats = StorageRelationalRead.readStats, .try_fence = StorageRelationalRead.tryFence, .open_frozen = StorageRelationalRead.openFrozen } };
    return .ok;
}

pub const StorageRelationalRead = struct {
    fn readStats(ptr: *anyopaque) !?antfly.capi_dependencies.relational_read_provider.ReadStats {
        const handle = asHandle(ptr) orelse return error.InvalidArgument;
        const backend = handle.db.core.primary_store_owner.lsmBackend() orelse return null;
        const stats = backend.statementReadStats() orelse return null;
        return .{ .store_id = stats.store_id, .retained_snapshots = stats.readers.load(.acquire) };
    }
    const View = antfly.capi_dependencies.relational_read_provider.View;
    const Fence = antfly.capi_dependencies.statement_read_fence.Fence;
    const Snapshot = antfly.capi_dependencies.statement_read_fence.Snapshot;

    const Pinned = struct {
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        read: db_mod.DB.RelationalStatementSnapshot,

        pub fn open(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: db_mod.types.ScanOptions) !View {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const query = opts.relational_query orelse return error.SqlStatementSnapshotRequired;
            if (query.index != null or query.auto_index) return error.SqlStatementSnapshotRequired;
            if (self.read.document) {
                const session = try self.db.openDocumentReadSessionAtSnapshot(alloc, from, to, opts, &self.read);
                return .{ .text_filter_digest = session.textFilterDigest(), .required_indexes_digest = session.requiredIndexesDigest(), .ptr = session, .vtable = &.{ .count_rows = StorageRelationalRead.countDocumentRows, .next = StorageRelationalRead.nextDocument, .close = StorageRelationalRead.closeDocument, .normalize = StorageRelationalRead.normalizeDocument, .range_proofs = StorageRelationalRead.documentRangeProofs } };
            }
            const session = try self.db.openRelationalReadSessionAtSnapshot(alloc, from, to, opts, &self.read);
            return .{ .ptr = session, .vtable = &.{ .next = StorageRelationalRead.next, .close = StorageRelationalRead.close, .normalize = StorageRelationalRead.normalize, .range_proofs = StorageRelationalRead.rangeProofs } };
        }

        pub fn graphPage(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead.Request) !@import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead.Page {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.db.relationalGraphSnapshotPage(&self.read, alloc, request);
        }

        pub fn release(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.read.deinit();
            self.alloc.destroy(self);
        }
    };

    const Capture = struct {
        alloc: std.mem.Allocator,
        db: *db_mod.DB,
        fence: db_mod.DB.StatementReadFence,
        cancellation: @FieldType(db_mod.types.ScanOptions, "cancellation"),
        deadline_ns: ?u64,

        pub fn validate(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.cancellation) |token| try token.check();
            if (self.deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
        }
        pub fn nativeSequence(ptr: *anyopaque) !u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validate(ptr);
            return self.db.statementFenceSequence(&self.fence);
        }
        pub fn release(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.fence.release();
            self.alloc.destroy(self);
        }
        pub fn open(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: db_mod.types.ScanOptions) !View {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validate(ptr);
            const view = try StorageRelationalRead.openAny(self.db, alloc, from, to, opts);
            errdefer view.deinit();
            try validate(ptr);
            return view;
        }

        pub fn captureSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator) !Snapshot {
            return captureSnapshotWithIndexes(ptr, alloc, .{});
        }
        pub fn captureSnapshotWithIndexes(ptr: *anyopaque, alloc: std.mem.Allocator, indexes: db_mod.types.StatementIndexes) !Snapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validate(ptr);
            const pinned = try alloc.create(Pinned);
            errdefer alloc.destroy(pinned);
            var read = try self.db.captureRelationalStatementSnapshotWithIndexes(indexes);
            errdefer read.deinit();
            pinned.* = .{ .alloc = alloc, .db = self.db, .read = read };
            try validate(ptr);
            return .{ .ptr = pinned, .vtable = &.{ .open = Pinned.open, .graph_page = Pinned.graphPage, .release = Pinned.release } };
        }
        pub fn rejectScan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: db_mod.types.ScanOptions) !View {
            return error.UnsupportedQueryRequest;
        }
        pub fn captureRanked(ptr: *anyopaque, alloc: std.mem.Allocator, input: antfly.capi_dependencies.statement_read_fence.RankedInput) !antfly.capi_dependencies.statement_read_fence.RankedRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validate(ptr);
            const read = try self.db.captureRankedReadAtFence(alloc, &self.fence, input);
            errdefer read.deinit();
            try validate(ptr);
            return read;
        }
        pub fn captureGraph(ptr: *anyopaque, alloc: std.mem.Allocator, input: antfly.capi_dependencies.statement_read_fence.GraphInput) !antfly.capi_dependencies.statement_read_fence.GraphRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try validate(ptr);
            const read = try db_mod.DB.CypherStatementSnapshot.create(alloc, self.db, &self.fence, input, self.cancellation orelse .none);
            errdefer read.deinit();
            try validate(ptr);
            return read;
        }
    };

    pub fn tryFence(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, opts: db_mod.types.ScanOptions) !?Fence {
        const handle = asHandle(ptr) orelse return error.InvalidArgument;
        _ = storageOwnerTableName(handle, .fromSlice(table)) orelse return error.InvalidArgument;
        if (opts.cancellation) |token| try token.check();
        var fence = (try if (opts.ranked_fence_only) handle.db.tryRankedStatementReadFence() else handle.db.tryStatementReadFence()) orelse return null;
        errdefer fence.release();
        const capture = try alloc.create(Capture);
        errdefer alloc.destroy(capture);
        capture.* = .{ .alloc = alloc, .db = &handle.db, .fence = fence, .cancellation = opts.cancellation, .deadline_ns = opts.execution_deadline_ns };
        try Capture.validate(capture);
        if (opts.ranked_fence_only) return .{ .ptr = capture, .vtable = &.{ .validate = Capture.validate, .native_sequence = Capture.nativeSequence, .open = Capture.rejectScan, .capture_ranked = Capture.captureRanked, .release = Capture.release } };
        return .{ .ptr = capture, .vtable = &.{ .validate = Capture.validate, .native_sequence = Capture.nativeSequence, .open = Capture.open, .capture_snapshot = Capture.captureSnapshot, .capture_snapshot_with_indexes = Capture.captureSnapshotWithIndexes, .capture_graph = Capture.captureGraph, .capture_ranked = Capture.captureRanked, .release = Capture.release } };
    }

    pub fn open(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, from: []const u8, to: []const u8, opts: db_mod.types.ScanOptions) !View {
        const handle = asHandle(ptr) orelse return error.InvalidArgument;
        _ = storageOwnerTableName(handle, .fromSlice(table)) orelse return error.InvalidArgument;
        try handle.prepareScanRequest(from, to, opts);
        return openAny(&handle.db, alloc, from, to, opts);
    }

    const FrozenRead = struct {
        alloc: std.mem.Allocator,
        // This owner borrows the serving store and owns the whole archive.
        // The archive session itself retains its immutable storage view.
        serving_snapshot: db_mod.DB.SnapshotRetention,
        archive: db_mod.DB,
        session: *db_mod.DB.RelationalReadSession,
        primary: ?antfly.capi_dependencies.storage_docstore.DocStore.Txn = null,
        serving_policy: @import("antfly_local_sources").storage_db_row_policy_gate.Gate.Lease,

        fn retainArchive(self: *@This(), serving: *db_mod.DB, archive: db_mod.DB) void {
            self.archive = archive;
            self.serving_snapshot = .capture(serving);
        }

        fn releaseArchive(self: *@This()) void {
            self.archive.close();
            self.serving_snapshot.deinit();
        }

        fn nextPage(raw: *anyopaque, alloc: std.mem.Allocator, limit: u32) !View.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var page = try self.session.nextViewPage(alloc, limit);
            errdefer page.deinit();
            const primary = if (self.primary) |*read| read else return page;
            const sources = @import("antfly_local_sources");
            const keys = sources.storage_db_relational_population_contract.frozen_key;
            const revisions = sources.storage_document_mutation_revision;
            const backing = page.arena.allocator();
            const rows = try backing.dupe(View.Row, page.rows);
            for (rows) |*row| {
                const birth = try keys.decode(row.id);
                if (birth.lineage != .surviving) {
                    row.stale_frozen_birth = true;
                    continue;
                }
                const document = try birth.logicalAlloc(backing);
                const physical = try sources.storage_internal_keys.relationalRowKeyAlloc(backing, document);
                const revision_key = revisions.keyForPhysical(physical) orelse return error.InvalidRelationalRowsRequest;
                // SQL population imports each distinct key into a new owner
                // once. The primary revision advances even on same-value
                // writes and survives deletion of the physical row.
                if (try revisions.load(primary, revision_key) != 1) {
                    row.stale_frozen_birth = true;
                    continue;
                }
                const value = primary.get(physical) catch |err| switch (err) {
                    error.NotFound => {
                        row.stale_frozen_birth = true;
                        continue;
                    },
                    else => return err,
                };
                var digest: [32]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(value, &digest, .{});
                row.expected_content_digest = digest;
                row.expected_mutation_revision = 1;
            }
            page.rows = rows;
            return page;
        }

        fn closeView(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.session.deinit();
            if (self.primary) |*read| read.abort();
            self.serving_policy.release();
            self.releaseArchive();
            self.alloc.destroy(self);
        }
    };

    pub fn openFrozen(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, binding: antfly.capi_dependencies.relational_read_provider.FrozenBinding, from: []const u8, to: []const u8, opts: db_mod.types.ScanOptions) !View {
        const handle = asHandle(ptr) orelse return error.InvalidArgument;
        _ = storageOwnerTableName(handle, .fromSlice(table)) orelse return error.InvalidArgument;
        if (opts.relational_query == null or opts.row_policy_principal_proof.len != 0)
            return error.SqlStatementSnapshotRequired;
        if (opts.include_range_proofs or opts.required_sql_indexes.len != 0 or opts.sql_document_preimage)
            return error.SqlStatementSnapshotRequired;
        try handle.prepareScanRequest(from, to, opts);
        // The historic archive cannot grant access that the current owner
        // has revoked. Retain current RAW-read admission through cursor close.
        var policy = try handle.db.local_execution.row_policy_gate.enterRawRead();
        errdefer policy.release();
        const owned = try alloc.create(FrozenRead);
        errdefer alloc.destroy(owned);
        owned.alloc = alloc;
        owned.serving_policy = policy;
        const archive = handle.db.openPublishedFrozenImage(binding, opts.cancellation orelse .none) catch |err| switch (err) {
            error.RelationPopulationChanged, error.IdentityNamespaceMismatch => return error.SqlRelationOwnerChanged,
            else => return err,
        };
        owned.retainArchive(&handle.db, archive);
        errdefer owned.releaseArchive();
        const key = @import("antfly_local_sources").storage_db_relational_population_contract.frozen_key;
        // All births of one logical key occupy a contiguous physical interval.
        // Apply SQL/routing inclusivity to the entire interval.
        const start = if (from.len == 0) "" else if (opts.inclusive_from) try key.lower(alloc, from) else try key.upper(alloc, from);
        defer if (start.len != 0) alloc.free(start);
        const end = if (to.len == 0) "" else if (opts.exclusive_to) try key.lower(alloc, to) else try key.upper(alloc, to);
        defer if (end.len != 0) alloc.free(end);
        owned.primary = if (opts.include_content_hashes) try handle.db.core.store.beginReadTxn() else null;
        errdefer if (owned.primary) |*read| read.abort();
        var bounded = opts;
        bounded.include_content_hashes = false;
        bounded.inclusive_from = true;
        bounded.exclusive_to = true;
        owned.session = try owned.archive.openRelationalReadSession(alloc, start, end, bounded);
        return .{ .ptr = owned, .vtable = &.{ .next = FrozenRead.nextPage, .close = FrozenRead.closeView } };
    }

    pub fn openAny(db: *db_mod.DB, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: db_mod.types.ScanOptions) !View {
        var schema = db.core.acquireSchemaView();
        defer if (schema) |*epoch| epoch.release();
        if (schema == null or schema.?.storageMode() == .document) {
            const session = try db.openDocumentReadSession(alloc, from, to, opts);
            return .{ .text_filter_digest = session.textFilterDigest(), .required_indexes_digest = session.requiredIndexesDigest(), .ptr = session, .vtable = &.{ .count_rows = countDocumentRows, .next = nextDocument, .close = closeDocument, .normalize = normalizeDocument, .range_proofs = documentRangeProofs } };
        }
        const session = try db.openRelationalReadSession(alloc, from, to, opts);
        return .{ .ptr = session, .vtable = &.{ .next = next, .close = close, .normalize = normalize, .range_proofs = rangeProofs } };
    }

    pub fn documentRangeProofs(ptr: *anyopaque, alloc: std.mem.Allocator) ![]antfly.capi_dependencies.storage_range_protection.Proof {
        const session: *db_mod.DB.DocumentReadSession = @ptrCast(@alignCast(ptr));
        return session.rangeProofs(alloc);
    }

    pub fn rangeProofs(ptr: *anyopaque, alloc: std.mem.Allocator) ![]antfly.capi_dependencies.storage_range_protection.Proof {
        const session: *db_mod.DB.RelationalReadSession = @ptrCast(@alignCast(ptr));
        return session.rangeProofs(alloc);
    }

    pub fn countDocumentRows(ptr: *anyopaque) !?u64 {
        const session: *db_mod.DB.DocumentReadSession = @ptrCast(@alignCast(ptr));
        return session.countRows();
    }

    pub fn nextDocument(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !View.Page {
        const session: *db_mod.DB.DocumentReadSession = @ptrCast(@alignCast(ptr));
        return session.next(alloc, limit);
    }

    pub fn closeDocument(ptr: *anyopaque) void {
        const session: *db_mod.DB.DocumentReadSession = @ptrCast(@alignCast(ptr));
        session.deinit();
    }

    pub fn normalizeDocument(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const db_mod.types.BatchWrite) ![]db_mod.types.BatchWrite {
        const session: *db_mod.DB.DocumentReadSession = @ptrCast(@alignCast(ptr));
        return session.normalizeRows(alloc, writes);
    }

    pub fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !View.Page {
        const session: *db_mod.DB.RelationalReadSession = @ptrCast(@alignCast(ptr));
        return session.nextViewPage(alloc, limit);
    }

    pub fn close(ptr: *anyopaque) void {
        const session: *db_mod.DB.RelationalReadSession = @ptrCast(@alignCast(ptr));
        session.deinit();
    }

    pub fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const db_mod.types.BatchWrite) ![]db_mod.types.BatchWrite {
        const session: *db_mod.DB.RelationalReadSession = @ptrCast(@alignCast(ptr));
        return session.normalizeRows(alloc, writes);
    }
};

pub fn storageOwnerScanStream(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    sink: *const kernel_owner_abi.ScanSink,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);

    var parsed = record_reader.parseFromSlice(
        table_reads_api.StorageKernelScanWireRequest,
        handle.alloc,
        request.request_json.slice(),
        .{ .parse_numbers = false },
    ) catch return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    defer parsed.deinit();
    var opts = parsed.value.options();
    opts.execution_deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else null;
    opts.cancellation = ownerQueryCancellation(request);
    if (opts.cancellation.?.isCancelled()) return storageOwnerQueryFailure(error.Canceled, .scan_stream, out_failure);
    if (opts.execution_deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return storageOwnerQueryFailure(error.DeadlineExceeded, .scan_stream, out_failure);
    handle.prepareScanRequest(parsed.value.from_key, parsed.value.to_key, opts) catch |err| return storageOwnerQueryFailure(err, .scan_stream, out_failure);
    if (opts.isRelational()) {
        // Readiness, schema and every typed row must validate before HTTP 200.
        // This is a single bounded owner snapshot, not independently paged reads.
        var result = handle.db.scan(handle.alloc, parsed.value.from_key, parsed.value.to_key, opts) catch |err| return storageOwnerQueryFailure(err, .scan_stream, out_failure);
        defer result.deinit(handle.alloc);
        const ndjson = table_reads_api.encodeStorageKernelScanNdjson(handle.alloc, result, opts.include_documents) catch |err| return storageOwnerQueryFailure(err, .encode_internal_response, out_failure);
        defer handle.alloc.free(ndjson);
        if (opts.cancellation.?.isCancelled()) return storageOwnerQueryFailure(error.Canceled, .scan_stream, out_failure);
        if (opts.execution_deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return storageOwnerQueryFailure(error.DeadlineExceeded, .scan_stream, out_failure);
        if (sink.start(sink.context) == 0 or sink.write(sink.context, .fromSlice(ndjson)) == 0) return storageOwnerQueryFailure(error.Canceled, .scan_stream, out_failure);
        return .ok;
    }
    const Visitor = struct {
        alloc: std.mem.Allocator,
        sink: *const kernel_owner_abi.ScanSink,
        line: std.ArrayListUnmanaged(u8) = .empty,
        pub fn visit(raw: ?*anyopaque, entry: db_mod.types.ScanVisitEntry) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.line.clearRetainingCapacity();
            if (entry.relational_schema_version) |version| {
                try antfly.local_query_contract.appendRelationalScanLine(self.alloc, &self.line, entry, version);
            } else try antfly.local_query_contract.appendScanLine(self.alloc, &self.line, entry.id, entry.document_json, entry.content_hash);
            if (self.sink.write(self.sink.context, .fromSlice(self.line.items)) == 0) return error.Canceled;
        }
    };
    var visitor = Visitor{ .alloc = handle.alloc, .sink = sink };
    defer visitor.line.deinit(handle.alloc);
    if (sink.start(sink.context) == 0) return storageOwnerQueryFailure(error.Canceled, .scan_stream, out_failure);
    handle.db.scanVisit(handle.alloc, parsed.value.from_key, parsed.value.to_key, opts, .{
        .context = &visitor,
        .visit = Visitor.visit,
    }) catch |err| return storageOwnerQueryFailure(err, .scan_stream, out_failure);
    return .ok;
}

pub fn storageOwnerScanNdjson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    _ = storageOwnerTableName(handle, request.table_name) orelse return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);

    var parsed = record_reader.parseFromSlice(
        table_reads_api.StorageKernelScanWireRequest,
        handle.alloc,
        request.request_json.slice(),
        .{ .parse_numbers = false },
    ) catch |err| return storageOwnerQueryFailure(err, .validate_request, out_failure);
    defer parsed.deinit();
    var opts = parsed.value.options();
    opts.execution_deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else null;
    opts.cancellation = ownerQueryCancellation(request);
    if (opts.cancellation.?.isCancelled()) return storageOwnerQueryFailure(error.Canceled, .scan_stream, out_failure);
    if (opts.execution_deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return storageOwnerQueryFailure(error.DeadlineExceeded, .scan_stream, out_failure);
    handle.prepareScanRequest(parsed.value.from_key, parsed.value.to_key, opts) catch |err| return storageOwnerQueryFailure(err, .scan_stream, out_failure);
    var result = handle.db.scan(handle.alloc, parsed.value.from_key, parsed.value.to_key, opts) catch |err| return storageOwnerQueryFailure(err, .scan_stream, out_failure);
    defer result.deinit(handle.alloc);
    const ndjson = table_reads_api.encodeStorageKernelScanNdjson(owner_buffer_allocator, result, opts.include_documents) catch |err| return storageOwnerQueryFailure(err, .encode_internal_response, out_failure);
    out_response.* = .{
        .ptr = ndjson.ptr,
        .len = @intCast(ndjson.len),
    };
    return .ok;
}

pub fn storageOwnerSqlMaintenanceJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    _ = storageOwnerOperationTableName(handle, request) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const response = handle.db.sqlMaintenanceJson(handle.alloc, request.request_json.slice()) catch |err|
        return storageOwnerQueryFailure(err, .sql_maintenance, out_failure);
    defer handle.alloc.free(response);
    const owned = dupBytes(response) catch return storageOwnerQueryFailure(error.OutOfMemory, .encode_internal_response, out_failure);
    out_response.* = .{ .ptr = owned.ptr, .len = @intCast(owned.len) };
    return .ok;
}

pub fn storageOwnerGraphMetricMaintenanceJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    _ = storageOwnerOperationTableName(handle, request) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const response = local_write.runGraphMetricMaintenanceOrActionJsonAlloc(handle.alloc, &handle.db, request.request_json.slice()) catch |err|
        return storageOwnerQueryFailure(err, .graph_metric_maintenance, out_failure);
    defer handle.alloc.free(response);
    const owned = dupBytes(response) catch return storageOwnerQueryFailure(error.OutOfMemory, .encode_internal_response, out_failure);
    out_response.* = .{ .ptr = owned.ptr, .len = @intCast(owned.len) };
    return .ok;
}

pub fn storageOwnerResolverOperationJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    _ = storageOwnerOperationTableName(handle, request) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const response = handle.db.resolverReviewsJsonAlloc(handle.alloc, request.request_json.slice()) catch |err|
        return storageOwnerQueryFailure(err, .graph_metric_maintenance, out_failure);
    defer handle.alloc.free(response);
    const owned = dupBytes(response) catch return storageOwnerQueryFailure(error.OutOfMemory, .encode_internal_response, out_failure);
    out_response.* = .{ .ptr = owned.ptr, .len = @intCast(owned.len) };
    return .ok;
}

pub fn storageOwnerPreflightJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerOperationTableName(handle, request) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    return executeStorageOwnerCompiledQueryOperation(
        handle,
        table_name,
        request.request_json.slice(),
        .preflight,
        .preflight,
        out_response,
        out_failure,
    );
}

pub fn storageOwnerTextStatsJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerOperationTableName(handle, request) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    return executeStorageOwnerCompiledQueryOperation(
        handle,
        table_name,
        request.request_json.slice(),
        .text_stats,
        .text_stats,
        out_response,
        out_failure,
    );
}

pub fn storageOwnerAlgebraicPartialsJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerOperationTableName(handle, request) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    return executeStorageOwnerCompiledQueryOperation(
        handle,
        table_name,
        request.request_json.slice(),
        .algebraic_partials,
        .algebraic_partials,
        out_response,
        out_failure,
    );
}

pub fn executeStorageOwnerCompiledQueryOperation(
    handle: *Handle,
    table_name: []const u8,
    request_json: []const u8,
    kind: kernel_owner_abi.LocalQueryKind,
    outer_operation: kernel_owner_abi.LocalQueryOperation,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) kernel_owner_abi.Status {
    const response = local_query_client.executeControlledJsonAlloc(
        std.heap.c_allocator,
        kind,
        &handle.db,
        table_name,
        request_json,
        null,
        null,
        null,
        out_failure,
    ) catch |err| {
        if (out_failure.status != .ok) return out_failure.status;
        return storageOwnerQueryFailure(err, outer_operation, out_failure);
    };
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub fn storageAggregateJson(
    request: *const kernel_owner_abi.AggregationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .parse_aggregation, out_failure);

    var arena_impl = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var wire = record_reader.parseFromSliceLeaky(
        aggregations_contract.ComputeContextWire,
        arena,
        request.context_json.slice(),
        .{},
    ) catch |err| return storageOwnerQueryFailure(err, .parse_aggregation, out_failure);

    const requests = query_api.parseAggregationRequestsJson(
        std.heap.c_allocator,
        request.aggregations_json.slice(),
    ) catch |err| return storageOwnerQueryFailure(err, .parse_aggregation, out_failure);
    defer query_api.freeAggregationRequests(std.heap.c_allocator, requests);

    if (request.hit_count > std.math.maxInt(usize))
        return storageOwnerQueryFailure(error.InvalidArgument, .parse_aggregation, out_failure);
    const hit_count: usize = @intCast(request.hit_count);
    const borrowed_hits = if (hit_count == 0)
        @as([]const kernel_owner_abi.AggregationHit, &.{})
    else if (request.hits) |ptr|
        ptr[0..hit_count]
    else
        return storageOwnerQueryFailure(error.InvalidArgument, .parse_aggregation, out_failure);
    const hits = arena.alloc(db_mod.types.SearchHit, hit_count) catch |err|
        return storageOwnerQueryFailure(err, .execute_aggregation, out_failure);
    for (borrowed_hits, 0..) |hit, i| hits[i] = .{
        .id = @constCast(""),
        .stored_data = if (hit.stored_data.len == 0) null else @constCast(hit.stored_data.slice()),
    };
    const result: db_mod.types.SearchResult = .{
        .alloc = arena,
        .hits = hits,
        .total_hits = request.total_hits,
    };
    const aggregation_results = aggregations_mod.computeSearchAggregations(
        std.heap.c_allocator,
        requests,
        result,
        .{
            .control = .{
                .deadline_ns = if (request.has_execution_deadline != 0) request.execution_deadline_ns else null,
                .cancellation = if (request.cancellation_fn != null) .{
                    .ptr = request,
                    .is_cancelled_fn = struct {
                        fn cancelled(ptr: *const anyopaque) bool {
                            const call: *const kernel_owner_abi.AggregationRequest = @ptrCast(@alignCast(ptr));
                            return call.cancellation_fn.?(call.cancellation_ctx) != 0;
                        }
                    }.cancelled,
                } else null,
            },
            .text_analysis = if (wire.text_analysis) |*value| value else null,
            .distributed_text_stats = wire.distributed_text_stats,
            .statement_background = wire.statement_background,
            .distributed_background_text_stats = wire.distributed_background_text_stats,
        },
    ) catch |err| return storageOwnerQueryFailure(err, .execute_aggregation, out_failure);
    defer aggregations_mod.deinitResults(std.heap.c_allocator, aggregation_results);

    const response = std.json.Stringify.valueAlloc(
        std.heap.c_allocator,
        aggregation_results,
        .{},
    ) catch |err| return storageOwnerQueryFailure(err, .encode_aggregation, out_failure);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub fn storageOwnerGraphExpandJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerTableName(handle, request.table_name) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    return executeStorageOwnerCompiledGraph(
        handle,
        table_name,
        request,
        .graph_expand,
        .encode_graph_expand,
        out_response,
        out_failure,
    );
}

pub fn storageOwnerGraphHydrateJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerTableName(handle, request.table_name) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    return executeStorageOwnerCompiledGraph(
        handle,
        table_name,
        request,
        .graph_hydrate,
        .encode_graph_hydrate,
        out_response,
        out_failure,
    );
}

pub fn storageOwnerGraphEdgesJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    out_failure.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version)
        return storageOwnerQueryFailure(error.InvalidAbiVersion, .validate_request, out_failure);
    const handle = asHandle(owner) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    const table_name = storageOwnerTableName(handle, request.table_name) orelse
        return storageOwnerQueryFailure(error.InvalidArgument, .validate_request, out_failure);
    return executeStorageOwnerCompiledGraph(
        handle,
        table_name,
        request,
        .graph_edges,
        .encode_graph_edges,
        out_response,
        out_failure,
    );
}

pub fn executeStorageOwnerCompiledGraph(
    handle: *Handle,
    table_name: []const u8,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    kind: kernel_owner_abi.LocalQueryKind,
    outer_operation: kernel_owner_abi.LocalQueryOperation,
    out_response: *kernel_owner_abi.OwnedBytes,
    out_failure: *kernel_owner_abi.FailureIdentity,
) kernel_owner_abi.Status {
    const response = local_query_client.executeControlledJsonAlloc(
        std.heap.c_allocator,
        kind,
        &handle.db,
        table_name,
        request.request_json.slice(),
        if (request.has_execution_deadline != 0) request.execution_deadline_ns else null,
        request.cancellation_ctx,
        request.cancellation_fn,
        out_failure,
    ) catch |err| {
        // A valid nested provider failure retains its local-query origin and
        // operation. Only consumer-side allocation/protocol work receives a
        // new storage-owner identity.
        if (out_failure.status != .ok) return out_failure.status;
        return storageOwnerQueryFailure(err, outer_operation, out_failure);
    };
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub fn storageOwnerDocumentArtifactManifestJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerOperationTableName(handle, request) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(
        table_reads_api.StorageKernelDocumentArtifactManifestWireRequest,
        handle.alloc,
        request.request_json.slice(),
        .{},
    ) catch return .invalid_argument;
    defer parsed.deinit();
    var manifest = (handle.db.getDocumentArtifactManifest(
        handle.alloc,
        parsed.value.doc_key,
        parsed.value.artifact_name,
    ) catch |err| return storageOwnerStatusFromError(err)) orelse return .not_found;
    defer manifest.deinit(handle.alloc);
    const response = table_reads_api.encodeStorageKernelDocumentArtifactManifestResponse(
        owner_buffer_allocator,
        manifest,
    ) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub fn storageOwnerDocumentArtifactManifestsJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerOperationTableName(handle, request) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(
        table_reads_api.StorageKernelDocumentArtifactManifestsWireRequest,
        handle.alloc,
        request.request_json.slice(),
        .{},
    ) catch return .invalid_argument;
    defer parsed.deinit();
    var manifests = handle.db.listDocumentArtifactManifests(
        handle.alloc,
        parsed.value.doc_key,
    ) catch |err| return storageOwnerStatusFromError(err);
    defer manifests.deinit(handle.alloc);
    const response = table_reads_api.encodeStorageKernelDocumentArtifactManifestsResponse(
        owner_buffer_allocator,
        manifests,
    ) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub const StorageOwnerArtifactCancellation = struct {
    request: *const kernel_owner_abi.ArtifactOperationRequest,

    pub fn requested(ptr: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const callback = self.request.cancellation_fn orelse return false;
        return callback(self.request.cancellation_ctx) != 0;
    }
};

pub fn storageOwnerArtifactJsonResponse(
    out_response: *kernel_owner_abi.OwnedBytes,
    value: anytype,
) kernel_owner_abi.Status {
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, value, .{
        .emit_null_optional_fields = false,
    }) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub fn storageOwnerVectorMigrationJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    var parsed = record_reader.parseFromSlice(antfly.vector_migration.Command, handle.alloc, request.request_json.slice(), .{}) catch return .invalid_argument;
    defer parsed.deinit();
    // Offline publication owns a separate exclusive root transition; it may
    // never run against a serving compiled owner through this online endpoint.
    if (parsed.value.request.mode != .online) return .invalid_argument;
    const result = handle.db.vectorMigrationCommand(owner_buffer_allocator, parsed.value) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = result.ptr, .len = @intCast(result.len) };
    return .ok;
}

pub fn storageOwnerArtifactOperationJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ArtifactOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const operation: kernel_owner_abi.ArtifactOperation = switch (request.operation) {
        0...@backingInt(kernel_owner_abi.ArtifactOperation.apply_child_range_batch) => @fromBackingInt(request.operation),
        else => return .invalid_argument,
    };
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;

    switch (operation) {
        .corrupt_embedding => {
            var parsed = record_reader.parseFromSlice(
                local_write.StorageKernelEmbeddingCorruptionRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            const handled = local_write.corruptEmbeddingArtifactInDb(
                handle.alloc,
                &handle.db,
                parsed.value.doc_key,
                parsed.value.index_name,
            ) catch |err| return storageOwnerStatusFromError(err);
            if (!handled) return .not_found;
            return storageOwnerArtifactJsonResponse(out_response, .{ .handled = true });
        },
        .reprocess_document => {
            var parsed = record_reader.parseFromSlice(
                local_write.StorageKernelArtifactDocumentRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            // Distinguish a replaced owner from a missing document. The
            // former invalidates the whole page, including subsequent keys.
            db_mod.types.requireArtifactTableOwner(parsed.value.owner_table_id, handle.db.core.identity_namespace.table_id) catch return .identity_namespace_mismatch;
            if (parsed.value.observe_extraction) |digest| {
                if (parsed.value.selective()) return .invalid_argument;
                const sequence = handle.db.observeExtractionReplay(handle.alloc, parsed.value.doc_key, parsed.value.artifact_name, digest) catch |err| return storageOwnerStatusFromError(err);
                return storageOwnerArtifactJsonResponse(out_response, .{ .handled = sequence != null, .accepted_sequence = sequence });
            }
            if (handle.db.submitExtractionReplay(handle.alloc, &parsed.value) catch |err| switch (err) {
                error.ArtifactReplayAlreadyComplete => return storageOwnerArtifactJsonResponse(out_response, .{ .handled = false }),
                error.ArtifactReplayNotSubmitted => return storageOwnerArtifactJsonResponse(out_response, .{ .handled = false, .retry_admission = true }),
                else => return storageOwnerStatusFromError(err),
            }) |digest| {
                return storageOwnerArtifactJsonResponse(out_response, .{ .handled = false, .observe_extraction = digest });
            }
            // A selective replay must never fall back to unconditional work
            // if the producer changed while the page was being dispatched.
            if (parsed.value.selective()) return .invalid_argument;
            var deferred: db_mod.DB.DeferredReplays = .{};
            defer deferred.deinit(handle.alloc);
            const accepted = handle.db.submitArtifactReprocess(
                handle.alloc,
                parsed.value.doc_key,
                parsed.value.artifact_name,
                &deferred,
            ) catch |err| switch (err) {
                error.ArtifactPublicationPending => return storageOwnerArtifactJsonResponse(out_response, .{ .handled = false, .retry_admission = true }),
                else => return storageOwnerStatusFromError(err),
            };
            if (deferred.probe) |probe|
                return storageOwnerArtifactJsonResponse(out_response, .{ .handled = false, .observe_invocation = probe });
            return storageOwnerArtifactJsonResponse(out_response, accepted);
        },
        .reprocess_document_range => {
            var parsed = record_reader.parseFromSlice(
                local_write.StorageKernelArtifactRangeRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            if (parsed.value.observe_invocation) |probe| {
                db_mod.types.requireArtifactTableOwner(parsed.value.request.owner_table_id, handle.db.core.identity_namespace.table_id) catch return .identity_namespace_mismatch;
                const index = handle.db.observeModelReplay(probe) catch |err| return storageOwnerStatusFromError(err);
                return storageOwnerArtifactJsonResponse(out_response, .{ .sequence = index });
            }
            var deferred: db_mod.DB.DeferredReplays = .{};
            defer deferred.deinit(handle.alloc);
            var result = handle.db.reprocessArtifactPage(
                handle.alloc,
                parsed.value.artifact_name,
                parsed.value.request,
                &deferred,
            ) catch |err| switch (err) {
                error.ArtifactPublicationPending => return storageOwnerArtifactJsonResponse(out_response, .{ .retry_admission = true }),
                else => return storageOwnerStatusFromError(err),
            };
            defer result.deinit(handle.alloc);
            if (deferred.probe) |probe|
                return storageOwnerArtifactJsonResponse(out_response, .{ .observe_invocation = probe, .page = result });
            if (deferred.model_targets.items.len != 0)
                return storageOwnerArtifactJsonResponse(out_response, .{ .extraction_keys = deferred.keys.items, .model_targets = deferred.model_targets.items, .page = result });
            if (deferred.keys.items.len != 0)
                return storageOwnerArtifactJsonResponse(out_response, .{ .extraction_keys = deferred.keys.items, .page = result });
            return storageOwnerArtifactJsonResponse(out_response, result);
        },
        .list_repair_issues => {
            var parsed = record_reader.parseFromSlice(
                db_mod.types.ArtifactRepairListRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            var result = handle.db.listArtifactRepairIssuesPage(
                handle.alloc,
                parsed.value,
            ) catch |err| return storageOwnerStatusFromError(err);
            defer result.deinit(handle.alloc);
            return storageOwnerArtifactJsonResponse(out_response, result);
        },
        .repair_issues => {
            var parsed = record_reader.parseFromSlice(
                db_mod.types.ArtifactRepairRunRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            var cancellation = StorageOwnerArtifactCancellation{ .request = request };
            var result = handle.db.repairArtifactIssuesWithRequestOptions(
                handle.alloc,
                parsed.value,
                .{
                    .cancel_check = if (request.cancellation_fn != null) .{
                        .ptr = &cancellation,
                        .is_requested = StorageOwnerArtifactCancellation.requested,
                    } else null,
                    .defer_durable_index_repair_execution = request.defer_durable_index_repair_execution != 0,
                },
            ) catch |err| return storageOwnerStatusFromError(err);
            defer result.deinit(handle.alloc);
            return storageOwnerArtifactJsonResponse(out_response, result);
        },
        .update_child_range_placement => {
            var parsed = record_reader.parseFromSlice(
                local_write.StorageKernelArtifactPlacementRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            const handled = handle.db.updateDocumentArtifactChildRangePlacement(
                handle.alloc,
                parsed.value.doc_key,
                parsed.value.artifact_name,
                parsed.value.update,
            ) catch |err| return storageOwnerStatusFromError(err);
            return storageOwnerArtifactJsonResponse(out_response, .{ .handled = handled });
        },
        .apply_child_range_batch => {
            var parsed = record_reader.parseFromSlice(
                local_write.StorageKernelArtifactChildRangeBatchRequest,
                handle.alloc,
                request.request_json.slice(),
                .{},
            ) catch return .invalid_argument;
            defer parsed.deinit();
            const sequence = handle.db.applyDocumentArtifactChildRangeBatch(parsed.value.batch) catch |err|
                return storageOwnerStatusFromError(err);
            return storageOwnerArtifactJsonResponse(out_response, .{ .sequence = sequence });
        },
    }
}

pub fn storageOwnerRuntimeStatusJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerOperationTableName(handle, request) orelse return .invalid_argument;

    const observation = (handle.db.runtimeStatusObservationConsistentIfAvailable(handle.alloc) catch |err|
        return storageOwnerStatusFromError(err)) orelse return .busy;
    var observation_owned = true;
    defer if (observation_owned) db_mod.types.freeDBStats(handle.alloc, observation.stats);

    var status = runtime_status.LocalTableRuntimeStatus{
        .group_id = handle.storage_owner_group_id,
        .source_vectors = handle.db.sourceVectorStats() catch |err| return storageOwnerStatusFromError(err),
        .created_at_millis = (server_group_metadata.getGroupCreatedAtMillis(
            &handle.db,
            handle.alloc,
            handle.storage_owner_group_id,
        ) catch null) orelse 0,
        // Runtime status is a periodic observation, not a foreground
        // consistency barrier. Never retain the shared owner lease while
        // waiting for an apply writer: structural reconciliation may need its
        // exclusive lease to advance the exact work holding that writer.
        .stats = observation.stats,
        .replication_outbox_pending = observation.replication_outbox_pending,
        .lsm_storage_stats = handle.db.trySnapshotLsmStatus(),
    };
    observation_owned = false;
    defer status.deinit(handle.alloc);
    status.replaceMetadata(.{
        .updated_at_ns = antfly.platform_time.monotonicNs(),
        .source = .live_writer_publish,
        .freshness = .fresh,
        .lsm_root_generation = handle.storage_owner_root_generation,
        .target_observation_revision = runtime_status.observedSourceTargetSequence(status.stats),
        .target_observation_complete = true,
        .source_authority = observation.source_authority,
    });
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, status, .{
        .emit_null_optional_fields = false,
    }) catch |err| return storageOwnerStatusFromError(err);
    out_response.* = .{
        .ptr = response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

pub const StorageOwnerObservationCancellation = struct {
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,

    pub fn requested(ptr: *const anyopaque) bool {
        const self: *const StorageOwnerObservationCancellation = @ptrCast(@alignCast(ptr));
        const callback = self.request.cancellation_fn orelse return false;
        return callback(self.request.cancellation_ctx) != 0;
    }
};

pub fn storageOwnerObservedDynamicFieldCapabilitySetsJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.ControlledJsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;

    var parsed = record_reader.parseFromSlice(
        table_reads_api.StorageKernelDynamicFieldObservationWireRequest,
        handle.alloc,
        request.request_json.slice(),
        .{},
    ) catch return .invalid_argument;
    defer parsed.deinit();
    var cancellation = StorageOwnerObservationCancellation{ .request = request };
    const observation: table_reads_api.DynamicFieldObservationQuery = .{
        .index_name = parsed.value.index_name,
        .fields = parsed.value.fields,
        .coverage_read_mode = parsed.value.coverage_read_mode,
        .execution_deadline_ns = if (request.has_execution_deadline != 0)
            request.execution_deadline_ns
        else
            null,
        .cancellation = if (request.cancellation_fn != null) .{
            .ptr = &cancellation,
            .is_cancelled_fn = StorageOwnerObservationCancellation.requested,
        } else null,
    };
    const sets = handle.db.observedDynamicFieldCapabilitySetsAlloc(handle.alloc, observation) catch |err|
        return storageOwnerStatusFromError(err);
    defer table_reads_api.freeObservedDynamicFieldCapabilitySets(handle.alloc, sets);
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, sets, .{}) catch |err|
        return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = @intCast(response.len) };
    return .ok;
}

pub fn storageOwnerRestoreStateJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.JsonOperationRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerOperationTableName(handle, request) orelse return .invalid_argument;
    const path = handle.storage_owner_path orelse return .invalid_argument;
    var state = (db_mod.DB.readRestoreStateForPath(handle.alloc, path) catch |err|
        return storageOwnerStatusFromError(err)) orelse return .not_found;
    defer state.deinit(handle.alloc);
    const wire = antfly.restore_state_contract.State{
        .backup_id = state.backup_id,
        .location = state.location,
        .artifact_sha256 = state.artifact_sha256,
        .native_manifest_size_bytes = state.native_manifest_size_bytes,
        .native_manifest_sha256 = state.native_manifest_sha256,
        .snapshot_path = state.snapshot_path,
        .group_id = state.group_id,
        .phase = state.phase,
        .primary_restored = state.primary_restored,
        .runtime_repair_complete = state.runtime_repair_complete,
        .last_error = state.last_error,
    };
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, wire, .{}) catch |err|
        return storageOwnerStatusFromError(err);
    out_response.* = .{ .ptr = response.ptr, .len = response.len };
    return .ok;
}

pub fn storageOwnerTextMemoryJson(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.TableRequest,
    out_response: *kernel_owner_abi.OwnedBytes,
) callconv(.c) kernel_owner_abi.Status {
    out_response.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const stats = handle.db.trySnapshotTextMemoryAttributionStats() orelse return .busy;
    const response = std.json.Stringify.valueAlloc(owner_buffer_allocator, stats, .{}) catch |err|
        return storageOwnerStatusFromError(err);
    out_response.* = .{
        .ptr = response.ptr,
        .len = @intCast(response.len),
    };
    return .ok;
}

pub fn storageOwnerMaintenance(
    owner: ?*anyopaque,
    request: *const kernel_owner_abi.MaintenanceRequest,
    out_result: *kernel_owner_abi.MaintenanceResult,
) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const action = std.enums.fromInt(kernel_owner_abi.MaintenanceAction, request.action) orelse
        return .invalid_argument;

    switch (action) {
        .inspect, .inspect_best_effort => {},
        .lsm_step => {
            out_result.progressed = @intFromBool(handle.db.runScheduledLsmMaintenanceStep(false) catch |err|
                return storageOwnerStatusFromError(err));
        },
        .lsm_step_best_effort => {
            out_result.progressed = @intFromBool(handle.db.runLsmMaintenanceStepBestEffort() catch |err|
                return storageOwnerStatusFromError(err));
        },
        .dense_posting_idle => {
            if (handle.db.hasActiveDenseBulkWork()) {
                out_result.deferred = 1;
                return .ok;
            }
            const started = antfly.platform_time.monotonicNs();
            var pass: usize = 0;
            out_result.deferred = 1;
            while (pass < 64 and antfly.platform_time.monotonicNs() -| started < 50 * std.time.ns_per_ms) : (pass += 1) {
                const page = handle.db.refreshDensePostingPayloadPageBestEffort() catch |err|
                    return storageOwnerStatusFromError(err);
                out_result.dense_steps += page.repaired;
                out_result.dense_scanned += page.scanned;
                out_result.deferred = @intFromBool(page.pending);
                if (!page.pending or page.scanned == 0 or page.yield_after_page) break;
            }
            out_result.progressed = @intFromBool(out_result.dense_steps != 0 or out_result.dense_scanned != 0);
        },
        .publish_dense_checkpoints => {
            const result = handle.db.publishCompletedDensePostingCheckpoints() catch |err|
                return storageOwnerStatusFromError(err);
            out_result.published = result.published;
            out_result.busy = @intFromBool(result.busy);
            out_result.deferred = @intFromBool(result.deferred);
            out_result.progressed = @intFromBool(result.published != 0);
        },
        .vector_block_idle => {
            if (handle.db.hasActiveDenseBulkWork()) return .ok;
            if (handle.db.finalizeDenseProjectionLifecycleForIdle() catch |err| return storageOwnerStatusFromError(err)) {
                out_result.dense_steps = 1;
            } else {
                const published = handle.db.runVectorBlockMaintenanceForIdle() catch |err| return storageOwnerStatusFromError(err);
                out_result.dense_steps = published;
                if (published != 0 and (handle.db.finalizeDenseProjectionLifecycleForIdle() catch |err| return storageOwnerStatusFromError(err)))
                    out_result.dense_steps += 1;
            }
            out_result.progressed = @intFromBool(out_result.dense_steps != 0);
        },
        .capture_ha_seed_snapshot => {
            const token = request.snapshot_token.slice();
            const destination = request.destination_root.slice();
            if (!antfly.hot_standby_validation.isIdentifier(token) or !std.fs.path.isAbsolute(destination)) return .invalid_argument;
            antfly.hot_standby_seed_snapshot.capture(handle.alloc, &handle.db, handle.db.core.path, token, destination) catch |err| {
                std.log.warn("storage owner HA seed capture failed err={s}", .{@errorName(err)});
                return storageOwnerStatusFromError(err);
            };
        },
        .prepare_ha_seed_snapshot => {
            if (request.deadline_ns == 0) return .invalid_argument;
            handle.db.drainSnapshotMaintenance(request.deadline_ns) catch |err| {
                std.log.warn("storage owner HA seed preparation failed err={s}", .{@errorName(err)});
                return storageOwnerStatusFromError(err);
            };
        },
    }

    out_result.maintenance_score = switch (action) {
        .inspect, .lsm_step, .prepare_ha_seed_snapshot, .capture_ha_seed_snapshot => @max(
            handle.db.lsmMaintenanceScore(),
            handle.db.lsmMaintenanceDebtHint(),
        ),
        .inspect_best_effort, .lsm_step_best_effort, .dense_posting_idle, .publish_dense_checkpoints, .vector_block_idle => handle.db.lsmMaintenanceDebtHint(),
    };
    if (handle.db.nextLsmMaintenanceWakeDelayNsBestEffort()) |delay_ns| {
        out_result.has_next_wake_delay = 1;
        out_result.next_wake_delay_ns = delay_ns;
    }
    return .ok;
}

// OwnedBytes leaves the owner's lifetime. The host allocator may be a
// borrowed bridge and cannot be paired with freeRawBuffer's C free.
const owner_buffer_allocator = std.heap.c_allocator;

pub fn storageOwnerBufferDestroy(buffer: *kernel_owner_abi.OwnedBytes) callconv(.c) void {
    freeRawBuffer(buffer.ptr, @intCast(buffer.len));
    buffer.* = .{};
}

pub fn storageOwnerStatusFromError(err: anyerror) kernel_owner_abi.Status {
    const status = kernel_error_identity.statusFromError(err);
    if (status == .internal) {
        // This status-only boundary cannot carry undeclared error names.
        // Preserve the originating diagnostic before consumers see the
        // intentionally generic StorageKernelFailure control-flow status.
        std.log.warn("storage owner returned undeclared error err={s}", .{@errorName(err)});
    }
    return status;
}

pub fn searchStorageKernelQueryJson(
    handle: *Handle,
    table_name: []const u8,
    request: *const kernel_owner_abi.QueryOperationRequest,
    out_response: *kernel_owner_abi.QueryOwnedResponse,
    out_failure: *kernel_owner_abi.FailureIdentity,
) kernel_owner_abi.Status {
    out_failure.* = .{};
    const request_json: capi.Slice = .{ .ptr = request.control.request_json.ptr, .len = @intCast(request.control.request_json.len) };
    const controls: db_mod.types.SearchRequest = .{
        .execution_deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
        .cancellation = ownerQueryCancellation(&request.control),
    };
    table_reads_api.checkQueryDeadline(controls) catch |err|
        return localOwnerQueryFailure(err, .execute_internal_query, out_failure);
    if (comptime capi_build_options.linked_storage) {
        handle.prepareSearchRequest(controls) catch |err| {
            if (err == error.CatalogGenerationChanged) std.log.warn("local query preparation conflict", .{});
            return localOwnerQueryFailure(err, .execute_internal_query, out_failure);
        };
        const response = local_query_client.executeJsonAlloc(
            std.heap.c_allocator,
            &handle.db,
            table_name,
            request_json.bytes(),
            .internal,
            request.execution_options,
            controls.execution_deadline_ns,
            request.control.cancellation_ctx,
            request.control.cancellation_fn,
            out_failure,
        ) catch |err| {
            if (err == error.CatalogGenerationChanged) std.log.warn("local query provider conflict operation={d} provider_error={s}", .{ out_failure.operation, out_failure.boundedErrorName() });
            // A valid provider failure already carries the exact envelope.
            // Consumer-side allocation/protocol failures originate in this
            // outer operation and receive their own identity.
            if (out_failure.status != .ok) return out_failure.status;
            return localOwnerQueryFailure(err, .encode_internal_response, out_failure);
        };
        out_response.* = .{
            .buffer = .{ .ptr = response.json.ptr, .len = @intCast(response.json.len) },
            .identity_read_generation = response.identity_read_generation orelse 0,
            .has_identity_read_generation = @intFromBool(response.identity_read_generation != null),
        };
        return .ok;
    }

    // The distributed adapter sends the same resolved/internal query dialect
    // used by remote group routes. It must not be reparsed as a public request:
    // fields such as `_filter_query_json` are deliberately internal.
    var owned = query_api.parseQueryRequest(
        handle.alloc,
        null,
        table_name,
        request_json.bytes(),
    ) catch |err| return localOwnerQueryFailure(err, .parse_internal_request, out_failure);
    defer owned.deinit(handle.alloc);
    if (controls.execution_deadline_ns) |deadline| {
        owned.req.execution_deadline_ns = if (owned.req.execution_deadline_ns) |parsed| @min(parsed, deadline) else deadline;
    }
    owned.req.cancellation = controls.cancellation;
    antfly.local_query_controls.applyExecutionOptions(&owned.req, request.execution_options);

    stampSearchRequestIdentityGeneration(handle, &owned.req) catch |err|
        return localOwnerQueryFailure(err, .execute_internal_query, out_failure);
    handle.prepareSearchRequest(owned.req) catch |err|
        return localOwnerQueryFailure(err, .execute_internal_query, out_failure);

    var result = handle.db.search(handle.alloc, owned.req) catch |err|
        return localOwnerQueryFailure(err, .execute_internal_query, out_failure);
    defer result.deinit();
    table_reads_api.checkQueryDeadline(owned.req) catch |err|
        return localOwnerQueryFailure(err, .execute_internal_query, out_failure);

    var response = query_api.encodeQueryResponses(
        handle.alloc,
        table_name,
        owned.req,
        .{},
        result,
    ) catch |err| return localOwnerQueryFailure(err, .encode_internal_response, out_failure);
    defer response.deinit(handle.alloc);
    table_reads_api.checkQueryDeadline(owned.req) catch |err|
        return localOwnerQueryFailure(err, .execute_internal_query, out_failure);

    const buffer = dupBytes(response.json) catch |err|
        return localOwnerQueryFailure(err, .encode_internal_response, out_failure);
    out_response.* = .{
        .buffer = .{ .ptr = buffer.ptr, .len = @intCast(buffer.len) },
        .identity_read_generation = response.identity_read_generation orelse 0,
        .has_identity_read_generation = @intFromBool(response.identity_read_generation != null),
    };
    return .ok;
}

pub fn ownerQueryCancellation(request: *const kernel_owner_abi.ControlledJsonOperationRequest) db_mod.types.CancellationToken {
    return ownerCancellation(request);
}

fn ownerCancellation(request: anytype) db_mod.types.CancellationToken {
    const Request = @TypeOf(request);
    if (request.cancellation_fn == null) return .none;
    return .{ .ptr = request, .is_cancelled_fn = struct {
        pub fn requested(ptr: *const anyopaque) bool {
            const control: Request = @ptrCast(@alignCast(ptr));
            return control.cancellation_fn.?(control.cancellation_ctx) != 0;
        }
    }.requested };
}

fn localOwnerQueryFailure(
    err: anyerror,
    operation: kernel_owner_abi.LocalQueryOperation,
    out_failure: *kernel_owner_abi.FailureIdentity,
) kernel_owner_abi.Status {
    out_failure.* = kernel_error_identity.failureFromError(
        err,
        .storage_owner,
        kernel_owner_abi.query_abi_version,
        @backingInt(operation),
    );
    return out_failure.status;
}

pub fn storageOwnerQueryFailure(
    err: anyerror,
    operation: kernel_owner_abi.LocalQueryOperation,
    out_failure: *kernel_owner_abi.FailureIdentity,
) kernel_owner_abi.Status {
    out_failure.* = kernel_error_identity.failureFromError(
        err,
        .storage_owner,
        kernel_owner_abi.abi_version,
        @backingInt(operation),
    );
    return out_failure.status;
}

pub fn storageOwnerRestoreControlJson(owner_ptr: ?*anyopaque, request: *const kernel_owner_abi.RestoreOwnerControlRequest, out_result: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.control.version != kernel_owner_abi.query_abi_version) return .invalid_abi;
    antfly.capi_dependencies.api_restore_owner_contract.validateRequestSize(request.control.request_json.len) catch |err| return storageOwnerStatusFromError(err);
    if (request.source_byte_budget == 0 or request.source_byte_budget > 16 * 1024 * 1024) return .invalid_argument;
    const handle = asHandle(owner_ptr) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.control.table_name) orelse return .invalid_argument;
    const restore = antfly.capi_dependencies.storage_restore_owner;
    var input = record_reader.parseFromSlice(restore.Request, handle.alloc, request.control.request_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| return storageOwnerStatusFromError(err);
    defer input.deinit();
    input.value.validate(handle.storage_owner_group_id) catch |err| return storageOwnerStatusFromError(err);
    const runtime = handle.db.backend_runtime;
    const io = runtime.filesystemIo() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable);
    const cache_path = restore.sourceCachePath(handle.alloc, &handle.db, input.value.scope) catch |err| return storageOwnerStatusFromError(err);
    defer handle.alloc.free(cache_path);
    const Capture = struct {
        alloc: Allocator,
        scope: [32]u8,
        plan_id: [16]u8,
        batch_json: ?[]u8 = null,
        pub fn propose(ptr: *anyopaque, batch: db_mod.types.BatchRequest, context: antfly.capi_dependencies.api_operation.RequestContext) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            if (self.batch_json != null) return error.InvalidRestoreStagingCommand;
            if (batch.restore_staging_scope) |scope| if (!std.mem.eql(u8, &scope, &self.scope)) return error.RestoreStagingScopeChanged;
            var scoped = batch;
            scoped.restore_staging_scope = self.scope;
            scoped.restore_staging_plan_id = self.plan_id;
            self.batch_json = try antfly.capi_dependencies.api_internal_batch.encodeBatchRequest(self.alloc, scoped);
        }
    };
    var capture: Capture = .{ .alloc = handle.alloc, .scope = input.value.scope.digest(), .plan_id = input.value.scope.plan_id };
    defer if (capture.batch_json) |bytes| handle.alloc.free(bytes);
    const response = restore.executeResident(handle.alloc, &handle.db, .{
        .io = io,
        .runtime = runtime,
        .cache_path = cache_path,
        .source_byte_budget = @intCast(request.source_byte_budget),
        .location_options = .{
            .secret_store = if (request.secret_store) |ptr| @ptrCast(@alignCast(ptr)) else null,
            .node_config = if (request.node_config) |ptr| @ptrCast(@alignCast(ptr)) else null,
            .network_io = runtime.apiIo(),
            .filesystem_io = io,
        },
        .proposer = .{ .ptr = &capture, .propose = Capture.propose },
    }, input.value, .{
        .cancellation = ownerQueryCancellation(&request.control),
        .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null,
    }) catch |err| return storageOwnerStatusFromError(err);
    const encoded = std.json.Stringify.valueAlloc(std.heap.c_allocator, .{ .response = response, .batch_json = capture.batch_json }, .{}) catch |err| return storageOwnerStatusFromError(err);
    out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
    return .ok;
}

pub fn storageOwnerNativePublicationCaptureControl(owner: ?*anyopaque, request: *const kernel_owner_abi.NativePublicationCaptureControlRequest, out_result: *kernel_owner_abi.OwnedBytes, out_failure: *kernel_owner_abi.FailureIdentity) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    out_failure.* = .{};
    const Failure = struct {
        fn result(err: anyerror, out: *kernel_owner_abi.FailureIdentity) kernel_owner_abi.Status {
            out.* = kernel_error_identity.failureFromError(err, .storage_owner, kernel_owner_abi.abi_version, kernel_owner_abi.NativePublicationCaptureControlRequest.operation);
            return out.status;
        }
    };
    if (request.version != kernel_owner_abi.abi_version or request.control.version != kernel_owner_abi.query_abi_version) return Failure.result(error.InvalidAbiVersion, out_failure);
    if (request.control.request_json.len == 0 or request.control.request_json.len > 32 * 1024 or request.control.request_json.ptr == null or request.control.has_execution_deadline > 1 or request.control._reserved0 != 0 or !std.mem.allEqual(u8, &request.control._reserved1, 0)) return Failure.result(error.InvalidArgument, out_failure);
    const entered = handleRegistry().enter(owner) orelse return Failure.result(error.InvalidArgument, out_failure);
    defer HandleRegistry.leave(entered[1]);
    const handle = entered[0];
    _ = storageOwnerTableName(handle, request.control.table_name) orelse return Failure.result(error.InvalidArgument, out_failure);
    if (handle.storage_owner_lifetime_recovery) return Failure.result(error.SqlRelationRecoveryIncomplete, out_failure);
    const context: @import("antfly_local_sources").api_operation.RequestContext = .{ .deadline_ns = if (request.control.has_execution_deadline != 0) request.control.execution_deadline_ns else null, .cancellation = ownerQueryCancellation(&request.control) };
    context.ensureActive() catch |err| return Failure.result(err, out_failure);
    const Capture = @import("antfly_local_sources").system_catalog_logical_replication_capture;
    const command = record_reader.parseFromSlice(Capture.Control, handle.alloc, request.control.request_json.slice(), .{}) catch |err| return Failure.result(err, out_failure);
    defer command.deinit();
    if (command.value.binding.owner_group_id != handle.storage_owner_group_id) return Failure.result(error.IdentityNamespaceMismatch, out_failure);
    var response = BoundedOwnerJsonResponse(32 * 1024).init() catch |err| return Failure.result(err, out_failure);
    defer response.deinit();
    const outcome = handle.db.executeNativePublicationCaptureControl(command.value, context) catch |err| return Failure.result(err, out_failure);
    const used = response.encode(outcome) catch |err| return Failure.result(err, out_failure);
    out_result.* = response.detach(used);
    return .ok;
}

pub fn storageOwnerRelationalTransitionRead(owner_ptr: ?*anyopaque, request: *const kernel_owner_abi.RelationalTransitionReadRequest, out_result: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.request_json.len > 16 * 1024 * 1024) return .invalid_argument;
    const handle = asHandle(owner_ptr) orelse return .invalid_argument;
    _ = storageOwnerRawTableName(handle, request.table_name) orelse return .invalid_argument;
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const alloc = arena.allocator();
    // Closed metadata requests reject mixed or missing selectors as argument
    // failures; parser implementation names are not a storage failure identity.
    const command = record_reader.parseFromSlice(antfly.capi_dependencies.storage_db_relational_transition_contract.Request, alloc, request.request_json.slice(), .{ .ignore_unknown_fields = false }) catch |err| return if (err == error.OutOfMemory) .out_of_memory else .invalid_argument;
    if (handle.storage_owner_lifetime_recovery and command.value != .sql_relation_binding) return storageOwnerStatusFromError(error.SqlRelationRecoveryIncomplete);
    var output: std.Io.Writer.Allocating = .init(owner_buffer_allocator);
    defer output.deinit();
    var stream: std.json.Stringify = .{ .writer = &output.writer, .options = .{} };
    switch (command.value) {
        .timeline_merge_documents => |page| {
            if (page.group == 0 or page.group != handle.storage_owner_group_id)
                return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            // Null is a deterministic refusal. Keep it distinct from an empty
            // (complete) page and from transient storage failures across the ABI.
            const rows = handle.db.timelineMergeDocumentsPage(alloc, page.group, page.range, page.after_key) catch |err| switch (err) {
                error.UnsupportedTimelineEffect, error.InvalidMergePage, error.InvalidTimestamp, error.InvalidInternalUserKey => null,
                else => return storageOwnerStatusFromError(err),
            };
            antfly.capi_dependencies.storage_db_relational_integrity_json.writeCompact(rows, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .timeline_merge_validate => |page| {
            if (page.group == 0 or page.group != handle.storage_owner_group_id)
                return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const accepted = if (handle.db.checkTimelineMergeVectors(alloc, page.group, page.rows)) |_| true else |err| switch (err) {
                error.UnsupportedTimelineEffect, error.InvalidMergePage, error.InvalidTimestamp, error.InvalidInternalUserKey => false,
                // An advanced or retired copy is a new observation, never a
                // vote against the bytes of a delayed predecessor page.
                error.MergeCopyFenced => return storageOwnerStatusFromError(error.InvalidTimelinePosition),
                else => return storageOwnerStatusFromError(err),
            };
            stream.write(accepted) catch |err| return storageOwnerStatusFromError(err);
        },
        .timeline_merge_digest => |query| {
            if (query.group == 0 or query.group != handle.storage_owner_group_id)
                return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const result = handle.db.timelineMergeDigest(alloc, query.group, query.range, query.version_floor, query.publication, query.deadline_ns) catch |err| switch (err) {
                error.UnsupportedTimelineEffect, error.InvalidMergePage, error.InvalidTimestamp, error.InvalidInternalUserKey => null,
                else => return storageOwnerStatusFromError(err),
            };
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(result, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .timeline_merge_cohort => |query| {
            if (query.group == 0 or query.group != handle.storage_owner_group_id)
                return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const cohort = handle.db.timelineMergeCohort(alloc, query.group, query.range, query.query) catch |err| switch (err) {
                error.UnsupportedTimelineEffect, error.CoordinatedConstraintTopologyUnsupported, error.RowPolicyTopologyUnsupported => null,
                error.InvalidMergeCheckpoint,
                error.InvalidMergePage,
                error.InvalidDagAuthority,
                error.GraphConstraintAlreadyExists,
                error.GraphConstraintAttemptConflict,
                error.GraphConstraintRevisionChanged,
                => null,
                error.MergeCopyFenced => return storageOwnerStatusFromError(error.InvalidTimelinePosition),
                else => return storageOwnerStatusFromError(err),
            };
            defer if (cohort) |value| value.deinit(alloc);
            antfly.capi_dependencies.storage_db_relational_integrity_json.writeCompact(cohort, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .timeline_merge_progress => |group| {
            if (group == 0 or group != handle.storage_owner_group_id)
                return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const copy = handle.db.timelineMergeProgress(alloc, group) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(copy, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .split_vectors => |request_page| {
            if (request_page.group == 0 or request_page.group != handle.storage_owner_group_id)
                return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const rows = handle.db.splitEmbeddingPage(alloc, request_page) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(rows, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .native_retirement_status => |input| {
            const contract = antfly.capi_dependencies.storage_db_relational_transition_contract;
            if (request.request_json.len > contract.max_native_retirement_status_bytes) return .invalid_argument;
            input.validate() catch |err| return storageOwnerStatusFromError(err);
            if (input.fence.owner_group_id != handle.storage_owner_group_id or
                input.fence.namespace.table_id != handle.db.core.identity_namespace.table_id or
                input.fence.namespace.shard_id != handle.db.core.identity_namespace.shard_id or
                input.fence.namespace.range_id != handle.db.core.identity_namespace.range_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const descriptor = handle.db.sql_persistence orelse return storageOwnerStatusFromError(error.InvalidSqlRelationPersistence);
            const native_context = asStorageOwnerContext(handle.storage_owner_context) orelse return storageOwnerStatusFromError(error.InvalidSqlRelationPersistence);
            const actual_pin = (handle.db.relationPhysicalPin() catch |err| return storageOwnerStatusFromError(err)) orelse return storageOwnerStatusFromError(error.InvalidSqlRelationPersistence);
            if (!descriptor.eql(input.descriptor) or !actual_pin.eql(input.pin) or
                !std.mem.eql(u8, &native_context.execution_instance, &input.native_instance)) return storageOwnerStatusFromError(error.SqlRelationOwnerChanged);
            const before = handle.db.relationalTopologyStatus() catch |err| return storageOwnerStatusFromError(err);
            if (before.fence == null or !before.fence.?.eql(input.fence)) return storageOwnerStatusFromError(error.IntegrityTopologyChanged);
            // The closed private operation authenticates one actual native
            // handle and its stored fence before constructing this local bit.
            // It never passes through the public JSON lookup decoder.
            var result = (handle.db.lookup(alloc, "", .{ .relational_topology_json = "{\"mode\":\"retirement_status\"}", .fk_generation_source_control = true }) catch |err| return storageOwnerStatusFromError(err)) orelse return storageOwnerStatusFromError(error.InvalidSqlRelationPersistence);
            defer result.deinit(alloc);
            var observed = record_reader.parseFromSlice(db_mod.DB.RelationalTopologyStatus, alloc, result.json, .{}) catch |err| return storageOwnerStatusFromError(err);
            defer observed.deinit();
            const after_pin = (handle.db.relationPhysicalPin() catch |err| return storageOwnerStatusFromError(err)) orelse return storageOwnerStatusFromError(error.InvalidSqlRelationPersistence);
            if (!after_pin.eql(input.pin) or !std.mem.eql(u8, &native_context.execution_instance, &input.native_instance)) return storageOwnerStatusFromError(error.SqlRelationOwnerChanged);
            if (observed.value.fence == null or !observed.value.fence.?.eql(input.fence)) return storageOwnerStatusFromError(error.IntegrityTopologyChanged);
            output.writer.writeAll(result.json) catch |err| return storageOwnerStatusFromError(err);
        },
        .sql_relation_binding => {
            var result = (handle.db.lookup(alloc, "", .{ .relational_topology_json = "{\"mode\":\"sql_relation_binding\"}" }) catch |err| return storageOwnerStatusFromError(err)) orelse return storageOwnerStatusFromError(error.InvalidSqlRelationPersistence);
            defer result.deinit(alloc);
            output.writer.writeAll(result.json) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_capture_native_observe => |input| {
            if (input.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observeNativePublicationCaptureOwner(input, .{}) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_outbox_page => |input| {
            if (input.reference.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const bytes = handle.db.readPublicationOutboxPage(alloc, input) catch |err| return storageOwnerStatusFromError(err);
            defer alloc.free(bytes);
            output.writer.writeAll(bytes) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_collection => |input| {
            if (input.debt.reference.group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observePublicationCollection(input) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .replication_source_receipt => |input| {
            if (input.permit().owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observeReplicationSource(input) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_capture_terminal => |input| {
            if (input.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observePublicationTerminal(input) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_capture_outbox => |input| {
            if (input.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observePublicationOutbox(input) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_capture_capacity => |input| {
            if (input.demand.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observePublicationCapacity(input, .{}) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_capture_observe => |input| {
            if (input.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observePublicationCaptureOwner(input, .{}) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .publication_capture_control => |control| {
            if (control.binding.owner_group_id != handle.storage_owner_group_id) return storageOwnerStatusFromError(error.IdentityNamespaceMismatch);
            const value = handle.db.observePublicationCaptureControl(control, .{}) catch |err| return storageOwnerStatusFromError(err);
            antfly.capi_dependencies.storage_db_relational_integrity_json.write(value, &stream) catch |err| return storageOwnerStatusFromError(err);
        },
        .identity => antfly.capi_dependencies.storage_db_relational_integrity_json.write(handle.db.relationalTopologyIdentity() catch |err| return storageOwnerStatusFromError(err), &stream) catch |err| return storageOwnerStatusFromError(err),
        .status => antfly.capi_dependencies.storage_db_relational_integrity_json.write(handle.db.relationalTopologyStatus() catch |err| return storageOwnerStatusFromError(err), &stream) catch |err| return storageOwnerStatusFromError(err),
        .manifest => |input| antfly.capi_dependencies.storage_db_relational_integrity_json.write(handle.db.relationalHandoffManifest(alloc, input.source, input.destination, input.lower, input.upper, input.primary_sequence) catch |err| return storageOwnerStatusFromError(err), &stream) catch |err| return storageOwnerStatusFromError(err),
        .page => |input| antfly.capi_dependencies.storage_db_relational_integrity_json.write(handle.db.relationalHandoffPage(alloc, input.manifest, input.progress) catch |err| return storageOwnerStatusFromError(err), &stream) catch |err| return storageOwnerStatusFromError(err),
    }
    const encoded = output.toOwnedSlice() catch |err| return storageOwnerStatusFromError(err);
    out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
    return .ok;
}

test "frozen read pins serving and archive generations until archive release" {
    const t = std.testing;
    const storage = @import("antfly_local_sources").storage_lsm_backend_mod;
    const Directory = @import("antfly_local_sources").common_test_directory.TestDirectory;
    var current = try Directory.init("frozen-current-keys");
    defer current.cleanup();
    var frozen = try Directory.init("frozen-archive-keys");
    defer frozen.cleanup();
    var primary_key = storage.WalProtection.initForDirectory(t.io, &@splat(12), @splat(42));
    defer primary_key.deinit();
    var archive_key = storage.WalProtection.initForDirectory(t.io, &@splat(13), @splat(43));
    defer archive_key.deinit();
    var serving = try db_mod.DB.open(t.allocator, current.path(), .{
        .primary_backend = .{ .lsm = .{ .wal_protection = &primary_key } },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer serving.close();
    const readers = serving.core.primary_store_owner.lsmBackend().?.statementReadStats().?.readers;
    try t.expectEqual(0, readers.load(.acquire));
    {
        // Exercise the same unwind used after a failed session open.
        var owned: StorageRelationalRead.FrozenRead = undefined;
        owned.retainArchive(&serving, try db_mod.DB.open(t.allocator, frozen.path(), .{
            .primary_backend = .{ .lsm = .{ .wal_protection = &archive_key } },
            .start_index_workers = false,
            .start_optional_runtimes = false,
        }));
        defer owned.releaseArchive();
        const archived = owned.archive.core.primary_store_owner.lsmBackend().?.statementReadStats().?;
        try t.expect(readers != archived.readers);
        try t.expectEqual(1, readers.load(.acquire));
        try t.expectEqual(@as([16]u8, @splat(43)), archived.store_id);
        try t.expectEqual(0, archived.readers.load(.acquire));
        {
            var cut = try owned.archive.captureRelationalStatementSnapshot();
            defer cut.deinit();
            try t.expectEqual(1, archived.readers.load(.acquire));
            try t.expectEqual(1, readers.load(.acquire));
        }
        try t.expectEqual(0, archived.readers.load(.acquire));
    }
    try t.expectEqual(0, readers.load(.acquire));
}

test "storage owner merge transition reads preserve logical bytes and reject another group" {
    const local = @import("antfly_local_sources");
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/merge-read", .{tmp.sub_path});
    defer a.free(path);
    var table = "docs".*;
    var handle: Handle = .{
        .alloc = a,
        .storage_owner_group_id = 41,
        .storage_owner_table_name = &table,
        .db = try db_mod.DB.open(a, path, .{
            .identity_namespace = .{ .table_id = 7, .shard_id = 20, .range_id = 11 },
            .online_source_authority = .raft,
            .primary_backend = .{ .lsm = .{} },
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .start_independent_maintenance = false,
        }),
    };
    defer handle.db.close();
    const owner = try handleRegistry().register(&handle);
    defer {
        const claimed = handleRegistry().beginClose(owner).?;
        handleRegistry().finishClose(claimed[1]);
    }
    const key = try local.storage_internal_keys.documentKeyAlloc(a, "a\x00\xff");
    defer a.free(key);
    const raw = "{\"n\":1.00e-3}";
    try handle.db.core.store.put(key, raw);
    const ttl_key = try local.storage_internal_keys.ttlKeyAlloc(a, "a\x00\xff");
    defer a.free(ttl_key);
    const timestamp = try local.storage_ttl.encodeTimestampAlloc(a, 87, -234);
    defer a.free(timestamp);
    try handle.db.core.store.put(ttl_key, timestamp);
    try handle.db.core.store.put(local.storage_ttl.document_version_watermark_key, std.mem.asBytes(&std.mem.nativeToLittle(u64, 999)));
    _ = try handle.db.applyOrderedTimelineBaseline(.{
        .owner = .{ .lineage = @splat(1), .incarnation = handle.db.statementBinding().domain().? },
        .term = 1,
        .index = 1,
        .predecessor = 0,
    }, @FieldType(local.storage_db_apply_receipts.visibility.Progress, "closed").tick(10), local.storage_statement_read_fence.RankedRead.rangeDigest("", ""));

    const Request = local.storage_db_relational_transition_contract.Request;
    const encode = local.storage_db_relational_integrity_handoff_contract.encode;
    var page = Request{ .timeline_merge_documents = .{
        .group = handle.storage_owner_group_id,
        .range = .{ .start = "", .end = "" },
        .after_key = "a\x00\xfe",
    } };
    const input = try encode(a, page);
    defer a.free(input);
    var result: kernel_owner_abi.OwnedBytes = .{};
    {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerRelationalTransitionRead(owner, &.{
            .table_name = .fromSlice(&table),
            .request_json = .fromSlice(input),
        }, &result));
        defer storageOwnerBufferDestroy(&result);
        var decoded = try std.json.parseFromSlice(local.storage_db_merge_contract.TimelinePage, a, result.slice(), .{});
        defer decoded.deinit();
        try std.testing.expectEqual(@as(u64, 999), decoded.value.version_floor);
        try std.testing.expectEqual(@as(usize, 1), decoded.value.rows.len);
        const row = decoded.value.rows[0];
        try std.testing.expectEqualSlices(u8, "a\x00\xff", row.key);
        try std.testing.expectEqualStrings(raw, row.value);
        try std.testing.expectEqual(@as(u64, 87), row.timestamp.?.version);
        try std.testing.expectEqual(@as(i128, -234), row.timestamp.?.sourceNs());
    }
    {
        const progress = try encode(a, @as(Request, .{ .timeline_merge_progress = handle.storage_owner_group_id }));
        defer a.free(progress);
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerRelationalTransitionRead(owner, &.{
            .table_name = .fromSlice(&table),
            .request_json = .fromSlice(progress),
        }, &result));
        defer storageOwnerBufferDestroy(&result);
        try std.testing.expectEqualStrings("null", result.slice());
    }
    page.timeline_merge_documents.group += 1;
    const foreign = try encode(a, page);
    defer a.free(foreign);
    try std.testing.expect(storageOwnerRelationalTransitionRead(owner, &.{
        .table_name = .fromSlice(&table),
        .request_json = .fromSlice(foreign),
    }, &result) != .ok);
    try std.testing.expectEqual(@as(u64, 0), result.len);
}

fn coldInspectionTicket(request: *const kernel_owner_abi.HiddenRestoreRequest) !initial_fk_retirement.Ticket {
    if (!borrowedBytesValid(request.snapshot_token)) return error.InitialChildPublicationChanged;
    const ticket = initial_fk_retirement.Ticket.decode(request.snapshot_token.slice()) catch return error.InitialChildPublicationChanged;
    if (ticket.replica.child_table_id != request.table_id) return error.InitialChildPublicationChanged;
    return ticket;
}

fn inspectColdRetirementJson(db: *db_mod.DB, ticket: initial_fk_retirement.Ticket, out_result: *kernel_owner_abi.OwnedBytes) !void {
    const publication = antfly.capi_dependencies.storage_db_relational_initial_child_publication;
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    const observed = try publication.inspectColdRetirement(&txn, ticket.namespace());
    if (observed == .publication) try ticket.requirePublication(observed.publication);
    const encoded = try std.json.Stringify.valueAlloc(owner_buffer_allocator, observed, .{});
    out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
}

pub fn hiddenRestoreJson(alloc: std.mem.Allocator, db: *db_mod.DB, request: *const kernel_owner_abi.HiddenRestoreRequest, out_result: *kernel_owner_abi.OwnedBytes) !void {
    if (request.operation == .inspect_initial_child_retirement)
        return inspectColdRetirementJson(db, try coldInspectionTicket(request), out_result);
    if (request.operation == .cancel_initial_child_retirement) {
        const Record = @typeInfo(@typeInfo(@TypeOf(db.readInitialChildPublicationRecord())).error_union.payload).optional.child;
        var parsed = try record_reader.parseFromSlice(struct { expected: Record, cancel_revision: u64 }, alloc, request.snapshot_token.slice(), .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        if (parsed.value.expected.namespace.table_id != request.table_id) return error.InitialChildPublicationChanged;
        return db.cancelColdInitialChildForRetirement(parsed.value.expected, parsed.value.cancel_revision);
    }
    if (request.operation == .read_initial_child) {
        const record = (try db.readInitialChildPublicationRecord()) orelse return;
        // A cold hidden owner is opened read-only without a public table
        // descriptor. Its core identity is not the authority for this path;
        // the durable AICH namespace is, and the caller checks the complete
        // bootstrap and terminal receipt before any retirement.
        // Zero is reserved for trusted local retirement classification: it
        // discovers the cold AICH identity before metadata's exact ticket is
        // available. Public/provisioning callers pass a nonzero table ID and
        // retain the scoped comparison.
        if (request.table_id != 0 and record.namespace.table_id != request.table_id) return error.InitialChildPublicationChanged;
        const encoded = try std.json.Stringify.valueAlloc(owner_buffer_allocator, record, .{});
        out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
        return;
    }
    if (db.core.identity_namespace.table_id != request.table_id) return error.RestoreStagingScopeChanged;
    if (request.operation == .read_native_progress) {
        const staging = @import("antfly_local_sources").storage_db_restore_staging;
        if (std.mem.allEqual(u8, &request.scope, 0)) return error.InvalidRestoreStagingCommand;
        const raw = (try db.core.getStoreValue(owner_buffer_allocator, staging.key)) orelse return;
        errdefer owner_buffer_allocator.free(raw);
        const progress = try staging.Progress.decode(alloc, raw);
        defer progress.deinit();
        if (!std.crypto.timing_safe.eql(staging.Digest, request.scope, progress.value.scope.digest()))
            return error.RestoreStagingScopeChanged;
        out_result.* = .{ .ptr = raw.ptr, .len = @intCast(raw.len) };
        return;
    }
    if (request.operation == .capture_public_snapshot) return captureOwnerSeedSnapshot(alloc, db, request);
    var bootstrap = (try db.readRestoreStagingBootstrap(alloc)) orelse {
        if (request.operation == .capture_snapshot) return error.RestoreStagingScopeChanged;
        return;
    };
    defer bootstrap.deinit();
    switch (request.operation) {
        .read_bootstrap => {
            const encoded = try std.json.Stringify.valueAlloc(owner_buffer_allocator, bootstrap.value, .{});
            out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
        },
        .capture_snapshot => {
            if (!std.mem.eql(u8, &request.scope, &bootstrap.value.scope.digest()) or !std.mem.eql(u8, bootstrap.value.table_name, request.table_name.slice())) return error.RestoreStagingScopeChanged;
            var progress = (try db.restoreStagingStatus(alloc)) orelse return error.RestoreStagingScopeChanged;
            defer progress.deinit();
            if (!std.mem.eql(u8, &request.scope, &progress.value.scope.digest())) return error.RestoreStagingScopeChanged;
            try captureOwnerSeedSnapshot(alloc, db, request);
        },
        .capture_public_snapshot => unreachable,
        .read_initial_child, .inspect_initial_child_retirement, .read_native_progress => unreachable,
        .inspect_native_root, .replace_native_empty => unreachable,
        .cancel_initial_child_retirement => unreachable,
    }
}

pub fn captureOwnerSeedSnapshot(alloc: std.mem.Allocator, db: *db_mod.DB, request: *const kernel_owner_abi.HiddenRestoreRequest) !void {
    switch (db.primary_backend) {
        .lsm => {},
        .mem, .lsm_memory => return error.HASeedSnapshotUnsupportedBackend,
    }
    const token = request.snapshot_token.slice();
    if (token.len == 0 or std.mem.indexOfAny(u8, token, "/\\") != null or std.mem.eql(u8, token, ".") or std.mem.eql(u8, token, "..")) return error.InvalidSnapshotToken;
    const io = db.backend_runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const path = try std.fmt.allocPrint(alloc, "{s}.snapshots/{s}", .{ db.core.path, token });
    defer alloc.free(path);
    std.Io.Dir.cwd().deleteTree(io, path) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
    const clock = db.backend_runtime.monotonicClock();
    _ = try db.snapshotWithMaintenanceDeadline(token, clock.nowRealtimeNs() +| std.time.ns_per_s);
    try backups_api.copyDirectoryRecursive(alloc, path, request.destination_root.slice());
}

pub fn storageOwnerHiddenRestoreJson(owner_ptr: ?*anyopaque, request: *const kernel_owner_abi.HiddenRestoreRequest, out_result: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    if (request.operation == .replace_native_empty) {
        if (owner_ptr != null or request.path.len == 0 or request.native_image_json.len == 0 or request.native_image_json.len > 16 * 1024 * 1024) return .invalid_argument;
        const native = asStorageOwnerContext(request.context) orelse return .invalid_argument;
        const p = @import("antfly_local_sources").common_topology_records.RelationPersistence;
        const Input = struct {
            descriptor: p.Descriptor,
            host: p.Context,
            boot: p.Boot,
            bootstrap: @import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap,
            attempt_number: u64,
            attempt_digest: [32]u8,
            previous_root: u128,
        };
        var input = record_reader.parseFromSlice(Input, native.alloc, request.native_image_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
        defer input.deinit();
        if (!std.mem.eql(u8, &native.execution_instance, &input.value.host.execution_instance) or !std.mem.eql(u8, &native.execution_instance, &input.value.boot.instance)) return storageOwnerStatusFromError(error.SqlRelationOwnerChanged);
        input.value.descriptor.requireHost(input.value.host) catch |err| return storageOwnerStatusFromError(err);
        native.beginLifetimeOpen() catch |err| return storageOwnerStatusFromError(err);
        // Both replacement and exact replay close the DB fallibly before
        // returning a binding. Keep the drain dirty on every failure path.
        var completed = false;
        var failure: ?anyerror = null;
        defer native.finishLifetimeOpen(completed, .replace, failure);
        const prepared_schema = local_write.prepareOwnerSchemaBeforeIndexLoad(native.alloc, input.value.bootstrap.schema_json) catch |err| return storageOwnerStatusFromError(err);
        defer local_write.freeOwnerSchemaBeforeIndexLoad(native.alloc, prepared_schema);
        const binding = db_mod.DB.replaceUnpublishedNativeEmptyImage(native.alloc, request.path.slice(), .{
            .sql_persistence = input.value.descriptor,
            .sql_persistence_context = input.value.host,
            .persistence_boot = input.value.boot,
            .online_source_authority = .native,
            .identity_namespace = input.value.bootstrap.scope.target_namespace,
            .schema_before_index_load = prepared_schema,
            .resource_manager = &native.resources.resource_manager,
            .lsm_cache = &native.resources.lsm_cache,
            .hbc_cache = &native.resources.hbc_cache,
            .backend_runtime = native.backend_runtime.ptr(),
            .start_index_workers = false,
            .start_optional_runtimes = false,
            .start_independent_maintenance = false,
        }, input.value.bootstrap, input.value.attempt_number, input.value.attempt_digest, input.value.previous_root) catch |err| {
            failure = err;
            return storageOwnerStatusFromError(err);
        };
        const encoded = std.json.Stringify.valueAlloc(owner_buffer_allocator, binding, .{}) catch |err| return storageOwnerStatusFromError(err);
        out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
        completed = true;
        return .ok;
    }
    if (request.operation == .inspect_native_root) {
        // This is an authenticated server lifecycle observation, never an
        // owner-read or a way to admit rows on an old TEMP generation.
        if (owner_ptr != null or request.path.len == 0 or request.native_inspection_json.len == 0 or request.native_inspection_json.len > 4096) return .invalid_argument;
        const context = asStorageOwnerContext(request.context) orelse return .invalid_argument;
        const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
        var descriptor = record_reader.parseFromSlice(?persistence.Descriptor, context.alloc, request.native_inspection_json.slice(), .{}) catch |err| return storageOwnerStatusFromError(err);
        defer descriptor.deinit();
        var resources: db_mod.OpenOptions = .{};
        var scope: TableDirectoryKeys.Scope = undefined;
        if (context.table_directory_keys) |keys| {
            const enrolled = TableDirectoryKeys.enrolled(keys.mount.keyring.io, request.path.slice()) catch |err| return storageOwnerStatusFromError(err);
            if (enrolled) keys.configure(request.path.slice(), null, &scope, &resources) catch |err| return storageOwnerStatusFromError(err);
        }
        const observed = db_mod.DB.inspectUnpublishedNativeImage(context.alloc, request.path.slice(), context.backend_runtime.ptr(), descriptor.value, .{
            .primary_backend = resources.primary_backend,
            .resource_manager = &context.resources.resource_manager,
            .lsm_cache = &context.resources.lsm_cache,
            .hbc_cache = &context.resources.hbc_cache,
        }) catch |err| return storageOwnerStatusFromError(err);
        const encoded = std.json.Stringify.valueAlloc(owner_buffer_allocator, observed, .{}) catch |err| return storageOwnerStatusFromError(err);
        out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
        return .ok;
    }
    if (asHandle(owner_ptr)) |handle| {
        if (handle.storage_owner_lifetime_recovery or request.operation == .inspect_initial_child_retirement) return .invalid_argument;
        if (request.operation == .read_native_progress and
            (handle.storage_owner_native_primary_keys == null or storageOwnerTableName(handle, request.table_name) == null))
            return .invalid_argument;
        hiddenRestoreJson(handle.alloc, &handle.db, request, out_result) catch |err| return storageOwnerStatusFromError(err);
        return .ok;
    }
    if ((request.operation != .read_bootstrap and request.operation != .read_initial_child and request.operation != .cancel_initial_child_retirement and
        request.operation != .inspect_initial_child_retirement) or request.path.len == 0 or !borrowedBytesValid(request.path) or
        !borrowedBytesValid(request.snapshot_token)) return .invalid_argument;
    const context = asStorageOwnerContext(request.context) orelse return .invalid_argument;
    const alloc = context.alloc;
    const runtime = context.backend_runtime.ptr();
    const io = runtime.filesystemIo() orelse return storageOwnerStatusFromError(error.BackendRuntimeIoUnavailable);
    const ticket = if (request.operation == .inspect_initial_child_retirement)
        coldInspectionTicket(request) catch |err| return storageOwnerStatusFromError(err)
    else
        null;
    var options = TableDirectoryKeys.TablePath.coldOptions(db_mod.OpenOptions, runtime, request.operation == .cancel_initial_child_retirement);
    var scope: TableDirectoryKeys.Scope = undefined;
    if (context.table_directory_keys) |keys| {
        if (ticket) |admitted| {
            keys.configureRetirement(alloc, io, request.path.slice(), admitted, &scope, &options) catch |err| return storageOwnerStatusFromError(err);
        } else {
            keys.configure(request.path.slice(), null, &scope, &options) catch |err| return storageOwnerStatusFromError(err);
        }
    }
    const managed = context.table_directory_keys != null;
    const present = (if (request.operation == .read_bootstrap)
        TableDirectoryKeys.TablePath.coldRestoreDirectoryPresent(io, request.path.slice(), managed)
    else
        TableDirectoryKeys.TablePath.coldDirectoryPresent(io, request.path.slice(), managed)) catch |err| return storageOwnerStatusFromError(err);
    if (!present) return .ok;
    var db = db_mod.DB.open(alloc, request.path.slice(), options) catch |err| return storageOwnerStatusFromError(err);
    defer db.close();
    if (ticket) |admitted| {
        // Keep the admitted ticket through the read. Do not parse borrowed
        // request bytes a second time after opening the physical owner.
        inspectColdRetirementJson(&db, admitted, out_result) catch |err| return storageOwnerStatusFromError(err);
    } else {
        hiddenRestoreJson(alloc, &db, request, out_result) catch |err| return storageOwnerStatusFromError(err);
    }
    return .ok;
}

pub fn storageOwnerMergeArtifactsPage(owner_ptr: ?*anyopaque, request: *const kernel_owner_abi.MergeArtifactsPageRequest, out_result: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner_ptr) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const rows = handle.db.mergeArtifactsPage(handle.alloc, .{ .start = request.range_start.slice(), .end = request.range_end.slice() }, if (request.after_key.len == 0) null else request.after_key.slice()) catch |err|
        return storageOwnerStatusFromError(err);
    defer {
        for (rows) |row| {
            handle.alloc.free(row.key);
            handle.alloc.free(row.value);
        }
        handle.alloc.free(rows);
    }
    const encoded = data_raft_projection_wire.encodeGroupStatePageAlloc(owner_buffer_allocator, .{ .entries = rows, .exhausted = rows.len == 0 }) catch |err|
        return storageOwnerStatusFromError(err);
    out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
    return .ok;
}

pub fn storageOwnerMergeCleanupKeysPage(owner_ptr: ?*anyopaque, request: *const kernel_owner_abi.MergeArtifactsPageRequest, out_result: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_result.* = .{};
    if (request.version != kernel_owner_abi.abi_version) return .invalid_abi;
    const handle = asHandle(owner_ptr) orelse return .invalid_argument;
    _ = storageOwnerTableName(handle, request.table_name) orelse return .invalid_argument;
    const rows = handle.db.mergeCleanupKeysPage(handle.alloc, .{ .start = request.range_start.slice(), .end = request.range_end.slice() }, if (request.after_key.len == 0) null else request.after_key.slice()) catch |err|
        return storageOwnerStatusFromError(err);
    defer {
        for (rows) |row| {
            handle.alloc.free(row.key);
            handle.alloc.free(row.value);
        }
        handle.alloc.free(rows);
    }
    const encoded = data_raft_projection_wire.encodeGroupStatePageAlloc(owner_buffer_allocator, .{ .entries = rows, .exhausted = rows.len == 0 }) catch |err|
        return storageOwnerStatusFromError(err);
    out_result.* = .{ .ptr = encoded.ptr, .len = @intCast(encoded.len) };
    return .ok;
}

pub fn cleanupServerHandle(handle: *Handle) void {
    if (handle.storage_owner_directory_keys) |ptr| {
        const scope: *TableDirectoryKeys.Scope = @ptrCast(@alignCast(ptr));
        handle.alloc.destroy(scope);
    }
    if (handle.storage_owner_native_primary_keys) |ptr| {
        const keys: *native_primary.Keys = @ptrCast(@alignCast(ptr));
        keys.deinit(handle.alloc);
    }
    if (asStorageOwnerContext(handle.storage_owner_context)) |context| context.removeLifetimeOwner(handle);
    if (handle.storage_owner_transaction_recovery) |context_ptr| {
        const recovery: *StorageOwnerTransactionRecovery = @ptrCast(@alignCast(context_ptr));
        recovery.deinit();
        handle.alloc.destroy(recovery);
    }
    if (handle.storage_owner_runtime_hooks) |context_ptr| {
        const hooks: *StorageOwnerRuntimeHooks = @ptrCast(@alignCast(context_ptr));
        handle.alloc.destroy(hooks);
    }
}
pub fn releaseServerContext(context_ptr: *anyopaque) void {
    const context: *StorageOwnerContext = @ptrCast(@alignCast(context_ptr));
    context.release();
}

pub const test_support = if (@import("builtin").is_test) struct {
    pub const candidateSource = StorageOwnerRuntimeHooks.candidateSource;
    pub const transactionRecoveryConfig = StorageOwnerTransactionRecovery.serverConfig;
} else struct {};

pub fn storageOwnerPipelineMetricsJson(context: ?*anyopaque, version: u32, out_json: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
    out_json.* = .{};
    if (version != 1) return .invalid_abi;
    _ = asStorageOwnerContext(context) orelse return .invalid_argument;
    const metrics = @import("antfly_platform").document_pipeline_metrics;
    var snapshot = metrics.snapshot();
    antfly.db.DB.mergePhysicalPipelineMetrics(&snapshot) catch return .invalid_abi;
    // Native PDF compute belongs to another compiled unit. Read its counters
    // through its owning ABI, never through a host-side duplicate global.
    if (comptime !builtin.is_test) {
        const compute = @import("enrichment_compute_abi");
        var bytes: compute.OwnedBytes = .{};
        const status = compute.antfly_enrichment_pipeline_metrics_json(1, &bytes);
        if (status != .ok) return status;
        defer compute.antfly_enrichment_buffer_destroy(&bytes);
        const parsed = record_reader.parseFromSlice(metrics.Snapshot, std.heap.c_allocator, bytes.slice(), .{}) catch |err| return kernel_error_identity.statusFromError(err);
        defer parsed.deinit();
        snapshot.merge(parsed.value) catch return .invalid_abi;
    }
    const bytes = std.json.Stringify.valueAlloc(std.heap.c_allocator, snapshot, .{}) catch |err| return kernel_error_identity.statusFromError(err);
    out_json.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

test "native restore progress returns the exact scoped ordered import marker" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const staging = local.storage_db_restore_staging;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/restore-progress", .{tmp.sub_path});
    defer a.free(path);
    const destination: local.storage_db_doc_identity.Namespace = .{ .table_id = 7, .shard_id = 20, .range_id = 11 };
    var db = try db_mod.DB.open(a, path, .{
        .identity_namespace = destination,
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try db.setSchemaJson(a, "{}");
    const schema = try local.storage_schema.serializeSchema(a, db.core.schema orelse .{});
    defer a.free(schema);
    const replay = @import("../api/native_restore_replay.zig");
    const transcript = @import("../api/native_restore_transcript.zig");
    const rows = [_]replay.Put{.{ .key = "doc", .json = "{}", .version = 7, .ttl_source_ns = 42 }};
    const page: replay.Request = .{
        .expected = .{
            .request = .{ .source = .{ .table_id = 4, .manifest_sha256 = @splat(5) }, .table_id = destination.table_id, .ordinal = 0 },
            .authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') },
            .reservation = @splat(6),
            .transition_generation = 1,
            .group_id = destination.shard_id,
            .range_id = destination.range_id,
            .plan = @splat(7),
        },
        .rows = &rows,
        .archive = .{
            .source_group_id = 10,
            .source_range_id = 12,
            .ciphertext_sha256 = @splat(3),
            .row_count = 1,
            .version_floor = 17,
            .logical_digest = transcript.append(transcript.empty, rows[0].digest()),
            .start = .{},
            .next = .{ .object = 1 },
        },
    };
    try page.validate();
    const scope = page.archive.?.scope(page.expected, staging.digest(schema));
    var request: kernel_owner_abi.HiddenRestoreRequest = .{
        .operation = .read_native_progress,
        .table_id = destination.table_id,
        .scope = scope.digest(),
    };
    var before: kernel_owner_abi.OwnedBytes = .{};
    try hiddenRestoreJson(a, &db, &request, &before);
    try std.testing.expectEqual(@as(u64, 0), before.len);
    try db.beginRestoreStaging(a, scope);
    // A storage owner can use a borrowed allocator. The response crosses
    // the ABI and must survive scratch reuse until the C buffer release.
    const temporary = try a.alloc(u8, 128 * 1024);
    defer a.free(temporary);
    var fixed = std.heap.FixedBufferAllocator.init(temporary);
    try hiddenRestoreJson(fixed.allocator(), &db, &request, &before);
    try std.testing.expect(!fixed.ownsPtr(before.ptr.?));
    defer storageOwnerBufferDestroy(&before);
    @memset(temporary, 0);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const writes: []const db_mod.types.BatchWrite = &.{.{ .key = "doc", .value = "{}" }};
    var changed = page;
    changed.rows = &.{.{ .key = "doc", .json = "{\"changed\":true}", .version = 7, .ttl_source_ns = 42 }};
    try std.testing.expectError(error.CatalogGenerationChanged, changed.admitPage(scratch.allocator(), before.slice(), scope, writes, .{ .term = 1, .index = 1 }));
    const proposed = try page.admitPage(scratch.allocator(), before.slice(), scope, writes, .{ .term = 1, .index = 1 });
    try std.testing.expect(proposed == .batch);
    const batch = proposed.batch;
    try db.applyOrderedCommittedMutation(batch, .{ .term = 1, .index = 1 }, false);
    var after: kernel_owner_abi.OwnedBytes = .{};
    try hiddenRestoreJson(a, &db, &request, &after);
    defer storageOwnerBufferDestroy(&after);
    try std.testing.expectEqualSlices(u8, batch.restore_staging.?.import_page.next, after.slice());
    const repeated = try page.admitPage(scratch.allocator(), after.slice(), scope, writes, .{ .term = 2, .index = 4 });
    try std.testing.expect(repeated == .repeated);
    try std.testing.expectEqual(@as(u64, 1), repeated.repeated.term);
    try std.testing.expectEqual(@as(u64, 1), repeated.repeated.index);
    try std.testing.expectError(error.CatalogGenerationChanged, changed.admitPage(scratch.allocator(), after.slice(), scope, writes, .{ .term = 2, .index = 4 }));
    const ttl_key = try local.storage_internal_keys.ttlKeyAlloc(a, "doc");
    defer a.free(ttl_key);
    const stored = (try db.core.getStoreValue(a, ttl_key)) orelse return error.TestUnexpectedResult;
    defer a.free(stored);
    try std.testing.expectEqual(@as(usize, 24), stored.len);
    try std.testing.expectEqual(@as(u64, 7), std.mem.readInt(u64, stored[0..8], .little));
    try std.testing.expectEqual(@as(i128, 42), std.mem.readInt(i128, stored[8..24], .little));
    const watermark = (try db.core.getStoreValue(a, local.storage_ttl.document_version_watermark_key)) orelse return error.TestUnexpectedResult;
    defer a.free(watermark);
    try std.testing.expectEqual(@as(usize, 8), watermark.len);
    try std.testing.expectEqual(@as(u64, 17), std.mem.readInt(u64, watermark[0..8], .little));
    var finish = page;
    finish.rows = &.{};
    finish.archive.?.start = finish.archive.?.next;
    finish.archive.?.complete = true;
    try finish.validate();
    try std.testing.expectError(error.CatalogGenerationChanged, finish.admitPage(scratch.allocator(), before.slice(), scope, &.{}, .{ .term = 1, .index = 2 }));
    const terminal = try finish.admitPage(scratch.allocator(), after.slice(), scope, &.{}, .{ .term = 1, .index = 2 });
    try std.testing.expect(terminal == .batch);
    try db.applyOrderedCommittedMutation(terminal.batch, .{ .term = 1, .index = 2 }, false);
    var completed: kernel_owner_abi.OwnedBytes = .{};
    try hiddenRestoreJson(a, &db, &request, &completed);
    defer storageOwnerBufferDestroy(&completed);
    var verified = try staging.Progress.decode(a, completed.slice());
    defer verified.deinit();
    try std.testing.expectEqual(staging.Phase.imported, verified.value.phase);
    const repeated_finish = try finish.admitPage(scratch.allocator(), completed.slice(), scope, &.{}, .{ .term = 2, .index = 3 });
    try std.testing.expect(repeated_finish == .repeated);
    try std.testing.expectEqual(@as(u64, 2), repeated_finish.repeated.index);
    request.scope[0] ^= 1;
    var unrelated: kernel_owner_abi.OwnedBytes = .{};
    try std.testing.expectError(error.RestoreStagingScopeChanged, hiddenRestoreJson(a, &db, &request, &unrelated));
}

test "managed table reservation crosses the storage owner JSON projection" {
    const a = std.testing.allocator;
    const contract = @import("../metadata/storage/raft_apply_contract.zig");
    const topology = @import("../metadata/topology_protocol.zig");
    const birth = @import("../metadata/managed_table_birth.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/managed-table-projection", .{tmp.sub_path});
    defer a.free(path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(.ok, metadataApplyStoreOpen(&.{ .root_dir = .fromSlice(path) }, &handle));
    defer metadataApplyStoreClose(handle);
    const store = &asMetadataApplyStore(handle).?.store;
    const group: u64 = 1;
    const cluster: [32]u8 = @splat('7');
    try store.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = cluster });
    const activation = try std.json.Stringify.valueAlloc(a, topology.Activation{
        .version = topology.managed_table_birth_version,
        .incarnation = cluster,
        .member_count = 1,
        .membership_fingerprint = @splat(7),
    }, .{});
    defer a.free(activation);
    try store.applyStandaloneCommand(group, .{ .activate_topology_protocol = activation });

    const request: contract.CatalogProjectionRequest = .{ .prepare_managed_table_reservation = .{
        .namespace_id = 2,
        .logical_name = "reports",
        .issuer = "ops",
        .policy_id = @splat(5),
        .primary_policy = @splat(6),
        .schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"author","decrypt_role":"clinical"}}
        ,
    } };
    const json = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(json);
    var result: kernel_owner_abi.OwnedBytes = .{};
    try std.testing.expectEqual(.ok, metadataApplyStoreProjection(handle, &.{ .kind = .system_catalog, .group_id = group, .key = .fromSlice(json) }, &result));
    defer std.heap.c_allocator.free(@constCast(result.slice()));
    const response = try std.json.parseFromSlice([]const u8, a, result.slice(), .{});
    defer response.deinit();
    const pending = try birth.checked(a, response.value);
    defer pending.deinit();
    try std.testing.expectEqual(@as(u64, 3), pending.value.catalog_id);
    try store.applyStandaloneCommand(group, .{ .reserve_managed_table = response.value });

    const observe = try std.json.Stringify.valueAlloc(a, contract.CatalogProjectionRequest{
        .managed_table_reservation_control = .{ .bytes = response.value, .observe = true },
    }, .{});
    defer a.free(observe);
    var status: kernel_owner_abi.OwnedBytes = .{};
    try std.testing.expectEqual(.ok, metadataApplyStoreProjection(handle, &.{ .kind = .system_catalog, .group_id = group, .key = .fromSlice(observe) }, &status));
    defer std.heap.c_allocator.free(@constCast(status.slice()));
    try std.testing.expectEqualStrings("true", status.slice());

    try store.updateStandaloneCatalog(group, try store.standaloneRevision(), .{ .auxiliary_json = "{}" });
    var coordinator: @import("../metadata/standalone_relation_reconciliation.zig").Coordinator = .{};
    for (0..40) |tick| {
        if (try coordinator.step(store, a, group, cluster, 1, tick, .startup) == .published) break;
    } else return error.TestUnexpectedResult;
    var next = request.prepare_managed_table_reservation;
    next.logical_name = "accounts";
    const admitted = try store.prepareManagedTableReservation(a, group, next);
    defer a.free(admitted);
    const plan = try birth.checked(a, admitted);
    defer plan.deinit();
    try store.applyStandaloneCommand(group, .{ .reserve_managed_table = admitted });
    const physical = try plan.value.placementTable();
    const range_group = try @import("../api/tables.zig").deriveInitialRangeGroupIdForGeneration(
        physical.name,
        0,
        physical.min_ranges,
        plan.value.placement.?.transition_generation,
    );
    const projection = try std.json.Stringify.valueAlloc(a, contract.CatalogProjectionRequest{ .managed_range_authority = range_group }, .{});
    defer a.free(projection);
    var scoped: kernel_owner_abi.OwnedBytes = .{};
    try std.testing.expectEqual(.ok, metadataApplyStoreProjection(handle, &.{ .kind = .system_catalog, .group_id = group, .key = .fromSlice(projection) }, &scoped));
    defer std.heap.c_allocator.free(@constCast(scoped.slice()));
    const encoded_authority = try std.json.parseFromSlice(?[]const u8, a, scoped.slice(), .{});
    defer encoded_authority.deinit();
    const authority = try std.json.parseFromSlice(birth.RangeAuthority, a, encoded_authority.value.?, .{});
    defer authority.deinit();
    try std.testing.expectEqual(range_group, authority.value.binding().group_id);
    try std.testing.expectEqual(plan.value.primary_policy, authority.value.pending.primary_policy);
    try std.testing.expectEqualStrings(next.logical_name, authority.value.pending.definition.policy.table);
}
