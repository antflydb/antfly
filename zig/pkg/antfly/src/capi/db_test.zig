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

//! Integration coverage for public handles and private server owners.
const public = @import("antfly_local_sources").capi_db;
const server_api = @import("server_owner.zig");
const shared = @import("antfly_local_sources").capi_handles;
const antfly = server_api.antfly;
const storage_root = server_api.storage_root;
const replication_ingress = server_api.replication_ingress;
const std = shared.std;
const builtin = shared.builtin;
const local_write = shared.local_write;
const raft_engine = server_api.raft_engine;
const TestDirectory = public.TestDirectory;
const TestDirectoryType = public.TestDirectoryType;
const vector_mod = public.vector_mod;
const capi = shared.capi;
const ApiTypes = public.ApiTypes;
const search_wire = public.search_wire;
const kernel_owner_abi = shared.kernel_owner_abi;
const kernel_error_identity = server_api.kernel_error_identity;
const remote_content_services = server_api.kernel_runtime_services;
const local_query_client = shared.local_query_client;
const capi_build_options = shared.capi_build_options;
const kernel_wal_owner = server_api.kernel_wal_owner;
const storageWalOpen = server_api.storageWalOpen;
const storageWalClose = server_api.storageWalClose;
const storageWalAppend = server_api.storageWalAppend;
const storageWalAppendIdempotent = server_api.storageWalAppendIdempotent;
const storageWalSync = server_api.storageWalSync;
const storageWalTruncatePrefix = server_api.storageWalTruncatePrefix;
const storageWalTruncateSuffix = server_api.storageWalTruncateSuffix;
const storageWalIterate = server_api.storageWalIterate;
const storageWalRead = server_api.storageWalRead;
const storageWalStatsSnapshot = server_api.storageWalStatsSnapshot;
const storageWalLastLsn = server_api.storageWalLastLsn;
const db_mod = shared.db_mod;
const backend_types = server_api.backend_types;
const raft_mod = server_api.raft_mod;
const read_consistency = shared.read_consistency;
const hbc = public.hbc;
const graph_mod = public.graph_mod;
const traversal_mod = public.traversal_mod;
const paths_mod = public.paths_mod;
const graph_query_mod = public.graph_query_mod;
const graph_pattern_mod = public.graph_pattern_mod;
const hot_standby_seed_activation = server_api.hot_standby_seed_activation;
const transactions_mod = shared.transactions_mod;
const aggregations_mod = shared.aggregations_mod;
const aggregations_contract = server_api.aggregations_contract;
const search_agg_mod = shared.search_agg_mod;
const geo_mod = shared.geo_mod;
const lite_backend = shared.lite_backend;
const lite_restore_staging = public.lite_restore_staging;
const portable_backup = public.portable_backup;
const batch_api = shared.batch_api;
const query_api = shared.query_api;
const tables_api = shared.tables_api;
const table_reads_api = shared.table_reads_api;
const runtime_status = server_api.runtime_status;
const shard_state_store = server_api.shard_state_store;
const data_raft_apply = server_api.data_raft_apply;
const metadata_raft_apply = server_api.metadata_raft_apply;
const metadata_table_manager = server_api.metadata_table_manager;
const metadata_table_provisioner = server_api.metadata_table_provisioner;
const data_raft_projection_wire = server_api.data_raft_projection_wire;
const backups_api = server_api.backups_api;
const backup_restore = server_api.backup_restore;
const common_config = server_api.common_config;
const common_secrets = server_api.common_secrets;
const scraping = server_api.scraping;
const inference_provider = shared.inference_provider;
const managed_embedder = shared.managed_embedder;
const raft_catalog = server_api.raft_catalog;
const indexes_api = public.indexes_api;
const Allocator = shared.Allocator;
const abi_version = shared.abi_version;
const kernel_runtime_services = server_api.kernel_runtime_services;
const StorageOwnerContext = server_api.StorageOwnerContext;
const SystemStoreHandle = server_api.SystemStoreHandle;
const SystemReadTxnHandle = server_api.SystemReadTxnHandle;
const SystemCurrentScanTxnHandle = server_api.SystemCurrentScanTxnHandle;
const SystemWriteTxnHandle = server_api.SystemWriteTxnHandle;
const SystemCursorHandle = server_api.SystemCursorHandle;
const DataApplyStoreHandle = server_api.DataApplyStoreHandle;
const MetadataApplyStoreHandle = server_api.MetadataApplyStoreHandle;
const MetadataPreparedSnapshotHandle = server_api.MetadataPreparedSnapshotHandle;
const MetadataListenerBridge = server_api.MetadataListenerBridge;
const DataApplyGroupTransitionHandle = server_api.DataApplyGroupTransitionHandle;
const DataApplyPreparedSnapshotHandle = server_api.DataApplyPreparedSnapshotHandle;
const StorageOwnerTransactionRecovery = server_api.StorageOwnerTransactionRecovery;
const StorageOwnerRuntimeHooks = server_api.StorageOwnerRuntimeHooks;
const monotonicNowNs = public.monotonicNowNs;
const Handle = shared.Handle;
const StorageSnapshot = server_api.StorageSnapshot;
const startLiteEmbeddedInference = public.startLiteEmbeddedInference;
const stopLiteEmbeddedInference = shared.stopLiteEmbeddedInference;
const liteManagedEmbeddingIndexConfigJson = public.liteManagedEmbeddingIndexConfigJson;
const registerLiteIndexEnrichments = public.registerLiteIndexEnrichments;
const LiteCatalogRollback = public.LiteCatalogRollback;
const registerLiteIndexResolvers = public.registerLiteIndexResolvers;
const needsDefaultEmbeddingField = public.needsDefaultEmbeddingField;
const litePhysicalIndexConfigJson = public.litePhysicalIndexConfigJson;
const liteMergedIndexesJsonAlloc = public.liteMergedIndexesJsonAlloc;
const liteEnrichmentCatalogEntryJsonAlloc = public.liteEnrichmentCatalogEntryJsonAlloc;
const refreshLiteManagedEmbeddingRuntime = public.refreshLiteManagedEmbeddingRuntime;
const closeHandle = shared.closeHandle;
const liteOpenModeCanWrite = shared.liteOpenModeCanWrite;
const currentIdentityReadGenerationForHandle = shared.currentIdentityReadGenerationForHandle;
const stampSearchRequestIdentityGeneration = shared.stampSearchRequestIdentityGeneration;
const stamped_generation_optimistic_attempts = public.stamped_generation_optimistic_attempts;
const runAtStampedGeneration = public.runAtStampedGeneration;
const StampedGenerationOptions = public.StampedGenerationOptions;
const runAtStampedGenerationWithOptions = public.runAtStampedGenerationWithOptions;
const LocalSearchQuery = public.LocalSearchQuery;
const executeLocalSearch = public.executeLocalSearch;
const cancellationTokenRequested = public.cancellationTokenRequested;
const ReadableLeaseHookFn = shared.ReadableLeaseHookFn;
const ReadableLeaseHook = shared.ReadableLeaseHook;
const localInferenceRuntimeAvailable = public.localInferenceRuntimeAvailable;
const asHandle = shared.asHandle;
const HandleRegistryOf = shared.HandleRegistryOf;
const HandleRegistry = shared.HandleRegistry;
const handle_registry = &shared.handle_registry;
const publishHandle = public.publishHandle;
const closeHandleId = shared.closeHandleId;
const HandleAccess = public.HandleAccess;
const HandleGuard = public.HandleGuard;
const handleLockIo = shared.handleLockIo;
const enterHandle = public.enterHandle;
const beginWithIdAndParticipants = public.beginWithIdAndParticipants;
const writeIntentsInternal = public.writeIntentsInternal;
const batchInternal = public.batchInternal;
const dupBytes = shared.dupBytes;
const stringifyJson = public.stringifyJson;
const dupBase64 = public.dupBase64;
const decodeBase64Alloc = public.decodeBase64Alloc;
const parseEnrichmentKind = public.parseEnrichmentKind;
const graphFreeEdges = public.graphFreeEdges;
const traversalFreeResults = public.traversalFreeResults;
const JsonRange = public.JsonRange;
const JsonSplitState = public.JsonSplitState;
const JsonSplitDeltaWrite = public.JsonSplitDeltaWrite;
const JsonSplitDeltaEntry = public.JsonSplitDeltaEntry;
const JsonIndexConfig = public.JsonIndexConfig;
const JsonScanHash = public.JsonScanHash;
const JsonScanDocument = public.JsonScanDocument;
const JsonScanResult = public.JsonScanResult;
const JsonDBStats = public.JsonDBStats;
const JsonDBIndexStats = public.JsonDBIndexStats;
const JsonEnrichmentStats = public.JsonEnrichmentStats;
const JsonTTLCleanupStats = public.JsonTTLCleanupStats;
const JsonTransactionRecoveryStats = public.JsonTransactionRecoveryStats;
const JsonTextMergeStats = public.JsonTextMergeStats;
const JsonChunkHit = public.JsonChunkHit;
const JsonSearchHit = public.JsonSearchHit;
const JsonSearchResult = public.JsonSearchResult;
const JsonAggregateHitsRequest = public.JsonAggregateHitsRequest;
const JsonGraphNodeSelectorRequest = public.JsonGraphNodeSelectorRequest;
const JsonGraphQueryRequest = public.JsonGraphQueryRequest;
const JsonNamedGraphInputSetRequest = public.JsonNamedGraphInputSetRequest;
const JsonGraphSearchResult = public.JsonGraphSearchResult;
const JsonSearchAggregationRequest = shared.JsonSearchAggregationRequest;
const JsonNumericRangeRequest = shared.JsonNumericRangeRequest;
const JsonDateRangeRequest = shared.JsonDateRangeRequest;
const JsonDistanceRangeRequest = shared.JsonDistanceRangeRequest;
const JsonSearchAggregationBucket = shared.JsonSearchAggregationBucket;
const JsonSearchAggregationResult = shared.JsonSearchAggregationResult;
const toAggregationRequest = public.toAggregationRequest;
const freeAggregationRequests = shared.freeAggregationRequests;
const toJsonAggregationResults = public.toJsonAggregationResults;
const artifactKindLabel = public.artifactKindLabel;
const JsonArtifactSourceRef = public.JsonArtifactSourceRef;
const JsonArtifactRef = public.JsonArtifactRef;
const JsonArtifactWrite = public.JsonArtifactWrite;
const JsonDenseEnrichmentWrite = public.JsonDenseEnrichmentWrite;
const JsonSparseEnrichmentWrite = public.JsonSparseEnrichmentWrite;
const JsonGraphWrite = public.JsonGraphWrite;
const JsonDocumentEnrichmentWrite = public.JsonDocumentEnrichmentWrite;
const JsonExtractEnrichmentsResult = public.JsonExtractEnrichmentsResult;
const JsonComputeEnrichmentsResult = public.JsonComputeEnrichmentsResult;
const buildJsonExtractEnrichmentsResult = public.buildJsonExtractEnrichmentsResult;
const buildJsonComputeEnrichmentsResult = public.buildJsonComputeEnrichmentsResult;
const freeOwnedBatchWrites = public.freeOwnedBatchWrites;
const decodeBatchWritesRequest = public.decodeBatchWritesRequest;
const JsonEdge = public.JsonEdge;
const JsonTraversalResult = public.JsonTraversalResult;
const JsonPathEdge = public.JsonPathEdge;
const JsonPath = public.JsonPath;
const JsonPatternBinding = public.JsonPatternBinding;
const JsonPatternMatch = public.JsonPatternMatch;
const JsonGraphNode = public.JsonGraphNode;
const antfly_db_open = public.antfly_db_open;
const asStorageOwnerContext = server_api.asStorageOwnerContext;
const storageOwnerContextCreate = server_api.storageOwnerContextCreate;
const storageOwnerContextCreateWithRuntime = server_api.storageOwnerContextCreateWithRuntime;
const createStorageOwnerContext = server_api.createStorageOwnerContext;
const storageOwnerContextDestroy = server_api.storageOwnerContextDestroy;
const storageContextAttachInferenceProvider = server_api.storageContextAttachInferenceProvider;
const storageOwnerContextConfigureSecrets = server_api.storageOwnerContextConfigureSecrets;
const storageOwnerContextConfigureRemoteContentSecurity = server_api.storageOwnerContextConfigureRemoteContentSecurity;
const storageOwnerContextCacheKindStats = server_api.storageOwnerContextCacheKindStats;
const storageOwnerContextMetrics = server_api.storageOwnerContextMetrics;

test "storage owner runtime status enforces standalone Lite file key enrollment" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key);
    const path = try std.fs.path.join(a, &.{ std.fs.path.dirname(key).?, "rows.aflite" });
    defer a.free(path);
    const request: kernel_runtime_services.Request = .{
        .context = .{ .storage_kind = .lite, .storage_path = .fromSlice(path) },
        .lite_file_keyring = .fromSlice(key),
    };
    var ptr: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreateWithRuntime(&request, &ptr));
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(ptr));
    // Even a current caller claiming the V1 layout cannot make the owner
    // inspect its optional V2 keyring or silently adopt this encrypted file.
    var previous = request;
    previous.version = 1;
    try std.testing.expect(storageOwnerContextCreateWithRuntime(&previous, &ptr) != .ok);
    try std.testing.expectEqual(null, ptr);
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreateWithRuntime(&request, &ptr));
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(ptr));
    var malformed = request;
    malformed.lite_file_keyring.ptr = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, storageOwnerContextCreateWithRuntime(&malformed, &ptr));
    try std.testing.expectEqual(null, ptr);
    malformed.lite_file_keyring = .{ .ptr = key.ptr, .len = 0 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, storageOwnerContextCreateWithRuntime(&malformed, &ptr));
    try std.testing.expectEqual(null, ptr);
}

test "storage owner context generates independent native relation execution epochs" {
    var first: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &first));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(first)) catch unreachable;
    var second: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &second));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(second)) catch unreachable;
    var a: kernel_owner_abi.ContextMetricsResult = .{};
    var b: kernel_owner_abi.ContextMetricsResult = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextMetrics(first, &a));
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextMetrics(second, &b));
    try std.testing.expect(!std.mem.allEqual(u8, &a.execution_instance, 0));
    try std.testing.expect(!std.mem.eql(u8, &a.execution_instance, &b.execution_instance));
    const first_epoch = a.execution_instance;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextMetrics(first, &a));
    try std.testing.expectEqualDeep(first_epoch, a.execution_instance);
    var observed: kernel_owner_abi.RelationLifetimeContextResult = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextRelationLifetime(first, &.{ .execution_instance = first_epoch }, &observed));
    try std.testing.expectEqual(@as(u8, 0), observed.admission_closed);
    try std.testing.expect(std.mem.allEqual(u8, &observed.clean_digest, 0));
    try std.testing.expect(server_api.storageOwnerContextRelationLifetime(first, &.{ .action = .begin_drain, .execution_instance = b.execution_instance }, &observed) != .ok);
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextRelationLifetime(first, &.{ .action = .begin_drain, .execution_instance = first_epoch }, &observed));
    try std.testing.expectEqual(@as(u8, 1), observed.admission_closed);
    try std.testing.expect(!std.mem.allEqual(u8, &observed.clean_digest, 0));
    const clean = observed.clean_digest;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextRelationLifetime(first, &.{ .execution_instance = first_epoch }, &observed));
    try std.testing.expectEqualDeep(clean, observed.clean_digest);
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextRelationLifetime(second, &.{ .execution_instance = b.execution_instance }, &observed));
    try std.testing.expectEqual(@as(u8, 0), observed.admission_closed);
}
const storageOwnerContextInvalidateCaches = server_api.storageOwnerContextInvalidateCaches;
const asSystemStore = server_api.asSystemStore;
const asSystemReadTxn = server_api.asSystemReadTxn;
const asSystemCurrentScanTxn = server_api.asSystemCurrentScanTxn;
const asSystemWriteTxn = server_api.asSystemWriteTxn;
const asSystemCursor = server_api.asSystemCursor;
const storageContextSystemStoreOpen = server_api.storageContextSystemStoreOpen;
const storageSystemStoreClose = server_api.storageSystemStoreClose;
const storageSystemStoreSync = server_api.storageSystemStoreSync;
const storageSystemStoreBeginRead = server_api.storageSystemStoreBeginRead;
const storageSystemStoreBeginCurrentScan = server_api.storageSystemStoreBeginCurrentScan;
const storageSystemStoreBeginWrite = server_api.storageSystemStoreBeginWrite;
const storageSystemReadGet = server_api.storageSystemReadGet;
const storageSystemReadOpenCursor = server_api.storageSystemReadOpenCursor;
const storageSystemReadAbort = server_api.storageSystemReadAbort;
const storageSystemCurrentScanOpenCursor = server_api.storageSystemCurrentScanOpenCursor;
const storageSystemCurrentScanAbort = server_api.storageSystemCurrentScanAbort;
const storageSystemWriteGet = server_api.storageSystemWriteGet;
const storageSystemWritePut = server_api.storageSystemWritePut;
const storageSystemWriteDelete = server_api.storageSystemWriteDelete;
const storageSystemWriteOpenCursor = server_api.storageSystemWriteOpenCursor;
const storageSystemWriteCommit = server_api.storageSystemWriteCommit;
const storageSystemWriteAbort = server_api.storageSystemWriteAbort;
const storageSystemCursorMove = server_api.storageSystemCursorMove;
const storageSystemCursorClose = server_api.storageSystemCursorClose;
const contextLiteBackend = server_api.contextLiteBackend;
const storageContextLiteAdoptionProbe = server_api.storageContextLiteAdoptionProbe;
const storageContextLiteAdoptAndVerify = server_api.storageContextLiteAdoptAndVerify;
const storageContextLiteMarkStandalone = server_api.storageContextLiteMarkStandalone;
const storageContextMaintenanceStatus = server_api.storageContextMaintenanceStatus;
const storageContextMaintenanceRun = server_api.storageContextMaintenanceRun;
const asDataApplyStore = server_api.asDataApplyStore;
const asMetadataApplyStore = server_api.asMetadataApplyStore;
const asMetadataPreparedSnapshot = server_api.asMetadataPreparedSnapshot;
const asDataApplyGroupTransition = server_api.asDataApplyGroupTransition;
const asDataApplyPreparedSnapshot = server_api.asDataApplyPreparedSnapshot;
const metadataProjectionJson = server_api.metadataProjectionJson;
const metadataProjectionStatusFromError = server_api.metadataProjectionStatusFromError;
const metadataApplyStoreOpen = server_api.metadataApplyStoreOpen;
const metadataApplyStoreClose = server_api.metadataApplyStoreClose;
const metadataApplyStoreApplyBatch = server_api.metadataApplyStoreApplyBatch;
const metadataApplyStoreBuildSnapshot = server_api.metadataApplyStoreBuildSnapshot;
const metadataApplyStoreInstallSnapshot = server_api.metadataApplyStoreInstallSnapshot;
const metadataApplyStorePrepareSnapshot = server_api.metadataApplyStorePrepareSnapshot;
const metadataApplyPreparedSnapshotMaterialize = server_api.metadataApplyPreparedSnapshotMaterialize;
const metadataApplyPreparedSnapshotCancel = server_api.metadataApplyPreparedSnapshotCancel;
const metadataApplyPreparedSnapshotDestroy = server_api.metadataApplyPreparedSnapshotDestroy;
const metadataApplyStoreAddListeners = server_api.metadataApplyStoreAddListeners;
const metadataApplyStoreRemoveListeners = server_api.metadataApplyStoreRemoveListeners;
const metadataApplyStoreBindHotStandby = server_api.metadataApplyStoreBindHotStandby;
const metadataApplyStoreProjection = server_api.metadataApplyStoreProjection;
const metadataReconcileReplicaRoot = server_api.metadataReconcileReplicaRoot;
const dataApplyStoreOpen = server_api.dataApplyStoreOpen;
const dataApplyStoreClose = server_api.dataApplyStoreClose;
const dataApplyStoreApplyBatch = server_api.dataApplyStoreApplyBatch;
const dataApplyStoreBuildSnapshot = server_api.dataApplyStoreBuildSnapshot;
const dataApplyStoreInstallSnapshot = server_api.dataApplyStoreInstallSnapshot;
const dataApplyStorePrepareSnapshot = server_api.dataApplyStorePrepareSnapshot;
const dataApplyPreparedSnapshotMaterialize = server_api.dataApplyPreparedSnapshotMaterialize;
const dataApplyPreparedSnapshotCancel = server_api.dataApplyPreparedSnapshotCancel;
const dataApplyPreparedSnapshotDestroy = server_api.dataApplyPreparedSnapshotDestroy;
const dataApplyStoreLatest = server_api.dataApplyStoreLatest;
const dataApplyStoreLatestForTransition = server_api.dataApplyStoreLatestForTransition;
const dataApplyStoreRaftBatchProtocolVersion = server_api.dataApplyStoreRaftBatchProtocolVersion;
const dataApplyStoreProjection = server_api.dataApplyStoreProjection;
const dataApplyStoreReconcileOwner = server_api.dataApplyStoreReconcileOwner;
const dataApplyLatestResult = server_api.dataApplyLatestResult;
const dataApplyExpectedBatch = server_api.dataApplyExpectedBatch;
const dataApplyStoreRetainGroups = server_api.dataApplyStoreRetainGroups;
const dataApplyStoreBeginGroupTransition = server_api.dataApplyStoreBeginGroupTransition;
const dataApplyStoreCommitGroupTransition = server_api.dataApplyStoreCommitGroupTransition;
const dataApplyStoreAbortGroupTransition = server_api.dataApplyStoreAbortGroupTransition;
const dataApplyStoreDestroyGroupTransition = server_api.dataApplyStoreDestroyGroupTransition;
const releaseBorrowedTransitionOwner = server_api.releaseBorrowedTransitionOwner;
const validateLocalTransitionOwner = server_api.validateLocalTransitionOwner;
const localTransitionIdentity = server_api.localTransitionIdentity;
const localTransitionSplitResult = server_api.localTransitionSplitResult;
const localTransitionMergeResult = server_api.localTransitionMergeResult;
const storageOwnerLocalTransition = server_api.storageOwnerLocalTransition;
const storageOwnerTargetAdvanced = server_api.storageOwnerTargetAdvanced;
const storageOwnerOpen = server_api.storageOwnerOpen;
const storageOwnerClose = server_api.storageOwnerClose;
const storageOwnerConfigure = server_api.storageOwnerConfigure;
const OwnerRepairControls = server_api.OwnerRepairControls;
const storageOwnerReconcile = server_api.storageOwnerReconcile;
const storageOwnerPreflightWriteAdmission = server_api.storageOwnerPreflightWriteAdmission;
const storageOwnerFindMedianKey = server_api.storageOwnerFindMedianKey;
const StorageOwnerBulkCallbacks = server_api.StorageOwnerBulkCallbacks;
const storageOwnerBulkBegin = server_api.storageOwnerBulkBegin;
const storageOwnerBulkFinish = server_api.storageOwnerBulkFinish;
const storageOwnerBulkAbort = server_api.storageOwnerBulkAbort;
const storageOwnerOperationTableName = server_api.storageOwnerOperationTableName;
const storageHotStandbySeedFailure = server_api.storageHotStandbySeedFailure;
const validateHotStandbySeedRequest = server_api.validateHotStandbySeedRequest;
const storageHotStandbySeedActivateJson = server_api.storageHotStandbySeedActivateJson;
const storageHotStandbySeedValidateJson = server_api.storageHotStandbySeedValidateJson;
const storageHotStandbySeedPruneJson = server_api.storageHotStandbySeedPruneJson;
const StorageOwnerDocumentChildRangeDispatch = server_api.StorageOwnerDocumentChildRangeDispatch;
const StorageOwnerCommittedBatchEffects = server_api.StorageOwnerCommittedBatchEffects;
const storageOwnerCallbackStatusToError = server_api.storageOwnerCallbackStatusToError;
const storageOwnerTableName = server_api.storageOwnerTableName;
const storageOwnerBatchJson = server_api.storageOwnerBatchJson;
const storageOwnerReplicatedBatchJson = server_api.storageOwnerReplicatedBatchJson;
const storageOwnerReplicatedBatchAtRaftEntryJson = server_api.storageOwnerReplicatedBatchAtRaftEntryJson;
const storageOwnerNativeFkGenerationControlJson = server_api.storageOwnerNativeFkGenerationControlJson;
const storageOwnerNativeInitialChildControlJson = server_api.storageOwnerNativeInitialChildControlJson;
const storageOwnerTransactionStatus = server_api.storageOwnerTransactionStatus;
const storageOwnerWaitForSync = server_api.storageOwnerWaitForSync;
const storageOwnerApplyHotStandbyReplicationRecord = server_api.storageOwnerApplyHotStandbyReplicationRecord;
const backup_pin_diagnostic_gate = server_api.backup_pin_diagnostic_gate;
const storageOwnerOnlineMergeIoJson = server_api.storageOwnerOnlineMergeIoJson;
const storageOwnerSourceArtifactJson = server_api.storageOwnerSourceArtifactJson;
const storageOwnerSourcePinPublicationJson = server_api.storageOwnerSourcePinPublicationJson;
const storageOwnerBackupPinControlJson = server_api.storageOwnerBackupPinControlJson;
const storageBackupPinReclaimJson = server_api.storageBackupPinReclaimJson;
const storageOwnerBackupJson = server_api.storageOwnerBackupJson;
const RestoreRequestScope = server_api.RestoreRequestScope;
const prepareStorageRestore = server_api.prepareStorageRestore;
const storageRestorePrepare = server_api.storageRestorePrepare;
const storageRestoreReconcile = server_api.storageRestoreReconcile;
const storageRestoreApplyBootstrap = server_api.storageRestoreApplyBootstrap;
const storageOwnerRestoreRepair = server_api.storageOwnerRestoreRepair;
const prepareStorageSnapshot = server_api.prepareStorageSnapshot;
const prepareNativeStorageSnapshot = server_api.prepareNativeStorageSnapshot;
const NativeSnapshotCapture = server_api.NativeSnapshotCapture;
const storageOwnerSnapshotCapture = server_api.storageOwnerSnapshotCapture;
const storageSnapshotCaptureDestroy = server_api.storageSnapshotCaptureDestroy;
const dataApplyPreparedSnapshotAttachNative = server_api.dataApplyPreparedSnapshotAttachNative;
const storageSnapshotCaptureBindLease = server_api.storageSnapshotCaptureBindLease;
const dataApplyPreparedSnapshotRequiresNative = server_api.dataApplyPreparedSnapshotRequiresNative;
const storageSnapshotPrepare = server_api.storageSnapshotPrepare;
const storageSnapshotPublishPrepared = server_api.storageSnapshotPublishPrepared;
const storageSnapshotPromote = server_api.storageSnapshotPromote;
const storageSnapshotCommit = server_api.storageSnapshotCommit;
const storageSnapshotRollback = server_api.storageSnapshotRollback;
const storageSnapshotDestroy = server_api.storageSnapshotDestroy;
const batchStorageKernelJson = server_api.batchStorageKernelJson;
const replicatedBatchStorageKernelJson = server_api.replicatedBatchStorageKernelJson;
const replicatedBatchStorageKernelJsonAtRaftEntry = server_api.replicatedBatchStorageKernelJsonAtRaftEntry;
const storageOwnerQueryJson = server_api.storageOwnerQueryJson;
const storageOwnerLookupJson = server_api.storageOwnerLookupJson;
const storageOwnerRelationalReadProvider = server_api.storageOwnerRelationalReadProvider;
const StorageRelationalRead = server_api.StorageRelationalRead;
const storageOwnerScanStream = server_api.storageOwnerScanStream;
const storageOwnerScanNdjson = server_api.storageOwnerScanNdjson;
const storageOwnerGraphMetricMaintenanceJson = server_api.storageOwnerGraphMetricMaintenanceJson;
const storageOwnerPreflightJson = server_api.storageOwnerPreflightJson;
const storageOwnerTextStatsJson = server_api.storageOwnerTextStatsJson;
const storageOwnerAlgebraicPartialsJson = server_api.storageOwnerAlgebraicPartialsJson;
const executeStorageOwnerCompiledQueryOperation = server_api.executeStorageOwnerCompiledQueryOperation;
const storageAggregateJson = server_api.storageAggregateJson;
const storageOwnerGraphExpandJson = server_api.storageOwnerGraphExpandJson;
const storageOwnerGraphHydrateJson = server_api.storageOwnerGraphHydrateJson;
const storageOwnerGraphEdgesJson = server_api.storageOwnerGraphEdgesJson;
const executeStorageOwnerCompiledGraph = server_api.executeStorageOwnerCompiledGraph;
const storageOwnerDocumentArtifactManifestJson = server_api.storageOwnerDocumentArtifactManifestJson;
const storageOwnerDocumentArtifactManifestsJson = server_api.storageOwnerDocumentArtifactManifestsJson;
const StorageOwnerArtifactCancellation = server_api.StorageOwnerArtifactCancellation;
const storageOwnerArtifactJsonResponse = server_api.storageOwnerArtifactJsonResponse;
const storageOwnerVectorMigrationJson = server_api.storageOwnerVectorMigrationJson;
const storageOwnerArtifactOperationJson = server_api.storageOwnerArtifactOperationJson;
const storageOwnerRuntimeStatusJson = server_api.storageOwnerRuntimeStatusJson;
const StorageOwnerObservationCancellation = server_api.StorageOwnerObservationCancellation;
const storageOwnerObservedDynamicFieldCapabilitySetsJson = server_api.storageOwnerObservedDynamicFieldCapabilitySetsJson;
const storageOwnerRestoreStateJson = server_api.storageOwnerRestoreStateJson;
const storageOwnerTextMemoryJson = server_api.storageOwnerTextMemoryJson;
const storageOwnerMaintenance = server_api.storageOwnerMaintenance;
const storageOwnerBufferDestroy = server_api.storageOwnerBufferDestroy;
const storageOwnerStatusFromError = server_api.storageOwnerStatusFromError;
const openDefaultDirectoryHandle = public.openDefaultDirectoryHandle;
const antfly_db_close = public.antfly_db_close;
const antfly_threading_mode = public.antfly_threading_mode;
const antfly_abi_version = public.antfly_abi_version;
const antfly_open_options_size = public.antfly_open_options_size;
const antfly_error_code_name = public.antfly_error_code_name;
const antfly_error_code_description = public.antfly_error_code_description;
const antfly_open_options_init = public.antfly_open_options_init;
const open_known_flags = public.open_known_flags;
const StorageKind = public.StorageKind;
const LiteResolvedOpenOptions = public.LiteResolvedOpenOptions;
const optionFieldType = public.optionFieldType;
const optionHasField = public.optionHasField;
const optionFieldPresent = public.optionFieldPresent;
const readOptionField = public.readOptionField;
const validateOpenOptionsReserved = public.validateOpenOptionsReserved;
const openModeFromU32 = public.openModeFromU32;
const profileFromU32 = public.profileFromU32;
const validateResolvedOpenOptions = public.validateResolvedOpenOptions;
const resolveOpenOptions = public.resolveOpenOptions;
const openLiteHandle = public.openLiteHandle;
const openLiteHandleAlloc = public.openLiteHandleAlloc;
const HostLiteOpenOptions = public.HostLiteOpenOptions;
const openLiteHandleWithRuntime = public.openLiteHandleWithRuntime;
const closeLiteRuntimeHandle = public.closeLiteRuntimeHandle;
const openLiteHandleAllocWithRuntime = public.openLiteHandleAllocWithRuntime;
const dbOpenOptionsFromResolved = public.dbOpenOptionsFromResolved;
const openDirectoryHandle = public.openDirectoryHandle;
const openDirectoryHandleAlloc = public.openDirectoryHandleAlloc;
const openGenericHandle = public.openGenericHandle;
const openGenericHandleOnce = public.openGenericHandleOnce;
const cStringSpan = public.cStringSpan;
const antfly_db_open_with_options = public.antfly_db_open_with_options;
const antfly_db_create_with_options = public.antfly_db_create_with_options;
const antfly_lite_open = public.antfly_lite_open;
const antfly_lite_create = public.antfly_lite_create;
const antfly_lite_open_hosted = public.antfly_lite_open_hosted;
const antfly_lite_create_hosted = public.antfly_lite_create_hosted;
const antfly_lite_open_readonly = public.antfly_lite_open_readonly;
const antfly_lite_open_status_only = public.antfly_lite_open_status_only;
const resetOutBuffer = public.resetOutBuffer;
const antfly_db_capabilities_json = public.antfly_db_capabilities_json;
const directory_storage_status = public.directory_storage_status;
const antfly_db_status_json = public.antfly_db_status_json;
const antfly_db_backup = public.antfly_db_backup;
const antfly_db_import_backup = public.antfly_db_import_backup;
const RestoreReport = public.RestoreReport;
const restoreFormatName = public.restoreFormatName;
const antfly_restore_backup_json = public.antfly_restore_backup_json;
const antfly_restore_backup_file_json = public.antfly_restore_backup_file_json;
const antfly_lite_check_json = public.antfly_lite_check_json;
const antfly_lite_check_file_json = public.antfly_lite_check_file_json;
const antfly_lite_copy_stable_snapshot_json = public.antfly_lite_copy_stable_snapshot_json;
const antfly_lite_copy_stable_snapshot_file_json = public.antfly_lite_copy_stable_snapshot_file_json;
const LiteCompactReport = public.LiteCompactReport;
const prepareLiteCompact = public.prepareLiteCompact;
const antfly_lite_compact_json = public.antfly_lite_compact_json;
const antfly_lite_vacuum_json = public.antfly_lite_vacuum_json;
const LiteReplayGeneratedEnrichmentsReport = public.LiteReplayGeneratedEnrichmentsReport;
const antfly_db_replay_generated_enrichments_json = public.antfly_db_replay_generated_enrichments_json;
const restorePortableBackupToLiteFileWithRuntime = public.restorePortableBackupToLiteFileWithRuntime;
const restorePortableBackupToLiteFile = public.restorePortableBackupToLiteFile;
const restorePortableBackupToDirectory = public.restorePortableBackupToDirectory;
const restorePortableBackupPathToDirectory = public.restorePortableBackupPathToDirectory;
const restorePortableBackupPathToLiteFile = public.restorePortableBackupPathToLiteFile;
const restorePortableSourceToLiteFile = public.restorePortableSourceToLiteFile;
const capiPathExists = public.capiPathExists;
const capiDeleteFileIfExists = public.capiDeleteFileIfExists;
const capiRenameFilePath = public.capiRenameFilePath;
const capiDeleteFilePath = public.capiDeleteFilePath;
const antfly_db_set_readable_lease_hook = public.antfly_db_set_readable_lease_hook;
const freeRawBuffer = shared.freeRawBuffer;
const antfly_buffer_free = public.antfly_buffer_free;
const wipeBufferBytes = public.wipeBufferBytes;
const antfly_buffer_free_zero = public.antfly_buffer_free_zero;
const antfly_dense_search_result_free = public.antfly_dense_search_result_free;
const antfly_packed_dense_search_result_free = public.antfly_packed_dense_search_result_free;
const packDenseHits = public.packDenseHits;
const DenseOwnedResult = public.DenseOwnedResult;
const DenseOwnedProfile = public.DenseOwnedProfile;
const DenseResolvedHit = public.DenseResolvedHit;
const DenseResolvedHits = public.DenseResolvedHits;
const DenseWireOwnedProfile = public.DenseWireOwnedProfile;
const resolveDenseHitsFromProfiled = public.resolveDenseHitsFromProfiled;
const packResolvedDenseHits = public.packResolvedDenseHits;
const encodeResolvedDenseWireResponse = public.encodeResolvedDenseWireResponse;
const searchDensePackedFast = public.searchDensePackedFast;
const searchDenseWireFast = public.searchDenseWireFast;
const searchDenseWireOwnedProfiled = public.searchDenseWireOwnedProfiled;
const searchDenseOwned = public.searchDenseOwned;
const searchDenseOwnedProfiled = public.searchDenseOwnedProfiled;
const searchTextMatchOwned = public.searchTextMatchOwned;
const searchTextTermOwned = public.searchTextTermOwned;
const searchTextMatchPhraseOwned = public.searchTextMatchPhraseOwned;
const searchTextOwned = public.searchTextOwned;
const antfly_scan_hash_result_free = public.antfly_scan_hash_result_free;
const antfly_db_begin_transaction_with_id = public.antfly_db_begin_transaction_with_id;
const antfly_db_write_transaction = public.antfly_db_write_transaction;
const antfly_db_batch = public.antfly_db_batch;
const antfly_db_batch_json = public.antfly_db_batch_json;
const antfly_db_resolve_intents = public.antfly_db_resolve_intents;
const antfly_db_get_transaction_status = public.antfly_db_get_transaction_status;
const antfly_db_get_commit_version = public.antfly_db_get_commit_version;
const antfly_db_get_timestamp = public.antfly_db_get_timestamp;
const antfly_db_lookup_json = public.antfly_db_lookup_json;
const antfly_db_get_raw = public.antfly_db_get_raw;
const antfly_db_lookup_artifact_json = public.antfly_db_lookup_artifact_json;
const antfly_decode_artifact_id_json = public.antfly_decode_artifact_id_json;
const antfly_db_get_schema_json = public.antfly_db_get_schema_json;
const antfly_db_set_schema_json = public.antfly_db_set_schema_json;
const antfly_db_run_until_idle = public.antfly_db_run_until_idle;
const antfly_db_run_until_idle_json = public.antfly_db_run_until_idle_json;
const writeRunUntilIdleNoProgressDiagnosticIfAny = public.writeRunUntilIdleNoProgressDiagnosticIfAny;
const antfly_db_pending_work_stats_json = public.antfly_db_pending_work_stats_json;
const antflyDbExtractEnrichmentsJson = public.antflyDbExtractEnrichmentsJson;
const antflyDbComputeEnrichmentsJson = public.antflyDbComputeEnrichmentsJson;
const antfly_db_update_range = public.antfly_db_update_range;
const antfly_db_get_range_json = public.antfly_db_get_range_json;
const antfly_db_get_split_state_json = public.antfly_db_get_split_state_json;
const antfly_db_set_split_state_json = public.antfly_db_set_split_state_json;
const antfly_db_clear_split_state = public.antfly_db_clear_split_state;
const antfly_db_get_split_delta_seq = public.antfly_db_get_split_delta_seq;
const antfly_db_get_split_delta_final_seq = public.antfly_db_get_split_delta_final_seq;
const antfly_db_set_split_delta_final_seq = public.antfly_db_set_split_delta_final_seq;
const antfly_db_clear_split_delta_final_seq = public.antfly_db_clear_split_delta_final_seq;
const antfly_db_list_split_delta_entries_after_json = public.antfly_db_list_split_delta_entries_after_json;
const antfly_db_clear_split_delta_entries = public.antfly_db_clear_split_delta_entries;
const antfly_db_list_indexes_json = public.antfly_db_list_indexes_json;
const antfly_db_list_enrichments_json = public.antfly_db_list_enrichments_json;
const antfly_db_scan_json = public.antfly_db_scan_json;
const antfly_db_scan_hashes = public.antfly_db_scan_hashes;
const antfly_db_stats_json = public.antfly_db_stats_json;
const dbStatsJsonAlloc = public.dbStatsJsonAlloc;
const dbIndexStatsProjectionAlloc = public.dbIndexStatsProjectionAlloc;
const jsonDBStatsProjection = public.jsonDBStatsProjection;
const requestLooksLikePublicQueryJson = public.requestLooksLikePublicQueryJson;
const searchStorageKernelQueryJson = server_api.searchStorageKernelQueryJson;
const ownerQueryCancellation = server_api.ownerQueryCancellation;
const storageOwnerQueryFailure = server_api.storageOwnerQueryFailure;
const LiteSemanticResolver = public.LiteSemanticResolver;
const searchPublicQueryJson = public.searchPublicQueryJson;
const antfly_db_sql_json = public.antfly_db_sql_json;
const executeEmbeddedSql = public.executeEmbeddedSql;
const embeddedSqlUnknownReceipt = public.embeddedSqlUnknownReceipt;
const embeddedSqlCommitReceipt = public.embeddedSqlCommitReceipt;
const antfly_db_search_json = public.antfly_db_search_json;
const antfly_db_search_dense = public.antfly_db_search_dense;
const antfly_db_search_dense_profile = public.antfly_db_search_dense_profile;
const antfly_db_dense_noop = public.antfly_db_dense_noop;
const antfly_db_dense_fixed_packed_result = public.antfly_db_dense_fixed_packed_result;
const antfly_db_search_dense_wire = public.antfly_db_search_dense_wire;
const antfly_db_search_dense_wire_profile = public.antfly_db_search_dense_wire_profile;
const antfly_db_search_text_match = public.antfly_db_search_text_match;
const antfly_db_search_text_match_wire = public.antfly_db_search_text_match_wire;
const antfly_db_search_text_term_wire = public.antfly_db_search_text_term_wire;
const antfly_db_search_text_match_phrase_wire = public.antfly_db_search_text_match_phrase_wire;
const antfly_db_search_hits_json = public.antfly_db_search_hits_json;
const parseTextQueryJson = public.parseTextQueryJson;
const parseMinShouldJson = public.parseMinShouldJson;
const parseOptionalBoostJson = public.parseOptionalBoostJson;
const parseStringArrayJson = public.parseStringArrayJson;
const parseStringMatrixJson = public.parseStringMatrixJson;
const parseGeoPointJson = public.parseGeoPointJson;
const parseGeoPointArrayJson = public.parseGeoPointArrayJson;
const parseGeoShapePolygonsJson = public.parseGeoShapePolygonsJson;
const parseGeoShapeRelation = public.parseGeoShapeRelation;
const parseTextQueryArrayJson = public.parseTextQueryArrayJson;
const appendTextQueryArrayJson = public.appendTextQueryArrayJson;
const antfly_db_execute_graph_queries_json = public.antfly_db_execute_graph_queries_json;
const antfly_db_aggregate_hits_json = public.antfly_db_aggregate_hits_json;
const parseNamedGraphQueries = public.parseNamedGraphQueries;
const parseNamedGraphInputSets = public.parseNamedGraphInputSets;
const parseGraphQueryRequestOwned = public.parseGraphQueryRequestOwned;
const parseGraphNodeSelectorRequestOwned = public.parseGraphNodeSelectorRequestOwned;
const decodeGraphKeys = public.decodeGraphKeys;
const cloneGraphEdgeTypes = public.cloneGraphEdgeTypes;
const decodeGraphHitIds = public.decodeGraphHitIds;
const deinitOwnedNodeSelector = public.deinitOwnedNodeSelector;
const deinitOwnedGraphQuery = public.deinitOwnedGraphQuery;
const deinitOwnedNamedGraphQuery = public.deinitOwnedNamedGraphQuery;
const freeOwnedNamedGraphQueries = public.freeOwnedNamedGraphQueries;
const deinitOwnedNamedGraphInputSet = public.deinitOwnedNamedGraphInputSet;
const freeOwnedNamedGraphInputSets = public.freeOwnedNamedGraphInputSets;
const parseGraphDirection = public.parseGraphDirection;
const parseGraphWeightMode = public.parseGraphWeightMode;
const legacyGraphWeightBound = public.legacyGraphWeightBound;
const computeSearchAggregations = shared.computeSearchAggregations;
const computeSingleAggregation = shared.computeSingleAggregation;
const NumericMetricKind = shared.NumericMetricKind;
const computeNumericMetricAggregation = shared.computeNumericMetricAggregation;
const computeCardinalityAggregation = shared.computeCardinalityAggregation;
const computeTermsAggregation = shared.computeTermsAggregation;
const computeHistogramAggregation = shared.computeHistogramAggregation;
const computeDateHistogramAggregation = shared.computeDateHistogramAggregation;
const computeRangeAggregation = shared.computeRangeAggregation;
const matchesNumericRangeValue = shared.matchesNumericRangeValue;
const matchesDateRangeValue = shared.matchesDateRangeValue;
const matchesGeoDistanceValue = shared.matchesGeoDistanceValue;
const accumulateNumericJsonValue = shared.accumulateNumericJsonValue;
const collectCardinalityValues = shared.collectCardinalityValues;
const appendTermAggregationValuesZig = shared.appendTermAggregationValuesZig;
const jsonValueToTermKey = shared.jsonValueToTermKey;
const stringifyJsonValueCompact = shared.stringifyJsonValueCompact;
const distanceToMeters = shared.distanceToMeters;
const extractGeoPointFieldFromStoredJson = shared.extractGeoPointFieldFromStoredJson;
const jsonValueToF64 = shared.jsonValueToF64;
const fillHistogramBucketKeys = shared.fillHistogramBucketKeys;
const fillDateHistogramBucketKeys = shared.fillDateHistogramBucketKeys;
const nextDateHistogramBucketKey = shared.nextDateHistogramBucketKey;
const addCalendarMonths = shared.addCalendarMonths;
const addCalendarYears = shared.addCalendarYears;
const civilDateToBucketNs = shared.civilDateToBucketNs;
const extractNumericFieldFromStoredJson = shared.extractNumericFieldFromStoredJson;
const extractTimestampFieldFromStoredJson = shared.extractTimestampFieldFromStoredJson;
const parseDateInterval = shared.parseDateInterval;
const parseRfc3339ToNs = shared.parseRfc3339ToNs;
const daysFromCivil = shared.daysFromCivil;
const formatRfc3339Bucket = shared.formatRfc3339Bucket;
const civilFromDays = shared.civilFromDays;
const extractValueAtPath = shared.extractValueAtPath;
const antfly_db_add_index_json = public.antfly_db_add_index_json;
const antfly_db_delete_index = public.antfly_db_delete_index;
const antfly_db_add_enrichment_json = public.antfly_db_add_enrichment_json;
const antfly_db_delete_enrichment = public.antfly_db_delete_enrichment;
const antfly_db_get_edges_json = public.antfly_db_get_edges_json;
const antfly_db_traverse_edges_json = public.antfly_db_traverse_edges_json;
const antfly_db_get_neighbors_json = public.antfly_db_get_neighbors_json;
const antfly_db_find_shortest_path_json = public.antfly_db_find_shortest_path_json;
const antfly_db_find_k_shortest_paths_json = public.antfly_db_find_k_shortest_paths_json;
const antfly_db_match_pattern_json = public.antfly_db_match_pattern_json;
const antfly_db_create_shadow_index_manager = public.antfly_db_create_shadow_index_manager;
const antfly_db_close_shadow_index_manager = public.antfly_db_close_shadow_index_manager;
const antfly_db_get_shadow_index_dir = public.antfly_db_get_shadow_index_dir;
const antfly_db_find_median_key = public.antfly_db_find_median_key;
const antfly_db_split = public.antfly_db_split;
const antfly_db_finalize_split = public.antfly_db_finalize_split;
const antfly_db_snapshot = public.antfly_db_snapshot;
const storageOwnerRestoreControlJson = server_api.storageOwnerRestoreControlJson;
const storageOwnerRelationalTransitionRead = server_api.storageOwnerRelationalTransitionRead;
const hiddenRestoreJson = server_api.hiddenRestoreJson;
const captureOwnerSeedSnapshot = server_api.captureOwnerSeedSnapshot;
const storageOwnerHiddenRestoreJson = server_api.storageOwnerHiddenRestoreJson;
const storageOwnerMergeArtifactsPage = server_api.storageOwnerMergeArtifactsPage;
const storageOwnerMergeCleanupKeysPage = server_api.storageOwnerMergeCleanupKeysPage;
const cleanupServerHandle = server_api.cleanupServerHandle;
const releaseServerContext = server_api.releaseServerContext;
const backup_codec = antfly.backup_codec;
const distributed_graph = antfly.public_api.distributed_graph;
const capi_min_thread_stack_size = 8 * 1024 * 1024;

fn tempTestPath(alloc: Allocator, root: []const u8, label: []const u8) ![:0]u8 {
    return try std.fmt.allocPrintSentinel(alloc, "{s}-{s}", .{ root, label }, 0);
}

fn tempTestAflitePath(alloc: Allocator, root: []const u8, label: []const u8) ![:0]u8 {
    const base = try tempTestPath(alloc, root, label);
    defer alloc.free(base);
    const path = try std.fmt.allocPrint(alloc, "{s}.aflite", .{base});
    defer alloc.free(path);
    return try alloc.dupeSentinel(u8, path, 0);
}

const lite_restore_options = capi.OpenOptions{ .storage_kind = capi.storage_kind_lite };

/// Tests that build a Handle on the stack register it to get a caller id,
/// then retire the id without freeing the Handle.
fn registerTestHandle(handle: *Handle) !*anyopaque {
    return handle_registry.register(handle);
}

fn unregisterTestHandle(ptr: *anyopaque) void {
    _, const id = handle_registry.beginClose(ptr) orelse return;
    handle_registry.finishClose(id);
}

fn cleanupTestDir(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
}

fn cleanupTestFile(path: []const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteFile(io_impl.io(), path) catch {};
}

fn testPathExists(path: []const u8) bool {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().access(io_impl.io(), path, .{}) catch return false;
    return true;
}

const JsonWritePair = struct {
    key_b64: []u8,
    value_b64: []u8,

    fn init(alloc: Allocator, write: db_mod.types.BatchWrite) !JsonWritePair {
        return .{
            .key_b64 = try dupBase64(alloc, write.key),
            .value_b64 = try dupBase64(alloc, write.value),
        };
    }

    pub fn deinit(self: *JsonWritePair, alloc: Allocator) void {
        alloc.free(self.key_b64);
        alloc.free(self.value_b64);
        self.* = undefined;
    }
};

fn liteLocalEmbeddingModelAvailable(alloc: Allocator) bool {
    const home_c = std.c.getenv("HOME") orelse return false;
    const home = std.mem.span(home_c);
    const owner_dir = std.fs.path.join(alloc, &.{ home, ".antfly", "inference", "models", "Qwen" }) catch return false;
    defer alloc.free(owner_dir);
    var dir = std.Io.Dir.cwd().openDir(std.testing.io, owner_dir, .{ .iterate = true }) catch return false;
    defer dir.close(std.testing.io);
    var it = dir.iterateAssumeFirstIteration();
    while (it.next(std.testing.io) catch return false) |entry| {
        if (std.mem.startsWith(u8, entry.name, "Qwen3-Embedding-0.6B-GGUF")) return true;
    }
    return false;
}

// Conditional on the `-Dcapi-inference=true` variant (skips on the default
// build, where capi_build_options.inference_enabled is false) and on the
// small local embedding model being present under
// ~/.antfly/inference/models, so this never requires a network call and
// never fails a machine that has not pulled the model.
// A scheduler turn may perform only bounded recovery or visit an unrelated
// namespace. Stop at the requested phase, rather than assuming the first turn
// reaches provider work or draining away the publication interleaving under test.
fn MaintenancePhaseDriver(comptime Owner: type) type {
    return struct {
        owner: Owner,
        started: *std.Io.Event,
        failure: ?anyerror = null,
        failed: std.atomic.Value(bool) = .init(false),
        fn advance(self: *@This()) !void {
            for (0..256) |_| {
                const pending = try self.owner.maintenanceTurnForTest();
                if (self.started.isSet()) return;
                if (!pending) return error.TestMaintenancePhaseNotReached;
            }
            return error.TestMaintenancePhaseNotReached;
        }
        fn run(self: *@This()) void {
            self.advance() catch |err| {
                self.failure = err;
                self.failed.store(true, .release);
                self.started.set(shared.handleLockIo());
            };
        }
        fn result(self: *@This()) !void {
            if (self.failed.load(.acquire)) return self.failure.?;
        }
        fn wait(self: *@This()) !void {
            try self.started.waitTimeout(shared.handleLockIo(), .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
            try self.result();
        }
    };
}

test "storage-owner reverse callbacks preserve semantic error identity" {
    try std.testing.expectError(
        error.WouldBlock,
        StorageOwnerTransactionRecovery.callbackStatus(.would_block),
    );
    try std.testing.expectError(
        error.StorageBusy,
        StorageOwnerTransactionRecovery.callbackStatus(.busy),
    );
    try std.testing.expectError(
        error.ResourceBudgetExceeded,
        StorageOwnerTransactionRecovery.callbackStatus(.resource_budget_exceeded),
    );
    try std.testing.expectError(
        error.Canceled,
        StorageOwnerTransactionRecovery.callbackStatus(.canceled),
    );
    try std.testing.expectError(
        error.Cancelled,
        StorageOwnerTransactionRecovery.callbackStatus(.cancelled),
    );
}

test "capi lite AddIndexJSON registers the server's nested artifact-sourced enrichment shape" {
    // Reproduces the docsaf/dogfood chunk-artifact pattern -- a `chunk`
    // enrichment producing `document_chunks_v1`, then an embeddings index
    // consuming it via `"sources":[{"artifact":"document_chunk_dense_v1"}]`
    // with the producing `embedding` enrichment nested in the index's own
    // config -- driven entirely through `antfly_db_add_index_json`, the way
    // `go/pkg/docsaf/cmd/docsaf/main.go`'s `createHierarchyIndexes` and
    // `antfly.NewArtifactEmbeddingIndexConfig` build it. Before
    // `registerLiteIndexEnrichments` this silently dropped both nested
    // enrichment declarations (they are not valid `db.addIndex` fields), so
    // the physical dense_vector index referenced a `document_chunk_dense_v1`
    // artifact with no enrichment ever registered to produce it.
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-nested-enrichments");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);

    // Producer index: a full_text index over the chunk artifact (docsaf's
    // `document_text`), with the `chunk` enrichment nested in its config.
    const chunk_index_json =
        \\{"name":"document_text_chunks","kind":"full_text","config_json":"{\"chunk_name\":\"document_chunks_v1\",\"enrichments\":[{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":64}]}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .{
        .ptr = chunk_index_json,
        .len = chunk_index_json.len,
    }));

    var enrichments_after_chunk: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_list_enrichments_json(handle, &enrichments_after_chunk));
    defer freeRawBuffer(enrichments_after_chunk.ptr, enrichments_after_chunk.len);
    try std.testing.expect(std.mem.indexOf(u8, enrichments_after_chunk.ptr.?[0..enrichments_after_chunk.len], "\"document_chunks_v1\"") != null);

    // Consumer index: the exact two-stage `sources` form docsaf's
    // `NewArtifactEmbeddingIndexConfig` builds, with the `embedding`
    // enrichment nested in this index's own config and its
    // `source_artifact_name` pointing at the chunk artifact above.
    const vector_index_json =
        \\{"name":"document_vectors","kind":"dense_vector","config_json":"{\"type\":\"embeddings\",\"sources\":[{\"artifact\":\"document_chunk_dense_v1\"}],\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"test-embed\",\"api_url\":\"http://127.0.0.1:1\"},\"distance_metric\":\"cosine\",\"enrichments\":[{\"name\":\"document_chunk_dense_v1\",\"kind\":\"embedding\",\"field\":\"text\",\"source_artifact_name\":\"document_chunks_v1\",\"expected_dims\":3}]}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .{
        .ptr = vector_index_json,
        .len = vector_index_json.len,
    }));

    var enrichments_after_vectors: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_list_enrichments_json(handle, &enrichments_after_vectors));
    defer freeRawBuffer(enrichments_after_vectors.ptr, enrichments_after_vectors.len);
    try std.testing.expect(std.mem.indexOf(u8, enrichments_after_vectors.ptr.?[0..enrichments_after_vectors.len], "\"document_chunk_dense_v1\"") != null);

    var indexes: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_list_indexes_json(handle, &indexes));
    defer freeRawBuffer(indexes.ptr, indexes.len);
    const indexes_json = indexes.ptr.?[0..indexes.len];
    try std.testing.expect(std.mem.indexOf(u8, indexes_json, "\"document_vectors\"") != null);
    // The physical config carries the translated artifact source reference
    // (config_json is itself JSON-encoded as a string, so its embedded quotes
    // are backslash-escaped here rather than literal).
    try std.testing.expect(std.mem.indexOf(u8, indexes_json, "\\\"sources\\\":[{\\\"artifact\\\":\\\"document_chunk_dense_v1\\\"") != null);
}

test "capi lite AddIndexJSON restores the enrichment catalog when admission rejects the index" {
    // Reviewer-reported P2: registerLiteIndexEnrichments durably upserted
    // every nested enrichment BEFORE db.addIndex validated the index, so
    // re-adding an existing index with a changed chunk_size updated the
    // active enrichment and then failed with IndexAlreadyExists — the caller
    // saw an error while the configuration had silently changed. AddIndex is
    // now all-or-nothing: the pre-call enrichment catalog is restored on any
    // admission failure.
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-addindex-rollback");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);

    const original_index_json =
        \\{"name":"document_text_chunks","kind":"full_text","config_json":"{\"chunk_name\":\"document_chunks_v1\",\"enrichments\":[{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":64}]}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .{
        .ptr = original_index_json,
        .len = original_index_json.len,
    }));

    // Same index name, changed chunk geometry: admission must reject it AND
    // the active chunk enrichment must keep chunk_size 64.
    const changed_index_json =
        \\{"name":"document_text_chunks","kind":"full_text","config_json":"{\"chunk_name\":\"document_chunks_v1\",\"enrichments\":[{\"name\":\"document_chunks_v1\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":128}]}"}
    ;
    try std.testing.expect(antfly_db_add_index_json(handle, .{
        .ptr = changed_index_json,
        .len = changed_index_json.len,
    }) != .ok);

    {
        const enrichments = try asHandle(handle).?.db.listEnrichments(alloc);
        defer db_mod.types.freeEnrichmentConfigs(alloc, enrichments);
        try std.testing.expectEqual(@as(usize, 1), enrichments.len);
        try std.testing.expectEqualStrings("document_chunks_v1", enrichments[0].name);
        try std.testing.expectEqual(@as(u32, 64), enrichments[0].chunk_size);
    }
}

test "capi lite AddIndexJSON registers a graph config's nested resolvers" {
    // The server registers entity resolvers from the whole table's indexes
    // JSON (metadata_table_provisioner.ensureResolvers); a native Lite
    // handle admits one index at a time, so registerLiteIndexResolvers
    // harvests the graph config's own "resolvers" array — the shape
    // examples/antfly-docs-knowledge-base's knowledgeGraphIndexJSON declares. Re-adding the
    // same index must be idempotent (upsertResolver observes an unchanged
    // config), matching the enrichment path's contract.
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-graph-resolvers");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);

    const graph_index_json =
        \\{"name":"knowledge","kind":"graph","config_json":"{\"source\":{\"artifact\":\"relations_v1\",\"path\":\"$.relations[*]\",\"format\":\"extraction_relation\",\"mention_edge_type\":\"mentions\"},\"artifact\":{\"name\":\"relations_v1\",\"kind\":\"asset\",\"source\":{\"type\":\"field\",\"value\":\"body\"},\"content_type\":\"application/json\"},\"resolvers\":[{\"name\":\"entities\",\"table\":\"entities\",\"source_artifact\":\"relations_v1\",\"resolution_artifact\":\"entities_resolution_v1\",\"key_template\":\"{{ lower _entity.label }}/{{ slug _entity.text }}\",\"config_generation\":1}]}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .{
        .ptr = graph_index_json,
        .len = graph_index_json.len,
    }));

    {
        const resolvers = try asHandle(handle).?.db.listResolvers(alloc);
        defer {
            for (resolvers) |*cfg| cfg.deinit(alloc);
            alloc.free(resolvers);
        }
        try std.testing.expectEqual(@as(usize, 1), resolvers.len);
        try std.testing.expectEqualStrings("entities", resolvers[0].name);
        try std.testing.expectEqualStrings("relations_v1", resolvers[0].source_artifact);
        try std.testing.expectEqualStrings("entities_resolution_v1", resolvers[0].resolution_artifact);
        try std.testing.expectEqual(@as(u64, 1), resolvers[0].config_generation);
    }

    // Re-adding the identical index (whatever its own admission outcome)
    // must not duplicate or corrupt the resolver catalog: an unchanged
    // config upserts as a no-op.
    _ = antfly_db_add_index_json(handle, .{
        .ptr = graph_index_json,
        .len = graph_index_json.len,
    });
    {
        const resolvers = try asHandle(handle).?.db.listResolvers(alloc);
        defer {
            for (resolvers) |*cfg| cfg.deinit(alloc);
            alloc.free(resolvers);
        }
        try std.testing.expectEqual(@as(usize, 1), resolvers.len);
    }
}

test "capi lite AddIndexJSON surfaces an unresolvable source_artifact_name as invalid_argument, not internal" {
    // Regression test for the ANTFLY_INTERNAL reported against every
    // `sources`-based dense_vector config: the enrichment catalog's own
    // upstream-reference validation (an `embedding` enrichment naming a
    // `source_artifact_name` with no matching `chunk` enrichment) is a
    // caller config mistake, not a server fault, and must map to
    // ANTFLY_INVALID_ARGUMENT (see `capi/types.zig`'s `mapError`).
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-unresolved-artifact-source");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);

    const vector_index_json =
        \\{"name":"document_vectors","kind":"dense_vector","config_json":"{\"type\":\"embeddings\",\"sources\":[{\"artifact\":\"document_chunk_dense_v1\"}],\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"test-embed\",\"api_url\":\"http://127.0.0.1:1\"},\"enrichments\":[{\"name\":\"document_chunk_dense_v1\",\"kind\":\"embedding\",\"field\":\"text\",\"source_artifact_name\":\"missing_chunks_v1\",\"expected_dims\":3}]}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_add_index_json(handle, .{
        .ptr = vector_index_json,
        .len = vector_index_json.len,
    }));
}

// Server table provisioning never calls `db.addIndex` with a caller's raw
// dense/sparse config: `metadata_table_provisioner.extractIndexConfigJsonForKind`
// first runs it through `managed_embedder.translateEmbeddingsIndexConfigJson`,
// which is what attaches the internal `"generator"` section that
// `index_manager`'s `hasGeneratedEnrichmentTargets`/`appendGeneratedEnrichments`
// need to ever schedule a document's field for embedding. A native Lite
// handle calling `db.addIndex` directly skipped that step entirely, so even
// after `refreshLiteManagedEmbeddingRuntime` wires up a working embedder,
// the physical index never asks it for anything: `parseDenseConfig` only
// looks at `field`/`dims`/`metric`/`embedding_name`/`external`, and nothing
// else marks the index as awaiting generated content. Runs the same
// translation here so what gets stored via `db.addIndex` matches what the
// server would have stored. Falls back to the untranslated config on any
// translation error (for example a managed, non-external index with
// neither `embedder` nor `chunker` configured) so a Lite caller that never
// relied on this feature keeps today's permissive, pass-through behavior;
// `refreshLiteManagedEmbeddingRuntime` is likewise a no-op for such an
// index.
// True for a plain embedder-only embeddings config -- no `field`/`template`
// of its own, and none of the other shapes that mean something different
// (an artifact-backed consumer, an external/caller-supplied index, or one
// still carrying its own chunker) -- where defaulting `field` to
// `"embedding"` is unambiguous. Keeps `litePhysicalIndexConfigJson` from
// defaulting a config whose author meant something other than "index the
// stored `embedding` field".
test "capi lite merged indexes JSON discovers a standalone asset extractor and chunk enrichment with no owning index" {
    // Regression test for db.zig:1091 (pre-fix): `liteMergedIndexesJsonAlloc`
    // only read `handle.db.listIndexes`, so a `kind:"asset"` extractor or a
    // `kind:"chunk"` enrichment registered directly through
    // `antfly_db_add_enrichment_json` -- with no index nesting the same
    // declaration in its own config (see `registerLiteIndexEnrichments`) --
    // was accepted into the catalog but invisible to
    // `local_write.indexesJsonNeedsAssetProducer`/`indexesJsonHasGeneratedEnrichment`.
    // `refreshLiteManagedEmbeddingRuntime` always resolved an empty producer
    // set for it, so `ManagedDbEnrichmentSet.enabled()` stayed false and the
    // enrichment runtime never serviced that name's pending work at all.
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-standalone-enrichment-discovery");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);

    // Standalone `chunk` enrichment: no index anywhere nests this declaration.
    const chunk_enrichment_json =
        \\{"name":"standalone_chunks_v1","kind":"chunk","field":"body","chunk_size":64,"chunk_overlap":8}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_enrichment_json(handle, .{
        .ptr = chunk_enrichment_json,
        .len = chunk_enrichment_json.len,
    }));

    // Standalone `asset` enrichment with a model-backed (non-"copy") extractor
    // producer: also nested nowhere.
    const asset_enrichment_json =
        \\{"name":"standalone_extract_v1","kind":"asset","field":"body","producer":{"type":"extractor","config":{"provider":"antfly","model":"test-extract"}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_enrichment_json(handle, .{
        .ptr = asset_enrichment_json,
        .len = asset_enrichment_json.len,
    }));

    const owned_handle = asHandle(handle).?;
    const merged_json = try liteMergedIndexesJsonAlloc(owned_handle);
    defer std.heap.c_allocator.free(merged_json);

    try std.testing.expect(std.mem.indexOf(u8, merged_json, "$enrichment:chunk:standalone_chunks_v1") != null);
    try std.testing.expect(std.mem.indexOf(u8, merged_json, "$enrichment:asset:standalone_extract_v1") != null);

    // Before the fix these both returned false: neither scanner ever saw a
    // "kind":"asset"/"chunk" object anywhere in the merged JSON.
    try std.testing.expect(try local_write.indexesJsonHasGeneratedEnrichment(alloc, merged_json));
    try std.testing.expect(try local_write.indexesJsonNeedsAssetProducer(alloc, merged_json));
}

const EnrichmentDrainStats = struct {
    enrichment: struct {
        error_count: u64,
        fatal_error_count: u64,
        stalled: bool,
        target_sequence: u64,
        applied_sequence: u64,
    },
};

fn enrichmentDrainStats(handle: ?*anyopaque) !EnrichmentDrainStats {
    // Maintenance may replace and retire the resident Lite runtime. Inspect
    // the current runtime through a guarded public call rather than retaining
    // an internal Handle/DB pointer across mutations or run-until-idle.
    var output: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_pending_work_stats_json(handle, &output));
    defer freeRawBuffer(output.ptr, output.len);
    var parsed = try std.json.parseFromSlice(EnrichmentDrainStats, std.testing.allocator, output.ptr.?[0..output.len], .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    return parsed.value;
}

test "capi lite run until idle drains a standalone chunk enrichment with no owning index" {
    // End-to-end reproduction of the same gap: before the fix, a standalone
    // `kind:"chunk"` catalog enrichment left `generated=false` in
    // `local_write.createManagedDbEnrichments`'s scan of the merged JSON, so
    // `ManagedDbEnrichmentSet.enabled()` (dense/sparse/asset_runtime all null,
    // `generated` false) stayed false and `refreshLiteManagedEmbeddingRuntime`
    // never created an enrichment runtime at all. A document's pending chunk
    // work for that name was accepted (the catalog entry validates and
    // stores) but nothing ever serviced it, so `antfly_db_run_until_idle`
    // would return `.stalled` (`error.RunUntilIdleNoProgress`) instead of
    // draining. A fixed-size, non-semantic chunker (`chunk_size`/
    // `chunk_overlap`, no `chunker_json`) needs no embedder or extractor
    // provider at all (`chunker_mod.chunkText` in enrichment_runtime.zig), so
    // this reproduces and proves the fix end to end without any local model.
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-standalone-chunk-drain");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);

    const enrichment_json =
        \\{"name":"standalone_chunks_v1","kind":"chunk","field":"body","chunk_size":16,"chunk_overlap":4}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_enrichment_json(handle, .{
        .ptr = enrichment_json,
        .len = enrichment_json.len,
    }));

    const batch_json = "{\"inserts\":{\"doc:capi-standalone-chunk\":{\"body\":\"antfly lite chunks this document body text into overlapping windows for later retrieval\"}},\"sync_level\":\"write\"}";
    var batch_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .{
        .ptr = batch_json.ptr,
        .len = batch_json.len,
    }, &batch_out));
    defer freeRawBuffer(batch_out.ptr, batch_out.len);

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));

    const drained = try enrichmentDrainStats(handle);
    try std.testing.expectEqual(@as(u64, 0), drained.enrichment.error_count);
    try std.testing.expectEqual(@as(u64, 0), drained.enrichment.fatal_error_count);
    try std.testing.expect(!drained.enrichment.stalled);
    try std.testing.expectEqual(drained.enrichment.target_sequence, drained.enrichment.applied_sequence);
    try std.testing.expect(drained.enrichment.target_sequence > 0);
}

test "capi system write cursor sees pending catalog rows and preserves abort" {
    const alloc = std.testing.allocator;
    var test_tmp = try TestDirectory.init("system-write-cursor");
    defer test_tmp.cleanup();
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "catalog");
    defer alloc.free(path);
    var backend = try lite_backend.Handle.create(alloc, path, false);
    defer backend.deinit();
    const store = try backend.runtimeStoreForNamespace("system/metadata");
    {
        var seed = try store.beginWrite();
        errdefer seed.abort();
        try seed.put("catalog:a", "old");
        try seed.commit();
    }
    {
        var txn = SystemWriteTxnHandle{ .alloc = alloc, .txn = try store.beginWrite() };
        defer txn.txn.abort();
        try txn.txn.delete("catalog:a");
        try txn.txn.put("catalog:b", "pending");
        try txn.txn.put("catalog:c", "last");
        var cursor: ?*anyopaque = null;
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, storageSystemWriteOpenCursor(null, &cursor));
        try std.testing.expect(cursor == null);
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageSystemWriteOpenCursor(&txn, &cursor));
        defer storageSystemCursorClose(cursor);
        var entry: kernel_owner_abi.SystemEntryResult = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageSystemCursorMove(cursor, .at_or_after, .fromSlice("catalog:"), &entry));
        try std.testing.expectEqual(@as(u8, 1), entry.present);
        try std.testing.expectEqualStrings("catalog:b", entry.key.slice());
        try std.testing.expectEqualStrings("pending", entry.value.slice());
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageSystemCursorMove(cursor, .next, .{}, &entry));
        try std.testing.expectEqualStrings("catalog:c", entry.key.slice());
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageSystemCursorMove(cursor, .previous, .{}, &entry));
        try std.testing.expectEqualStrings("catalog:b", entry.key.slice());
    }
    var read = try store.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("old", try read.get("catalog:a"));
    try std.testing.expectError(error.NotFound, read.get("catalog:b"));
}

test "storage owner native index rejects prior ABI before dereferencing request fields" {
    for ([_]u32{ 0, kernel_owner_abi.abi_version - 1 }) |version| for ([_]kernel_owner_abi.NativeIndexOwnerOperation{ .build, .install, .release }) |operation| {
        var response: kernel_owner_abi.OwnedBytes = .{ .ptr = @ptrFromInt(1), .len = 1 };
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_abi, server_api.storageOwnerNativeIndexControlJson(null, &.{
            .version = version,
            .operation = operation,
            .table_name = .{ .ptr = @ptrFromInt(1), .len = 1 },
            .request_json = .{ .ptr = @ptrFromInt(1), .len = 1 },
            .manifest = .{ .ptr = @ptrFromInt(1), .len = 1 },
            .control = .{ .version = version, .request_json = .{ .ptr = @ptrFromInt(1), .len = 1 }, .cancellation_ctx = @ptrFromInt(1) },
        }, &response));
        try std.testing.expect(response.ptr == null);
        try std.testing.expectEqual(@as(u64, 0), response.len);
    };
}

/// Isolated kernel-interface qualification, not metadata permission or restore
/// adoption. Copy logical KV fixtures only; never copy identity/audit files.
fn testNativeIndexInstallationInterface(source: *db_mod.DB, intent: @import("antfly_local_sources").storage_db_relational_index_validation.InstallIntent) !void {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const native = local.storage_db_relational_index_owner_control;
    var directory = try TestDirectory.init("native-index-install-capi");
    defer directory.cleanup();
    const options: db_mod.OpenOptions = .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .native, .identity_namespace = intent.validation.command.binding.fence.namespace };
    var handle: Handle = .{ .alloc = a, .db = try db_mod.DB.open(a, directory.path(), options), .storage_owner_table_name = @constCast("items"), .storage_owner_group_id = 11 };
    var opened = true;
    defer if (opened) handle.db.close();
    {
        var read = try source.core.store.beginReadTxn();
        defer read.abort();
        var cursor = try read.openCursor();
        defer cursor.close();
        var txn = try handle.db.core.store.runtime_store.beginWrite();
        errdefer txn.abort();
        var item = try cursor.first();
        while (item) |entry| : (item = try cursor.next()) try txn.put(entry.key, entry.value);
        try txn.commit();
    }
    handle.db.close();
    opened = false;
    handle.db = try db_mod.DB.open(a, directory.path(), options);
    opened = true;
    try std.testing.expect(handle.db.root_incarnation != source.root_incarnation);
    const id = try registerTestHandle(&handle);
    defer unregisterTestHandle(id);
    const signer = try local.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, directory.path());
    const root: native.AuditRoot = .{ .root_dir = directory.path(), .root_incarnation = signer.root_incarnation };
    const root_json = try std.json.Stringify.valueAlloc(a, root, .{});
    defer a.free(root_json);
    const installation: native.InstallationRequest = .{ .intent = intent, .budget = .{ .records = 1, .time_ns = std.time.ns_per_s } };
    const encoded = try std.json.Stringify.valueAlloc(a, installation, .{});
    defer a.free(encoded);
    var request: kernel_owner_abi.NativeIndexOwnerControlRequest = .{ .operation = .install, .table_name = .fromSlice("items"), .request_json = .fromSlice(encoded), .manifest = .fromSlice(root_json), .control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 } };
    var response: kernel_owner_abi.OwnedBytes = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.deadline_exceeded, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    try std.testing.expect(response.ptr == null);
    request.control = .{};
    request.manifest = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .{ .ptr = @ptrFromInt(1), .len = native.AuditRoot.max_wire_bytes + 1 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .fromSlice(root_json);
    handle.storage_owner_group_id = 99;
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    handle.storage_owner_group_id = 11;
    {
        var wrong_root = root;
        wrong_root.root_incarnation ^= 1;
        const wrong_json = try std.json.Stringify.valueAlloc(a, wrong_root, .{});
        defer a.free(wrong_json);
        var rejected = request;
        rejected.manifest = .fromSlice(wrong_json);
        try std.testing.expectEqual(kernel_owner_abi.Status.private_index_root_recovery_required, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &response));
        try std.testing.expect(response.ptr == null);
        try std.testing.expectEqual(@as(u32, 1), handle.db.core.schema.?.version);
    }
    var committed: ?native.InstallOutcome = null;
    var incomplete: usize = 0;
    for (0..64) |_| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const output = response;
        defer freeRawBuffer(output.ptr, output.len);
        var result = try std.json.parseFromSlice(native.InstallationResponse, a, output.slice(), .{ .ignore_unknown_fields = false });
        defer result.deinit();
        try result.value.validateFor(installation);
        try std.testing.expectEqual(handle.db.root_incarnation, result.value.physicalAudit().audit.physical_root_incarnation);
        if (result.value == .installed) {
            try std.testing.expect(incomplete > 0);
            try std.testing.expect(!result.value.installed.logical.duplicate);
            try std.testing.expect(result.value.installed.logical.receipt != null);
            committed = result.value.installed.logical;
            break;
        }
        incomplete += 1;
        try std.testing.expectEqual(@as(u32, 1), handle.db.core.schema.?.version);
    }
    try std.testing.expect(committed != null);
    try std.testing.expectEqual(@as(u32, 2), handle.db.core.schema.?.version);
    handle.db.close();
    opened = false;
    handle.db = try db_mod.DB.open(a, directory.path(), options);
    opened = true;
    for (0..2) |_| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const output = response;
        defer freeRawBuffer(output.ptr, output.len);
        var result = try std.json.parseFromSlice(native.InstallationResponse, a, output.slice(), .{ .ignore_unknown_fields = false });
        defer result.deinit();
        try result.value.validateFor(installation);
        try std.testing.expect(result.value == .installed);
        try std.testing.expect(result.value.installed.logical.duplicate);
        try std.testing.expectEqualDeep(committed.?.receipt.?, result.value.installed.logical.receipt.?);
        try std.testing.expectEqual(committed.?.position, result.value.installed.logical.position);
    }
    // Kernel-interface qualification only: metadata authorization and signing
    // are independently qualified by the server receiver and ACK tests.
    const release_intent: @FieldType(native.ReleaseOutcome, "intent") = .{ .installed = .{ .command = committed.?.command, .position = .{ .native = committed.?.position } }, .metadata_decision = @splat(88) };
    const release_json = try std.json.Stringify.valueAlloc(a, release_intent, .{});
    defer a.free(release_json);
    request.operation = .release;
    request.request_json = .fromSlice(release_json);
    request.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try std.testing.expectEqual(kernel_owner_abi.Status.deadline_exceeded, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    try std.testing.expect(response.ptr == null);
    request.control = .{};
    request.manifest = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .{ .ptr = @ptrFromInt(1), .len = native.AuditRoot.max_wire_bytes + 1 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .fromSlice(root_json);
    handle.storage_owner_group_id = 99;
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    handle.storage_owner_group_id = 11;
    {
        var wrong_root = root;
        wrong_root.root_incarnation ^= 1;
        const wrong_json = try std.json.Stringify.valueAlloc(a, wrong_root, .{});
        defer a.free(wrong_json);
        var rejected = request;
        rejected.manifest = .fromSlice(wrong_json);
        try std.testing.expectEqual(kernel_owner_abi.Status.private_index_root_recovery_required, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &response));
        try std.testing.expect(response.ptr == null);
        var read = try handle.db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expect(try local.storage_db_relational_integrity_topology.current(&read) != null);
    }
    var released: ?native.ReleaseOutcome = null;
    for (0..3) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        {
            const output = response;
            defer freeRawBuffer(output.ptr, output.len);
            var result = try std.json.parseFromSlice(native.ReleaseOutcome, a, output.slice(), .{ .ignore_unknown_fields = false });
            defer result.deinit();
            try result.value.validate();
            try std.testing.expectEqualDeep(release_intent, result.value.intent);
            try std.testing.expectEqual(attempt != 0, result.value.duplicate);
            try std.testing.expect(!result.value.replication_pending);
            try std.testing.expectEqual(committed.?.position.sequence + 1, result.value.position.sequence);
            if (released) |prior| try std.testing.expectEqualDeep(prior.receipt.?, result.value.receipt.?) else released = result.value;
        }
        handle.db.close();
        opened = false;
        handle.db = try db_mod.DB.open(a, directory.path(), options);
        opened = true;
        var read = try handle.db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expect(try local.storage_db_relational_integrity_topology.current(&read) == null);
        try std.testing.expect(try local.storage_db_relational_index_owner_job.load(&read) == null);
        try std.testing.expectEqual(@as(u32, 2), handle.db.core.schema.?.version);
    }
}

test "storage owner native index receipt snapshot guards every durable outbox form" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const outboxes = local.storage_db_durable_outbox;
    const pending = local.storage_db_durable_outbox_store;
    var directory = try TestDirectory.init("native-index-receipt-snapshot");
    defer directory.cleanup();
    var db = try db_mod.DB.open(a, directory.path(), .{
        .start_optional_runtimes = false,
        .primary_backend = .{ .lsm = .{} },
    });
    defer db.close();
    const versioned = try outboxes.durableReplicationOutboxKeyAlloc(a, .restore_batch, 7, 1, "pending");
    defer a.free(versioned);
    for ([_][]const u8{ outboxes.replication_batch_outbox_key, outboxes.replication_replay_outbox_key, outboxes.replication_schema_outbox_key, versioned }) |key| {
        var before = try db.core.store.beginReadTxn();
        defer before.abort();
        try std.testing.expect(!try pending.hasPendingTxn(&before));
        // Even corrupt/empty obligations fail closed; presence must not require
        // allocating or decoding the potentially schema-sized payload.
        try db.core.store.putBatch(&.{.{ .key = key, .value = "" }}, &.{});
        try std.testing.expect(!try pending.hasPendingTxn(&before));
        var during = try db.core.store.beginReadTxn();
        defer during.abort();
        try std.testing.expect(try pending.hasPendingTxn(&during));
        try db.core.store.putBatch(&.{}, &.{key});
        try std.testing.expect(try pending.hasPendingTxn(&during));
        var after = try db.core.store.beginReadTxn();
        defer after.abort();
        try std.testing.expect(!try pending.hasPendingTxn(&after));
    }
}

test "storage owner Raft index observations preserve coherent cuts and reject caller positions" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const Integrity = local.storage_db_relational_integrity_contract;
    const contract = local.storage_db_relational_index_raft_contract;
    const before =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"email":{"type":"string"}},"additionalProperties":false}}}}
    ;
    const after =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"email":{"type":"string"}},"additionalProperties":false}}},"relational_indexes":[{"name":"email_idx","keys":[{"column":"email"}]}],"unique_constraints":[{"name":"email_idx","origin":"index","columns":["email"]}]}
    ;
    var directory = try TestDirectory.init("raft-index-observation-capi");
    defer directory.cleanup();
    var handle: Handle = .{ .alloc = a, .db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = .{ .table_id = 101, .shard_id = 11, .range_id = 12 } }), .storage_owner_table_name = @constCast("items"), .storage_owner_group_id = 11 };
    defer handle.db.close();
    const id = try registerTestHandle(&handle);
    defer unregisterTestHandle(id);
    try handle.db.setSchemaJson(a, before);
    var schema = try local.schema_mod.parseValidatedTableSchema(a, before);
    defer schema.deinit(a);
    var prior = try local.schema_relational_declarations.compileCatalog(a, schema, 101, null);
    defer prior.deinit();
    try handle.db.core.store.putBatch(&.{.{ .key = local.storage_db_relational_integrity_catalog.key, .value = prior.value }}, &.{});
    var candidate = try local.storage_db_relational_index_candidate.Candidate.prepare(a, 101, before, after, prior.value, "email_idx");
    defer candidate.deinit();
    // Supplied-entry storage/ABI qualification, not metadata authorization or
    // consensus. Physical binding and cuts are nevertheless real store state.
    const header: contract.Admission = .{ .id = @splat(1), .plan_digest = @splat(2), .owner_digest = @splat(3), .ordinal = 0, .fence = .{ .role = .index_build, .transition_id = 7, .attempt = 1, .owner_group_id = 11, .peer_group_id = 11, .namespace = handle.db.core.identity_namespace, .catalog_digest = local.storage_db_relational_index_inputs.digest(prior.value) }, .candidate_digest = local.storage_db_relational_index_inputs.digest(candidate.next.value), .reservation_digest = local.storage_db_relational_index_inputs.digest(candidate.reservation.value) };
    const identity: contract.Identity = .{ .id = header.id, .plan_digest = header.plan_digest, .owner_digest = header.owner_digest, .ordinal = header.ordinal, .namespace = header.fence.namespace, .owner_group_id = 11 };
    const encoded = try std.json.Stringify.valueAlloc(a, identity, .{});
    defer a.free(encoded);
    const request: kernel_owner_abi.RaftIndexOwnerObservationRequest = .{ .table_name = .fromSlice("items"), .identity_json = .fromSlice(encoded) };
    const Read = struct {
        fn run(owner: ?*anyopaque, req: kernel_owner_abi.RaftIndexOwnerObservationRequest, expected: contract.Identity) !contract.Observation {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexObservationJson(owner, &req, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, status);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expect(response.len <= contract.Observation.max_json_bytes);
            var parsed = try std.json.parseFromSlice(contract.Observation, std.testing.allocator, response.slice(), .{ .ignore_unknown_fields = false });
            defer parsed.deinit();
            try parsed.value.validate(expected);
            return parsed.value;
        }
        fn reject(owner: ?*anyopaque, req: kernel_owner_abi.RaftIndexOwnerObservationRequest, name: []const u8) !void {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexObservationJson(owner, &req, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expect(status != .ok);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expectEqualStrings(name, failure.errorName());
            try std.testing.expect(response.ptr == null and response.len == 0);
        }
    };
    const empty = try Read.run(id, request, identity);
    try std.testing.expect(empty.binding == null and empty.applied == null and empty.fenced == null and empty.reserved == null);
    var bad = request;
    bad.version = 0;
    bad.identity_json = .{ .ptr = @ptrFromInt(1), .len = std.math.maxInt(u64) };
    try Read.reject(null, bad, "InvalidAbiVersion");
    bad = request;
    bad.identity_json = .{ .ptr = @ptrFromInt(1), .len = contract.Identity.max_json_bytes + 1 };
    try Read.reject(id, bad, "InvalidArgument");
    bad = request;
    bad.table_name = .fromSlice("other");
    try Read.reject(id, bad, "InvalidArgument");
    bad = request;
    bad.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try Read.reject(id, bad, "DeadlineExceeded");
    const Cancel = struct {
        calls: usize = 0,
        at: usize,
        fn check(ptr: ?*anyopaque) callconv(.c) u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            return @intFromBool(self.calls >= self.at);
        }
    };
    for ([_]usize{ 1, 2, 3 }) |at| {
        var cancel: Cancel = .{ .at = at };
        bad = request;
        bad.control.cancellation_ctx = &cancel;
        bad.control.cancellation_fn = Cancel.check;
        try Read.reject(id, bad, "Canceled");
    }
    const caller_position = try std.fmt.allocPrint(a, "{s},\"applied\":{{\"raft\":{{\"term\":7,\"index\":9}}}}}}", .{encoded[0 .. encoded.len - 1]});
    defer a.free(caller_position);
    var caller_tree = try std.json.parseFromSlice(std.json.Value, a, caller_position, .{});
    defer caller_tree.deinit();
    bad = request;
    bad.identity_json = .fromSlice(caller_position);
    try Read.reject(id, bad, "InvalidArgument");
    try std.testing.expect(try handle.db.orderedApplyReceipt() == null);
    const header_json = try std.json.Stringify.valueAlloc(a, header, .{});
    defer a.free(header_json);
    const prepare_request: kernel_owner_abi.RaftIndexOwnerPreparationRequest = .{ .table_name = .fromSlice("items"), .admission_json = .fromSlice(header_json), .manifest = .fromSlice(candidate.inputs.bytes) };
    const Prepare = struct {
        fn call(owner: ?*anyopaque, req: kernel_owner_abi.RaftIndexOwnerPreparationRequest, expected: contract.Admission, digest: [32]u8) !contract.AdmissionPreparation {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexPreparationJson(owner, &req, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, status);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expect(response.len <= contract.AdmissionPreparation.max_json_bytes);
            var parsed = try std.json.parseFromSlice(contract.AdmissionPreparation, std.testing.allocator, response.slice(), .{ .ignore_unknown_fields = false });
            defer parsed.deinit();
            try parsed.value.validate(expected, digest);
            return parsed.value;
        }
        fn reject(owner: ?*anyopaque, req: kernel_owner_abi.RaftIndexOwnerPreparationRequest, name: []const u8) !void {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexPreparationJson(owner, &req, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expect(status != .ok);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expectEqualStrings(name, failure.errorName());
            try std.testing.expectEqual(kernel_owner_abi.RaftIndexOwnerPreparationRequest.operation, failure.operation);
            try std.testing.expect(response.ptr == null and response.len == 0);
        }
    };
    const manifest_digest = local.storage_db_relational_index_inputs.digest(candidate.inputs.bytes);
    const preparation = try Prepare.call(id, prepare_request, header, manifest_digest);
    var bad_prepare = prepare_request;
    bad_prepare.version = 0;
    bad_prepare.manifest = .{ .ptr = @ptrFromInt(1), .len = std.math.maxInt(u64) };
    try Prepare.reject(null, bad_prepare, "InvalidAbiVersion");
    bad_prepare = prepare_request;
    bad_prepare.manifest = .{ .ptr = @ptrFromInt(1), .len = contract.AdmissionPreparation.max_manifest_bytes + 1 };
    try Prepare.reject(id, bad_prepare, "InvalidArgument");
    bad_prepare = prepare_request;
    bad_prepare.admission_json = .{ .ptr = @ptrFromInt(1), .len = contract.AdmissionPreparation.max_header_json_bytes + 1 };
    try Prepare.reject(id, bad_prepare, "InvalidArgument");
    bad_prepare = prepare_request;
    bad_prepare.table_name = .fromSlice("other");
    try Prepare.reject(id, bad_prepare, "InvalidArgument");
    bad_prepare = prepare_request;
    bad_prepare.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try Prepare.reject(id, bad_prepare, "DeadlineExceeded");
    for ([_]usize{ 1, 2, 3 }) |at| {
        var cancel: Cancel = .{ .at = at };
        bad_prepare = prepare_request;
        bad_prepare.control.cancellation_ctx = &cancel;
        bad_prepare.control.cancellation_fn = Cancel.check;
        try Prepare.reject(id, bad_prepare, "Canceled");
    }
    bad_prepare = prepare_request;
    bad_prepare.manifest = .fromSlice("invalid");
    try Prepare.reject(id, bad_prepare, "InvalidPrivateIndexInputs");
    const smuggled = try std.fmt.allocPrint(a, "{s},\"index\":42}}", .{header_json[0 .. header_json.len - 1]});
    defer a.free(smuggled);
    bad_prepare = prepare_request;
    bad_prepare.admission_json = .fromSlice(smuggled);
    try Prepare.reject(id, bad_prepare, "InvalidArgument");
    var altered_preparation = preparation;
    altered_preparation.binding.authority = .native;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, altered_preparation.validate(header, manifest_digest));
    try std.testing.expectError(error.InvalidPrivateIndexInputs, preparation.validate(header, @splat(1)));
    try std.testing.expect(try handle.db.orderedApplyReceipt() == null);
    const still_empty = try Read.run(id, request, identity);
    try std.testing.expect(still_empty.binding == null and still_empty.applied == null);
    var admission = try handle.db.prepareRaftIndexOwnerAdmission(header, candidate.inputs.bytes);
    defer admission.deinit();
    try std.testing.expectEqualDeep(admission.command.binding, preparation.binding);
    try handle.db.applyCommittedRaftIndexOwnerControl(&admission, 11, .{ .term = 1, .index = 1 });
    const admitted = try Read.run(id, request, identity);
    try std.testing.expectEqualDeep(admission.command.binding, admitted.binding.?);
    try std.testing.expect(admitted.fenced == null and admitted.reserved == null);
    for ([_]contract.Effect{ .fenced, .reserved }, 0..) |effect, ordinal| {
        var prepared = try handle.db.prepareRaftIndexOwnerControl(.{ .effect = effect, .binding = admission.command.binding });
        defer prepared.deinit();
        try handle.db.applyCommittedRaftIndexOwnerControl(&prepared, 11, .{ .term = 2, .index = ordinal + 2 });
    }
    const observed = try Read.run(id, request, identity);
    try std.testing.expectEqual(.reserved, observed.binding.?.phase);
    try std.testing.expectEqual(@as(u64, 2), observed.fenced.?.position.raft.index);
    try std.testing.expectEqual(@as(u64, 3), observed.reserved.?.position.raft.index);
    try std.testing.expectEqualDeep(observed.reserved.?.position, observed.applied.?);
    var altered = observed;
    altered.applied = .{ .native = .{ .namespace = identity.namespace, .sequence = 3 } };
    try std.testing.expectError(error.InvalidControlReceiptPosition, altered.validate(identity));
    altered = observed;
    altered.fenced = null;
    try std.testing.expectError(error.InvalidControlReceiptPosition, altered.validate(identity));
    altered = observed;
    altered.reserved.?.position = observed.fenced.?.position;
    try std.testing.expectError(error.InvalidControlReceiptPosition, altered.validate(identity));
    altered = observed;
    altered.reserved.?.evidence_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidControlReceiptPosition, altered.validate(identity));
    var retry = try handle.db.prepareRaftIndexOwnerControl(.{ .effect = .reserved, .binding = admission.command.binding });
    defer retry.deinit();
    try handle.db.applyCommittedRaftIndexOwnerControl(&retry, 11, .{ .term = 3, .index = 4 });
    const recovered = try Read.run(id, request, identity);
    try std.testing.expectEqualDeep(observed.reserved, recovered.reserved);
    try std.testing.expectEqualDeep(observed.fenced, recovered.fenced);
    try std.testing.expectEqual(@as(u64, 4), recovered.applied.?.raft.index);
    const build_request = try contract.BuildRequest.initRaft(identity, recovered.binding.?, .{ .records = 1, .time_ns = std.time.ns_per_s });
    const build_json = try std.json.Stringify.valueAlloc(a, build_request, .{});
    defer a.free(build_json);
    const Build = struct {
        fn call(owner: ?*anyopaque, req: kernel_owner_abi.RaftIndexOwnerBuildRequest, expected: contract.BuildRequest) !std.json.Parsed(contract.BuildPreparation) {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexBuildJson(owner, &req, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, status);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expect(response.len < 32 * 1024);
            var parsed = try std.json.parseFromSlice(contract.BuildPreparation, std.testing.allocator, response.slice(), .{ .ignore_unknown_fields = false });
            errdefer parsed.deinit();
            try parsed.value.validateFor(expected);
            return parsed;
        }
        fn reject(req: kernel_owner_abi.RaftIndexOwnerBuildRequest, name: []const u8) !void {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexBuildJson(null, &req, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expect(status != .ok and response.ptr == null and response.len == 0);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expectEqual(kernel_owner_abi.RaftIndexOwnerBuildRequest.operation, failure.operation);
            try std.testing.expectEqualStrings(name, failure.errorName());
        }
    };
    const build_input: kernel_owner_abi.RaftIndexOwnerBuildRequest = .{ .table_name = .fromSlice("items"), .request_json = .fromSlice(build_json) };
    var bad_build = build_input;
    bad_build.request_json = .{ .ptr = @ptrFromInt(1), .len = contract.BuildPreparation.max_request_bytes + 1 };
    try Build.reject(bad_build, "InvalidArgument");
    bad_build = build_input;
    bad_build.prepare = 2;
    try Build.reject(bad_build, "InvalidArgument");
    bad_build = build_input;
    bad_build.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try Build.reject(bad_build, "DeadlineExceeded");
    var page = try Build.call(id, build_input, build_request);
    defer page.deinit();
    try std.testing.expect(page.value == .page);
    try std.testing.expectEqual(@as(u64, 4), (try handle.db.orderedApplyReceipt()).?.index);
    var replay = try local.storage_db_relational_index_owner_control.PreparedBuild.replayPrepared(a, handle.db.core, page.value.page);
    defer replay.deinit();
    try handle.db.applyCommittedRaftIndexBuild(&replay, 11, .{ .term = 3, .index = 5 });
    var complete = try Build.call(id, build_input, build_request);
    defer complete.deinit();
    try std.testing.expect(complete.value == .progress);
    try std.testing.expectEqual(.ready, complete.value.progress.state);
    try std.testing.expectEqual(@as(u64, 5), complete.value.progress.position.?.raft.index);
    try std.testing.expectEqual(@as(u64, 1), handle.db.native_index_build_cache.compilations);
    var read_input = build_input;
    read_input.prepare = 0;
    var reread = try Build.call(id, read_input, build_request);
    defer reread.deinit();
    try std.testing.expectEqualDeep(complete.value.progress, reread.value.progress);
    const SourceRead = struct {
        fn call(owner: ?*anyopaque, input: kernel_owner_abi.RaftIndexOwnerSourceRequest, expected: contract.Identity) !std.json.Parsed(local.storage_db_relational_index_owner_control.SourceWire) {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexSourceJson(owner, &input, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, status);
            if (input.consumed_only != 0) try std.testing.expect(response.len < 32 * 1024);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            var parsed = try std.json.parseFromSlice(local.storage_db_relational_index_owner_control.SourceWire, std.testing.allocator, response.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
            errdefer parsed.deinit();
            try parsed.value.requireRaftIdentity(expected);
            return parsed;
        }
        fn reject(input: kernel_owner_abi.RaftIndexOwnerSourceRequest, name: []const u8) !void {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexSourceJson(null, &input, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expect(status != .ok and response.ptr == null and response.len == 0);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            try std.testing.expectEqual(kernel_owner_abi.RaftIndexOwnerSourceRequest.operation, failure.operation);
            try std.testing.expectEqualStrings(name, failure.errorName());
        }
    };
    const source_input: kernel_owner_abi.RaftIndexOwnerSourceRequest = .{ .table_name = .fromSlice("items"), .identity_json = .fromSlice(encoded) };
    var bad_source = source_input;
    bad_source.consumed_only = 2;
    try SourceRead.reject(bad_source, "InvalidArgument");
    bad_source = source_input;
    bad_source.identity_json = .{ .ptr = @ptrFromInt(1), .len = contract.Identity.max_json_bytes + 1 };
    try SourceRead.reject(bad_source, "InvalidArgument");
    bad_source = source_input;
    bad_source.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try SourceRead.reject(bad_source, "DeadlineExceeded");
    var source_wire = try SourceRead.call(id, source_input, identity);
    defer source_wire.deinit();
    try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, source_wire.value.requireIdentity(identity));
    var decoded_source = try source_wire.value.decodeRaft(a, identity);
    defer decoded_source.deinit();
    try decoded_source.requireRaftIdentity(identity);
    try std.testing.expectEqual(@as(usize, 0), decoded_source.batch.?.rows().len);
    try std.testing.expectEqual(@as(u64, 5), (try decoded_source.batch.?.header.orderedPosition()).raft.index);
    try std.testing.expectEqual(@as(u64, 5), (try handle.db.orderedApplyReceipt()).?.index);
    _ = try decoded_source.digest();
    // Supplied-entry target qualification, not a complete source closure.
    const native = local.storage_db_relational_index_owner_control;
    const claim_command: native.ClaimCommand = .{ .binding = recovered.binding.?, .claims = &.{.{ .tuple = "target-tuple", .parent_table = "items", .parent_key = "row", .schema_version = 2 }} };
    const claim_json = try std.json.Stringify.valueAlloc(a, claim_command, .{});
    defer a.free(claim_json);
    const Claims = struct {
        fn call(owner: ?*anyopaque, input: kernel_owner_abi.RaftIndexOwnerClaimsRequest, expected: native.ClaimCommand) !?native.DeliveredClaims {
            var response: kernel_owner_abi.OwnedBytes = .{};
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const status = server_api.storageOwnerRaftIndexClaimsJson(owner, &input, &response, &failure);
            defer freeRawBuffer(response.ptr, response.len);
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, status);
            try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
            var parsed = try std.json.parseFromSlice(?native.DeliveredClaims, std.testing.allocator, response.slice(), .{ .ignore_unknown_fields = false });
            defer parsed.deinit();
            if (parsed.value) |outcome| try outcome.validateFor(expected);
            return parsed.value;
        }
    };
    const claim_input: kernel_owner_abi.RaftIndexOwnerClaimsRequest = .{ .table_name = .fromSlice("items"), .command_json = .fromSlice(claim_json) };
    try std.testing.expect(try Claims.call(id, claim_input, claim_command) == null);
    try std.testing.expectEqual(@as(u64, 5), (try handle.db.orderedApplyReceipt()).?.index);
    var claims = try handle.db.prepareNativeIndexOwnerClaims(claim_command);
    defer claims.deinit();
    try handle.db.applyCommittedRaftIndexClaims(&claims, 11, .{ .term = 3, .index = 6 });
    const delivered = (try Claims.call(id, claim_input, claim_command)).?;
    try std.testing.expect(delivered.duplicate and delivered.claims_added == 0);
    try std.testing.expectEqual(@as(u64, 6), delivered.position.raft.index);
    try handle.db.applyCommittedRaftIndexClaims(&claims, 11, .{ .term = 4, .index = 7 });
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = identity.namespace });
    const retained_delivery = (try Claims.call(id, claim_input, claim_command)).?;
    try std.testing.expectEqualDeep(delivered, retained_delivery);
    try std.testing.expectEqual(@as(u64, 7), (try handle.db.orderedApplyReceipt()).?.index);
    // Synthetic accepted metadata qualifies actual consumption/recovery, not
    // the receiver's separate live metadata authorization.
    const Source = local.storage_db_relational_index_owner_job.private_claims.SourceStream;
    const eof = decoded_source.batch.?.header;
    var accepted: Source.Accepted = .{ .metadata_incarnation = @splat('1'), .binding_digest = local.storage_db_relational_integrity_contract.hash(&try recovered.binding.?.encode()), .scope_digest = eof.bytes[40..72].*, .ordinal = 1, .rows = 0, .batch_rows = 0, .source_sequence = 5, .batch_digest = eof.digest(), .logical_digest = @splat(1), .previous_decision = @splat(0), .decision_digest = @splat(0), .state = .ready };
    accepted.decision_digest = accepted.computedDigest();
    var consumption = try handle.db.prepareNativeIndexSourceConsumption(.{ .binding = recovered.binding.?, .accepted = accepted });
    defer consumption.deinit();
    try handle.db.applyCommittedRaftIndexConsumption(&consumption, 11, .{ .term = 4, .index = 8 });
    var projected_input = source_input;
    projected_input.consumed_only = 1;
    var consumed = try SourceRead.call(id, projected_input, identity);
    defer consumed.deinit();
    try std.testing.expect(consumed.value.header == null and consumed.value.payload_b64 == null);
    const retained_consumption = consumed.value.consumed.?;
    try std.testing.expectEqual(@as(u64, 8), retained_consumption.position.raft.index);
    try handle.db.applyCommittedRaftIndexConsumption(&consumption, 11, .{ .term = 5, .index = 9 });
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = identity.namespace });
    var consumed_retry = try SourceRead.call(id, projected_input, identity);
    defer consumed_retry.deinit();
    try std.testing.expectEqualDeep(retained_consumption, consumed_retry.value.consumed.?);
    try std.testing.expectEqual(@as(u64, 9), (try handle.db.orderedApplyReceipt()).?.index);
    var validation_request = build_request;
    const expected = expected: {
        var read = try handle.db.core.store.beginReadTxn();
        defer read.abort();
        const address = try Integrity.Address.init(decoded_source.batch.?.scope.generation, "target-tuple");
        const claim = try Integrity.Claim.decode(&address.claimKey(), try read.get(&address.claimKey()));
        const head = (try Source.load(&read, recovered.binding.?)).?;
        break :expected local.storage_db_relational_index_owner_job.private_claims.TargetExpectation{ .metadata_incarnation = accepted.metadata_incarnation, .binding_digest = accepted.binding_digest, .generation = address.generation, .completion_revision = 1, .source_consumption_digest = try retained_consumption.prefix().digest(), .source_progress_digest = head.progress_digest, .table_name_digest = Integrity.hash("items"), .rows = 1, .inventory_xor = claim.memberDigest(), .provenance = @splat(9) };
    };
    validation_request.target_expectation = expected;
    const validation_json = try std.json.Stringify.valueAlloc(a, validation_request, .{});
    defer a.free(validation_json);
    const validation_input: kernel_owner_abi.RaftIndexOwnerBuildRequest = .{ .table_name = .fromSlice("items"), .request_json = .fromSlice(validation_json) };
    var next_index: u64 = 10;
    var validation_turns: usize = 0;
    while (validation_turns < 32) : (validation_turns += 1) {
        var validation_step = try Build.call(id, validation_input, validation_request);
        defer validation_step.deinit();
        const entry: local.storage_db_apply_receipts.OrderedApplyReceipt = .{ .term = 6, .index = next_index };
        switch (validation_step.value) {
            .inventory_page => |command| {
                const batch = batch: {
                    var read = try handle.db.core.store.beginReadTxn();
                    defer read.abort();
                    break :batch try local.storage_db_relational_index_owner_job.private_claims.InventoryValidation.Prepared.replay(a, &read, command);
                };
                var prepared: native.PreparedInventoryValidation = .{ .alloc = a, .batch = batch };
                defer prepared.deinit();
                try handle.db.applyCommittedRaftIndexInventory(&prepared, 11, entry);
            },
            .generation_page => |command| {
                var prepared = try native.PreparedGenerationValidation.replay(a, handle.db.core, command);
                defer prepared.deinit();
                try handle.db.applyCommittedRaftIndexGeneration(&prepared, 11, entry);
            },
            .validation => |progress| {
                try progress.requireReady();
                break;
            },
            else => return error.TestUnexpectedResult,
        }
        next_index += 1;
    }
    try std.testing.expect(validation_turns < 32);
    var audit_dir = try TestDirectory.init("raft-index-capi-audit");
    defer audit_dir.cleanup();
    const root = try local.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, audit_dir.path());
    const root_json = try std.json.Stringify.valueAlloc(a, native.AuditRoot{ .root_dir = audit_dir.path(), .root_incarnation = root.root_incarnation }, .{});
    defer a.free(root_json);
    var audit_input = validation_input;
    audit_input.prepare = 2;
    audit_input.audit_root_json = .fromSlice(root_json);
    var audit_turns: usize = 0;
    const logical = audited: while (audit_turns < 32) : (audit_turns += 1) {
        var audit_step = try Build.call(id, audit_input, validation_request);
        defer audit_step.deinit();
        if (audit_step.value.audit.outcome.audit.generation) |fields| if (fields.phase == .ready) break :audited try audit_step.value.audit.outcome.logicalCommand();
    } else return error.TestUnexpectedResult;
    var seal: native.PreparedValidationSeal = .{ .alloc = a, .command = logical };
    defer seal.deinit();
    try handle.db.applyCommittedRaftIndexValidation(&seal, 11, .{ .term = 7, .index = next_index });
    var sealed = try Build.call(id, audit_input, validation_request);
    defer sealed.deinit();
    try std.testing.expectEqual(@as(u64, next_index), sealed.value.audit.seal.?.position.raft.index);
    try handle.db.applyCommittedRaftIndexValidation(&seal, 11, .{ .term = 8, .index = next_index + 1 });
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = identity.namespace });
    var sealed_retry = try Build.call(id, audit_input, validation_request);
    defer sealed_retry.deinit();
    try std.testing.expectEqualDeep(sealed.value.audit, sealed_retry.value.audit);
    for ([_]bool{ false, true }) |visited_owner| {
        const CancellationProbe = struct {
            fn call(owner: ?*anyopaque, work: contract.CancellationRequest, prepare_work: bool) !std.json.Parsed(contract.CancellationPreparation) {
                const cancel_encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, work, .{});
                defer std.testing.allocator.free(cancel_encoded);
                var cancel_output: kernel_owner_abi.OwnedBytes = .{};
                defer freeRawBuffer(cancel_output.ptr, cancel_output.len);
                var cancel_failure: kernel_owner_abi.FailureIdentity = .{};
                try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerRaftIndexCancellationJson(owner, &.{ .table_name = .fromSlice("items"), .request_json = .fromSlice(cancel_encoded), .prepare = @intFromBool(prepare_work) }, &cancel_output, &cancel_failure));
                var cancel_parsed = try std.json.parseFromSlice(contract.CancellationPreparation, std.testing.allocator, cancel_output.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
                errdefer cancel_parsed.deinit();
                try cancel_parsed.value.validateFor(work);
                return cancel_parsed;
            }
        };
        var cancel_directory = try TestDirectory.init("raft-index-capi-cancel");
        defer cancel_directory.cleanup();
        const cancel_options: db_mod.OpenOptions = .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = identity.namespace };
        {
            var seed = try db_mod.DB.open(a, cancel_directory.path(), cancel_options);
            defer seed.close();
            if (visited_owner) {
                var source_read = try handle.db.core.store.beginReadTxn();
                defer source_read.abort();
                var source_cursor = try source_read.openCursor();
                defer source_cursor.close();
                var destination = try seed.core.store.runtime_store.beginWrite();
                errdefer destination.abort();
                var item = try source_cursor.first();
                while (item) |kv| : (item = try source_cursor.next()) try destination.put(kv.key, kv.value);
                try destination.commit();
            } else {
                try seed.setSchemaJson(a, before);
                try seed.core.store.putBatch(&.{.{ .key = local.storage_db_relational_integrity_catalog.key, .value = prior.value }}, &.{});
            }
        }
        var cancel_handle: Handle = .{ .alloc = a, .db = try db_mod.DB.open(a, cancel_directory.path(), cancel_options), .storage_owner_table_name = @constCast("items"), .storage_owner_group_id = 11 };
        defer cancel_handle.db.close();
        const cancel_id = try registerTestHandle(&cancel_handle);
        defer unregisterTestHandle(cancel_id);
        const cancel_input: contract.CancellationRequest = .{ .cancel = header };
        var cancel_index = next_index + 2;
        var cancel_turns: usize = 0;
        const canceled_record = completed: while (cancel_turns < 32) : (cancel_turns += 1) {
            var cancel_step = try CancellationProbe.call(cancel_id, cancel_input, true);
            defer cancel_step.deinit();
            if (cancel_step.value.progress.cancel.completed) |record| break :completed record;
            const selected = cancel_step.value.command orelse cold: {
                try std.testing.expect(cancel_step.value.progress.cancel.intent != null and cancel_step.value.progress.cancel.binding == null);
                const cold_preparation = try Prepare.call(cancel_id, prepare_request, header, local.storage_db_relational_index_inputs.digest(candidate.inputs.bytes));
                break :cold contract.Command{ .cancel_control = .{ .effect = .admitted, .binding = cold_preparation.binding, .inputs_b64 = admission.command.inputs_b64 } };
            };
            try @import("../storage/server_db_adapter.zig").applyOrderedGroup(&cancel_handle.db, 11, .{ .relational_index_owner_control = selected }, .{ .term = 20, .index = cancel_index });
            cancel_index += 1;
            if (cancel_turns == 0) {
                cancel_handle.db.close();
                cancel_handle.db = try db_mod.DB.open(a, cancel_directory.path(), cancel_options);
            }
        } else return error.TestUnexpectedResult;
        try std.testing.expect(cancel_turns > 2);
        const cancel_release_input: contract.CancellationRequest = .{ .release = .{ .canceled = canceled_record, .metadata_decision = @splat(13) } };
        var terminal_step = try CancellationProbe.call(cancel_id, cancel_release_input, true);
        defer terminal_step.deinit();
        const terminal_command = terminal_step.value.command orelse return error.TestUnexpectedResult;
        try @import("../storage/server_db_adapter.zig").applyOrderedGroup(&cancel_handle.db, 11, .{ .relational_index_owner_control = terminal_command }, .{ .term = 20, .index = cancel_index });
        cancel_handle.db.close();
        cancel_handle.db = try db_mod.DB.open(a, cancel_directory.path(), cancel_options);
        try @import("../storage/server_db_adapter.zig").applyOrderedGroup(&cancel_handle.db, 11, .{ .relational_index_owner_control = terminal_command }, .{ .term = 21, .index = cancel_index + 1 });
        var terminal_retry = try CancellationProbe.call(cancel_id, cancel_release_input, false);
        defer terminal_retry.deinit();
        try std.testing.expectEqual(cancel_index, terminal_retry.value.progress.release.?.position.raft.index);
        try std.testing.expect(terminal_retry.value.command == null);
    }
    const Lifecycle = struct {
        fn call(owner: ?*anyopaque, work: contract.LifecycleRequest, prepare: bool, root_bytes: []const u8) !std.json.Parsed(contract.LifecyclePreparation) {
            const lifecycle_encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, work, .{});
            defer std.testing.allocator.free(lifecycle_encoded);
            var lifecycle_output: kernel_owner_abi.OwnedBytes = .{};
            defer freeRawBuffer(lifecycle_output.ptr, lifecycle_output.len);
            var lifecycle_failure: kernel_owner_abi.FailureIdentity = .{};
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerRaftIndexLifecycleJson(owner, &.{ .table_name = .fromSlice("items"), .request_json = .fromSlice(lifecycle_encoded), .prepare = @intFromBool(prepare), .audit_root_json = .fromSlice(root_bytes) }, &lifecycle_output, &lifecycle_failure));
            var lifecycle_parsed = try std.json.parseFromSlice(contract.LifecyclePreparation, std.testing.allocator, lifecycle_output.slice(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
            errdefer lifecycle_parsed.deinit();
            try lifecycle_parsed.value.validateFor(work);
            return lifecycle_parsed;
        }
    };
    const install_request: contract.LifecycleRequest = .{ .install = .{ .intent = .{ .validation = sealed_retry.value.audit.seal.?, .metadata_decision = @splat(12) }, .budget = .{ .records = 1, .time_ns = std.time.ns_per_s } } };
    var installation_step = try Lifecycle.call(id, install_request, true, root_json);
    defer installation_step.deinit();
    const install_command = installation_step.value.progress.install.command orelse return error.TestUnexpectedResult;
    try std.testing.expect(installation_step.value.progress.install.installed == null);
    var installation = try native.PreparedInstall.init(a, handle.db.core, install_command, .{});
    defer installation.deinit();
    const install_index = next_index + 2;
    try handle.db.applyCommittedRaftIndexInstallation(&installation, 11, .{ .term = 9, .index = install_index });
    var installed_step = try Lifecycle.call(id, install_request, false, "");
    defer installed_step.deinit();
    try std.testing.expectEqual(install_index, installed_step.value.progress.install.installed.?.position.raft.index);
    try std.testing.expect(installed_step.value.progress.install.physical == null);
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = identity.namespace });
    var installed_retry = try Lifecycle.call(id, install_request, true, root_json);
    defer installed_retry.deinit();
    try std.testing.expectEqualDeep(installed_step.value.progress.install.installed, installed_retry.value.progress.install.installed);
    try std.testing.expectEqualDeep(install_command, installed_retry.value.progress.install.command.?);
    const release_request: contract.LifecycleRequest = .{ .release = .{ .installed = installed_retry.value.progress.install.installed.?, .metadata_decision = @splat(13) } };
    var release_step = try Lifecycle.call(id, release_request, true, "");
    defer release_step.deinit();
    try std.testing.expect(release_step.value.progress.release.record == null);
    var releasing = try native.PreparedRelease.init(a, handle.db.core, release_request.release, .{});
    defer releasing.deinit();
    const release_index = install_index + 1;
    try handle.db.applyCommittedRaftIndexRelease(&releasing, 11, .{ .term = 10, .index = release_index });
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .raft, .identity_namespace = identity.namespace });
    var gc_index = release_index + 1;
    var gc_turns: usize = 0;
    while (gc_turns < 16) : (gc_turns += 1) {
        var gc_step = try Lifecycle.call(id, release_request, true, "");
        defer gc_step.deinit();
        try std.testing.expectEqual(release_index, gc_step.value.progress.release.record.?.position.raft.index);
        if (gc_step.value.progress.release.retired) break;
        var prepared_gc: native.PreparedReleaseGc = .{ .alloc = a, .command = gc_step.value.gc orelse return error.TestUnexpectedResult };
        defer prepared_gc.deinit();
        try handle.db.applyCommittedRaftIndexReleaseGc(&prepared_gc, 11, .{ .term = 11, .index = gc_index });
        gc_index += 1;
    }
    try std.testing.expect(gc_turns > 0 and gc_turns < 16);
    var released_step = try Lifecycle.call(id, release_request, false, "");
    defer released_step.deinit();
    try std.testing.expect(released_step.value.progress.release.retired);
    try std.testing.expect(released_step.value.gc == null);
    try std.testing.expectEqual(release_index, released_step.value.progress.release.record.?.position.raft.index);
}

test "storage owner native index raw admission and bounded controls preserve local allocation and committed proofs" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const before =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"email":{"type":"string"}},"additionalProperties":false}}}}
    ;
    const after =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"email":{"type":"string"}},"additionalProperties":false}}},"relational_indexes":[{"name":"email_idx","keys":[{"column":"email"}]}],"unique_constraints":[{"name":"email_idx","origin":"index","columns":["email"]}]}
    ;
    var directory = try TestDirectory.init("native-index-capi");
    defer directory.cleanup();
    var handle: Handle = .{
        .alloc = a,
        .db = try db_mod.DB.open(a, directory.path(), .{
            .start_optional_runtimes = false,
            .primary_backend = .{ .lsm = .{} },
            .online_source_authority = .native,
            .identity_namespace = .{ .table_id = 101, .shard_id = 11, .range_id = 12 },
        }),
        .storage_owner_table_name = @constCast("items"),
        .storage_owner_group_id = 11,
    };
    defer handle.db.close();
    const id = try registerTestHandle(&handle);
    defer unregisterTestHandle(id);
    try handle.db.setSchemaJson(a, before);
    var schema = try local.schema_mod.parseValidatedTableSchema(a, before);
    defer schema.deinit(a);
    var prior = try local.schema_relational_declarations.compileCatalog(a, schema, 101, null);
    defer prior.deinit();
    try handle.db.core.store.putBatch(&.{.{ .key = local.storage_db_relational_integrity_catalog.key, .value = prior.value }}, &.{});
    var candidate = try local.storage_db_relational_index_candidate.Candidate.prepare(a, 101, before, after, prior.value, "email_idx");
    defer candidate.deinit();
    var prior_digest: [32]u8 = undefined;
    var candidate_digest: [32]u8 = undefined;
    var reservation_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(prior.value, &prior_digest, .{});
    std.crypto.hash.Blake3.hash(candidate.next.value, &candidate_digest, .{});
    std.crypto.hash.Blake3.hash(candidate.reservation.value, &reservation_digest, .{});
    const header: db_mod.DB.NativeIndexOwnerAdmission = .{
        .id = @splat(1),
        .plan_digest = @splat(2),
        .owner_digest = @splat(3),
        .ordinal = 0,
        .fence = .{ .role = .index_build, .transition_id = 7, .attempt = 1, .owner_group_id = 11, .peer_group_id = 11, .namespace = handle.db.core.identity_namespace, .catalog_digest = prior_digest },
        .candidate_digest = candidate_digest,
        .reservation_digest = reservation_digest,
    };
    const json = try std.json.Stringify.valueAlloc(a, header, .{});
    defer a.free(json);
    const identity: db_mod.DB.NativeIndexOwnerIdentity = .{
        .id = header.id,
        .plan_digest = header.plan_digest,
        .owner_digest = header.owner_digest,
        .ordinal = header.ordinal,
        .namespace = header.fence.namespace,
        .owner_group_id = header.fence.owner_group_id,
    };
    const identity_json = try std.json.Stringify.valueAlloc(a, identity, .{});
    defer a.free(identity_json);
    var response: kernel_owner_abi.OwnedBytes = .{};
    const inspection: kernel_owner_abi.NativeIndexOwnerControlRequest = .{
        .operation = .inspect,
        .table_name = .fromSlice("items"),
        .request_json = .fromSlice(identity_json),
    };
    {
        var status_request = inspection;
        status_request.operation = .cancel_inspect;
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &status_request, &response));
        const status_response = response;
        defer freeRawBuffer(status_response.ptr, status_response.len);
        var status = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerCancellationState, a, status_response.slice(), .{});
        defer status.deinit();
        try std.testing.expectEqual(.native, status.value.source.kind);
        try std.testing.expect(status.value.intent == null and status.value.binding == null and status.value.cleanup == null);
    }
    // An absent job cannot attest native mode in a Raft-owned namespace.
    {
        const authority = local.storage_source_authority;
        var txn = try handle.db.core.store.beginReadTxn();
        const original = (try authority.load(&txn)).?;
        txn.abort();
        var raft = original;
        raft.kind = .raft;
        try handle.db.core.store.putBatch(&.{.{ .key = authority.key, .value = &raft.encode() }}, &.{});
        try std.testing.expectError(error.OnlineSourceScopeChanged, handle.db.nativeIndexOwnerState(identity));
        try std.testing.expect(server_api.storageOwnerNativeIndexControlJson(id, &inspection, &response) != .ok);
        try std.testing.expect(response.ptr == null);
        try handle.db.core.store.putBatch(&.{.{ .key = authority.key, .value = &original.encode() }}, &.{});
    }
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &inspection, &response));
    try std.testing.expectEqualStrings("null", response.slice());
    freeRawBuffer(response.ptr, response.len);
    var request: kernel_owner_abi.NativeIndexOwnerControlRequest = .{
        .operation = .admit,
        .table_name = .fromSlice("wrong-table"),
        .request_json = .fromSlice(json),
        .manifest = .fromSlice(candidate.inputs.bytes),
    };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.table_name = .fromSlice("items");
    request.operation = @fromBackingInt(@intCast(99));
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.operation = .admit;
    const manifest = request.manifest;
    request.manifest = .{ .ptr = @ptrFromInt(1), .len = std.math.maxInt(u64) };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = manifest;
    handle.storage_owner_group_id = 99;
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    handle.storage_owner_group_id = 11;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    var admitted = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerOutcome, a, response.slice(), .{});
    defer admitted.deinit();
    freeRawBuffer(response.ptr, response.len);
    try std.testing.expect(!admitted.value.duplicate);
    try std.testing.expect(admitted.value.receipt == null);
    try std.testing.expectEqual(@as(u64, 1), admitted.value.position.sequence);
    const binding = admitted.value.binding;
    for ([_]kernel_owner_abi.NativeIndexOwnerOperation{ .fence, .reserve }, 2..) |operation, sequence| {
        const command: db_mod.DB.NativeIndexOwnerCommand = .{ .effect = if (operation == .fence) .fenced else .reserved, .binding = binding };
        const command_json = try std.json.Stringify.valueAlloc(a, command, .{});
        defer a.free(command_json);
        request.operation = operation;
        request.request_json = .fromSlice(command_json);
        // Non-admission controls must not introduce replacement schema inputs.
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        request.manifest = .{};
        handle.storage_owner_group_id = 99;
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        handle.storage_owner_group_id = 11;
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const effect_response = response;
        defer freeRawBuffer(effect_response.ptr, effect_response.len);
        var outcome = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerOutcome, a, response.slice(), .{});
        defer outcome.deinit();
        try std.testing.expect(!outcome.value.duplicate);
        try std.testing.expectEqual(@as(u64, sequence), outcome.value.position.sequence);
        try std.testing.expect(outcome.value.receipt != null);
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &inspection, &response));
        const state_response = response;
        defer freeRawBuffer(state_response.ptr, state_response.len);
        const Binding = @TypeOf(binding);
        var observed = try std.json.parseFromSlice(?Binding, a, response.slice(), .{});
        defer observed.deinit();
        try std.testing.expectEqual(if (operation == .fence) local.storage_db_relational_index_owner_job.Phase.fencing else .reserved, observed.value.?.phase);
        try std.testing.expectEqual(binding.inputs_digest, observed.value.?.inputs_digest);
        const receipt_json = try std.json.Stringify.valueAlloc(a, db_mod.DB.NativeIndexOwnerReceiptRequest{
            .identity = identity,
            .effect = if (operation == .fence) .fenced else .reserved,
        }, .{});
        defer a.free(receipt_json);
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &.{
            .operation = .receipt,
            .table_name = .fromSlice("items"),
            .request_json = .fromSlice(receipt_json),
        }, &response));
        const recovered_response = response;
        defer freeRawBuffer(recovered_response.ptr, recovered_response.len);
        var recovered = try std.json.parseFromSlice(?db_mod.DB.NativeIndexOwnerOutcome, a, recovered_response.slice(), .{});
        defer recovered.deinit();
        try std.testing.expect(recovered.value.?.duplicate);
        try std.testing.expect(!recovered.value.?.replication_pending);
        try std.testing.expectEqual(outcome.value.position, recovered.value.?.position);
        try std.testing.expectEqual(try outcome.value.receipt.?.digest(), try recovered.value.?.receipt.?.digest());
        request.manifest = .fromSlice(candidate.inputs.bytes);
    }
    // Exercise the actual ordered DB path and normalized standby ingress.
    // This does not authenticate/activate a mounted distributed producer.
    {
        var reserved_binding = binding;
        reserved_binding.phase = .reserved;
        const tuple = "compiled\x00\xff\x80-owner-claim";
        var text = tuple.*;
        var prepared_claims = try handle.db.prepareNativeIndexOwnerClaims(.{
            .binding = reserved_binding,
            .claims = &.{.{
                .tuple = &text,
                .parent_table = "items",
                .parent_key = "claim-owner",
                .schema_version = binding.physical_candidate.schema_version,
            }},
        });
        defer prepared_claims.deinit();
        @memset(&text, 'x');
        try prepared_claims.preparePayload();
        const encoded = try std.json.Stringify.valueAlloc(a, prepared_claims.command, .{});
        defer a.free(encoded);
        var claim_request: kernel_owner_abi.NativeIndexOwnerControlRequest = .{
            .operation = .claims,
            .table_name = .fromSlice("items"),
            .request_json = .fromSlice(encoded),
        };
        var claim_response: kernel_owner_abi.OwnedBytes = .{};
        claim_request.manifest = .fromSlice("not-permitted");
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
        try std.testing.expect(claim_response.ptr == null);
        claim_request.manifest = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
        const claimed_buffer = claim_response;
        defer freeRawBuffer(claimed_buffer.ptr, claimed_buffer.len);
        var parsed_claimed = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerClaimOutcome, a, claimed_buffer.slice(), .{});
        defer parsed_claimed.deinit();
        const claimed = parsed_claimed.value;
        try claimed.validateFor(prepared_claims.command);
        var invalid_receipt = claimed;
        invalid_receipt.claims_digest[0] ^= 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, invalid_receipt.validateFor(prepared_claims.command));
        invalid_receipt = claimed;
        invalid_receipt.position.namespace.range_id += 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, invalid_receipt.validateFor(prepared_claims.command));
        invalid_receipt = claimed;
        invalid_receipt.duplicate = true;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, invalid_receipt.validateFor(prepared_claims.command));
        invalid_receipt = claimed;
        invalid_receipt.replication_pending = true;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, invalid_receipt.validateFor(prepared_claims.command));
        try std.testing.expect(!claimed.duplicate and !claimed.replication_pending);
        try std.testing.expectEqual(@as(usize, 1), claimed.claims_added);
        try std.testing.expectEqual(@as(u64, 4), claimed.position.sequence);
        const duplicate = try handle.db.applyPreparedNativeIndexOwnerClaims(&prepared_claims, null);
        try std.testing.expect(duplicate.duplicate);
        try std.testing.expectEqual(claimed.position, duplicate.position);
        {
            var stale = prepared_claims.command;
            stale.binding.id[0] ^= 1;
            const rejected = try std.json.Stringify.valueAlloc(a, stale, .{});
            defer a.free(rejected);
            claim_request.request_json = .fromSlice(rejected);
            try std.testing.expectEqual(kernel_owner_abi.Status.private_index_owner_job_changed, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
            try std.testing.expect(claim_response.ptr == null);
            stale.binding = prepared_claims.command.binding;
            stale.binding.fence.owner_group_id += 1;
            const wrong_owner = try std.json.Stringify.valueAlloc(a, stale, .{});
            defer a.free(wrong_owner);
            claim_request.request_json = .fromSlice(wrong_owner);
            try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
            try std.testing.expect(claim_response.ptr == null);
        }
        {
            var different = prepared_claims.command.claims[0];
            different.parent_key = "conflicting-owner";
            const rejected = try std.json.Stringify.valueAlloc(a, db_mod.DB.NativeIndexOwnerClaimCommand{ .binding = reserved_binding, .claims = &.{different} }, .{});
            defer a.free(rejected);
            claim_request.request_json = .fromSlice(rejected);
            try std.testing.expectEqual(kernel_owner_abi.Status.unique_constraint_violation, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
            try std.testing.expect(claim_response.ptr == null);
        }
        {
            const forged = try std.json.Stringify.valueAlloc(a, .{ .binding = reserved_binding, .claims = prepared_claims.command.claims, .position = claimed.position }, .{});
            defer a.free(forged);
            claim_request.request_json = .fromSlice(forged);
            try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
            try std.testing.expect(claim_response.ptr == null);
        }
        // Claim bodies have their own bounded lane, not the fixed 32-KiB
        // control-header limit. Oversized lengths fail before pointer access.
        claim_request.request_json = .{ .len = local.storage_db_relational_index_owner_control.max_claim_wire_bytes + 1 };
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
        try std.testing.expect(claim_response.ptr == null);
        claim_request.request_json = .{ .len = 1 };
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
        try std.testing.expect(claim_response.ptr == null);
        const padded = try a.alloc(u8, 32 * 1024 + encoded.len);
        defer a.free(padded);
        @memset(padded[0 .. 32 * 1024], ' ');
        @memcpy(padded[32 * 1024 ..], encoded);
        claim_request.request_json = .fromSlice(padded);
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &claim_request, &claim_response));
        const retried_buffer = claim_response;
        defer freeRawBuffer(retried_buffer.ptr, retried_buffer.len);
        var retried = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerClaimOutcome, a, retried_buffer.slice(), .{});
        defer retried.deinit();
        try std.testing.expect(retried.value.duplicate);
        try std.testing.expectEqual(claimed.position, retried.value.position);
        const Frame = local.storage_db_relational_index_owner_control.Frame;
        var wire = try std.json.parseFromSlice(struct { schema_version: u32, request: struct {}, index_owner_control: Frame }, a, try prepared_claims.finalizePayload(claimed.position), .{});
        defer wire.deinit();
        try std.testing.expectEqualSlices(u8, tuple, wire.value.index_owner_control.effect.claims.claims[0].tuple);
        try handle.db.applyReplicatedBatch(.{ .request = .{}, .index_owner_control = wire.value.index_owner_control, .receipt = .{ .native = claimed.position } }, 1);
        try handle.db.applyReplicatedBatch(.{ .request = .{}, .index_owner_control = wire.value.index_owner_control, .receipt = .{ .native = claimed.position } }, 1);
        var corrupt_frame = wire.value.index_owner_control;
        corrupt_frame.position.sequence += 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, handle.db.applyReplicatedBatch(.{ .request = .{}, .index_owner_control = corrupt_frame, .receipt = .{ .native = corrupt_frame.position } }, 2));
        try std.testing.expectEqual(@as(u64, 1), try handle.db.replicationAppliedSequence());
    }
    var foreign = identity;
    foreign.id[0] ^= 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, handle.db.nativeIndexOwnerState(foreign));
    foreign = identity;
    foreign.namespace.range_id += 1;
    try std.testing.expectError(error.IdentityNamespaceMismatch, handle.db.nativeIndexOwnerState(foreign));
    try std.testing.expectEqual(@as(u32, 1), handle.db.core.schema.?.version);

    var build_position: @FieldType(db_mod.DB.NativeIndexOwnerOutcome, "position") = undefined;
    {
        var reserved_binding = binding;
        reserved_binding.phase = .reserved;
        const build = try db_mod.DB.NativeIndexOwnerBuildRequest.init(identity, reserved_binding, .{});
        const encoded = try std.json.Stringify.valueAlloc(a, build, .{});
        defer a.free(encoded);
        var build_request: kernel_owner_abi.NativeIndexOwnerControlRequest = .{ .operation = .build, .table_name = .fromSlice("items"), .request_json = .fromSlice(encoded), .control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 } };
        var built: kernel_owner_abi.OwnedBytes = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.deadline_exceeded, server_api.storageOwnerNativeIndexControlJson(id, &build_request, &built));
        try std.testing.expect(built.ptr == null);
        build_request.control = .{};
        handle.storage_owner_group_id = 99;
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &build_request, &built));
        handle.storage_owner_group_id = 11;
        {
            var invalid_budget = build;
            invalid_budget.budget.records = 0;
            const rejected = try std.json.Stringify.valueAlloc(a, invalid_budget, .{});
            defer a.free(rejected);
            var rejected_request = build_request;
            rejected_request.request_json = .fromSlice(rejected);
            try std.testing.expectEqual(kernel_owner_abi.Status.invalid_relational_index_budget, server_api.storageOwnerNativeIndexControlJson(id, &rejected_request, &built));
            try std.testing.expect(built.ptr == null);
        }
        for (0..2) |attempt| {
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &build_request, &built));
            const raw = built;
            defer freeRawBuffer(raw.ptr, raw.len);
            var decoded = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerBuildResponse, a, raw.slice(), .{});
            defer decoded.deinit();
            try decoded.value.validateFor(build);
            if (attempt == 0) {
                try std.testing.expectEqual(@as(u64, 5), decoded.value.advanced.position.sequence);
                build_position = decoded.value.advanced.position;
            } else {
                try std.testing.expectEqual(.ready, decoded.value.complete.state);
                try std.testing.expectEqual(@as(u64, 0), decoded.value.complete.rows_scanned);
                try std.testing.expectEqual(build_position, decoded.value.complete.position);
            }
        }
        try std.testing.expectEqual(@as(u64, 1), handle.db.native_index_build_cache.compilations);
        try std.testing.expectEqual(@as(u32, 1), handle.db.core.schema.?.version);
    }
    {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        const encoded = try std.json.Stringify.valueAlloc(a, identity, .{});
        defer a.free(encoded);
        var source_request: kernel_owner_abi.NativeIndexOwnerControlRequest = .{ .operation = .source, .table_name = .fromSlice("items"), .request_json = .fromSlice(encoded), .control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 } };
        var source_response: kernel_owner_abi.OwnedBytes = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.deadline_exceeded, server_api.storageOwnerNativeIndexControlJson(id, &source_request, &source_response));
        try std.testing.expect(source_response.ptr == null);
        source_request.control = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &source_request, &source_response));
        defer freeRawBuffer(source_response.ptr, source_response.len);
        var wire = try std.json.parseFromSlice(native.SourceWire, a, source_response.slice(), .{});
        defer wire.deinit();
        var source_read = try wire.value.decode(a, identity);
        defer source_read.deinit();
        try std.testing.expectEqual(@as(usize, 0), source_read.batch.?.rows().len);
        try std.testing.expectEqual(build_position, try source_read.batch.?.header.position());
        try std.testing.expectEqual(try source_read.digest(), try wire.value.headerCommitment());
        try std.testing.expectEqual(@as(u64, 1), handle.db.native_index_build_cache.compilations);
        // Synthetic metadata acceptance qualifies the compiled storage path,
        // not distributed authorization. Consume the actual empty EOF source.
        const Source = local.storage_db_relational_index_owner_job.private_claims.SourceStream;
        const Integrity = local.storage_db_relational_integrity_contract;
        const eof = source_read.batch.?.header;
        var accepted: Source.Accepted = .{ .metadata_incarnation = @splat('1'), .binding_digest = Integrity.hash(&try source_read.binding.encode()), .scope_digest = eof.bytes[40..72].*, .ordinal = std.mem.readInt(u64, eof.bytes[104..112], .little), .rows = 0, .batch_rows = 0, .source_sequence = (try eof.position()).sequence, .batch_digest = eof.digest(), .logical_digest = try source_read.digest(), .previous_decision = @splat(0), .decision_digest = @splat(0), .state = .ready };
        accepted.decision_digest = accepted.computedDigest();
        try accepted.requireFor(source_read.binding, eof);
        const consume: native.ConsumeCommand = .{ .binding = source_read.binding, .accepted = accepted };
        const consume_json = try std.json.Stringify.valueAlloc(a, consume, .{});
        defer a.free(consume_json);
        var consumed_bytes: kernel_owner_abi.OwnedBytes = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &.{ .operation = .consume, .table_name = .fromSlice("items"), .request_json = .fromSlice(consume_json) }, &consumed_bytes));
        defer freeRawBuffer(consumed_bytes.ptr, consumed_bytes.len);
        var consumed = try std.json.parseFromSlice(native.ConsumeOutcome, a, consumed_bytes.slice(), .{});
        defer consumed.deinit();
        try consumed.value.validateFor(consume);
        const expected: local.storage_db_relational_index_owner_job.private_claims.TargetExpectation = expected: {
            var read = try handle.db.core.store.beginReadTxn();
            defer read.abort();
            const address = try Integrity.Address.init(source_read.batch.?.scope.generation, "compiled\x00\xff\x80-owner-claim");
            const claim = try Integrity.Claim.decode(&address.claimKey(), try read.get(&address.claimKey()));
            const head = (try Source.load(&read, source_read.binding)).?;
            break :expected .{ .metadata_incarnation = accepted.metadata_incarnation, .binding_digest = accepted.binding_digest, .generation = address.generation, .completion_revision = 1, .source_consumption_digest = try consumed.value.record.?.prefix().digest(), .source_progress_digest = head.progress_digest, .table_name_digest = Integrity.hash("items"), .rows = 1, .inventory_xor = claim.memberDigest(), .provenance = @splat(9) };
        };
        var validation = try native.BuildRequest.init(identity, source_read.binding, .{ .records = 1 });
        validation.target_expectation = expected;
        const validation_json = try std.json.Stringify.valueAlloc(a, validation, .{});
        defer a.free(validation_json);
        // The provisioned signing authority can own many physical DB roots.
        var signing_directory = try TestDirectory.init("native-index-signing-root");
        defer signing_directory.cleanup();
        const root_key = try local.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, signing_directory.path());
        try std.testing.expect(root_key.root_incarnation != handle.db.root_incarnation);
        const root: native.AuditRoot = .{ .root_dir = signing_directory.path(), .root_incarnation = root_key.root_incarnation };
        const root_json = try std.json.Stringify.valueAlloc(a, root, .{});
        defer a.free(root_json);
        var validate_request: kernel_owner_abi.NativeIndexOwnerControlRequest = .{ .operation = .build, .table_name = .fromSlice("items"), .request_json = .fromSlice(validation_json) };
        var validated: kernel_owner_abi.OwnedBytes = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &validate_request, &validated));
        validate_request.manifest = .{ .ptr = @ptrFromInt(1), .len = native.AuditRoot.max_wire_bytes + 1 };
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &validate_request, &validated));
        validate_request.manifest = .fromSlice(root_json);
        var canonical_ready = false;
        var audited = false;
        var logical_receipt: ?local.storage_db_relational_index_publication_progress.Receipt = null;
        var physical_digest: ?[32]u8 = null;
        for (0..32) |_| {
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &validate_request, &validated));
            const buffer = validated;
            defer freeRawBuffer(buffer.ptr, buffer.len);
            var result = try std.json.parseFromSlice(native.BuildResponse, a, buffer.slice(), .{});
            defer result.deinit();
            try result.value.validateFor(validation);
            switch (result.value) {
                .inventory => |value| {
                    try std.testing.expect(value.record.fields.phase != .failed);
                    build_position = value.position;
                },
                .generation => |value| {
                    try std.testing.expect(value.record.fields.phase != .failed);
                    build_position = value.position;
                    if (value.record.fields.phase == .ready) {
                        try std.testing.expect(!value.duplicate);
                        canonical_ready = true;
                        var wrong = root;
                        wrong.root_incarnation ^= 1;
                        const wrong_json = try std.json.Stringify.valueAlloc(a, wrong, .{});
                        defer a.free(wrong_json);
                        var rejected = validate_request;
                        rejected.manifest = .fromSlice(wrong_json);
                        try std.testing.expectEqual(kernel_owner_abi.Status.private_index_root_recovery_required, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &validated));
                        try std.testing.expect(validated.ptr == null);
                    }
                },
                .audit => |value| {
                    try std.testing.expect(canonical_ready);
                    try value.audit.validateFor(expected, root.root_incarnation);
                    try std.testing.expectEqual(handle.db.root_incarnation, value.audit.physical_root_incarnation);
                    var read = try handle.db.core.store.beginReadTxn();
                    defer read.abort();
                    try std.testing.expectEqual(build_position.sequence, (try local.storage_source_authority.load(&read)).?.sequence);
                    if (value.audit.generation) |fields| {
                        try std.testing.expect(fields.phase != .failed);
                        try std.testing.expect(fields.phase != .ready);
                    }
                },
                .validated => |value| {
                    try std.testing.expect(canonical_ready);
                    try std.testing.expectEqual(handle.db.root_incarnation, value.physical.audit.physical_root_incarnation);
                    try std.testing.expectEqual(@as(u64, 1), value.physical.audit.inventory.rows);
                    try std.testing.expectEqual(@as(?u64, 0), value.physical.audit.source_members);
                    try std.testing.expectEqualDeep(@as([3]u64, @splat(0)), value.physical.audit.generation.?.counts);
                    try std.testing.expect(!value.logical.duplicate);
                    try std.testing.expect(value.logical.receipt != null);
                    try std.testing.expect(value.logical.position.sequence > build_position.sequence);
                    logical_receipt = value.logical.receipt;
                    physical_digest = try value.physical.readyDigest();
                    build_position = value.logical.position;
                    var changed = value.physical;
                    changed.audit.inventory_canonical_digest[0] ^= 1;
                    try std.testing.expectError(error.InvalidRelationalIndexValidation, handle.db.sealNativeIndexOwnerValidationAudited(validation, changed, .{}));
                    changed = value.physical;
                    changed.audit.physical_root_incarnation ^= 1;
                    try std.testing.expectError(error.PrivateIndexAuditScopeChanged, handle.db.sealNativeIndexOwnerValidationAudited(validation, changed, .{}));
                    audited = true;
                    break;
                },
                else => return error.TestUnexpectedResult,
            }
        }
        try std.testing.expect(audited);
        {
            var sealed_read = try handle.db.core.store.beginReadTxn();
            defer sealed_read.abort();
            const sealed = (try local.storage_db_relational_index_validation.Seal.load(a, &sealed_read, source_read.binding)).?;
            try testNativeIndexInstallationInterface(&handle.db, .{ .validation = sealed, .metadata_decision = @splat(7) });
        }
        {
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &validate_request, &validated));
            defer freeRawBuffer(validated.ptr, validated.len);
            var duplicate = try std.json.parseFromSlice(native.BuildResponse, a, validated.slice(), .{});
            defer duplicate.deinit();
            try duplicate.value.validateFor(validation);
            try std.testing.expect(duplicate.value == .validated and duplicate.value.validated.logical.duplicate);
            try std.testing.expectEqualDeep(logical_receipt.?, duplicate.value.validated.logical.receipt.?);
        }
        {
            // Privileged physical-incarnation replacement, not a snapshot
            // import test. Keep the primary/canonical bytes and parent key,
            // replace only the actual DB identity while it is closed, and
            // prove that the old ready checkpoint cannot skip the new audit.
            const Identity = local.storage_db_root_identity;
            var replacement = try TestDirectory.init("native-index-replacement-identity");
            defer replacement.cleanup();
            const next = try Identity.loadOrCreate(a, std.testing.io, replacement.path());
            const next_path = try Identity.checkpointPathAlloc(a, replacement.path());
            defer a.free(next_path);
            const live_path = try Identity.checkpointPathAlloc(a, directory.path());
            defer a.free(live_path);
            const bytes = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, next_path, a, .limited(1024));
            defer a.free(bytes);
            try std.testing.expect(next.incarnation != handle.db.root_incarnation);
            handle.db.close();
            _ = try local.storage_db_native_backup.writeFileDurable(std.testing.io, live_path, bytes);
            handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .native, .identity_namespace = header.fence.namespace });
            try std.testing.expectEqual(next.incarnation, handle.db.root_incarnation);
            try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &validate_request, &validated));
            defer freeRawBuffer(validated.ptr, validated.len);
            var fresh = try std.json.parseFromSlice(native.BuildResponse, a, validated.slice(), .{});
            defer fresh.deinit();
            try fresh.value.validateFor(validation);
            try std.testing.expect(fresh.value == .audit);
            try std.testing.expectEqual(root.root_incarnation, fresh.value.audit.audit.root_incarnation);
            try std.testing.expectEqual(next.incarnation, fresh.value.audit.audit.physical_root_incarnation);
            try std.testing.expectEqual(.scanning, fresh.value.audit.audit.inventory.phase);
            try std.testing.expectEqual(@as(u64, 0), fresh.value.audit.audit.inventory.rows);
            try std.testing.expect(fresh.value.audit.audit.generation == null);
            {
                var read = try handle.db.core.store.beginReadTxn();
                defer read.abort();
                try std.testing.expectEqual(build_position.sequence, (try local.storage_source_authority.load(&read)).?.sequence);
            }
            var renewed = false;
            for (0..32) |_| {
                var output: kernel_owner_abi.OwnedBytes = .{};
                try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &validate_request, &output));
                defer freeRawBuffer(output.ptr, output.len);
                var result = try std.json.parseFromSlice(native.BuildResponse, a, output.slice(), .{});
                defer result.deinit();
                try result.value.validateFor(validation);
                if (result.value == .validated) {
                    const value = result.value.validated;
                    try std.testing.expect(value.logical.duplicate);
                    try std.testing.expectEqualDeep(logical_receipt.?, value.logical.receipt.?);
                    try std.testing.expectEqual(next.incarnation, value.physical.audit.physical_root_incarnation);
                    try std.testing.expect(!std.mem.eql(u8, &physical_digest.?, &try value.physical.readyDigest()));
                    renewed = true;
                    break;
                }
                try std.testing.expect(result.value == .audit);
            }
            try std.testing.expect(renewed);
        }
    }
    request.operation = .cancel_intent;
    request.request_json = .fromSlice(json);
    // Cancellation has a fixed identity header, never replacement inputs.
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .{};
    handle.storage_owner_group_id = 99;
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    handle.storage_owner_group_id = 11;
    var cancel_position: @FieldType(db_mod.DB.NativeIndexOwnerCancellationOutcome, "position") = undefined;
    for (0..2) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const cancel_response = response;
        defer freeRawBuffer(cancel_response.ptr, cancel_response.len);
        // Strict decoding also proves no publication receipt was returned.
        var canceled = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerCancellationOutcome, a, cancel_response.slice(), .{});
        defer canceled.deinit();
        try std.testing.expectEqual(attempt != 0, canceled.value.duplicate);
        try std.testing.expect(!canceled.value.replication_pending);
        try std.testing.expectEqual(build_position.sequence + 1, canceled.value.position.sequence);
        cancel_position = canceled.value.position;
    }
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{
        .start_optional_runtimes = false,
        .primary_backend = .{ .lsm = .{} },
        .online_source_authority = .native,
        .identity_namespace = header.fence.namespace,
    });
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    const recovered_cancel_response = response;
    defer freeRawBuffer(recovered_cancel_response.ptr, recovered_cancel_response.len);
    var recovered_cancel = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerCancellationOutcome, a, recovered_cancel_response.slice(), .{});
    defer recovered_cancel.deinit();
    try std.testing.expect(recovered_cancel.value.duplicate);
    try std.testing.expectEqual(cancel_position, recovered_cancel.value.position);
    var late = try handle.db.prepareNativeIndexOwnerControl(.{ .effect = .reserved, .binding = binding });
    defer late.deinit();
    try std.testing.expectError(error.PrivateIndexPublicationCanceled, handle.db.applyPreparedNativeIndexOwnerControl(&late, null));
    {
        var reserved_binding = binding;
        reserved_binding.phase = .reserved;
        const encoded = try std.json.Stringify.valueAlloc(a, db_mod.DB.NativeIndexOwnerClaimCommand{
            .binding = reserved_binding,
            .claims = &.{.{ .tuple = "late-claim", .parent_table = "items", .parent_key = "late-owner", .schema_version = binding.physical_candidate.schema_version }},
        }, .{});
        defer a.free(encoded);
        var rejected: kernel_owner_abi.OwnedBytes = .{};
        try std.testing.expectEqual(kernel_owner_abi.Status.private_index_publication_canceled, server_api.storageOwnerNativeIndexControlJson(id, &.{ .operation = .claims, .table_name = .fromSlice("items"), .request_json = .fromSlice(encoded) }, &rejected));
        try std.testing.expect(rejected.ptr == null);
    }
    request.operation = .cancel_cleanup;
    request.request_json = .fromSlice(identity_json);
    for (0..2) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const cleanup_response = response;
        defer freeRawBuffer(cleanup_response.ptr, cleanup_response.len);
        var cleanup = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerCleanupOutcome, a, cleanup_response.slice(), .{});
        defer cleanup.deinit();
        try std.testing.expectEqual(attempt != 0, cleanup.value.duplicate);
        try std.testing.expect(!cleanup.value.replication_pending);
        try std.testing.expectEqual(cancel_position.sequence + 1, cleanup.value.position.sequence);
        try std.testing.expectEqual(binding.index, cleanup.value.binding.index);
    }
    const Denied = struct {
        fn check(_: *const anyopaque) anyerror!void {
            return error.WriteAdmissionRejected;
        }
    };
    var denied_context: u8 = 0;
    handle.db.local_execution.replication_write_gate = .{ .borrowed = .{
        .ptr = &denied_context,
        .check_fn = Denied.check,
        .allows_background_work = false,
    } };
    defer handle.db.local_execution.replication_write_gate = null;
    try std.testing.expectError(error.WriteAdmissionRejected, handle.db.collectRelationalIndexGarbageStep());
    request.operation = .cancel_gc_page;
    request.manifest = .fromSlice("not-permitted");
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    try std.testing.expect(response.ptr == null);
    request.manifest = .{};
    for (0..3) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const gc_response = response;
        defer freeRawBuffer(gc_response.ptr, gc_response.len);
        var progress = try std.json.parseFromSlice(db_mod.DB.NativeIndexCleanupMaintenanceOutcome, a, gc_response.slice(), .{});
        defer progress.deinit();
        try std.testing.expectEqual(attempt < 2, progress.value.advanced);
        try std.testing.expectEqual(attempt > 0, progress.value.artifacts_retired);
    }
    try std.testing.expectError(error.WriteAdmissionRejected, handle.db.collectRelationalIndexGarbageStep());
    request.operation = .cancel_claim_gc_page;
    request.manifest = .fromSlice("not-permitted");
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    try std.testing.expect(response.ptr == null);
    request.manifest = .{};
    for (0..3) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const claim_response = response;
        defer freeRawBuffer(claim_response.ptr, claim_response.len);
        var progress = try std.json.parseFromSlice(db_mod.DB.NativeIndexClaimCleanupMaintenanceOutcome, a, claim_response.slice(), .{});
        defer progress.deinit();
        try std.testing.expectEqual(attempt == 0, progress.value.advanced);
        try std.testing.expect(progress.value.claims_retired);
    }
    {
        var read = try handle.db.core.store.beginReadTxn();
        defer read.abort();
        const authority = local.storage_source_authority;
        const clock = try authority.require(&read, .native, local.storage_db_online_source_contract.namespaceBytes(header.fence.namespace));
        try std.testing.expectEqual(cancel_position.sequence + 1, clock.sequence);
    }
    request.operation = .cancel_inspect;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    const status_response = response;
    defer freeRawBuffer(status_response.ptr, status_response.len);
    var status = try std.json.parseFromSlice(db_mod.DB.NativeIndexOwnerCancellationState, a, status_response.slice(), .{});
    defer status.deinit();
    try std.testing.expect(status.value.artifacts_retired and status.value.binding != null);
    try std.testing.expect(status.value.claims_retired);
    try std.testing.expect(status.value.claim_allocation != null);
    try std.testing.expectEqual(cancel_position.sequence + 1, status.value.cleanup.?.sequence);
    try status.value.validate(identity);
    try std.testing.expect(status.value.intent.?.position == .native);
    try std.testing.expectEqual(cancel_position, status.value.intent.?.position.native);
    try std.testing.expect(status.value.completed == null);
    const completion_native = local.storage_db_relational_index_owner_control;
    const signer = try local.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, directory.path());
    const completion_root: completion_native.AuditRoot = .{ .root_dir = directory.path(), .root_incarnation = signer.root_incarnation };
    const completion_root_json = try std.json.Stringify.valueAlloc(a, completion_root, .{});
    defer a.free(completion_root_json);
    request.operation = .cancel_complete;
    request.manifest = .fromSlice(completion_root_json);
    request.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try std.testing.expectEqual(kernel_owner_abi.Status.deadline_exceeded, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    try std.testing.expect(response.ptr == null);
    request.control = .{ .version = kernel_owner_abi.abi_version - 1 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.control = .{};
    request.manifest = .{ .ptr = @ptrFromInt(1), .len = completion_native.AuditRoot.max_wire_bytes + 1 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .fromSlice(completion_root_json);
    {
        var completion_foreign = identity;
        completion_foreign.owner_group_id += 1;
        const encoded = try std.json.Stringify.valueAlloc(a, completion_foreign, .{});
        defer a.free(encoded);
        var rejected = request;
        rejected.request_json = .fromSlice(encoded);
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &response));
        var different = completion_root;
        different.root_incarnation = if (completion_root.root_incarnation == 1) 2 else 1;
        const different_json = try std.json.Stringify.valueAlloc(a, different, .{});
        defer a.free(different_json);
        rejected = request;
        rejected.manifest = .fromSlice(different_json);
        try std.testing.expectEqual(kernel_owner_abi.Status.private_index_root_recovery_required, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &response));
        try std.testing.expect(response.ptr == null);
    }
    // The raw ABI cannot bypass the writer gate, even with genuine retired
    // artifacts and a valid host signing-root scope.
    try std.testing.expect(server_api.storageOwnerNativeIndexControlJson(id, &request, &response) != .ok);
    try std.testing.expect(response.ptr == null);
    const before_complete = try handle.db.nativeIndexOwnerCancellationState(identity);
    try std.testing.expect(before_complete.completed == null);
    try std.testing.expectEqual(cancel_position.sequence + 1, before_complete.source.sequence);
    handle.db.local_execution.replication_write_gate = null;
    var completed: ?local.storage_db_relational_index_owner_job.Canceled = null;
    for (0..2) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const completion_response = response;
        defer freeRawBuffer(completion_response.ptr, completion_response.len);
        var outcome = try std.json.parseFromSlice(completion_native.CancellationCompletionOutcome, a, completion_response.slice(), .{ .ignore_unknown_fields = false });
        defer outcome.deinit();
        try outcome.value.validate();
        try std.testing.expectEqual(attempt != 0, outcome.value.duplicate);
        try std.testing.expectEqual(cancel_position.sequence + 2, outcome.value.position.sequence);
        try std.testing.expectEqual(.canceled, outcome.value.receipt.?.action);
        if (completed) |previous| try std.testing.expectEqualDeep(previous, outcome.value.record.?) else completed = outcome.value.record;
    }
    handle.db.close();
    handle.db = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .primary_backend = .{ .lsm = .{} }, .online_source_authority = .native, .identity_namespace = header.fence.namespace });
    const recovered_state = try handle.db.nativeIndexOwnerCancellationState(identity);
    try recovered_state.validate(identity);
    try std.testing.expectEqualDeep(completed, recovered_state.completed);
    {
        var completion_read = try handle.db.core.store.beginReadTxn();
        defer completion_read.abort();
        try std.testing.expect((try local.storage_db_relational_integrity_topology.current(&completion_read)).?.eql(header.fence));
        try std.testing.expect(try local.storage_db_relational_integrity_topology.completed(&completion_read) == null);
    }
    const release_intent: @FieldType(completion_native.CancellationReleaseOutcome, "intent") = .{ .canceled = completed.?, .metadata_decision = @splat(9) };
    const release_json = try std.json.Stringify.valueAlloc(a, release_intent, .{});
    defer a.free(release_json);
    request.operation = .cancel_release;
    request.request_json = .fromSlice(release_json);
    request.control = .{ .has_execution_deadline = 1, .execution_deadline_ns = 0 };
    try std.testing.expectEqual(kernel_owner_abi.Status.deadline_exceeded, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.control = .{ .version = kernel_owner_abi.abi_version - 1 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.control = .{};
    request.manifest = .{ .ptr = @ptrFromInt(1), .len = completion_native.AuditRoot.max_wire_bytes + 1 };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
    request.manifest = .fromSlice(completion_root_json);
    {
        var foreign_intent = release_intent;
        foreign_intent.canceled.binding.fence.owner_group_id += 1;
        const foreign_json = try std.json.Stringify.valueAlloc(a, foreign_intent, .{});
        defer a.free(foreign_json);
        var rejected = request;
        rejected.request_json = .fromSlice(foreign_json);
        try std.testing.expectEqual(kernel_owner_abi.Status.invalid_argument, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &response));
        var wrong_scope = completion_root;
        wrong_scope.root_incarnation = if (wrong_scope.root_incarnation == 1) 2 else 1;
        const wrong_json = try std.json.Stringify.valueAlloc(a, wrong_scope, .{});
        defer a.free(wrong_json);
        rejected = request;
        rejected.manifest = .fromSlice(wrong_json);
        try std.testing.expectEqual(kernel_owner_abi.Status.private_index_root_recovery_required, server_api.storageOwnerNativeIndexControlJson(id, &rejected, &response));
    }
    handle.db.local_execution.replication_write_gate = .{ .borrowed = .{ .ptr = &denied_context, .check_fn = Denied.check, .allows_background_work = false } };
    try std.testing.expect(server_api.storageOwnerNativeIndexControlJson(id, &request, &response) != .ok);
    try std.testing.expect(response.ptr == null);
    handle.db.local_execution.replication_write_gate = null;
    for (0..2) |attempt| {
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerNativeIndexControlJson(id, &request, &response));
        const released_response = response;
        defer freeRawBuffer(released_response.ptr, released_response.len);
        var released = try std.json.parseFromSlice(completion_native.CancellationReleaseOutcome, a, released_response.slice(), .{ .ignore_unknown_fields = false });
        defer released.deinit();
        try released.value.validate();
        try std.testing.expectEqual(attempt != 0, released.value.duplicate);
        try std.testing.expect(completed.?.position == .native);
        try std.testing.expectEqual(completed.?.position.native.sequence + 1, released.value.position.sequence);
        try std.testing.expectEqual(.cancel_released, released.value.receipt.?.action);
    }
}

test "storage owner open rejects prior ABI before reading expanded request fields" {
    var owner: ?*anyopaque = @ptrFromInt(1);
    const old_request: kernel_owner_abi.OpenRequest = .{
        .version = 68,
        .path = .{ .ptr = @ptrFromInt(1), .len = 1 },
        .owner_catalog_deferred_out = @ptrFromInt(1),
    };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_abi, storageOwnerOpen(&old_request, &owner));
    try std.testing.expect(owner == null);
}

test "storage HA seed boundary preserves status and exact failure identity" {
    var response: kernel_owner_abi.OwnedBytes = .{};
    var failure: kernel_owner_abi.FailureIdentity = .{};
    const status = storageHotStandbySeedActivateJson(&.{
        .version = 0,
        .operation = .activate,
        .request_json = .fromSlice("{}"),
    }, &response, &failure);
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_abi, status);
    try std.testing.expectEqual(status, failure.status);
    try std.testing.expectEqual(kernel_owner_abi.FailureBoundary.storage_owner, failure.boundary);
    try std.testing.expectEqual(@backingInt(kernel_owner_abi.HASeedOperation.activate), failure.operation);
    try std.testing.expectEqualStrings("InvalidAbiVersion", failure.errorName());
    try kernel_error_identity.validateFailureEnvelope(status, &failure, kernel_owner_abi.abi_version);
    try std.testing.expectEqual(@as(u64, 0), response.len);
}

test "storage owner runtime status does not wait behind apply writer" {
    const alloc = std.testing.allocator;
    var test_tmp = try TestDirectory.init("storage-owner-runtime-status-busy");
    defer test_tmp.cleanup();
    const path = try tempTestPath(alloc, test_tmp.path(), "db");
    defer alloc.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
        .storage_owner_table_name = @constCast("docs"),
        .storage_owner_group_id = 7,
    };
    defer handle.db.close();
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);

    handle.db.core.lockApplyExclusive();
    defer handle.db.core.unlockApplyExclusive();
    var response: kernel_owner_abi.OwnedBytes = .{};
    try std.testing.expectEqual(
        kernel_owner_abi.Status.busy,
        storageOwnerRuntimeStatusJson(
            handle_id,
            &.{ .table_name = .fromSlice("docs") },
            &response,
        ),
    );
    try std.testing.expectEqual(@as(u64, 0), response.len);
}

test "lite status marks index inventory unavailable during apply contention" {
    const alloc = std.testing.allocator;
    var test_tmp = try TestDirectory.init("lite-index-status-busy");
    defer test_tmp.cleanup();
    const path = try tempTestPath(alloc, test_tmp.path(), "db");
    defer alloc.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);

    var handle = Handle{ .alloc = std.heap.c_allocator, .db = try db_mod.DB.open(alloc, path, .{}) };
    defer handle.db.close();
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);

    var status: capi.Buffer = .{};
    {
        handle.db.core.lockApplyExclusive();
        defer handle.db.core.unlockApplyExclusive();
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(handle_id, &status));
        defer antfly_buffer_free(&status);
        try std.testing.expect(std.mem.indexOf(u8, status.ptr.?[0..status.len], "\"indexes_available\":false") != null);
        var stats: capi.Buffer = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_stats_json(handle_id, &stats));
        defer antfly_buffer_free(&stats);
        try std.testing.expect(std.mem.indexOf(u8, stats.ptr.?[0..stats.len], "\"indexes_available\":false") != null);
    }

    status = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(handle_id, &status));
    try std.testing.expect(std.mem.indexOf(u8, status.ptr.?[0..status.len], "\"indexes_available\":true") != null);
    antfly_buffer_free(&status);
}

test "storage owner runtime status reports real query-time block reclamation through the context" {
    const mib = 1024 * 1024;
    var context: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreateWithRuntime(&.{ .memory_limit_bytes = 128 * mib }, &context));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(context)) catch unreachable;
    const owner = asStorageOwnerContext(context).?;
    const cache = &owner.resources.lsm_cache;
    const manager = &owner.resources.resource_manager;
    const soft = manager.sliceStats(.lsm_block_table_cache).soft_limit_bytes;
    try std.testing.expect(soft > 0 and soft <= 64 * mib);
    const len = 16 * 1024;
    for (0..@as(usize, @intCast(soft / len))) |i| {
        const data = try cache.allocator.alloc(u8, len);
        @memset(data, @truncate(i));
        var block = try cache.putRunTableBlock("linked-trim", 1, 1, i * len, len, data);
        block.release();
    }
    manager.post_ingest_reclaim = true;
    manager.foreground_write_quiet_until_ns.store(1, .release);
    manager.beginForegroundQuery();
    defer manager.finishForegroundQuery();
    manager.post_ingest_read_trim = false;
    try std.testing.expectEqual(0, server_api.storageOwnerContextTrimDuringQueries(context));
    var before: kernel_owner_abi.ContextMetricsResult = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextMetrics(context, &before));
    try std.testing.expect(before.lsm_cache_data_block_used_bytes > soft - soft / 8);
    manager.post_ingest_read_trim = true;
    const freed = server_api.storageOwnerContextTrimDuringQueries(context);
    try std.testing.expect(freed > 0);
    var after: kernel_owner_abi.ContextMetricsResult = .{};
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextMetrics(context, &after));
    try std.testing.expectEqual(freed, after.read_trim_bytes);
    try std.testing.expectEqual(before.lsm_cache_data_block_used_bytes - freed, after.lsm_cache_data_block_used_bytes);
    try std.testing.expectEqual(before.lsm_cache_data_block_peak_used_bytes, after.lsm_cache_data_block_peak_used_bytes);
    try std.testing.expect(after.lsm_run_table_block.peak_used_bytes > after.lsm_run_table_block.used_bytes);
}

test "storage owner runtime status distinguishes absent and busy source vectors" {
    const alloc = std.testing.allocator;
    var test_tmp = try TestDirectory.init("storage-owner-source-status-busy");
    defer test_tmp.cleanup();
    for ([_]bool{ false, true }) |with_source| {
        const path = try tempTestPath(alloc, test_tmp.path(), if (with_source) "with-source" else "without-source");
        defer alloc.free(path);
        defer cleanupTestDir(path);
        // The caller receives an owner-independent buffer. Releasing it
        // via the ABI has to leave the owner allocation ledger balanced.
        var owner = std.testing.FailingAllocator.init(std.heap.c_allocator, .{});
        var handle = Handle{
            .alloc = owner.allocator(),
            .db = try db_mod.DB.open(alloc, path, .{
                .table_storage = .{ .dense_embeddings = if (with_source) .vector_store else .primary_lsm },
                .start_index_workers = false,
                .start_optional_runtimes = false,
                .ttl_cleanup = .{ .enabled = false },
            }),
            .storage_owner_table_name = @constCast("docs"),
            .storage_owner_group_id = 7,
        };
        defer handle.db.close();
        const handle_id = try registerTestHandle(&handle);
        defer unregisterTestHandle(handle_id);
        handle.db.backend_runtime.durable_jobs.drainOwner(handle.db.repair_cleanup_owner_id);
        var response: kernel_owner_abi.OwnedBytes = .{};
        if (handle.db.local_execution.source_vectors.load(.acquire)) |source| {
            // Holding the mutex on this thread makes both the missing-field
            // bug and any blocking-lock replacement deterministic.
            while (!source.mutex.tryLock()) antfly.platform_time.yieldBriefly();
            defer source.mutex.unlock();
            try std.testing.expectEqual(kernel_owner_abi.Status.busy, storageOwnerRuntimeStatusJson(
                handle_id,
                &.{ .table_name = .fromSlice("docs") },
                &response,
            ));
            try std.testing.expectEqual(@as(u64, 0), response.len);
            try std.testing.expect(response.ptr == null);
        } else try std.testing.expect(!with_source);
        try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerRuntimeStatusJson(
            handle_id,
            &.{ .table_name = .fromSlice("docs") },
            &response,
        ));
        defer storageOwnerBufferDestroy(&response);
        try std.testing.expectEqual(owner.allocated_bytes, owner.freed_bytes);
        const Status = struct { source_vectors: ?struct { retained_payloads: u64 } = null };
        var parsed = try std.json.parseFromSlice(Status, alloc, response.ptr.?[0..@intCast(response.len)], .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try std.testing.expectEqual(with_source, parsed.value.source_vectors != null);
    }
}

test "capi zero buffer helper wipes bytes before free" {
    var bytes = [_]u8{ 0xaa, 0xbb, 0xcc, 0xdd };
    wipeBufferBytes(.{ .ptr = &bytes, .len = bytes.len });
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 0 }, &bytes);
    wipeBufferBytes(.{});

    var empty: capi.Buffer = .{};
    antfly_buffer_free_zero(&empty);
    try std.testing.expect(empty.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
}

test "capi SQL reserved receipt preserves every known mutation outcome without allocation" {
    inline for (std.meta.tags(antfly.capi_dependencies.sql_catalog.MutationOutcome)) |outcome| {
        var reserved: ?[]u8 = try std.heap.c_allocator.alloc(u8, 512);
        defer if (reserved) |buffer| std.heap.c_allocator.free(buffer);
        const receipt = embeddedSqlCommitReceipt(&reserved, .{ .command_tag = "DELETE", .rows_affected = std.math.maxInt(u64), .mutation_outcome = outcome });
        defer freeRawBuffer(receipt.ptr, receipt.len);
        try std.testing.expect(reserved == null);
        const decoded = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, receipt.ptr.?[0..receipt.len], .{ .parse_numbers = false });
        defer decoded.deinit();
        try std.testing.expectEqualStrings(@tagName(outcome), decoded.value.object.get("mutation_outcome").?.string);
        try std.testing.expectEqualStrings("18446744073709551615", decoded.value.object.get("rows_affected").?.number_string);
        try std.testing.expect(!decoded.value.object.get("error").?.object.get("retryable").?.bool);
    }
}

test "capi SQL unknown commit receipt retains native transaction identity without allocation" {
    var reserved: ?[]u8 = try std.heap.c_allocator.alloc(u8, 512);
    defer if (reserved) |buffer| std.heap.c_allocator.free(buffer);
    const receipt = embeddedSqlUnknownReceipt(&reserved, @splat(0xab));
    defer freeRawBuffer(receipt.ptr, receipt.len);
    try std.testing.expect(reserved == null);
    const decoded = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, receipt.ptr.?[0..receipt.len], .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("abababababababababababababababab", decoded.value.object.get("transaction_id").?.string);
    try std.testing.expectEqualStrings("40003", decoded.value.object.get("error").?.object.get("code").?.string);
    try std.testing.expect(!decoded.value.object.get("error").?.object.get("retryable").?.bool);
}

test "c api bool text parser treats filter clauses as required" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    const parsed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"bool":{"must":[{"term":{"field":"body","term":"invoice"}}],"filter":[{"term":{"field":"tenant","term":"acme"}}]}}
    , .{});
    const query = try parseTextQueryJson(alloc, parsed.value);

    try std.testing.expect(query == .bool_query);
    try std.testing.expectEqual(@as(usize, 2), query.bool_query.must.len);
    try std.testing.expect(query.bool_query.must[0] == .term);
    try std.testing.expectEqualStrings("tenant", query.bool_query.must[0].term.field);
    try std.testing.expectEqualStrings("acme", query.bool_query.must[0].term.term);
    try std.testing.expect(query.bool_query.must[1] == .term);
    try std.testing.expectEqualStrings("body", query.bool_query.must[1].term.field);
    try std.testing.expectEqualStrings("invoice", query.bool_query.must[1].term.term);
}

test "capi get edges json does not double free a non-empty edge slice" {
    // Regression test for graphFreeEdges double-freeing the edges slice
    // GraphIndex.freeEdges already frees (antfly_db_get_edges_json's only
    // caller). std.testing.allocator (a GeneralPurposeAllocator) detects a
    // double free immediately, so this test would have failed loudly before
    // the fix -- the bug otherwise only corrupted the libc heap used by
    // production builds, manifesting later as an unrelated SIGABRT with no
    // panic message. An empty-result query (before any edges exist) freed a
    // zero-length slice, which many allocators no-op, so it never caught this.
    // Exercise the edge cleanup helper with the testing allocator as well as
    // the public C ABI, which uses the C allocator for its handle and results.
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-get-edges-double-free");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    cleanupTestDir(path);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer cleanupTestDir(path);
    defer antfly_db_close(handle_ptr);

    const index_config = "{\"name\":\"gr_edges_v1\",\"kind\":\"graph\",\"config_json\":\"{}\"}";
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle_ptr, .{
        .ptr = index_config.ptr,
        .len = index_config.len,
    }));

    // Before any edges exist, getEdges returns an empty slice: freeing it
    // twice never crashed, which is exactly why this bug went unnoticed.
    var empty_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_edges_json(handle_ptr, .{
        .ptr = "gr_edges_v1",
        .len = "gr_edges_v1".len,
    }, .{ .ptr = "doc:edge-source", .len = "doc:edge-source".len }, .{}, 2, &empty_out));
    freeRawBuffer(empty_out.ptr, empty_out.len);

    const source_doc =
        \\{"title":"source","_edges":{"gr_edges_v1":{"links":[{"target":"doc:edge-target","weight":1.0}]}}}
    ;
    const batch_json = "{\"inserts\":{\"doc:edge-source\":" ++ source_doc ++ ",\"doc:edge-target\":{\"title\":\"target\"}},\"sync_level\":\"write\"}";
    var batch_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle_ptr, .{
        .ptr = batch_json.ptr,
        .len = batch_json.len,
    }, &batch_out));
    defer freeRawBuffer(batch_out.ptr, batch_out.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle_ptr));

    // Now getEdges returns one real edge. Freeing that non-empty slice twice
    // is a real heap corruption that std.testing.allocator catches.
    {
        const edges = try asHandle(handle_ptr).?.db.getEdges(alloc, "gr_edges_v1", "doc:edge-source", "", .both);
        defer graphFreeEdges(alloc, edges);
        try std.testing.expectEqual(@as(usize, 1), edges.len);
    }

    // Read the same non-empty result through the public C ABI.
    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_edges_json(handle_ptr, .{
        .ptr = "gr_edges_v1",
        .len = "gr_edges_v1".len,
    }, .{ .ptr = "doc:edge-source", .len = "doc:edge-source".len }, .{}, 2, &out));
    defer freeRawBuffer(out.ptr, out.len);
    try std.testing.expect(out.len > 0);
    try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "edge_type") != null);
}

test "capi transaction lifecycle" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-test");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    cleanupTestDir(path);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer cleanupTestDir(path);
    defer antfly_db_close(handle_ptr);

    const txn_id: [16]u8 = .{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_begin_transaction_with_id(handle_ptr, null, 1_000, null, 0));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_write_transaction(handle_ptr, null, null, 0, null, 0));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_resolve_intents(handle_ptr, null, @backingInt(transactions_mod.TxnStatus.committed), 2_000));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_get_transaction_status(handle_ptr, &txn_id, null));
    var reset_status: u8 = 99;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_get_transaction_status(handle_ptr, null, &reset_status));
    try std.testing.expectEqual(@as(u8, 0), reset_status);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_get_commit_version(handle_ptr, &txn_id, null));
    var reset_commit_version: u64 = 99;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_get_commit_version(handle_ptr, null, &reset_commit_version));
    try std.testing.expectEqual(@as(u64, 0), reset_commit_version);

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_begin_transaction_with_id(handle_ptr, &txn_id, 1_000, null, 0));
    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        var manager = try guard.handle.database().core.initTxnManager();
        defer manager.deinit();
        try std.testing.expect(try manager.isOrdinaryProducer(txn_id));
        try std.testing.expect(!try manager.isLegacyProducer(txn_id));
        try std.testing.expectError(error.SourceTransactionIdentityConflict, guard.handle.database().beginProducerTransactionScoped(txn_id, 1_000, 1_000, &.{}, false, false, null, .legacy_cdc));
    }

    const writes = [_]capi.WriteIntent{
        .{
            .key = .{ .ptr = "doc:capi", .len = "doc:capi".len },
            .value = .{ .ptr = "{\"title\":\"ok\"}", .len = "{\"title\":\"ok\"}".len },
            .is_delete = false,
        },
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_write_transaction(handle_ptr, &txn_id, &writes, writes.len, null, 0));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_resolve_intents(handle_ptr, &txn_id, @backingInt(transactions_mod.TxnStatus.committed), 2_000));

    var status: u8 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_transaction_status(handle_ptr, &txn_id, &status));
    try std.testing.expectEqual(@as(u8, @backingInt(transactions_mod.TxnStatus.committed)), status);

    var commit_version: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_commit_version(handle_ptr, &txn_id, &commit_version));
    try std.testing.expectEqual(@as(u64, 2_000), commit_version);
    antfly_db_close(handle_ptr);
    handle_ptr = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        var manager = try guard.handle.database().core.initTxnManager();
        defer manager.deinit();
        try std.testing.expect(try manager.isOrdinaryProducer(txn_id));
        try std.testing.expect(!try manager.isLegacyProducer(txn_id));
    }
    // Existing unlabelled records retain their original identity. Fresh public
    // BEGIN/PREPARE must not promote an old pending transaction on reconnect.
    const old_id: [16]u8 = @splat(73);
    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        _ = try guard.handle.database().beginTransactionWithIdAndParticipants(old_id, 3_000, &.{});
    }
    try std.testing.expect(antfly_db_begin_transaction_with_id(handle_ptr, &old_id, 3_000, null, 0) != .ok);
    try std.testing.expect(antfly_db_write_transaction(handle_ptr, &old_id, &writes, writes.len, null, 0) != .ok);
    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        var manager = try guard.handle.database().core.initTxnManager();
        defer manager.deinit();
        try std.testing.expect(!try manager.isOrdinaryProducer(old_id));
        try std.testing.expect(!try manager.isLegacyProducer(old_id));
        try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try guard.handle.database().getTransactionStatus(old_id));
    }
}

test "Lite raw rows fail closed during row-policy owner transition" {
    var test_tmp = try TestDirectory.init("capi-row-policy-gate");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "lite-policy-gate");
    defer alloc.free(path);
    cleanupTestDir(path);
    defer cleanupTestDir(path);
    var handle_ptr: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer antfly_db_close(handle_ptr);

    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        try guard.handle.db.local_execution.row_policy_gate.beginPreparing(.disabled);
    }

    const blocked_transaction: [16]u8 = @splat(74);
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_begin_transaction_with_id(handle_ptr, &blocked_transaction, 1_000, null, 0));
    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        try std.testing.expectError(error.TxnNotFound, guard.handle.database().getTransactionStatus(blocked_transaction));
    }

    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_batch_json(handle_ptr, .fromSlice("{\"inserts\":{\"a\":{\"x\":1}}}"), &out));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_lookup_json(handle_ptr, .fromSlice("a"), &out));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_get_raw(handle_ptr, .fromSlice("a"), &out));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_scan_json(handle_ptr, .fromSlice("{}"), &out));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_sql_json(handle_ptr, .fromSlice("{\"statement\":\"SELECT 1\"}"), &out));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_sql_json(handle_ptr, .fromSlice("{\"statement\":\"CREATE TABLE blocked (id INT)\"}"), &out));
    var timestamp: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_get_timestamp(handle_ptr, .fromSlice("a"), &timestamp));
    try std.testing.expect(out.ptr == null);
}

test "capi SQL document mutations preserve undeclared fields and typed null semantics" {
    var directory = try TestDirectory.init("capi-sql-document");
    defer directory.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, directory.path(), "document");
    defer alloc.free(path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle));
    defer antfly_db_close(handle);
    const schema =
        \\{"version":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"j":{"default":{"annotated":true}}},"additionalProperties":true}}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .fromSlice(schema)));
    var inserted: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .fromSlice("{\"inserts\":{\"a\":{\"n\":9007199254740993,\"extra\":true}}}"), &inserted));
    defer freeRawBuffer(inserted.ptr, inserted.len);
    var response: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"SELECT n FROM \\\"default\\\" WHERE _id='a'\"}"), &response));
    defer freeRawBuffer(response.ptr, response.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, response.ptr.?[0..response.len], .{});
    defer parsed.deinit();
    const rows = parsed.value.object.get("rows").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("9007199254740993", rows[0].array.items[0].string);
    for ([_][]const u8{
        "UPDATE \"default\" SET n=n+1, j='null' WHERE _id='a' RETURNING n,j",
        "INSERT INTO \"default\" (_id,n,j) VALUES ('b',2,NULL) RETURNING n,j",
        "INSERT INTO \"default\" (_id,n) VALUES ('c',2) RETURNING j",
        "UPDATE \"default\" SET j=NULL WHERE _id='a' RETURNING j",
    }) |statement| {
        const body = try std.json.Stringify.valueAlloc(alloc, .{ .statement = statement }, .{});
        defer alloc.free(body);
        var updated: capi.Buffer = .{};
        const status = antfly_db_sql_json(handle, .fromSlice(body), &updated);
        defer freeRawBuffer(updated.ptr, updated.len);
        if (status != .ok) std.debug.print("document mutation error: {s}\n", .{updated.ptr.?[0..updated.len]});
        try std.testing.expectEqual(capi.ErrorCode.ok, status);
    }
    var stored: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(handle, .fromSlice("a"), &stored));
    defer freeRawBuffer(stored.ptr, stored.len);
    const document = try std.json.parseFromSlice(std.json.Value, alloc, stored.ptr.?[0..stored.len], .{});
    defer document.deinit();
    try std.testing.expectEqual(@as(i64, 9007199254740994), document.value.object.get("n").?.integer);
    try std.testing.expect(document.value.object.get("extra").?.bool);
    try std.testing.expect(!document.value.object.contains("j"));
    // JSON Schema defaults are annotations, not SQL column defaults. Both
    // omitted JSON and explicit SQL NULL stay absent under native semantics.
    for ([_][]const u8{ "b", "c" }) |key| {
        var row: capi.Buffer = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(handle, .fromSlice(key), &row));
        defer freeRawBuffer(row.ptr, row.len);
        const value = try std.json.parseFromSlice(std.json.Value, alloc, row.ptr.?[0..row.len], .{});
        defer value.deinit();
        try std.testing.expect(!value.value.object.contains("j"));
    }
    var deleted: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"DELETE FROM \\\"default\\\" WHERE _id='a' RETURNING n\"}"), &deleted));
    defer freeRawBuffer(deleted.ptr, deleted.len);
}

test "capi SQL document validation rejects an entire mutation before publication" {
    var directory = try TestDirectory.init("capi-sql-document-validation");
    defer directory.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, directory.path(), "document");
    defer alloc.free(path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle));
    defer antfly_db_close(handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .fromSlice(
        \\{"version":1,"enforce_types":true,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer","minimum":0}},"required":["n"],"additionalProperties":true}}}}
    )));
    var response: capi.Buffer = .{};
    const status = antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"INSERT INTO \\\"default\\\" (_id,n) VALUES ('valid',1),('invalid',-1) RETURNING n\"}"), &response);
    defer freeRawBuffer(response.ptr, response.len);
    try std.testing.expect(status != .ok);
    var count: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"SELECT COUNT(*) FROM \\\"default\\\"\"}"), &count));
    defer freeRawBuffer(count.ptr, count.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, count.ptr.?[0..count.len], .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("0", parsed.value.object.get("rows").?.array.items[0].array.items[0].string);
}

test "capi SQL mutations fence exact primary bytes with unchanged TTL and schema epochs" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "document", "relational" }) |mode| {
        var directory = try TestDirectory.init("capi-sql-digest-fence");
        defer directory.cleanup();
        var database = try db_mod.DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
        defer database.close();
        const schema = try std.fmt.allocPrint(alloc,
            \\{{"version":1,"storage_mode":"{s}","default_type":"row","ttl":{{"duration":"1s","field":"expires"}},"document_schemas":{{"row":{{"schema":{{"type":"object","properties":{{"n":{{"type":"integer"}},"expires":{{"type":"datetime"}}}},"additionalProperties":false}}}}}}}}
        , .{mode});
        defer alloc.free(schema);
        try database.setSchemaJson(alloc, schema);
        // Legacy replicated writes can retain the same timestamp while their
        // bytes change. Exercise the digest fence independently of revision_v1.
        try database.batch(.{ .document_version_scheme = .legacy, .timestamp_ns = 123, .writes = &.{.{ .key = "a", .value = "{\"n\":1,\"expires\":\"2090-01-01T00:00:00Z\"}" }} });
        var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .db = &database, .table_name = "items" };
        const backend = adapter.backend();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const table = try backend.vtable.resolve(backend.ptr, arena.allocator(), .{ .table = "items" }, .read_write);
        const cursor = (try backend.vtable.open_scan.?(backend.ptr, alloc, table, .{ .fields = &.{"n"}, .include_primary_digest = true, .primary_key = "a", .limit = 1 })).?;
        defer cursor.close(cursor.ptr);
        const page = try cursor.next(cursor.ptr, alloc, 1);
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 1), page.rows.len);
        const before = page.rows[0];
        try std.testing.expect(before.expected_content_digest != null);
        try database.batch(.{ .document_version_scheme = .legacy, .timestamp_ns = 123, .writes = &.{.{ .key = "a", .value = "{\"n\":2,\"expires\":\"2090-01-01T00:00:00Z\"}" }} });
        try std.testing.expectEqual(before.version, try database.getTimestamp(alloc, "a"));
        try std.testing.expectError(error.SqlWriteConflict, backend.vtable.mutate(backend.ptr, arena.allocator(), alloc, table, &.{.{ .key = "a", .expected_version = before.version, .expected_content_digest = before.expected_content_digest, .row = null }}));
        try std.testing.expectError(error.PreparedGenerationChanged, database.batch(.{ .schema_version = 2, .deletes = &.{"a"} }));
        const txn = try database.beginTransactionWithId(@splat(97), 1);
        try std.testing.expectError(error.PreparedGenerationChanged, database.writeTransaction(txn, .{ .schema_version = 2, .deletes = &.{"a"} }));
        try database.abortTransaction(txn, 2);
        var retained = (try database.lookup(alloc, "a", .{})).?;
        defer retained.deinit(alloc);
        try std.testing.expect(std.mem.indexOf(u8, retained.json, "\"n\":2") != null);
    }
}

test "capi SQL local integrity coordinator enforces unique arbitration and self FK actions" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-integrity");
    defer directory.cleanup();
    var database = try db_mod.DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false, .online_source_authority = .native, .identity_namespace = .{ .table_id = 501, .shard_id = 502 } });
    defer database.close();
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"foreign_keys":[{"name":"parent_fk","child_columns":["parent"],"parent_table":"rows","parent_columns":["id"],"on_delete":"cascade","on_update":"cascade"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"parent":{"type":"integer","nullable":true}},"additionalProperties":false}}}}
    ;
    try database.setSchemaJson(alloc, schema);
    var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    const sql = @import("antfly_local_sources").capi_sql;
    for ([_]struct { statement: []const u8, count: u64 }{
        .{ .statement = "INSERT INTO rows (_id,id,parent) VALUES ('p',1,NULL),('c',2,1)", .count = 2 },
        .{ .statement = "INSERT INTO rows (_id,id,parent) VALUES ('skipped',1,NULL) ON CONFLICT (id) DO NOTHING RETURNING id", .count = 0 },
        .{ .statement = "INSERT INTO rows (_id,id,parent) VALUES ('skipped',1,NULL) ON CONFLICT ON CONSTRAINT pk DO NOTHING RETURNING id", .count = 0 },
        .{ .statement = "INSERT INTO rows (_id,id,parent) VALUES ('skipped',1,NULL),('also_skipped',1,NULL) ON CONFLICT DO NOTHING RETURNING id", .count = 0 },
        .{ .statement = "INSERT INTO rows (_id,id,parent) VALUES ('new',1,NULL) ON CONFLICT ON CONSTRAINT pk DO UPDATE SET id=3 RETURNING id", .count = 1 },
    }) |case| {
        var compiled = try sql.compiler.compile(alloc, case.statement, .{});
        defer compiled.deinit();
        var result = try sql.runtime.execute(alloc, adapter.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(case.count, result.output.rows_affected);
    }
    var child = (try database.lookup(alloc, "c", .{})).?;
    defer child.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, child.json, "\"parent\":3") != null);
    var removed = try sql.compiler.compile(alloc, "DELETE FROM rows WHERE _id='p'", .{});
    defer removed.deinit();
    var outcome = try sql.runtime.execute(alloc, adapter.backend(), &removed, &.{}, .{});
    defer outcome.deinit();
    try std.testing.expect(try database.lookup(alloc, "c", .{}) == null);
    try std.testing.expect(try database.lookup(alloc, "p", .{}) == null);
    try std.testing.expect(try database.lookup(alloc, "new", .{}) == null);
    var orphan = try sql.compiler.compile(alloc, "INSERT INTO rows (_id,id,parent) VALUES ('orphan',4,999)", .{});
    defer orphan.deinit();
    try std.testing.expectError(error.ForeignKeyParentMissing, sql.runtime.execute(alloc, adapter.backend(), &orphan, &.{}, .{}));
    try std.testing.expect(try database.lookup(alloc, "orphan", .{}) == null);
    // An absent secondary claim is a commit predicate, not permission to
    // overwrite whichever owner appears after conflict resolution.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const backend = adapter.backend();
    const table = try backend.vtable.resolve(backend.ptr, arena.allocator(), .{ .table = "rows" }, .read_write);
    const row = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"id\":4,\"parent\":null}", .{});
    var mutation: antfly.capi_dependencies.sql_catalog.Mutation = .{ .key = "racer", .row = row, .expected_version = 0 };
    const owners = try backend.vtable.resolve_conflict_owners.?(backend.ptr, arena.allocator(), alloc, table, .{ .constraint_name = "pk" }, &.{mutation});
    try std.testing.expect(owners[0].key == null);
    mutation.conflict_guard = owners[0].guard;
    var winner = try sql.compiler.compile(alloc, "INSERT INTO rows (_id,id,parent) VALUES ('winner',4,NULL)", .{});
    defer winner.deinit();
    var won = try sql.runtime.execute(alloc, backend, &winner, &.{}, .{});
    defer won.deinit();
    try std.testing.expectError(error.PreparedReadSetChanged, backend.vtable.mutate(backend.ptr, arena.allocator(), alloc, table, &.{mutation}));
    try std.testing.expect(try database.lookup(alloc, "racer", .{}) == null);
}

test "capi SQL named composite conflicts select one immediate generation and survive reopen" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-named-composite");
    defer directory.cleanup();
    const sql = @import("antfly_local_sources").capi_sql;
    for (0..2) |phase| {
        var database = try db_mod.DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false, .online_source_authority = .native, .identity_namespace = .{ .table_id = 701, .shard_id = 702 } });
        defer database.close();
        if (phase == 0) try database.setSchemaJson(alloc,
            \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"Selected Pair","columns":["tenant","id"]},{"name":"equivalent_deferred","columns":["id","tenant"],"deferrable":true},{"name":"n_key","columns":["n"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"tenant":{"type":"integer"},"n":{"type":"integer"}},"additionalProperties":false}}}}
        );
        var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
        if (phase == 0) {
            var seed = try sql.compiler.compile(alloc, "INSERT INTO rows(_id,tenant,id,n) VALUES('original',7,1,10),('other',8,2,20)", .{});
            defer seed.deinit();
            var seeded = try sql.runtime.execute(alloc, adapter.backend(), &seed, &.{}, .{});
            defer seeded.deinit();
        }
        const statement = if (phase == 0)
            "INSERT INTO rows(_id,tenant,id,n) VALUES('proposed',7,1,20) ON CONFLICT ON CONSTRAINT \"Selected Pair\" DO UPDATE SET n=rows.n+excluded.n RETURNING _id,tenant,id,n"
        else
            "INSERT INTO rows(_id,tenant,id,n) VALUES('proposed',7,1,5) ON CONFLICT ON CONSTRAINT \"Selected Pair\" DO UPDATE SET n=rows.n+excluded.n RETURNING _id,tenant,id,n";
        var compiled = try sql.compiler.compile(alloc, statement, .{});
        defer compiled.deinit();
        var result = try sql.runtime.execute(alloc, adapter.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(u64, 1), result.output.rows_affected);
        try std.testing.expectEqualStrings("original", result.output.rows[0][0].string);
        try std.testing.expectEqualStrings("7", result.output.rows[0][1].string);
        try std.testing.expectEqualStrings("1", result.output.rows[0][2].string);
        try std.testing.expectEqualStrings(if (phase == 0) "30" else "35", result.output.rows[0][3].string);
        try std.testing.expect(try database.lookup(alloc, "proposed", .{}) == null);
        var original = (try database.lookup(alloc, "original", .{})).?;
        defer original.deinit(alloc);
        try std.testing.expect(std.mem.indexOf(u8, original.json, if (phase == 0) "\"n\":30" else "\"n\":35") != null);
        var rejected = try sql.compiler.compile(alloc, "INSERT INTO rows(_id,tenant,id,n) VALUES('invalid',9,3,20) ON CONFLICT ON CONSTRAINT \"Selected Pair\" DO NOTHING", .{});
        defer rejected.deinit();
        try std.testing.expectError(error.UniqueConstraintViolation, sql.runtime.execute(alloc, adapter.backend(), &rejected, &.{}, .{}));
        try std.testing.expect(try database.lookup(alloc, "invalid", .{}) == null);
        var deferred = try sql.compiler.compile(alloc, "INSERT INTO rows(_id,tenant,id,n) VALUES('deferred',9,3,40) ON CONFLICT ON CONSTRAINT equivalent_deferred DO NOTHING", .{});
        defer deferred.deinit();
        try std.testing.expectError(error.DeferrableConflictArbiter, sql.runtime.execute(alloc, adapter.backend(), &deferred, &.{}, .{}));
        try std.testing.expect(try database.lookup(alloc, "deferred", .{}) == null);
    }
}

test "capi SQL native expression partial unique claims reject collisions and arbitrate targetless inserts" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-expression-unique");
    defer directory.cleanup();
    var database = try db_mod.DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false, .online_source_authority = .native, .identity_namespace = .{ .table_id = 601, .shard_id = 602 } });
    defer database.close();
    try database.setSchemaJson(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"email_key","keys":[{"expression":{"op":"lower_ascii","args":[{"op":"column","column":"email"}]},"result_type":"string"}],"where":[{"column":"active","op":"eq","value":true}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"email":{"type":"keyword"},"active":{"type":"boolean"}},"additionalProperties":false}}}}
    );
    var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    const sql = @import("antfly_local_sources").capi_sql;
    for ([_]struct { statement: []const u8, count: u64 }{
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('a','Alice',TRUE)", .count = 1 },
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('skip','ALICE',TRUE) ON CONFLICT DO NOTHING", .count = 0 },
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('b','ALICE',FALSE) ON CONFLICT DO NOTHING", .count = 1 },
        .{ .statement = "UPDATE rows SET active=FALSE WHERE _id='a'", .count = 1 },
        .{ .statement = "UPDATE rows SET active=TRUE WHERE _id='b'", .count = 1 },
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('skip2','alice',TRUE),('c','Carol',TRUE),('skip3','CAROL',TRUE) ON CONFLICT DO NOTHING", .count = 1 },
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('skip4','ALICE',TRUE) ON CONFLICT (lower(email)) WHERE active=TRUE DO NOTHING", .count = 0 },
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('replace','ALICE',TRUE) ON CONFLICT ((lower(email))) WHERE active=TRUE DO UPDATE SET email='Bob'", .count = 1 },
        .{ .statement = "INSERT INTO rows (_id,email,active) VALUES ('d','Alice',TRUE) ON CONFLICT (lower(email)) WHERE active=TRUE DO NOTHING", .count = 1 },
    }) |case| {
        var compiled = try sql.compiler.compile(alloc, case.statement, .{});
        defer compiled.deinit();
        var result = try sql.runtime.execute(alloc, adapter.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(case.count, result.output.rows_affected);
    }
    var collision = try sql.compiler.compile(alloc, "INSERT INTO rows (_id,email,active) VALUES ('collision','alice',TRUE)", .{});
    defer collision.deinit();
    try std.testing.expectError(error.UniqueConstraintViolation, sql.runtime.execute(alloc, adapter.backend(), &collision, &.{}, .{}));
    try std.testing.expect(try database.lookup(alloc, "collision", .{}) == null);
    try std.testing.expect(try database.lookup(alloc, "skip3", .{}) == null);
    for ([_][]const u8{
        "INSERT INTO rows (_id,email,active) VALUES ('wrong','ALICE',TRUE) ON CONFLICT (upper(email)) WHERE active=TRUE DO NOTHING",
        "INSERT INTO rows (_id,email,active) VALUES ('wrong','ALICE',TRUE) ON CONFLICT (lower(email)) DO NOTHING",
        "INSERT INTO rows (_id,email,active) VALUES ('wrong','ALICE',TRUE) ON CONFLICT (lower(email)) WHERE active=FALSE DO NOTHING",
    }) |statement| {
        var wrong = try sql.compiler.compile(alloc, statement, .{});
        defer wrong.deinit();
        try std.testing.expectError(error.ConflictArbiterNotFound, sql.runtime.execute(alloc, adapter.backend(), &wrong, &.{}, .{}));
    }
}

test "capi SQL local integrity refuses partial ownership instead of inventing coverage" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-partial-integrity");
    defer directory.cleanup();
    var database = try db_mod.DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false, .identity_namespace = .{ .table_id = 503, .shard_id = 504 } });
    defer database.close();
    try database.updateRange(.{ .start = "a", .end = "z" });
    try database.setSchemaJson(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    );
    var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    const sql = @import("antfly_local_sources").capi_sql;
    var compiled = try sql.compiler.compile(alloc, "INSERT INTO rows (_id,id) VALUES ('k',1)", .{});
    defer compiled.deinit();
    try std.testing.expectError(error.UnsupportedSqlExecution, sql.runtime.execute(alloc, adapter.backend(), &compiled, &.{}, .{}));
    try std.testing.expect(try database.lookup(alloc, "k", .{}) == null);
}

fn sqlFkRecoveryStatement(handle: ?*anyopaque, statement: []const u8) !void {
    const alloc = std.testing.allocator;
    const request = try std.json.Stringify.valueAlloc(alloc, .{ .statement = statement }, .{});
    defer alloc.free(request);
    var response: capi.Buffer = .{};
    const status = antfly_db_sql_json(handle, .fromSlice(request), &response);
    defer freeRawBuffer(response.ptr, response.len);
    if (status != .ok) std.debug.print("FK recovery SQL failure {s}: {s}\n", .{ statement, if (response.ptr) |ptr| ptr[0..response.len] else "" });
    try std.testing.expectEqual(capi.ErrorCode.ok, status);
}

test "capi SQL FK publication recovers lost owner replies at every phase" {
    const alloc = std.testing.allocator;
    const fk = @import("antfly_local_sources").capi_sql_fk;
    defer fk.interruptAfterPhaseForTest(null);
    for (0..4) |operation| for (1..6) |phase| {
        std.debug.print("FK recovery operation={d} phase={d}\n", .{ operation, phase });
        var directory = try TestDirectory.init("capi-sql-fk-recovery");
        defer directory.cleanup();
        const path = try tempTestAflitePath(alloc, directory.path(), "database");
        defer alloc.free(path);
        defer cleanupTestFile(path);
        var options: capi.OpenOptions = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
        options.storage_kind = capi.storage_kind_lite;
        var handle: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
        defer if (handle != null) antfly_db_close(handle);
        try sqlFkRecoveryStatement(handle, "CREATE TABLE parents(n BIGINT PRIMARY KEY)");
        try sqlFkRecoveryStatement(handle, "INSERT INTO parents(_id,n) VALUES ('p',1)");
        if (operation != 0) {
            try sqlFkRecoveryStatement(handle, if (operation == 1) "CREATE TABLE children(n BIGINT)" else "CREATE TABLE children(n BIGINT,CONSTRAINT fk FOREIGN KEY(n) REFERENCES parents(n))");
            try sqlFkRecoveryStatement(handle, "INSERT INTO children(_id,n) VALUES ('c',1)");
        }
        fk.interruptAfterPhaseForTest(@intCast(phase));
        try sqlFkRecoveryStatement(handle, switch (operation) {
            0 => "CREATE TABLE children(n BIGINT,CONSTRAINT fk FOREIGN KEY(n) REFERENCES parents(n))",
            1 => "ALTER TABLE children ADD CONSTRAINT fk FOREIGN KEY(n) REFERENCES parents(n)",
            2 => "ALTER TABLE children DROP CONSTRAINT fk",
            3 => "DROP TABLE children",
            else => unreachable,
        });
        antfly_db_close(handle);
        handle = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &handle));
        if (operation == 0 or operation == 1) {
            try sqlFkRecoveryStatement(handle, "INSERT INTO children(_id,n) VALUES ('c2',1)");
            try sqlFkRecoveryStatement(handle, "DROP TABLE children");
        }
        try sqlFkRecoveryStatement(handle, "DELETE FROM parents");
    };
}

test "capi SQL RETURNING uses native defaults generated values and versioned preimages" {
    var directory = try TestDirectory.init("capi-sql-returning");
    defer directory.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, directory.path(), "returning");
    defer alloc.free(path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle));
    defer antfly_db_close(handle);
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","column_defaults":[{"column":"b","expression":{"op":"literal","type":"integer","value":"2"}}],"generated_columns":[{"column":"total","expression":{"op":"add","args":[{"op":"column","column":"a"},{"op":"column","column":"b"}]}}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"},"total":{"type":"integer"}},"required":["a","b","total"],"additionalProperties":false}}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .fromSlice(schema)));
    for ([_]struct { statement: []const u8, expected: []const u8 }{
        .{ .statement = "INSERT INTO \"default\" (_id,a) VALUES ('a',3) RETURNING total", .expected = "5" },
        .{ .statement = "INSERT INTO \"default\" (_id,a) VALUES ('a',1) ON CONFLICT (_id) DO UPDATE SET a=excluded.a+\"default\".a RETURNING total", .expected = "6" },
        .{ .statement = "INSERT INTO \"default\" (_id,a) VALUES ('a',99) ON CONFLICT (_id) DO NOTHING RETURNING total", .expected = "empty" },
        .{ .statement = "INSERT INTO \"default\" (_id,a) VALUES ('a',99) ON CONFLICT DO NOTHING RETURNING total", .expected = "empty" },
        .{ .statement = "UPDATE \"default\" SET a=4 WHERE _id='a' RETURNING \"default\".total", .expected = "6" },
        .{ .statement = "DELETE FROM \"default\" WHERE _id='a' RETURNING total", .expected = "6" },
    }) |case| {
        const request = try std.json.Stringify.valueAlloc(alloc, .{ .statement = case.statement }, .{});
        defer alloc.free(request);
        var response: capi.Buffer = .{};
        const status = antfly_db_sql_json(handle, .fromSlice(request), &response);
        defer freeRawBuffer(response.ptr, response.len);
        if (status != .ok) std.debug.print("SQL RETURNING native failure: {s}\n", .{response.ptr.?[0..response.len]});
        try std.testing.expectEqual(capi.ErrorCode.ok, status);
        const parsed = try std.json.parseFromSlice(std.json.Value, alloc, response.ptr.?[0..response.len], .{});
        defer parsed.deinit();
        const rows = parsed.value.object.get("rows").?.array.items;
        if (std.mem.eql(u8, case.expected, "empty")) {
            try std.testing.expectEqual(@as(usize, 0), rows.len);
            try std.testing.expectEqual(@as(i64, 0), parsed.value.object.get("rows_affected").?.integer);
            continue;
        }
        try std.testing.expectEqual(@as(usize, 1), rows.len);
        try std.testing.expectEqualStrings(case.expected, rows[0].array.items[0].string);
    }
    var generated: capi.Buffer = .{};
    const status = antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"INSERT INTO \\\"default\\\" (a) VALUES (3),(3) RETURNING _id,total\"}"), &generated);
    defer freeRawBuffer(generated.ptr, generated.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, status);
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, generated.ptr.?[0..generated.len], .{});
    defer parsed.deinit();
    const generated_rows = parsed.value.object.get("rows").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), generated_rows.len);
    const first = generated_rows[0].array.items[0].string;
    const second = generated_rows[1].array.items[0].string;
    try std.testing.expectEqual(@as(usize, 32), first.len);
    try std.testing.expect(!std.mem.eql(u8, first, second));
    try std.testing.expectEqualStrings("5", generated_rows[0].array.items[1].string);
}

test "capi SQL array mutations retain native cells and returning provenance" {
    var directory = try TestDirectory.init("capi-sql-array-mutations");
    defer directory.cleanup();
    const a = std.testing.allocator;
    const path = try tempTestPath(a, directory.path(), "sql");
    defer a.free(path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle));
    defer antfly_db_close(handle);
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"a":{"type":["sql_array","null"],"x-antfly-sql-type":"int64"},"j":{"type":"sql_array","x-antfly-sql-type":"jsonb"},"n":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .fromSlice(schema)));
    const Case = struct { sql: []const u8, parameters: []const std.json.Value = &.{}, lower: ?i64 = null, first: ?[]const u8 = null, whole_null: bool = false };
    for ([_]Case{
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) VALUES ('a','[-1:1]={9007199254740993,NULL,2}',ARRAY['null'::jsonb,NULL],1) RETURNING a,j", .lower = -1, .first = "9007199254740993" },
        .{ .sql = "UPDATE \"default\" SET n=2 WHERE _id='a' RETURNING a,j", .lower = -1, .first = "9007199254740993" },
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) SELECT 'b',a,j,n FROM \"default\" WHERE _id='a' RETURNING a,j", .lower = -1, .first = "9007199254740993" },
        .{ .sql = "UPDATE \"default\" SET a='[3:4]={9223372036854775807,NULL}' WHERE _id='b' RETURNING a,j", .lower = 3, .first = "9223372036854775807" },
        .{ .sql = "DELETE FROM \"default\" WHERE _id='b' RETURNING a,j", .lower = 3, .first = "9223372036854775807" },
        .{ .sql = "UPDATE \"default\" SET a=ARRAY[1::smallint,NULL] WHERE _id='a' RETURNING a,j", .lower = 1, .first = "1" },
        .{ .sql = "UPDATE \"default\" SET a=$1 WHERE _id='a' RETURNING a,j", .parameters = &.{.{ .string = "[-1:1]={9007199254740993,NULL,2}" }}, .lower = -1, .first = "9007199254740993" },
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) SELECT 'p','[-1:1]={9007199254740993,NULL,2}',ARRAY['null'::jsonb,NULL],1 RETURNING a,j", .lower = -1, .first = "9007199254740993" },
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) SELECT 'q',$1,ARRAY['null'::jsonb,NULL],1 RETURNING a,j", .parameters = &.{.{ .string = "[-1:1]={9007199254740993,NULL,2}" }}, .lower = -1, .first = "9007199254740993" },
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) SELECT 'r',ARRAY[1::smallint,NULL],ARRAY['null'::jsonb,NULL],1 RETURNING a,j", .lower = 1, .first = "1" },
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) VALUES ('a',ARRAY[0],ARRAY[NULL::jsonb],9) ON CONFLICT (_id) DO UPDATE SET n=excluded.n RETURNING a,j", .lower = -1, .first = "9007199254740993" },
        .{ .sql = "INSERT INTO \"default\" (_id,a,j,n) VALUES ('a','[3:4]={9223372036854775807,NULL}',ARRAY['null'::jsonb,NULL],9) ON CONFLICT (_id) DO UPDATE SET a=excluded.a,j=excluded.j WHERE \"default\".a='[-1:1]={9007199254740993,NULL,2}'::bigint[] RETURNING a,j", .lower = 3, .first = "9223372036854775807" },
        .{ .sql = "INSERT INTO \"default\" (_id,n) VALUES ('a',9) ON CONFLICT (_id) DO UPDATE SET a='[-1:1]={9007199254740993,NULL,2}' RETURNING a,j", .lower = -1, .first = "9007199254740993" },
        .{ .sql = "INSERT INTO \"default\" (_id,n) VALUES ('a',9) ON CONFLICT (_id) DO UPDATE SET a=ARRAY[1::smallint,NULL] RETURNING a,j", .lower = 1, .first = "1" },
        .{ .sql = "INSERT INTO \"default\" (_id,n) VALUES ('a',9) ON CONFLICT (_id) DO UPDATE SET a=$1 RETURNING a,j", .parameters = &.{.{ .string = "[-1:1]={9007199254740993,NULL,2}" }}, .lower = -1, .first = "9007199254740993" },
        .{ .sql = "UPDATE \"default\" SET a=NULL WHERE _id='a' RETURNING a,j", .whole_null = true },
        .{ .sql = "SELECT a,j FROM \"default\" WHERE _id='a'", .whole_null = true },
    }) |case| {
        const request = try std.json.Stringify.valueAlloc(a, .{ .statement = case.sql, .parameters = case.parameters }, .{});
        defer a.free(request);
        var out: capi.Buffer = .{};
        defer freeRawBuffer(out.ptr, out.len);
        // Exercise the same C-ABI request implementation without erasing the
        // native error return trace behind the public diagnostic envelope.
        try executeEmbeddedSql(asHandle(handle).?, "default", request, &out);
        const response = try std.json.parseFromSlice(std.json.Value, a, out.ptr.?[0..out.len], .{});
        defer response.deinit();
        const rows = response.value.object.get("rows").?.array.items;
        try std.testing.expectEqual(@as(usize, 1), rows.len);
        const values = rows[0].array.items;
        if (case.whole_null) {
            try std.testing.expect(values[0] == .null);
        } else {
            try std.testing.expectEqual(case.lower.?, values[0].object.get("dimensions").?.array.items[0].object.get("lower_bound").?.integer);
            try std.testing.expectEqualStrings(case.first.?, values[0].object.get("values").?.array.items[0].string);
            try std.testing.expect(values[0].object.get("sql_nulls").?.array.items[1].bool);
        }
        const json = values[1].object;
        try std.testing.expect(json.get("values").?.array.items[0] == .null);
        try std.testing.expect(!json.get("sql_nulls").?.array.items[0].bool);
        try std.testing.expect(json.get("sql_nulls").?.array.items[1].bool);
    }
    for ([_]struct { sql: []const u8, state: []const u8, code: capi.ErrorCode = .invalid_argument }{
        .{ .sql = "UPDATE \"default\" SET a=ARRAY[] WHERE _id='a'", .state = "42P18" },
        .{ .sql = "UPDATE \"default\" SET a=ARRAY['1'] WHERE _id='a'", .state = "42804" },
        .{ .sql = "UPDATE \"default\" SET a='{1,2}'::text WHERE _id='a'", .state = "42804" },
        .{ .sql = "INSERT INTO \"default\" (_id,n) VALUES ('a',9) ON CONFLICT (_id) DO UPDATE SET a=(SELECT a FROM \"default\" WHERE _id='q') RETURNING a,j", .state = "0A000", .code = .unsupported },
        .{ .sql = "INSERT INTO \"default\" (_id,n) VALUES ('a',9) ON CONFLICT (_id) DO UPDATE SET a=coalesce((SELECT a FROM \"default\" WHERE _id='q'),excluded.a) RETURNING a,j", .state = "0A000", .code = .unsupported },
    }) |case| {
        const request = try std.json.Stringify.valueAlloc(a, .{ .statement = case.sql }, .{});
        defer a.free(request);
        var out: capi.Buffer = .{};
        defer freeRawBuffer(out.ptr, out.len);
        try std.testing.expectEqual(case.code, antfly_db_sql_json(handle, .fromSlice(request), &out));
        const parsed = try std.json.parseFromSlice(std.json.Value, a, out.ptr.?[0..out.len], .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(case.state, parsed.value.object.get("error").?.object.get("code").?.string);
    }
}

test "capi SQL ranked cursor releases writers and hydrates the captured primary cut" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-search-captured");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer database.close();
    try database.setSchemaJson(a,
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"body":{"type":"string"},"payload":{"type":"json"}},"additionalProperties":false}}}}
    );
    try database.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{}" });
    try database.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"alpha\",\"payload\":{\"state\":\"before\"}}" }}, .timestamp_ns = 42 });
    try database.runUntilIdle();
    const local = @import("antfly_local_sources");
    const sql = local.capi_sql;
    var adapter = sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    const backend = adapter.backend();
    var compiled = try sql.compiler.compile(a, "SELECT _id,payload FROM antfly_search('rows','body:alpha',100)", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const binding = try local.sql_describe.bind(arena.allocator(), backend, &compiled, &.{});
    const scans = try local.sql_relation_runtime.bindSearchScans(arena.allocator(), binding.relation.?.scans, &.{});
    var replaced = scans[0];
    replaced.table.id ^= 1;
    try std.testing.expectError(error.PreparedGenerationChanged, backend.vtable.open_statement.?(backend.ptr, a, &.{replaced}));
    replaced = scans[0];
    replaced.table.storage_mode = .document;
    try std.testing.expectError(error.PreparedGenerationChanged, backend.vtable.open_statement.?(backend.ptr, a, &.{replaced}));
    const captured = try backend.vtable.open_statement.?(backend.ptr, a, scans);
    var open = true;
    defer if (open) captured.close(captured.ptr);
    try std.testing.expectEqual(@as(usize, 1), captured.cursors.len);
    // Prove writer admission without a blocking write on a leaked read fence.
    try std.testing.expect(database.core.tryLockApplyExclusive());
    database.core.unlockApplyExclusive();
    try database.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"beta\",\"payload\":{\"state\":\"after\"}}" }}, .timestamp_ns = 43 });
    var current = (try database.lookup(a, "a", .{})).?;
    defer current.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, current.json, "after") != null);
    var page = try captured.cursors[0].next(captured.cursors[0].ptr, a, 1);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.rows.len);
    try std.testing.expectEqualStrings("before", (try page.rows[0].cell("payload")).value.object.get("state").?.string);
    captured.close(captured.ptr);
    open = false;
    try std.testing.expectEqualStrings("a", page.rows[0].id);
    try std.testing.expectEqualStrings("before", (try page.rows[0].cell("payload")).value.object.get("state").?.string);
}

test "capi SQL document ranked projections retain JSON null metadata and highlights" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-search-document-projection");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer database.close();
    try database.setSchemaJson(a,
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"text"},"payload":{"type":"object","nullable":true,"additionalProperties":true},"cold":{"type":"string"}},"additionalProperties":true}}}}
    );
    try database.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{}" });
    try database.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"alpha\",\"payload\":null,\"cold\":\"unused\",\"_highlights\":null,\"score\":999}" }}, .timestamp_ns = 42 });
    try database.runUntilIdle();
    const sql = @import("antfly_local_sources").capi_sql;
    var adapter = sql.Adapter(antfly){ .db = &database, .table_name = "docs" };
    for ([_][]const u8{
        "SELECT _id FROM antfly_search('docs','body:alpha')",
        "SELECT _id FROM antfly_search('docs','{\"full_text_search\":{\"match\":{\"field\":\"body\",\"text\":\"alpha\"}},\"highlight\":{\"fields\":[\"body\"]}}')",
    }) |statement| {
        var compiled = try sql.compiler.compile(a, statement, .{});
        defer compiled.deinit();
        var result = try sql.runtime.execute(a, adapter.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqualStrings("a", result.output.rows[0][0].string);
    }
    var compiled = try sql.compiler.compile(a, "SELECT payload,payload IS NULL,_highlights IS NULL,score>0 FROM antfly_search('docs','body:alpha')", .{});
    defer compiled.deinit();
    var result = try sql.runtime.execute(a, adapter.backend(), &compiled, &.{}, .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
    try std.testing.expect(result.output.rows[0][0] == .null);
    try std.testing.expect(!result.output.sql_nulls.?[0][0]);
    try std.testing.expect(!result.output.rows[0][1].bool);
    try std.testing.expect(result.output.rows[0][2].bool);
    try std.testing.expect(result.output.rows[0][3].bool);
}

test "capi SQL hierarchy columns read a document's units in position order" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-hierarchy-columns");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer database.close();
    try database.setSchemaJson(a,
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"string"}},"additionalProperties":true}}}}
    );
    try database.addEnrichment(.{
        .name = "document_units_v1",
        .kind = .asset,
        .field = "url",
        .content_type = "application/json",
        .producer_json = "{\"type\":\"document_extraction\",\"config\":{}}",
    });
    try database.batch(.{ .writes = &.{
        .{ .key = "doc:h", .value = "{\"title\":\"report\"}" },
        .{ .key = "doc:other", .value = "{\"title\":\"other\"}" },
    }, .sync_level = .write });
    // More units than one navigation block and one search page.
    const unit_count: u32 = 150;
    try @import("antfly_local_sources").storage_db_db.testing_fixtures.installDocumentUnits(&database, a, "doc:h", "document_units_v1", unit_count);
    try @import("antfly_local_sources").storage_db_db.testing_fixtures.installDocumentUnits(&database, a, "doc:other", "document_units_v1", 2);
    const sql = @import("antfly_local_sources").capi_sql;
    var adapter = sql.Adapter(antfly){ .db = &database, .table_name = "docs" };
    var compiled = try sql.compiler.compile(a,
        \\SELECT s._id, s._hierarchy_level, s._hierarchy_parent, s._hierarchy_artifact, s._hierarchy_position
        \\FROM antfly_search('docs', '{}') s
        \\WHERE s._hierarchy_parent = 'doc:h' AND s._hierarchy_level = 'unit' AND s._hierarchy_artifact = 'document_units_v1'
        \\ORDER BY s._hierarchy_position LIMIT 200
    , .{});
    defer compiled.deinit();
    var result = try sql.runtime.execute(a, adapter.backend(), &compiled, &.{}, .{ .result_rows = 512 });
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, unit_count), result.output.rows.len);
    var previous: []const u8 = "";
    for (result.output.rows, 1..) |row, page| {
        var ref = (try db_mod.artifact_ids.decodeArtifactPublicIdAlloc(a, row[0].string)).?;
        defer ref.deinit(a);
        const expected = try std.fmt.allocPrint(a, "page:{d}", .{page});
        defer a.free(expected);
        try std.testing.expectEqualStrings(expected, ref.unit_id.?);
        try std.testing.expectEqualStrings("unit", row[1].string);
        try std.testing.expectEqualStrings("doc:h", row[2].string);
        try std.testing.expectEqualStrings("document_units_v1", row[3].string);
        try std.testing.expect(std.mem.order(u8, previous, row[4].string) == .lt);
        previous = row[4].string;
    }

    // An `antfly_search` window bounds the read across pages.
    var windowed = try sql.compiler.compile(a,
        \\SELECT s._id FROM antfly_search('docs', '{}', 120) s
        \\WHERE s._hierarchy_parent = 'doc:h' ORDER BY s._hierarchy_position LIMIT 200
    , .{});
    defer windowed.deinit();
    var window_rows = try sql.runtime.execute(a, adapter.backend(), &windowed, &.{}, .{ .result_rows = 512 });
    defer window_rows.deinit();
    try std.testing.expectEqual(@as(usize, 120), window_rows.output.rows.len);

    var sources = try sql.compiler.compile(a, "SELECT s._id FROM antfly_search('docs', '{}') s WHERE s._hierarchy_level = 'source'", .{});
    defer sources.deinit();
    var source_rows = try sql.runtime.execute(a, adapter.backend(), &sources, &.{}, .{});
    defer source_rows.deinit();
    try std.testing.expectEqual(@as(usize, 2), source_rows.output.rows.len);

    var members = try sql.compiler.compile(a, "SELECT s._hierarchy_position FROM antfly_search('docs', '{}', 120) s WHERE s._hierarchy_level = 'member' AND s._hierarchy_artifact = 'document_units_v1' AND s._hierarchy_parent = 'doc:h' ORDER BY s._hierarchy_position", .{});
    defer members.deinit();
    var member_rows = try sql.runtime.execute(a, adapter.backend(), &members, &.{}, .{ .result_rows = 512 });
    defer member_rows.deinit();
    try std.testing.expectEqual(@as(usize, 120), member_rows.output.rows.len);
    for (member_rows.output.rows) |row| try std.testing.expect(std.mem.startsWith(u8, row[0].string, "am1:"));

    var json_window = try sql.compiler.compile(a,
        \\SELECT s._id FROM antfly_search('docs', '{"limit":7}') s
        \\WHERE s._hierarchy_parent = 'doc:h' ORDER BY s._hierarchy_position LIMIT 200
    , .{});
    defer json_window.deinit();
    var json_rows = try sql.runtime.execute(a, adapter.backend(), &json_window, &.{}, .{ .result_rows = 512 });
    defer json_rows.deinit();
    try std.testing.expectEqual(@as(usize, 7), json_rows.output.rows.len);

    // LIMIT stops the navigation scan early, still in position order.
    var limited = try sql.compiler.compile(a,
        \\SELECT s._id FROM antfly_search('docs', '{}') s
        \\WHERE s._hierarchy_parent = 'doc:other' ORDER BY s._hierarchy_position LIMIT 1
    , .{});
    defer limited.deinit();
    var first = try sql.runtime.execute(a, adapter.backend(), &limited, &.{}, .{});
    defer first.deinit();
    try std.testing.expectEqual(@as(usize, 1), first.output.rows.len);
    var ref = (try db_mod.artifact_ids.decodeArtifactPublicIdAlloc(a, first.output.rows[0][0].string)).?;
    defer ref.deinit(a);
    try std.testing.expectEqualStrings("page:1", ref.unit_id.?);
}

test "capi SQL relational search highlight values own captured text and match public JSON" {
    const a = std.testing.allocator;
    const sql = @import("antfly_local_sources").capi_sql;
    var source = std.heap.ArenaAllocator.init(a);
    var source_live = true;
    defer if (source_live) source.deinit();
    const input = source.allocator();
    const spans = try input.dupe(db_mod.types.HighlightSpan, &.{.{ .start = 1, .end = 3 }});
    const fragments = try input.alloc(db_mod.types.HighlightFragment, 2);
    fragments[0] = .{ .text = try input.dupe(u8, "éclair"), .offset = 7, .spans = spans };
    fragments[1] = .{ .text = try input.dupe(u8, "array"), .offset = 12, .item = 2, .spans = spans };
    const fields = try input.alloc(db_mod.types.HighlightedField, 1);
    fields[0] = .{ .field = try input.dupe(u8, "body"), .fragments = fragments };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const expected_value = try antfly.public_api.query.highlightsJsonValue(arena.allocator(), fields);
    const expected = try std.json.Stringify.valueAlloc(a, expected_value.?, .{});
    defer a.free(expected);
    const value = (try sql.highlightsValueLeaky(arena.allocator(), fields)).?;
    source.deinit();
    source_live = false;
    const actual = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(actual);
    try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expect(value.object.get("body").?.array.items[0].object.get("item") == null);
}

test "capi SQL relational search preserves typed nulls and exact JSON numbers" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-search-typed");
    defer directory.cleanup();
    var database = try db_mod.DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer database.close();
    try database.setSchemaJson(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"body":{"type":"string"},"payload":{"type":"json","nullable":true},"a":{"type":["sql_array","null"],"x-antfly-sql-type":"int64"},"n":{"type":["number","null"],"x-antfly-sql-type":"numeric"}},"additionalProperties":false}}}}
    );
    try database.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{}" });
    const sql = @import("antfly_local_sources").capi_sql;
    var adapter = sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    var inserted = try sql.compiler.compile(alloc,
        \\INSERT INTO rows(_id,body,payload,a,n) VALUES ('a','alpha',NULL,ARRAY[9007199254740993::bigint,NULL::bigint],1.2300::numeric),('b','alpha',CAST('null' AS JSONB),NULL,NULL),('c','alpha',CAST('{"amount":9007199254740993.0,"fraction":0.123456789012345678901}' AS JSONB),ARRAY[-7::bigint],9007199254740993.1200::numeric)
    , .{});
    defer inserted.deinit();
    var mutation = try sql.runtime.execute(alloc, adapter.backend(), &inserted, &.{}, .{});
    defer mutation.deinit();
    try database.runUntilIdle();
    var scanned = try sql.compiler.compile(alloc, "SELECT _id,payload,payload IS NULL,payload->>'amount',payload->>'fraction',a,cardinality(a),n FROM rows ORDER BY _id", .{});
    defer scanned.deinit();
    var baseline = try sql.runtime.execute(alloc, adapter.backend(), &scanned, &.{}, .{ .page_rows = 1 });
    defer baseline.deinit();
    var searched = try sql.compiler.compile(alloc, "SELECT _id,payload,payload IS NULL,payload->>'amount',payload->>'fraction',a,cardinality(a),n FROM antfly_search('rows','body:alpha') ORDER BY _id", .{});
    defer searched.deinit();
    for ([_]u32{ 1, 256 }) |page_rows| {
        var hits = try sql.runtime.execute(alloc, adapter.backend(), &searched, &.{}, .{ .page_rows = page_rows });
        defer hits.deinit();
        try std.testing.expectEqual(@as(usize, 3), hits.output.rows.len);
        const expected = try std.json.Stringify.valueAlloc(alloc, .{ .rows = baseline.output.rows, .nulls = baseline.output.sql_nulls }, .{});
        defer alloc.free(expected);
        const actual = try std.json.Stringify.valueAlloc(alloc, .{ .rows = hits.output.rows, .nulls = hits.output.sql_nulls }, .{});
        defer alloc.free(actual);
        try std.testing.expectEqualStrings(expected, actual);
        try std.testing.expect(hits.output.rows[0][2].bool);
        try std.testing.expect(!hits.output.rows[1][2].bool);
        try std.testing.expect(hits.output.rows[0][5] == .object);
        try std.testing.expectEqualStrings("2", hits.output.rows[0][6].string);
        try std.testing.expectEqualStrings("9007199254740993.1200", hits.output.rows[2][7].string);
        try std.testing.expectEqualStrings("9007199254740993.0", hits.output.rows[2][3].string);
        try std.testing.expectEqualStrings("0.123456789012345678901", hits.output.rows[2][4].string);
    }
    // A delivered ranked page owns its identities, layouts and values after
    // both the ranked cursor and its primary snapshot have been released.
    var region = std.heap.ArenaAllocator.init(alloc);
    defer region.deinit();
    const a = region.allocator();
    const backend = adapter.backend();
    const relation = searched.statement.select.source.?.table;
    const table = try backend.vtable.resolve(backend.ptr, a, relation.name, .read);
    const request: @import("antfly_local_sources").sql_catalog.Scan.Search = .{ .expression = relation.search.?.*, .request_text = "body:alpha" };
    const statement = try backend.vtable.open_statement.?(backend.ptr, alloc, &.{.{ .table = table, .request = .{ .fields = &.{ "a", "n", "payload" }, .search = &request, .limit = 1 } }});
    var live = true;
    defer if (live) statement.close(statement.ptr);
    const cursor = statement.cursors[0];
    const page = try cursor.next(cursor.ptr, alloc, 1);
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 1), page.rows.len);
    const expected_id = try a.dupe(u8, page.rows[0].id);
    const before = try page.rows[0].cell("a");
    const expected_first: ?i64 = if (before.array) |array| array.flatCell(0).value.integer else null;
    statement.close(statement.ptr);
    live = false;
    try std.testing.expectEqualStrings(expected_id, page.rows[0].id);
    const after = try page.rows[0].cell("a");
    if (expected_first) |value| {
        try std.testing.expect(after.array.?.stored != null);
        try std.testing.expectEqual(value, after.array.?.flatCell(0).value.integer);
    } else try std.testing.expect(after.sql_null);
}

test "capi SQL uses native typed snapshots and atomic mutations" {
    var test_tmp = try TestDirectory.init("capi-sql");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "sql");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer antfly_db_close(handle_ptr);
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"j":{"type":"json"}},"additionalProperties":false}}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle_ptr, .fromSlice(schema_json)));
    const requests = [_][]const u8{
        \\{"statement":"INSERT INTO \"default\" (_id,id) VALUES ('a',$1)","parameters":["9007199254740993"]}
        ,
        \\{"statement":"SELECT id FROM \"default\" WHERE _id='a'"}
        ,
        \\{"statement":"UPDATE \"default\" SET id=id+1 WHERE _id='a'"}
        ,
        \\{"statement":"SELECT id FROM \"default\" WHERE _id='a'"}
        ,
    };
    for (requests, 0..) |request, index| {
        var out: capi.Buffer = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle_ptr, .fromSlice(request), &out));
        defer freeRawBuffer(out.ptr, out.len);
        if (index == 1) try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "9007199254740993") != null);
        if (index == 3) try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "9007199254740994") != null);
    }
    var joined: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle_ptr, .fromSlice("{\"statement\":\"SELECT l.id, r.id FROM \\\"default\\\" AS l JOIN \\\"default\\\" AS r ON l.id=r.id\"}"), &joined));
    defer freeRawBuffer(joined.ptr, joined.len);
    const joined_json = try std.json.parseFromSlice(std.json.Value, alloc, joined.ptr.?[0..joined.len], .{});
    defer joined_json.deinit();
    const joined_rows = joined_json.value.object.get("rows").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), joined_rows.len);
    try std.testing.expectEqualStrings("9007199254740994", joined_rows[0].array.items[0].string);
    try std.testing.expectEqualStrings("9007199254740994", joined_rows[0].array.items[1].string);
    var inserted_json_null: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle_ptr, .fromSlice("{\"statement\":\"INSERT INTO \\\"default\\\" (_id,id,j) VALUES ('b',2,CAST('null' AS json))\"}"), &inserted_json_null));
    defer freeRawBuffer(inserted_json_null.ptr, inserted_json_null.len);
    var null_projection: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle_ptr, .fromSlice("{\"statement\":\"SELECT j FROM \\\"default\\\" ORDER BY _id\"}"), &null_projection));
    defer freeRawBuffer(null_projection.ptr, null_projection.len);
    const projected = try std.json.parseFromSlice(std.json.Value, alloc, null_projection.ptr.?[0..null_projection.len], .{});
    defer projected.deinit();
    const projected_rows = projected.value.object.get("rows").?.array.items;
    const projected_nulls = projected.value.object.get("sql_nulls").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), projected_rows.len);
    try std.testing.expect(projected_rows[0].array.items[0] == .null);
    try std.testing.expect(projected_rows[1].array.items[0] == .null);
    try std.testing.expect(projected_nulls[0].array.items[0].bool);
    try std.testing.expect(!projected_nulls[1].array.items[0].bool);
    var rejected: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_sql_json(handle_ptr, .fromSlice("{\"statement\":\"BEGIN\"}"), &rejected));
    defer freeRawBuffer(rejected.ptr, rejected.len);
    try std.testing.expect(std.mem.indexOf(u8, rejected.ptr.?[0..rejected.len], "0A000") != null);
}

test "capi batch and lookup json" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-batch-test");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    cleanupTestDir(path);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer cleanupTestDir(path);
    defer antfly_db_close(handle_ptr);

    const writes = [_]capi.WriteIntent{
        .{
            .key = .{ .ptr = "doc:capi-batch", .len = "doc:capi-batch".len },
            .value = .{ .ptr = "{\"title\":\"ok\"}", .len = "{\"title\":\"ok\"}".len },
            .is_delete = false,
        },
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(handle_ptr, &writes, writes.len, null, 0, 1_000, 0));

    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(handle_ptr, .{
        .ptr = "doc:capi-batch",
        .len = "doc:capi-batch".len,
    }, &out));
    defer freeRawBuffer(out.ptr, out.len);
    try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "\"title\":\"ok\"") != null);

    const batch_json = "{\"inserts\":{\"doc:capi-batch-json\":{\"title\":\"json path\"}},\"sync_level\":\"write\"}";
    var batch_json_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle_ptr, .{
        .ptr = batch_json.ptr,
        .len = batch_json.len,
    }, &batch_json_out));
    defer freeRawBuffer(batch_json_out.ptr, batch_json_out.len);
    try std.testing.expect(std.mem.indexOf(u8, batch_json_out.ptr.?[0..batch_json_out.len], "\"inserted\":1") != null);

    var json_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(handle_ptr, .{
        .ptr = "doc:capi-batch-json",
        .len = "doc:capi-batch-json".len,
    }, &json_out));
    defer freeRawBuffer(json_out.ptr, json_out.len);
    try std.testing.expect(std.mem.indexOf(u8, json_out.ptr.?[0..json_out.len], "\"title\":\"json path\"") != null);

    var invalid_json_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_batch_json(handle_ptr, .{
        .ptr = "{".ptr,
        .len = 1,
    }, &invalid_json_out));
}

test "capi lite opens exports imports checks and vacuums aflite" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const plain_path = try tempTestPath(alloc, test_tmp.path(), "capi-lite-plain");
    defer alloc.free(plain_path);
    const invalid_lite_path = try tempTestPath(alloc, test_tmp.path(), "capi-lite-invalid");
    defer alloc.free(invalid_lite_path);
    const missing_readonly_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-missing-readonly");
    defer alloc.free(missing_readonly_path);
    const missing_status_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-missing-status");
    defer alloc.free(missing_status_path);
    const short_lite_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-short");
    defer alloc.free(short_lite_path);
    const src_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-src");
    defer alloc.free(src_path);
    const remote_inference_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-remote-inference");
    defer alloc.free(remote_inference_path);
    const local_inference_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-local-inference");
    defer alloc.free(local_inference_path);
    const dst_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-dst");
    defer alloc.free(dst_path);
    const bad_dst_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-bad-dst");
    defer alloc.free(bad_dst_path);
    const schema_dst_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-schema-dst");
    defer alloc.free(schema_dst_path);
    const snapshot_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-snapshot");
    defer alloc.free(snapshot_path);
    const snapshot_file_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-snapshot-file");
    defer alloc.free(snapshot_file_path);
    const pinned_snapshot_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-pinned-snapshot");
    defer alloc.free(pinned_snapshot_path);
    const restore_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-restore");
    defer alloc.free(restore_path);
    const restore_alias_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-restore-alias");
    defer alloc.free(restore_alias_path);
    const restore_unknown_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-restore-outcome-unknown");
    defer alloc.free(restore_unknown_path);
    const locked_restore_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-restore-locked");
    defer alloc.free(locked_restore_path);
    const restore_malformed_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-restore-malformed");
    defer alloc.free(restore_malformed_path);
    const invalid_snapshot_path = try tempTestPath(alloc, test_tmp.path(), "capi-lite-snapshot-invalid");
    defer alloc.free(invalid_snapshot_path);
    const invalid_snapshot_file_path = try tempTestPath(alloc, test_tmp.path(), "capi-lite-snapshot-file-invalid");
    defer alloc.free(invalid_snapshot_file_path);
    cleanupTestDir(plain_path);
    cleanupTestFile(invalid_lite_path);
    cleanupTestFile(missing_readonly_path);
    cleanupTestFile(missing_status_path);
    cleanupTestFile(short_lite_path);
    cleanupTestFile(src_path);
    cleanupTestFile(remote_inference_path);
    cleanupTestFile(local_inference_path);
    cleanupTestFile(dst_path);
    cleanupTestFile(bad_dst_path);
    cleanupTestFile(schema_dst_path);
    cleanupTestFile(snapshot_path);
    cleanupTestFile(snapshot_file_path);
    cleanupTestFile(pinned_snapshot_path);
    cleanupTestFile(restore_path);
    cleanupTestFile(restore_alias_path);
    cleanupTestFile(restore_unknown_path);
    cleanupTestFile(locked_restore_path);
    cleanupTestFile(restore_malformed_path);
    cleanupTestFile(invalid_snapshot_path);
    cleanupTestFile(invalid_snapshot_file_path);
    defer cleanupTestDir(plain_path);
    defer cleanupTestFile(invalid_lite_path);
    defer cleanupTestFile(missing_readonly_path);
    defer cleanupTestFile(missing_status_path);
    defer cleanupTestFile(short_lite_path);
    defer cleanupTestFile(src_path);
    defer cleanupTestFile(remote_inference_path);
    defer cleanupTestFile(local_inference_path);
    defer cleanupTestFile(dst_path);
    defer cleanupTestFile(bad_dst_path);
    defer cleanupTestFile(schema_dst_path);
    defer cleanupTestFile(snapshot_path);
    defer cleanupTestFile(snapshot_file_path);
    defer cleanupTestFile(pinned_snapshot_path);
    defer cleanupTestFile(restore_path);
    defer cleanupTestFile(restore_alias_path);
    defer cleanupTestFile(restore_unknown_path);
    defer cleanupTestFile(locked_restore_path);
    defer cleanupTestFile(restore_malformed_path);
    defer cleanupTestFile(invalid_snapshot_path);
    defer cleanupTestFile(invalid_snapshot_file_path);

    try std.testing.expectEqual(public.abi_version, antfly_abi_version());
    try std.testing.expectEqualStrings("ANTFLY_OK", std.mem.span(antfly_error_code_name(@backingInt(capi.ErrorCode.ok))));
    try std.testing.expectEqualStrings("ANTFLY_INVALID_ARGUMENT", std.mem.span(antfly_error_code_name(@backingInt(capi.ErrorCode.invalid_argument))));
    try std.testing.expectEqualStrings("ANTFLY_OUTCOME_UNKNOWN", std.mem.span(antfly_error_code_name(@backingInt(capi.ErrorCode.outcome_unknown))));
    try std.testing.expectEqualStrings("ANTFLY_UNSUPPORTED", std.mem.span(antfly_error_code_name(@backingInt(capi.ErrorCode.unsupported))));
    try std.testing.expectEqualStrings("ANTFLY_UNKNOWN_ERROR", std.mem.span(antfly_error_code_name(12345)));
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(antfly_error_code_description(@backingInt(capi.ErrorCode.busy))), "retry") != null);
    try std.testing.expectEqualStrings("unknown Antfly error code", std.mem.span(antfly_error_code_description(12345)));
    try std.testing.expectEqual(capi.ErrorCode.busy, capi.mapError(error.FileBusy));
    try std.testing.expectEqual(capi.ErrorCode.busy, capi.mapError(error.WriterLocked));
    try std.testing.expectEqual(capi.ErrorCode.busy, capi.mapError(error.SourceFileChanged));
    try std.testing.expectEqual(capi.ErrorCode.busy, capi.mapError(error.PortableRuntimeActivationPending));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, capi.mapError(error.FileLocksUnsupported));
    try std.testing.expectEqual(capi.ErrorCode.unsupported, capi.mapError(error.GenerationFileLocksUnsupported));
    try std.testing.expectEqual(capi.ErrorCode.not_found, capi.mapError(error.NotFound));
    try std.testing.expectEqual(capi.ErrorCode.txn_not_found, capi.mapError(error.TxnNotFound));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, capi.mapError(error.TruncatedNativeHeader));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, capi.mapError(error.UnsupportedNativeFormatVersion));
    try std.testing.expectEqual(capi.ErrorCode.outcome_unknown, capi.mapError(error.DurabilityOutcomeUnknown));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, capi.mapError(error.InvalidBackupManifest));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, capi.mapError(error.BackupArtifactIntegrityMismatch));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_open(src_path, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_create(src_path, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_options(src_path, null, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_create_with_options(src_path, null, null));
    var null_path_sentinel: u8 = 0;
    var null_path_handle: ?*anyopaque = &null_path_sentinel;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_open(null, &null_path_handle));
    try std.testing.expect(null_path_handle == null);

    var plain_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(plain_path, &plain_handle));
    defer antfly_db_close(plain_handle);
    var scratch: [1]u8 = .{0xaa};
    // Status, capabilities, backup, and drains work for directory storage
    // as well as .aflite files.
    var dir_caps: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_capabilities_json(plain_handle, &dir_caps));
    try std.testing.expect(std.mem.indexOf(u8, dir_caps.ptr.?[0..dir_caps.len], "\"threading\":\"serialized\"") != null);
    antfly_buffer_free(&dir_caps);
    var dir_status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(plain_handle, &dir_status));
    try std.testing.expect(std.mem.indexOf(u8, dir_status.ptr.?[0..dir_status.len], "\"format\":\"directory\"") != null);
    antfly_buffer_free(&dir_status);
    var dir_backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(plain_handle, &dir_backup));
    try std.testing.expect(dir_backup.len > 0);
    antfly_buffer_free(&dir_backup);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(plain_handle));
    var dir_idle: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle_json(plain_handle, &dir_idle));
    antfly_buffer_free(&dir_idle);
    var dir_pending: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_pending_work_stats_json(plain_handle, &dir_pending));
    antfly_buffer_free(&dir_pending);
    // A null output buffer is still rejected.
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_status_json(plain_handle, null));
    var invalid_lite_sentinel: u8 = 0;
    var invalid_lite_handle: ?*anyopaque = &invalid_lite_sentinel;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_open(invalid_lite_path, &invalid_lite_handle));
    try std.testing.expect(invalid_lite_handle == null);
    defer antfly_db_close(invalid_lite_handle);

    try std.testing.expect(!testPathExists(src_path));
    var missing_writer_sentinel: u8 = 0;
    var missing_writer_handle: ?*anyopaque = &missing_writer_sentinel;
    try std.testing.expectEqual(capi.ErrorCode.not_found, antfly_lite_open(src_path, &missing_writer_handle));
    try std.testing.expect(missing_writer_handle == null);
    try std.testing.expect(!testPathExists(src_path));
    defer antfly_db_close(missing_writer_handle);

    try std.testing.expect(!testPathExists(missing_readonly_path));
    var missing_readonly_sentinel: u8 = 0;
    var missing_readonly_handle: ?*anyopaque = &missing_readonly_sentinel;
    try std.testing.expectEqual(capi.ErrorCode.not_found, antfly_lite_open_readonly(missing_readonly_path, &missing_readonly_handle));
    try std.testing.expect(missing_readonly_handle == null);
    try std.testing.expect(!testPathExists(missing_readonly_path));
    defer antfly_db_close(missing_readonly_handle);

    try std.testing.expect(!testPathExists(missing_status_path));
    var missing_status_sentinel: u8 = 0;
    var missing_status_handle: ?*anyopaque = &missing_status_sentinel;
    try std.testing.expectEqual(capi.ErrorCode.not_found, antfly_lite_open_status_only(missing_status_path, &missing_status_handle));
    try std.testing.expect(missing_status_handle == null);
    try std.testing.expect(!testPathExists(missing_status_path));
    defer antfly_db_close(missing_status_handle);

    {
        var short_file = try std.Io.Dir.cwd().createFile(std.testing.io, short_lite_path, .{});
        defer short_file.close(std.testing.io);
        try short_file.writePositionalAll(std.testing.io, "short native lite header", 0);
    }
    var short_lite_sentinel: u8 = 0;
    var short_lite_handle: ?*anyopaque = &short_lite_sentinel;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_open_readonly(short_lite_path, &short_lite_handle));
    try std.testing.expect(short_lite_handle == null);
    defer antfly_db_close(short_lite_handle);

    var short_check: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_check_file_json(short_lite_path, &short_check));
    defer freeRawBuffer(short_check.ptr, short_check.len);
    const short_check_json = short_check.ptr.?[0..short_check.len];
    try std.testing.expect(std.mem.indexOf(u8, short_check_json, "\"valid\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, short_check_json, "\"issue\":\"truncated_header\"") != null);

    var src_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(src_path, &src_handle));
    defer antfly_db_close(src_handle);

    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_status_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_capabilities_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_check_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_check_file_json(src_path, null));
    var null_check_file_path: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_check_file_json(null, &null_check_file_path));
    try std.testing.expect(null_check_file_path.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), null_check_file_path.len);
    var invalid_check_file_path: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_check_file_json(plain_path, &invalid_check_file_path));
    try std.testing.expect(invalid_check_file_path.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), invalid_check_file_path.len);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_json(src_handle, snapshot_path, false, null));
    var null_snapshot_dest: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_json(src_handle, null, false, &null_snapshot_dest));
    try std.testing.expect(null_snapshot_dest.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), null_snapshot_dest.len);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_file_json(src_path, snapshot_file_path, false, null));
    var null_snapshot_file_src: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_file_json(null, snapshot_file_path, false, &null_snapshot_file_src));
    try std.testing.expect(null_snapshot_file_src.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), null_snapshot_file_src.len);
    var null_snapshot_file_dest: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_file_json(src_path, null, false, &null_snapshot_file_dest));
    try std.testing.expect(null_snapshot_file_dest.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), null_snapshot_file_dest.len);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_compact_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_vacuum_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_run_until_idle_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_replay_generated_enrichments_json(src_handle, null));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_pending_work_stats_json(src_handle, null));

    var status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(src_handle, &status));
    const status_json = status.ptr.?[0..status.len];
    const native_local_runtime_available = lite_backend.capabilitiesForProfile(.native).local_inference_runtime;
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"storage\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"format\":\"aflite\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"engine\":\"native_single_file\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"primary_layout\":\"native_document_pages\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"replay_layout\":\"native_replay_lanes_in_document_catalog\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"index_layout\":\"native_index_catalog_pages\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"index_layout\":\"lsm") == null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"index_namespace\":\"__antfly_lite\"") != null);
    const format_version = blk: {
        // Enter before taking the artificial lock: entry recovers SQL state
        // and legitimately needs a read transaction. Storage status itself
        // must remain available without opening a competing external reader.
        const guard = public.enterHandle(src_handle, .read) orelse return error.InvalidHandle;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        var held = try std.Io.Dir.cwd().openFile(std.testing.io, src_path, .{ .mode = .read_write, .lock = .exclusive });
        defer held.close(std.testing.io);
        break :blk guard.handle.owned_lite_backend.?.storageStatus().format_version.?;
    };
    const expected_format_version = try std.fmt.allocPrint(alloc, "\"format_version\":{d}", .{format_version});
    defer alloc.free(expected_format_version);
    try std.testing.expect(std.mem.indexOf(u8, status_json, expected_format_version) != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"page_size\":4096") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"active_checkpoint\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"stats\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"pending_work\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"inference\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"mode\":\"caller_supplied_or_disabled\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"configured\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"remote_provider_configured\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"local_runtime_configured\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, if (native_local_runtime_available) "\"local_runtime_available\":true" else "\"local_runtime_available\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"capabilities\":") != null);
    antfly_buffer_free_zero(&status);
    try std.testing.expect(status.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), status.len);

    var remote_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_remote_provider_configured,
    };
    var remote_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(remote_inference_path, &remote_options, &remote_handle));
    defer antfly_db_close(remote_handle);
    var remote_status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(remote_handle, &remote_status));
    defer freeRawBuffer(remote_status.ptr, remote_status.len);
    const remote_status_json = remote_status.ptr.?[0..remote_status.len];
    try std.testing.expect(std.mem.indexOf(u8, remote_status_json, "\"mode\":\"remote_provider\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, remote_status_json, "\"configured\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, remote_status_json, "\"remote_provider_configured\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, remote_status_json, "\"local_runtime_configured\":false") != null);

    var local_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_local_runtime_configured,
    };
    var local_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(local_inference_path, &local_options, &local_handle));
    defer antfly_db_close(local_handle);
    var local_status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(local_handle, &local_status));
    defer freeRawBuffer(local_status.ptr, local_status.len);
    const local_status_json = local_status.ptr.?[0..local_status.len];
    if (native_local_runtime_available) {
        try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"mode\":\"local_embedded\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"configured\":true") != null);
    } else {
        try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"mode\":\"caller_supplied_or_disabled\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"configured\":false") != null);
    }
    try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"remote_provider_configured\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"local_runtime_configured\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_status_json, if (native_local_runtime_available) "\"local_runtime_available\":true" else "\"local_runtime_available\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_status_json, "\"capabilities\":") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_status_json, if (native_local_runtime_available) "\"inference_mode\":\"local_embedded\"" else "\"inference_mode\":\"caller_supplied_or_disabled\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_status_json, if (native_local_runtime_available) "\"local_inference_runtime\":true" else "\"local_inference_runtime\":false") != null);

    var capabilities: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_capabilities_json(src_handle, &capabilities));
    defer freeRawBuffer(capabilities.ptr, capabilities.len);
    const capabilities_json = capabilities.ptr.?[0..capabilities.len];
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"hosted_profile\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"manual_maintenance\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"dense_vector_search\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"sparse_vector_search\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"inference_mode\":\"caller_supplied_or_disabled\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"no_inference_configured_ok\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"caller_supplied_artifacts\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, if (native_local_runtime_available) "\"local_inference_runtime\":true" else "\"local_inference_runtime\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"raft_replication\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"cluster_placement\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"cross_node_joins\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"remote_shard_fanout\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"distributed_transaction_coordination\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, capabilities_json, "\"cluster_heartbeat_status_aggregation\":false") != null);

    var local_capabilities: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_capabilities_json(local_handle, &local_capabilities));
    defer freeRawBuffer(local_capabilities.ptr, local_capabilities.len);
    const local_capabilities_json = local_capabilities.ptr.?[0..local_capabilities.len];
    try std.testing.expect(std.mem.indexOf(u8, local_capabilities_json, if (native_local_runtime_available) "\"inference_mode\":\"local_embedded\"" else "\"inference_mode\":\"caller_supplied_or_disabled\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_capabilities_json, if (native_local_runtime_available) "\"available_inference_modes\":[\"caller_supplied_artifacts\",\"remote_provider\",\"local_embedded\",\"disabled_deferred\"]" else "\"available_inference_modes\":[\"caller_supplied_artifacts\",\"remote_provider\",\"disabled_deferred\"]") != null);
    try std.testing.expect(std.mem.indexOf(u8, local_capabilities_json, if (native_local_runtime_available) "\"local_inference_runtime\":true" else "\"local_inference_runtime\":false") != null);

    var pending: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_pending_work_stats_json(src_handle, &pending));
    defer freeRawBuffer(pending.ptr, pending.len);
    const pending_json = pending.ptr.?[0..pending.len];
    try std.testing.expect(std.mem.indexOf(u8, pending_json, "\"has_async_indexes\":") != null);

    var idle: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle_json(src_handle, &idle));
    defer freeRawBuffer(idle.ptr, idle.len);
    const idle_json = idle.ptr.?[0..idle.len];
    try std.testing.expect(std.mem.indexOf(u8, idle_json, "\"derived_target_sequence\":") != null);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(src_handle));

    var replayed: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_replay_generated_enrichments_json(src_handle, &replayed));
    defer freeRawBuffer(replayed.ptr, replayed.len);
    const replayed_json = replayed.ptr.?[0..replayed.len];
    try std.testing.expect(std.mem.indexOf(u8, replayed_json, "\"replayed\":") != null);

    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_delete_index(src_handle, .{
        .ptr = "missing-index",
        .len = "missing-index".len,
    }, null));
    var missing_index_deleted = true;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_delete_index(src_handle, .{
        .ptr = "missing-index",
        .len = "missing-index".len,
    }, &missing_index_deleted));
    try std.testing.expect(!missing_index_deleted);

    const schema_json =
        \\{"version":0,"default_type":"doc","enforce_types":false,"document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true}}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(src_handle, .{
        .ptr = schema_json,
        .len = schema_json.len,
    }));

    var loaded_schema: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_schema_json(src_handle, &loaded_schema));
    defer freeRawBuffer(loaded_schema.ptr, loaded_schema.len);
    try std.testing.expectEqualStrings(schema_json, loaded_schema.ptr.?[0..loaded_schema.len]);

    const enrichment_json =
        \\{"name":"body_chunks_v1","kind":"chunk","field":"body","chunk_size":8,"chunk_overlap":2}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_enrichment_json(src_handle, .{
        .ptr = enrichment_json,
        .len = enrichment_json.len,
    }));

    const scratch_enrichment_json =
        \\{"name":"scratch_chunks_v1","kind":"chunk","field":"scratch","chunk_size":4,"chunk_overlap":1}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_enrichment_json(src_handle, .{
        .ptr = scratch_enrichment_json,
        .len = scratch_enrichment_json.len,
    }));

    var enrichments: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_list_enrichments_json(src_handle, &enrichments));
    defer freeRawBuffer(enrichments.ptr, enrichments.len);
    try std.testing.expect(std.mem.indexOf(u8, enrichments.ptr.?[0..enrichments.len], "\"body_chunks_v1\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, enrichments.ptr.?[0..enrichments.len], "\"chunk_size\":8") != null);

    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_delete_enrichment(src_handle, .{
        .ptr = "chunk",
        .len = "chunk".len,
    }, .{
        .ptr = "scratch_chunks_v1",
        .len = "scratch_chunks_v1".len,
    }, null));
    var invalid_enrichment_deleted = true;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_delete_enrichment(src_handle, .{
        .ptr = "unknown",
        .len = "unknown".len,
    }, .{
        .ptr = "scratch_chunks_v1",
        .len = "scratch_chunks_v1".len,
    }, &invalid_enrichment_deleted));
    try std.testing.expect(!invalid_enrichment_deleted);

    var deleted_enrichment = false;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_delete_enrichment(src_handle, .{
        .ptr = "chunk",
        .len = "chunk".len,
    }, .{
        .ptr = "scratch_chunks_v1",
        .len = "scratch_chunks_v1".len,
    }, &deleted_enrichment));
    try std.testing.expect(deleted_enrichment);

    const writes_a = [_]capi.WriteIntent{
        .{
            .key = .{ .ptr = "doc:capi-lite", .len = "doc:capi-lite".len },
            .value = .{ .ptr = "{\"title\":\"first\"}", .len = "{\"title\":\"first\"}".len },
            .is_delete = false,
        },
        .{
            .key = .{ .ptr = "doc:gone", .len = "doc:gone".len },
            .value = .{ .ptr = "{\"title\":\"remove\"}", .len = "{\"title\":\"remove\"}".len },
            .is_delete = false,
        },
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src_handle, &writes_a, writes_a.len, null, 0, 1_000, 0));

    const writes_b = [_]capi.WriteIntent{
        .{
            .key = .{ .ptr = "doc:capi-lite", .len = "doc:capi-lite".len },
            .value = .{ .ptr = "{\"title\":\"second\"}", .len = "{\"title\":\"second\"}".len },
            .is_delete = false,
        },
        .{
            .key = .{ .ptr = "doc:gone", .len = "doc:gone".len },
            .value = .{},
            .is_delete = true,
        },
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src_handle, &writes_b, writes_b.len, null, 0, 2_000, 0));

    const lite_txn_id: [16]u8 = .{ 0x6c, 0x69, 0x74, 0x65, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_begin_transaction_with_id(src_handle, &lite_txn_id, 3_000, null, 0));
    const txn_writes = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:capi-lite-txn", .len = "doc:capi-lite-txn".len },
        .value = .{ .ptr = "{\"title\":\"transactional\"}", .len = "{\"title\":\"transactional\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_write_transaction(src_handle, &lite_txn_id, &txn_writes, txn_writes.len, null, 0));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_resolve_intents(src_handle, &lite_txn_id, @backingInt(transactions_mod.TxnStatus.committed), 4_000));
    var lite_txn_status: u8 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_transaction_status(src_handle, &lite_txn_id, &lite_txn_status));
    try std.testing.expectEqual(@as(u8, @backingInt(transactions_mod.TxnStatus.committed)), lite_txn_status);
    var lite_txn_commit_version: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_commit_version(src_handle, &lite_txn_id, &lite_txn_commit_version));
    try std.testing.expectEqual(@as(u64, 4_000), lite_txn_commit_version);
    var lite_txn_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(src_handle, .{
        .ptr = "doc:capi-lite-txn",
        .len = "doc:capi-lite-txn".len,
    }, &lite_txn_lookup));
    defer freeRawBuffer(lite_txn_lookup.ptr, lite_txn_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, lite_txn_lookup.ptr.?[0..lite_txn_lookup.len], "\"transactional\"") != null);

    const pinned_seed_writes = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:capi-pinned", .len = "doc:capi-pinned".len },
        .value = .{ .ptr = "{\"title\":\"pinned-before\"}", .len = "{\"title\":\"pinned-before\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src_handle, &pinned_seed_writes, pinned_seed_writes.len, null, 0, 4_100, 0));

    var concurrent_readonly_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(src_path, &concurrent_readonly_handle));
    defer antfly_db_close(concurrent_readonly_handle);
    try std.testing.expectEqual(db_mod.OpenOptions.OpenMode.query_readonly, asHandle(concurrent_readonly_handle).?.open_mode);
    var second_writer_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(src_path, &second_writer_handle));
    defer antfly_db_close(second_writer_handle);
    var concurrent_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(concurrent_readonly_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &concurrent_lookup));
    defer freeRawBuffer(concurrent_lookup.ptr, concurrent_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, concurrent_lookup.ptr.?[0..concurrent_lookup.len], "\"second\"") != null);

    const pinned_advance_a = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:capi-pinned", .len = "doc:capi-pinned".len },
        .value = .{ .ptr = "{\"title\":\"pinned-after-a\"}", .len = "{\"title\":\"pinned-after-a\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src_handle, &pinned_advance_a, pinned_advance_a.len, null, 0, 4_200, 0));
    const pinned_advance_b = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:capi-pinned", .len = "doc:capi-pinned".len },
        .value = .{ .ptr = "{\"title\":\"pinned-after-b\"}", .len = "{\"title\":\"pinned-after-b\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src_handle, &pinned_advance_b, pinned_advance_b.len, null, 0, 4_300, 0));

    var pinned_snapshot_report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_copy_stable_snapshot_json(concurrent_readonly_handle, pinned_snapshot_path, false, &pinned_snapshot_report));
    defer freeRawBuffer(pinned_snapshot_report.ptr, pinned_snapshot_report.len);
    try std.testing.expect(std.mem.indexOf(u8, pinned_snapshot_report.ptr.?[0..pinned_snapshot_report.len], "\"tail_bytes\":") != null);

    var pinned_snapshot_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(pinned_snapshot_path, &pinned_snapshot_handle));
    defer antfly_db_close(pinned_snapshot_handle);
    var pinned_snapshot_check: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_check_json(pinned_snapshot_handle, &pinned_snapshot_check));
    defer freeRawBuffer(pinned_snapshot_check.ptr, pinned_snapshot_check.len);
    try std.testing.expect(std.mem.indexOf(u8, pinned_snapshot_check.ptr.?[0..pinned_snapshot_check.len], "\"valid\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, pinned_snapshot_check.ptr.?[0..pinned_snapshot_check.len], "\"tail_bytes\":0") != null);

    var pinned_snapshot_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(pinned_snapshot_handle, .{
        .ptr = "doc:capi-pinned",
        .len = "doc:capi-pinned".len,
    }, &pinned_snapshot_lookup));
    defer freeRawBuffer(pinned_snapshot_lookup.ptr, pinned_snapshot_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, pinned_snapshot_lookup.ptr.?[0..pinned_snapshot_lookup.len], "\"pinned-after-b\"") != null);

    var pinned_writer_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(src_handle, .{
        .ptr = "doc:capi-pinned",
        .len = "doc:capi-pinned".len,
    }, &pinned_writer_lookup));
    defer freeRawBuffer(pinned_writer_lookup.ptr, pinned_writer_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, pinned_writer_lookup.ptr.?[0..pinned_writer_lookup.len], "\"pinned-after-b\"") != null);

    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_batch(concurrent_readonly_handle, &writes_a, 1, null, 0, 4_500, 0));

    var concurrent_status_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_status_only(src_path, &concurrent_status_handle));
    defer antfly_db_close(concurrent_status_handle);
    try std.testing.expectEqual(db_mod.OpenOptions.OpenMode.status_only, asHandle(concurrent_status_handle).?.open_mode);
    var concurrent_status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_stats_json(concurrent_status_handle, &concurrent_status));
    defer freeRawBuffer(concurrent_status.ptr, concurrent_status.len);
    try std.testing.expect(std.mem.indexOf(u8, concurrent_status.ptr.?[0..concurrent_status.len], "\"doc_count\":") != null);
    // The remaining probes inject bytes outside the storage API. Debt being
    // idle is not writer quiescence: a later maintenance checkpoint may still
    // extend the file and consume the artificial tail between the two copies.
    // Join this fixture's automatic worker, then drain explicitly before
    // vacuuming. Keep all native behavior above and every physical-tail,
    // snapshot, retained-reader and vacuum assertion below.
    const snapshot_owner = blk: {
        const guard = public.enterHandle(src_handle, .exclusive).?;
        defer guard.leave();
        const owner = guard.connection.?.owner;
        owner.stopping.store(true, .release);
        break :blk owner;
    };
    snapshot_owner.wake.set(shared.handleLockIo());
    if (snapshot_owner.worker) |worker| worker.join();
    snapshot_owner.worker = null;
    snapshot_owner.stopping.store(false, .release);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(src_handle));
    var online_vacuum: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_vacuum_json(src_handle, &online_vacuum));
    defer freeRawBuffer(online_vacuum.ptr, online_vacuum.len);
    try std.testing.expect(online_vacuum.len > 0);
    var retired_reader_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(concurrent_readonly_handle, .{
        .ptr = "doc:capi-pinned",
        .len = "doc:capi-pinned".len,
    }, &retired_reader_lookup));
    defer freeRawBuffer(retired_reader_lookup.ptr, retired_reader_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, retired_reader_lookup.ptr.?[0..retired_reader_lookup.len], "\"pinned-after-b\"") != null);
    antfly_db_close(concurrent_status_handle);
    concurrent_status_handle = null;
    antfly_db_close(concurrent_readonly_handle);
    concurrent_readonly_handle = null;

    var check_before: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_check_json(src_handle, &check_before));
    defer freeRawBuffer(check_before.ptr, check_before.len);
    try std.testing.expect(std.mem.indexOf(u8, check_before.ptr.?[0..check_before.len], "\"valid\":true") != null);

    {
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        const io = io_impl.io();
        var file = try std.Io.Dir.cwd().openFile(io, src_path, .{ .mode = .read_write });
        defer file.close(io);
        const source_size = (try file.stat(io)).size;
        try file.writePositionalAll(io, "tail", source_size);
    }

    var invalid_snapshot_report: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_json(src_handle, invalid_snapshot_path, false, &invalid_snapshot_report));
    try std.testing.expect(invalid_snapshot_report.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), invalid_snapshot_report.len);

    var snapshot_report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_copy_stable_snapshot_json(src_handle, snapshot_path, false, &snapshot_report));
    defer freeRawBuffer(snapshot_report.ptr, snapshot_report.len);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_report.ptr.?[0..snapshot_report.len], "\"tail_bytes\":4") != null);

    var snapshot_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(snapshot_path, &snapshot_handle));
    defer antfly_db_close(snapshot_handle);

    var snapshot_check: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_check_json(snapshot_handle, &snapshot_check));
    defer freeRawBuffer(snapshot_check.ptr, snapshot_check.len);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_check.ptr.?[0..snapshot_check.len], "\"valid\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_check.ptr.?[0..snapshot_check.len], "\"tail_bytes\":0") != null);

    var snapshot_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(snapshot_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &snapshot_lookup));
    defer freeRawBuffer(snapshot_lookup.ptr, snapshot_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_lookup.ptr.?[0..snapshot_lookup.len], "\"second\"") != null);

    var invalid_snapshot_file_report: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_file_json(src_path, invalid_snapshot_file_path, false, &invalid_snapshot_file_report));
    try std.testing.expect(invalid_snapshot_file_report.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), invalid_snapshot_file_report.len);

    var snapshot_file_report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_copy_stable_snapshot_file_json(src_path, snapshot_file_path, false, &snapshot_file_report));
    defer freeRawBuffer(snapshot_file_report.ptr, snapshot_file_report.len);
    if (std.mem.indexOf(u8, snapshot_file_report.ptr.?[0..snapshot_file_report.len], "\"tail_bytes\":4") == null)
        std.debug.print("stable snapshot file report: {s}\n", .{snapshot_file_report.ptr.?[0..snapshot_file_report.len]});
    try std.testing.expect(std.mem.indexOf(u8, snapshot_file_report.ptr.?[0..snapshot_file_report.len], "\"tail_bytes\":4") != null);
    var snapshot_file_existing_report: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_lite_copy_stable_snapshot_file_json(src_path, snapshot_file_path, false, &snapshot_file_existing_report));
    try std.testing.expect(snapshot_file_existing_report.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), snapshot_file_existing_report.len);

    var snapshot_file_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(snapshot_file_path, &snapshot_file_handle));
    defer antfly_db_close(snapshot_file_handle);
    var snapshot_file_check: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_check_json(snapshot_file_handle, &snapshot_file_check));
    defer freeRawBuffer(snapshot_file_check.ptr, snapshot_file_check.len);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_file_check.ptr.?[0..snapshot_file_check.len], "\"valid\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_file_check.ptr.?[0..snapshot_file_check.len], "\"tail_bytes\":0") != null);
    var snapshot_file_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(snapshot_file_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &snapshot_file_lookup));
    defer freeRawBuffer(snapshot_file_lookup.ptr, snapshot_file_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, snapshot_file_lookup.ptr.?[0..snapshot_file_lookup.len], "\"second\"") != null);

    var compacted: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_compact_json(src_handle, &compacted));
    defer freeRawBuffer(compacted.ptr, compacted.len);
    try std.testing.expect(std.mem.indexOf(u8, compacted.ptr.?[0..compacted.len], "\"compacted\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, compacted.ptr.?[0..compacted.len], "\"vacuum\":") != null);

    var vacuumed: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_vacuum_json(src_handle, &vacuumed));
    defer freeRawBuffer(vacuumed.ptr, vacuumed.len);
    try std.testing.expect(std.mem.indexOf(u8, vacuumed.ptr.?[0..vacuumed.len], "\"reclaimed_bytes\":") != null);

    var backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(src_handle, &backup));
    defer freeRawBuffer(backup.ptr, backup.len);
    try std.testing.expect(backup.len > 0);

    var exported_backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(src_handle, &exported_backup));
    defer freeRawBuffer(exported_backup.ptr, exported_backup.len);
    try std.testing.expect(exported_backup.len > 0);

    var dst_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(dst_path, &dst_handle));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(dst_handle, .{
        .ptr = null,
        .len = 16,
    }));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(dst_handle, .{
        .ptr = null,
        .len = 16,
    }));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(dst_handle, .{
        .ptr = null,
        .len = 0,
    }));

    var bad_dst_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(bad_dst_path, &bad_dst_handle));
    defer antfly_db_close(bad_dst_handle);

    const target_writes = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:capi-import-target", .len = "doc:capi-import-target".len },
        .value = .{ .ptr = "{\"title\":\"target survives bad capi import\"}", .len = "{\"title\":\"target survives bad capi import\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(bad_dst_handle, &target_writes, target_writes.len, null, 0, 5_000, 0));

    var malformed = std.ArrayList(u8).empty;
    defer malformed.deinit(alloc);
    try backup_codec.writeHeader(&malformed, alloc, .{
        .format_version = backup_codec.format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @as([16]u8, @splat(0)),
        .table_count = 1,
        .shard_count = 1,
    });
    const malformed_doc_payload = [_]u8{ 1, 0, 0, 0 };
    try backup_codec.writeBlock(&malformed, alloc, .document_batch, &malformed_doc_payload);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(bad_dst_handle, .{
        .ptr = malformed.items.ptr,
        .len = malformed.items.len,
    }));

    var target_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(bad_dst_handle, .{
        .ptr = "doc:capi-import-target",
        .len = "doc:capi-import-target".len,
    }, &target_lookup));
    defer freeRawBuffer(target_lookup.ptr, target_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, target_lookup.ptr.?[0..target_lookup.len], "\"target survives bad capi import\"") != null);

    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(bad_dst_handle, .{
        .ptr = backup.ptr,
        .len = backup.len,
    }));

    var target_after_valid_rejected: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(bad_dst_handle, .{
        .ptr = "doc:capi-import-target",
        .len = "doc:capi-import-target".len,
    }, &target_after_valid_rejected));
    defer freeRawBuffer(target_after_valid_rejected.ptr, target_after_valid_rejected.len);
    try std.testing.expect(std.mem.indexOf(u8, target_after_valid_rejected.ptr.?[0..target_after_valid_rejected.len], "\"target survives bad capi import\"") != null);

    var schema_dst_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(schema_dst_path, &schema_dst_handle));
    defer antfly_db_close(schema_dst_handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(schema_dst_handle, .{
        .ptr = schema_json,
        .len = schema_json.len,
    }));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(schema_dst_handle, .{
        .ptr = backup.ptr,
        .len = backup.len,
    }));
    var schema_after_valid_rejected: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_schema_json(schema_dst_handle, &schema_after_valid_rejected));
    defer freeRawBuffer(schema_after_valid_rejected.ptr, schema_after_valid_rejected.len);
    try std.testing.expectEqualStrings(schema_json, schema_after_valid_rejected.ptr.?[0..schema_after_valid_rejected.len]);

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_import_backup(dst_handle, .{
        .ptr = exported_backup.ptr,
        .len = exported_backup.len,
    }));

    var lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(dst_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &lookup));
    defer freeRawBuffer(lookup.ptr, lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, lookup.ptr.?[0..lookup.len], "\"second\"") != null);

    antfly_db_close(dst_handle);
    dst_handle = null;

    var restore_report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_restore_backup_json(restore_path, &lite_restore_options, .{
        .ptr = backup.ptr,
        .len = backup.len,
    }, false, &restore_report));
    defer freeRawBuffer(restore_report.ptr, restore_report.len);
    try std.testing.expect(std.mem.indexOf(u8, restore_report.ptr.?[0..restore_report.len], "\"format\":\"aflite\"") != null);

    lite_restore_staging.failNextPublishedFileDirectorySyncForTest();
    antfly.test_error_logs.expectErrorLogs(1);
    var unknown_report: capi.Buffer = .{ .ptr = @constCast("stale".ptr), .len = "stale".len };
    try std.testing.expectEqual(capi.ErrorCode.outcome_unknown, antfly_restore_backup_json(restore_unknown_path, &lite_restore_options, .{
        .ptr = backup.ptr,
        .len = backup.len,
    }, false, &unknown_report));
    try std.testing.expect(unknown_report.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), unknown_report.len);

    // Publication already happened, so the destination must be inspectable
    // and a blind retry must be rejected rather than replacing it again.
    var unknown_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(restore_unknown_path, &unknown_handle));
    defer antfly_db_close(unknown_handle);
    var unknown_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(unknown_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &unknown_lookup));
    defer freeRawBuffer(unknown_lookup.ptr, unknown_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, unknown_lookup.ptr.?[0..unknown_lookup.len], "\"second\"") != null);
    var retry_report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_restore_backup_json(restore_unknown_path, &lite_restore_options, .{
        .ptr = backup.ptr,
        .len = backup.len,
    }, false, &retry_report));

    var restored_file_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(restore_path, &restored_file_handle));
    defer antfly_db_close(restored_file_handle);
    var restored_file_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(restored_file_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &restored_file_lookup));
    defer freeRawBuffer(restored_file_lookup.ptr, restored_file_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, restored_file_lookup.ptr.?[0..restored_file_lookup.len], "\"second\"") != null);

    var restore_alias_report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_restore_backup_json(restore_alias_path, &lite_restore_options, .{
        .ptr = exported_backup.ptr,
        .len = exported_backup.len,
    }, false, &restore_alias_report));
    defer freeRawBuffer(restore_alias_report.ptr, restore_alias_report.len);
    try std.testing.expect(std.mem.indexOf(u8, restore_alias_report.ptr.?[0..restore_alias_report.len], "\"format\":\"aflite\"") != null);

    var restored_alias_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(restore_alias_path, &restored_alias_handle));
    defer antfly_db_close(restored_alias_handle);
    var restored_alias_lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(restored_alias_handle, .{
        .ptr = "doc:capi-lite",
        .len = "doc:capi-lite".len,
    }, &restored_alias_lookup));
    defer freeRawBuffer(restored_alias_lookup.ptr, restored_alias_lookup.len);
    try std.testing.expect(std.mem.indexOf(u8, restored_alias_lookup.ptr.?[0..restored_alias_lookup.len], "\"second\"") != null);

    const locked_restore_tmp_path = try std.fmt.allocPrint(alloc, "{s}.restore-tmp.aflite", .{locked_restore_path});
    defer alloc.free(locked_restore_tmp_path);
    {
        var locked_restore = try antfly.lite.native.lockWriterPath(alloc, locked_restore_path);
        defer locked_restore.close();

        var locked_restore_report: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
        try std.testing.expectEqual(capi.ErrorCode.busy, antfly_restore_backup_json(locked_restore_path, &lite_restore_options, .{
            .ptr = backup.ptr,
            .len = backup.len,
        }, false, &locked_restore_report));
        try std.testing.expect(locked_restore_report.ptr == null);
        try std.testing.expectEqual(@as(usize, 0), locked_restore_report.len);
    }
    {
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        try std.testing.expect(!capiPathExists(io_impl.io(), locked_restore_path));
        try std.testing.expect(!capiPathExists(io_impl.io(), locked_restore_tmp_path));
    }

    var restore_existing: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_restore_backup_json(restore_path, &lite_restore_options, .{
        .ptr = backup.ptr,
        .len = backup.len,
    }, false, &restore_existing));
    try std.testing.expect(restore_existing.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), restore_existing.len);

    var malformed_restore_report: capi.Buffer = .{ .ptr = scratch[0..].ptr, .len = scratch.len };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_restore_backup_json(restore_malformed_path, &lite_restore_options, .{
        .ptr = malformed.items.ptr,
        .len = malformed.items.len,
    }, false, &malformed_restore_report));
    try std.testing.expect(malformed_restore_report.ptr == null);
    try std.testing.expectEqual(@as(usize, 0), malformed_restore_report.len);
    {
        var io_impl = std.Io.Threaded.init(alloc, .{});
        defer io_impl.deinit();
        try std.testing.expect(!capiPathExists(io_impl.io(), restore_malformed_path));
    }

    var readonly_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_readonly(dst_path, &readonly_handle));
    defer antfly_db_close(readonly_handle);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_batch(readonly_handle, &writes_a, 1, null, 0, 3_000, 0));
}

test "capi lite exposes hosted and status-only profiles" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-profiles");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var hosted_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create_hosted(path, &hosted_handle));
    defer if (hosted_handle != null) antfly_db_close(hosted_handle);

    var hosted_caps: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_capabilities_json(hosted_handle, &hosted_caps));
    defer freeRawBuffer(hosted_caps.ptr, hosted_caps.len);
    const hosted_caps_json = hosted_caps.ptr.?[0..hosted_caps.len];
    try std.testing.expect(std.mem.indexOf(u8, hosted_caps_json, "\"hosted_profile\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, hosted_caps_json, "\"manual_maintenance\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, hosted_caps_json, "\"background_enrichment_runtime\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, hosted_caps_json, "\"ttl_cleanup_runtime\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, hosted_caps_json, "\"transaction_recovery_runtime\":false") != null);

    // Creating a Lite database already provisions the default full-text
    // index, matching the server's behavior on table create.
    var initial_indexes: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_list_indexes_json(hosted_handle, &initial_indexes));
    defer freeRawBuffer(initial_indexes.ptr, initial_indexes.len);
    try std.testing.expect(std.mem.indexOf(u8, initial_indexes.ptr.?[0..initial_indexes.len], "\"full_text_index_v0\"") != null);

    const index_json =
        \\{"name":"full_text_index_v0","kind":"full_text","config_json":"{}"}
    ;
    // Reopening clients replay identical inline definitions. These admissions
    // must succeed without duplicating the index; conflicting configs remain
    // errors and must preserve the installed catalog.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(hosted_handle, .{
        .ptr = index_json,
        .len = index_json.len,
    }));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(hosted_handle, .{
        .ptr = index_json,
        .len = index_json.len,
    }));
    const conflicting_index_json =
        \\{"name":"full_text_index_v0","kind":"full_text","config_json":"{\"field\":\"title\"}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_add_index_json(hosted_handle, .{
        .ptr = conflicting_index_json,
        .len = conflicting_index_json.len,
    }));
    var replayed_indexes: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_list_indexes_json(hosted_handle, &replayed_indexes));
    defer freeRawBuffer(replayed_indexes.ptr, replayed_indexes.len);
    try std.testing.expectEqualStrings(initial_indexes.ptr.?[0..initial_indexes.len], replayed_indexes.ptr.?[0..replayed_indexes.len]);

    const writes = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:capi-lite-profile", .len = "doc:capi-lite-profile".len },
        .value = .{ .ptr = "{\"title\":\"hosted\"}", .len = "{\"title\":\"hosted\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(hosted_handle, &writes, writes.len, null, 0, 1_000, 0));

    var pending_before: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_pending_work_stats_json(hosted_handle, &pending_before));
    defer freeRawBuffer(pending_before.ptr, pending_before.len);
    try std.testing.expect(std.mem.indexOf(u8, pending_before.ptr.?[0..pending_before.len], "\"has_async_indexes\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, pending_before.ptr.?[0..pending_before.len], "\"derived_target_sequence\":") != null);

    var idle_after: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle_json(hosted_handle, &idle_after));
    defer freeRawBuffer(idle_after.ptr, idle_after.len);
    try std.testing.expect(std.mem.indexOf(u8, idle_after.ptr.?[0..idle_after.len], "\"text_merge\"") != null);

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(hosted_handle));

    const hosted_query =
        \\{"full_text_search":{"match":{"field":"title","text":"hosted"}},"limit":1}
    ;
    var hosted_search: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(hosted_handle, .{
        .ptr = hosted_query,
        .len = hosted_query.len,
    }, &hosted_search));
    defer freeRawBuffer(hosted_search.ptr, hosted_search.len);
    try std.testing.expect(std.mem.indexOf(u8, hosted_search.ptr.?[0..hosted_search.len], "\"doc:capi-lite-profile\"") != null);

    antfly_db_close(hosted_handle);
    hosted_handle = null;

    var status_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_status_only(path, &status_handle));
    defer antfly_db_close(status_handle);

    var status_caps: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_capabilities_json(status_handle, &status_caps));
    defer freeRawBuffer(status_caps.ptr, status_caps.len);
    const status_caps_json = status_caps.ptr.?[0..status_caps.len];
    try std.testing.expect(std.mem.indexOf(u8, status_caps_json, "\"hosted_profile\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_caps_json, "\"manual_maintenance\":false") != null);

    var stats: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_stats_json(status_handle, &stats));
    defer freeRawBuffer(stats.ptr, stats.len);
    try std.testing.expect(std.mem.indexOf(u8, stats.ptr.?[0..stats.len], "\"doc_count\":") != null);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_batch(status_handle, &writes, writes.len, null, 0, 2_000, 0));
}

test "capi directory restore coordinates with open handles and publishes atomically" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const io = handleLockIo();
    const src_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-dir-restore-src");
    defer alloc.free(src_path);
    const dest_path = try tempTestPath(alloc, test_tmp.path(), "capi-dir-restore-dest");
    defer alloc.free(dest_path);
    cleanupTestFile(src_path);
    defer cleanupTestFile(src_path);
    cleanupTestDir(dest_path);
    defer cleanupTestDir(dest_path);

    // Two backups with different contents.
    var src: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(src_path, &src));
    const first_writes = [_]capi.WriteIntent{.{ .key = .{ .ptr = "doc:v1", .len = 6 }, .value = .{ .ptr = "{\"v\":1}", .len = 7 } }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src, &first_writes, 1, null, 0, 1, 0));
    var first_backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(src, &first_backup));
    defer antfly_buffer_free(&first_backup);
    const second_writes = [_]capi.WriteIntent{.{ .key = .{ .ptr = "doc:v2", .len = 6 }, .value = .{ .ptr = "{\"v\":2}", .len = 7 } }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src, &second_writes, 1, null, 0, 2, 0));
    var second_backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(src, &second_backup));
    defer antfly_buffer_free(&second_backup);
    antfly_db_close(src);

    const directory = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory };
    var readonly = directory;
    readonly.open_mode = capi.open_mode_readonly;
    const first: capi.Slice = .{ .ptr = first_backup.ptr, .len = first_backup.len };
    const second: capi.Slice = .{ .ptr = second_backup.ptr, .len = second_backup.len };
    var report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_restore_backup_json(dest_path, &directory, first, false, &report));
    antfly_buffer_free(&report);

    // An open read-only handle blocks replacement, and keeps working.
    var reader: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dest_path, &readonly, &reader));
    try std.testing.expectEqual(capi.ErrorCode.busy, antfly_restore_backup_json(dest_path, &directory, second, true, &report));
    var lookup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(reader, .{ .ptr = "doc:v1", .len = 6 }, &lookup));
    antfly_buffer_free(&lookup);
    antfly_db_close(reader);

    // A database opened outside libantfly holds the same generation lease.
    {
        var direct = try db_mod.DB.open(alloc, dest_path, .{});
        defer direct.close();
        try std.testing.expectEqual(capi.ErrorCode.busy, antfly_restore_backup_json(dest_path, &directory, second, true, &report));
    }

    // While a restore holds the generation transition, opens are refused.
    {
        var transition = try db_mod.generation_lifecycle.beginProcessExclusiveWithIo(dest_path, io);
        defer transition.deinit();
        var blocked: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.busy, antfly_db_open_with_options(dest_path, &directory, &blocked));
        try std.testing.expect(blocked == null);
    }

    // With no handles open, replacement publishes the new database.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_restore_backup_json(dest_path, &directory, second, true, &report));
    antfly_buffer_free(&report);
    var restored: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dest_path, &readonly, &restored));
    defer antfly_db_close(restored);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(restored, .{ .ptr = "doc:v2", .len = 6 }, &lookup));
    antfly_buffer_free(&lookup);

    // No staging or displaced directory is left beside the destination.
    const parent = std.fs.path.dirname(dest_path).?;
    const prefix = try std.fmt.allocPrint(alloc, "{s}.restore-", .{std.fs.path.basename(dest_path)});
    defer alloc.free(prefix);
    var dir = try std.Io.Dir.cwd().openDir(io, parent, .{ .iterate = true });
    defer dir.close(io);
    var it = dir.iterate();
    while (try it.next(io)) |entry| {
        if (std.mem.startsWith(u8, entry.name, prefix)) {
            std.debug.print("unexpected restore sibling left behind: {s}\n", .{entry.name});
            return error.TestUnexpectedResult;
        }
    }
}

test "capi directory restore publishes with derived work drained" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const src_path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-dir-restore-drain-src");
    defer alloc.free(src_path);
    const dest_path = try tempTestPath(alloc, test_tmp.path(), "capi-dir-restore-drain-dest");
    defer alloc.free(dest_path);
    cleanupTestFile(src_path);
    defer cleanupTestFile(src_path);
    cleanupTestDir(dest_path);
    defer cleanupTestDir(dest_path);

    var src: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(src_path, &src));
    const writes = [_]capi.WriteIntent{.{ .key = .{ .ptr = "doc:fox", .len = 7 }, .value = .{ .ptr = "{\"body\":\"the quick brown fox\"}", .len = 30 } }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src, &writes, 1, null, 0, 1, 0));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(src));
    var backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(src, &backup));
    defer antfly_buffer_free(&backup);
    antfly_db_close(src);

    const directory = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory };
    var report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_restore_backup_json(dest_path, &directory, .{ .ptr = backup.ptr, .len = backup.len }, false, &report));
    antfly_buffer_free(&report);

    // A read-only handle runs no derived work of its own, so the published
    // directory must already carry complete index results.
    var readonly = directory;
    readonly.open_mode = capi.open_mode_readonly;
    var restored: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dest_path, &readonly, &restored));
    defer antfly_db_close(restored);
    const request = "{\"full_text_search\":{\"match\":{\"field\":\"body\",\"text\":\"quick fox\"}},\"limit\":5}";
    var result: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(restored, .{ .ptr = request.ptr, .len = request.len }, &result));
    defer antfly_buffer_free(&result);
    const hits = result.ptr.?[0..result.len];
    if (std.mem.indexOf(u8, hits, "doc:fox") == null) {
        std.debug.print("restored directory search missed doc:fox: {s}\n", .{hits});
        return error.TestUnexpectedResult;
    }
}

test "capi handle ids are safe to use after close and across slot reuse" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path_a = try tempTestAflitePath(alloc, test_tmp.path(), "capi-handle-id-a");
    defer alloc.free(path_a);
    const path_b = try tempTestAflitePath(alloc, test_tmp.path(), "capi-handle-id-b");
    defer alloc.free(path_b);
    cleanupTestFile(path_a);
    defer cleanupTestFile(path_a);
    cleanupTestFile(path_b);
    defer cleanupTestFile(path_b);

    var a: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path_a, &a));
    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(a, &out));
    antfly_buffer_free(&out);

    antfly_db_close(a);
    // Use after close and repeated close are defined: no access to freed memory.
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_status_json(a, &out));
    antfly_db_close(a);

    // The next handle reuses the freed slot under a new generation, so the
    // stale id neither matches it nor closes it.
    var b: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path_b, &b));
    defer antfly_db_close(b);
    try std.testing.expect(a != b);
    try std.testing.expectEqual(handle_registry.decode(a).?.index, handle_registry.decode(b).?.index);
    if (HandleRegistry.reserve_address_space) {
        // Ids are addresses in the reservation, so bindings can keep them in
        // pointer-typed fields that a garbage collector inspects.
        const base = handle_registry.base.load(.acquire);
        try std.testing.expect(base >= 4096);
        try std.testing.expect(@intFromPtr(b) >= base);
        try std.testing.expectEqual(@as(usize, 0), @intFromPtr(b) % 8);
    }
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_status_json(a, &out));
    antfly_db_close(a);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(b, &out));
    antfly_buffer_free(&out);

    // Values that were never issued fail cleanly too.
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_status_json(null, &out));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_status_json(@ptrFromInt(0x7fff_0000), &out));
}

test "capi handle registry retires a slot instead of wrapping its generation" {
    var first = Handle{ .alloc = std.testing.allocator, .db = undefined };
    var second = Handle{ .alloc = std.testing.allocator, .db = undefined };
    var third = Handle{ .alloc = std.testing.allocator, .db = undefined };

    // Put a slot at the front of the free list, then move it to the last
    // generation an id can encode.
    const first_id = try registerTestHandle(&first);
    const index = handle_registry.decode(first_id).?.index;
    unregisterTestHandle(first_id);
    const slot = handle_registry.slotFor(index).?;
    const last_generation = handle_registry.generationMask();
    slot.state.store(last_generation << 1, .release);

    const second_id = try registerTestHandle(&second);
    try std.testing.expectEqual(index, handle_registry.decode(second_id).?.index);
    try std.testing.expectEqual(last_generation, handle_registry.decode(second_id).?.generation);
    unregisterTestHandle(second_id);

    // Retired: still claimed, unusable by any id, and never handed out again.
    try std.testing.expectEqual(last_generation << 1 | 1, slot.state.load(.acquire));
    try std.testing.expect(asHandle(second_id) == null);
    try std.testing.expect(enterHandle(second_id, .read) == null);
    unregisterTestHandle(second_id);
    const third_id = try registerTestHandle(&third);
    defer unregisterTestHandle(third_id);
    try std.testing.expect(handle_registry.decode(third_id).?.index != index);
    const wrapped = handle_registry.encode(.{ .index = index, .generation = 0 });
    try std.testing.expect(enterHandle(wrapped, .read) == null);
}

test "capi concurrent calls and closes on one handle never touch freed memory" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-handle-close-race");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));

    const Worker = struct {
        fn call(id: ?*anyopaque, unexpected: *std.atomic.Value(u32)) void {
            while (true) {
                var out: capi.Buffer = .{};
                switch (antfly_db_status_json(id, &out)) {
                    .ok => antfly_buffer_free(&out),
                    .invalid_argument => return,
                    else => {
                        _ = unexpected.fetchAdd(1, .monotonic);
                        return;
                    },
                }
            }
        }
        fn close(id: ?*anyopaque) void {
            antfly_db_close(id);
        }
    };

    var unexpected = std.atomic.Value(u32).init(0);
    const spawn_config: std.Thread.SpawnConfig = .{ .stack_size = capi_min_thread_stack_size };
    var callers: [6]std.Thread = undefined;
    for (&callers) |*t| t.* = try std.Thread.spawn(spawn_config, Worker.call, .{ handle, &unexpected });
    std.Io.sleep(std.testing.io, .fromMilliseconds(20), .awake) catch {};
    const closer_a = try std.Thread.spawn(spawn_config, Worker.close, .{handle});
    const closer_b = try std.Thread.spawn(spawn_config, Worker.close, .{handle});
    closer_a.join();
    closer_b.join();
    for (callers) |t| t.join();
    try std.testing.expectEqual(@as(u32, 0), unexpected.load(.monotonic));
}

test "capi text and dense searches succeed while writes commit" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-search-during-writes");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer antfly_db_close(handle);
    const dense_index =
        \\{"name":"dv_v1","kind":"dense_vector","config_json":"{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\",\"external\":true}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .{ .ptr = dense_index, .len = dense_index.len }));

    const Writer = struct {
        fn run(id: ?*anyopaque, stop: *std.atomic.Value(bool), failures: *std.atomic.Value(u32)) void {
            var ts: u64 = 1;
            var key_buf: [32]u8 = undefined;
            while (!stop.load(.acquire)) : (ts += 1) {
                const key = std.fmt.bufPrint(&key_buf, "doc:{d}", .{ts}) catch unreachable;
                const value =
                    \\{"body":"searchable writes","_embeddings":{"dv_v1":[1.0,0.0]}}
                ;
                const writes = [_]capi.WriteIntent{.{
                    .key = .{ .ptr = key.ptr, .len = key.len },
                    .value = .{ .ptr = value, .len = value.len },
                    .is_delete = false,
                }};
                if (antfly_db_batch(id, &writes, writes.len, null, 0, ts, 0) != .ok) _ = failures.fetchAdd(1, .monotonic);
            }
        }
    };

    var stop = std.atomic.Value(bool).init(false);
    var write_failures = std.atomic.Value(u32).init(0);
    const writer = try std.Thread.spawn(.{ .stack_size = capi_min_thread_stack_size }, Writer.run, .{ handle, &stop, &write_failures });
    defer writer.join();
    defer stop.store(true, .release);

    // Every search stamps an identity generation that a concurrent commit
    // can invalidate; unpinned reads must restamp rather than fail.
    const vector = [_]f32{ 1.0, 0.0 };
    for (0..200) |_| {
        var text_result: capi.DenseSearchResult = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_text_match(
            handle,
            .{},
            .{ .ptr = "body", .len = 4 },
            .{ .ptr = "searchable", .len = 10 },
            5,
            0,
            &text_result,
        ));
        antfly_dense_search_result_free(&text_result);
        var dense_result: capi.PackedDenseSearchResult = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_dense(
            handle,
            .{ .ptr = "dv_v1", .len = 5 },
            &vector,
            vector.len,
            1,
            1,
            0,
            &dense_result,
        ));
        antfly_packed_dense_search_result_free(&dense_result);
    }
    stop.store(true, .release);
    try std.testing.expectEqual(@as(u32, 0), write_failures.load(.monotonic));
}

test "capi lite open options validate and configure ttl cleanup" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-open-options");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    try std.testing.expectEqual(@as(u32, @intCast(@sizeOf(capi.OpenOptions))), antfly_open_options_size());
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_open_options_init(null));

    var generic_defaults = capi.OpenOptions{
        .abi_size = 0,
        .storage_kind = 99,
        .open_mode = 99,
        .profile = 99,
        .flags = std.math.maxInt(u32),
        .reserved0 = 1,
        .inference_host_budget_mb = 1,
        .busy_timeout_ms = 1,
        .reserved = @splat(1),
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&generic_defaults));
    try std.testing.expectEqual(@as(u32, @sizeOf(capi.OpenOptions)), generic_defaults.abi_size);
    try std.testing.expectEqual(capi.storage_kind_directory, generic_defaults.storage_kind);
    try std.testing.expectEqual(capi.open_mode_writer, generic_defaults.open_mode);
    try std.testing.expectEqual(capi.profile_native, generic_defaults.profile);
    try std.testing.expectEqual(@as(u32, 0), generic_defaults.flags);
    try std.testing.expectEqual(@as(u32, 0), generic_defaults.reserved0);
    try std.testing.expectEqual(@as(u32, 0), generic_defaults.inference_host_budget_mb);
    try std.testing.expectEqual(@as(u64, 0), generic_defaults.busy_timeout_ms);
    for (generic_defaults.reserved) |word| try std.testing.expectEqual(@as(u64, 0), word);

    // Lite opens use the same options with the Lite storage kind.
    var defaults = generic_defaults;
    defaults.storage_kind = capi.storage_kind_lite;

    var default_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &defaults, &default_handle));
    antfly_db_close(default_handle);
    default_handle = null;

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &defaults, &default_handle));
    antfly_db_close(default_handle);
    default_handle = null;
    cleanupTestFile(path);

    var prefix_lite_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @offsetOf(capi.OpenOptions, "flags"),
        .open_mode = capi.open_mode_readonly,
        .profile = capi.profile_native,
        .flags = std.math.maxInt(u32),
        .reserved = @splat(1),
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &defaults, &default_handle));
    antfly_db_close(default_handle);
    default_handle = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &prefix_lite_options, &default_handle));
    antfly_db_close(default_handle);
    default_handle = null;
    cleanupTestFile(path);

    var generic_lite_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &generic_lite_options, &default_handle));
    antfly_db_close(default_handle);
    default_handle = null;
    generic_lite_options.open_mode = capi.open_mode_readonly;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &generic_lite_options, &default_handle));
    antfly_db_close(default_handle);
    default_handle = null;
    cleanupTestFile(path);

    const dir_path = try tempTestPath(alloc, test_tmp.path(), "capi-generic-directory-open");
    defer alloc.free(dir_path);
    cleanupTestDir(dir_path);
    defer cleanupTestDir(dir_path);
    var directory_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_create_with_options(dir_path, &generic_defaults, &directory_handle));
    try std.testing.expectEqual(@as(?*anyopaque, null), directory_handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dir_path, &generic_defaults, &directory_handle));
    const generic_writes = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:generic", .len = "doc:generic".len },
        .value = .{ .ptr = "{\"title\":\"generic\"}", .len = "{\"title\":\"generic\"}".len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(directory_handle, &generic_writes, generic_writes.len, null, 0, 1_000, 0));
    antfly_db_close(directory_handle);
    directory_handle = null;
    var generic_readonly = capi.OpenOptions{
        .storage_kind = capi.storage_kind_directory,
        .open_mode = capi.open_mode_readonly,
    };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dir_path, &generic_readonly, &directory_handle));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_batch(directory_handle, &generic_writes, generic_writes.len, null, 0, 2_000, 0));
    antfly_db_close(directory_handle);
    directory_handle = null;

    var sentinel: u8 = 0;
    var invalid_handle: ?*anyopaque = &sentinel;
    var invalid_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .open_mode = 99,
    };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_options(path, &invalid_options, &invalid_handle));
    try std.testing.expect(invalid_handle == null);

    var hosted_ttl_handle: ?*anyopaque = &sentinel;
    var hosted_ttl_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .profile = capi.profile_hosted,
        .flags = capi.open_flag_ttl_cleanup,
        .ttl_cleanup_enabled = true,
    };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_options(path, &hosted_ttl_options, &hosted_ttl_handle));
    try std.testing.expect(hosted_ttl_handle == null);

    var hosted_generated_replay_handle: ?*anyopaque = &sentinel;
    var hosted_generated_replay_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .profile = capi.profile_hosted,
        .flags = capi.open_flag_generated_enrichment_replay,
    };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_options(path, &hosted_generated_replay_options, &hosted_generated_replay_handle));
    try std.testing.expect(hosted_generated_replay_handle == null);

    const owner_id = "capi-ttl-owner";
    var open_options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_no_sync | capi.open_flag_ttl_cleanup,
        .ttl_cleanup_enabled = true,
        .ttl_cleanup_lease_owned = true,
        .ttl_cleanup_batch_size = 8,
        .ttl_cleanup_owner_id = .{ .ptr = owner_id, .len = owner_id.len },
        .ttl_cleanup_lease_ttl_ms = 250,
        .ttl_cleanup_interval_ms = 10,
        .ttl_cleanup_grace_period_ns = 1,
    };

    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &open_options, &handle));
    defer antfly_db_close(handle);

    const schema_json =
        \\{"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"expires_at":{"type":"datetime"},"title":{"type":"text"}}}}},"ttl":{"field":"expires_at","duration":"1ns"}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .{
        .ptr = schema_json,
        .len = schema_json.len,
    }));

    const doc_json = "{\"title\":\"gone\",\"expires_at\":1}";
    const writes = [_]capi.WriteIntent{.{
        .key = .{ .ptr = "doc:expired", .len = "doc:expired".len },
        .value = .{ .ptr = doc_json, .len = doc_json.len },
        .is_delete = false,
    }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(handle, &writes, writes.len, null, 0, 1, 0));

    var stats: capi.Buffer = .{};
    var attempts: usize = 0;
    while (attempts < 200) : (attempts += 1) {
        freeRawBuffer(stats.ptr, stats.len);
        stats = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_stats_json(handle, &stats));
        const stats_json = stats.ptr.?[0..stats.len];
        if (std.mem.indexOf(u8, stats_json, "\"enabled\":true") != null and
            std.mem.indexOf(u8, stats_json, "\"lease_owned\":true") != null and
            std.mem.indexOf(u8, stats_json, "\"deleted_docs\":1") != null and
            std.mem.indexOf(u8, stats_json, "\"scanned_timestamps\":1") != null)
        {
            break;
        }
        antfly.platform_clock.Clock.real().sleepMs(10);
    }
    defer freeRawBuffer(stats.ptr, stats.len);
    if (attempts == 200) std.debug.print("\nTTL cleanup did not converge: {s}\n", .{stats.ptr.?[0..stats.len]});
    try std.testing.expect(attempts < 200);
}

test "capi execute graph queries honors identity read generation" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-execute-graph-generation");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    cleanupTestDir(path);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer cleanupTestDir(path);
    defer antfly_db_close(handle_ptr);

    const handle = asHandle(handle_ptr).?;
    try handle.db.addIndex(.{
        .name = "gr_v1",
        .kind = .graph,
        .config_json = "{}",
    });
    try handle.db.batch(.{
        .writes = &.{
            .{ .key = "n:a", .value = "{\"title\":\"A\",\"_edges\":{\"gr_v1\":{\"links\":[{\"target\":\"n:b\"}]}}}" },
            .{ .key = "n:b", .value = "{\"title\":\"B\"}" },
        },
        .sync_level = .full_index,
    });

    const missing_generation_request =
        \\{"graph_queries":[{"name":"neighbors","type":"neighbors","index_name":"gr_v1","start_nodes":{"result_ref":"seed"},"edge_types":["links"]}],"named_sets":[{"name":"seed","hit_ids_b64":["bjph"]}],"limit":10}
    ;
    var missing_generation_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_execute_graph_queries_json(
        handle_ptr,
        .{ .ptr = missing_generation_request.ptr, .len = missing_generation_request.len },
        &missing_generation_out,
    ));

    const current_generation = handle.db.core.nextDerivedSequence();
    const request = try std.fmt.allocPrint(alloc,
        \\{{"identity_read_generation":{d},"graph_queries":[{{"name":"neighbors","type":"neighbors","index_name":"gr_v1","start_nodes":{{"result_ref":"seed"}},"edge_types":["links"]}}],"named_sets":[{{"name":"seed","hit_ids_b64":["bjph"]}}],"limit":10}}
    , .{current_generation});
    defer alloc.free(request);
    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_execute_graph_queries_json(
        handle_ptr,
        .{ .ptr = request.ptr, .len = request.len },
        &out,
    ));
    defer freeRawBuffer(out.ptr, out.len);
    try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "\"key_b64\":\"bjpi\"") != null);
    var parsed_out = try std.json.parseFromSlice(std.json.Value, alloc, out.ptr.?[0..out.len], .{});
    defer parsed_out.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(current_generation)), parsed_out.value.array.items[0].object.get("identity_read_generation").?.integer);

    const stale_generation = handle.db.core.nextDerivedSequence() -| 1;
    const stale_request = try std.fmt.allocPrint(alloc,
        \\{{"identity_read_generation":{d},"graph_queries":[{{"name":"neighbors","type":"neighbors","index_name":"gr_v1","start_nodes":{{"result_ref":"seed"}},"edge_types":["links"]}}],"named_sets":[{{"name":"seed","hit_ids_b64":["bjph"]}}],"limit":10}}
    , .{stale_generation});
    defer alloc.free(stale_request);
    var stale_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_execute_graph_queries_json(
        handle_ptr,
        .{ .ptr = stale_request.ptr, .len = stale_request.len },
        &stale_out,
    ));
}

test "capi search rejects stale identity generation before readable lease hook" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-stale-generation-before-lease");
    defer alloc.free(path);

    cleanupTestDir(path);

    const Recorder = struct {
        count: usize = 0,

        fn callback(
            ctx: ?*anyopaque,
            _: u64,
            _: ?[*]const u8,
            _: usize,
        ) callconv(.c) capi.ErrorCode {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.count += 1;
            return .ok;
        }
    };

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
    };
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }

    try handle.db.addIndex(.{
        .name = "dv_v1",
        .kind = .dense_vector,
        .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}",
    });
    try handle.db.batch(.{
        .writes = &.{.{
            .key = "doc:a",
            .value = "{\"embedding\":[1,0],\"title\":\"alpha\"}",
        }},
    });

    var recorder = Recorder{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_readable_lease_hook(
        handle_id,
        42,
        &recorder,
        &Recorder.callback,
    ));

    const stale_generation = handle.db.core.nextDerivedSequence() -| 1;
    const request = try std.fmt.allocPrint(alloc,
        \\{{"mode":"dense","index_name":"dv_v1","vector":[1,0],"k":1,"limit":1,"identity_read_generation":{d}}}
    , .{stale_generation});
    defer alloc.free(request);

    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_search_json(
        handle_id,
        .{ .ptr = request.ptr, .len = request.len },
        &out,
    ));
    try std.testing.expectEqual(@as(usize, 0), recorder.count);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_readable_lease_hook(
        handle_id,
        0,
        null,
        null,
    ));
}

test "capi search json computes aggregations over named relations" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-search-relation-aggregations");
    defer alloc.free(path);
    cleanupTestDir(path);

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
    };
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }
    try handle.db.addIndex(.{ .name = "dv_v1", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\",\"external\":true}" });
    try handle.db.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{}" });
    try handle.db.batch(.{ .writes = &.{
        .{ .key = "doc:a", .value = "{\"_embeddings\":{\"dv_v1\":[1,0]},\"title\":\"alpha\",\"tag\":\"x\"}" },
        .{ .key = "doc:b", .value = "{\"_embeddings\":{\"dv_v1\":[0.9,0.1]},\"title\":\"alpha beta\",\"tag\":\"y\"}" },
        .{ .key = "doc:c", .value = "{\"_embeddings\":{\"dv_v1\":[0,1]},\"title\":\"gamma\",\"tag\":\"y\"}" },
    }, .sync_level = .full_index });

    const legacy =
        \\{"mode":"full_text","index_name":"ft_v1","limit":1,"aggregations":[{"name":"all","type":"count","field":""}]}
    ;
    var legacy_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(handle_id, .fromSlice(legacy), &legacy_out));
    defer freeRawBuffer(legacy_out.ptr, legacy_out.len);
    const legacy_response = try std.json.parseFromSlice(std.json.Value, alloc, legacy_out.ptr.?[0..legacy_out.len], .{});
    defer legacy_response.deinit();
    try std.testing.expectEqualStrings("3", legacy_response.value.object.get("aggregations").?.array.items[0].object.get("value_json").?.string);

    try std.testing.expect(try requestLooksLikePublicQueryJson(alloc, "{\"vector\":[1,0]}"));
    try std.testing.expect(try requestLooksLikePublicQueryJson(alloc, "{\"text\":\"mode\"}"));
    try std.testing.expect(!try requestLooksLikePublicQueryJson(alloc, "{\"text\":\"query\",\"mode\":\"full_text\"}"));

    // Ordinary aggregations count every match; `from` reads one relation.
    const request =
        \\{"retrievers":{"text":{"text":{"index":"ft_v1","query":{"match":{"field":"title","text":"alpha"}}}},
        \\ "vec":{"semantic":{"index":"dv_v1","vector":[1,0],"k":3}}},
        \\ "fusion":{"window_size":3},
        \\ "aggregations":{"all":{"type":"terms","field":"tag"},
        \\   "page":{"type":"terms","field":"tag","from":"$hits"},
        \\   "semantic":{"type":"terms","field":"tag","from":"$retrievers.vec"},
        \\   "lexical":{"type":"terms","field":"tag","from":"$retrievers.text"}},
        \\ "limit":1}
    ;
    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(handle_id, .{ .ptr = request.ptr, .len = request.len }, &out));
    defer freeRawBuffer(out.ptr, out.len);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, out.ptr.?[0..out.len], .{});
    defer parsed.deinit();
    const response = parsed.value.object.get("responses").?.array.items[0].object;
    const aggregations = response.get("aggregations").?.object;
    const Count = struct {
        fn total(value: std.json.Value) i64 {
            var sum: i64 = 0;
            const buckets = value.object.get("buckets") orelse return 0;
            for (buckets.array.items) |bucket| sum += bucket.object.get("doc_count").?.integer;
            return sum;
        }
    };
    try std.testing.expectEqual(@as(i64, 1), Count.total(aggregations.get("page").?));
    try std.testing.expectEqual(@as(i64, 3), Count.total(aggregations.get("semantic").?));
    // Each list keeps the fusion window, so the text list holds both "alpha"
    // documents while the page holds one.
    try std.testing.expectEqual(@as(i64, 2), Count.total(aggregations.get("lexical").?));
    try std.testing.expectEqual(@as(i64, 3), Count.total(aggregations.get("all").?));
}

test "capi Lite binds an unnamed semantic index like the server" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-lite-index-selection");
    defer alloc.free(path);
    cleanupTestDir(path);
    var handle = Handle{ .alloc = alloc, .db = try db_mod.DB.open(alloc, path, .{}) };
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }
    var resolver_state = LiteSemanticResolver{ .handle = &handle };
    defer resolver_state.deinit();
    const resolver = resolver_state.resolver();
    const bind = resolver.vtable.bind_index_aliases.?;
    const vector_request = "{\"indexes\":[\"$auto/index\"],\"embeddings\":{\"$auto/index\":[1,0]}}";
    try std.testing.expectError(error.SemanticIndexRequired, bind(resolver.ptr, alloc, "t", vector_request));
    try handle.db.addIndex(.{ .name = "first", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}" });
    // A request that names its index is left alone.
    try std.testing.expect(try bind(resolver.ptr, alloc, "t", "{\"indexes\":[\"first\"]}") == null);
    const bound = (try bind(resolver.ptr, alloc, "t", vector_request)).?;
    defer bound.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, bound.body, "\"first\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, bound.body, "$auto/index") == null);
    // A raw vector index has no embedder, so query text has nothing to bind.
    try std.testing.expectError(error.SemanticIndexRequired, bind(resolver.ptr, alloc, "t", "{\"indexes\":[\"$auto/index\"],\"semantic_search\":\"raft\"}"));
    try handle.db.addIndex(.{ .name = "second", .kind = .dense_vector, .config_json = "{\"field\":\"other\",\"dims\":2,\"metric\":\"l2_squared\"}" });
    try std.testing.expectError(error.AmbiguousSemanticIndex, bind(resolver.ptr, alloc, "t", vector_request));
    try std.testing.expectEqualStrings("first, second", resolver_state.candidates.items);
}

test "capi search json returns stamped identity generation" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-search-generation-response");
    defer alloc.free(path);

    cleanupTestDir(path);

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
    };
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }

    // Evaluation must fail before either the Lite fallback or linked storage
    // path can return an unfiltered public result.
    const evaluated_query = "{\"full_text_search\":{\"match_all\":{}},\"evaluate\":{\"scope\":\"candidates\",\"candidate_count\":2,\"compute\":{\"x\":{\"literal\":1}},\"where\":{\"eq\":[{\"literal\":1},{\"literal\":0}]}}}";
    var rejected: capi.Buffer = .{};
    try std.testing.expectEqual(capi.mapError(error.UnsupportedQueryRequest), antfly_db_search_json(
        handle_id,
        .{ .ptr = evaluated_query.ptr, .len = evaluated_query.len },
        &rejected,
    ));
    try std.testing.expect(rejected.ptr == null);

    // Reranking and pruning also run only after a coordinator merge. Without
    // one, storage would return the widened candidate window unranked.
    for ([_][]const u8{
        "{\"full_text_search\":{\"match_all\":{}},\"limit\":1,\"reranker\":{\"provider\":\"antfly\",\"field\":\"title\",\"candidate_count\":8}}",
        "{\"full_text_search\":{\"match_all\":{}},\"limit\":1,\"pruner\":{\"min_score_ratio\":0.5}}",
    }) |stage_query| {
        var stage_rejected: capi.Buffer = .{};
        try std.testing.expectEqual(capi.mapError(error.UnsupportedQueryRequest), antfly_db_search_json(
            handle_id,
            .{ .ptr = stage_query.ptr, .len = stage_query.len },
            &stage_rejected,
        ));
        try std.testing.expect(stage_rejected.ptr == null);
    }

    try handle.db.addIndex(.{
        .name = "dv_v1",
        .kind = .dense_vector,
        .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}",
    });
    try handle.db.addIndex(.{
        .name = "ft_v1",
        .kind = .full_text,
        .config_json = "{}",
    });
    try handle.db.batch(.{
        .writes = &.{.{
            .key = "doc:a",
            .value = "{\"embedding\":[1,0],\"title\":\"alpha\"}",
        }},
    });

    const current_generation = handle.db.core.nextDerivedSequence();
    const search_req =
        "{\"mode\":\"dense\",\"index_name\":\"dv_v1\",\"vector\":[1,0],\"k\":1,\"limit\":1,\"offset\":0,\"include_stored\":false}";
    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(
        handle_id,
        .{ .ptr = search_req.ptr, .len = search_req.len },
        &out,
    ));
    defer freeRawBuffer(out.ptr, out.len);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, out.ptr.?[0..out.len], .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, @intCast(current_generation)), parsed.value.object.get("identity_read_generation").?.integer);
    try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "doc_ordinal") == null);
    try std.testing.expect(std.mem.indexOf(u8, out.ptr.?[0..out.len], "ordinal") == null);

    var packed_result: capi.PackedDenseSearchResult = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_dense(
        handle_id,
        .{ .ptr = "dv_v1".ptr, .len = "dv_v1".len },
        (&[_]f32{ 1.0, 0.0 }).ptr,
        2,
        1,
        1,
        0,
        &packed_result,
    ));
    defer antfly_packed_dense_search_result_free(&packed_result);
    try std.testing.expectEqual(current_generation, packed_result.identity_read_generation);

    var text_result: capi.DenseSearchResult = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_text_match(
        handle_id,
        .{ .ptr = "ft_v1".ptr, .len = "ft_v1".len },
        .{ .ptr = "title".ptr, .len = "title".len },
        .{ .ptr = "alpha".ptr, .len = "alpha".len },
        1,
        0,
        &text_result,
    ));
    defer antfly_dense_search_result_free(&text_result);
    try std.testing.expectEqual(current_generation, text_result.identity_read_generation);

    const hits_request =
        "{\"mode\":\"full_text\",\"index_name\":\"ft_v1\",\"text_query_type\":\"match\",\"field\":\"title\",\"text\":\"alpha\",\"limit\":1}";
    var hits_result: capi.DenseSearchResult = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_hits_json(
        handle_id,
        .{ .ptr = hits_request.ptr, .len = hits_request.len },
        &hits_result,
    ));
    defer antfly_dense_search_result_free(&hits_result);
    try std.testing.expectEqual(current_generation, hits_result.identity_read_generation);
}

test "capi aggregate hits rejects stale identity generation before aggregation materialization" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-aggregate-stale-generation");
    defer alloc.free(path);

    cleanupTestDir(path);

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
    };
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }

    try handle.db.batch(.{
        .writes = &.{.{
            .key = "doc:a",
            .value = "{\"title\":\"alpha\"}",
        }},
    });

    const current_generation = handle.db.core.nextDerivedSequence();
    const stale_generation = current_generation -| 1;
    try std.testing.expect(stale_generation != current_generation);

    const request_template =
        \\{{"identity_read_generation":{d},"hit_ids_b64":["ZG9jOmE="],"aggregations":[{{"name":"bad","type":"terms","field":"title","background_query_type":"bogus"}}]}}
    ;
    const current_request = try std.fmt.allocPrint(alloc, request_template, .{current_generation});
    defer alloc.free(current_request);
    var current_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_aggregate_hits_json(
        handle_id,
        .{ .ptr = current_request.ptr, .len = current_request.len },
        &current_out,
    ));

    const missing_generation_request =
        \\{"hit_ids_b64":["ZG9jOmE="],"aggregations":[{"name":"bad","type":"terms","field":"title","background_query_type":"bogus"}]}
    ;
    var missing_generation_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_aggregate_hits_json(
        handle_id,
        .{ .ptr = missing_generation_request.ptr, .len = missing_generation_request.len },
        &missing_generation_out,
    ));

    const stale_request = try std.fmt.allocPrint(alloc, request_template, .{stale_generation});
    defer alloc.free(stale_request);
    var stale_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_aggregate_hits_json(
        handle_id,
        .{ .ptr = stale_request.ptr, .len = stale_request.len },
        &stale_out,
    ));
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(capi.lastErrorDetail()), "IdentityReadGenerationChanged") != null);
}

test "capi request paths trigger readable lease hook" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-readable-lease");
    defer alloc.free(path);

    cleanupTestDir(path);

    const Recorder = struct {
        contexts: [9][32]u8 = @as([9][32]u8, @splat(@as([32]u8, @splat(0)))),
        context_lens: [9]usize = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0 },
        group_ids: [9]u64 = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0 },
        count: usize = 0,

        fn callback(
            ctx: ?*anyopaque,
            group_id: u64,
            request_ctx_ptr: ?[*]const u8,
            request_ctx_len: usize,
        ) callconv(.c) capi.ErrorCode {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            if (self.count >= self.contexts.len or request_ctx_len > self.contexts[self.count].len) return .internal;
            self.group_ids[self.count] = group_id;
            if (request_ctx_ptr != null and request_ctx_len > 0) {
                @memcpy(self.contexts[self.count][0..request_ctx_len], request_ctx_ptr.?[0..request_ctx_len]);
            }
            self.context_lens[self.count] = request_ctx_len;
            self.count += 1;
            return .ok;
        }
    };

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
    };
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }

    try handle.db.addIndex(.{
        .name = "dv_v1",
        .kind = .dense_vector,
        .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}",
    });
    try handle.db.batch(.{
        .writes = &.{
            .{
                .key = "doc:a",
                .value = "{\"embedding\":[1,0],\"title\":\"alpha\"}",
            },
        },
    });
    const current_generation = handle.db.core.nextDerivedSequence();

    var recorder = Recorder{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_readable_lease_hook(
        handle_id,
        42,
        &recorder,
        &Recorder.callback,
    ));

    var lookup_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(
        handle_id,
        .{ .ptr = "doc:a".ptr, .len = "doc:a".len },
        &lookup_out,
    ));
    freeRawBuffer(lookup_out.ptr, lookup_out.len);

    const scan_req = "{\"from_key_b64\":\"\",\"to_key_b64\":\"\",\"include_documents\":false,\"limit\":10}";
    var scan_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_scan_json(
        handle_id,
        .{ .ptr = scan_req.ptr, .len = scan_req.len },
        &scan_out,
    ));
    freeRawBuffer(scan_out.ptr, scan_out.len);

    const search_req =
        "{\"mode\":\"dense\",\"index_name\":\"dv_v1\",\"vector\":[1,0],\"k\":1,\"limit\":1,\"offset\":0,\"include_stored\":false}";
    var search_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(
        handle_id,
        .{ .ptr = search_req.ptr, .len = search_req.len },
        &search_out,
    ));
    freeRawBuffer(search_out.ptr, search_out.len);

    var packed_result: capi.PackedDenseSearchResult = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_dense(
        handle_id,
        .{ .ptr = "dv_v1".ptr, .len = "dv_v1".len },
        (&[_]f32{ 1.0, 0.0 }).ptr,
        2,
        1,
        1,
        0,
        &packed_result,
    ));
    antfly_packed_dense_search_result_free(&packed_result);

    var dense_profile: capi.DenseSearchProfile = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_dense_profile(
        handle_id,
        .{ .ptr = "dv_v1".ptr, .len = "dv_v1".len },
        (&[_]f32{ 1.0, 0.0 }).ptr,
        2,
        1,
        1,
        0,
        &dense_profile,
    ));

    const dense_wire_req = [_]u8{
        0x54, 0x46, 0x4E, 0x44,
        0x01, 0x00, 0x01, 0x00,
        0x05, 0x00, 0x02, 0x00,
        0x01, 0x00, 0x00, 0x00,
        0x01, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
        'd',  'v',  '_',  'v',
        '1',  0x00, 0x00, 0x80,
        0x3f, 0x00, 0x00, 0x00,
        0x00,
    };
    var dense_wire_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_dense_wire(
        handle_id,
        .{ .ptr = &dense_wire_req, .len = dense_wire_req.len },
        &dense_wire_out,
    ));
    try std.testing.expectEqual(@as(?u64, current_generation), try search_wire.denseResponseIdentityReadGeneration(dense_wire_out.ptr.?[0..dense_wire_out.len]));
    freeRawBuffer(dense_wire_out.ptr, dense_wire_out.len);

    var dense_wire_profile_out: capi.Buffer = .{};
    var dense_wire_profile: capi.DenseWireSearchProfile = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_dense_wire_profile(
        handle_id,
        .{ .ptr = &dense_wire_req, .len = dense_wire_req.len },
        &dense_wire_profile_out,
        &dense_wire_profile,
    ));
    try std.testing.expectEqual(@as(?u64, current_generation), try search_wire.denseResponseIdentityReadGeneration(dense_wire_profile_out.ptr.?[0..dense_wire_profile_out.len]));
    freeRawBuffer(dense_wire_profile_out.ptr, dense_wire_profile_out.len);

    var text_result: capi.DenseSearchResult = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_text_match(
        handle_id,
        .{ .ptr = "dv_v1".ptr, .len = "dv_v1".len },
        .{ .ptr = "title".ptr, .len = "title".len },
        .{ .ptr = "alpha".ptr, .len = "alpha".len },
        1,
        0,
        &text_result,
    ));
    antfly_dense_search_result_free(&text_result);

    const hits_req =
        "{\"mode\":\"full_text\",\"index_name\":\"dv_v1\",\"text_query_type\":\"match\",\"field\":\"title\",\"text\":\"alpha\",\"limit\":1,\"offset\":0,\"include_stored\":false}";
    var hits_result: capi.DenseSearchResult = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_hits_json(
        handle_id,
        .{ .ptr = hits_req.ptr, .len = hits_req.len },
        &hits_result,
    ));
    antfly_dense_search_result_free(&hits_result);

    try std.testing.expectEqual(@as(usize, 9), recorder.count);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[0]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[1]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[2]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[3]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[4]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[5]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[6]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[7]);
    try std.testing.expectEqual(@as(u64, 42), recorder.group_ids[8]);
    try std.testing.expectEqualStrings("enrichment:lookup:read_index", recorder.contexts[0][0..recorder.context_lens[0]]);
    try std.testing.expectEqualStrings("enrichment:scan:read_index", recorder.contexts[1][0..recorder.context_lens[1]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[2][0..recorder.context_lens[2]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[3][0..recorder.context_lens[3]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[4][0..recorder.context_lens[4]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[5][0..recorder.context_lens[5]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[6][0..recorder.context_lens[6]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[7][0..recorder.context_lens[7]]);
    try std.testing.expectEqualStrings("enrichment:search:read_index", recorder.contexts[8][0..recorder.context_lens[8]]);
}

test "capi relational expression errors preserve public status semantics" {
    // Keep the public C error mapping aligned without importing schema source
    // across the standalone C ABI module's directory boundary.
    const expression_errors = antfly.capi_dependencies.relational_expression_errors;
    inline for (@typeInfo(expression_errors.Error).error_set.error_names.?) |field| {
        const err = @field(expression_errors.Error, field);
        const expected: capi.ErrorCode = if (err == error.SqlFeatureNotSupported) .unsupported else if (expression_errors.isInvalidInput(err)) .invalid_argument else .intent_conflict;
        try std.testing.expectEqual(expected, capi.mapError(err));
    }
}

test "capi artifact decode and lookup json" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-artifact-test");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    cleanupTestDir(path);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer cleanupTestDir(path);
    defer antfly_db_close(handle_ptr);

    const handle = asHandle(handle_ptr).?;
    var artifact_ref = db_mod.types.ArtifactRef{
        .document_id = try handle.alloc.dupe(u8, "doc:a"),
        .name = try handle.alloc.dupe(u8, "body_chunks_v1"),
        .kind = .chunk,
        .chunk_id = 0,
    };
    defer artifact_ref.deinit(handle.alloc);
    const internal_key = try db_mod.artifact_ids.internalKeyForArtifactRefAlloc(handle.alloc, artifact_ref);
    defer handle.alloc.free(internal_key);
    try handle.db.core.store.put(
        internal_key,
        "{\"body\":\"abcdefgh\",\"_artifact_name\":\"body_chunks_v1\",\"_chunk_id\":0,\"_artifact_unit_fingerprint\":\"private\"}",
    );

    const artifact_id = try db_mod.artifact_ids.artifactPublicIdAlloc(handle.alloc, artifact_ref);
    defer handle.alloc.free(artifact_id);
    const artifact_id_b64 = try dupBase64(handle.alloc, artifact_id);
    defer handle.alloc.free(artifact_id_b64);

    var decode_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_decode_artifact_id_json(.{
        .ptr = artifact_id_b64.ptr,
        .len = artifact_id_b64.len,
    }, &decode_out));
    defer freeRawBuffer(decode_out.ptr, decode_out.len);
    try std.testing.expect(std.mem.indexOf(u8, decode_out.ptr.?[0..decode_out.len], "\"kind\":\"chunk\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, decode_out.ptr.?[0..decode_out.len], "\"name\":\"body_chunks_v1\"") != null);

    var lookup_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_artifact_json(handle_ptr, .{
        .ptr = artifact_id_b64.ptr,
        .len = artifact_id_b64.len,
    }, &lookup_out));
    defer freeRawBuffer(lookup_out.ptr, lookup_out.len);
    var lookup_json = try std.json.parseFromSlice(
        std.json.Value,
        alloc,
        lookup_out.ptr.?[0..lookup_out.len],
        .{},
    );
    defer lookup_json.deinit();
    try std.testing.expect(lookup_json.value.object.get("artifact_ref") != null);
    const value_b64 = lookup_json.value.object.get("value_b64") orelse return error.TestUnexpectedResult;
    if (value_b64 != .string) return error.TestUnexpectedResult;
    const public_value = try decodeBase64Alloc(alloc, value_b64.string);
    defer alloc.free(public_value);
    var public_json = try std.json.parseFromSlice(std.json.Value, alloc, public_value, .{});
    defer public_json.deinit();
    if (public_json.value != .object) return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 3), public_json.value.object.count());
    try std.testing.expectEqualStrings("abcdefgh", public_json.value.object.get("body").?.string);
    try std.testing.expectEqualStrings("body_chunks_v1", public_json.value.object.get("_artifact_name").?.string);
    try std.testing.expectEqual(@as(i64, 0), public_json.value.object.get("_chunk_id").?.integer);
    try std.testing.expect(public_json.value.object.get("_artifact_unit_fingerprint") == null);
}

test "capi dense search profile breakdown" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestPath(alloc, test_tmp.path(), "capi-dense-profile");
    defer alloc.free(path);

    cleanupTestDir(path);

    var handle = Handle{
        .alloc = alloc,
        .db = try db_mod.DB.open(alloc, path, .{}),
    };
    const handle_id = try registerTestHandle(&handle);
    defer unregisterTestHandle(handle_id);
    defer {
        handle.db.close();
        cleanupTestDir(path);
    }

    try handle.db.addIndex(.{
        .name = "dv_v1",
        .kind = .dense_vector,
        .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\"}",
    });

    const writes = try alloc.alloc(db_mod.types.BatchWrite, 2048);
    defer {
        for (writes) |write| alloc.free(write.value);
        alloc.free(writes);
    }
    for (writes, 0..) |*write, i| {
        const x: f32 = if (i % 2 == 0) 1 else 0;
        const y: f32 = if (i % 2 == 0) 0 else 1;
        write.* = .{
            .key = try std.fmt.allocPrint(alloc, "doc:{d}", .{i}),
            .value = try std.fmt.allocPrint(alloc, "{{\"embedding\":[{d},{d}],\"title\":\"doc-{d}\"}}", .{ x, y, i }),
        };
    }
    defer for (writes) |write| alloc.free(write.key);

    try handle.db.batch(.{ .writes = writes });

    const req: db_mod.types.SearchRequest = .{
        .index_name = "dv_v1",
        .query = .{ .dense_knn = .{
            .vector = &.{ 1.0, 0.0 },
            .k = 10,
        } },
        .limit = 10,
        .include_stored = false,
    };

    const dense_entry = handle.db.core.index_manager.denseIndex("dv_v1").?;

    const reps: usize = 20;

    var hbc_total_ns: u64 = 0;
    for (0..reps) |_| {
        const start = monotonicNowNs();
        var result = try dense_entry.index.search(&.{ 1.0, 0.0 }, 10);
        defer result.deinit();
        hbc_total_ns += monotonicNowNs() - start;
    }

    var db_total_ns: u64 = 0;
    for (0..reps) |_| {
        const start = monotonicNowNs();
        var result = try handle.db.search(alloc, req);
        defer result.deinit();
        db_total_ns += monotonicNowNs() - start;
    }

    const request_json =
        "{\"mode\":\"dense\",\"index_name\":\"dv_v1\",\"vector\":[1,0],\"k\":10,\"limit\":10,\"offset\":0,\"include_stored\":false}";
    var capi_total_ns: u64 = 0;
    for (0..reps) |_| {
        var out: capi.Buffer = .{};
        const start = monotonicNowNs();
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(
            handle_id,
            .{ .ptr = request_json.ptr, .len = request_json.len },
            &out,
        ));
        capi_total_ns += monotonicNowNs() - start;
        freeRawBuffer(out.ptr, out.len);
    }

    std.debug.print(
        "dense_profile reps={d} hbc_avg_ns={d} db_avg_ns={d} capi_avg_ns={d}\n",
        .{
            reps,
            @divTrunc(hbc_total_ns, reps),
            @divTrunc(db_total_ns, reps),
            @divTrunc(capi_total_ns, reps),
        },
    );

    var final_result = try handle.db.search(alloc, req);
    defer final_result.deinit();
    try std.testing.expectEqual(@as(u32, 10), final_result.total_hits);
}

// This always runs (on every build, including the default) and only asserts
// on the build-capability signal, never on whether construction succeeded:
// `local_inference_runtime` and `inference_mode: "local_embedded"` must
// report true/present only when the loaded build both advertises and links
// the local inference runtime.
test "capi lite local-runtime-configured flag reports local_embedded only when the build links inference" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-inference-variant-caps");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_local_runtime_configured,
    };
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);

    var status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(handle, &status));
    defer freeRawBuffer(status.ptr, status.len);
    const status_json = status.ptr.?[0..status.len];

    // capi_build_options.inference_enabled is only true for the isolated
    // `-Dcapi-inference=true` storage_kernel unit and for unit tests
    // themselves; it is never true for the default build.
    if (capi_build_options.inference_enabled and lite_backend.capabilitiesForProfile(.native).local_inference_runtime) {
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"inference_mode\":\"local_embedded\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"local_inference_runtime\":true") != null);
        const owned_handle = asHandle(handle).?;
        try std.testing.expect(owned_handle.lite_inference != null);
    } else {
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"inference_mode\":\"caller_supplied_or_disabled\"") != null);
        const owned_handle = asHandle(handle).?;
        try std.testing.expect(owned_handle.lite_inference == null);
    }
}

// Confirms `EmbeddedInferenceNodeOptions` plumbing end to end: an explicit
// process-memory budget override passed through `antfly_open_options`
// is what the embedded node actually resolves and reports back in
// `antfly_db_status_json`'s "inference" object, rather than the previous
// hardcoded zero-bytes/"automatic" policy that gave every Lite handle no way
// to distinguish "host-detected" from "unset" (see
// `inference_provider.createEmbeddedInferenceNode` and
// `LiteResolvedOpenOptions.inference`). Runs on every build (including the
// default, where the local runtime never actually starts) and only asserts
// the reported budgets on the build-capability signal, matching the sibling
// local-runtime test above.
test "capi lite explicit resource budget overrides are reported in status" {
    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-inference-budget-status");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_local_runtime_configured,
        .inference_host_budget_mb = 256,
        .inference_backend_budget_mb = 128,
        .inference_process_memory_budget_mb = 512,
        .inference_combined_budget_mb = 384,
        .inference_kv_budget_mb = 64,
        .inference_scratch_budget_mb = 32,
    };
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);

    var status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(handle, &status));
    defer freeRawBuffer(status.ptr, status.len);
    const status_json = status.ptr.?[0..status.len];

    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"host_budget_mb\":256") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"backend_budget_mb\":128") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"process_memory_budget_mb\":512") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"combined_budget_mb\":384") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"kv_budget_mb\":64") != null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"scratch_budget_mb\":32") != null);

    if (capi_build_options.inference_enabled and lite_backend.capabilitiesForProfile(.native).local_inference_runtime) {
        // The node actually started against the explicit override: the
        // resolved envelope is exactly the requested 512 MiB (clamped by
        // `resolveEffectiveDetailed` only when the detected host is
        // smaller, which a 512 MiB request never exceeds on any test
        // runner), and its provenance is "explicit", not "automatic".
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"process_memory_limit_bytes\":536870912") != null);
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"process_memory_limit_source\":\"explicit\"") != null);
        const owned_handle = asHandle(handle).?;
        try std.testing.expect(owned_handle.lite_inference != null);
    } else {
        // No local runtime started, so the resolution never ran; status
        // still echoes the caller's requested override values (asserted
        // above) but the resolved fields stay at their zero-value/automatic
        // defaults.
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"process_memory_limit_bytes\":0") != null);
        try std.testing.expect(std.mem.indexOf(u8, status_json, "\"process_memory_limit_source\":\"automatic\"") != null);
    }
}

// A Lite handle opened with the local-runtime flag but no explicit budget
// overrides must not fall back to the previous zero-bytes/automatic
// generation-budget policy: that policy could not admit even one
// boundary-architecture extraction window (fastino/gliner2.5-base-v1's
// admission estimate exceeds it regardless of request size -- see
// GLINER25.md's "Memory budget" section and this task's
// gliner25-longdoc-handoff.md), so every such call failed with
// error.MemoryBudgetExceeded through the embedded/in-process worker path
// even though `antfly inference run` succeeded (only because an operator
// supplied `--host-budget-mb`/`--backend-budget-mb`/`--combined-budget-mb`/
// `--kv-budget-mb`/`--scratch-budget-mb` by hand). Confirms the embedded
// node instead defaults each lane to
// `inference_provider.default_{host,backend,combined,kv,scratch}_budget_mb`
// (clamped to the host-detected envelope), and logs the resolved values for
// the machine running this test.
test "capi lite defaults embedded generation budgets when no override is given" {
    if (!capi_build_options.inference_enabled) return error.SkipZigTest;
    if (!lite_backend.capabilitiesForProfile(.native).local_inference_runtime) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const alloc = std.testing.allocator;
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-inference-budget-defaults");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_local_runtime_configured,
    };
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);

    var status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(handle, &status));
    defer freeRawBuffer(status.ptr, status.len);
    const status_json = status.ptr.?[0..status.len];
    std.debug.print("capi lite default embedded generation budgets on this machine: {s}\n", .{status_json});

    // None of these lanes may resolve to 0 (the previous automatic/unbounded
    // policy that admitted no boundary-model window). host/backend/scratch
    // default to 16384 MiB, combined to 32768, kv to 4096, each clamped to
    // the host-detected envelope; a real dev/CI machine has well over 4 GiB,
    // so all five stay at their un-clamped defaults on any realistic runner.
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"host_budget_mb\":0") == null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"backend_budget_mb\":0") == null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"combined_budget_mb\":0") == null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"kv_budget_mb\":0") == null);
    try std.testing.expect(std.mem.indexOf(u8, status_json, "\"scratch_budget_mb\":0") == null);
}

test "capi local model drains a Lite embedder through the embedded inference provider" {
    if (!capi_build_options.inference_enabled) return error.SkipZigTest;
    if (!lite_backend.capabilitiesForProfile(.native).local_inference_runtime) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    if (!liteLocalEmbeddingModelAvailable(alloc)) return error.SkipZigTest;

    var test_tmp = try TestDirectory.init("capi");
    defer test_tmp.cleanup();
    const path = try tempTestAflitePath(alloc, test_tmp.path(), "capi-lite-local-embedding-drain");
    defer alloc.free(path);
    cleanupTestFile(path);
    defer cleanupTestFile(path);

    var options = capi.OpenOptions{
        .storage_kind = capi.storage_kind_lite,
        .abi_size = @sizeOf(capi.OpenOptions),
        .flags = capi.open_flag_local_runtime_configured,
    };
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owned_handle = asHandle(handle).?;
    try std.testing.expect(owned_handle.lite_inference != null);

    const index_json =
        \\{"name":"body_embedding","kind":"dense_vector","config_json":"{\"type\":\"embeddings\",\"embedder\":{\"provider\":\"antfly\",\"model\":\"Qwen/Qwen3-Embedding-0.6B-GGUF\"}}"}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .{
        .ptr = index_json.ptr,
        .len = index_json.len,
    }));

    const enrichment_json =
        \\{"name":"body_embedder","kind":"embedding","field":"body","vector_space":"body_embedding","producer":{"type":"embedder","config":{"provider":"antfly","model":"Qwen/Qwen3-Embedding-0.6B-GGUF"}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_enrichment_json(handle, .{
        .ptr = enrichment_json.ptr,
        .len = enrichment_json.len,
    }));

    const batch_json = "{\"inserts\":{\"doc:capi-local-embedding\":{\"body\":\"antfly lite embeds documents locally\"}},\"sync_level\":\"write\"}";
    var batch_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .{
        .ptr = batch_json.ptr,
        .len = batch_json.len,
    }, &batch_out));
    defer freeRawBuffer(batch_out.ptr, batch_out.len);

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));

    const drained = try enrichmentDrainStats(handle);
    try std.testing.expectEqual(@as(u64, 0), drained.enrichment.error_count);
    try std.testing.expectEqual(@as(u64, 0), drained.enrichment.fatal_error_count);
    try std.testing.expect(!drained.enrichment.stalled);
    try std.testing.expectEqual(drained.enrichment.target_sequence, drained.enrichment.applied_sequence);
}

test "storage owner runtime status bulk recovery bridge preserves identities capability and debt" {
    const Capture = struct {
        calls: usize = 0,
        result: kernel_owner_abi.Status = .ok,
        fn acknowledge(ptr: ?*anyopaque, txn: *const kernel_owner_abi.TxnId, owner: kernel_owner_abi.BorrowedBytes, items: ?[*]const kernel_owner_abi.BorrowedBytes, len: usize) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            std.testing.expectEqual(@as([16]u8, @splat(5)), txn.bytes) catch return .internal;
            std.testing.expectEqualStrings("owner", owner.slice()) catch return .internal;
            std.testing.expectEqual(@as(usize, 2), len) catch return .internal;
            std.testing.expectEqualStrings("first", items.?[0].slice()) catch return .internal;
            std.testing.expectEqualStrings("second", items.?[1].slice()) catch return .internal;
            return self.result;
        }
    };
    var capture: Capture = .{};
    var bridge: StorageOwnerTransactionRecovery = undefined;
    var owner_id = [_]u8{ 'o', 'w', 'n', 'e', 'r' };
    bridge.owner_id = &owner_id;
    bridge.config = .{ .callback_ctx = &capture, .replicated_metadata = 1, .acknowledge_participants_fn = Capture.acknowledge };
    const config = bridge.dbConfig();
    try std.testing.expect(config.factory != null);
    try StorageOwnerTransactionRecovery.acknowledgeParticipants(&bridge, @splat(5), "owner", &.{ "first", "second" });
    for ([_]anyerror{ error.UnsupportedOperation, error.UnsupportedRaftBatchProtocolVersion, error.RaftBatchWriteOutcomeUnknown }) |err| {
        capture.result = kernel_error_identity.statusFromError(err);
        try std.testing.expectError(err, StorageOwnerTransactionRecovery.acknowledgeParticipants(&bridge, @splat(5), "owner", &.{ "first", "second" }));
    }
    try std.testing.expectError(error.InvalidParticipant, StorageOwnerTransactionRecovery.acknowledgeParticipants(&bridge, @splat(5), "owner", &.{}));
    try std.testing.expectEqual(@as(usize, 4), capture.calls);
    bridge.config.acknowledge_participants_fn = null;
    try std.testing.expectError(error.UnsupportedOperation, StorageOwnerTransactionRecovery.acknowledgeParticipants(&bridge, @splat(5), "owner", &.{ "first", "second" }));
}

// These callbacks are installed only by the private server owner. Public Lite
// handles share the registry and destruction ordering without importing server
// context, recovery, or coordination implementations.

test "capi fact relationships preserve identities and filter before ranking" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-facts");
    defer directory.cleanup();
    const path = try tempTestPath(alloc, directory.path(), "facts");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer antfly_db_close(handle_ptr);
    const handle = asHandle(handle_ptr).?;
    try handle.db.addIndex(.{ .name = "facts", .kind = .graph, .config_json = "{}" });
    try handle.db.batch(.{
        .writes = &.{
            .{ .key = "a", .value = "{}" },            .{ .key = "b", .value = "{}" },
            .{ .key = "fact:one", .value = "{}" },     .{ .key = "fact:two", .value = "{}" },
            .{ .key = "fact:expired", .value = "{}" },
        },
        .graph_writes = &.{
            .{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "R", .edge_id = "one", .owner_document = "fact:one", .weight = 1, .metadata_json = "{\"value\":1.0000000000000001}" },
            .{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "R", .edge_id = "two", .owner_document = "fact:two", .weight = 2, .metadata_json = "{}" },
            .{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "R", .edge_id = "expired", .owner_document = "fact:expired", .weight = 0.1, .metadata_json = "{\"invalid_at\":\"2020-01-01T00:00:00Z\"}" },
        },
        .sync_level = .full_index,
    });
    var edge_output: capi.Buffer = .{};
    defer freeRawBuffer(edge_output.ptr, edge_output.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_edges_json(handle_ptr, .{ .ptr = "facts", .len = 5 }, .{ .ptr = "a", .len = 1 }, .{ .ptr = "R", .len = 1 }, 0, &edge_output));
    const edge_bytes = edge_output.ptr.?[0..edge_output.len];
    try std.testing.expect(std.mem.indexOf(u8, edge_bytes, "\"edge_id_b64\":\"b25l\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, edge_bytes, "\"owner_document_b64\":\"ZmFjdDpvbmU=\"") != null);
    const requests = [_][]const u8{
        \\{"index_name":"facts","start_key_b64":"YQ==","max_depth":1,"deduplicate_nodes":false,"include_paths":true,"edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}
        ,
        \\{"index_name":"facts","source_b64":"YQ==","target_b64":"Yg==","weight_mode":"min_weight","edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}
        ,
        \\{"index_name":"facts","source_b64":"YQ==","target_b64":"Yg==","weight_mode":"min_weight","k":3,"edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}
        ,
        \\{"graph_queries":[{"name":"walk","type":"traverse","index_name":"facts","start_nodes":{"keys":["YQ=="]},"deduplicate":false,"include_paths":true,"max_depth":1,"edge_filter":{"valid_at":"2022-01-01T00:00:00Z"}}],"named_sets":[]}
        ,
    };
    for (requests, 0..) |request, i| {
        var output: capi.Buffer = .{};
        defer freeRawBuffer(output.ptr, output.len);
        const slice = capi.Slice{ .ptr = request.ptr, .len = request.len };
        const status = switch (i) {
            0 => antfly_db_traverse_edges_json(handle_ptr, slice, &output),
            1 => antfly_db_find_shortest_path_json(handle_ptr, slice, &output),
            2 => antfly_db_find_k_shortest_paths_json(handle_ptr, slice, &output),
            else => antfly_db_execute_graph_queries_json(handle_ptr, slice, &output),
        };
        try std.testing.expectEqual(capi.ErrorCode.ok, status);
        const bytes = output.ptr.?[0..output.len];
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\"edge_id_b64\":\"b25l\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\"owner_document_b64\":\"ZmFjdDpvbmU=\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "ZXhwaXJlZA==") == null);
        if (i != 1) try std.testing.expect(std.mem.indexOf(u8, bytes, "\"edge_id_b64\":\"dHdv\"") != null);
    }
    const decimal_requests = [_][]const u8{
        \\{"index_name":"facts","start_key_b64":"YQ==","max_depth":1,"include_paths":true,"edge_filter":{"properties":[{"field":"/metadata/value","op":"eq","value":1.0000000000000001}]}}
        ,
        \\{"index_name":"facts","source_b64":"YQ==","target_b64":"Yg==","edge_filter":{"properties":[{"field":"/metadata/value","op":"eq","value":1.0000000000000001}]}}
        ,
        \\{"index_name":"facts","source_b64":"YQ==","target_b64":"Yg==","k":2,"edge_filter":{"properties":[{"field":"/metadata/value","op":"eq","value":1.0000000000000001}]}}
        ,
        \\{"graph_queries":[{"name":"walk","type":"traverse","index_name":"facts","start_nodes":{"keys":["YQ=="]},"include_paths":true,"max_depth":1,"edge_filter":{"properties":[{"field":"/metadata/value","op":"eq","value":1.0000000000000001}]}}],"named_sets":[]}
        ,
    };
    for (decimal_requests, 0..) |request, i| {
        var output: capi.Buffer = .{};
        defer freeRawBuffer(output.ptr, output.len);
        const slice = capi.Slice{ .ptr = request.ptr, .len = request.len };
        const status = switch (i) {
            0 => antfly_db_traverse_edges_json(handle_ptr, slice, &output),
            1 => antfly_db_find_shortest_path_json(handle_ptr, slice, &output),
            2 => antfly_db_find_k_shortest_paths_json(handle_ptr, slice, &output),
            else => antfly_db_execute_graph_queries_json(handle_ptr, slice, &output),
        };
        try std.testing.expectEqual(capi.ErrorCode.ok, status);
        const bytes = output.ptr.?[0..output.len];
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\"edge_id_b64\":\"b25l\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\"edge_id_b64\":\"dHdv\"") == null);
    }
    for ([_][]const u8{
        "{\"index_name\":\"facts\",\"start_key_b64\":\"YQ==\",\"edge_filter\":true}",
        "{\"index_name\":\"facts\",\"start_key_b64\":\"YQ==\",\"edge_filter\":[]}",
        "{\"index_name\":\"facts\",\"start_key_b64\":\"YQ==\",\"edge_filter\":42}",
    }) |malformed| {
        var rejected: capi.Buffer = .{};
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_traverse_edges_json(handle_ptr, .{ .ptr = malformed.ptr, .len = malformed.len }, &rejected));
    }
    const bad = "{\"index_name\":\"facts\",\"start_key_b64\":\"YQ==\",\"edge_filter\":{\"known_at\":\"bad\"}}";
    var output: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_traverse_edges_json(handle_ptr, .{ .ptr = bad.ptr, .len = bad.len }, &output));
}

test "capi fact path serialization and parsing release partial allocations" {
    const alloc = std.testing.allocator;
    const edge = paths_mod.PathEdge{ .source = "a", .target = "b", .edge_type = "R", .edge_id = "one\xff", .owner_document = "fact\x00", .weight = 1, .metadata = "{\"tenant\":\"g\"}", .traversal_direction = .out };
    const Case = struct {
        fn serialize(a: Allocator, value: paths_mod.PathEdge) !void {
            var encoded = try JsonPathEdge.init(a, value);
            defer encoded.deinit(a);
            const decoded_id = try decodeBase64Alloc(a, encoded.edge_id_b64.?);
            defer a.free(decoded_id);
            try std.testing.expectEqualStrings(value.edge_id, decoded_id);
            try std.testing.expectEqualStrings(value.metadata, encoded.metadata_json);
        }
        fn parse(a: Allocator) !void {
            var parsed = try std.json.parseFromSlice(std.json.Value, a, "{\"properties\":[{\"field\":\"/metadata/tenant\",\"op\":\"eq\",\"value\":\"g\"}]}", .{});
            defer parsed.deinit();
            var query = try parseGraphQueryRequestOwned(a, .{ .name = "walk", .type = "traverse", .index_name = "facts", .start_nodes = .{ .keys = &.{"YQ=="} }, .edge_types = &.{"R"}, .edge_filter = parsed.value });
            defer deinitOwnedGraphQuery(a, &query);
            try std.testing.expect(query.params.edge_filter.active());
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Case.serialize, .{edge});
    try std.testing.checkAllAllocationFailures(alloc, Case.parse, .{});
}

test "capi fact algebraic paths retain provenance and respect frontier limits" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-fact-algebraic");
    defer directory.cleanup();
    const path = try tempTestPath(alloc, directory.path(), "facts");
    defer alloc.free(path);
    var handle_ptr: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle_ptr));
    defer antfly_db_close(handle_ptr);
    const handle = asHandle(handle_ptr).?;
    try handle.db.addIndex(.{ .name = "facts", .kind = .graph, .config_json = "{\"algebraic_planning\":{\"bounded_traversal\":{\"law\":\"provenance_semiring\"}}}" });
    try handle.db.batch(.{
        .writes = &.{ .{ .key = "a", .value = "{}" }, .{ .key = "b", .value = "{}" }, .{ .key = "c", .value = "{}" }, .{ .key = "d", .value = "{}" }, .{ .key = "fact:one", .value = "{}" } },
        .graph_writes = &.{
            .{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "R", .edge_id = "one", .owner_document = "fact:one", .weight = 2, .metadata_json = "{\"fact\":1}" },
            .{ .index_name = "facts", .source = "a", .target = "c", .edge_type = "R", .edge_id = "two" },
            .{ .index_name = "facts", .source = "b", .target = "d", .edge_type = "R", .edge_id = "three" },
        },
        .sync_level = .full_index,
    });
    for ([_]usize{ (paths_mod.PathFindOptions{}).max_intermediate_states, 8 }) |frontier_limit| {
        for ([_]graph_mod.EdgeDirection{ .out, .in, .both }) |direction| {
            const source: []const u8 = if (direction == .in) "b" else "a";
            const target: []const u8 = if (direction == .in) "a" else "b";
            const result = (try handle.db.findShortestPathWithOptions(alloc, "facts", source, target, .{ .direction = direction, .weight_mode = .min_hops, .max_depth = 2, .max_intermediate_states = frontier_limit })).?;
            defer paths_mod.freePath(alloc, result);
            try std.testing.expectEqualStrings("one", result.edges[0].edge_id);
            try std.testing.expectEqualStrings("fact:one", result.edges[0].owner_document);
            try std.testing.expectEqualStrings("{\"fact\":1}", result.edges[0].metadata);
            try std.testing.expectEqual(if (direction == .in) graph_mod.EdgeDirection.in else graph_mod.EdgeDirection.out, result.edges[0].traversal_direction.?);
        }
    }
    const queries = [_][]const u8{
        \\{"graph_queries":[{"name":"walk","type":"traverse","index_name":"facts","start_nodes":{"keys":["YQ=="]},"include_paths":true,"max_depth":1}],"named_sets":[]}
        ,
        \\{"graph_queries":[{"name":"path","type":"shortest_path","index_name":"facts","start_nodes":{"keys":["YQ=="]},"target_nodes":{"keys":["Yg=="]},"weight_mode":"min_hops","max_depth":2}],"named_sets":[]}
        ,
    };
    for (queries) |query| {
        var output: capi.Buffer = .{};
        defer freeRawBuffer(output.ptr, output.len);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_execute_graph_queries_json(handle_ptr, .{ .ptr = query.ptr, .len = query.len }, &output));
        const bytes = output.ptr.?[0..output.len];
        try std.testing.expect(std.mem.indexOf(u8, bytes, "fact:one") != null or std.mem.indexOf(u8, bytes, "ZmFjdDpvbmU=") != null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\\\"fact\\\":1") != null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "\"traversal_direction\":0") != null);
    }
    try std.testing.expectError(error.GraphWorkBudgetExceeded, handle.db.findKShortestPathsWithOptions(alloc, "facts", "a", "d", 1, .{ .weight_mode = .min_hops, .max_depth = 2, .max_intermediate_states = 1 }));
    try std.testing.expectError(error.GraphWorkBudgetExceeded, handle.db.findShortestPathWithOptions(alloc, "facts", "a", "d", .{ .weight_mode = .min_hops, .max_depth = 2, .max_intermediate_states = 1 }));
}

test "capi fact edge cleanup releases the owned array exactly once" {
    const alloc = std.testing.allocator;
    const edges = try alloc.alloc(graph_mod.Edge, 1);
    edges[0] = .{ .source = "", .target = "", .edge_type = "", .weight = 1, .created_at = 0, .updated_at = 0, .metadata = "" };
    graphFreeEdges(alloc, edges);
}

test "capi SQL DROP INDEX retains catalog lookup and explicit table ownership" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-drop-index-merge");
    defer directory.cleanup();
    const path = try tempTestPath(a, directory.path(), "sql");
    defer a.free(path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open(path, &handle));
    defer antfly_db_close(handle);
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .fromSlice(schema)));
    for ([_][]const u8{
        "CREATE INDEX merge_idx ON \"default\" (id)",
        "DROP INDEX merge_idx",
        "CREATE INDEX merge_idx ON \"default\" (id)",
        "DROP INDEX merge_idx ON \"default\"",
        "DROP INDEX IF EXISTS missing_merge_idx",
    }, 0..) |sql, index| {
        const request = try std.json.Stringify.valueAlloc(a, .{ .statement = sql }, .{});
        defer a.free(request);
        var out: capi.Buffer = .{};
        defer freeRawBuffer(out.ptr, out.len);
        try executeEmbeddedSql(asHandle(handle).?, "default", request, &out);
        const bytes = (try asHandle(handle).?.db.getSchemaJson(a)).?;
        defer a.free(bytes);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
        defer parsed.deinit();
        const indexes = parsed.value.object.get("relational_indexes").?.array.items;
        try std.testing.expectEqual(@as(usize, if (index == 0 or index == 2) 1 else 0), indexes.len);
    }
}

fn sqlRecoveryScans(handle: ?*anyopaque) !struct { ddl: u64, commit: u64 } {
    const guard = public.enterHandle(handle, .exclusive) orelse return error.InvalidArgument;
    defer guard.leave();
    try std.testing.expect(guard.entry_error == null);
    try std.testing.expect(!guard.handle.sql_ddl_recovery_needed);
    try std.testing.expect(!guard.handle.sql_commit_recovery_needed);
    return .{ .ddl = guard.handle.sql_ddl_recovery_scans, .commit = guard.handle.sql_commit_recovery_scans };
}

test "capi SQL detached maintenance publishes through native storage admission" {
    const alloc = std.testing.allocator;
    const embedder = @import("antfly_local_sources").storage_db_enrichment_embedder;
    var deterministic: embedder.DeterministicDenseEmbedder = .{};
    var directory = try TestDirectory.init("capi-sql-maintenance-publication");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const connection = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try guard.handle.db.addIndex(.{
            .name = "body_dense",
            .kind = .dense_vector,
            .config_json = "{\"field\":\"embedding\",\"dims\":3,\"publication_policy\":\"progressive\",\"generator\":{\"kind\":\"dense_embedding\",\"source_field\":\"body\",\"embedding_name\":\"body_dense\"}}",
        });
        try guard.handle.db.reconfigureEnrichmentRuntimePaused(.{ .dense_embedder = .{
            .ptr = &deterministic,
            .dense_embed_fn = embedder.DeterministicDenseEmbedder.embedDense,
            .dense_embed_with_context_fn = struct {
                fn embed(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, text: []const u8, dims: u32, context: @import("antfly_inference_execution_context").RequestContext) ![]f32 {
                    try context.check();
                    return embedder.DeterministicDenseEmbedder.embedDense(ptr, a, name, text, dims);
                }
            }.embed,
            .foreground_bounded = true,
        } });
        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"original\"}" }}, .sync_level = .write });
        connection.maintenance_pending = true;
    }
    var idle = false;
    for (0..64) |_| {
        if (!try connection.maintenanceTurnForTest()) {
            idle = true;
            break;
        }
    }
    try std.testing.expect(idle);
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    const key = try @import("antfly_local_sources").storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "body_dense");
    defer alloc.free(key);
    const artifact = (try guard.handle.db.core.getStoreValue(alloc, key)) orelse return error.TestExpectedArtifact;
    defer alloc.free(artifact);
    const debt = try guard.handle.db.listDerivedReplayDebt(alloc);
    defer {
        for (debt) |*item| item.deinit(alloc);
        alloc.free(debt);
    }
    for (debt) |item| try std.testing.expect(!item.catch_up_required);
}

test "capi SQL background embedding releases the file gate and fences stale results" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    for ([_]bool{ false, true }) |source_changed| {
        const embedder = @import("antfly_local_sources").storage_db_enrichment_embedder;
        const Gate = struct {
            started: std.Io.Event = .unset,
            allowed: std.Io.Event = .unset,
            deterministic: embedder.DeterministicDenseEmbedder = .{},
            calls: std.atomic.Value(usize) = .init(0),

            fn computationKey(_: *anyopaque, name: []const u8, text: []const u8, dims: u32) !?[32]u8 {
                var hash = std.crypto.hash.Blake3.init(.{});
                hash.update(name);
                hash.update(std.mem.asBytes(&dims));
                hash.update(text);
                var digest: [32]u8 = undefined;
                hash.final(&digest);
                return digest;
            }

            fn embed(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, text: []const u8, dims: u32) ![]f32 {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const io = shared.handleLockIo();
                _ = self.calls.fetchAdd(1, .monotonic);
                self.started.set(io);
                try self.allowed.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } });
                return embedder.DeterministicDenseEmbedder.embedDense(&self.deterministic, a, name, text, dims);
            }

            fn embedWithContext(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8, text: []const u8, dims: u32, context: @import("antfly_inference_execution_context").RequestContext) ![]f32 {
                try context.check();
                return embed(ptr, a, name, text, dims);
            }

            fn interface(self: *@This()) embedder.DenseEmbedder {
                return .{ .ptr = self, .dense_embed_fn = embed, .computation_key_fn = computationKey, .dense_embed_with_context_fn = embedWithContext, .foreground_bounded = true };
            }
        };
        var gate: Gate = .{};
        defer gate.allowed.set(shared.handleLockIo());
        var directory = try TestDirectory.init("capi-sql-detached-maintenance");
        defer directory.cleanup();
        const path = try tempTestAflitePath(alloc, directory.path(), "database");
        defer alloc.free(path);
        defer cleanupTestFile(path);
        var options: capi.OpenOptions = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
        options.storage_kind = capi.storage_kind_lite;
        options.profile = capi.profile_hosted;
        var handle: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
        defer antfly_db_close(handle);
        const connection = blk: {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            break :blk guard.connection.?.owner;
        };
        var captured_runtime: std.meta.Child(@FieldType(db_mod.DB, "enrichment_runtime")) = undefined;
        var captured_database: *db_mod.DB = undefined;
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            try guard.handle.db.setSchemaJson(alloc,
                \\{"version":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"body":{"type":"string"}},"additionalProperties":true}}}}
            );
            try guard.handle.db.addIndex(.{
                .name = "body_dense",
                .kind = .dense_vector,
                .config_json = "{\"field\":\"embedding\",\"dims\":3,\"publication_policy\":\"progressive\",\"generator\":{\"kind\":\"dense_embedding\",\"source_field\":\"body\",\"embedding_name\":\"body_dense\"}}",
            });
            try guard.handle.db.reconfigureEnrichmentRuntimePaused(.{ .dense_embedder = gate.interface() });
            captured_runtime = guard.handle.db.enrichment_runtime.?;
            captured_database = &guard.handle.db;
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"original\"}" }}, .sync_level = .write });
            connection.maintenance_pending = true;
        }
        var driver: MaintenancePhaseDriver(@TypeOf(connection)) = .{ .owner = connection, .started = &gate.started };
        const background = try std.Thread.spawn(.{}, @TypeOf(driver).run, .{&driver});
        var background_joined = false;
        defer if (!background_joined) {
            gate.allowed.set(shared.handleLockIo());
            background.join();
        };
        try driver.wait();
        const Foreground = struct {
            handle: ?*anyopaque,
            source_changed: bool,
            done: std.Io.Event = .unset,
            stop: std.atomic.Value(bool) = .init(false),
            writes: std.atomic.Value(usize) = .init(0),
            status: capi.ErrorCode = .internal,
            fn run(self: *@This()) void {
                var response: capi.Buffer = .{};
                self.status = antfly_db_sql_json(self.handle, .fromSlice(if (self.source_changed) "{\"statement\":\"UPDATE \\\"default\\\" SET body='foreground' WHERE _id='doc'\"}" else "{\"statement\":\"INSERT INTO \\\"default\\\" (_id,body) VALUES ('new','foreground')\"}"), &response);
                freeRawBuffer(response.ptr, response.len);
                self.done.set(shared.handleLockIo());
                while (!self.source_changed and !self.stop.load(.acquire) and self.status == .ok) {
                    const n = self.writes.fetchAdd(1, .monotonic);
                    const request = std.fmt.allocPrint(std.heap.c_allocator, "{{\"statement\":\"UPDATE \\\"default\\\" SET body='foreground{d}' WHERE _id='new'\"}}", .{n}) catch break;
                    defer std.heap.c_allocator.free(request);
                    var output: capi.Buffer = .{};
                    self.status = antfly_db_sql_json(self.handle, .fromSlice(request), &output);
                    freeRawBuffer(output.ptr, output.len);
                }
            }
        };
        var foreground: Foreground = .{ .handle = handle, .source_changed = source_changed };
        const writer = try std.Thread.spawn(.{}, Foreground.run, .{&foreground});
        var writer_joined = false;
        defer if (!writer_joined) {
            foreground.stop.store(true, .release);
            gate.allowed.set(shared.handleLockIo());
            writer.join();
        };
        const completed_while_embedding = if (foreground.done.waitTimeout(shared.handleLockIo(), .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } })) |_| true else |_| false;
        if (completed_while_embedding) {
            // The common staging boundary must preserve document identity as
            // well as its bytes. Exercise it directly while inference is parked.
            const port = captured_runtime.generated_publication.?;
            const staging = try port.acquire_store(port.ptr, null, 0);
            defer staging.release(staging.ptr);
            const artifact = try @import("antfly_local_sources").storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "body_dense");
            defer alloc.free(artifact);
            const before = connection.publication_stats.generated_refused;
            if (source_changed) {
                try std.testing.expectError(error.EnrichmentWaitCanceled, staging.guard_key(staging.ptr, artifact));
                try std.testing.expectEqual(before + 1, connection.publication_stats.generated_refused);
                // Multiple guards in one refused store lease count once.
                try std.testing.expectError(error.EnrichmentWaitCanceled, staging.guard_key(staging.ptr, artifact));
                try std.testing.expectEqual(before + 1, connection.publication_stats.generated_refused);
            } else {
                try staging.guard_key(staging.ptr, artifact);
                try std.testing.expectEqual(before, connection.publication_stats.generated_refused);
            }
        }
        if (source_changed) {
            // Projection-only effects do not appear in changed_doc_keys, but
            // they still must reject a source replaced since capture.
            try std.testing.expectError(error.EnrichmentWaitCanceled, captured_database.derivedAsyncAppendDerivedBatchRecord(.{
                .documents = &.{.{ .key = "doc", .action = .preserve_base_document }},
            }));
            const guard = public.enterHandle(handle, .read).?;
            defer guard.leave();
            try std.testing.expectEqual(@as(u64, 1), connection.publication_stats.replay_refused);
        }
        {
            const port = captured_runtime.generated_publication.?;
            // A missing lease rejects both the staging and final commit ports.
            try std.testing.expectError(error.EnrichmentLeaseFenceLost, port.acquire_store(port.ptr, .{ .lease_key = "__antfly_test_missing_lease", .owner_id = "review", .epoch = 1 }, 0));
            try std.testing.expectError(error.EnrichmentWaitCanceled, port.commit(port.ptr, .{}, &.{}, &.{}, &.{}, .{ .lease_key = "__antfly_test_missing_lease", .owner_id = "review", .epoch = 1 }));
            const guard = public.enterHandle(handle, .read).?;
            defer guard.leave();
            const expected_refusals: u64 = if (source_changed) 3 else 2;
            try std.testing.expectEqual(expected_refusals, connection.publication_stats.generated_refused);
            try std.testing.expect(connection.publication_stats.refused >= expected_refusals);
        }
        gate.allowed.set(shared.handleLockIo());
        background.join();
        foreground.stop.store(true, .release);
        writer.join();
        writer_joined = true;
        background_joined = true;
        try driver.result();
        try std.testing.expect(completed_while_embedding);
        try std.testing.expectEqual(capi.ErrorCode.ok, foreground.status);
        // Publication uses the current owner and validates only its actual inputs.
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            try std.testing.expect(guard.entry_error == null);
            const result = (try guard.handle.db.lookup(alloc, if (source_changed) "doc" else "new", .{})).?;
            defer alloc.free(result.json);
            try std.testing.expect(std.mem.indexOf(u8, result.json, "foreground") != null);
            try std.testing.expectEqual(@as(usize, 0), connection.retired.items.len);
            const artifact_key = try @import("antfly_local_sources").storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "body_dense");
            defer alloc.free(artifact_key);
            const completed = try guard.handle.db.core.getStoreValue(alloc, artifact_key);
            defer if (completed) |bytes| alloc.free(bytes);
            // A completed result survives unrelated commits, while an updated
            // source fails its live transactional digest/incarnation guard.
            try std.testing.expect((completed == null) == source_changed);
            try guard.handle.db.reconfigureEnrichmentRuntimePaused(.{ .dense_embedder = gate.interface() });
            connection.maintenance_pending = true;
        }
        try std.testing.expectEqual(@as(usize, 1), gate.calls.load(.monotonic));
        var idle = false;
        for (0..64) |_| {
            if (!try connection.maintenanceTurnForTest()) {
                idle = true;
                break;
            }
            // Serving refresh can replace the runtime (and its clock). Drive
            // the admitted owner's actual retry deadline instead of advancing
            // a discarded fixture clock or spinning before backoff is due.
            const delay_ms = delay: {
                const probe = public.enterHandle(handle, .read).?;
                defer probe.leave();
                const runtime = probe.handle.db.enrichment_runtime orelse break :delay @as(u64, 0);
                const stats = runtime.stats();
                break :delay if (stats.retrying) @min(stats.next_retry_at_ms -| runtime.clock.nowRealtimeMs(), 250) else @as(u64, 0);
            };
            if (delay_ms != 0) try shared.handleLockIo().sleep(.fromMilliseconds(@intCast(delay_ms)), .awake);
        }
        if (!idle) {
            const probe = public.enterHandle(handle, .read).?;
            defer probe.leave();
            const stats = probe.handle.db.pendingWorkStats();
            const runtime = probe.handle.db.enrichment_runtime.?;
            std.debug.print("detached embedding runtime: workers={} future={} runtime_now={d} backend_now={d} retries={d} fingerprint={d} maintenance_error={?s}\n", .{ probe.handle.db.local_execution.optional_runtime_workers_enabled, runtime.future != null, runtime.clock.nowRealtimeMs(), probe.handle.db.backend_runtime.clock().nowRealtimeMs(), runtime.consecutive_retry_count, runtime.retry_failure_fingerprint, connection.publication_stats.last_maintenance_error });
            std.debug.print("detached embedding did not publish: changed={} calls={d} writes={d} target={d} enrichment={d}/{d} retrying={} retry_at={d} now={d} worker_failed={} lease={} acquired={d} lost={d} owner_pending={} storage_pending={}\n", .{ source_changed, gate.calls.load(.monotonic), foreground.writes.load(.monotonic), stats.derived_target_sequence, stats.enrichment.applied_sequence, stats.enrichment.target_sequence, stats.enrichment.retrying, stats.enrichment.next_retry_at_ms, runtime.clock.nowRealtimeMs(), stats.enrichment.worker_failed, stats.enrichment.has_lease, stats.enrichment.acquisition_count, stats.enrichment.lost_leases, connection.maintenance_pending, connection.maintenance_storage_pending });
        }
        try std.testing.expect(idle);
        // One original computation and one new document: retry reused the first
        // result, then the normal source/generation guards published it safely.
        try std.testing.expectEqual(@as(usize, 2), gate.calls.load(.monotonic));
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const key = try @import("antfly_local_sources").storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "body_dense");
        defer alloc.free(key);
        const artifact = (try guard.handle.db.core.getStoreValue(alloc, key)) orelse return error.TestExpectedArtifact;
        defer alloc.free(artifact);
    }
}

// Force the same replacement path as a captured maintenance generation, without
// relying on a background timer or hundreds of writes to win a scheduling race.
fn sqlRefreshCleanGeneration(handle: ?*anyopaque) !void {
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    try std.testing.expect(guard.entry_error == null);
    try std.testing.expect(!guard.handle.sql_ddl_recovery_needed);
    try std.testing.expect(!guard.handle.sql_commit_recovery_needed);
    const connection = guard.connection.?;
    const owner = connection.owner;
    try std.testing.expect(owner.maintenance_snapshot == null);
    const previous = guard.handle;
    previous.maintenance_references += 1;
    defer previous.maintenance_references -= 1;
    owner.maintenance_snapshot = previous;
    defer owner.maintenance_snapshot = null;
    connection.detach();
    const replacement = try owner.refresh();
    try std.testing.expect(replacement != previous);
    try std.testing.expect(!replacement.sql_ddl_recovery_needed);
    try std.testing.expect(!replacement.sql_commit_recovery_needed);
    try std.testing.expectEqual(@as(usize, 0), replacement.embedded_tables.count());
    try std.testing.expect(!replacement.embedded_tables_discovered);
}

fn sqlSessionStatement(handle: ?*anyopaque, session_id: u64, statement: []const u8) !void {
    const a = std.testing.allocator;
    const request = try std.json.Stringify.valueAlloc(a, .{ .statement = statement, .session_id = session_id }, .{});
    defer a.free(request);
    var response: capi.Buffer = .{};
    const status = antfly_db_sql_json(handle, .fromSlice(request), &response);
    defer freeRawBuffer(response.ptr, response.len);
    if (status != .ok) std.debug.print("session SQL failure {s}: {s}\n", .{ statement, if (response.ptr) |ptr| ptr[0..response.len] else "" });
    try std.testing.expectEqual(capi.ErrorCode.ok, status);
}

test "capi SQL conflict owner probes leave unrelated namespaces unopened" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-conflict-point-catalog");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE target(id TEXT PRIMARY KEY)");
    try sqlFkRecoveryStatement(handle, "CREATE TABLE unrelated(id TEXT PRIMARY KEY)");
    try sqlFkRecoveryStatement(handle, "CREATE TABLE plain(body TEXT)");
    try sqlFkRecoveryStatement(handle, "INSERT INTO target(id) VALUES ('existing')");
    try sqlRefreshCleanGeneration(handle);
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    const root = guard.handle;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sql = @import("antfly_local_sources").capi_sql;
    var adapter = sql.Adapter(antfly){ .handle = root, .db = &root.db, .table_name = "default" };
    const backend = adapter.backend();
    const table = try backend.vtable.resolve(backend.ptr, arena.allocator(), .{ .table = "target" }, .write);
    const owners = try backend.vtable.resolve_conflict_owners.?(backend.ptr, arena.allocator(), arena.allocator(), table, .{ .columns = &.{"id"} }, &.{});
    try std.testing.expectEqual(@as(usize, 0), owners.len);
    try std.testing.expectEqual(@as(usize, 1), root.embedded_tables.count());
    try std.testing.expect(root.embedded_tables.contains("target"));
    try std.testing.expect(!root.embedded_tables_discovered);
    var selected = sql.Adapter(antfly){ .handle = root, .db = &root.embedded_tables.get("target").?.db, .table_name = "target" };
    const metadata = try selected.localCatalog(arena.allocator(), table.schema_version);
    try std.testing.expectEqual(@as(usize, 3), metadata.table.len);
    try std.testing.expectEqual(@as(usize, 1), root.embedded_tables.count());
    try std.testing.expect(!root.embedded_tables_discovered);
    _ = try backend.vtable.resolve(backend.ptr, arena.allocator(), .{ .table = "plain" }, .write);
    var plain = sql.Adapter(antfly){ .handle = root, .db = &root.embedded_tables.get("plain").?.db, .table_name = "plain" };
    try std.testing.expect(try plain.localRequiresCoordination());
    try std.testing.expectEqual(@as(usize, 2), root.embedded_tables.count());
    try std.testing.expect(!root.embedded_tables.contains("unrelated"));
}

test "capi native idle maintenance verifies allocator outside connection and writer gates" {
    const a = std.testing.allocator;
    const native = @import("antfly_local_sources").storage_lite_native;
    inline for (.{ false, true }) |cancel| {
        inline for (.{ false, true }) |replace| {
            var directory = try TestDirectory.init("capi-allocator-proof-gates");
            defer directory.cleanup();
            const path = try tempTestAflitePath(a, directory.path(), "database");
            defer a.free(path);
            defer cleanupTestFile(path);
            var options: capi.OpenOptions = .{};
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
            options.storage_kind = capi.storage_kind_lite;
            options.profile = capi.profile_hosted;
            var handle: ?*anyopaque = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
            defer antfly_db_close(handle);
            const marker_path = try std.fmt.allocPrint(a, "{s}/.aflite-lease-0123456789abcdef0123456789abcdef", .{std.fs.path.dirname(path).?});
            defer a.free(marker_path);
            const marker = try std.Io.Dir.cwd().createFile(shared.handleLockIo(), marker_path, .{});
            marker.close(shared.handleLockIo());
            const owner = blk: {
                const guard = public.enterHandle(handle, .exclusive).?;
                defer guard.leave();
                guard.handle.owned_lite_backend.?.native_docstore.?.file.free_pages_verified = false;
                break :blk guard.connection.?.owner;
            };
            const Owner = @TypeOf(owner.*);
            const Probe = struct {
                owner: *Owner,
                calls: usize = 0,
                failure: ?anyerror = null,
                fn notify(ptr: *anyopaque, _: *native.NativeFile) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.inspect() catch |err| {
                        self.failure = err;
                    };
                }
                fn inspect(self: *@This()) !void {
                    self.calls += 1;
                    if (!self.owner.gate.mutex.tryLock()) return error.TestUnexpectedResult;
                    defer self.owner.gate.mutex.unlock(shared.handleLockIo());
                    var lease = try native.lockWriterPathWithIo(std.testing.allocator, shared.handleLockIo(), self.owner.path);
                    defer lease.close();
                    if (replace) {
                        const previous = self.owner.current.?;
                        {
                            // Model a captured mutating runtime forcing refresh.
                            // The independent proof must keep its borrowed owner
                            // alive even after the mutating capture is released.
                            previous.maintenance_references += 1;
                            defer previous.maintenance_references -= 1;
                            try std.testing.expect(try self.owner.refresh() != previous);
                        }
                        self.owner.collectRetired();
                        try std.testing.expectEqual(@as(usize, 1), self.owner.retired.items.len);
                    }
                    if (!replace) {
                        const file = &self.owner.current.?.owned_lite_backend.?.native_docstore.?.file;
                        file.defer_allocator_verification = true;
                        defer file.defer_allocator_verification = false;
                        const current = self.owner.current.?;
                        try file.putCatalogRecord("proof/local-append", "foreground progress");
                        try std.testing.expect(try self.owner.refresh() == current);
                        try std.testing.expect(!file.free_pages_verified);
                    }
                    if (cancel) self.owner.verification_cancel.request();
                }
            };
            var probe: Probe = .{ .owner = owner };
            owner.test_after_allocator_capture = .{ .ptr = &probe, .notify = Probe.notify };
            defer owner.test_after_allocator_capture = null;
            if (cancel) {
                try std.testing.expectError(error.MaintenanceCanceled, owner.maintenanceTurnForTest());
            } else {
                try std.testing.expect(try owner.maintenanceTurnForTest());
            }
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openFile(shared.handleLockIo(), marker_path, .{}));
            if (probe.failure) |err| return err;
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
            // Completion must release the retired proof owner before another API call.
            try std.testing.expectEqual(@as(usize, 0), owner.retired.items.len);
            const guard = public.enterHandle(handle, .read).?;
            defer guard.leave();
            // A foreign reopen breaks lineage; locally authored appends preserve it.
            if (!replace) try std.testing.expectEqual(!cancel, guard.handle.owned_lite_backend.?.native_docstore.?.file.free_pages_verified);
            try std.testing.expectEqual(@as(usize, 0), guard.handle.maintenance_references);
            try std.testing.expectEqual(@as(usize, 0), guard.handle.allocator_verification_references);
        }
    }
}

test "capi SQL staged transcript upserts keep large values and unrelated namespaces lazy" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-transcript-upserts");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE threads(id TEXT PRIMARY KEY, title TEXT)");
    try sqlFkRecoveryStatement(handle, "CREATE TABLE history(id TEXT PRIMARY KEY, body TEXT)");
    try sqlFkRecoveryStatement(handle, "CREATE TABLE unrelated(id TEXT PRIMARY KEY)");
    try sqlFkRecoveryStatement(handle, "INSERT INTO history(id,body) VALUES ('existing','old')");
    try sqlRefreshCleanGeneration(handle);

    var session: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, struct {
        extern fn antfly_db_sql_session_open(?*anyopaque, *u64) capi.ErrorCode;
    }.antfly_db_sql_session_open(handle, &session));
    try sqlSessionStatement(handle, session, "BEGIN ISOLATION LEVEL READ COMMITTED");
    try sqlSessionStatement(handle, session, "INSERT INTO threads(id,title) VALUES ('thread','transcript') ON CONFLICT(id) DO UPDATE SET title=excluded.title");
    // #1304 combines a value larger than 1 MiB with conflict resolution after
    // another table has staged writes. That path needs the complete metadata
    // catalog, but must not construct unrelated table/index runtimes.
    const body = try a.alloc(u8, 1024 * 1024 + 128 * 1024);
    defer a.free(body);
    @memset(body, 'x');
    const statement = try std.fmt.allocPrint(a, "INSERT INTO history(id,body) VALUES ('existing','{s}') ON CONFLICT(id) DO UPDATE SET body=excluded.body", .{body});
    defer a.free(statement);
    try sqlSessionStatement(handle, session, statement);
    try sqlSessionStatement(handle, session, "INSERT INTO history(id,body) VALUES ('new','tail') ON CONFLICT(id) DO UPDATE SET body=excluded.body");
    try sqlSessionStatement(handle, session, "COMMIT");
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try std.testing.expectEqual(@as(usize, 2), guard.handle.embedded_tables.count());
        try std.testing.expect(guard.handle.embedded_tables.contains("threads"));
        try std.testing.expect(guard.handle.embedded_tables.contains("history"));
        try std.testing.expect(!guard.handle.embedded_tables.contains("unrelated"));
        try std.testing.expect(!guard.handle.embedded_tables_discovered);
    }
    // Reopening the generation must retain the complete large conflict update.
    try sqlRefreshCleanGeneration(handle);
    var response: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"SELECT body FROM history WHERE id='existing'\"}"), &response));
    defer freeRawBuffer(response.ptr, response.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, response.ptr.?[0..response.len], .{});
    defer parsed.deinit();
    const rows = parsed.value.object.get("rows").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings(body, rows[0].array.items[0].string);
}

test "capi SQL refreshed generations retain complete FK catalogs and unqualified indexes" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-refreshed-integrity");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE parent(id TEXT PRIMARY KEY)");
    try sqlFkRecoveryStatement(handle, "CREATE TABLE child(id TEXT PRIMARY KEY, parent_id TEXT NOT NULL REFERENCES parent(id) ON DELETE CASCADE)");
    try sqlFkRecoveryStatement(handle, "INSERT INTO parent(id) VALUES ('p')");
    var session: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, struct {
        extern fn antfly_db_sql_session_open(?*anyopaque, *u64) capi.ErrorCode;
    }.antfly_db_sql_session_open(handle, &session));
    try sqlSessionStatement(handle, session, "BEGIN ISOLATION LEVEL READ COMMITTED");
    try sqlSessionStatement(handle, session, "INSERT INTO child(id,parent_id) VALUES ('c','p')");
    try sqlSessionStatement(handle, session, "DELETE FROM child WHERE id IN (SELECT id FROM child WHERE parent_id='p' ORDER BY id DESC OFFSET 8)");
    try sqlRefreshCleanGeneration(handle);
    try sqlSessionStatement(handle, session, "COMMIT");
    // Integrity uses the full schema catalog without constructing every
    // namespace runtime merely to discover inbound constraints.
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try std.testing.expect(!guard.handle.embedded_tables_discovered);
        try std.testing.expectEqual(@as(usize, 2), guard.handle.embedded_tables.count());
        try std.testing.expectEqual(@as(u64, 0), guard.handle.sql_ddl_recovery_scans);
    }
    try sqlRefreshCleanGeneration(handle);
    // Ordinary reads remain lazy and must not probe unrelated tables.
    try sqlSessionStatement(handle, session, "SELECT id FROM child");
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try std.testing.expectEqual(@as(usize, 1), guard.handle.embedded_tables.count());
        try std.testing.expectEqual(@as(u64, 0), guard.handle.sql_ddl_recovery_scans);
    }
    // A transient namespace-open failure must not poison a hosted handle's
    // discovery cache. Hosted handles have no background worker to retry it.
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const root = guard.handle;
        const child = &root.embedded_tables.get("child").?.db;
        var view = child.core.acquireSchemaView().?;
        defer view.release();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .handle = root, .db = child, .table_name = "child" };
        // Preserve diagnostic capacity so only the parent's open fails.
        try root.embedded_table_errors.ensureTotalCapacity(root.alloc, 2);
        const original_alloc = root.alloc;
        {
            var failing = std.testing.FailingAllocator.init(original_alloc, .{ .fail_index = 0 });
            root.alloc = failing.allocator();
            defer root.alloc = original_alloc;
            // Metadata enumeration succeeds even when opening a provider is
            // unavailable. Referencing that owner still fails closed.
            const metadata = try adapter.localCatalog(arena.allocator(), view.version());
            try std.testing.expectEqual(@as(usize, 2), metadata.table.len);
            const backend = adapter.backend();
            try std.testing.expectError(error.OutOfMemory, backend.vtable.resolve(backend.ptr, arena.allocator(), .{ .table = "parent" }, .read));
            try std.testing.expectEqual(@as(usize, 1), root.embedded_table_errors.count());
        }
        const backend = adapter.backend();
        _ = try backend.vtable.resolve(backend.ptr, arena.allocator(), .{ .table = "parent" }, .read);
        const recovered = try adapter.localCatalog(arena.allocator(), view.version());
        try std.testing.expectEqual(@as(usize, 2), recovered.table.len);
        try std.testing.expectEqual(@as(usize, 0), root.embedded_table_errors.count());
        try std.testing.expect(!root.embedded_tables_discovered);
        try std.testing.expectEqual(@as(u64, 0), root.sql_ddl_recovery_scans);
    }
    try sqlRefreshCleanGeneration(handle);
    // Inbound FK owners must be discovered even before the child is referenced
    // in this generation. The cascade must be staged, then committed.
    try sqlSessionStatement(handle, session, "BEGIN ISOLATION LEVEL READ COMMITTED");
    try sqlSessionStatement(handle, session, "DELETE FROM parent WHERE id='p'");
    try sqlSessionStatement(handle, session, "COMMIT");
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const child = &guard.handle.embedded_tables.get("child").?.db;
        var result = try child.scan(a, "", "", .{ .limit = 10, .include_documents = true });
        defer result.deinit(a);
        try std.testing.expectEqual(@as(usize, 0), result.documents.len);
    }
    try sqlFkRecoveryStatement(handle, "CREATE INDEX child_parent_idx ON child(parent_id)");
    try sqlRefreshCleanGeneration(handle);
    try sqlFkRecoveryStatement(handle, "DROP INDEX child_parent_idx");
    try sqlRefreshCleanGeneration(handle);
    const ReadApi = struct {
        extern fn antfly_db_sql_describe_json(?*anyopaque, capi.Slice, *capi.Buffer) capi.ErrorCode;
        extern fn antfly_db_sql_open_cursor_json(?*anyopaque, capi.Slice, *u64, *capi.Buffer) capi.ErrorCode;
        extern fn antfly_db_sql_close_cursor(?*anyopaque, u64) capi.ErrorCode;
    };
    const read_request = capi.Slice.fromSlice("{\"statement\":\"SELECT id FROM parent\"}");
    var description: capi.Buffer = .{};
    defer freeRawBuffer(description.ptr, description.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, ReadApi.antfly_db_sql_describe_json(handle, read_request, &description));
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try std.testing.expectEqual(@as(usize, 1), guard.handle.embedded_tables.count());
    }
    var cursor: u64 = 0;
    var response: capi.Buffer = .{};
    defer freeRawBuffer(response.ptr, response.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, ReadApi.antfly_db_sql_open_cursor_json(handle, read_request, &cursor, &response));
    defer _ = ReadApi.antfly_db_sql_close_cursor(handle, cursor);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try std.testing.expectEqual(@as(usize, 1), guard.handle.embedded_tables.count());
    }
}

test "capi SQL recovery stays clean across row writes reads and cursors" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-recovery-cache");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    for (0..8) |i| {
        const statement = try std.fmt.allocPrint(alloc, "CREATE TABLE t{d}(n BIGINT PRIMARY KEY)", .{i});
        defer alloc.free(statement);
        try sqlFkRecoveryStatement(handle, statement);
    }
    const before = try sqlRecoveryScans(handle);
    for (0..8) |i| {
        const statement = try std.fmt.allocPrint(alloc, "INSERT INTO t0(_id,n) VALUES ('k{d}',{d})", .{ i, i });
        defer alloc.free(statement);
        try sqlFkRecoveryStatement(handle, statement);
        try sqlFkRecoveryStatement(handle, "SELECT n FROM t0");
    }
    const CursorApi = struct {
        extern fn antfly_db_sql_open_cursor_json(?*anyopaque, capi.Slice, *u64, *capi.Buffer) capi.ErrorCode;
        extern fn antfly_db_sql_close_cursor(?*anyopaque, u64) capi.ErrorCode;
    };
    var cursor: u64 = 0;
    var response: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, CursorApi.antfly_db_sql_open_cursor_json(handle, .fromSlice("{\"statement\":\"SELECT n FROM t0\"}"), &cursor, &response));
    defer freeRawBuffer(response.ptr, response.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, CursorApi.antfly_db_sql_close_cursor(handle, cursor));
    const after = try sqlRecoveryScans(handle);
    try std.testing.expectEqual(before.ddl, after.ddl);
    // Single-table INSERTs commit in one step without the cross-database
    // coordinator (lite-single-commit-write-path.md §3.3c), so they leave
    // no decision record to resolve, and reads never probe for one.
    try std.testing.expectEqual(before.commit, after.commit);
    try sqlFkRecoveryStatement(handle, "ALTER TABLE t0 ADD CONSTRAINT positive CHECK(n>=0)");
    const changed = try sqlRecoveryScans(handle);
    try std.testing.expectEqual(after.ddl + 1, changed.ddl);

    var other: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &other));
    defer antfly_db_close(other);
    try sqlFkRecoveryStatement(other, "CREATE TABLE external_table(n BIGINT PRIMARY KEY)");
    try sqlFkRecoveryStatement(handle, "INSERT INTO external_table(_id,n) VALUES ('external',1)");
    const refreshed = try sqlRecoveryScans(handle);
    // Compatible connections share an owner; their DDL dirties the same state.
    try std.testing.expect(refreshed.ddl > changed.ddl);
}

test "capi SQL reclamation assessment and copy release the foreground gate" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const native = @import("antfly_local_sources").storage_lite_native;
    const Store = @import("antfly_local_sources").storage_lite_docstore.Store;
    for ([_]bool{ false, true }) |independent| {
        for ([_]Store.MaintenancePhase{ .assessment, .copy, .verification }) |phase| {
            const Gate = struct {
                phase: Store.MaintenancePhase,
                failure: ?anyerror = null,
                started: std.Io.Event = .unset,
                allowed: std.Io.Event = .unset,
                fn allocatorCaptured(ptr: *anyopaque, _: *native.NativeFile) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    notify(ptr, .verification) catch |err| {
                        self.failure = err;
                    };
                }
                fn notify(ptr: *anyopaque, current: Store.MaintenancePhase) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (current != self.phase) return;
                    self.started.set(shared.handleLockIo());
                    try self.allowed.waitTimeout(shared.handleLockIo(), .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } });
                }
            };
            var gate: Gate = .{ .phase = phase };
            defer gate.allowed.set(shared.handleLockIo());
            var directory = try TestDirectory.init("capi-sql-detached-reclamation");
            defer directory.cleanup();
            const path = try tempTestAflitePath(alloc, directory.path(), "database");
            defer alloc.free(path);
            defer cleanupTestFile(path);
            var options: capi.OpenOptions = .{};
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
            options.storage_kind = capi.storage_kind_lite;
            options.profile = if (independent) capi.profile_native else capi.profile_hosted;
            var handle: ?*anyopaque = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
            defer antfly_db_close(handle);
            if (independent) {
                const connection = blk: {
                    const guard = public.enterHandle(handle, .exclusive).?;
                    defer guard.leave();
                    break :blk guard.connection.?.owner;
                };
                connection.stopping.store(true, .release);
                connection.wake.set(shared.handleLockIo());
                connection.worker.?.join();
                connection.worker = null;
                connection.stopping.store(false, .release);
            }
            const connection = blk: {
                const guard = public.enterHandle(handle, .exclusive).?;
                defer guard.leave();
                const store = guard.handle.owned_lite_backend.?.native_docstore.?;
                store.maintenance_policy.options.enabled = false;
                const value = try alloc.alloc(u8, 512 * 1024);
                defer alloc.free(value);
                @memset(value, 'x');
                var write = try store.beginWrite();
                try write.put("large", value);
                try write.commit();
                write = try store.beginWrite();
                try write.delete("large");
                try write.commit();
                store.maintenance_policy.options.enabled = true;
                store.maintenance_policy.options.assessment_bytes = 4096;
                store.maintenance_policy.options.minimum_reclaim_bytes = 4096;
                store.maintenance_policy.next_assessment_size = 0;
                if (phase != .verification) store.test_maintenance_hook = .{ .ptr = &gate, .notify = Gate.notify };
                if (phase == .verification) {
                    store.file.free_pages_verified = false;
                    guard.connection.?.owner.maintenance_pending = true;
                    // Verification now runs at the owner capture boundary.
                    guard.connection.?.owner.test_after_allocator_capture = .{ .ptr = &gate, .notify = Gate.allocatorCaptured };
                }
                break :blk guard.connection.?.owner;
            };
            defer connection.test_after_allocator_capture = null;
            var driver: MaintenancePhaseDriver(@TypeOf(connection)) = .{ .owner = connection, .started = &gate.started };
            const before_capture = connection.current.?;
            const background = try std.Thread.spawn(.{}, @TypeOf(driver).run, .{&driver});
            var joined = false;
            defer if (!joined) {
                gate.allowed.set(shared.handleLockIo());
                background.join();
            };
            try driver.wait();
            // Capture after any short orphan/retirement publication preceding
            // the parked scan. Computation itself must not retire this runtime.
            const foreground_root = if (independent) blk: {
                const guard = public.enterHandle(handle, .exclusive).?;
                defer guard.leave();
                if (guard.handle != before_capture) {
                    try std.testing.expectEqual(@as(u64, 0), guard.handle.sql_commit_recovery_scans);
                    try std.testing.expectEqual(@as(u64, 0), guard.handle.sql_ddl_recovery_scans);
                }
                break :blk guard.handle;
            } else connection.current.?;
            const Foreground = struct {
                handle: ?*anyopaque,
                done: std.Io.Event = .unset,
                status: capi.ErrorCode = .internal,
                fn run(self: *@This()) void {
                    var response: capi.Buffer = .{};
                    self.status = antfly_db_batch_json(self.handle, .fromSlice("{\"inserts\":{\"new\":{\"body\":\"foreground\"}},\"sync_level\":\"write\"}"), &response);
                    freeRawBuffer(response.ptr, response.len);
                    self.done.set(shared.handleLockIo());
                }
            };
            var foreground: Foreground = .{ .handle = handle };
            const writer = try std.Thread.spawn(.{}, Foreground.run, .{&foreground});
            const completed = if (foreground.done.waitTimeout(shared.handleLockIo(), .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } })) |_| true else |_| false;
            if (independent and completed) try std.testing.expectEqual(foreground_root, connection.current.?);
            gate.allowed.set(shared.handleLockIo());
            writer.join();
            background.join();
            joined = true;
            try driver.result();
            if (gate.failure) |err| return err;
            try std.testing.expect(completed);
            try std.testing.expectEqual(capi.ErrorCode.ok, foreground.status);
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const result = (try guard.handle.db.lookup(alloc, "new", .{})).?;
            defer alloc.free(result.json);
            try std.testing.expect(std.mem.indexOf(u8, result.json, "foreground") != null);
            try std.testing.expectEqual(@as(usize, 0), connection.retired.items.len);
        }
    }
}

test "capi SQL transaction staging retains owned rows within its memory budget" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-staging-memory");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE staged (k TEXT PRIMARY KEY, body TEXT)");
    var session_id: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, struct {
        extern "c" fn antfly_db_sql_session_open(?*anyopaque, *u64) capi.ErrorCode;
    }.antfly_db_sql_session_open(handle, &session_id));
    const begin = try std.fmt.allocPrint(alloc, "{{\"statement\":\"BEGIN\",\"session_id\":{d}}}", .{session_id});
    defer alloc.free(begin);
    var output: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(begin), &output));
    freeRawBuffer(output.ptr, output.len);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        guard.handle.sql_sessions.get(session_id).?.budget.limit = 5 * 1024 * 1024;
    }
    const body = try alloc.alloc(u8, 32 * 1024);
    defer alloc.free(body);
    @memset(body, '"');
    const encoded = try std.json.Stringify.valueAlloc(alloc, body, .{});
    defer alloc.free(encoded);
    for (0..64) |i| {
        const request = try std.fmt.allocPrint(alloc, "{{\"statement\":\"INSERT INTO staged (k,body) VALUES ($1,$2)\",\"session_id\":{d},\"parameters\":[\"{d}\",{s}]}}", .{ session_id, i, encoded });
        defer alloc.free(request);
        output = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(request), &output));
        freeRawBuffer(output.ptr, output.len);
    }
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const session = guard.handle.sql_sessions.get(session_id).?;
        try std.testing.expect(session.budget.peak <= session.budget.limit);
        try std.testing.expectEqual(@as(usize, 64), session.entries.items.len);
        const image = try std.json.parseFromSlice(std.json.Value, alloc, session.entries.items[0].encoded_row.?, .{});
        defer image.deinit();
        try std.testing.expectEqualStrings("0", image.value.object.get("k").?.string);
        try std.testing.expectEqualStrings(body, image.value.object.get("body").?.string);
    }
    const commit = try std.fmt.allocPrint(alloc, "{{\"statement\":\"COMMIT\",\"session_id\":{d}}}", .{session_id});
    defer alloc.free(commit);
    output = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(commit), &output));
    freeRawBuffer(output.ptr, output.len);
}

test "capi SQL batched conflict validation reclaims prior row scratch" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-conflict-scratch");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE batched (a TEXT, b TEXT, c TEXT, d BIGINT, e BIGINT, f TEXT, payload JSON, g BIGINT, h BIGINT, i BIGINT, PRIMARY KEY(a,b))");
    var session_id: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, struct {
        extern "c" fn antfly_db_sql_session_open(?*anyopaque, *u64) capi.ErrorCode;
    }.antfly_db_sql_session_open(handle, &session_id));
    const payload = try alloc.alloc(u8, 4096);
    defer alloc.free(payload);
    @memset(payload, 'x');
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const begin = try std.fmt.allocPrint(a, "{{\"statement\":\"BEGIN\",\"session_id\":{d}}}", .{session_id});
    var output: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(begin), &output));
    freeRawBuffer(output.ptr, output.len);
    for (0..5) |batch| {
        var statement: std.ArrayList(u8) = .empty;
        try statement.appendSlice(a, "INSERT INTO batched (a,b,c,d,e,f,payload,g,h,i) VALUES ");
        var parameters: std.ArrayList(std.json.Value) = .empty;
        for (0..64) |row| {
            if (row != 0) try statement.appendSlice(a, ",");
            try statement.appendSlice(a, "(");
            for (0..10) |column| {
                if (column != 0) try statement.appendSlice(a, ",");
                try statement.appendSlice(a, try std.fmt.allocPrint(a, "${d}", .{row * 10 + column + 1}));
            }
            try statement.appendSlice(a, ")");
            var json: std.json.ObjectMap = .empty;
            try json.put(a, "body", .{ .string = payload });
            try json.put(a, "kind", .{ .string = "tool_output" });
            try parameters.appendSlice(a, &.{ .{ .string = "thread" }, .{ .string = try std.fmt.allocPrint(a, "{d}", .{batch * 64 + row}) }, .null, .{ .integer = @intCast(row) }, .{ .integer = @intCast(row) }, .{ .string = "message" }, .{ .object = json }, .null, .null, .null });
        }
        try statement.appendSlice(a, " ON CONFLICT(a,b) DO UPDATE SET payload=excluded.payload");
        const request = try std.json.Stringify.valueAlloc(a, .{ .statement = statement.items, .parameters = parameters.items, .session_id = session_id }, .{});
        output = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(request), &output));
        freeRawBuffer(output.ptr, output.len);
    }
    // Repeated writes preserve the first native fence and latest postimage;
    // rolling back a deletion must restore that image for reads and commit.
    for ([_][]const u8{
        "UPDATE batched SET c='first' WHERE a='thread' AND b='0'",
        "UPDATE batched SET c='second' WHERE a='thread' AND b='0'",
        "SAVEPOINT before_delete",
        "DELETE FROM batched WHERE a='thread' AND b='0'",
        "ROLLBACK TO SAVEPOINT before_delete",
        "RELEASE SAVEPOINT before_delete",
    }) |statement| {
        const request = try std.json.Stringify.valueAlloc(a, .{ .statement = statement, .session_id = session_id }, .{});
        output = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(request), &output));
        freeRawBuffer(output.ptr, output.len);
    }
    const select = try std.json.Stringify.valueAlloc(a, .{ .statement = "SELECT c FROM batched WHERE a='thread' AND b='0'", .session_id = session_id }, .{});
    output = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(select), &output));
    {
        defer freeRawBuffer(output.ptr, output.len);
        const result = try std.json.parseFromSlice(std.json.Value, alloc, output.ptr.?[0..output.len], .{});
        defer result.deinit();
        try std.testing.expectEqualStrings("second", result.value.object.get("rows").?.array.items[0].array.items[0].string);
    }
    const commit = try std.fmt.allocPrint(a, "{{\"statement\":\"COMMIT\",\"session_id\":{d}}}", .{session_id});
    output = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice(commit), &output));
    freeRawBuffer(output.ptr, output.len);
    output = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(handle, .fromSlice("{\"statement\":\"SELECT count(*) FROM batched\"}"), &output));
    defer freeRawBuffer(output.ptr, output.len);
    const result = try std.json.parseFromSlice(std.json.Value, alloc, output.ptr.?[0..output.len], .{});
    defer result.deinit();
    try std.testing.expectEqualStrings("320", result.value.object.get("rows").?.array.items[0].array.items[0].string);
}

test "capi SQL index publication accepts unrelated primary commits and fences changed inputs" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    for ([_]enum { bookkeeping, append, conflicting_index }{ .bookkeeping, .append, .conflicting_index }) |mode| {
        const index_changed = mode == .conflicting_index;
        const Gate = struct {
            entered: std.atomic.Value(bool) = .init(false),
            started: std.Io.Event = .unset,
            allowed: std.Io.Event = .unset,
            publication_error: ?anyerror = null,
            fn notify(ptr: *anyopaque, root: *shared.Handle) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (self.entered.swap(true, .acq_rel)) return;
                _ = root.db.core.nextDerivedAppendSequence(); // Prime the detached allocator.
                self.started.set(shared.handleLockIo());
                self.allowed.waitTimeout(shared.handleLockIo(), .{ .duration = .{ .raw = .fromSeconds(10), .clock = .awake } }) catch |err| {
                    self.publication_error = err;
                    return;
                };
                // Lease/progress transactions must also survive a moved primary
                // checkpoint before the first immutable segment is published.
                var txn = root.db.core.store.beginWriteTxn() catch |err| {
                    self.publication_error = err;
                    return;
                };
                var committed = false;
                defer if (!committed) txn.abort();
                txn.put("__antfly_test_detached_progress", "progress") catch |err| {
                    self.publication_error = err;
                    return;
                };
                txn.commit() catch |err| {
                    self.publication_error = err;
                    return;
                };
                committed = true;
                // Deliver already prepared immutable bytes through the same
                // storage port used by full-text segments, after foreground
                // commits have moved the primary checkpoint.
                root.db.core.index_manager.text_lsm_storage.?.writeFileAbsolute("__antfly_lite/indexes/body_text/prepared.bin", "prepared index bytes") catch |err| {
                    std.debug.print("detached index bytes failed: {s}\n", .{@errorName(err)});
                    self.publication_error = err;
                    return;
                };
                // Reserving on the detached cache used to fail after the
                // foreground commits. Both generic and resolver producers must
                // allocate through the current coordinator instead.
                const sequence = root.db.derivedAsyncAppendDerivedBatchRecord(.{}) catch |err| {
                    std.debug.print("detached generic append failed: {s}\n", .{@errorName(err)});
                    self.publication_error = err;
                    return;
                };
                const runtime = root.db.resolution_runtime.?;
                const resolved = runtime.write_fn(runtime.write_ctx, .{ .inputs = .{}, .batch = .{}, .artifact_writes = &.{.{ .key = "__antfly_test_resolver_artifact", .value = "resolver" }}, .target_hints = &.{} }) catch |err| {
                    std.debug.print("detached resolver append failed: {s}\n", .{@errorName(err)});
                    self.publication_error = err;
                    return;
                };
                if (resolved <= sequence or root.db.core.nextDerivedSequence() < resolved) {
                    self.publication_error = error.TestExpectedIncreasingSequence;
                    return;
                }
            }
        };
        var gate: Gate = .{};
        defer gate.allowed.set(shared.handleLockIo());
        var directory = try TestDirectory.init("capi-sql-text-publication-progress");
        defer directory.cleanup();
        const path = try tempTestAflitePath(alloc, directory.path(), "database");
        defer alloc.free(path);
        defer cleanupTestFile(path);
        var options: capi.OpenOptions = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
        options.storage_kind = capi.storage_kind_lite;
        options.profile = capi.profile_native;
        var handle: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
        defer antfly_db_close(handle);
        // Exercise production's independent capture runtime. Stop its automatic
        // worker so the test controls the exact capture/publication interleaving.
        const connection = blk: {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            break :blk guard.connection.?.owner;
        };
        connection.stopping.store(true, .release);
        connection.wake.set(shared.handleLockIo());
        connection.worker.?.join();
        connection.worker = null;
        connection.stopping.store(false, .release);
        const owner = blk: {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            try guard.handle.db.setSchemaJson(alloc,
                \\{"version":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"body":{"type":"string"}},"additionalProperties":true}}}}
            );
            try guard.handle.db.addIndex(.{ .name = "body_text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = "original", .value = "{\"body\":\"original needle\"}" }}, .sync_level = .write });
            const maintenance_owner = guard.connection.?.owner;
            maintenance_owner.maintenance_pending = true;
            maintenance_owner.test_after_capture = .{ .ptr = &gate, .notify = Gate.notify };
            break :blk maintenance_owner;
        };
        var driver: MaintenancePhaseDriver(@TypeOf(owner)) = .{ .owner = owner, .started = &gate.started };
        const background = try std.Thread.spawn(.{}, @TypeOf(driver).run, .{&driver});
        var joined = false;
        defer if (!joined) {
            gate.allowed.set(shared.handleLockIo());
            background.join();
        };
        try driver.wait();
        for (0..8) |i| {
            if (mode != .bookkeeping) {
                const statement = try std.fmt.allocPrint(alloc, "INSERT INTO \"default\" (_id,body) VALUES ('other{d}','unrelated')", .{i});
                defer alloc.free(statement);
                try sqlFkRecoveryStatement(handle, statement);
            } else {
                // A primary-only bookkeeping commit moves the header and allocator,
                // while leaving every physical full-text input unchanged.
                const guard = public.enterHandle(handle, .exclusive).?;
                defer guard.leave();
                var txn = try guard.handle.db.core.store.beginWriteTxn();
                errdefer txn.abort();
                var bytes: [32]u8 = undefined;
                try txn.put("__antfly_test_bookkeeping", try std.fmt.bufPrint(&bytes, "{d}", .{i}));
                try txn.commit();
            }
        }
        if (index_changed) {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            // Native SQL may queue its index work. Publish an actual conflicting
            // target here so rejection proves the old bytes cannot overwrite a
            // newer owner's immutable artifact.
            try guard.handle.db.core.index_manager.text_lsm_storage.?.writeFileAbsolute("__antfly_lite/indexes/body_text/prepared.bin", "foreground index bytes");
        }
        gate.allowed.set(shared.handleLockIo());
        background.join();
        joined = true;
        try driver.result();
        owner.test_after_capture = null;
        if (index_changed) {
            try std.testing.expectEqual(error.EnrichmentWaitCanceled, gate.publication_error orelse return error.TestExpectedCancellation);
        } else if (gate.publication_error) |err| return err;

        if (index_changed) {
            // The target now belongs to a newer owner. The captured publication
            // must yield and retry, preserving the foreground artifact.
            if (!owner.maintenance_pending) return error.TestIndexChangeNotPending;
        }
        if (!index_changed) {
            // Prove progress in the captured turn, before any quiet-time drain.
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const progress = (try guard.handle.db.core.getStoreValue(alloc, "__antfly_test_detached_progress")) orelse return error.TestExpectedProgress;
            defer alloc.free(progress);
            try std.testing.expectEqualStrings("progress", progress);
            try std.testing.expect(owner.publication_stats.rebased > 0);
            const resolved = (try guard.handle.db.core.getStoreValue(alloc, "__antfly_test_resolver_artifact")) orelse return error.TestExpectedResolverArtifact;
            defer alloc.free(resolved);
            try std.testing.expectEqualStrings("resolver", resolved);
            try std.testing.expect(owner.publication_stats.replay_attempts >= 2);
            try std.testing.expectEqual(@as(u64, 0), owner.publication_stats.replay_refused);
        }
        for (0..64) |_| {
            if (!try owner.maintenanceTurnForTest()) break;
        }
        // Unrelated primary commits permit publication in the captured turn. After
        // index conflicts, a fresh turn must index the original without losing the
        // foreground rows or their searchable terms.
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const storage = guard.handle.db.core.index_manager.text_lsm_storage.?;
        const published = try storage.readFileAlloc(alloc, "__antfly_lite/indexes/body_text/prepared.bin", 1024);
        defer alloc.free(published);
        try std.testing.expectEqualStrings(if (index_changed) "foreground index bytes" else "prepared index bytes", published);
        var result = try guard.handle.db.search(alloc, .{ .index_name = "body_text", .full_text = .{ .match = .{ .field = "body", .text = "original needle" } }, .limit = 10 });
        defer result.deinit();
        try std.testing.expect(result.hits.len != 0);
        try std.testing.expectEqualStrings("original", result.hits[0].id);
        if (mode != .bookkeeping) {
            var unrelated = try guard.handle.db.search(alloc, .{ .index_name = "body_text", .full_text = .{ .match = .{ .field = "body", .text = "unrelated" } }, .limit = 10 });
            defer unrelated.deinit();
            try std.testing.expectEqual(@as(usize, 8), unrelated.hits.len);
        }
    }
}

test "capi SQL resolver input read sets fence negative reads and range phantoms" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-resolver-read-set");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    try guard.handle.db.reconfigureEnrichmentRuntimePaused(.{ .enable_without_producers = true });
    const runtime = guard.handle.db.resolution_runtime.?;
    try @import("antfly_local_sources").storage_db_resolution_runtime.testReplayReadTracking(runtime.store_handle.store);
}

test "capi SQL resolver publication fences captured inputs and resolver generations" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const resolution = @import("antfly_local_sources").storage_db_resolution_runtime;
    const k = @import("antfly_local_sources").storage_internal_keys;
    const Mode = enum { unchanged, unrelated, source, sibling, override, candidate, catalog, mixed, mixed_conflict, repeated };
    for ([_]Mode{ .unchanged, .unrelated, .source, .sibling, .override, .candidate, .catalog, .mixed, .mixed_conflict, .repeated }) |mode| {
        errdefer std.debug.print("resolver publication fence mode={s}\n", .{@tagName(mode)});
        var directory = try TestDirectory.init("capi-sql-resolver-input-fence");
        defer directory.cleanup();
        const path = try tempTestAflitePath(alloc, directory.path(), "database");
        defer alloc.free(path);
        defer cleanupTestFile(path);
        var options: capi.OpenOptions = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
        options.storage_kind = capi.storage_kind_lite;
        options.profile = capi.profile_native;
        var handle: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
        defer antfly_db_close(handle);
        const owner = blk: {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            break :blk guard.connection.?.owner;
        };
        owner.stopping.store(true, .release);
        owner.wake.set(shared.handleLockIo());
        owner.worker.?.join();
        owner.worker = null;
        owner.stopping.store(false, .release);
        const source = try k.artifactNamedPrefixAlloc(alloc, "doc", "asset", "mentions");
        defer alloc.free(source);
        const out = try k.resolutionArtifactKeyAlloc(alloc, "doc", "resolution");
        defer alloc.free(out);
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            _ = try guard.handle.db.core.upsertResolver(.{ .name = "review", .table = "default", .source_artifact = "mentions", .resolution_artifact = "resolution", .key_template = "{{ slug _entity.text }}", .config_generation = 1, .promote = false, .labels = &.{"Person"} });
            _ = try guard.handle.db.core.upsertResolver(.{ .name = "sibling", .table = "default", .source_artifact = "mentions", .resolution_artifact = "sibling", .key_template = "{{ slug _entity.text }}", .config_generation = 1, .promote = false, .labels = &.{"Org"} });
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"unchanged\"}" }}, .sync_level = .write });
            var txn = try guard.handle.db.core.store.beginWriteTxn();
            errdefer txn.abort();
            try txn.put(source, "{\"entities\":[{\"id\":\"e0\",\"label\":\"Person\",\"text\":\"Old Name\"}]}");
            try txn.commit();
            if (mode == .mixed or mode == .mixed_conflict) {
                // A second source is already resolved, making the captured record
                // contain both changed and unchanged decisions.
                try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc2", .value = "{}" }}, .sync_level = .write });
                const second = try k.artifactNamedPrefixAlloc(alloc, "doc2", "asset", "mentions");
                defer alloc.free(second);
                var second_txn = try guard.handle.db.core.store.beginWriteTxn();
                errdefer second_txn.abort();
                try second_txn.put(second, "{\"entities\":[{\"id\":\"e0\",\"label\":\"Person\",\"text\":\"Old Name\"}]}");
                try second_txn.commit();
                const runtime = guard.handle.db.resolution_runtime.?;
                var borrowed = runtime.store_handle.store;
                var adapter: resolution.DbArtifactStore(@TypeOf(borrowed)) = .{ .store = &borrowed, .index_manager = guard.handle.db.core.index_manager };
                const configs = try guard.handle.db.core.listResolvers(alloc);
                defer {
                    for (configs) |*cfg| cfg.deinit(alloc);
                    alloc.free(configs);
                }
                try resolution.processRecordKeys(alloc, configs, adapter.artifactStore(), null, &.{second}, runtime.write_ctx, runtime.write_fn, null, null);
            }
        }
        const Probe = struct {
            captured: std.Io.Event = .unset,
            handle: ?*anyopaque,
            mode: Mode,
            source: []const u8,
            out: []const u8,
            rejection: ?anyerror = null,
            failure: ?anyerror = null,
            fn notify(ptr: *anyopaque, root: *shared.Handle) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.captured.set(shared.handleLockIo());
                self.run(root) catch |err| {
                    self.failure = err;
                };
            }
            fn run(self: *@This(), root: *shared.Handle) !void {
                {
                    const guard = public.enterHandle(self.handle, .exclusive).?;
                    defer guard.leave();
                    if (self.mode == .catalog) {
                        _ = try guard.handle.db.core.upsertResolver(.{ .name = "review", .table = "default", .source_artifact = "mentions", .resolution_artifact = "resolution", .key_template = "changed/{{ slug _entity.text }}", .config_generation = 2, .promote = false, .labels = &.{"Person"} });
                    } else if (self.mode == .candidate) {
                        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "old_name", .value = "{\"name\":\"Canonical\"}" }}, .sync_level = .write });
                    } else if (self.mode != .unchanged and self.mode != .mixed and self.mode != .repeated) {
                        const a = std.heap.c_allocator;
                        const key = switch (self.mode) {
                            .source => try a.dupe(u8, self.source),
                            .mixed_conflict => try k.artifactNamedPrefixAlloc(a, "doc2", "asset", "mentions"),
                            .sibling => try k.resolutionArtifactKeyAlloc(a, "doc", "sibling"),
                            .override => try resolution.reviewOverrideArtifactKeyAlloc(a, "doc", "mentions", "resolution"),
                            else => try a.dupe(u8, "unrelated"),
                        };
                        defer a.free(key);
                        var txn = try guard.handle.db.core.store.beginWriteTxn();
                        errdefer txn.abort();
                        try txn.put(key, "{\"entities\":[]}");
                        try txn.commit();
                    }
                }
                const runtime = root.db.resolution_runtime.?;
                var borrowed = runtime.store_handle.store;
                var adapter: resolution.DbArtifactStore(@TypeOf(borrowed)) = .{ .store = &borrowed, .index_manager = root.db.core.index_manager };
                const a = std.heap.c_allocator;
                const resolvers = try root.db.core.listResolvers(a);
                defer {
                    for (resolvers) |*cfg| cfg.deinit(a);
                    a.free(resolvers);
                }
                const second = try k.artifactNamedPrefixAlloc(a, "doc2", "asset", "mentions");
                defer a.free(second);
                const changed = if (self.mode == .mixed or self.mode == .mixed_conflict) &[_][]const u8{ self.source, second } else &[_][]const u8{self.source};
                const replay_before = root.db.core.nextDerivedSequence();
                resolution.processRecordKeys(a, resolvers, adapter.artifactStore(), null, changed, runtime.write_ctx, runtime.write_fn, null, null) catch |err| {
                    if (err != error.EnrichmentWaitCanceled and err != error.EnrichmentSourceChanged) return err;
                    self.rejection = err;
                };
                if (self.mode == .repeated) {
                    // Refreshing the detached checkpoint after the first
                    // publication makes its output the second record's input.
                    // Both records must finish in this same captured turn.
                    try resolution.processRecordKeys(a, resolvers, adapter.artifactStore(), null, changed, runtime.write_ctx, runtime.write_fn, null, null);
                }
                // Inspect before the ordinary maintenance pass can retry from
                // a new snapshot and publish a fresh, valid decision.
                const guard = public.enterHandle(self.handle, .read).?;
                defer guard.leave();
                if (self.mode == .mixed) {
                    try std.testing.expectEqual(replay_before + 2, root.db.core.nextDerivedSequence());
                    try std.testing.expectEqual(@as(u64, 1), guard.connection.?.owner.publication_stats.replay_attempts);
                    try std.testing.expectEqual(@as(u64, 0), guard.connection.?.owner.publication_stats.replay_refused);
                }
                const value = try guard.handle.db.core.getStoreValue(a, self.out);
                defer if (value) |bytes| a.free(bytes);
                if (self.rejection != null) try std.testing.expect(value == null) else try std.testing.expect(value != null);
            }
        };
        var probe: Probe = .{ .handle = handle, .mode = mode, .source = source, .out = out };
        owner.test_after_capture = .{ .ptr = &probe, .notify = Probe.notify };
        owner.maintenance_pending = true;
        var driver: MaintenancePhaseDriver(@TypeOf(owner)) = .{ .owner = owner, .started = &probe.captured };
        try driver.advance();
        owner.test_after_capture = null;
        if (probe.failure) |err| return err;
        try std.testing.expectEqual(mode != .unchanged and mode != .unrelated and mode != .mixed and mode != .repeated, probe.rejection != null);
    }
}

test "capi SQL maintenance advances every captured full text prefix during steady appends" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-steady-append-progress");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try guard.handle.db.addIndex(.{ .name = "body_text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "original", .value = "{\"body\":\"needle\"}" }}, .sync_level = .write });
    }
    const Append = struct {
        captured: std.Io.Event = .unset,
        handle: ?*anyopaque,
        count: usize = 0,
        target: u64 = 0,
        failure: ?anyerror = null,
        fn notify(ptr: *anyopaque, root: *shared.Handle) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.captured.set(shared.handleLockIo());
            self.target = root.db.core.nextDerivedSequence();
            self.append() catch |err| {
                self.failure = err;
            };
        }
        fn append(self: *@This()) !void {
            const guard = public.enterHandle(self.handle, .exclusive).?;
            defer guard.leave();
            var key: [64]u8 = undefined;
            const name = try std.fmt.bufPrint(&key, "append{d}", .{self.count});
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = name, .value = "{\"body\":\"continuous\"}" }}, .sync_level = .write });
            self.count += 1;
        }
    };
    var append: Append = .{ .handle = handle };
    owner.test_after_capture = .{ .ptr = &append, .notify = Append.notify };
    defer owner.test_after_capture = null;
    for (0..4) |_| {
        owner.maintenance_pending = true;
        append.captured.reset();
        var driver: MaintenancePhaseDriver(@TypeOf(owner)) = .{ .owner = owner, .started = &append.captured };
        try driver.advance();
        if (append.failure) |err| return err;
        // A foreground append moves the tip in every turn. Inspect durable
        // coverage before another maintenance turn or any search/idle drain.
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const debt = try guard.handle.db.listDerivedReplayDebt(alloc);
        defer {
            for (debt) |*item| item.deinit(alloc);
            alloc.free(debt);
        }
        var found = false;
        for (debt) |item| if (std.mem.eql(u8, item.index_name, "body_text")) {
            found = true;
            try std.testing.expect(item.applied_sequence >= append.target);
        };
        try std.testing.expect(found);
        const json = try public.pendingWorkStatsJson(guard.handle);
        defer freeRawBuffer(json.ptr, json.len);
        const parsed = try std.json.parseFromSlice(std.json.Value, alloc, json.ptr.?[0..json.len], .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("index_replay_debt").?.array.items.len != 0);
        // Publications reach the writer while the foreground keeps moving its
        // tip. (Snapshots now adopt the writer's tip after each forwarded
        // write instead of being rebased at admission, so `rebased` no
        // longer measures this; lite-writer-authority.md §4.2.)
        const publications = parsed.value.object.get("background_publications").?.object;
        try std.testing.expect(publications.get("attempts").?.integer > publications.get("refused").?.integer);
    }
    try std.testing.expectEqual(@as(usize, 4), append.count);
}

test "capi SQL missing namespace forces coordinated catalog validation" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-missing-namespace-validation");
    defer directory.cleanup();
    const path = try tempTestAflitePath(alloc, directory.path(), "database");
    defer alloc.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .handle = guard.handle, .db = &guard.handle.db, .table_name = "default" };
    try std.testing.expect(!try adapter.localRequiresCoordination());
    try guard.handle.embedded_table_errors.put(guard.handle.alloc, "broken", "InvalidSchema");
    try std.testing.expect(try adapter.localRequiresCoordination());
    try std.testing.expectError(error.IntegrityCatalogUnavailable, adapter.localCatalog(alloc, 1));
    // A named namespace with missing declarations is equally unavailable;
    // metadata-only discovery must not silently discard possible constraints.
    const name = try guard.handle.alloc.dupe(u8, "broken");
    try guard.handle.embedded_table_records.putNoClobber(guard.handle.alloc, name, 2);
    try std.testing.expect(try adapter.localRequiresCoordination());
}

test "capi SQL maintenance capture queues after bounded foreground contention" {
    try public.testMaintenanceCaptureAdmission();
}

test "capi SQL file replacement joins the canonical connection queue" {
    try public.testPathReplacementAdmission();
}

test "capi SQL detached renewal releases the mutex and rejects changed tenure" {
    if (builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Runtime = std.meta.Child(std.meta.Child(@FieldType(db_mod.DB, "enrichment_runtime")));
    try Runtime.testDetachedLeaseRenewal();
}

test "capi SQL runtime refresh fences serving inputs while reusing lease and shadow bookkeeping" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = shared.handleLockIo();
    var directory = try TestDirectory.init("capi-runtime-reuse");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(io);
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    // The stopped worker no longer releases the lane's idle parked lease.
    owner.writer_lane.releaseParkedForTest();
    owner.gate.mutex.lockUncancelable(io);
    defer owner.gate.mutex.unlock(io);
    var path_lease = try lite_backend.native.lockWriterPathWithIo(a, io, path);
    defer path_lease.close();
    for ([_]enum { lease_add, lease_delete, shadow, serving, metadata, primary, retired_checkpoint }{
        .lease_add, .lease_delete, .shadow, .serving, .metadata, .primary, .retired_checkpoint,
    }) |change| {
        const before = owner.current.?;
        {
            var writer = try lite_backend.native.NativeFile.openWithIo(a, io, path, .{ .externally_locked = true });
            defer writer.close();
            switch (change) {
                .lease_add => try writer.putCatalogRecord(lite_backend.native.NativeFile.artifact_lease_key_prefix ++ "refresh-probe", "lease"),
                .lease_delete => try writer.putCatalogBatch(&.{.{ .key = lite_backend.native.NativeFile.artifact_lease_key_prefix ++ "refresh-probe", .is_delete = true }}),
                .shadow, .serving => {
                    const indexes = try before.db.core.listIndexes(a);
                    defer {
                        for (indexes) |*index| index.deinit(a);
                        a.free(indexes);
                    }
                    const key = try std.fmt.allocPrint(a, "{s}/indexes/{s}/refresh-probe.bin", .{ before.db.core.index_manager.base_path, if (change == .shadow) "unpublished-shadow" else indexes[0].name });
                    defer a.free(key);
                    try writer.putIndexCatalogRecord(key, "physical input");
                },
                .metadata => try writer.putCatalogRecord("runtime-probe", "changed"),
                .primary => try writer.putDocument("runtime-probe", "{}"),
                .retired_checkpoint => {
                    try writer.putCatalogRecord(lite_backend.native.NativeFile.artifact_lease_key_prefix ++ "evict-a", "lease");
                    try writer.putCatalogRecord(lite_backend.native.NativeFile.artifact_lease_key_prefix ++ "evict-b", "lease");
                },
            }
        }
        const after = try owner.refresh();
        if (change == .lease_add or change == .lease_delete or change == .shadow)
            try std.testing.expectEqual(before, after)
        else
            try std.testing.expect(before != after);
    }
}

test "capi graph replacement retains indexed serving edges across deferred reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("graph-replacement-visible-reopen");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    // A manual owner makes the source visibility and unfinished replacement
    // deterministic, rather than racing a background replay or using sleeps.
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(
        \\{"name":"old","kind":"graph","edge_types":[{"name":"links","field":"links"}]}
    )));
    var inserted: capi.Buffer = .{};
    // No-gap replacement preserves the old generation's visible contents.
    // A write-only receipt does not establish that those contents are indexed.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .fromSlice(
        \\{"inserts":{"a":{"links":["b"]},"b":{}},"sync_level":"full_index"}
    ), &inserted));
    freeRawBuffer(inserted.ptr, inserted.len);
    antfly_db_close(handle);
    handle = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &handle));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(
        \\{"name":"new","kind":"graph","replaces":"old","edge_types":[{"name":"links","field":"links"}]}
    )));
    {
        const guard = public.enterHandle(handle, .read).?;
        defer guard.leave();
        try std.testing.expect(guard.handle.database().core.index_manager.get("old") != null);
        try std.testing.expect(guard.handle.database().core.index_manager.get("new") == null);
    }
    var response: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(handle, .fromSlice(
        \\{"graph_queries":{"q":{"index":"old","traverse":{"start":{"keys":["a"]},"direction":"out","edge_types":["links"],"max_depth":1,"limit":10}}},"limit":1}
    ), &response));
    defer freeRawBuffer(response.ptr, response.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, response.ptr.?[0..response.len], .{});
    defer parsed.deinit();
    const nodes = parsed.value.object.get("responses").?.array.items[0].object.get("graph_results").?.object.get("q").?.object.get("nodes").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), nodes.len);
    try std.testing.expectEqualStrings("b", nodes[0].object.get("key").?.string);
}

test "capi native replacement wait observes its background owner without rebuilding" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-replacement-observer");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    // Simulate a paused native builder while preserving its ownership. Only
    // explicit scheduler turns below may mutate its reservation.
    defer owner.worker = null;
    owner.stopping.store(false, .release);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(
        \\{"name":"old","type":"graph","edge_types":[{"name":"R","field":"links"}]}
    )));
    var inserted: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .fromSlice(
        \\{"inserts":{"source":{"links":["target"]}}}
    ), &inserted));
    freeRawBuffer(inserted.ptr, inserted.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(
        \\{"name":"new","type":"graph","replaces":"old","edge_types":[{"name":"R","field":"links"}]}
    )));
    const Reservation = struct {
        fn bytes(allocator: std.mem.Allocator, id: ?*anyopaque) ![]u8 {
            const guard = public.enterHandle(id, .read).?;
            defer guard.leave();
            const jobs = try guard.handle.database().graphReplacementStatusAlloc(allocator);
            defer jobs.deinit();
            try std.testing.expectEqual(@as(usize, 1), jobs.value.len);
            return std.json.Stringify.valueAlloc(allocator, jobs.value, .{});
        }
    };
    const before = try Reservation.bytes(a, handle);
    defer a.free(before);
    const rounds_before = owner.publication_stats.maintenance_rounds;
    try std.testing.expectEqual(capi.ErrorCode.busy, antfly_db_add_index_json(handle, .fromSlice(
        \\{"name":"new","type":"graph","replaces":"old","wait":{"timeout_ms":1000},"edge_types":[{"name":"R","field":"links"}]}
    )));
    const after = try Reservation.bytes(a, handle);
    defer a.free(after);
    try std.testing.expectEqualStrings(before, after);
    // Foreground status/waits do not impersonate a background scheduler round.
    try std.testing.expectEqual(rounds_before, owner.publication_stats.maintenance_rounds);
    for (0..32) |_| if (!try owner.maintenanceTurnForTest()) break;
    try std.testing.expect(owner.publication_stats.maintenance_rounds > rounds_before);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(
        \\{"name":"new","type":"graph","replaces":"old","wait":{"timeout_ms":0},"edge_types":[{"name":"R","field":"links"}]}
    )));
}

test "capi native idle maintenance discovers resolver debt after producer checkpoint" {
    try testNativeIdleResolverDebt(false, false, null);
}

test "capi native idle maintenance discovers persisted enrichment target beyond journal" {
    try testNativeIdleResolverDebt(true, false, null);
}

test "capi native idle maintenance continues resolver replay after TTL failure" {
    try testNativeIdleResolverDebt(false, true, null);
}

test "capi native idle maintenance discovers cursor-only resolver debt" {
    const catalog = @import("antfly_local_sources").storage_db_catalog_resolver_catalog;
    for ([_][]const u8{ catalog.reresolve_resume_key, catalog.reresolve_repair_resume_key }) |cursor|
        try testNativeIdleResolverDebt(false, false, cursor);
}

fn testNativeIdleResolverDebt(notified_tail: bool, ttl_failure: bool, cursor: ?[]const u8) !void {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-resolver-durable-debt");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    options.flags |= capi.open_flag_generated_enrichment_replay;
    if (ttl_failure) {
        options.flags |= capi.open_flag_ttl_cleanup;
        options.ttl_cleanup_enabled = true;
        options.ttl_cleanup_lease_owned = true;
        options.ttl_cleanup_grace_period_ns = 0;
    }
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const Pause = struct {
        fn run(db_handle: ?*anyopaque) !std.meta.Child(@FieldType(shared.Handle, "maintenance_owner")) {
            const guard = public.enterHandle(db_handle, .exclusive).?;
            const owner = guard.connection.?.owner;
            guard.leave();
            owner.stopping.store(true, .release);
            owner.wake.set(shared.handleLockIo());
            owner.worker.?.join();
            owner.worker = null;
            owner.stopping.store(false, .release);
            return owner;
        }
    };
    var owner = try Pause.run(handle);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const database = &guard.handle.db;
        try database.addIndex(.{ .name = "kg", .kind = .graph, .config_json =
            \\{"source":{"artifact":"extraction","path":"$.relations[*]","format":"extraction_relation","mention_edge_type":"about"},"artifact":{"name":"extraction","kind":"asset","source":{"type":"field","value":"payload"},"content_type":"application/json"},"edge_types":[{"name":"about"}]}
        });
        _ = try database.upsertResolverWithResultOptions(.{
            .name = "concepts",
            .table = "default",
            .source_artifact = "extraction",
            .resolution_artifact = "resolution",
            .key_template = "entity/{{ uslug _entity.text }}",
            .promote = false,
            .inline_managed = true,
        }, .{ .drain_backfill = false });
        const document = try std.json.Stringify.valueAlloc(a, .{ .payload = "{\"entities\":[{\"id\":\"a\",\"text\":\"Antfly\",\"label\":\"technology\"}],\"relations\":[]}" }, .{});
        defer a.free(document);
        try database.batch(.{ .writes = &.{.{ .key = "seed", .value = document }}, .sync_level = .write });
        // Simulate a process/turn boundary after the producer checkpoint but
        // before resolver replay. Durable work must not depend on a wake flag.
        for (0..8) |_| {
            const target = database.core.nextDerivedSequence();
            try database.runEnrichmentUntil(target);
            if (database.core.nextDerivedSequence() == target) break;
        }
        const stats = database.pendingWorkStats();
        try std.testing.expect(stats.enrichment.applied_sequence >= database.core.nextDerivedSequence());
        try std.testing.expect(stats.resolution.catch_up_required);
        if (cursor) |key| {
            try database.runUntilIdle();
            const settled = database.pendingWorkStats();
            try std.testing.expect(!settled.resolution.catch_up_required);
            try std.testing.expect(!settled.promotion.catch_up_required);
            // Leave no harmless generated/derived tail that could admit a
            // maintenance turn independently of the backfill cursor.
            const target = database.core.nextDerivedSequence();
            for ([_][]const u8{ "generated", "resolution", "promotion" }) |scope| {
                var checkpoint = try db_mod.enrichment_state.loadProjectionCheckpoint(a, database.core.store, scope);
                checkpoint.applied_sequence = target;
                try db_mod.enrichment_state.saveProjectionCheckpoint(database.core.store, scope, checkpoint);
            }
            // A durable backfill can be admitted without appending replay
            // records. Equal watermarks must not make the owner skip it.
            try database.core.store.putBatch(&.{.{ .key = key, .value = "" }}, &.{});
            if (database.resolution_runtime) |runtime| runtime.notifyBackfill();
            try std.testing.expect(database.pendingWorkStats().resolution.catch_up_required);
        }
        if (notified_tail) {
            const target = database.core.nextDerivedSequence() + 1;
            database.enrichment_runtime.?.notifySequence(target);
            try db_mod.enrichment_state.saveRuntimeStatus(database.core.store, "generated", .{ .target_sequence = target });
        }
        if (ttl_failure) {
            try database.core.index_manager.aggregateAuthoritativeReaderVersion(database.core.store, 4);
            // A bad independent expiry page must remain visible without
            // preventing resolver/promotion replay from advancing.
            const keys = @import("antfly_local_sources").storage_internal_keys;
            const bad_key = try std.mem.concat(a, u8, &.{ &keys.graph_edge_expiration_index_prefix, &[_]u8{ 0, 0, 0, 0, 0, 0, 0, 1 }, "bad" });
            defer a.free(bad_key);
            try database.core.store.putBatch(&.{.{ .key = bad_key, .value = "bad" }}, &.{});
        }
        owner.maintenance_pending = false;
        owner.maintenance_round_pending = false;
    }
    // A fresh owner must rediscover the debt without any process-local wake.
    antfly_db_close(handle);
    handle = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &handle));
    owner = try Pause.run(handle);
    if (cursor != null) {
        const guard = public.enterHandle(handle, .read).?;
        defer guard.leave();
        const pending = guard.handle.db.pendingWorkStats();
        const target = guard.handle.db.core.nextDerivedSequence();
        try std.testing.expect(pending.enrichment.applied_sequence >= target);
        try std.testing.expect(pending.resolution.applied_sequence >= target);
        try std.testing.expect(pending.promotion.applied_sequence >= target);
        try std.testing.expect(pending.resolution.catch_up_required);
        owner.maintenance_pending = false;
        owner.maintenance_round_pending = false;
    }
    var ttl_failures: usize = 0;
    for (0..64) |_| {
        const pending = owner.maintenanceTurnForTest() catch |err| {
            if (!ttl_failure or err != error.InvalidGraphTtlCandidate) return err;
            ttl_failures += 1;
            continue;
        };
        if (!pending) break;
    }
    if (ttl_failure) try std.testing.expectEqual(@as(usize, 1), ttl_failures);
    const guard = public.enterHandle(handle, .read).?;
    defer guard.leave();
    const stats = guard.handle.db.pendingWorkStats();
    try std.testing.expect(stats.enrichment.applied_sequence >= stats.enrichment.target_sequence);
    try std.testing.expect(!stats.resolution.catch_up_required);
    try std.testing.expect(!stats.promotion.catch_up_required);
    if (cursor) |key| {
        var probe = try guard.handle.db.core.store.beginProbeTxn();
        defer probe.abort();
        try std.testing.expectError(error.NotFound, probe.get(key));
    }
    if (ttl_failure) {
        var ttl = guard.handle.db.ttl_runtime.?.stats();
        owner.overlayTtlStats(&guard.handle.db, &ttl);
        try std.testing.expect(ttl.error_count > 0);
        try std.testing.expect(owner.publication_stats.maintenance_errors > 0);
    }
}

test "capi native resolver maintenance retries transient inference and survives reopen" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const producer = @import("antfly_local_sources").storage_db_enrichment_asset_producer;
    const Fixture = struct {
        failures: usize = 0,
        successful: usize = 0,
        fn memory(_: *anyopaque, _: std.mem.Allocator, _: []const producer.Request) !@import("antfly_inference_work").InvocationMemoryPlan {
            return .{ .attachment_transport = .data_uri, .fixed_bytes = 16 << 20, .allocator_limit_bytes = 16 << 20, .max_result_bytes_per_item = 1 << 20, .max_result_bytes = 1 << 20 };
        }
        fn produce(ptr: *anyopaque, a: std.mem.Allocator, _: producer.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // Admission pressure and an open provider circuit must preserve
            // durable replay debt, not require another foreground write.
            if (self.failures < 2) {
                self.failures += 1;
                return if (self.failures == 1) error.ResourceTemporarilyUnavailable else error.InferenceCircuitOpen;
            }
            self.successful += 1;
            return a.dupe(u8, "{\"entities\":[{\"id\":\"a\",\"text\":\"Antfly\",\"label\":\"technology\"}],\"relations\":[]}");
        }
        fn produceBounded(ptr: *anyopaque, a: std.mem.Allocator, request: producer.Request, context: producer.InvocationContext) ![]u8 {
            try context.check();
            return produce(ptr, a, request);
        }
        fn notify(ptr: *anyopaque, root: *shared.Handle) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!root.db_live) return;
            const runtime = root.db.enrichment_runtime orelse return;
            runtime.config.asset_producer = .{ .ptr = self, .vtable = &.{ .produce = produce, .produce_with_context = produceBounded, .foreground_bounded = true, .invocation_memory_for_requests = memory } };
            runtime.config.inline_retry_max_attempts = 1;
        }
        fn pause(handle: ?*anyopaque) !std.meta.Child(@FieldType(shared.Handle, "maintenance_owner")) {
            const owner = blk: {
                const guard = public.enterHandle(handle, .exclusive).?;
                defer guard.leave();
                break :blk guard.connection.?.owner;
            };
            owner.stopping.store(true, .release);
            owner.wake.set(shared.handleLockIo());
            owner.worker.?.join();
            owner.worker = null;
            owner.stopping.store(false, .release);
            return owner;
        }
    };
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-resolver-retry");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    options.flags |= capi.open_flag_generated_enrichment_replay;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer if (handle != null) antfly_db_close(handle);
    var owner = try Fixture.pause(handle);
    var fixture: Fixture = .{};
    owner.test_after_capture = .{ .ptr = &fixture, .notify = Fixture.notify };
    try std.testing.expectEqual(capi.ErrorCode.ok, struct {
        extern fn antfly_db_create_table_json(?*anyopaque, capi.Slice, capi.Slice) capi.ErrorCode;
    }.antfly_db_create_table_json(handle, .fromSlice("concepts"), .fromSlice("{}")));
    const config =
        \\{"source":{"artifact":"extraction","path":"$.relations[*]","format":"extraction_relation","mention_edge_type":"about"},"artifact":{"name":"extraction","kind":"asset","source":{"type":"field","value":"text"},"content_type":"application/json","producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}}},"edge_types":[{"name":"about"}],"resolvers":[{"name":"concepts","table":"concepts","source_artifact":"extraction","resolution_artifact":"resolution","key_template":"concept/{{ uslug _entity.text }}"}]}
    ;
    const index = try std.json.Stringify.valueAlloc(a, .{ .name = "kg", .kind = "graph", .config_json = config }, .{});
    defer a.free(index);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(index)));
    for (0..30) |i| {
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const key = try std.fmt.allocPrint(a, "d{d}", .{i});
            defer a.free(key);
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = key, .value = "{\"text\":\"Antfly\"}" }}, .sync_level = .write });
            owner.maintenance_pending = true;
        }
        _ = try owner.maintenanceTurnForTest();
    }
    try std.testing.expect(fixture.failures > 0);
    antfly_db_close(handle);
    handle = null;
    // Reopen with unfinished work and no new mutation or foreground drain.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &handle));
    owner = try Fixture.pause(handle);
    owner.test_after_capture = .{ .ptr = &fixture, .notify = Fixture.notify };
    for (0..160) |_| {
        if (!try owner.maintenanceTurnForTest()) break;
        try shared.handleLockIo().sleep(.fromMilliseconds(25), .awake);
    }
    try std.testing.expectEqual(@as(usize, 2), fixture.failures);
    try std.testing.expect(fixture.successful >= 30);
    const guard = public.enterHandle(handle, .read).?;
    defer guard.leave();
    const stats = guard.handle.db.pendingWorkStats();
    try std.testing.expect(stats.enrichment.applied_sequence >= stats.enrichment.target_sequence);
    try std.testing.expect(!stats.resolution.catch_up_required);
    if (stats.promotion.catch_up_required) std.debug.print("resolver reopen stats={f} publications={f}\n", .{ std.json.fmt(stats, .{}), std.json.fmt(owner.publication_stats, .{}) });
    try std.testing.expect(!stats.promotion.catch_up_required);
    try std.testing.expectEqual(@as(?[]const u8, null), owner.publication_stats.last_maintenance_error);
}

test "capi native bounded admission coalesces allocator proof outside publication gates" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-capacity-proof");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    var second: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &second));
    defer antfly_db_close(second);
    var limit: u64 = 0;
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const store = guard.handle.owned_lite_backend.?.native_docstore.?;
        const file = &store.file;
        try file.completeAllocatorVerification();
        const large: [32768]u8 = @splat('v');
        var keys: [32][32]u8 = undefined;
        var batch: [32]lite_backend.native.CatalogMutation = undefined;
        for (&batch, &keys, 0..) |*mutation, *key, i| mutation.* = .{ .key = try std.fmt.bufPrint(key, "test/free-{d}", .{i}), .value = &large };
        try file.putCatalogBatch(&batch);
        for (&batch) |*mutation| mutation.* = .{ .key = mutation.key, .is_delete = true };
        try file.putCatalogBatch(&batch);
        for (0..8) |_| _ = try file.reclaimPages(4096);
        try std.testing.expect((try file.allocatorStats()).?.reusable_pages > 64);
        limit = (try file.file.stat(file.runtime())).size;
        store.maintenance_policy.options.max_storage_bytes = limit;
        file.max_file_bytes = limit;
        file.free_pages_verified = false;
        owner.maintenance_storage_pending = true;
    }
    const Probe = struct {
        owner: @TypeOf(owner),
        path: []const u8,
        second: ?*anyopaque,
        calls: usize = 0,
        failure: ?anyerror = null,
        worker: ?std.Thread = null,
        worker_failure: ?anyerror = null,
        waiting: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),
        fn write(self: *@This()) !void {
            const guard = public.enterHandle(self.second, .exclusive).?;
            defer guard.leave();
            try std.testing.expect(guard.entry_error == null);
            try std.testing.expect(guard.connection.?.owner == self.owner);
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = "second", .value = "{\"body\":\"waits for reader teardown\"}" }}, .sync_level = .write });
        }
        fn run(self: *@This()) void {
            self.write() catch |err| {
                self.worker_failure = err;
            };
            self.done.store(true, .release);
        }
        fn onWait(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.waiting.store(true, .release);
        }
        fn check(self: *@This(), reader: *lite_backend.native.NativeFile) !void {
            try std.testing.expect(self.owner.gate.mutex.tryLock());
            self.owner.gate.mutex.unlock(shared.handleLockIo());
            var lease = try lite_backend.native.lockWriterPathWithIo(a, shared.handleLockIo(), self.path);
            lease.close();
            // The worker yields to the admission proof instead of duplicating
            // its graph walk or waiting for it while holding the owner gate.
            for (0..2) |_| try std.testing.expect(try self.owner.maintenanceTurnForTest());
            try std.testing.expect(!self.owner.current.?.owned_lite_backend.?.native_docstore.?.file.free_pages_verified);
            const cursor = self.owner.maintenance_table_cursor;
            self.owner.maintenance_table_cursor = 1;
            defer self.owner.maintenance_table_cursor = cursor;
            try std.testing.expect(self.owner.maintenanceWaitMillisForTest(true) >= 100);
            try std.testing.expectEqual(@as(usize, 1), self.calls);
            // Reproduce the interval after publishing verification but before
            // closing its reader. The second connection must still queue off
            // the publication gates, rather than fail to reuse at the cap.
            try reader.completeAllocatorVerification();
            self.owner.gate.mutex.lockUncancelable(shared.handleLockIo());
            {
                defer self.owner.gate.mutex.unlock(shared.handleLockIo());
                var publication = try lite_backend.native.lockWriterPathWithIo(a, shared.handleLockIo(), self.path);
                defer publication.close();
                try self.owner.current.?.owned_lite_backend.?.native_docstore.?.file.inheritAllocatorVerification(reader);
            }
            self.worker = try std.Thread.spawn(.{}, run, .{self});
            const io = shared.handleLockIo();
            const deadline = std.Io.Clock.awake.now(io).nanoseconds + 5 * std.time.ns_per_s;
            while (!self.waiting.load(.acquire) and !self.done.load(.acquire)) {
                if (std.Io.Clock.awake.now(io).nanoseconds >= deadline) return error.CapacityWaitTimeout;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
            try std.testing.expect(self.waiting.load(.acquire));
            try std.testing.expect(!self.done.load(.acquire));
            try std.testing.expect(self.owner.gate.mutex.tryLock());
            self.owner.gate.mutex.unlock(io);
            var available = try lite_backend.native.lockWriterPathWithIo(a, io, self.path);
            available.close();
        }
        fn notify(raw: *anyopaque, reader: *lite_backend.native.NativeFile) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.check(reader) catch |err| {
                self.failure = err;
            };
        }
    };
    var probe = Probe{ .owner = owner, .path = path, .second = second };
    defer if (probe.worker) |worker| worker.join();
    owner.test_allocator_wait = .{ .ptr = &probe, .notify = Probe.onWait };
    defer owner.test_allocator_wait = null;
    owner.test_after_allocator_capture = .{ .ptr = &probe, .notify = Probe.notify };
    defer owner.test_after_allocator_capture = null;
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        const file = &guard.handle.owned_lite_backend.?.native_docstore.?.file;
        try std.testing.expect(file.free_pages_verified);
        const reused = (try file.allocatorStats()).?.reused_pages;
        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"reuses capacity\"}" }}, .sync_level = .write });
        try std.testing.expect((try file.allocatorStats()).?.reused_pages > reused);
        try std.testing.expect((try file.file.stat(file.runtime())).size <= limit);
        try std.testing.expect((try file.check()).valid);
    }
    if (probe.worker) |worker| {
        worker.join();
        probe.worker = null;
    }
    if (probe.failure) |err| return err;
    if (probe.worker_failure) |err| return err;
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    // Completion restores immediate progress between namespaces, rather than
    // charging every table another wait quantum.
    const cursor = owner.maintenance_table_cursor;
    owner.maintenance_table_cursor = 1;
    defer owner.maintenance_table_cursor = cursor;
    try std.testing.expectEqual(@as(i64, 0), owner.maintenanceWaitMillisForTest(true));
}

test "capi native close certifies allocator before the next process opens sources" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-certified-reopen");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    for (0..3) |process| {
        var handle: ?*anyopaque = null;
        const result = if (process == 0) antfly_db_create_with_options(path, &options, &handle) else antfly_db_open_with_options(path, &options, &handle);
        try std.testing.expectEqual(capi.ErrorCode.ok, result);
        defer if (handle != null) antfly_db_close(handle);
        const owner = blk: {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            break :blk guard.connection.?.owner;
        };
        owner.stopping.store(true, .release);
        owner.wake.set(shared.handleLockIo());
        owner.worker.?.join();
        owner.worker = null;
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const file = &guard.handle.owned_lite_backend.?.native_docstore.?.file;
            if (process == 0) try file.completeAllocatorVerification() else try std.testing.expect(file.free_pages_verified);
            const reused = (try file.allocatorStats()).?.reused_pages;
            const large: [32768]u8 = @splat('x');
            for (0..12) |_| try file.putCatalogRecord("test/free-pool", &large);
            try file.deleteCatalogRecord("test/free-pool");
            _ = try file.reclaimPages(4096);
            if (process != 0) try std.testing.expect((try file.allocatorStats()).?.reused_pages > reused);
            try std.testing.expect((try file.check()).valid);
            try std.testing.expect(file.free_pages_verified);
        }
        // Exercise the certificate with real managed SQL index sources too;
        // opening their read leases must preserve inherited verification.
        if (process == 0) try sqlFkRecoveryStatement(handle, "CREATE TABLE certified(n BIGINT PRIMARY KEY)");
        var statement: [160]u8 = undefined;
        try sqlFkRecoveryStatement(handle, try std.fmt.bufPrint(&statement, "INSERT INTO certified(_id,n) VALUES ('row-{d}',{d})", .{ process, process }));
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const file = &guard.handle.owned_lite_backend.?.native_docstore.?.file;
            try std.testing.expect(file.free_pages_verified);
            try std.testing.expect((try file.check()).valid);
        }
        antfly_db_close(handle);
        handle = null;
        var probe = try lite_backend.native.NativeFile.openWithIo(a, shared.handleLockIo(), path, .{ .read_only = true, .internal_reader = true });
        defer probe.close();
        try std.testing.expect(try probe.inheritAllocatorCertificate());
    }
}

test "capi native foreground reuses free pages during a captured worker turn" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-captured-reuse");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const file = &guard.handle.owned_lite_backend.?.native_docstore.?.file;
        const large: [32768]u8 = @splat('x');
        for (0..16) |_| try file.putCatalogRecord("test/free-pool", &large);
        try file.deleteCatalogRecord("test/free-pool");
        _ = try file.reclaimPages(4096);
        try std.testing.expect((try file.allocatorStats()).?.reusable_pages > 16);
        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"captured\"}" }}, .sync_level = .write });
        owner.maintenance_pending = true;
    }
    const Fixture = struct {
        handle: ?*anyopaque,
        ran: bool = false,
        failure: ?anyerror = null,
        fn check(self: *@This()) !void {
            const guard = public.enterHandle(self.handle, .exclusive).?;
            defer guard.leave();
            const file = &guard.handle.owned_lite_backend.?.native_docstore.?.file;
            const before = (try file.allocatorStats()).?.reused_pages;
            for (0..4) |i| try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = if (i % 2 == 0) "{\"body\":\"concurrent-a\"}" else "{\"body\":\"concurrent-b\"}" }}, .sync_level = .write });
            try std.testing.expect((try file.allocatorStats()).?.reused_pages > before);
        }
        fn notify(raw: *anyopaque, snapshot: *shared.Handle) void {
            if (!snapshot.db_live) return;
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.ran = true;
            self.check() catch |err| {
                self.failure = err;
            };
        }
    };
    var fixture = Fixture{ .handle = handle };
    owner.test_after_capture = .{ .ptr = &fixture, .notify = Fixture.notify };
    defer owner.test_after_capture = null;
    _ = try owner.maintenanceTurnForTest();
    if (fixture.failure) |err| return err;
    try std.testing.expect(fixture.ran);
}

test "capi SQL native maintenance carries orphan sweep progress across replay snapshots" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = shared.handleLockIo();
    const Native = lite_backend.native.NativeFile;
    var directory = try TestDirectory.init("capi-native-orphan-progress");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(io);
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    const MovingTip = struct {
        handle: ?*anyopaque,
        status: capi.ErrorCode = .ok,
        fn notify(ptr: *anyopaque, _: *shared.Handle) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var response: capi.Buffer = .{};
            self.status = antfly_db_batch_json(self.handle, .fromSlice("{\"inserts\":{\"concurrent\":{\"body\":\"advances the captured tip\"}},\"sync_level\":\"write\"}"), &response);
            freeRawBuffer(response.ptr, response.len);
        }
    };
    var moving_tip = MovingTip{ .handle = handle };
    owner.test_after_capture = .{ .ptr = &moving_tip, .notify = MovingTip.notify };
    defer owner.test_after_capture = null;
    var markers: std.ArrayList(std.Io.File) = .empty;
    defer {
        for (markers.items) |file| file.close(io);
        markers.deinit(a);
    }
    // One full bounded page of live leases precedes an abandoned lease.
    // Restarting the cursor on every changed checkpoint never reaches it.
    for (0..65) |i| {
        const id = try std.fmt.allocPrint(a, "{x:0>32}", .{i});
        defer a.free(id);
        const key = try std.mem.concat(a, u8, &.{ Native.artifact_lease_key_prefix, id });
        defer a.free(key);
        if (i < 64) {
            const marker_path = try std.fmt.allocPrint(a, "{s}/.aflite-lease-{s}", .{ std.fs.path.dirname(path).?, id });
            defer a.free(marker_path);
            const file = try std.Io.Dir.cwd().createFile(io, marker_path, .{ .read = true, .exclusive = true, .lock = .exclusive });
            errdefer file.close(io);
            try markers.append(a, file);
        }
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try guard.handle.owned_lite_backend.?.native_docstore.?.file.putCatalogRecord(key, "retained");
    }
    for (0..8) |i| {
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const value = try std.fmt.allocPrint(a, "{{\"turn\":{d}}}", .{i});
            defer a.free(value);
            try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = value }}, .sync_level = .write });
            owner.maintenance_pending = true;
        }
        _ = try owner.maintenanceTurnForTest();
        try std.testing.expectEqual(capi.ErrorCode.ok, moving_tip.status);
    }
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    const file = &guard.handle.owned_lite_backend.?.native_docstore.?.file;
    const orphan = try std.fmt.allocPrint(a, "{s}{x:0>32}", .{ Native.artifact_lease_key_prefix, @as(usize, 64) });
    defer a.free(orphan);
    try std.testing.expectEqual(@as(?[]u8, null), try file.getCatalogRecordAlloc(a, orphan));
    const retained = (try file.getCatalogRecordAlloc(a, Native.artifact_lease_key_prefix ++ "00000000000000000000000000000000")).?;
    defer a.free(retained);
    try std.testing.expectEqualStrings("retained", retained);
}

test "capi SQL idle native maintenance avoids runtime construction and resumes work" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-idle-maintenance");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    options.flags |= capi.open_flag_generated_enrichment_replay;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    // Keep notification behavior enabled while driving this joined worker
    // deterministically. Clear it before close, which must not join twice.
    defer owner.worker = null;
    owner.stopping.store(false, .release);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try guard.handle.db.addIndex(.{ .name = "idle_graph", .kind = .graph, .config_json =
            \\{"source":{"artifact":"extraction","path":"$.relations[*]","format":"extraction_relation","mention_edge_type":"about"},"artifact":{"name":"extraction","kind":"asset","source":{"type":"field","value":"payload"},"content_type":"application/json"},"edge_types":[{"name":"about"}]}
        });
        _ = try guard.handle.db.upsertResolverWithResultOptions(.{
            .name = "concepts",
            .table = "default",
            .source_artifact = "extraction",
            .resolution_artifact = "resolution",
            .key_template = "entity/{{ uslug _entity.text }}",
            .promote = false,
            .inline_managed = true,
        }, .{ .drain_backfill = false });
        const document = try std.json.Stringify.valueAlloc(a, .{ .payload = "{\"entities\":[{\"id\":\"a\",\"text\":\"Antfly\",\"label\":\"technology\",\"confidence\":0.9}],\"relations\":[]}" }, .{});
        defer a.free(document);
        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "seed", .value = document }}, .sync_level = .write });
        owner.maintenance_pending = true;
    }
    // Finish any initial reclamation. Later idle polls must reuse the physical
    // store and must neither open a DB runtime nor refresh the foreground DB.
    var settled = false;
    for (0..64) |_| if (!try owner.maintenanceTurnForTest()) {
        settled = true;
        break;
    };
    if (!settled) {
        const debts = try owner.current.?.db.listDerivedReplayDebt(a);
        defer {
            for (debts) |*debt| debt.deinit(a);
            a.free(debts);
        }
        const manager = owner.current.?.db.core.index_manager;
        std.debug.print("idle maintenance did not settle: debt={f} lsm_hint={d} lsm_score={d} stats={f}\n", .{ std.json.fmt(debts, .{}), manager.lsmMaintenanceDebtHint(), manager.lsmMaintenanceScore(), std.json.fmt(owner.publication_stats, .{}) });
        for (manager.text_indexes.items) |entry| {
            std.debug.print("idle index={s} maintenance={f}\n", .{ entry.config.name, std.json.fmt(entry.persistent.snapshotLsmMaintenanceStats(), .{}) });
        }
    }
    try std.testing.expect(settled);
    owner.wake.reset();
    const opens = owner.test_runtime_snapshot_opens;
    const settled_replay_sequence = owner.current.?.db.core.nextDerivedSequence();
    const settled_sequence = owner.maintenance_snapshot.?.owned_lite_backend.?.native_docstore.?.file.activeCheckpoint().commit_sequence;
    for (0..8) |_| {
        const current = owner.current.?;
        const snapshot = owner.maintenance_snapshot.?;
        // Real page retirement may advance the file tip. Reuse is required
        // when the checkpoint is stable, rather than across real GC writes.
        var probe = try lite_backend.native.NativeFile.openWithIo(a, shared.handleLockIo(), path, .{ .read_only = true, .internal_reader = true });
        const same_tip = std.meta.eql(probe.header, current.owned_lite_backend.?.native_docstore.?.file.header) and
            std.meta.eql(probe.header, snapshot.owned_lite_backend.?.native_docstore.?.file.header);
        probe.close();
        _ = try owner.maintenanceTurnForTest();
        if (same_tip) {
            try std.testing.expectEqual(current, owner.current.?);
            try std.testing.expectEqual(snapshot, owner.maintenance_snapshot.?);
        }
        try std.testing.expect(!owner.maintenance_snapshot.?.db_live);
    }
    try std.testing.expect(!owner.wake.isSet());
    try std.testing.expectEqual(settled_replay_sequence, owner.current.?.db.core.nextDerivedSequence());
    try std.testing.expectEqual(opens, owner.test_runtime_snapshot_opens);
    try std.testing.expectEqual(settled_sequence, owner.maintenance_snapshot.?.owned_lite_backend.?.native_docstore.?.file.activeCheckpoint().commit_sequence);
    // Enrichment/index work still upgrades the storage-only snapshot and is
    // replayed through the ordinary independent native maintenance runtime.
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        try guard.handle.db.setSchemaJson(a,
            \\{"version":1,"default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"body":{"type":"string"}},"additionalProperties":true}}}}
        );
        try guard.handle.db.addIndex(.{ .name = "body_text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
        try guard.handle.db.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"indexed after idle\"}" }}, .sync_level = .write });
        // No notification: an external owner must discover ordinary index
        // replay debt after reopen, without relying on a generated producer.
    }
    for (0..64) |_| if (!try owner.maintenanceTurnForTest()) break;
    try std.testing.expect(owner.test_runtime_snapshot_opens > opens);
    const after_work = owner.test_runtime_snapshot_opens;
    for (0..8) |_| _ = try owner.maintenanceTurnForTest();
    try std.testing.expectEqual(after_work, owner.test_runtime_snapshot_opens);
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        var result = try guard.handle.db.search(a, .{ .index_name = "body_text", .full_text = .{ .match = .{ .field = "body", .text = "indexed after idle" } }, .limit = 10 });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.hits.len);
        try std.testing.expectEqualStrings("doc", result.hits[0].id);
    }
    // A different writer's catalog change during an idle turn must reopen the
    // serving runtime. It must never be adopted as our lease/allocator cleanup.
    const External = struct {
        path: []const u8,
        failure: ?anyerror = null,
        fn publish(self: *@This()) !void {
            var lease = try lite_backend.native.lockWriterPathWithIo(a, shared.handleLockIo(), self.path);
            defer lease.close();
            const other = try public.openLiteHandleAllocWithRuntime(a, self.path, .{
                .externally_locked = true,
                .profile = .hosted,
                .open_mode = .writer_no_replay,
            }, false, shared.handleLockIo(), null);
            other.lease_snapshot = true;
            defer shared.closeHandle(other);
            try other.db.core.store.put("\x00antfly/test/external-catalog", "external");
        }
        fn run(self: *@This()) void {
            self.publish() catch |err| {
                self.failure = err;
            };
        }
        fn notify(ptr: *anyopaque, _: *shared.Handle) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // A runtime open needs the sized stack production opens run on,
            // not whatever is left of this turn's.
            const thread = std.Thread.spawn(.{ .stack_size = 64 * 1024 * 1024 }, run, .{self}) catch |err| {
                self.failure = err;
                return;
            };
            thread.join();
        }
    };
    try std.testing.expect(!owner.maintenance_pending);
    var external = External{ .path = path };
    owner.test_after_capture = .{ .ptr = &external, .notify = External.notify };
    defer owner.test_after_capture = null;
    const before_external = owner.current.?;
    _ = try owner.maintenanceTurnForTest();
    owner.test_after_capture = null;
    if (external.failure) |err| return err;
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    try std.testing.expect(guard.handle != before_external);
    const external_value = try guard.handle.db.core.store.get(a, "\x00antfly/test/external-catalog");
    defer a.free(external_value);
    try std.testing.expectEqualStrings("external", external_value);
}

test "capi lite inference service survives foreground and maintenance snapshots" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    if (!capi_build_options.inference_enabled or !lite_backend.capabilitiesForProfile(.native).local_inference_runtime) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-shared-inference");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    options.flags |= capi.open_flag_local_runtime_configured;
    const models_path = try std.fs.path.join(a, &.{ directory.path(), "models" });
    defer a.free(models_path);
    const caller_models_path = try a.dupe(u8, models_path);
    defer a.free(caller_models_path);
    options.models_dir = capi.Slice.fromSlice(caller_models_path);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    // The public options buffer belongs to the caller and may disappear as
    // soon as open returns. Refresh and compatible opens must use owned bytes.
    @memset(caller_models_path, 0xDD);
    try std.testing.expectEqualStrings(models_path, owner.options.inference.models_dir.?);
    const second_models_path = try a.dupe(u8, models_path);
    defer a.free(second_models_path);
    options.models_dir = capi.Slice.fromSlice(second_models_path);
    var second: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &second));
    {
        defer antfly_db_close(second);
        const guard = public.enterHandle(second, .exclusive).?;
        defer guard.leave();
        try std.testing.expectEqual(owner, guard.connection.?.owner);
    }
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE docs(id TEXT PRIMARY KEY, body TEXT)");
    const service = owner.current.?.lite_inference.?;
    // Retiring a storage generation must not quiesce another generation's
    // provider calls. Hold one admitted borrower across every refresh/close.
    var provider_borrow = try service.lifetime.acquire();
    defer provider_borrow.deinit();
    const Capture = struct {
        event: std.Io.Event = .unset,
        service: @TypeOf(service),
        failure: ?anyerror = null,
        fn inspect(self: *@This(), snapshot: *shared.Handle) !void {
            try std.testing.expectEqual(@as(@TypeOf(snapshot.lite_inference), self.service), snapshot.lite_inference);
            try std.testing.expectEqual(@as(usize, 2), self.service.references.load(.acquire));
        }
        fn notify(raw: *anyopaque, snapshot: *shared.Handle) void {
            if (!snapshot.db_live) return;
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.inspect(snapshot) catch |err| {
                self.failure = err;
            };
            self.event.set(shared.handleLockIo());
        }
    };
    var capture: Capture = .{ .service = service };
    owner.test_after_capture = .{ .ptr = &capture, .notify = Capture.notify };
    defer owner.test_after_capture = null;
    for (0..4) |i| {
        const statement = try std.fmt.allocPrint(a, "INSERT INTO docs(id,body) VALUES ('{d}','body')", .{i});
        defer a.free(statement);
        try sqlFkRecoveryStatement(handle, statement);
        {
            const guard = public.enterHandle(handle, .exclusive).?;
            defer guard.leave();
            const previous = guard.handle;
            previous.maintenance_references += 1;
            defer previous.maintenance_references -= 1;
            guard.connection.?.detach();
            const refreshed = try owner.refresh();
            try std.testing.expect(refreshed != previous);
            try std.testing.expectEqual(service, refreshed.lite_inference.?);
        }
        owner.collectRetired();
        owner.maintenance_pending = true;
        capture.event.reset();
        var driver: MaintenancePhaseDriver(@TypeOf(owner)) = .{ .owner = owner, .started = &capture.event };
        try driver.advance();
        if (capture.failure) |err| return err;
        // Closing the captured DB releases its input fences, while the
        // reusable maintenance handle retains its shared inference service.
        const snapshot = owner.maintenance_snapshot orelse return error.TestExpectedMaintenanceSnapshot;
        try std.testing.expectEqual(@as(@TypeOf(snapshot.lite_inference), service), snapshot.lite_inference);
        try std.testing.expectEqual(service, owner.current.?.lite_inference.?);
        try std.testing.expectEqual(@as(usize, 2), service.references.load(.acquire));
    }
    var status: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_status_json(handle, &status));
    defer freeRawBuffer(status.ptr, status.len);
    try std.testing.expect(std.mem.indexOf(u8, status.ptr.?[0..status.len], "\"memory_admission\"") != null);
}

test "capi lite inference producer retry is visible in graph replacement status" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-producer-retry-status");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_hosted;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const guard = public.enterHandle(handle, .exclusive).?;
    defer guard.leave();
    const database = guard.handle.database();
    try database.reconfigureEnrichmentRuntimePaused(.{ .enable_without_producers = true });
    const runtime = database.enrichment_runtime.?;
    runtime.applied_sequence = 1;
    runtime.last_error_code = db_mod.types.RuntimeErrorName.init("ResourceTemporarilyUnavailable");
    runtime.retrying = true;
    runtime.next_retry_at_ms = 12345;
    for ([_]bool{ true, false }) |complete| {
        try database.core.index_manager.saveGraphReplacementBuild(database.core.store, .{
            .name = "replacement",
            .generation = 1,
            .old = "old",
            .producer_replay_complete = complete,
            .producer_replay_target = 10,
        });
        const json = try public.pendingWorkStatsJson(guard.handle);
        defer freeRawBuffer(json.ptr, json.len);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, json.ptr.?[0..json.len], .{});
        defer parsed.deinit();
        const row = parsed.value.object.get("replacements").?.array.items[0].object;
        try std.testing.expectEqualStrings(if (complete) "waiting_for_producer_enrichment" else "replaying_producer_sources", row.get("blocked_reason").?.string);
        try std.testing.expectEqualStrings("ResourceTemporarilyUnavailable", row.get("upstream_last_error").?.string);
        try std.testing.expect(row.get("upstream_retrying").?.bool);
        try std.testing.expectEqual(@as(i64, 12345), row.get("upstream_next_retry_at_ms").?.integer);
        try std.testing.expect(row.get("last_error").? == .null);
        try std.testing.expectEqual(@as(i64, 0), row.get("retry_count").?.integer);
    }
    try database.core.index_manager.saveGraphReplacementBuild(database.core.store, .{
        .name = "replacement",
        .generation = 1,
        .old = "old",
        .producer_replay_complete = true,
        .producer_replay_target = 10,
    });
    runtime.applied_sequence = 10;
    const json = try public.pendingWorkStatsJson(guard.handle);
    defer freeRawBuffer(json.ptr, json.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, json.ptr.?[0..json.len], .{});
    defer parsed.deinit();
    const row = parsed.value.object.get("replacements").?.array.items[0].object;
    try std.testing.expect(row.get("blocked_reason").? == .null);
    try std.testing.expect(row.get("upstream_last_error").? == .null);
}

test "capi SQL detached index publication rejects a recreated table namespace" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-named-publication-fence");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    var options: capi.OpenOptions = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_open_options_init(&options));
    options.storage_kind = capi.storage_kind_lite;
    options.profile = capi.profile_native;
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    const owner = blk: {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        break :blk guard.connection.?.owner;
    };
    owner.stopping.store(true, .release);
    owner.wake.set(shared.handleLockIo());
    owner.worker.?.join();
    owner.worker = null;
    owner.stopping.store(false, .release);
    try sqlFkRecoveryStatement(handle, "CREATE TABLE docs (body TEXT)");
    {
        const guard = public.enterHandle(handle, .exclusive).?;
        defer guard.leave();
        const table = &guard.handle.embedded_tables.get("docs").?.db;
        try table.addIndex(.{ .name = "body_text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
    }
    const Probe = struct {
        handle: ?*anyopaque,
        failure: ?anyerror = null,
        rejected: bool = false,
        fn notify(ptr: *anyopaque, root: *shared.Handle) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.check(root) catch |err| {
                self.failure = err;
            };
        }
        fn check(self: *@This(), root: *shared.Handle) !void {
            const table = &root.embedded_tables.get("docs").?.db;
            const file = try std.fmt.allocPrint(std.testing.allocator, "{s}/body_text/prepared.bin", .{table.core.index_manager.base_path});
            defer std.testing.allocator.free(file);
            try sqlFkRecoveryStatement(self.handle, "DROP TABLE docs");
            try sqlFkRecoveryStatement(self.handle, "CREATE TABLE docs (body TEXT)");
            table.core.index_manager.text_lsm_storage.?.writeFileAbsolute(file, "old namespace") catch |err| {
                try std.testing.expectEqual(@as(anyerror, error.EnrichmentSourceChanged), err);
                self.rejected = true;
                return;
            };
            return error.TestUnexpectedResult;
        }
    };
    var probe: Probe = .{ .handle = handle };
    owner.test_after_capture = .{ .ptr = &probe, .notify = Probe.notify };
    defer owner.test_after_capture = null;
    owner.maintenance_table_cursor = 1;
    owner.maintenance_pending = true;
    _ = try owner.maintenanceTurnForTest();
    if (probe.failure) |err| return err;
    try std.testing.expect(probe.rejected);
}

test "capi SQL visibility waits for physical graph indexes and normalized vector text filters" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |quarantined_default| {
        for ([_]enum { graph_alias, vector_filter, vector_exclusion, structured_filter, structured_exclusion }{ .graph_alias, .vector_filter, .vector_exclusion, .structured_filter, .structured_exclusion }) |mode| {
            var directory = try TestDirectory.init("capi-search-visibility");
            defer directory.cleanup();
            if (quarantined_default) {
                {
                    var setup = try db_mod.DB.open(a, directory.path(), .{ .executor = .{ .backend = .manual }, .start_optional_runtimes = false, .start_independent_maintenance = false });
                    defer setup.close();
                    try setup.addIndex(.{ .name = "full_text_index_v0", .kind = .full_text, .config_json = "{}" });
                    try setup.addIndex(.{ .name = "custom_text", .kind = .full_text, .config_json = "{}" });
                    try setup.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"stale\"}" }}, .sync_level = .full_index });
                }
                // A persisted, unavailable default remains in the catalog. Only
                // custom_text can actually serve text queries after reopen.
                const broken = try std.fmt.allocPrint(a, "{s}/indexes/full_text_index_v0", .{directory.path()});
                defer a.free(broken);
                try std.Io.Dir.cwd().deleteTree(std.testing.io, broken);
                try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = broken, .data = "broken index root" });
            }
            var database = try db_mod.DB.open(a, directory.path(), .{ .executor = .{ .backend = .manual }, .open_mode = if (quarantined_default) .writer_no_replay else .writer, .start_optional_runtimes = false, .start_independent_maintenance = false });
            defer database.close();
            if (!quarantined_default) try database.addIndex(.{ .name = "custom_text", .kind = .full_text, .config_json = "{}" });
            if (quarantined_default) {
                const indexes = try database.listIndexes(a);
                defer db_mod.types.freeIndexConfigs(a, indexes);
                try std.testing.expectEqual(@as(usize, 2), indexes.len);
                const selected = (try database.resolvedFilterTextIndexNameAlloc(a, null, null)).?;
                defer a.free(selected);
                try std.testing.expectEqualStrings("custom_text", selected);
                try std.testing.expectError(error.IndexUnavailable, database.resolvedFilterTextIndexNameAlloc(a, "full_text_index_v0", null));
            }
            try database.addIndex(.{ .name = "semantic", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2}" });
            try database.addIndex(.{ .name = "knowledge", .kind = .graph, .config_json = "{\"edge_types\":[{\"name\":\"R\",\"field\":\"links\"}]}" });
            try database.batch(.{ .writes = &.{.{ .key = "doc", .value = "{\"body\":\"fresh\",\"embedding\":[1,0],\"links\":[\"target\"]}" }}, .sync_level = .write });
            const target = database.core.nextDerivedSequence();
            // A ready vector worker must not mask the independent text debt.
            try database.runDerivedUntilTargets(target, &.{"semantic"});
            var adapter = @import("antfly_local_sources").capi_sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
            var request: db_mod.types.SearchRequest = .{};
            const graph = [_]db_mod.types.NamedGraphQuery{.{ .name = "neighbors", .query = .{
                .query_type = .traverse,
                .index_name = "knowledge",
                .start_nodes = .{ .keys = &.{"doc"} },
            } }};
            if (mode == .graph_alias) {
                request.graph_queries = &graph;
            } else {
                request.index_name = "semantic";
                request.dense = .{ .vector = &.{ 1, 0 }, .k = 10 };
                // This is the normalized vector request: full_text is absent.
                switch (mode) {
                    .vector_filter => request.filter_text = .{ .match = .{ .field = "body", .text = "fresh" } },
                    .vector_exclusion => request.exclusion_text = .{ .match = .{ .field = "body", .text = "fresh" } },
                    .structured_filter => request.filter_query_json = "{\"term\":{\"path\":\"body\",\"value\":\"fresh\"}}",
                    .structured_exclusion => request.exclusion_query_json = "{\"term\":{\"path\":\"body\",\"value\":\"fresh\"}}",
                    .graph_alias => unreachable,
                }
            }
            const expected = if (mode == .graph_alias) "knowledge" else "custom_text";
            {
                const debt = try database.listDerivedReplayDebt(a);
                defer {
                    for (debt) |*item| item.deinit(a);
                    a.free(debt);
                }
                var lagging = false;
                for (debt) |item| if (std.mem.eql(u8, expected, item.index_name)) {
                    lagging = item.applied_sequence < target;
                };
                try std.testing.expect(lagging);
            }
            const clock = database.backend_runtime.monotonicClock();
            _ = try adapter.waitSearchIndexes(a, request, clock.nowRealtimeNs() + 5 * std.time.ns_per_s);
            const debt = try database.listDerivedReplayDebt(a);
            defer {
                for (debt) |*item| item.deinit(a);
                a.free(debt);
            }
            var ready = false;
            for (debt) |item| if (std.mem.eql(u8, expected, item.index_name)) {
                ready = item.applied_sequence >= target;
            };
            try std.testing.expect(ready);
        }
    }
}

test "capi lite inference failed open drains the configured generation before releasing its service" {
    if (!capi_build_options.inference_enabled or !lite_backend.capabilitiesForProfile(.native).local_inference_runtime) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-inference-open-unwind");
    defer directory.cleanup();
    const path = try tempTestAflitePath(a, directory.path(), "database");
    defer a.free(path);
    defer cleanupTestFile(path);
    const options: public.LiteResolvedOpenOptions = .{
        .externally_locked = true,
        .generated_enrichment_replay = true,
        .inference = .{ .local_runtime_configured = true },
    };
    const root = try public.openLiteHandleAllocWithRuntime(a, path, options, true, shared.handleLockIo(), null);
    defer shared.closeHandle(root);
    const service = root.lite_inference.?;
    // The logical directory writer rejects malformed catalogs while
    // synchronizing consumers. Inject corruption below that admission guard.
    try std.testing.expectError(error.UnexpectedEndOfInput, root.db.core.store.put("\x00antfly/embedded/tables/v1", "{"));
    try root.owned_lite_backend.?.native_docstore.?.file.putDocument("\x00antfly/embedded/tables/v1", "{");
    const references = service.references.load(.acquire);
    // Catalog discovery fails after managed producers have been reconfigured
    // on the new DB copy and the service reference has been retained.
    try std.testing.expectError(error.UnexpectedEndOfInput, public.openLiteHandleAllocWithSharedInference(a, path, options, false, shared.handleLockIo(), null, root));
    try std.testing.expectEqual(references, service.references.load(.acquire));
    try std.testing.expect(service.lifetime.isAccepting());
    var borrower = try service.lifetime.acquire();
    borrower.deinit();
    // Exercise final-service destruction through the same failed-open path.
    try std.testing.expectError(error.UnexpectedEndOfInput, public.openLiteHandleAllocWithRuntime(a, path, options, false, shared.handleLockIo(), null));
}

test "capi SQL document search projects native cells without copying unselected bodies" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-document-search");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer database.close();
    try database.setSchemaJson(a,
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"},"payload":{"type":"object","properties":{"amount":{"type":"integer"}}},"ignored":{"type":"string"}},"additionalProperties":false}}}}
    );
    try database.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
    const ignored = try a.alloc(u8, 1024 * 1024);
    defer a.free(ignored);
    @memset(ignored, 'x');
    const document = try std.fmt.allocPrint(a, "{{\"body\":\"alpha\",\"payload\":{{\"amount\":9007199254740993}},\"ignored\":\"{s}\"}}", .{ignored});
    defer a.free(document);
    try database.batch(.{ .writes = &.{.{ .key = "a", .value = document }} });
    try database.runUntilIdle();
    const sql = @import("antfly_local_sources").capi_sql;
    var adapter = sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    var searched = try sql.compiler.compile(a, "SELECT _id,body,payload->>'amount',score FROM antfly_search('rows','body:alpha')", .{});
    defer searched.deinit();
    var hits = try sql.runtime.execute(a, adapter.backend(), &searched, &.{}, .{ .page_rows = 1 });
    defer hits.deinit();
    try std.testing.expectEqual(@as(usize, 1), hits.output.rows.len);
    try std.testing.expectEqualStrings("a", hits.output.rows[0][0].string);
    try std.testing.expectEqualStrings("alpha", hits.output.rows[0][1].string);
    try std.testing.expectEqualStrings("9007199254740993", hits.output.rows[0][2].string);
    try std.testing.expect(!hits.output.sql_nulls.?[0][3]);
    var native_json = try sql.compiler.compile(a, "SELECT _id,payload FROM antfly_search('rows','body:alpha')", .{});
    defer native_json.deinit();
    const stream = (try @import("antfly_local_sources").sql_read_stream.Stream.open(a, adapter.backend(), &native_json, &.{}, .{ .page_rows = 1 })).?;
    defer stream.close();
    var native_page = try stream.nextBatch(1);
    defer native_page.deinit();
    try std.testing.expectEqualStrings("a", (try native_page.values.cell(native_page.arena.allocator(), 0, 0)).value.string);
    try std.testing.expectEqualStrings("{\"amount\":9007199254740993}", (try native_page.values.encodedJson(0, 1)).?);
    var metadata = try sql.compiler.compile(a, "SELECT _id,score FROM antfly_search('rows','body:alpha')", .{});
    defer metadata.deinit();
    var metadata_hits = try sql.runtime.execute(a, adapter.backend(), &metadata, &.{}, .{});
    defer metadata_hits.deinit();
    try std.testing.expectEqualStrings("a", metadata_hits.output.rows[0][0].string);
    try std.testing.expect(!metadata_hits.output.sql_nulls.?[0][1]);
    var count = try sql.compiler.compile(a, "SELECT count(*) FROM antfly_search('rows','body:alpha')", .{});
    defer count.deinit();
    var counted = try sql.runtime.execute(a, adapter.backend(), &count, &.{}, .{});
    defer counted.deinit();
    try std.testing.expectEqualStrings("1", counted.output.rows[0][0].string);
}

test "capi SQL search pushes WHERE conjuncts into the ranked window" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("capi-sql-search-pushdown");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer database.close();
    try database.setSchemaJson(a,
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"},"kind":{"type":"string"},"rank":{"type":"integer"}},"additionalProperties":false}}}}
    );
    try database.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
    try database.batch(.{ .writes = &.{
        .{ .key = "top", .value = "{\"body\":\"alpha alpha alpha alpha\",\"kind\":\"news\",\"rank\":1}" },
        .{ .key = "low", .value = "{\"body\":\"alpha beta gamma delta epsilon\",\"kind\":\"blog\",\"rank\":7}" },
    } });
    try database.runUntilIdle();
    const sql = @import("antfly_local_sources").capi_sql;
    var adapter = sql.Adapter(antfly){ .db = &database, .table_name = "rows" };
    // The one-hit window would hold only "top"; WHERE must narrow the search,
    // not the window, so "low" still comes back.
    for ([_][]const u8{
        "SELECT _id FROM antfly_search('rows','body:alpha',1) s WHERE s.kind = 'blog'",
        "SELECT _id FROM antfly_search('rows','body:alpha',1) s WHERE s.rank >= 5",
        "SELECT _id FROM antfly_search('rows','body:alpha',1) s WHERE s.kind <> 'news'",
    }) |text| {
        var statement = try sql.compiler.compile(a, text, .{});
        defer statement.deinit();
        var rows = try sql.runtime.execute(a, adapter.backend(), &statement, &.{}, .{});
        defer rows.deinit();
        try std.testing.expectEqual(@as(usize, 1), rows.output.rows.len);
        try std.testing.expectEqualStrings("low", rows.output.rows[0][0].string);
    }
    var scored = try sql.compiler.compile(a, "SELECT _id, _score FROM antfly_search('rows','body:alpha') s ORDER BY s._score DESC", .{});
    defer scored.deinit();
    var scored_rows = try sql.runtime.execute(a, adapter.backend(), &scored, &.{}, .{});
    defer scored_rows.deinit();
    try std.testing.expectEqual(@as(usize, 2), scored_rows.output.rows.len);
    try std.testing.expectEqualStrings("top", scored_rows.output.rows[0][0].string);
    try std.testing.expect(!scored_rows.output.sql_nulls.?[0][1]);
}

test "capi SQL document ranked hydration pins old primary bytes and retires each scope" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator, is_lite: bool) !void {
            var directory = try TestDirectory.init("capi-sql-document-ranked-cut");
            defer directory.cleanup();
            try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
            const path = try std.fmt.allocPrint(a, "{s}/primary.aflite", .{directory.path()});
            defer a.free(path);
            var lite_runtime: ?db_mod.background_runtime.BackendRuntimeHandle = if (is_lite) try .initManualWithOwnedIo(a) else null;
            defer if (lite_runtime) |*runtime| runtime.deinit();
            const handle = if (is_lite) try public.openLiteHandleAllocWithRuntime(a, path, .{ .profile = .hosted, .open_mode = .writer_no_replay, .no_sync = true }, true, shared.handleLockIo(), lite_runtime.?.runtime) else null;
            defer if (handle) |owner| shared.closeHandle(owner);
            var lsm: db_mod.DB = if (is_lite) undefined else try db_mod.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
            defer if (!is_lite) lsm.close();
            const database = if (handle) |owner| &owner.db else &lsm;
            try database.setSchemaJson(a,
                \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"body":{"type":"string"},"ignored":{"type":"string"}},"additionalProperties":false}}}}
            );
            try database.addIndex(.{ .name = "ft_v1", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
            const ignored = try a.alloc(u8, 1024 * 1024);
            defer a.free(ignored);
            var random = std.Random.DefaultPrng.init(0x9561165);
            random.random().bytes(ignored);
            for (ignored) |*byte| byte.* = 'a' + byte.* % 26;
            const document = try std.fmt.allocPrint(a, "{{\"ignored\":\"{s}\",\"body\":\"alpha\"}}", .{ignored});
            defer a.free(document);
            const second = try std.fmt.allocPrint(a, "{{\"ignored\":\"{s}\",\"body\":\"beta\"}}", .{ignored});
            defer a.free(second);
            try database.batch(.{ .writes = &.{ .{ .key = "a", .value = document }, .{ .key = "b", .value = second }, .{ .key = "legacy", .value = document } } });
            var small_arena = std.heap.ArenaAllocator.init(a);
            defer small_arena.deinit();
            const small_a = small_arena.allocator();
            var small_ids: [64][]const u8 = undefined;
            var small_writes: [64]db_mod.types.BatchWrite = undefined;
            for (&small_ids, &small_writes, 0..) |*id, *write, index| {
                id.* = try std.fmt.allocPrint(small_a, "s-{d:0>3}", .{index});
                write.* = .{ .key = id.*, .value = "{\"body\":\"tiny\",\"ignored\":\"small\"}" };
            }
            try database.batch(.{ .writes = &small_writes });
            try database.runUntilIdle();
            // Exercise production cursor batching as well as the reader below.
            // Seventeen-row pages cross several proof/body window boundaries.
            const sql = @import("antfly_local_sources").capi_sql;
            var adapter = sql.Adapter(antfly){ .db = database, .table_name = "rows" };
            var statement = try sql.compiler.compile(a, "SELECT _id,body FROM antfly_search('rows','body:tiny',64) ORDER BY _id", .{});
            defer statement.deinit();
            var output = try sql.runtime.execute(a, adapter.backend(), &statement, &.{}, .{ .page_rows = 17 });
            defer output.deinit();
            try std.testing.expectEqual(@as(usize, 64), output.output.rows.len);
            for (output.output.rows, small_ids) |row, id| {
                try std.testing.expectEqualStrings(id, row[0].string);
                try std.testing.expectEqualStrings("tiny", row[1].string);
            }
            const revisions = @import("antfly_local_sources").storage_document_mutation_revision;
            const projection_keys = @import("antfly_local_sources").storage_document_projection;
            const legacy_key = try revisions.keyForDocumentAlloc(a, "legacy");
            try database.core.store.delete(&projection_keys.keyForRevision(legacy_key));
            var budget: @import("antfly_local_sources").sql_memory_budget = .{ .backing = a, .limit = 8 * 1024 * 1024 };
            var lease = try database.beginQueryReadLease();
            var held = true;
            defer if (held) lease.release();
            var reader = try lease.documentRows(budget.allocator(), 1);
            defer reader.deinit();
            const file = if (handle) |owner| &owner.owned_lite_backend.?.native_docstore.?.read_generation.?.file else null;
            if (file) |native_file| native_file.page_cache_enabled.store(false, .monotonic);
            var ranked = (try lease.search(a, .{ .full_text = .{ .match_all = {} }, .limit = 2, .include_stored = false })).result;
            defer ranked.deinit();
            try std.testing.expectEqual(@as(usize, 2), ranked.hits.len);
            for (ranked.hits) |hit| try std.testing.expect(hit.stored_data == null and hit.source_value == null);
            lease.release();
            held = false;
            try database.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"changed\",\"ignored\":\"small\"}" }}, .deletes = &.{"b"} });
            try database.runUntilIdle();
            // Both projections use the original captured cut, after update/delete.
            const projected_before = if (file) |native_file| native_file.test_backing_read_bytes.load(.monotonic) else 0;
            const projected = try reader.lookupProjectedBatch(&.{ "a", "b" }, &.{"body"}, 256 * 1024);
            try std.testing.expectEqual(@as(usize, if (is_lite) 2 else 1), projected.consumed);
            if (is_lite) try std.testing.expectEqualStrings("\"beta\"", projected.values[1].fields[0].value);
            try std.testing.expectEqualStrings("body", projected.values[0].fields[0].name);
            try std.testing.expectEqualStrings("\"alpha\"", projected.values[0].fields[0].value);
            const projected_reads = if (file) |native_file| native_file.test_backing_read_bytes.load(.monotonic) - projected_before else 0;
            std.debug.print("projected hydration lite={any}: scoped_peak={d} backing_read_bytes={d} source_bytes={d}\n", .{ is_lite, budget.peak, projected_reads, document.len });
            if (is_lite) {
                try std.testing.expect(budget.peak < 256 * 1024);
                try std.testing.expect(projected_reads < document.len / 4);
            }
            reader.releasePage();
            const repeated_projection = try reader.lookupProjectedBatch(&.{ "b", "a", "b" }, &.{"body"}, 256 * 1024);
            try std.testing.expectEqualStrings("\"beta\"", repeated_projection.values[0].fields[0].value);
            if (is_lite) {
                try std.testing.expectEqual(@as(usize, 3), repeated_projection.consumed);
                try std.testing.expectEqualStrings("\"alpha\"", repeated_projection.values[1].fields[0].value);
                try std.testing.expectEqual(repeated_projection.values[0].fields.ptr, repeated_projection.values[2].fields.ptr);
            }
            reader.releasePage();
            const bounded_projection = try reader.lookupProjectedBatch(&.{ "b", "a" }, &.{"body"}, 8);
            try std.testing.expectEqual(@as(usize, 1), bounded_projection.consumed);
            const metadata_owner = reader.directory_scope.?.ptr;
            const cached_directory = reader.directories[1].?.ptr;
            budget.limit = 0;
            try std.testing.expectError(error.OutOfMemory, reader.lookupProjectedBatch(&.{"a"}, &.{"body"}, 8));
            budget.limit = 8 * 1024 * 1024;
            const continued_projection = try reader.lookupProjectedBatch(&.{"a"}, &.{"body"}, 8);
            try std.testing.expectEqual(metadata_owner, reader.directory_scope.?.ptr);
            try std.testing.expectEqual(cached_directory, reader.directories[1].?.ptr);

            try std.testing.expectEqualStrings("\"alpha\"", continued_projection.values[0].fields[0].value);
            reader.releasePage();
            const absent_projection = try reader.lookupProjectedBatch(&.{ "b", "a", "b" }, &.{"not-present"}, 8);
            try std.testing.expectEqual(@as(usize, 3), absent_projection.consumed);
            for (absent_projection.values) |source| try std.testing.expectEqual(@as(usize, 0), source.fields.len);
            reader.releasePage();
            const deleted_projection = try reader.lookupProjectedBatch(&.{"b"}, &.{"body"}, 256 * 1024);
            try std.testing.expectEqualStrings("\"beta\"", deleted_projection.values[0].fields[0].value);
            reader.releasePage();
            try std.testing.expectEqual(@as(usize, 0), budget.live);
            const legacy = try reader.lookupProjectedBatch(&.{"legacy"}, &.{"body"}, 256 * 1024);
            try std.testing.expectEqualSlices(u8, document, legacy.values[0].bytes);
            reader.releasePage();
            for (0..32) |index| {
                const raw = try reader.lookup(if (index % 2 == 0) "a" else "b");
                try std.testing.expectEqualSlices(u8, if (index % 2 == 0) document else second, raw);
            }
            // The primary generation remains pinned, but body/decompression owners
            // retire on every lookup rather than accumulating across the result set.
            try std.testing.expect(budget.peak < 8 * 1024 * 1024);
            reader.releasePage();
            try std.testing.expectEqual(@as(usize, 0), budget.live);
            try std.testing.expectEqualSlices(u8, second, try reader.lookup("b"));
            reader.releasePage();
            try std.testing.expectEqual(@as(usize, 0), budget.live);
            budget.limit = 0;
            try std.testing.expectError(error.OutOfMemory, reader.lookupBatch(&.{ "b", "a", "b" }, 4 * 1024 * 1024));
            budget.limit = 8 * 1024 * 1024;
            // Retry the failed metadata preparation on the same pinned owner.
            const batch = try reader.lookupBatch(&.{ "b", "a", "b" }, 4 * 1024 * 1024);
            try std.testing.expectEqual(@as(usize, 3), batch.consumed);
            try std.testing.expectEqualSlices(u8, second, batch.values[0].?);
            try std.testing.expectEqualSlices(u8, document, batch.values[1].?);
            try std.testing.expectEqualSlices(u8, second, batch.values[2].?);
            reader.releasePage();
            try std.testing.expectEqual(@as(usize, 0), budget.live);
            const isolated = try reader.lookupBatch(&.{ "a", "b" }, 1);
            try std.testing.expectEqual(@as(usize, 1), isolated.consumed);
            try std.testing.expectEqualSlices(u8, document, isolated.values[0].?);
            // Consume the cached suffix with a different byte target. A caller
            // can supply more IDs than remain in the current proof window.
            const suffix = try reader.lookupBatch(&.{ "b", "s-000" }, 256 * 1024);
            try std.testing.expectEqual(@as(usize, 1), suffix.consumed);
            try std.testing.expectEqualSlices(u8, second, suffix.values[0].?);
            reader.releasePage();
            try std.testing.expectEqual(@as(usize, 0), budget.live);
            try std.testing.expectError(error.InvalidBatch, reader.lookupBatch(&.{ "a", "b" }, 0));
            reader.releasePage();
            const point_before = if (file) |native_file| native_file.test_page_reads.load(.monotonic) else 0;
            for (small_ids) |id| try std.testing.expectEqualStrings("{\"body\":\"tiny\",\"ignored\":\"small\"}", try reader.lookup(id));
            const point_reads = if (file) |native_file| native_file.test_page_reads.load(.monotonic) - point_before else 0;
            reader.releasePage();
            const batch_before = if (file) |native_file| native_file.test_page_reads.load(.monotonic) else 0;
            const small = try reader.lookupBatch(&small_ids, 256 * 1024);
            try std.testing.expectEqual(@as(usize, 64), small.consumed);
            for (small.values) |raw| try std.testing.expectEqualStrings("{\"body\":\"tiny\",\"ignored\":\"small\"}", raw.?);
            const batch_reads = if (file) |native_file| native_file.test_page_reads.load(.monotonic) - batch_before else 0;
            if (file != null) std.debug.print("document hydration 64 small keys: point pages {d}, bounded batch pages incl proofs {d}\n", .{ point_reads, batch_reads });
            reader.releasePage();
            try std.testing.expectEqual(@as(usize, 0), budget.live);
            const legacy_revision = blk: {
                var txn = try database.core.store.beginReadTxn();
                defer txn.abort();
                break :blk try revisions.load(&txn, legacy_key);
            };
            try std.testing.expect(database.document_authority_backfill_requested.load(.acquire));
            // Manual owners drive the independent authority worker explicitly;
            // runUntilIdle drains replay/index work, not this cache migration.
            var maintenance_pages: usize = 0;
            while (database.document_authority_backfill_active.load(.acquire) or database.document_authority_backfill_requested.load(.acquire)) : (maintenance_pages += 1) {
                try std.testing.expect(maintenance_pages < 256);
                _ = try database.advanceDocumentAuthorityBackfillPage();
            }
            {
                var txn = try database.core.store.beginReadTxn();
                defer txn.abort();
                try std.testing.expectEqual(legacy_revision, try revisions.load(&txn, legacy_key));
            }
            var migrated_lease = try database.beginQueryReadLease();
            defer migrated_lease.release();
            var migrated = try migrated_lease.documentRows(budget.allocator(), 1);
            defer migrated.deinit();
            const migrated_value = try migrated.lookupProjectedBatch(&.{"legacy"}, &.{"body"}, 256 * 1024);
            try std.testing.expectEqualStrings("\"alpha\"", migrated_value.values[0].fields[0].value);
            std.debug.print("document ranked hydration lite={any}: scoped peak {d} bytes across snapshot and bounded batch reads\n", .{ is_lite, budget.peak });
        }
    };
    try Fixture.run(std.testing.allocator, false);
    try Fixture.run(std.testing.allocator, true);
}

fn coldRetirementTicket(root: u128) @import("../metadata/fk_initial_retirement_contract.zig").Ticket {
    return .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .cancel_revision = 29, .replica = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .child_table_id = 3,
        .group_id = 5,
        .range_id = 7,
        .node_id = 11,
        .store_id = 13,
        .store_incarnation = 17,
        .store_root_incarnation = root,
        .replica_id = 23,
        .root_generation = 27,
        .canceled = true,
    } };
}

test "storage owner cold retirement checks the directory before every FK read and cancellation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var context: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &context));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(context)) catch unreachable;

    try tmp.dir.createDir(io, "other", .default_dir);
    try tmp.dir.writeFile(io, .{ .sub_path = "file", .data = "not a directory" });
    try tmp.dir.symLink(io, "other", "linked", .{ .is_directory = true });
    try tmp.dir.symLink(io, "missing", "dangling", .{ .is_directory = true });
    const ticket = coldRetirementTicket(19);
    const token = try ticket.encode();
    const Case = struct { name: []const u8, expected: kernel_owner_abi.Status };
    for ([_]Case{
        .{ .name = "missing", .expected = .ok },
        .{ .name = "file", .expected = .initial_child_publication_changed },
        .{ .name = "linked", .expected = .initial_child_publication_changed },
        .{ .name = "dangling", .expected = .initial_child_publication_changed },
    }) |case| {
        const path = try std.fs.path.join(a, &.{ root, case.name });
        defer a.free(path);
        inline for (.{ .read_bootstrap, .read_initial_child, .inspect_initial_child_retirement, .cancel_initial_child_retirement }) |operation| {
            var output: kernel_owner_abi.OwnedBytes = .{};
            defer storageOwnerBufferDestroy(&output);
            const status = storageOwnerHiddenRestoreJson(null, &.{
                .operation = operation,
                .context = context,
                .path = .fromSlice(path),
                .table_id = 3,
                .snapshot_token = .fromSlice(&token),
            }, &output);
            const expected = if (operation == .read_bootstrap and case.expected != .ok)
                storageOwnerStatusFromError(error.RestoreStagingScopeChanged)
            else
                case.expected;
            try std.testing.expectEqual(expected, status);
            try std.testing.expect(output.ptr == null and output.len == 0);
        }
    }
    // Version 157 carried just a namespace. Neither an old caller nor
    // relabeled input can claim a missing table before the ticket is checked.
    var output: kernel_owner_abi.OwnedBytes = .{};
    defer storageOwnerBufferDestroy(&output);
    const missing = try std.fs.path.join(a, &.{ root, "missing" });
    defer a.free(missing);
    const old_token = try std.json.Stringify.valueAlloc(a, ticket.namespace(), .{});
    defer a.free(old_token);
    var request: kernel_owner_abi.HiddenRestoreRequest = .{
        .version = 157,
        .operation = .inspect_initial_child_retirement,
        .context = context,
        .path = .fromSlice(missing),
        .table_id = ticket.replica.child_table_id,
        .snapshot_token = .fromSlice(old_token),
    };
    try std.testing.expectEqual(kernel_owner_abi.Status.invalid_abi, storageOwnerHiddenRestoreJson(null, &request, &output));
    request.version = kernel_owner_abi.abi_version;
    try std.testing.expectEqual(kernel_owner_abi.Status.initial_child_publication_changed, storageOwnerHiddenRestoreJson(null, &request, &output));
    request.snapshot_token = .fromSlice(&token);
    request.table_id += 1;
    try std.testing.expectEqual(kernel_owner_abi.Status.initial_child_publication_changed, storageOwnerHiddenRestoreJson(null, &request, &output));
    try std.testing.expect(output.ptr == null and output.len == 0);
}

test "storage owner cold retirement reopens only the prepared encrypted Raft or QuePaxa generation" {
    const contract = @import("../metadata/fk_initial_retirement_contract.zig");
    const local = @import("antfly_local_sources");
    const hidden = local.storage_db_relational_initial_child_publication;
    const table_catalog = local.storage_db_table_catalog;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Status = kernel_owner_abi.Status;
    const Check = struct {
        fn observed(request: *const kernel_owner_abi.HiddenRestoreRequest, phase: hidden.Phase) !void {
            var output: kernel_owner_abi.OwnedBytes = .{};
            defer storageOwnerBufferDestroy(&output);
            try std.testing.expectEqual(Status.ok, storageOwnerHiddenRestoreJson(null, request, &output));
            var decoded = try std.json.parseFromSlice(hidden.ColdRetirementState, std.testing.allocator, output.slice(), .{});
            defer decoded.deinit();
            try std.testing.expect(decoded.value == .publication);
            try std.testing.expectEqual(phase, decoded.value.publication.phase);
        }

        fn failed(request: *const kernel_owner_abi.HiddenRestoreRequest, expected: ?Status) !void {
            var output: kernel_owner_abi.OwnedBytes = .{};
            defer storageOwnerBufferDestroy(&output);
            const status = storageOwnerHiddenRestoreJson(null, request, &output);
            if (expected) |exact| try std.testing.expectEqual(exact, status) else try std.testing.expect(status != .ok);
            try std.testing.expect(output.ptr == null and output.len == 0);
        }
    };
    inline for (.{ true, false }) |raft| {
        const configure = if (raft) server_api.storageOwnerContextConfigureRaftTableDirectoryKeys else server_api.storageOwnerContextConfigureTableDirectoryKeys;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(io, ".", a);
        defer a.free(root);
        try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
            \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        const keyring = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
        defer a.free(keyring);
        try tmp.dir.createDir(io, "group-5", .default_dir);
        const live = try std.fs.path.join(a, &.{ root, "group-5", "table-db" });
        defer a.free(live);
        const identity = try local.storage_db_root_identity.loadOrCreate(a, io, root);
        const ticket = coldRetirementTicket(identity.incarnation);
        const token = try ticket.encode();
        const record: hidden.Record = .{
            .phase = .hidden,
            .plan_id = ticket.replica.plan_id,
            .plan_digest = ticket.replica.plan_digest,
            .namespace = ticket.namespace(),
            .schema_version = 1,
            .row_count = 0,
            .schema_digest = @splat(3),
            .public_schema_json_digest = @splat(4),
            .catalog_digest = @splat(5),
            .provision_term = 7,
            .provision_index = 11,
        };
        const cancellation = try std.json.Stringify.valueAlloc(a, .{ .expected = record, .cancel_revision = ticket.cancel_revision }, .{});
        defer a.free(cancellation);
        var request: kernel_owner_abi.HiddenRestoreRequest = .{
            .operation = .inspect_initial_child_retirement,
            .path = .fromSlice(live),
            .table_id = ticket.replica.child_table_id,
            .snapshot_token = .fromSlice(&token),
        };
        {
            var context: ?*anyopaque = null;
            try std.testing.expectEqual(Status.ok, storageOwnerContextCreate(&.{}, &context));
            defer std.testing.expectEqual(Status.ok, storageOwnerContextDestroy(context)) catch unreachable;
            try std.testing.expectEqual(Status.ok, configure(context, .fromSlice(root), .fromSlice(keyring)));
            request.context = context;
            {
                const owner = asStorageOwnerContext(context).?;
                const keys = owner.table_directory_keys.?;
                var scope: @import("../storage/replica_protection.zig").TableScope = undefined;
                var options: db_mod.OpenOptions = .{
                    .backend_runtime = owner.backend_runtime.ptr(),
                    .start_index_workers = false,
                    .start_optional_runtimes = false,
                };
                try scope.bind(keys.backend, keys.mount, ticket.replica.group_id, false, &options);
                var db = try db_mod.DB.open(a, live, options);
                defer db.close();
                var txn = try db.core.store.beginWriteTxn();
                errdefer txn.abort();
                try txn.put(hidden.key, &try record.encode());
                const catalog: table_catalog.Catalog = .{};
                try txn.put(table_catalog.key, &catalog.encode());
                try txn.commit();
            }
            try tmp.dir.access(io, "group-5/table-db/directory.key", .{});
            try tmp.dir.writeFile(io, .{ .sub_path = "group-5/table-directory-key.enrolled", .data = "" });
            try Check.observed(&request, .hidden);
            var stale = ticket;
            stale.replica.plan_digest = @splat(9);
            const stale_token = try stale.encode();
            var stale_request = request;
            stale_request.snapshot_token = .fromSlice(&stale_token);
            try Check.failed(&stale_request, .initial_child_publication_changed);
            var read = request;
            read.operation = .read_initial_child;
            read.snapshot_token = .{};
            var result: kernel_owner_abi.OwnedBytes = .{};
            defer storageOwnerBufferDestroy(&result);
            try std.testing.expectEqual(Status.ok, storageOwnerHiddenRestoreJson(null, &read, &result));
            var parsed = try std.json.parseFromSlice(hidden.Record, a, result.slice(), .{});
            defer parsed.deinit();
            try std.testing.expectEqualDeep(record, parsed.value);
            var cancel = request;
            cancel.operation = .cancel_initial_child_retirement;
            cancel.snapshot_token = .fromSlice(cancellation);
            var empty: kernel_owner_abi.OwnedBytes = .{};
            defer storageOwnerBufferDestroy(&empty);
            try std.testing.expectEqual(Status.ok, storageOwnerHiddenRestoreJson(null, &cancel, &empty));
            try Check.observed(&request, .canceled);
        }
        // A fresh process can resume a crash after rename, before the
        // prepared journal entry advances to unlinked.
        try tmp.dir.createDir(io, contract.journal_name, .default_dir);
        var buf: [128]u8 = undefined;
        const receipt = try std.fs.path.join(a, &.{ contract.journal_name, ticket.intentName(&buf) });
        defer a.free(receipt);
        const prepared: contract.Intent = .{ .ticket = ticket, .phase = .prepared };
        try tmp.dir.writeFile(io, .{ .sub_path = receipt, .data = &try prepared.encode() });
        try tmp.dir.createDir(io, contract.trash_name, .default_dir);
        const digest = std.fmt.bytesToHex(try ticket.digest(), .lower);
        const generation = try std.fs.path.join(a, &.{ contract.trash_name, &digest });
        defer a.free(generation);
        try std.Io.Dir.rename(tmp.dir, "group-5", tmp.dir, generation, io);
        const moved = try std.fs.path.join(a, &.{ root, generation, "table-db" });
        defer a.free(moved);
        request.path = .fromSlice(moved);
        // The same root and keyring cannot reopen the generation under a
        // different consensus owner's primary key scope.
        {
            const other_backend = if (raft) server_api.storageOwnerContextConfigureTableDirectoryKeys else server_api.storageOwnerContextConfigureRaftTableDirectoryKeys;
            var other: ?*anyopaque = null;
            try std.testing.expectEqual(Status.ok, storageOwnerContextCreate(&.{}, &other));
            defer std.testing.expectEqual(Status.ok, storageOwnerContextDestroy(other)) catch unreachable;
            try std.testing.expectEqual(Status.ok, other_backend(other, .fromSlice(root), .fromSlice(keyring)));
            request.context = other;
            try Check.failed(&request, null);
        }
        var reopened: ?*anyopaque = null;
        try std.testing.expectEqual(Status.ok, storageOwnerContextCreate(&.{}, &reopened));
        defer std.testing.expectEqual(Status.ok, storageOwnerContextDestroy(reopened)) catch unreachable;
        request.context = reopened;
        try Check.failed(&request, storageOwnerStatusFromError(error.LsmDirectoryKeyRequired));
        try std.testing.expectEqual(Status.ok, configure(reopened, .fromSlice(root), .fromSlice(keyring)));
        try Check.observed(&request, .canceled);
        var wrong_ticket = ticket;
        wrong_ticket.cancel_revision += 1;
        const wrong_token = try wrong_ticket.encode();
        var invalid = request;
        invalid.snapshot_token = .fromSlice(&wrong_token);
        try Check.failed(&invalid, .initial_child_publication_changed);
        var foreign = ticket;
        foreign.replica.store_root_incarnation = if (identity.incarnation == 1) 2 else 1;
        const foreign_token = try foreign.encode();
        invalid.path = .fromSlice(live);
        invalid.snapshot_token = .fromSlice(&foreign_token);
        try Check.failed(&invalid, .initial_child_publication_changed);
        const other_root = try std.fs.path.join(a, &.{ root, "other", generation, "table-db" });
        defer a.free(other_root);
        invalid.path = .fromSlice(other_root);
        invalid.snapshot_token = .fromSlice(&token);
        try Check.failed(&invalid, .initial_child_publication_changed);
        inline for (.{ .read_bootstrap, .read_initial_child, .cancel_initial_child_retirement }) |operation| {
            var forbidden = request;
            forbidden.operation = operation;
            forbidden.snapshot_token = if (operation == .cancel_initial_child_retirement) .fromSlice(cancellation) else .{};
            try Check.failed(&forbidden, null);
        }
        const stale_intent: contract.Intent = .{ .ticket = wrong_ticket, .phase = .prepared };
        try tmp.dir.writeFile(io, .{ .sub_path = receipt, .data = &try stale_intent.encode() });
        try Check.failed(&request, .initial_child_publication_changed);
        const completed: contract.Intent = .{ .ticket = ticket, .phase = .unlinked };
        try tmp.dir.writeFile(io, .{ .sub_path = receipt, .data = &try completed.encode() });
        try Check.failed(&request, .initial_child_publication_changed);
        try tmp.dir.deleteFile(io, receipt);
        try Check.failed(&request, .initial_child_publication_changed);
    }
}

test "storage owner cold retirement response outlives its scratch allocator" {
    var directory = try TestDirectory.init("cold-retirement-response");
    defer directory.cleanup();
    const ticket = coldRetirementTicket(19);
    const ns = ticket.namespace();
    var db = try db_mod.DB.open(std.testing.allocator, directory.path(), .{ .identity_namespace = ns, .start_optional_runtimes = false });
    defer db.close();
    const token = try ticket.encode();
    var scratch: [8192]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    var output: kernel_owner_abi.OwnedBytes = .{};
    try hiddenRestoreJson(fixed.allocator(), &db, &.{
        .operation = .inspect_initial_child_retirement,
        .table_id = ns.table_id,
        .snapshot_token = .fromSlice(&token),
    }, &output);
    try std.testing.expect(!fixed.ownsPtr(output.ptr.?));
    defer storageOwnerBufferDestroy(&output);
    @memset(&scratch, 0);
    const State = @import("antfly_local_sources").storage_db_relational_initial_child_publication.ColdRetirementState;
    var decoded = try std.json.parseFromSlice(State, std.testing.allocator, output.slice(), .{});
    defer decoded.deinit();
    try std.testing.expect(decoded.value == .unprovisioned);
}

test "storage owner remote content source refreshes policy and retains in-flight snapshots (#1221)" {
    const Source = struct {
        policy: []const u8 = "{\"allowed_paths\":[\"/first\"]}",
        failure: ?kernel_owner_abi.Status = null,
        successful_acquires_before_failure: usize = 0,
        fn acquire(raw: *anyopaque, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.failure) |failure| {
                if (self.successful_acquires_before_failure == 0) return failure;
                self.successful_acquires_before_failure -= 1;
            }
            out.* = .{ .ptr = @constCast(self.policy.ptr), .len = self.policy.len };
            return .ok;
        }
        fn release(_: *anyopaque, _: kernel_owner_abi.OwnedBytes) callconv(.c) void {}
    };
    var source = Source{};
    var context: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &context));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(context)) catch unreachable;
    const callbacks = server_api.kernel_runtime_services.RemoteContentSource{ .context = &source, .acquire = Source.acquire, .release = Source.release };
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextConfigureRemoteContentSource(context, &callbacks));
    const owner = asStorageOwnerContext(context).?;
    owner.acquire();
    defer owner.release();
    const facade = owner.remoteContent().?;
    var before = try facade.acquire();
    defer before.deinit();
    source.policy = "{\"allowed_paths\":[\"/second\"]}";
    var after = try facade.acquire();
    defer after.deinit();
    try std.testing.expectEqualStrings("/first", before.config.security.?.allowed_paths.?[0]);
    try std.testing.expectEqualStrings("/second", after.config.security.?.allowed_paths.?[0]);
    // Exercise the same remoteMedia helper used by enrichment through the
    // retained storage facade, including an allowlist expansion and revocation.
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "media.png", .data = "png payload" });
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "media.png", alloc);
    defer alloc.free(path);
    const doc = try std.fmt.allocPrint(alloc, "{{\"url\":\"file://{s}\"}}", .{path});
    defer alloc.free(doc);
    const remote = @import("antfly_local_sources").template_remote;
    const render_config = remote.RenderConfig{ .remote_content = facade, .io = std.testing.io };
    source.policy = "{\"allowed_paths\":[]}";
    try std.testing.expectError(error.PermanentPromptFailure, remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config));
    const allowed = try std.json.Stringify.valueAlloc(alloc, .{ .allowed_paths = .{root} }, .{});
    defer alloc.free(allowed);
    source.policy = allowed;
    const rendered = try remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config);
    defer alloc.free(rendered);
    try std.testing.expect(std.mem.indexOf(u8, rendered, "image/png") != null);
    source.policy = "{\"allowed_paths\":[]}";
    try std.testing.expectError(error.PermanentPromptFailure, remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config));
    // A failed snapshot must never become a permanent permission denial.
    // Test both the initial render budget snapshot and the fetch snapshot.
    source.policy = allowed;
    source.failure = .out_of_memory;
    try std.testing.expectError(error.OutOfMemory, facade.acquire());
    try std.testing.expectError(error.OutOfMemory, remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config));
    source.successful_acquires_before_failure = 1;
    try std.testing.expectError(error.OutOfMemory, remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config));
    source.failure = .resource_temporarily_unavailable;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, facade.acquire());
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config));
    source.successful_acquires_before_failure = 1;
    try std.testing.expectError(error.TransientPromptFailure, remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config));
    source.failure = null;
    source.policy = "invalid JSON";
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, facade.acquire());
    source.policy = allowed;
    const recovered = try remote.renderJsonToValidatedTextWithConfig(alloc, "{{remoteMedia url=url}}", doc, render_config);
    defer alloc.free(recovered);
    try std.testing.expect(std.mem.indexOf(u8, recovered, "image/png") != null);
}

test "capi storage owner candidate batches release native views through their owning adapter" {
    const Fixture = struct {
        source: db_mod.CandidateSource = undefined,
        invalid: bool = false,
        released: usize = 0,
        reads: usize = 0,
        fn legacyGet(_: ?*anyopaque, _: kernel_owner_abi.BorrowedBytes, _: kernel_owner_abi.BorrowedBytes, _: ?*anyopaque, _: kernel_owner_abi.ResolutionCandidateConsumeFn) callconv(.c) kernel_owner_abi.Status {
            return .ok;
        }
        fn nativeGet(ptr: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            return null;
        }
        fn release(ptr: ?*anyopaque) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.released += 1;
        }
        fn begin(ptr: ?*anyopaque, _: ?[*]const kernel_owner_abi.BorrowedBytes, _: u64, output: *kernel_owner_abi.ResolutionCandidateConfig) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            const bytes = std.mem.asBytes(&self.source);
            output.* = .{
                .callback_ctx = self,
                .native_view = .fromSlice(if (self.invalid) bytes[0..1] else bytes),
                .native_view_contract = .fromSlice(db_mod.CandidateSource.nativeContractBytes()),
                .release_fn = release,
            };
            return .ok;
        }
    };
    for ([_]bool{ false, true }) |invalid| {
        var fixture: Fixture = .{ .invalid = invalid };
        fixture.source = .{ .ptr = &fixture, .vtable = &.{ .get = Fixture.nativeGet } };
        var hooks: StorageOwnerRuntimeHooks = .{ .config = .{ .resolution_candidates = .{ .callback_ctx = &fixture, .get_fn = Fixture.legacyGet, .begin_batch_fn = Fixture.begin } }, .group_id = 1 };
        const source = (try server_api.test_support.candidateSource(&hooks)).?;
        if (invalid) {
            try std.testing.expectError(error.InvalidAbiVersion, source.beginBatch(std.testing.allocator, &.{"entities"}));
        } else {
            const batch = try source.beginBatch(std.testing.allocator, &.{"entities"});
            defer batch.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(*anyopaque, @ptrCast(&fixture)), batch.source.ptr);
            try std.testing.expect(batch.release_context.? != batch.source.ptr);
            try std.testing.expectEqual(@as(?[]u8, null), try batch.source.get(std.testing.allocator, "entities", "key"));
            try std.testing.expectEqual(@as(usize, 1), fixture.reads);
        }
        try std.testing.expectEqual(@as(usize, 1), fixture.released);
    }
    var fallback: StorageOwnerRuntimeHooks = .{ .config = .{ .resolution_candidates = .{ .get_fn = Fixture.legacyGet } }, .group_id = 1 };
    const source = (try server_api.test_support.candidateSource(&fallback)).?;
    const batch = try source.beginBatch(std.testing.allocator, &.{"entities"});
    defer batch.deinit(std.testing.allocator);
    try std.testing.expect(batch.release == null);
}

test "storage owner remote content source preserves scoped GCS connections and snapshot lifetime" {
    const Source = struct {
        config: *@import("antfly_local_sources").common_config.Config,
        fn acquire(raw: *anyopaque, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const bytes = @import("antfly_local_sources").common_config.remoteContentSnapshotJsonAlloc(std.testing.allocator, &self.config.remote_content.?) catch return .out_of_memory;
            out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
            return .ok;
        }
        fn release(_: *anyopaque, bytes: kernel_owner_abi.OwnedBytes) callconv(.c) void {
            std.testing.allocator.free(bytes.slice());
        }
    };
    const alloc = std.testing.allocator;
    var config = try @import("antfly_local_sources").common_config.Config.parseFromSlice(alloc,
        \\{"connections":{"archive":{"kind":"external_io","capabilities":["content.fetch"],"external_io":{"protocol":"gcs","buckets":["originals"],"prefix":"objects/sha256","credentials":{"source":"bearer_token","bearer_token":"${secret:missing-gcs-reader}"}}}}}
    );
    defer config.deinit();
    var source = Source{ .config = &config };
    var context: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &context));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(context)) catch unreachable;
    const callbacks = server_api.kernel_runtime_services.RemoteContentSource{ .version = 2, .context = &source, .acquire = Source.acquire, .release = Source.release };
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextConfigureRemoteContentSource(context, &callbacks));
    const owner = asStorageOwnerContext(context).?;
    owner.acquire();
    defer owner.release();
    const facade = owner.remoteContent().?;
    var before = try facade.acquire();
    defer before.deinit();
    const connection = before.config.gcs_connections.get("archive").?;
    try std.testing.expectEqualStrings("originals", connection.buckets[0]);
    try std.testing.expectEqualStrings("objects/sha256", connection.prefix.?);
    try std.testing.expectEqualStrings("${secret:missing-gcs-reader}", connection.credentials.bearer_token.?);
    const remote = @import("antfly_local_sources").template_remote;
    const render_config = remote.RenderConfig{ .remote_content = facade, .io = std.testing.io };
    // Scope rejection must precede resolution of the deliberately missing secret.
    try std.testing.expectError(error.GcsConnectionNotFoundOrOutOfScope, remote.downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, render_config, "gs://originals/elsewhere/doc.pdf?generation=123", "archive"));
    // An authorized locator reaches credential resolution through the owner facade.
    try std.testing.expectError(error.SecretNotFound, remote.downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, render_config, "gs://originals/objects/sha256/doc.pdf?generation=123", "archive"));
    config.remote_content.?.gcs_connections.clearRetainingCapacity();
    var after = try facade.acquire();
    defer after.deinit();
    try std.testing.expectEqual(@as(usize, 0), after.config.gcs_connections.count());
    try std.testing.expectEqualStrings("objects/sha256", before.config.gcs_connections.get("archive").?.prefix.?);
    try std.testing.expectError(error.GcsConnectionNotFoundOrOutOfScope, remote.downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, render_config, "gs://originals/objects/sha256/doc.pdf?generation=123", "archive"));
}

test "storage owner remote content source preserves S3 and HTTP credentials" {
    const Source = struct {
        config: *@import("antfly_local_sources").common_config.Config,
        fn acquire(raw: *anyopaque, out: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const bytes = @import("antfly_local_sources").common_config.remoteContentSnapshotJsonAlloc(std.testing.allocator, &self.config.remote_content.?) catch return .out_of_memory;
            out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
            return .ok;
        }
        fn release(_: *anyopaque, bytes: kernel_owner_abi.OwnedBytes) callconv(.c) void {
            std.testing.allocator.free(bytes.slice());
        }
    };
    const alloc = std.testing.allocator;
    // The shape Colony renders for an attached S3-compatible storage key and a
    // GitHub installation: unresolved secret references plus a default S3 name.
    var config = try @import("antfly_local_sources").common_config.Config.parseFromSlice(alloc,
        \\{"remote_content":{"default_s3":"r2","s3":{"r2":{"endpoint":"account.r2.cloudflarestorage.com","region":"auto","use_ssl":true,"buckets":["media"],"access_key_id":"${secret:missing-r2-access}","secret_access_key":"${secret:missing-r2-secret}"}},"http":{"github":{"base_url":"https://api.github.com/repos/acme/","headers":{"Authorization":"${secret:missing-github-token}"},"security":{"allowed_hosts":["api.github.com"]}}}}}
    );
    defer config.deinit();
    var source = Source{ .config = &config };
    var context: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &context));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(context)) catch unreachable;
    const callbacks = server_api.kernel_runtime_services.RemoteContentSource{ .version = 2, .context = &source, .acquire = Source.acquire, .release = Source.release };
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextConfigureRemoteContentSource(context, &callbacks));
    const owner = asStorageOwnerContext(context).?;
    owner.acquire();
    defer owner.release();
    const facade = owner.remoteContent().?;
    const remote = @import("antfly_local_sources").template_remote;
    const render_config = remote.RenderConfig{ .remote_content = facade, .io = std.testing.io };
    // An unnamed s3:// locator selects the default credential and reaches
    // secret resolution instead of failing with MissingS3Credentials.
    try std.testing.expectError(error.SecretNotFound, remote.downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, render_config, "s3://media/sources/clip.gif", null));
    // Scope rejection still precedes resolution of the missing secret.
    try std.testing.expectError(error.S3CredentialNotFoundOrOutOfScope, remote.downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, render_config, "s3://elsewhere/clip.gif", "r2"));
    // A matching HTTP base URL resolves its header secrets before any request.
    try std.testing.expectError(error.SecretNotFound, remote.downloadRemoteContentOutcomeAllocWithRenderConfig(alloc, render_config, "https://api.github.com/repos/acme/widgets/contents/README.md", null));

    var snapshot = try facade.acquire();
    defer snapshot.deinit();
    try std.testing.expectEqualStrings("r2", snapshot.config.default_s3.?);
    const s3 = snapshot.config.getS3("r2").?;
    try std.testing.expectEqualStrings("account.r2.cloudflarestorage.com", s3.endpoint.?);
    try std.testing.expectEqualStrings("media", s3.buckets.?[0]);
    try std.testing.expectEqualStrings("${secret:missing-r2-access}", s3.access_key_id.?);
    const http = snapshot.config.getHttp("github").?;
    try std.testing.expectEqualStrings("https://api.github.com/repos/acme/", http.base_url.?);
    try std.testing.expectEqualStrings("${secret:missing-github-token}", http.headers.get("Authorization").?);
    try std.testing.expectEqualStrings("api.github.com", http.security.?.allowed_hosts.?[0]);
}

test "storage owner remote content source caches revisions without hiding errors or invalidating readers" {
    const Source = struct {
        revision: std.atomic.Value(u8) = .init(1),
        payloads: std.atomic.Value(usize) = .init(0),
        releases: std.atomic.Value(usize) = .init(0),
        failure: kernel_owner_abi.Status = .ok,
        malformed: bool = false,
        block_probe: std.atomic.Value(bool) = .init(false),
        probe_started: std.atomic.Value(bool) = .init(false),
        resume_probe: std.atomic.Value(bool) = .init(false),

        fn acquire(_: *anyopaque, _: *kernel_owner_abi.OwnedBytes) callconv(.c) kernel_owner_abi.Status {
            // v3 must use the conditional callback.
            return .invalid_argument;
        }
        fn probe(raw: *anyopaque, out: *remote_content_services.CachedRemoteContentSource.Revision) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.failure != .ok) return self.failure;
            if (self.block_probe.swap(false, .acq_rel)) {
                self.probe_started.store(true, .release);
                while (!self.resume_probe.load(.acquire)) std.testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
            }
            out.* = .{ .value = @splat(self.revision.load(.acquire)), .known = 1 };
            return .ok;
        }
        fn acquireIfChanged(raw: *anyopaque, previous: ?*const [32]u8, out: *remote_content_services.CachedRemoteContentSource.Update) callconv(.c) kernel_owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.failure != .ok) return self.failure;
            const revision: [32]u8 = @splat(self.revision.load(.acquire));
            out.* = .{ .revision = revision };
            if (previous) |old| if (std.mem.eql(u8, old, &revision)) return .ok;
            const json = if (self.malformed) "{invalid" else if (revision[0] == 1)
                \\{"default_s3":"r2","s3":[{"name":"r2","credential":{"buckets":["old"],"secret_access_key":"${secret:old}"}}],"http":[{"name":"github","headers":[{"name":"Authorization","value":"${secret:old}"}]}]}
            else
                \\{"default_s3":"r2","s3":[{"name":"r2","credential":{"buckets":["new"],"secret_access_key":"${secret:new}"}}],"http":[{"name":"github","headers":[{"name":"Authorization","value":"${secret:new}"}]}]}
            ;
            const bytes = std.testing.allocator.dupe(u8, json) catch return .out_of_memory;
            out.bytes = .{ .ptr = bytes.ptr, .len = bytes.len };
            _ = self.payloads.fetchAdd(1, .monotonic);
            return .ok;
        }
        fn release(raw: *anyopaque, bytes: kernel_owner_abi.OwnedBytes) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.testing.allocator.free(bytes.slice());
            _ = self.releases.fetchAdd(1, .monotonic);
        }
    };
    var source: Source = .{};
    var context: ?*anyopaque = null;
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextCreate(&.{}, &context));
    defer std.testing.expectEqual(kernel_owner_abi.Status.ok, storageOwnerContextDestroy(context)) catch unreachable;
    const callbacks = remote_content_services.CachedRemoteContentSource{
        .source = .{ .version = 3, .context = &source, .acquire = Source.acquire, .release = Source.release },
        .probe = Source.probe,
        .acquire_if_changed = Source.acquireIfChanged,
    };
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextConfigureRemoteContentSource(context, &callbacks.source));
    const facade = asStorageOwnerContext(context).?.remoteContent().?;
    var before = try facade.acquire();
    defer before.deinit();
    for (0..1000) |_| {
        var held = try facade.acquire();
        defer held.deinit();
        try std.testing.expectEqual(before.config, held.config);
    }
    try std.testing.expectEqual(@as(usize, 1), source.payloads.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), source.releases.load(.acquire));

    const Acquisition = struct {
        facade: *const server_api.scraping.RemoteContentConfig,
        completed: std.atomic.Value(bool) = .init(false),
        failed: bool = false,
        fn run(self: *@This()) void {
            defer self.completed.store(true, .release);
            var held = self.facade.acquire() catch {
                self.failed = true;
                return;
            };
            held.deinit();
        }
    };
    // Hold one publisher acquisition open, as a slow file refresh would. A
    // second acquisition of the current revision must finish before release.
    source.block_probe.store(true, .release);
    var blocked = Acquisition{ .facade = facade };
    var blocked_task = try std.testing.io.concurrent(Acquisition.run, .{&blocked});
    defer {
        source.resume_probe.store(true, .release);
        blocked_task.await(std.testing.io);
    }
    for (0..1000) |_| {
        if (source.probe_started.load(.acquire)) break;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(source.probe_started.load(.acquire));
    var independent = Acquisition{ .facade = facade };
    var independent_task = try std.testing.io.concurrent(Acquisition.run, .{&independent});
    defer {
        source.resume_probe.store(true, .release);
        independent_task.await(std.testing.io);
    }
    for (0..1000) |_| {
        if (independent.completed.load(.acquire)) break;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    const completed_while_blocked = independent.completed.load(.acquire);
    source.resume_probe.store(true, .release);
    blocked_task.await(std.testing.io);
    independent_task.await(std.testing.io);
    try std.testing.expect(completed_while_blocked);
    try std.testing.expect(!blocked.failed and !independent.failed);

    source.failure = .timeout;
    try std.testing.expectError(error.Timeout, facade.acquire());
    source.failure = .out_of_memory;
    try std.testing.expectError(error.OutOfMemory, facade.acquire());
    source.failure = .cancelled;
    try std.testing.expectError(error.Canceled, facade.acquire());
    source.failure = .resource_temporarily_unavailable;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, facade.acquire());
    source.failure = .ok;
    source.revision.store(2, .release);
    source.malformed = true;
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, facade.acquire());
    source.malformed = false;
    var after = try facade.acquire();
    defer after.deinit();
    try std.testing.expect(before.config != after.config);
    try std.testing.expectEqualStrings("new", after.config.getS3("r2").?.buckets.?[0]);
    try std.testing.expectEqualStrings("${secret:new}", after.config.getHttp("github").?.headers.get("Authorization").?);
    try std.testing.expectEqualStrings("old", before.config.getS3("r2").?.buckets.?[0]);
    try std.testing.expectEqualStrings("${secret:old}", before.config.getHttp("github").?.headers.get("Authorization").?);

    const Reader = struct {
        facade: *const server_api.scraping.RemoteContentConfig,
        round: std.atomic.Value(usize) = .init(0),
        completed: std.atomic.Value(usize) = .init(0),
        stop: std.atomic.Value(bool) = .init(false),
        invalid: std.atomic.Value(bool) = .init(false),
        fn run(self: *@This()) void {
            for (1..21) |round| {
                while (self.round.load(.acquire) < round) {
                    if (self.stop.load(.acquire)) return;
                    std.testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
                }
                var held = self.facade.acquire() catch {
                    self.invalid.store(true, .release);
                    _ = self.completed.fetchAdd(1, .release);
                    continue;
                };
                defer held.deinit();
                const s3 = held.config.getS3("r2").?.secret_access_key.?;
                const http = held.config.getHttp("github").?.headers.get("Authorization").?;
                const expected = if (round % 2 == 1) "${secret:old}" else "${secret:new}";
                if (!std.mem.eql(u8, s3, http) or !std.mem.eql(u8, s3, expected)) self.invalid.store(true, .release);
                _ = self.completed.fetchAdd(1, .release);
            }
        }
    };
    var reader = Reader{ .facade = facade };
    var first = try std.testing.io.concurrent(Reader.run, .{&reader});
    defer {
        reader.stop.store(true, .release);
        first.await(std.testing.io);
    }
    var second = try std.testing.io.concurrent(Reader.run, .{&reader});
    defer {
        reader.stop.store(true, .release);
        second.await(std.testing.io);
    }
    const payloads_before_rounds = source.payloads.load(.acquire);
    for (0..20) |i| {
        source.revision.store(@intCast(1 + i % 2), .release);
        reader.round.store(i + 1, .release);
        var held = try facade.acquire();
        held.deinit();
        for (0..1000) |_| {
            if (reader.completed.load(.acquire) >= 2 * (i + 1)) break;
            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        try std.testing.expectEqual(2 * (i + 1), reader.completed.load(.acquire));
    }
    first.await(std.testing.io);
    second.await(std.testing.io);
    try std.testing.expect(!reader.invalid.load(.acquire));
    try std.testing.expectEqual(payloads_before_rounds + 20, source.payloads.load(.acquire));
    try std.testing.expectEqual(source.payloads.load(.acquire), source.releases.load(.acquire));

    // Reconfiguration drops only the cache's reference, not outstanding leases.
    try std.testing.expectEqual(kernel_owner_abi.Status.ok, server_api.storageOwnerContextConfigureRemoteContentSecurity(context, .fromSlice("{}")));
    try std.testing.expectEqualStrings("${secret:old}", before.config.getHttp("github").?.headers.get("Authorization").?);
    try std.testing.expectEqualStrings("${secret:new}", after.config.getHttp("github").?.headers.get("Authorization").?);
}
