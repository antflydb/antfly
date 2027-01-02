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

//! Private compiled local storage owner. Calls cover whole lifecycle, mutation,
//! query, schema, index and maintenance operations. Record loops stay in owner.
const std = @import("std");
pub const enabled = @import("engine_selection.zig").enabled;
const db = @import("db/db.zig");
const DB = db.DB;
const graph_mod = @import("../graph/graph.zig");
const Allocator = std.mem.Allocator;
const types = @import("db/types.zig");
const BatchProfile = db.BatchProfile;
const BatchExecutionOptions = @import("db/execution_resources.zig").BatchExecutionOptions;
const SearchWithDenseProfileResult = db.SearchWithDenseProfileResult;
const SearchWithCapturedRequestResult = db.SearchWithCapturedRequestResult;
const schema_mod = @import("schema.zig");
const OpenOptions = db.OpenOptions;
pub const session_contract = @import("read_session_contract.zig");
const native = @import("antfly_runtime_abi").native_abi;
const callback = @import("antfly_runtime_abi").callback_abi;
pub const Failure = @import("native_outcome.zig").Failure;
pub const Outcome = @import("native_outcome.zig").Outcome;
pub const ReplayCallbacks = struct { progress: db.ReplayProgressHook };
pub const ReplayBoundary = @import("named_callback.zig").Boundary(ReplayCallbacks);
pub const BackupPlan = struct { value: @import("../api/backup_contract.zig").TableBackupPlan, io: ?native.IoBorrow };
/// Restore owns a disposable generation; keep its record loops and errors in
/// the physical storage unit. Callbacks here return no Zig error values.
pub const PortableRestoreImportOptions = @import("portable_backup.zig").RestoreImportOptions;
pub const WriterBorrow = @import("native_writer.zig").Borrow;
pub const PortableExportOptions = struct {
    value: @import("portable_backup.zig").ExportOptions,
    spool: ?struct { io: native.IoBorrow, directory: []const u8, max_bytes: u64 },
};

const PublicationCapture = @import("../system_catalog/logical_replication_capture.zig");
const PublicationRef = @import("../system_catalog/logical_replication_publisher.zig").CaptureRef;
const PublicationCapacity = @import("../system_catalog/logical_replication_capacity.zig");

pub const VTable = struct {
    hasPublicationReadLease: *const fn ([]const u8, ?native.IoBorrow) Outcome(bool),
    acquirePublicationReadLease: *const fn (Allocator, []const u8, ?native.IoBorrow) Outcome(?@import("read_session_values.zig").PublicationReadLease),
    openCypherPinnedRelationalSession: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, []const u8, types.ScanOptions) Outcome(session_contract.Handle),
    openCypherPinnedDocumentSession: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, []const u8, types.ScanOptions) Outcome(session_contract.Handle),
    restoreEncryptedDatabasePathToDirectory: *const fn (Allocator, native.IoBorrow, @import("../capi/db.zig").EncryptedDirectoryRestore) Outcome(void),
    materializeRestoreSourceDecoder: *const fn (*const @import("db/generation_lifecycle.zig").StagedGeneration, Allocator, native.IoBorrow, []const u8, OpenOptions, @import("restore_decoder_contract.zig").Plan) Outcome(void),
    enqueueGeneratedArtifactCatalog: *const fn (*DB) Outcome(void),
    captureQueryCutAtStatementFence: *const fn (self: *DB, request: @import("db/native_query_cut_contract.zig").Request, fence: session_contract.Handle, cancellation: types.CancellationToken) Outcome(void),
    releaseStatementQueryCut: *const fn (self: *DB, request: @import("db/native_query_cut_contract.zig").Request) Outcome(void),
    graphEdgesForCypherPageAt: *const fn (
        self: *DB,
        alloc: Allocator,
        index_name: []const u8,
        key: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        cursor: ?graph_mod.CypherEdgeScanCursor,
        limits: graph_mod.EdgePageLimits,
        ttl_now_ns: u64,
    ) Outcome(graph_mod.CypherEdgePage),
    graphEdgesForCypherPageAuthorizedAt: *const fn (
        self: *DB,
        alloc: Allocator,
        index_name: []const u8,
        key: []const u8,
        edge_types: []const []const u8,
        direction: graph_mod.EdgeDirection,
        cursor: ?graph_mod.CypherEdgeScanCursor,
        limits: graph_mod.EdgePageLimits,
        ttl_now_ns: u64,
        principal_proof: []const u8,
        database: []const u8,
    ) Outcome(graph_mod.CypherEdgePage),
    graphEdgesForCypherCapturePageAuthorizedAt: *const fn (self: *DB, fence: session_contract.Handle, alloc: Allocator, index_name: []const u8, key: []const u8, edge_types: []const []const u8, direction: graph_mod.EdgeDirection, cursor: ?graph_mod.CypherEdgeScanCursor, limits: graph_mod.EdgePageLimits, ttl_now_ns: u64, principal_proof: []const u8, database: []const u8) Outcome(graph_mod.CypherEdgePage),
    cypherDocumentScanOptions: *const fn (self: *DB, alloc: Allocator, input: types.ScanOptions) Outcome(types.ScanOptions),
    acquireCypherReadAuthority: *const fn (self: *DB, alloc: Allocator, proof: []const u8, database: []const u8) Outcome(DB.CypherReadLease),
    permitsCypherDocument: *const fn (self: *DB, alloc: Allocator, document: std.json.Value, json_null_fields: []const []const u8, proof: []const u8, database: []const u8) Outcome(bool),
    cypherFieldDerivedEdgeType: *const fn (self: *const DB, index_name: []const u8, edge_type: []const u8) Outcome(bool),
    getCypherPinnedDocument: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, types.LookupOptions) Outcome(?types.LookupResult),
    cypherPinnedTermKeys: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, []const u8, u32) Outcome(?[][]u8),
    getCypherDocuments: *const fn (*DB, Allocator, []const []const u8, types.ScanOptions, u64) Outcome([]?types.LookupResult),
    getCypherPinnedDocuments: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const []const u8, types.ScanOptions) Outcome([]?types.LookupResult),
    cypherDocumentsPresent: *const fn (*DB, Allocator, []const []const u8, types.ScanOptions, u64) Outcome([]bool),
    cypherSearchStats: *const fn (*DB, Allocator, types.SearchRequest, []const u8, []const u8, []const []const u8) Outcome([]const @import("../search/distributed_stats.zig").TextFieldStats),
    cypherPinnedDocumentsPresent: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const []const u8, types.ScanOptions) Outcome([]bool),
    captureCypherSelectedSnapshot: *const fn (*DB, Allocator, session_contract.Handle, []const []const u8, u64, types.CancellationToken) Outcome(DB.CypherPinnedSnapshot),
    captureCypherPinnedSnapshot: *const fn (*DB, Allocator, session_contract.Handle, @import("cypher").catalog.Graph, []const u8) Outcome(DB.CypherPinnedSnapshot),
    visitCypherDocuments: *const fn (*DB, Allocator, []const u8, []const u8, types.ScanOptions, types.ScanVisitor) Outcome(void),
    visitCypherPinnedDocuments: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, []const u8, types.ScanOptions, types.ScanVisitor) Outcome(void),
    scanCypherPinnedSnapshot: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, []const u8, types.ScanOptions) Outcome(types.ScanResult),
    cypherAdjacencyRoutes: *const fn (*DB, Allocator) Outcome([]const @import("cypher").backend.AdjacencyRoute),
    cypherPinnedAdjacencyRoutes: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot) Outcome([]const @import("cypher").backend.AdjacencyRoute),
    cypherArtifactPayload: *const fn (*DB, Allocator, []const u8, ?*DB.CypherPinnedSnapshot) Outcome(?types.LookupResult),
    graphEdgesForCypherPinnedSnapshot: *const fn (*DB, Allocator, *DB.CypherPinnedSnapshot, []const u8, []const u8, []const []const u8, graph_mod.EdgeDirection, ?graph_mod.CypherEdgeScanCursor, graph_mod.EdgePageLimits) Outcome(graph_mod.CypherEdgePage),
    cypherPinnedSnapshotDeinit: *const fn (*DB.CypherPinnedSnapshot) Outcome(void),
    cypherGraphIndexIdentity: *const fn (self: *const DB, alloc: Allocator, index_name: []const u8) Outcome(?@import("cypher").catalog.IndexIdentity),
    hasRetainedQueryCut: *const fn (self: *const DB) Outcome(bool),
    searchCypherCut: *const fn (self: *DB, alloc: Allocator, req: types.SearchRequest, proof: []const u8, database: []const u8) Outcome(types.SearchResult),
    portableExportToWriterWithOptions: *const fn (Allocator, *@import("docstore.zig").DocStore, WriterBorrow, PortableExportOptions) Outcome(void),
    openVerifiedRestoreSource: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, expected_namespace: @import("db/doc_identity.zig").Namespace) Outcome(DB),
    restoreSnapshotToDeferredRuntimeRepairWithIoAndCancellation: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, io: native.IoBorrow, snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, identity: db.RestoreIdentity, cancellation: types.CancellationToken) Outcome(void),
    restoreMaterializedNativeGenerationToDeferredRuntimeRepairWithIoAndCancellation: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, io: native.IoBorrow, primary_snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, identity: db.RestoreIdentity, native_generation: *@import("db/native_backup.zig").LoadedManifest, cancellation: types.CancellationToken) Outcome(void),
    restoreMaterializedNativePrimaryAndPlanProjectionsWithIoAndCancellation: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, io: native.IoBorrow, primary_snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, identity: db.RestoreIdentity, native_generation: *@import("db/native_backup.zig").LoadedManifest, cancellation: types.CancellationToken) Outcome(void),
    finishMaterializedNativeGenerationWithIo: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, io: native.IoBorrow, path: []const u8, opts: db.OpenOptions, native_generation: *@import("db/native_backup.zig").LoadedManifest, complete_runtime_repair: bool) Outcome(void),
    restoreSnapshotToLocalDeferredRuntimeRepairWithIoAndCancellation: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, io: native.IoBorrow, snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, cancellation: types.CancellationToken) Outcome(bool),
    markRestorePrimaryRestoredForPathWithArtifactWithIo: *const fn (alloc: std.mem.Allocator, io: native.IoBorrow, path: []const u8, backup_id: []const u8, location: []const u8, artifact_sha256: []const u8, snapshot_path: []const u8, group_id: u64) Outcome(void),
    portableExport: *const fn (std.mem.Allocator, *@import("docstore.zig").DocStore, *std.ArrayList(u8)) Outcome(void),
    resolutionDeinit: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(void),
    resolutionStart: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(void),
    resolutionStop: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(void),
    resolutionCatchUp: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(void),
    resolutionCatchUpOnce: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime, deadline_ns: u64) Outcome(void),
    resolutionRequestReresolveBacklog: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(void),
    resolutionHasReresolveBacklog: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(bool),
    resolutionRunReresolveBacklogWindow: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime) Outcome(@import("db/resolution_runtime.zig").ReresolveEnqueueResult),
    resolutionPendingReviews: *const fn (self: *@import("db/resolution_runtime.zig").ResolutionRuntime, alloc: std.mem.Allocator) Outcome([]@import("db/resolution_runtime.zig").PendingReview),
    promotionDeinit: *const fn (self: *@import("db/promotion_runtime.zig").PromotionRuntime) Outcome(void),
    promotionStart: *const fn (self: *@import("db/promotion_runtime.zig").PromotionRuntime) Outcome(void),
    promotionStop: *const fn (self: *@import("db/promotion_runtime.zig").PromotionRuntime) Outcome(void),
    promotionCatchUp: *const fn (self: *@import("db/promotion_runtime.zig").PromotionRuntime) Outcome(void),
    pinnedSnapshotDeinit: *const fn (self: *@import("db/core.zig").PinnedStoreSnapshot) Outcome(void),
    pinnedSnapshotMaterializeWithSink: *const fn (self: *@import("db/core.zig").PinnedStoreSnapshot, alloc: Allocator, io: native.IoBorrow, snapshot_root: []const u8, cancellation: types.CancellationToken, sink: ?@import("native_artifact_sink.zig").Sink) Outcome(u64),
    sourcePinLocate: *const fn (db: *DB, scope: @import("db/online_source.zig").Scope) Outcome(@import("db/online_source.zig").Located),
    sourcePinEnsureAssumeApply: *const fn (db: *DB, scope: @import("db/online_source.zig").Scope) Outcome(void),
    sourcePinPublicationCertificateIfPresent: *const fn (db: *DB, scope: @import("db/online_source.zig").Scope, cancellation: types.CancellationToken) Outcome(?@import("source_snapshot.zig").Certificate),
    sourcePinPreparePublication: *const fn (db: *DB, scope: @import("db/online_source.zig").Scope, cancellation: types.CancellationToken) Outcome(@import("source_snapshot.zig").Certificate),
    sourcePinReclaimReleased: *const fn (db: *DB, scope: @import("db/online_source.zig").Scope) Outcome(void),
    sourcePinReconcileReleasedWithBudget: *const fn (db: *DB, budget: @import("db/source_pin_gc.zig").Budget) Outcome(@import("db/source_pin_gc.zig").Work),
    writeCorruptEmbeddingArtifactInDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, doc_key: []const u8, index_name: []const u8) Outcome(bool),
    writeConfigureRestoreOwnerDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, bootstrap: @import("db/restore_staging_contract.zig").OwnerBootstrap, allow_canceled: bool, hot_standby_replay: bool) Outcome(void),
    writeCreateManagedDbEnrichments: *const fn (allocator: std.mem.Allocator, raw_indexes_json: []const u8, runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, local_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, remote_capability_cache: ?*@import("antfly_inference_remote_capabilities").Cache, inference_api_url: ?[]const u8, inference_api_key: ?[]const u8, source_table: []const u8, store: ?*@import("../common/secrets.zig").FileStore, remote: ?*const @import("write.zig").scraping.RemoteContentConfig, inference_connections: ?*const @import("write.zig").InferenceConnections) Outcome(@import("write.zig").ManagedDbEnrichmentSet),
    writeReconfigureManagedDbEnrichmentRuntime: *const fn (ignored_allocator: std.mem.Allocator, db: *@import("db/mod.zig").DB, indexes_json: []const u8, backend_runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, remote_capability_cache: ?*@import("antfly_inference_remote_capabilities").Cache, inference_api_url: ?[]const u8, inference_api_key: ?[]const u8, source_table: []const u8, secret_store: ?*@import("../common/secrets.zig").FileStore, remote_content: ?*const @import("write.zig").scraping.RemoteContentConfig, inference_connections: ?*const @import("write.zig").InferenceConnections) Outcome(void),
    writePrepareManagedSchemaBeforeIndexLoad: *const fn (alloc: std.mem.Allocator, mode: @import("../api/write_contract.zig").ManagedDbOpenMode, schema_json: ?[]const u8) Outcome(?@import("db/mod.zig").SchemaBeforeIndexLoad),
    writeOpenManagedDbWithIndexesJsonAndCacheModeWithRuntimeAndLocalAntflyAndIdentityWithOptions: *const fn (alloc: std.mem.Allocator, path: []const u8, indexes_json: []const u8, lsm_cache: ?*@import("lsm_backend/mod.zig").Cache, hbc_cache: ?*@import("hbc_adapter.zig").Cache, lsm_root_generation: u64, resource_manager: ?*@import("resource_manager.zig").ResourceManager, mode: @import("../api/write_contract.zig").ManagedDbOpenMode, backend_runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, secret_store: ?*@import("../common/secrets.zig").FileStore, remote_content: ?*const @import("write.zig").scraping.RemoteContentConfig, identity_namespace: ?@import("db/doc_identity.zig").Namespace, options: @import("write.zig").ManagedDbOpenOptions) Outcome(@import("db/mod.zig").DB),
    writeLoadLocalTableSchemaJson: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB) Outcome(?[]u8),
    writeExportPortableBackupShard: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, backup_root: []const u8, backup_id: []const u8, group_id: u64, shared_io: ?native.IoBorrow) Outcome([]@import("../api/backups.zig").ShardSnapshot),
    writeExportPortableBackupShardWithSeal: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, backup_root: []const u8, backup_id: []const u8, group_id: u64, shared_io: ?native.IoBorrow, sealed: ?@import("../api/backup_contract.zig").SealedHandle, cancellation: @import("db/mod.zig").types.CancellationToken) Outcome([]@import("../api/backups.zig").ShardSnapshot),
    writeCopyPreparedNativeBackupShardSnapshot: *const fn (alloc: std.mem.Allocator, native_snapshot: *@import("write.zig").NativeBackupShardSnapshot) Outcome([]@import("../api/backups.zig").ShardSnapshot),
    writeBackupStorageKernelOwnerDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, db_path: []const u8, group_id: u64, backup_root: []const u8, backup_id: []const u8, format: @import("../api/backups.zig").BackupFormat) Outcome([]@import("../api/backups.zig").ShardSnapshot),
    writeBackupStorageKernelOwnerDbWithControl: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, db_path: []const u8, group_id: u64, backup_root: []const u8, backup_id: []const u8, format: @import("../api/backups.zig").BackupFormat, cohort: ?@import("db/relational/integrity/topology_contract.zig").Fence, sealed: ?@import("db/native_backup_seal_contract.zig").Handle, control: @import("../api/backups.zig").BackupOperationControl) Outcome([]@import("../api/backups.zig").ShardSnapshot),
    writeExportPortableBackupFile: *const fn (alloc: std.mem.Allocator, store: *@import("db/mod.zig").docstore.DocStore, path: []const u8, shared_io: ?native.IoBorrow) Outcome(void),
    writeExportPortableBackupFileWithIo: *const fn (alloc: std.mem.Allocator, store: *@import("db/mod.zig").docstore.DocStore, path: []const u8, io: native.IoBorrow) Outcome(void),
    writeResolveWritesForSchemaValidation: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, base_writes: []const @import("db/mod.zig").types.BatchWrite, deletes: []const []const u8, transforms: []const @import("db/mod.zig").types.DocumentTransform) Outcome([]@import("db/mod.zig").types.BatchWrite),
    writeValidateTableBatchAgainstLocalSchema: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, writes: []const @import("db/mod.zig").types.BatchWrite, deletes: []const []const u8, transforms: []const @import("db/mod.zig").types.DocumentTransform) Outcome(void),
    writeApplyLocalTableSchemaJson: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, schema_json: []const u8) Outcome(void),
    writePrepareOwnerSchemaBeforeIndexLoad: *const fn (alloc: std.mem.Allocator, schema_json: []const u8) Outcome(?@import("db/mod.zig").SchemaBeforeIndexLoad),
    writeConfigureStorageKernelOwnerDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, table_name: []const u8, schema_json: []const u8, indexes_json: []const u8, backend_runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, secret_store: ?*@import("../common/secrets.zig").FileStore, remote_content: ?*const @import("write.zig").scraping.RemoteContentConfig, inference: @import("write.zig").InferenceDefaults, installed: ?*@import("write.zig").OwnerManagedConfig) Outcome(void),
    writeConfigureStorageKernelOwnerDbAtOpen: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, table_name: []const u8, schema_json: []const u8, indexes_json: []const u8, backend_runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, secret_store: ?*@import("../common/secrets.zig").FileStore, remote_content: ?*const @import("write.zig").scraping.RemoteContentConfig, inference: @import("write.zig").InferenceDefaults, installed: ?*@import("write.zig").OwnerManagedConfig, historical_ordered_apply: u8) Outcome(bool),
    writeOpenStorageKernelRestoreDb: *const fn (alloc: std.mem.Allocator, path: []const u8, schema_json: []const u8, indexes_json: []const u8, lsm_root_generation: u64, backend_runtime: *@import("db/mod.zig").background_runtime.BackendRuntime, identity_namespace: ?@import("db/doc_identity.zig").Namespace, prepared_restore: *const @import("backup_restore.zig").PreparedRestore) Outcome(@import("db/mod.zig").DB),
    writeRepairStorageKernelRestoreDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, group_id: u64, schema_json: []const u8, indexes_json: []const u8, cancellation: @import("db/mod.zig").types.CancellationToken) Outcome(void),
    writeReconcileStorageKernelOwnerDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, table_name: []const u8, schema_json: []const u8, indexes_json: []const u8, target_index_name: ?[]const u8, advance_index_repair: bool, backend_runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, inference: @import("write.zig").InferenceDefaults, installed: ?*@import("write.zig").OwnerManagedConfig, repair_options: @import("db/mod.zig").types.ArtifactRepairRunOptions, staged_publication: bool) Outcome(@import("../api/write_contract.zig").StorageKernelReconcileResult),
    writeRepairStorageKernelOwnerDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, target_index_name: ?[]const u8, advance_index_repair: bool, options: @import("db/mod.zig").types.ArtifactRepairRunOptions) Outcome(@import("../api/write_contract.zig").StorageKernelReconcileResult),
    writeValidateProvisionedDbIdentityNamespaceWithPolicy: *const fn (expected: ?@import("db/doc_identity.zig").Namespace, validation: @import("../api/write_contract.zig").StartupCatchUpMetadata.IdentityValidation, db: *const @import("db/mod.zig").DB) Outcome(void),
    writeBatchUsesDurableTransactionContract: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, req: @import("db/mod.zig").types.BatchRequest) Outcome(bool),
    writeTransactionUsesDurableContract: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, txn_id: @import("db/mod.zig").types.TxnId) Outcome(bool),
    writeApplyGraphMetricActionToDb: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, index_name: []const u8, metric_name: []const u8, action: []const u8) Outcome(@import("db/mod.zig").types.GraphMetricStatus),
    writeRunGraphMetricMaintenanceOrActionJsonAlloc: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, body: []const u8) Outcome([]u8),
    writeReconfigureManagedDbEnrichmentRuntimePaused: *const fn (ignored_allocator: std.mem.Allocator, db: *@import("db/mod.zig").DB, indexes_json: []const u8, backend_runtime: ?*@import("db/mod.zig").background_runtime.BackendRuntime, antfly_provider: ?@import("../inference/managed_embedder.zig").AntflyProvider, remote_capability_cache: ?*@import("antfly_inference_remote_capabilities").Cache, inference_api_url: ?[]const u8, inference_api_key: ?[]const u8, source_table: []const u8, secret_store: ?*@import("../common/secrets.zig").FileStore, remote_content: ?*const @import("write.zig").scraping.RemoteContentConfig, inference_connections: ?*const @import("write.zig").InferenceConnections) Outcome(void),
    writeExportPortableBackupFileWithSource: *const fn (alloc: std.mem.Allocator, store: *@import("db/mod.zig").docstore.DocStore, path: []const u8, io: native.IoBorrow, sealed: ?@import("write.zig").PortableCohortSource) Outcome(void),
    managedDbEnrichmentSetDeinit: *const fn (*@import("write.zig").ManagedDbEnrichmentSet, Allocator) Outcome(void),
    nativeBackupSnapshotDeinit: *const fn (*@import("write.zig").NativeBackupShardSnapshot, Allocator) Outcome(void),
    writePrepareNativeBackupShardSnapshot: *const fn (Allocator, *DB, []const u8, u64, BackupPlan) Outcome(@import("write.zig").NativeBackupShardSnapshot),
    portableDecoderStep: *const fn (Allocator, native.IoBorrow, std.Io.File, @import("portable_decoder.zig").Plan, types.CancellationToken) Outcome(bool),
    portableDecoderBindRange: *const fn (Allocator, *@import("docstore.zig").DocStore, types.ByteRange) Outcome(void),
    requireRewriteSourceManifest: *const fn (*DB, Allocator, *const @import("db/relational/schema_change/rewrite_program.zig").ProgramSet, types.CancellationToken) Outcome(void),
    verifyColdInitialChildSeed: *const fn (*DB, @import("db/relational/integrity/initial_child_publication.zig").Bootstrap) Outcome(void),
    syncPrimaryStore: *const fn (*DB) Outcome(void),

    queryExecuteStorageKernelGraphExpand: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, table_name: []const u8, req: @import("../api/graph.zig").GraphExpandRequest) Outcome(@import("../api/graph.zig").GraphExpandResponse),
    queryExecuteStorageKernelGraphHydrate: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, req: @import("../api/graph.zig").GraphHydrateRequest) Outcome(@import("../api/graph.zig").GraphHydrateResponse),
    queryExecuteStorageKernelGraphEdges: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, req: @import("../api/graph.zig").GraphEdgesRequest) Outcome(@import("../api/graph.zig").GraphEdgesResponse),
    queryCurrentIdentityReadGenerationForDb: *const fn (requested: ?u64, db: *@import("db/mod.zig").DB) Outcome(u64),
    queryAlgebraicIndexFreshEnoughForName: *const fn (alloc: std.mem.Allocator, index_name_opt: ?[]const u8, db: *@import("db/mod.zig").DB) Outcome(bool),
    queryCollectTextStatsFromDbForRequest: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, request: @import("../api/query_execution_contract.zig").ParsedTextStatsRequest) Outcome([]const @import("../search/distributed_stats.zig").TextFieldStats),
    queryCollectBackgroundTextStatsFromDbForRequest: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, request: @import("../api/query_execution_contract.zig").ParsedTextStatsRequest) Outcome([]const @import("db/mod.zig").aggregations.DistributedBackgroundTextStats),
    queryCollectAlgebraicPartialsFromDbForRequest: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, request: @import("../api/query_execution_contract.zig").ParsedAlgebraicPartialsRequest) Outcome([]@import("db/mod.zig").algebraic.distributed.Partial),
    queryAlgebraicTensorProgramOutputExpressionsForIndexAlloc: *const fn (alloc: std.mem.Allocator, index: ?*const @import("db/mod.zig").algebraic.index.Index, access_paths: []@import("../api/query_execution_contract.zig").OwnedAlgebraicTensorAccessPath, program: *const @import("../api/query_execution_contract.zig").OwnedAlgebraicTensorProgram) Outcome([]@import("../api/query_execution_contract.zig").algebraic_ir.TensorExpr),
    queryAlgebraicTensorProgramOutputExpressionForStep: *const fn (alloc: std.mem.Allocator, index: ?*const @import("db/mod.zig").algebraic.index.Index, path_values: []const @import("../api/query_execution_contract.zig").algebraic_ir.PhysicalAccessPath, expr: @import("../api/query_execution_contract.zig").algebraic_ir.TensorExpr) Outcome(@import("../api/query_execution_contract.zig").algebraic_ir.TensorExpr),
    queryFindAlgebraicMaterialization: *const fn (index: *const @import("db/mod.zig").algebraic.index.Index, name: []const u8) Outcome(?@import("db/mod.zig").algebraic.index.MaterializationConfig),
    queryExecuteStorageKernelTextStats: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, table_name: []const u8, body: []const u8) Outcome([]u8),
    queryExecuteStorageKernelAlgebraicPartials: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, body: []const u8) Outcome([]u8),
    queryExecuteStorageKernelPreflight: *const fn (alloc: std.mem.Allocator, db: *@import("db/mod.zig").DB, table_name: []const u8, request_json: []const u8) Outcome([]u8),
    computeSearchAggregations: *const fn (Allocator, []const @import("db/aggregations.zig").SearchAggregationRequest, types.SearchResult, @import("db/aggregations.zig").Context) Outcome([]@import("db/aggregations.zig").SearchAggregationResult),
    batchReplicatedApply: *const fn (self: *DB, req: types.BatchRequest) Outcome(void),
    applyReplicatedRowPolicyPublication: *const fn (self: *DB, bundle_bytes: []const u8, request: @import("../system_catalog/policies.zig").InstallRequest, identity: db.OrderedApplyReceipt) Outcome(?@import("db/row_policy_bundle.zig").Receipt),
    recoverReplicatedRestoreFinish: *const fn (self: *DB, finish: @FieldType(@import("db/restore_staging_contract.zig").Control, "finish")) Outcome(void),
    submitArtifactReprocess: *const fn (self: *DB, alloc: Allocator, doc_key: []const u8, artifact_name: []const u8, deferred: ?*DB.DeferredReplays) Outcome(types.DocumentArtifactReprocessAcceptance),
    reprocessArtifactPage: *const fn (self: *DB, alloc: Allocator, requested_name: []const u8, req: types.DocumentArtifactTableReprocessRequest, deferred: ?*DB.DeferredReplays) Outcome(types.DocumentArtifactTableReprocessResult),
    observeModelReplay: *const fn (self: *DB, probe: @import("db/artifact_publication.zig").ReplayProbe) Outcome(u64),
    submitExtractionReplay: *const fn (self: *DB, alloc: Allocator, replay: *const types.DocumentArtifactReplayRequest) Outcome(?[32]u8),
    observeExtractionReplay: *const fn (self: *DB, alloc: Allocator, document: []const u8, requested: []const u8, digest: [32]u8) Outcome(?u64),
    reprocessDocumentArtifact: *const fn (self: *DB, alloc: std.mem.Allocator, doc_key: []const u8, artifact_name: []const u8) Outcome(bool),
    indexRepairIntentSummary: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(DB.IndexRepairIntentSummary),
    repairArtifactIssuesWithRequest: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.ArtifactRepairRunRequest) Outcome(types.ArtifactRepairResult),
    beginTransactionWithId: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64) Outcome(@import("transactions.zig").TxnId),
    beginReplicatedTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64, created_at_ns: u64, participants: []const []const u8, coordinator: bool, retain_terminal: bool, identity: db.OrderedApplyReceipt) Outcome(@import("transactions.zig").TxnId),
    commitTransaction: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64) Outcome(void),
    resolveTransactionIntents: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, status: @import("transactions.zig").TxnStatus, commit_version: u64) Outcome(void),
    applyRelationalTopologyControl: *const fn (self: *DB, command: @import("db/relational/integrity/topology.zig").Command, ordered_receipt: ?db.OrderedApplyReceipt) Outcome(void),
    runUntilIdleWithoutWaitingForEnrichmentRetries: *const fn (self: *DB) Outcome(void),
    runVectorBlockMaintenanceForIdle: *const fn (self: *DB) Outcome(usize),
    prepareRestoreStagingIndexesStep: *const fn (self: *DB, alloc: std.mem.Allocator, scope: [32]u8) Outcome(bool),
    beginRestoreStaging: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Scope) Outcome(void),
    finishRestoreStaging: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Digest, phase: @import("db/restore_staging.zig").Phase) Outcome(@import("db/restore_staging.zig").Digest),
    importPortableRestoreFileIntoUnpublishedEmpty: *const fn (self: *DB, alloc: std.mem.Allocator, io: native.IoBorrow, file: std.Io.File, file_size: u64, options: PortableRestoreImportOptions) Outcome(void),
    importEncryptedPortableFileIntoUnpublishedEmptyWithCancellation: *const fn (*DB, Allocator, native.IoBorrow, std.Io.File, []const u8, u64, u64, @import("db/doc_identity.zig").Namespace, ?[32]u8, types.CancellationToken) Outcome(void),
    importPortableFileIntoUnpublishedEmpty: *const fn (self: *DB, alloc: std.mem.Allocator, io: native.IoBorrow, file: std.Io.File, file_size: u64, target_identity: @import("db/doc_identity.zig").Namespace, cancellation: types.CancellationToken) Outcome(void),
    importCohortPortableFileIntoUnpublishedEmpty: *const fn (self: *DB, alloc: std.mem.Allocator, io: native.IoBorrow, file: std.Io.File, file_size: u64, proof: @import("portable_backup.zig").CohortProof, cancellation: types.CancellationToken) Outcome(void),
    openRelationalReadSession: *const fn (self: *DB, alloc: std.mem.Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions) Outcome(session_contract.Handle),
    search: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest) Outcome(types.SearchResult),
    tryStatementAggregation: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest) Outcome(?db.SearchWithCapturedRequestResult),
    searchWithCapturedRequest: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest) Outcome(db.SearchWithCapturedRequestResult),
    preflightSearchRequest: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest, max_work: u32) Outcome(@import("db/query/search_exec.zig").RuntimePreflightSummary),
    sourceVectorStats: *const fn (*DB) Outcome(?@import("vector_payload_store.zig").Stats),
    relationalTopologyStatus: *const fn (*DB) Outcome(DB.RelationalTopologyStatus),
    failGraphMetricPlannedBuild: *const fn (*DB, Allocator, []const u8, []const u8, []const u8) Outcome(types.GraphMetricStatus),
    runDenseArtifactRebuildMaintenanceWithProgress: *const fn (*DB, Allocator, ?*anyopaque, ?db.ReplayProgressHook, @import("named_callback.zig").Dispatch) Outcome(bool),

    authorizeOfflineVectorMigrationCandidate: *const fn (self: *DB, stage: *const @import("db/generation_lifecycle.zig").StagedGeneration) Outcome(void),
    setQueryVisibilityHook: *const fn (self: *DB, hook: ?db.QueryVisibilityHook) Outcome(void),
    setCoordinatedTtl: *const fn (self: *DB, port: ?db.coordinated_ttl.Port) Outcome(void),
    beginTeardown: *const fn (self: *DB) Outcome(void),
    recoverLocalTransactionRecords: *const fn (self: *DB, cutoff_ns: u64, now_ns: u64) Outcome(@import("transactions.zig").RecoveryStats),
    abortPrimaryStoreAutoBulkIngestSession: *const fn (self: *DB) Outcome(void),
    abortBulkIngestSession: *const fn (self: *DB) Outcome(void),
    lsmMaintenanceScore: *const fn (self: *DB) Outcome(u64),
    lsmMaintenanceDebtHint: *const fn (self: *DB) Outcome(u64),
    primaryLsmMaintenanceDebtHint: *const fn (self: *DB) Outcome(u64),
    nextLsmMaintenanceWakeDelayNsBestEffort: *const fn (self: *DB) Outcome(?u64),
    nextPrimaryLsmMaintenanceWakeDelayNsBestEffort: *const fn (self: *DB) Outcome(?u64),
    snapshotAsyncIndexingStats: *const fn (self: *DB) Outcome(types.AsyncIndexingStats),
    snapshotLsmMaintenanceStats: *const fn (self: *DB) Outcome(@import("lsm_backend/mod.zig").Backend.MaintenanceStats),
    snapshotLsmOwnerStatsAlloc: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]DB.LsmOwnerStats),
    trySnapshotLsmOwnerStatsAlloc: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(?[]DB.LsmOwnerStats),
    trySnapshotLsmStatus: *const fn (self: *DB) Outcome(?@import("lsm_backend/mod.zig").Backend.Status),
    trySnapshotLsmMaintenanceStats: *const fn (self: *DB) Outcome(?@import("lsm_backend/mod.zig").Backend.MaintenanceStats),
    snapshotLsmWriteStats: *const fn (self: *DB) Outcome(@import("lsm_backend/mod.zig").Backend.WriteStats),
    trySnapshotLsmWriteStats: *const fn (self: *DB) Outcome(?@import("lsm_backend/mod.zig").Backend.WriteStats),
    trySnapshotTextMemoryAttributionStats: *const fn (self: *DB) Outcome(?@import("db/catalog/index_manager.zig").TextMemoryAttributionStats),
    trySnapshotTextMergeStats: *const fn (self: *DB) Outcome(?types.TextMergeStats),
    hasActiveDenseBulkWork: *const fn (self: *const DB) Outcome(bool),
    orderedApplyReceipt: *const fn (self: *DB) Outcome(?db.OrderedApplyReceipt),
    clearOrderedApplyReceipt: *const fn (self: *DB) Outcome(void),
    setResolutionCandidateSource: *const fn (self: *DB, src: ?@import("db/resolution_runtime.zig").CandidateSource) Outcome(void),
    setEntitySink: *const fn (self: *DB, sink: ?@import("db/promotion_runtime.zig").EntitySink) Outcome(void),
    setPromotionOwner: *const fn (self: *DB, owner: ?@import("db/promotion_runtime.zig").PromotionOwner) Outcome(void),
    installContextHost: *const fn (self: *DB, config: DB.ContextHostConfig) Outcome(void),
    runContextMaintenance: *const fn (self: *DB) Outcome(bool),
    advanceGeneratedArtifactCleanupPage: *const fn (self: *DB, index_name: ?[]const u8) Outcome(DB.GeneratedArtifactCleanupAdvanceResult),
    loadIndexRepairState: *const fn (self: *const DB, alloc: std.mem.Allocator) Outcome(@import("db/derived/index_repair_state.zig").State),
    getRange: *const fn (self: *DB) Outcome(types.ByteRange),
    getSplitBootstrapMarker: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(?@import("db/range_state.zig").SplitBootstrapMarker),
    setSplitBootstrapMarker: *const fn (self: *DB, marker: @import("db/range_state.zig").SplitBootstrapMarker) Outcome(void),
    inspectUnpublishedNativeImage: *const fn (alloc: std.mem.Allocator, path: []const u8, runtime: *@import("background_runtime.zig").BackendRuntime, expected: ?@import("../common/relation_persistence.zig").Descriptor, resources: @import("db/config.zig").CoreOpenOptions) Outcome(@import("../common/relation_persistence.zig").UnpublishedImageInspection),
    replaceUnpublishedNativeEmptyImage: *const fn (alloc: Allocator, path: []const u8, options: OpenOptions, bootstrap: @import("db/restore_staging_contract.zig").OwnerBootstrap, attempt_number: u64, attempt_digest: [32]u8, previous_root: u128) Outcome(@import("../common/relation_persistence.zig").NativeBinding),
    readRestoreStateForPath: *const fn (alloc: std.mem.Allocator, path: []const u8) Outcome(?db.RestoreState),
    readRestoreStateForPathWithIo: *const fn (alloc: std.mem.Allocator, io: native.IoBorrow, path: []const u8) Outcome(?db.RestoreState),
    restoreRuntimeRepairNeededForPath: *const fn (alloc: std.mem.Allocator, path: []const u8) Outcome(bool),
    restoreRuntimeRepairNeededForPathWithIo: *const fn (alloc: std.mem.Allocator, io: native.IoBorrow, path: []const u8) Outcome(bool),
    beginTransaction: *const fn (self: *DB, timestamp_ns: u64) Outcome(@import("transactions.zig").TxnId),
    beginTransactionWithParticipants: *const fn (self: *DB, timestamp_ns: u64, participants: []const []const u8) Outcome(@import("transactions.zig").TxnId),
    beginExternalTransaction: *const fn (self: *DB, request: types.ExternalTransactionBegin) Outcome(@import("transactions.zig").TxnId),
    resolveExternalTransaction: *const fn (self: *DB, request: types.ExternalTransactionResolution) Outcome(void),
    writeReplicatedTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: types.TxnId, req: types.TransactionIntentRequest, identity: db.OrderedApplyReceipt) Outcome(void),
    getTransactionStatus: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId) Outcome(@import("transactions.zig").TxnStatus),
    transactionDefersCoordinatorAcknowledgement: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId) Outcome(bool),
    transactionRetainsCoordinatorAcknowledgement: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId) Outcome(bool),
    hasTopologySensitiveTransactions: *const fn (self: *DB) Outcome(bool),
    onlineSourceStatus: *const fn (self: *DB, scope: @import("db/online_source_contract.zig").Scope) Outcome(@import("db/online_source.zig").Progress),
    prepareOnlineSourcePublication: *const fn (self: *DB, scope: @import("db/online_source_contract.zig").Scope, cancellation: types.CancellationToken) Outcome(@import("source_snapshot.zig").Certificate),
    cleanupTransactionMetadataIfEligible: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, cutoff_timestamp: u64, retained_cutoff_timestamp: u64) Outcome(bool),
    getUnresolvedTransactionParticipants: *const fn (self: *DB, alloc: std.mem.Allocator, txn_id: @import("transactions.zig").TxnId) Outcome([][]u8),
    admitManagedFullTextIndex: *const fn (self: *DB, cfg: types.IndexConfig) Outcome(?u128),
    listIndexes: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]types.IndexConfig),
    listEnrichments: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]types.EnrichmentConfig),
    listResolvers: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]@import("db/catalog/index_manager.zig").ResolverConfig),
    curateResolverJsonAlloc: *const fn (self: *DB, alloc: std.mem.Allocator, name: []const u8, request_json: []const u8) Outcome([]u8),
    resolverCurationJsonAlloc: *const fn (self: *DB, alloc: std.mem.Allocator, name: []const u8) Outcome([]u8),
    resolverReviewsJsonAlloc: *const fn (self: *DB, alloc: std.mem.Allocator, request_json: []const u8) Outcome([]u8),
    listResolverIdentities: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]@import("db/catalog/resolver_catalog.zig").ResolverConfig),
    listResolverStaticDescriptors: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]@import("db/catalog/resolver_catalog.zig").ResolverConfig),
    consumeResolverMetadataDrop: *const fn (self: *DB, alloc: std.mem.Allocator, identity: @import("db/resolver_curation.zig").MetadataIdentity) Outcome(void),
    resolverReplayObservation: *const fn (self: *DB, alloc: Allocator) Outcome(types.ResolverReplayObservation),
    pendingWorkStats: *const fn (self: *DB) Outcome(@import("db/core.zig").PendingWorkStats),
    runArtifactRepairMetadataMaintenanceUntilIdle: *const fn (self: *DB) Outcome(void),
    publishVectorBlockBasesOnline: *const fn (self: *DB, options: @import("db/catalog/index_manager.zig").IndexManager.OnlineVectorBlockPublicationOptions) Outcome(usize),
    nativeVectorProjectionMaintenanceNeeded: *const fn (self: *DB) Outcome(bool),
    reprocessGeneratedEnrichmentFromStoredDocsWithProgress: *const fn (self: *DB, alloc: std.mem.Allocator, artifact_name: ?[]const u8) Outcome(DB.GeneratedEnrichmentReplayAppendResult),
    overlayRuntimeStatusBestEffort: *const fn (self: *DB, stats_alloc: std.mem.Allocator, runtime_stats: *types.DBStats) Outcome(bool),
    restoreGenerationAdmissionReceipt: *const fn (self: *DB) Outcome(?@import("db/restore_staging_contract.zig").GenerationAdmissionReceipt),
    reserveRestoreStaging: *const fn (self: *DB, alloc: std.mem.Allocator, plan_id: [16]u8, plan_digest: [32]u8, namespace: @import("db/doc_identity.zig").Namespace) Outcome(void),
    validateRestoreStagingScope: *const fn (self: *DB, alloc: std.mem.Allocator, scope: [32]u8) Outcome(void),
    readInitialChildPublicationRecord: *const fn (self: *DB) Outcome(?@import("db/relational/integrity/initial_child_publication.zig").Record),
    prepareRestoreStagingPage: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Scope, source: *DB, max_rows: usize, cancellation: types.CancellationToken) Outcome(@import("db/restore_staging.zig").PreparedPage),
    prepareRewriteStagingPage: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Scope, source: *DB, max_rows: usize, cancellation: types.CancellationToken, program: *const @import("db/relational/schema_change/rewrite_staging.zig").ProgramSet) Outcome(@import("db/restore_staging.zig").PreparedPage),
    resolveNativeRestoreOpenPlan: *const fn (target_path: []const u8, requested_options: db.OpenOptions) Outcome(db.NativeRestoreOpenPlan),
    vectorMigrationCommand: *const fn (self: *DB, alloc: std.mem.Allocator, command: db.vector_migration.contract.Command) Outcome([]u8),
    vectorMigrationStatus: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(?[]u8),
    admitTransactionRecovery: *const fn (self: *DB) Outcome(?db.MutationBarrier.SharedLease),
    runPrimaryLsmMaintenanceStep: *const fn (self: *DB) Outcome(bool),
    runPrimaryLsmMaintenanceStepBestEffort: *const fn (self: *DB) Outcome(bool),
    runDueLsmObsoleteReclaimUntilIdle: *const fn (self: *DB, max_steps: usize) Outcome(usize),
    applyOrderedCommittedMutation: *const fn (self: *DB, request: types.BatchRequest, identity: db.OrderedApplyReceipt, bypass_write_gate: bool) Outcome(void),
    applyOrderedTimestampedMutation: *const fn (*DB, types.BatchRequest, db.OrderedApplyReceipt, i64, bool) Outcome(void),
    applyOrderedCommittedMutationWithProducer: *const fn (*DB, types.BatchRequest, @import("source_producer_policy.zig").Producer, db.OrderedApplyReceipt, bool) Outcome(void),
    resolveOrderedClosedLegacyTerminal: *const fn (*DB, @import("transaction_completion.zig").RoutedOwner, @import("transactions.zig").LegacyTerminalResolution, db.OrderedApplyReceipt) Outcome(@import("source_legacy_terminal_ordered.zig").Outcome),
    applyOrderedSourceProducerClosure: *const fn (*DB, @import("transaction_completion.zig").RoutedOwner, db.OrderedApplyReceipt, bool, ?[16]u8) Outcome(@import("source_producer_policy.zig").Closure),
    recoverOrderedSourceAdmission: *const fn (self: *DB, request: types.BatchRequest, identity: db.OrderedApplyReceipt, bypass_write_gate: bool) Outcome(void),
    batchNativeFkGenerationApply: *const fn (self: *DB, req: types.BatchRequest) Outcome(void),
    pinTransferablePrimarySnapshot: *const fn (self: *DB) Outcome(DB.TransferablePrimarySnapshot),
    verifyTransferablePrimarySnapshot: *const fn (self: *DB, namespace: [24]u8, receipt: ?db.OrderedApplyReceipt) Outcome(void),
    verifyTransferablePrimarySnapshotWithOrigin: *const fn (self: *DB, namespace: [24]u8, receipt: ?db.OrderedApplyReceipt, origin: @import("db/native_backup.zig").Origin) Outcome(void),
    prepareSchemaOwnerProposalBytes: *const fn (self: *DB, output: Allocator, descriptor: @import("db/relational/schema_change/schema_owner_contract.zig").CommandDescriptor, budget: @import("read_session_types").types.values.Budget, context: @import("../api/operation.zig").RequestContext) Outcome(?[]u8),
    executeNativeSchemaOwnerControl: *const fn (self: *DB, command: @import("db/relational/schema_change/schema_owner_contract.zig").Command, budget: @import("read_session_types").types.values.Budget, context: @import("../api/operation.zig").RequestContext) Outcome(@import("db/relational/schema_change/schema_owner_contract.zig").NativeOutcome),
    retainRaftSchemaOwnerPreparation: *const fn (self: *DB, command_bytes: []const u8, owner_group: u64, entry: db.OrderedApplyReceipt, context: @import("../api/operation.zig").RequestContext) Outcome(@import("read_session_types").types.contract.Handle),
    sqlMaintenanceJson: *const fn (self: *DB, alloc: Allocator, bytes: []const u8) Outcome([]u8),
    applyReplicatedSchemaOwnerControl: *const fn (self: *DB, record: @import("db/replication_record.zig").RecordView) Outcome(void),
    applyRaftSchemaOwnerCommand: *const fn (self: *DB, command: @import("db/relational/schema_change/schema_owner_contract.zig").Command, owner_group: u64, entry: db.OrderedApplyReceipt, context: @import("../api/operation.zig").RequestContext) Outcome(void),
    stepSchemaOwnerRowAudit: *const fn (self: *DB, owner_group: u64, binding: @import("db/relational/schema_change/schema_owner_contract.zig").Binding, inputs: []const u8, budget: @import("read_session_types").types.values.Budget, signing_root_dir: []const u8, signing_root_incarnation: u128, context: @import("../api/operation.zig").RequestContext) Outcome(@import("db/relational/schema_change/schema_audit_checkpoint.zig").Result),
    orderedMutationAlreadyApplied: *const fn (self: *DB, identity: db.OrderedApplyReceipt) Outcome(bool),
    loadRowPolicyReceipt: *const fn (self: *DB, generation: u64, phase: @import("../system_catalog/policies.zig").Publication.Phase) Outcome(@import("db/row_policy_bundle.zig").Receipt),
    listArtifactRepairIssues: *const fn (self: *DB, alloc: std.mem.Allocator, artifact_kind: ?types.ArtifactRepairKind, index_name: ?[]const u8, limit: usize) Outcome([]types.ArtifactRepairIssue),
    hasPendingIndexRepairIntents: *const fn (self: *const DB, alloc: std.mem.Allocator) Outcome(bool),
    completedManagedDenseGenerationIsServiceable: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8) Outcome(bool),
    markDenseReplayArtifactRepairRequired: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8) Outcome(bool),
    materializeManagedIndexAdmission: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8) Outcome(?u128),
    repairArtifactIssuesWithRequestOptions: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.ArtifactRepairRunRequest, options: types.ArtifactRepairRunOptions) Outcome(types.ArtifactRepairResult),
    repairArtifactIssues: *const fn (self: *DB, alloc: std.mem.Allocator, artifact_kind: ?types.ArtifactRepairKind, limit: usize) Outcome(types.ArtifactRepairResult),
    getTimestamp: *const fn (self: *DB, alloc: std.mem.Allocator, key: []const u8) Outcome(u64),
    findMedianKey: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]u8),
    clearSplitDeltaFinalSeq: *const fn (self: *DB) Outcome(void),
    appendStagedSnapshotDocuments: *const fn (self: *DB, staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, byte_range: types.ByteRange, writes: []const types.BatchWrite) Outcome(void),
    finishStagedSnapshotRange: *const fn (self: *DB, staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, byte_range: types.ByteRange) Outcome(void),
    replaceSplitBootstrap: *const fn (self: *DB, alloc: std.mem.Allocator, byte_range: types.ByteRange, writes: []const types.BatchWrite, base_delta_sequence: u64, marker: @import("db/range_state.zig").SplitBootstrapMarker) Outcome(bool),
    completeSplitBootstrap: *const fn (self: *DB, alloc: std.mem.Allocator, byte_range: types.ByteRange, base_delta_sequence: u64, marker: @import("db/range_state.zig").SplitBootstrapMarker) Outcome(bool),
    split: *const fn (self: *DB, curr_range: types.ByteRange, split_key: []const u8, dest_dir1: []const u8, dest_dir2: []const u8, prepare_only: bool) Outcome(void),
    splitWithOptions: *const fn (self: *DB, curr_range: types.ByteRange, split_key: []const u8, dest_dir1: []const u8, dest_dir2: []const u8, options: DB.SplitOptions) Outcome(void),
    drainSnapshotMaintenance: *const fn (self: *DB, deadline_ns: u64) Outcome(void),
    sealBackupCohort: *const fn (self: *DB, id: []const u8, expected: @import("db/relational/integrity/topology.zig").Fence, cancellation: types.CancellationToken) Outcome(@import("db/native_backup_seal_contract.zig").Handle),
    exportBackupCohort: *const fn (self: *DB, handle: @import("db/native_backup_seal_contract.zig").Handle, id: []const u8, cancellation: types.CancellationToken) Outcome(u64),
    exportBackupCohortPortable: *const fn (self: *DB, handle: @import("db/native_backup_seal_contract.zig").Handle, writer: WriterBorrow, options: PortableExportOptions, cancellation: types.CancellationToken) Outcome(void),
    checkTimelineMergeVectors: *const fn (*DB, Allocator, u64, []const @import("db/merge_contract.zig").TimelineDocument) Outcome(void),
    timelineMergeDigest: *const fn (*DB, Allocator, u64, types.ByteRange, ?u64, @import("db/merge_contract.zig").VectorPublication, u64) Outcome([32]u8),
    timelineMergeDocumentsPage: *const fn (*DB, Allocator, u64, types.ByteRange, ?[]const u8) Outcome(@import("db/merge_contract.zig").TimelinePage),
    timelineMergeCohort: *const fn (*DB, Allocator, u64, types.ByteRange, @import("db/merge_contract.zig").TimelineMergeQuery) Outcome(@import("db/merge_contract.zig").TimelineCohort),
    timelineMergeProgress: *const fn (*DB, Allocator, u64) Outcome(?@import("db/merge_contract.zig").TimelineCopy),
    mergeDocumentsPage: *const fn (self: *DB, alloc: std.mem.Allocator, byte_range: types.ByteRange, after_key: ?[]const u8) Outcome([]types.BatchWrite),
    mergeCleanupKeysPage: *const fn (self: *DB, alloc: std.mem.Allocator, byte_range: types.ByteRange, after_key: ?[]const u8) Outcome([]types.BatchWrite),
    repairVerifiedPrimarySnapshot: *const fn (alloc: std.mem.Allocator, staged: *const @import("db/generation_lifecycle.zig").StagedGeneration, namespace: [24]u8, receipt: ?db.OrderedApplyReceipt, root_generation: u64) Outcome(void),
    repairVerifiedPrimarySnapshotWithKeys: *const fn (alloc: std.mem.Allocator, staged: *const @import("db/generation_lifecycle.zig").StagedGeneration, namespace: [24]u8, receipt: ?db.OrderedApplyReceipt, root_generation: u64, keys: ?@import("db/native_raft_snapshot_contract.zig").ManagedCutKeys, replicated_leann: bool, origin: ?@import("db/native_backup.zig").Origin, statement: ?@import("statement_range.zig").NativeMount) Outcome(void),
    restoreSnapshotToStagedGeneration: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions) Outcome(void),
    restoreIdentityPreservingSnapshotToStagedGeneration: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, expected_namespace: @import("db/doc_identity.zig").Namespace) Outcome(void),
    openVerifiedRestoreSourceWithCancellation: *const fn (staged_generation: *const @import("db/generation_lifecycle.zig").StagedGeneration, alloc: std.mem.Allocator, snapshot_root: []const u8, path: []const u8, opts: db.OpenOptions, expected_namespace: @import("db/doc_identity.zig").Namespace, cancellation: types.CancellationToken) Outcome(DB),
    recoverIncompleteRestoreImportIfNeededWithIo: *const fn (alloc: std.mem.Allocator, io: native.IoBorrow, path: []const u8, opts: db.OpenOptions) Outcome(bool),
    markRestorePrimaryRestoredForPathWithArtifact: *const fn (alloc: std.mem.Allocator, path: []const u8, backup_id: []const u8, location: []const u8, artifact_sha256: []const u8, snapshot_path: []const u8, group_id: u64) Outcome(void),
    markRestorePrimaryRestoredForPathWithIdentityWithIo: *const fn (alloc: std.mem.Allocator, io: native.IoBorrow, path: []const u8, identity: db.RestoreIdentity) Outcome(void),
    restoreRuntimeRepairNeeded: *const fn (self: *DB) Outcome(bool),
    prepareRestoreDurabilityRetryIfNeeded: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(bool),
    repairRestoreRuntimeStateStepIfNeeded: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(bool),
    repairRestoreRuntimeStateStepIfNeededWithIoAndRepairOptions: *const fn (self: *DB, alloc: std.mem.Allocator, io: native.IoBorrow, repair_options: types.ArtifactRepairRunOptions) Outcome(bool),
    installPublishedChildSchema: *const fn (self: *DB, alloc: std.mem.Allocator, schema_json: []const u8, publication: DB.PublishedChildSchema) Outcome(void),
    beginTransactionWithIdAndParticipantsCreatedAtAndRole: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64, created_at_ns: u64, participants: []const []const u8, coordinator: bool) Outcome(@import("transactions.zig").TxnId),
    beginTransactionScoped: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64, created_at_ns: u64, participants: []const []const u8, coordinator: bool, retain_terminal: bool, scope: ?[32]u8) Outcome(@import("transactions.zig").TxnId),
    beginProducerTransactionScoped: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64, created_at_ns: u64, participants: []const []const u8, coordinator: bool, retain_terminal: bool, scope: ?[32]u8, producer: @import("source_producer_policy.zig").Producer) Outcome(@import("transactions.zig").TxnId),
    beginReplicatedSourceCompletionTransaction: *const fn (self: *DB, encoded_plan: []const u8, owner: @import("transaction_completion.zig").RoutedOwner, timestamp_ns: u64, created_at_ns: u64, identity: db.OrderedApplyReceipt, purpose: [32]u8) Outcome(@import("transactions.zig").TxnId),
    beginReplicatedScopedSourceCompletionTransaction: *const fn (self: *DB, encoded_plan: []const u8, owner: @import("transaction_completion.zig").RoutedOwner, timestamp_ns: u64, created_at_ns: u64, identity: db.OrderedApplyReceipt, purpose: [32]u8, scope: @import("source_scope.zig").Reference) Outcome(@import("transactions.zig").TxnId),
    resolveReplicatedSourceCompletionTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, status: @import("transactions.zig").TxnStatus, commit_version: u64, identity: db.OrderedApplyReceipt, resolved_participant: ?[]const u8, owner: @import("transaction_completion.zig").RoutedOwner, purpose: [32]u8) Outcome(void),
    resolveReplicatedScopedSourceCompletionTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, status: @import("transactions.zig").TxnStatus, commit_version: u64, identity: db.OrderedApplyReceipt, resolved_participant: ?[]const u8, owner: @import("transaction_completion.zig").RoutedOwner, purpose: [32]u8, scope: @import("source_scope.zig").Reference) Outcome(void),
    beginReplicatedCompletionTransaction: *const fn (self: *DB, encoded_plan: []const u8, owner: ?@import("transaction_completion.zig").RoutedOwner, timestamp_ns: u64, created_at_ns: u64, retain_terminal: bool, identity: db.OrderedApplyReceipt) Outcome(@import("transactions.zig").TxnId),
    beginReplicatedOrdinaryCompletionTransaction: *const fn (self: *DB, encoded_plan: []const u8, owner: @import("transaction_completion.zig").RoutedOwner, timestamp_ns: u64, created_at_ns: u64, retain_terminal: bool, identity: db.OrderedApplyReceipt) Outcome(@import("transactions.zig").TxnId),

    beginReplicatedLegacyCompletionTransaction: *const fn (self: *DB, encoded_plan: []const u8, owner: @import("transaction_completion.zig").RoutedOwner, timestamp_ns: u64, created_at_ns: u64, retain_terminal: bool, identity: db.OrderedApplyReceipt) Outcome(@import("transactions.zig").TxnId),
    beginReplicatedTransactionScoped: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64, created_at_ns: u64, participants: []const []const u8, coordinator: bool, retain_terminal: bool, identity: db.OrderedApplyReceipt, scope: ?[32]u8) Outcome(@import("transactions.zig").TxnId),
    beginReplicatedProducerTransactionScoped: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, timestamp_ns: u64, created_at_ns: u64, participants: []const []const u8, coordinator: bool, retain_terminal: bool, identity: db.OrderedApplyReceipt, scope: ?[32]u8, producer: @import("source_producer_policy.zig").Producer, worker: bool) Outcome(@import("transactions.zig").TxnId),
    writeIntents: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, intents: []const @import("transactions.zig").WriteIntent, predicates: []const @import("transactions.zig").VersionPredicate) Outcome(void),
    writeTransaction: *const fn (self: *DB, txn_id: types.TxnId, req: types.TransactionIntentRequest) Outcome(void),
    resolveSourceTransaction: *const fn (self: *DB, command: @import("source_admission.zig").Command, status: @import("transactions.zig").TxnStatus, sync_level: types.SyncLevel, cancellation: types.CancellationToken) Outcome(void),
    retireSourceAttempt: *const fn (self: *DB, command: @import("source_admission.zig").Command) Outcome([@import("source_admission.zig").fence_size]u8),
    beginSourceTransaction: *const fn (self: *DB, command: @import("source_admission.zig").Command, created_at_ns: u64, participants: []const []const u8) Outcome(types.TxnId),
    nativeSourceAdmissionNamespace: *const fn (self: *DB) Outcome([24]u8),
    sourceAdmissionStatus: *const fn (self: *DB, command: @import("source_admission.zig").Command) Outcome(@import("source_admission.zig").Status),
    resolveTransactionIntentsWithSyncLevelAndCancellation: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, status: @import("transactions.zig").TxnStatus, commit_version: u64, sync_level: types.SyncLevel, visibility_cancellation: types.CancellationToken) Outcome(void),
    resolveReplicatedCompletionTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, status: @import("transactions.zig").TxnStatus, commit_version: u64, identity: db.OrderedApplyReceipt, resolved_participant: ?[]const u8, completion_owner: @import("transaction_completion.zig").RoutedOwner) Outcome(void),
    resolveReplicatedTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, status: @import("transactions.zig").TxnStatus, commit_version: u64, sync_level: types.SyncLevel, visibility_cancellation: types.CancellationToken, identity: db.OrderedApplyReceipt, resolved_participant: ?[]const u8) Outcome(void),
    relationalTopologyIdentity: *const fn (self: *DB) Outcome(DB.RelationalTopologyIdentity),
    relationalHandoffManifest: *const fn (self: *DB, alloc: std.mem.Allocator, source: @import("db/relational/integrity/topology.zig").Fence, destination: @import("db/relational/integrity/topology.zig").Fence, lower: []const u8, upper: []const u8, primary_sequence: u64) Outcome(@import("db/relational/integrity/handoff.zig").Manifest),
    relationalHandoffPage: *const fn (self: *DB, alloc: std.mem.Allocator, manifest: @import("db/relational/integrity/handoff.zig").Manifest, progress: @import("db/relational/integrity/handoff.zig").Progress) Outcome(@import("db/relational/integrity/handoff.zig").Page),
    markTransactionParticipantResolved: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, participant: []const u8) Outcome(void),
    markTransactionParticipantsResolved: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, participants: []const []const u8) Outcome(void),
    relationPhysicalPin: *const fn (self: *const DB) Outcome(?@import("../common/relation_persistence.zig").PhysicalPin),
    externalTransactionStatus: *const fn (self: *DB, txn_id: types.TxnId, owner: @import("transactions.zig").ExternalDecisionOwner) Outcome(@import("transactions.zig").TxnStatus),
    externalTransactionRetentionSnapshot: *const fn (self: *DB, a: std.mem.Allocator, id: types.TxnId, owner: @import("transactions.zig").ExternalDecisionOwner, pin: @import("transactions.zig").NativePhysicalPin) Outcome(@import("transactions.zig").ExternalRetentionSnapshot),
    markExternalTransactionParticipantsResolved: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, participants: []const []const u8, owner: @import("transactions.zig").ExternalDecisionOwner) Outcome(void),
    markReplicatedTransactionParticipantResolvedAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, participant: []const u8, identity: db.OrderedApplyReceipt) Outcome(void),
    markReplicatedTransactionParticipantsResolvedAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, participants: []const []const u8, identity: db.OrderedApplyReceipt, completion: ?@import("../api/replication_source_apply.zig").AckCompletion) Outcome(void),
    cleanupReplicatedTransactionAtOrderedReceipt: *const fn (self: *DB, txn_id: @import("transactions.zig").TxnId, cutoff_timestamp: u64, retained_cutoff_timestamp: u64, identity: db.OrderedApplyReceipt) Outcome(bool),
    getEdges: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, key: []const u8, edge_type: []const u8, direction: @import("../graph/graph.zig").EdgeDirection) Outcome([]@import("../graph/graph.zig").Edge),
    addEnrichment: *const fn (self: *DB, cfg: types.EnrichmentConfig) Outcome(void),
    upsertEnrichments: *const fn (self: *DB, configs: []const types.EnrichmentConfig) Outcome(@import("db/catalog/index_manager.zig").IndexManager.EnrichmentEnsureSummary),
    listDerivedReplayDebt: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome([]db.DerivedReplayDebtStatus),
    waitForCurrentSyncLevelWithCancellation: *const fn (self: *DB, sync_level: types.SyncLevel, cancellation: types.CancellationToken) Outcome(void),
    refreshGraphMetric: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8) Outcome(types.GraphMetricStatus),
    rebuildGraphMetric: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8) Outcome(types.GraphMetricStatus),
    applyGraphMetricControl: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8, control: types.GraphMetricControl) Outcome(types.GraphMetricStatus),
    pauseGraphMetricMaintenance: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8) Outcome(types.GraphMetricStatus),
    resumeGraphMetricMaintenance: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8) Outcome(types.GraphMetricStatus),
    ensureGraphMetricPlannedBuild: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8, target_generation: u64) Outcome(types.GraphMetricStatus),
    runGraphMetricPlannedWorkerPageStepAt: *const fn (self: *DB, index_name: []const u8, metric_name: []const u8, worker_id: []const u8, now_ms: u64) Outcome(@import("../graph/graph.zig").GraphIndex.GraphMetricBuildWorkerStepResult),
    runGraphMetricPlannedCoordinatorStepAt: *const fn (self: *DB, index_name: []const u8, metric_name: []const u8, now_ms: u64) Outcome(@import("../graph/graph.zig").GraphIndex.GraphMetricBuildWorkerStepResult),
    runGraphMetricPlannedDrain: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8, target_generation: u64, options: @import("../graph/graph.zig").GraphIndex.GraphMetricPlannedDrainOptions) Outcome(types.GraphMetricStatus),
    refreshDensePostingPayloadPageBestEffort: *const fn (self: *DB) Outcome(DB.PostingRefreshProgress),
    publishCompletedDensePostingCheckpoints: *const fn (self: *DB) Outcome(DB.NativePublicationResult),
    publishVectorBlockBasesOnlineReported: *const fn (self: *DB, options: @import("db/catalog/index_manager.zig").IndexManager.OnlineVectorBlockPublicationOptions) Outcome(DB.NativePublicationResult),
    finalizeDenseProjectionLifecycleForIdle: *const fn (self: *DB) Outcome(bool),
    publishVectorBlockBasesAtStableTip: *const fn (self: *DB) Outcome(usize),
    hasPendingDenseArtifactRebuild: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(bool),
    denseArtifactRebuildMaintenanceNeeded: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(bool),
    stats: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(types.DBStats),
    runtimeStatusStatsConsistent: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(types.DBStats),
    runtimeStatusStatsConsistentIfAvailable: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(?types.DBStats),
    runtimeStatusObservationConsistentIfAvailable: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(?DB.RuntimeStatusObservation),
    reassignIdentityNamespaceForInternalTransition: *const fn (self: *DB, namespace: @import("db/doc_identity.zig").Namespace) Outcome(void),
    attachRestoreStagingReplicationMirror: *const fn (self: *DB, mirror: ?db.ReplicationAsyncEffectMirror) Outcome(void),
    reserveRestoreStagingScoped: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Scope) Outcome(void),
    installRestoreStagingReadSchema: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Scope, read_json: []const u8) Outcome(void),
    installRestoreStagingBootstrap: *const fn (self: *DB, alloc: std.mem.Allocator, descriptor: @import("db/restore_staging.zig").OwnerBootstrap) Outcome(void),
    readRestoreStagingBootstrap: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(?std.json.Parsed(@import("db/restore_staging.zig").OwnerBootstrap)),
    cancelColdInitialChildForRetirement: *const fn (self: *DB, expected: @import("db/relational/integrity/initial_child_publication.zig").Record, cancel_revision: u64) Outcome(void),
    importRestoreStagingPage: *const fn (self: *DB, alloc: std.mem.Allocator, scope: @import("db/restore_staging.zig").Scope, source: *DB, max_rows: usize, cancellation: types.CancellationToken) Outcome(@import("db/restore_staging.zig").Phase),
    importPortableIntoEmpty: *const fn (self: *DB, alloc: std.mem.Allocator, backup: []const u8, target_identity: @import("db/doc_identity.zig").Namespace) Outcome(void),
    currentIdentityReadGenerationForRequest: *const fn (self: *DB, requested: ?u64) Outcome(u64),
    generatedCoverageReplayNeeded: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(bool),
    generatedCoverageRecoveryOwnedByInitialBuild: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(bool),
    ensureGeneratedCoverageRecoveryIntents: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(usize),
    beginRawGraphReadLease: *const fn (self: *DB) Outcome(@import("raw_graph_read_lease.zig").Handle),
    beginQueryReadLease: *const fn (self: *DB) Outcome(DB.QueryReadLease.Protocol.Handle),
    searchRequestAtCurrentIdentityGeneration: *const fn (self: *DB, req: types.SearchRequest) Outcome(types.SearchRequest),
    graphHasIncomingEdgesForInternalReadBoundedAt: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, keys: []const []const u8, expected: @import("db/catalog/index_manager.zig").IndexManager.CoverageIdentity, identity_read_generation: ?u64, ttl_now_ns: u64, max_scanned_rows: usize, audience: ?types.RecordedContextAudience) Outcome(@import("../graph/graph.zig").GraphIndex.IncomingProbeResult),
    catchUpPendingDerivedReplayWithProgress: *const fn (*DB, *anyopaque, db.ReplayProgressHook, @import("named_callback.zig").Dispatch) Outcome(void),
    captureRelationalStatementSnapshot: *const fn (self: *DB) Outcome(session_contract.Statement),
    beginRelationalRows: *const fn (self: *DB, alloc: std.mem.Allocator, request: @import("read_reader_values.zig").Request) Outcome(session_contract.Handle),
    openDocumentReadSession: *const fn (self: *DB, alloc: std.mem.Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions) Outcome(session_contract.Handle),
    openRelationalReadSessionAtSnapshot: *const fn (self: *DB, alloc: std.mem.Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions, statement: ?session_contract.Handle) Outcome(session_contract.Handle),
    tryStatementReadFence: *const fn (self: *DB) Outcome(?@import("read_session_contract.zig").Handle),
    tryRankedStatementReadFence: *const fn (self: *DB) Outcome(?@import("read_session_contract.zig").Handle),
    tryEmbeddedBackupReadFence: *const fn (self: *DB) Outcome(?@import("read_session_contract.zig").Handle),
    captureRelationalStatementSnapshotWithIndexes: *const fn (self: *DB, indexes: types.StatementIndexes) Outcome(session_contract.Statement),
    relationalGraphSnapshotPage: *const fn (self: *DB, snapshot: session_contract.Handle, alloc: Allocator, request: @import("graph_read_snapshot.zig").Request) Outcome(@import("graph_read_snapshot.zig").Page),
    openDocumentReadSessionAtSnapshot: *const fn (self: *DB, alloc: Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions, statement: ?session_contract.Handle) Outcome(session_contract.Handle),
    statementFenceSequence: *const fn (self: *DB, fence: session_contract.Handle) Outcome(u64),
    captureRankedReadAtFence: *const fn (*DB, std.mem.Allocator, session_contract.Handle, @import("statement_read_fence.zig").RankedInput) Outcome(@import("statement_read_fence.zig").RankedRead),
    catchUpPendingDerivedReplay: *const fn (self: *DB) Outcome(void),
    derivedAsyncAppendDerivedBatchRecord: *const fn (self: *DB, derived_batch: @import("db/derived/derived_types.zig").DerivedBatch) Outcome(u64),
    runDerivedUntil: *const fn (self: *DB, sequence: u64) Outcome(void),
    resolvedFilterTextIndexNameAlloc: *const fn (self: *DB, alloc: Allocator, primary: ?[]const u8, singleton: ?[]const u8) Outcome(?[]u8),
    waitForCurrentIndexTargets: *const fn (self: *DB, index_names: []const []const u8, deadline_ns: u64) Outcome(u64),
    runDerivedUntilTargets: *const fn (self: *DB, sequence: u64, index_names: []const []const u8) Outcome(void),
    runRelationalIndexMaintenancePass: *const fn (self: *DB) Outcome(bool),
    runRelationalIndexMaintenanceUntilIdle: *const fn (self: *DB, cancellation: types.CancellationToken, deadline_ns: ?u64) Outcome(void),
    ensureRelationalIndexesReady: *const fn (self: *DB, names: []const []const u8, cancellation: types.CancellationToken, deadline_ns: ?u64) Outcome(void),
    runRelationalColumnMaintenancePass: *const fn (self: *DB) Outcome(usize),
    rebuildRelationalColumns: *const fn (self: *DB) Outcome(bool),
    replayGeneratedEnrichmentsFromStoredDocs: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(usize),
    advanceGraphReplacement: *const fn (self: *DB) Outcome(bool),
    replaceGraphIndex: *const fn (self: *DB, old: []const u8, cfg: types.IndexConfig) Outcome(u64),
    rebuildGraphIndexesForTargetCoverage: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(void),
    beginBulkIngestSession: *const fn (self: *DB) Outcome(void),
    finishBulkIngestSessionWithOptions: *const fn (self: *DB, options: @import("backend_types.zig").BulkIngestFinishOptions) Outcome(void),
    beginDenseAutoBulkIngestSession: *const fn (self: *DB) Outcome(void),
    beginPrimaryStoreAutoBulkIngestSession: *const fn (self: *DB) Outcome(void),
    finishPrimaryStoreAutoBulkIngestSessionWithOptions: *const fn (self: *DB, options: @import("backend_types.zig").BulkIngestFinishOptions) Outcome(void),
    rollPrimaryStoreAutoBulkIngestSessionWithOptions: *const fn (self: *DB, options: @import("backend_types.zig").BulkIngestFinishOptions) Outcome(void),
    finishDenseAutoBulkIngestSessionWithOptions: *const fn (self: *DB, options: @import("backend_types.zig").BulkIngestFinishOptions) Outcome(void),
    rollDenseAutoBulkIngestSessionWithOptions: *const fn (self: *DB, options: @import("backend_types.zig").BulkIngestFinishOptions) Outcome(void),
    admitManagedIndex: *const fn (self: *DB, cfg: types.IndexConfig) Outcome(?u128),
    waitForSyncLevelWithCancellation: *const fn (self: *DB, sync_level: types.SyncLevel, sequence: u64, sync_targets: @import("db/execution_resources.zig").ManagedSyncTargets, cancellation: types.CancellationToken, skip_enrichment_runtime_wait: bool) Outcome(void),
    waitForResolvedTransactionSyncWithCancellation: *const fn (self: *DB, sync_level: types.SyncLevel, sequence: u64, cancellation: types.CancellationToken) Outcome(void),
    waitForResolvedTransactionSyncTargetWithCancellation: *const fn (self: *DB, sync_level: types.SyncLevel, sequence: *u64, phase: *u8, cancellation: types.CancellationToken) Outcome(void),
    enrichmentStart: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime) Outcome(void),
    enrichmentReloadDurableState: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime) Outcome(void),
    enrichmentResumeFrom: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime, sequence: u64, target_sequence: u64) Outcome(void),
    enrichmentWaitForAppliedWithVisibilityDeadline: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime, sequence: u64, cancellation: types.CancellationToken, deadline_ns: ?u64) Outcome(void),
    enrichmentCatchUpUntil: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime, sequence: u64) Outcome(void),
    enrichmentCatchUpUntilForDrainWithCancellation: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime, sequence: u64, cancellation: types.CancellationToken) Outcome(void),
    enrichmentCatchUpUntilWithVisibilityDeadline: *const fn (self: *@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime, sequence: u64, cancellation: types.CancellationToken, deadline_ns: ?u64) Outcome(void),
    applyDerivedBatchToIndexAsync: *const fn (*@import("db/execution_resources.zig").AsyncContext, @import("db/derived/derived_types.zig").DerivedBatch, @import("db/catalog/index_manager.zig").ManagedIndexRef, @import("db/derived/derived_executor.zig").CatchUpSessionToken) Outcome(bool),
    createDetachedEnrichmentRuntime: *const fn (self: *DB, enrichment_cfg: *@import("db/enrichment/enrichment_runtime.zig").Config) Outcome(?DB.DetachedEnrichmentRuntime),
    initResolutionRuntime: *const fn (self: *DB) Outcome(void),
    initPromotionRuntime: *const fn (self: *DB) Outcome(void),
    initOptionalTtlRuntime: *const fn (self: *DB, cfg: @import("db/maintenance/ttl_runtime.zig").Config) Outcome(void),
    initOptionalTransactionRuntime: *const fn (self: *DB, cfg: @import("db/maintenance/transaction_runtime.zig").Config) Outcome(void),
    initOptionalTextMergeRuntime: *const fn (self: *DB, cfg: @import("db/maintenance/text_merge_runtime.zig").Config) Outcome(void),
    initOptionalSparseCompactionRuntime: *const fn (self: *DB, cfg: @import("db/maintenance/sparse_compaction_runtime.zig").Config) Outcome(void),
    initOptionalGraphMetricRuntime: *const fn (self: *DB, cfg: @import("db/maintenance/graph_metric_runtime.zig").Config) Outcome(void),
    initOptionalRuntimes: *const fn (self: *DB, opts: *db.OpenOptions) Outcome(void),
    startOptionalRuntimes: *const fn (self: *DB) Outcome(void),
    rebuildIndexWithShadowReplacementOwned: *const fn (self: *DB, alloc: std.mem.Allocator, cfg: types.IndexConfig, options: types.ArtifactRepairRunOptions, durable_repair_id: ?u128, yield_progress: *DB.ShadowIndexReplacementResult) Outcome(DB.ShadowIndexReplacementResult),
    advanceIndexRepairIntent: *const fn (self: *DB, alloc: std.mem.Allocator, repair_id: u128, options: types.ArtifactRepairRunOptions) Outcome(DB.IndexRepairAdvanceResult),
    rehydrateSchemaJson: *const fn (self: *DB, schema_json: []const u8) Outcome(bool),
    removeResolverWithoutDrain: *const fn (self: *DB, name: []const u8) Outcome(bool),
    deleteEnrichment: *const fn (self: *DB, kind: types.EnrichmentKind, name: []const u8) Outcome(bool),
    startVectorMigration: *const fn (self: *DB, request: db.vector_migration.contract.Request) Outcome(void),
    advanceVectorMigration: *const fn (self: *DB, job_id: []const u8) Outcome(void),
    publishVectorMigration: *const fn (self: *DB, job_id: []const u8) Outcome(void),
    observedDynamicFieldCapabilitySetsAlloc: *const fn (self: *DB, alloc: std.mem.Allocator, observation: @import("db/catalog/index_manager.zig").IndexManager.DynamicFieldObservationQuery) Outcome([]@import("db/catalog/index_manager.zig").IndexManager.ObservedDynamicFieldCapabilitySet),
    graphHydrateKeysForInternalRead: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest, keys: []const []const u8) Outcome([]types.SearchHit),
    scanVisit: *const fn (*DB, Allocator, []const u8, []const u8, types.ScanOptions, types.ScanVisitor) Outcome(void),
    trySnapshotDenseSearch: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest, dense: types.DenseKnnQuery, include_profile: bool) Outcome(?db.SearchWithDenseProfileResult),
    snapshotInternal: *const fn (self: *DB, id: []const u8, include_generated: bool, cancellation: types.CancellationToken, maintenance_deadline_ns: ?u64, expected_topology_fence: ?@import("db/relational/integrity/topology.zig").Fence, backup_seal_only: bool, query_cut: ?@import("db/native_query_cut_contract.zig").Request) Outcome(u64),
    navigateHierarchyChildren: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest) Outcome(types.SearchResult),
    searchDense: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest, dense: types.DenseKnnQuery) Outcome(types.SearchResult),
    searchSparse: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest, sparse: types.SparseKnnQuery) Outcome(types.SearchResult),
    searchGraph: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.SearchRequest, graph_query: @import("../graph/query.zig").GraphQuery, base_hits: ?[]const types.SearchHit) Outcome(types.SearchResult),
    applyReplicatedBatch: *const fn (self: *DB, mutation: @import("db/replicated_mutation.zig").Batch, sequence: u64) Outcome(void),
    reconcileReplicatedArtifactAdmission: *const fn (self: *DB, request: types.BatchRequest, entry: db.OrderedApplyReceipt) Outcome(void),
    applyReplicatedSchema: *const fn (self: *DB, mutation: @import("db/replication_effects.zig").SchemaMutation, sequence: u64) Outcome(void),
    applyReplicatedRowPolicy: *const fn (self: *DB, mutation: @import("db/replication_effects.zig").RowPolicyMutation, sequence: u64) Outcome(void),
    applyReplicatedDerivedEffect: *const fn (self: *DB, change: @import("db/derived/change_journal.zig").Record, primary: ?@import("db/replication_effects.zig").primary_effect.View, sequence: u64) Outcome(u64),
    applyDocumentArtifactChildRangeBatch: *const fn (self: *DB, child_batch: db.DocumentArtifactChildRangeApplyBatch) Outcome(u64),
    batchNativeInitialChildApply: *const fn (self: *DB, req: types.BatchRequest, receipt: db.OrderedApplyReceipt) Outcome(void),
    captureQueryCut: *const fn (self: *DB, request: @import("db/native_query_cut_contract.zig").Request, cancellation: types.CancellationToken) Outcome(void),
    openQueryCut: *const fn (self: *DB, request: @import("db/native_query_cut_contract.zig").Request, cancellation: types.CancellationToken) Outcome(DB),
    captureFrozenImage: *const fn (self: *DB, binding: @import("db/relational/rows/frozen_image.zig").Binding, cancellation: types.CancellationToken, deadline_ns: u64) Outcome(@import("db/relational/rows/frozen_image.zig").Handle),
    openFrozenImage: *const fn (self: *DB, handle: @import("db/relational/rows/frozen_image.zig").Handle, cancellation: types.CancellationToken) Outcome(DB),
    openPublishedFrozenImage: *const fn (self: *DB, binding: @import("db/relational/rows/frozen_image.zig").Binding, cancellation: types.CancellationToken) Outcome(DB),
    runSourcePinCleanupStep: *const fn (self: *DB) Outcome(bool),
    runLsmMaintenanceStepBestEffort: *const fn (self: *DB) Outcome(bool),
    getDocumentArtifactManifest: *const fn (self: *DB, alloc: std.mem.Allocator, doc_key: []const u8, artifact_name: []const u8) Outcome(?types.DocumentArtifactManifest),
    listDocumentArtifactManifests: *const fn (self: *DB, alloc: std.mem.Allocator, doc_key: []const u8) Outcome(types.DocumentArtifactManifestList),
    updateDocumentArtifactChildRangePlacement: *const fn (self: *DB, alloc: std.mem.Allocator, doc_key: []const u8, artifact_name: []const u8, update: types.DocumentArtifactChildRangePlacementUpdate) Outcome(bool),
    listArtifactRepairIssuesPage: *const fn (self: *DB, alloc: std.mem.Allocator, req: types.ArtifactRepairListRequest) Outcome(types.ArtifactRepairListResult),
    discoverRecoverableStartupIndexFailures: *const fn (self: *DB, alloc: std.mem.Allocator, limit: usize) Outcome(DB.StartupIndexRepairDiscovery),
    repairRecoverableStartupIndexFailures: *const fn (self: *DB, alloc: std.mem.Allocator, limit: usize, options: types.ArtifactRepairRunOptions) Outcome(DB.StartupIndexRepairResult),
    updateRange: *const fn (self: *DB, byte_range: types.ByteRange) Outcome(void),
    setSplitDeltaFinalSeq: *const fn (self: *DB, seq: u64) Outcome(void),
    splitEmbeddingPage: *const fn (self: *DB, alloc: std.mem.Allocator, request: types.SplitReplicationContext.embeddings.Capture) Outcome([]const types.SplitReplicationContext.embeddings.Row),
    mergeArtifactsPage: *const fn (self: *DB, alloc: std.mem.Allocator, byte_range: types.ByteRange, after_key: ?[]const u8) Outcome([]types.BatchWrite),
    importContextMergeState: *const fn (self: *DB, donor: *DB, byte_range: types.ByteRange) Outcome(void),
    alignOrderedArtifactCatalog: *const fn (self: *DB, command: @import("db/artifact_inventory.zig").Command, configs: []const types.IndexConfig, context: @import("db/artifact_reconcile_intent.zig").Context) Outcome(void),
    advanceOrderedArtifactInitialBuild: *const fn (self: *DB, configs: []const types.IndexConfig, context: @import("db/artifact_reconcile_intent.zig").Context) Outcome(void),
    reconcileArtifactDeleteIndex: *const fn (self: *DB, name: []const u8, context: @import("db/artifact_reconcile_intent.zig").Context) Outcome(bool),
    reconcileArtifactAddEnrichment: *const fn (self: *DB, cfg: types.EnrichmentConfig, context: @import("db/artifact_reconcile_intent.zig").Context) Outcome(void),
    artifactInventoryCommand: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(@import("db/artifact_inventory.zig").Command),
    advanceDocumentAuthorityBackfillPage: *const fn (self: *DB) Outcome(bool),
    advanceArtifactFootprintPage: *const fn (self: *DB) Outcome(bool),
    runGraphMetricServiceMaintenanceJsonAlloc: *const fn (self: *DB, alloc: std.mem.Allocator, body: []const u8) Outcome([]u8),
    scheduleGraphMetricBuild: *const fn (self: *DB, alloc: std.mem.Allocator, index_name: []const u8, metric_name: []const u8, force: bool) Outcome(types.GraphMetricStatus),
    rebuildDenseIndexesForTargetCoverage: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(usize),
    rebuildSparseIndexesForTargetCoverage: *const fn (self: *DB, alloc: std.mem.Allocator) Outcome(usize),
    searchDenseProfiled: *const fn (self: *DB, alloc: Allocator, req: types.SearchRequest, dense: types.DenseKnnQuery) Outcome(@import("db/query/search_exec.zig").ProfiledDenseSearchResult),
    searchDenseProfiledWithCapturedRequest: *const fn (self: *DB, alloc: Allocator, req: types.SearchRequest, dense: types.DenseKnnQuery) Outcome(db.ProfiledDenseSearchWithCapturedRequestResult),
    searchTextKernel: *const fn (self: *DB, alloc: Allocator, index_name: []const u8, text_query: types.TextQuery, options: types.TextKernelSearchOptions) Outcome(types.TextKernelResult),
    preflightSearchRequestWithExecutionContext: *const fn (self: *DB, alloc: Allocator, req: types.SearchRequest, max_work: u32, exec_ctx: types.ExecutionContext) Outcome(@import("db/query/search_exec.zig").RuntimePreflightSummary),
    collectPlanningStatsWithExecutionContext: *const fn (self: *DB, alloc: Allocator, req: types.SearchRequest, max_work: u32, exec_ctx: types.ExecutionContext) Outcome(@import("db/planning_stats.zig").PlanningStatsSummary),
    collectSearchRequestTextStats: *const fn (self: *DB, alloc: Allocator, req: types.SearchRequest) Outcome([]const @import("../search/distributed_stats.zig").TextFieldStats),
    configureTableStorage: *const fn (self: *DB, settings: @import("../common/table_storage.zig").Settings) Outcome(void),
    batchPrepared: *const fn (*DB.PreparedBatchOwner, types.BatchRequest, ?*BatchProfile, BatchExecutionOptions, *@import("db/execution_resources.zig").GeneratedEmbeddingMemo, *@import("db/execution_resources.zig").PreparedRowAllocator) Outcome(void),
    reconfigureEnrichmentRuntime: *const fn (self: *DB, cfg: @import("db/enrichment/enrichment_runtime.zig").Config) Outcome(void),
    reconfigureEnrichmentRuntimePaused: *const fn (self: *DB, cfg: @import("db/enrichment/enrichment_runtime.zig").Config) Outcome(void),
    resumeEnrichmentRuntimeAfterReconfigure: *const fn (self: *DB, operation: []const u8, index_name: []const u8) Outcome(void),
    ensureTransactionRecoveryRuntime: *const fn (self: *DB, cfg: @import("db/maintenance/transaction_runtime.zig").Config) Outcome(void),
    activateResolverReplayRuntimes: *const fn (self: *DB) Outcome(void),
    deactivateResolverReplayRuntimes: *const fn (self: *DB) Outcome(void),
    get: *const fn (self: *DB, alloc: Allocator, key: []const u8) Outcome(?[]u8),
    getDocument: *const fn (self: *DB, alloc: Allocator, key: []const u8, opts: types.LookupOptions) Outcome(?types.LookupResult),
    lookup: *const fn (self: *DB, alloc: Allocator, key: []const u8, opts: types.LookupOptions) Outcome(?types.LookupResult),
    scan: *const fn (self: *DB, alloc: Allocator, from_key: []const u8, to_key: []const u8, opts: types.ScanOptions) Outcome(types.ScanResult),
    diagnosticStats: *const fn (self: *DB, alloc: Allocator) Outcome(types.DBStats),
    getSchemaJson: *const fn (self: *DB, alloc: Allocator) Outcome(?[]u8),
    primaryDocCount: *const fn (self: *DB, alloc: Allocator) Outcome(u64),
    getEnrichment: *const fn (self: *DB, alloc: Allocator, kind: types.EnrichmentKind, name: []const u8) Outcome(?types.EnrichmentConfig),
    runScheduledLsmMaintenanceStep: *const fn (self: *DB, primary_only: bool) Outcome(bool),
    runLsmMaintenanceStep: *const fn (self: *DB) Outcome(bool),
    constraintValidationStatus: *const fn (self: *DB) Outcome(DB.ConstraintValidationStatus),
    validateConstraintsStep: *const fn (self: *DB, budget: @import("db/relational/integrity/constraint_jobs.zig").Budget) Outcome(bool),
    retryConstraintValidation: *const fn (self: *DB, schema_version: u32) Outcome(bool),
    buildRelationalIndexStep: *const fn (self: *DB, name: []const u8, budget: DB.RelationalIndexBuildBudget) Outcome(void),
    collectRelationalIndexGarbageStep: *const fn (self: *DB) Outcome(bool),
    retryRelationalIndexBuild: *const fn (self: *DB, name: []const u8, generation: u64) Outcome(bool),
    relationalIndexBuildStatus: *const fn (self: *DB, name: []const u8) Outcome(DB.RelationalIndexBuildStatus),
    open: *const fn (Allocator, []const u8, OpenOptions) Outcome(DB),
    openOwned: *const fn (Allocator, []const u8, OpenOptions) Outcome(*DB),
    close: *const fn (*DB) Outcome(void),
    closeFallible: *const fn (*DB) Outcome(void),
    closeOwned: *const fn (*DB) Outcome(void),
    startResidentBackgroundWorkersIfNeeded: *const fn (*DB) Outcome(void),
    batchInternal: *const fn (*DB, types.BatchRequest, ?*BatchProfile, BatchExecutionOptions) Outcome(void),
    searchWithDenseProfile: *const fn (*DB, Allocator, types.SearchRequest) Outcome(SearchWithDenseProfileResult),
    searchWithCapturedRequestAndExecutionContext: *const fn (*DB, Allocator, types.SearchRequest, types.ExecutionContext) Outcome(SearchWithCapturedRequestResult),
    sync: *const fn (*DB, bool) Outcome(void),
    syncIndexes: *const fn (*DB, bool) Outcome(void),
    snapshot: *const fn (*DB, []const u8) Outcome(u64),
    snapshotWithMaintenanceDeadline: *const fn (*DB, []const u8, u64) Outcome(u64),
    snapshotNativeWithCancellation: *const fn (*DB, []const u8, types.CancellationToken) Outcome(u64),
    snapshotRelationalCohort: *const fn (*DB, []const u8, @import("db/relational/integrity/topology.zig").Fence, types.CancellationToken) Outcome(u64),
    setSchema: *const fn (*DB, schema_mod.TableSchema) Outcome(void),
    setSchemaJson: *const fn (*DB, Allocator, []const u8) Outcome(void),
    addIndex: *const fn (*DB, types.IndexConfig) Outcome(void),
    deleteIndex: *const fn (*DB, []const u8) Outcome(bool),
    runUntilIdle: *const fn (*DB) Outcome(void),
    runUntilIdleWithCancellation: *const fn (*DB, types.CancellationToken) Outcome(void),
    runUntilIdleWithGroupSourceState: *const fn (*DB, *DB.GroupSourceMaintenanceState) Outcome(void),
    runUntilIdleWithoutWaitingForEnrichmentRetriesWithCancellation: *const fn (*DB, types.CancellationToken) Outcome(void),
    finishBackgroundGraphReplacement: *const fn (*DB, []const u8, u64) Outcome(bool),
    runGroupSourceMaintenanceSlice: *const fn (*DB, *DB.GroupSourceMaintenanceState) Outcome(bool),
    runBackgroundTurnWithCancellation: *const fn (*DB, types.CancellationToken, bool) Outcome(bool),
    runBackgroundMaintenanceWithCancellation: *const fn (*DB, types.CancellationToken) Outcome(bool),
    registry: *const fn () Outcome(*anyopaque),
    writeValidateGroupedSourceBatch: *const fn (std.mem.Allocator, *DB, []const types.BatchWrite, []const []const u8, []const types.DocumentTransform) Outcome(void),
    observePublicationOutbox: *const fn (*DB, PublicationCapacity.Observation) Outcome(?PublicationRef),
    readPublicationOutboxPage: *const fn (*DB, Allocator, @import("db/logical_replication_outbox_contract.zig").PageRequest) Outcome([]u8),
    observePublicationCollection: *const fn (*DB, @import("../system_catalog/logical_replication_publisher.zig").GcPermission) Outcome(?@import("../system_catalog/logical_replication_publisher.zig").GcObservation),
    applyPublicationCollection: *const fn (*DB, @import("../system_catalog/logical_replication_publisher.zig").GcPermission, db.OrderedApplyReceipt, @import("../api/operation.zig").RequestContext) Outcome(?@import("../system_catalog/logical_replication_publisher.zig").GcObservation),
    observeReplicationSource: *const fn (*DB, @import("db/replication_source_apply_store.zig").ObservationRequest) Outcome(?@import("db/replication_source_apply_store.zig").Observation),
    observePublicationTerminal: *const fn (*DB, PublicationCapacity.Observation) Outcome(?PublicationCapacity.TerminalObservation),
    observePublicationCapacity: *const fn (*DB, PublicationCapacity.Request, @import("../api/operation.zig").RequestContext) Outcome(PublicationCapacity.Observation),
    observePublicationCaptureControl: *const fn (*DB, PublicationCapture.Control, @import("../api/operation.zig").RequestContext) Outcome(?PublicationCapture.Receipt),
    observePublicationCaptureOwner: *const fn (*DB, PublicationCapture.ObservationRequest, @import("../api/operation.zig").RequestContext) Outcome(PublicationCapture.OwnerObservation),
    observeNativePublicationCaptureOwner: *const fn (*DB, PublicationCapture.ObservationRequest, @import("../api/operation.zig").RequestContext) Outcome(PublicationCapture.OwnerObservation),
    applyPublicationCaptureControl: *const fn (*DB, PublicationCapture.Control, db.OrderedApplyReceipt, @import("../api/operation.zig").RequestContext) Outcome(?PublicationCapture.Receipt),
    executeNativePublicationCaptureControl: *const fn (*DB, PublicationCapture.Control, @import("../api/operation.zig").RequestContext) Outcome(PublicationCapture.NativeOutcome),
    nativeSourcePlanControl: *const fn (*DB, @import("source_plan_control.zig").Request) Outcome(@import("source_plan_storage.zig").Status),
    applyOrderedSourcePlanControl: *const fn (*DB, @import("source_plan_control.zig").Request, types.OrderedApplyReceipt, bool, ?[16]u8) Outcome(@import("source_plan_control.zig").Outcome),
    applyOrderedSourceScopeControl: *const fn (*DB, @import("source_scope_control.zig").Command, types.OrderedApplyReceipt, bool, ?[16]u8) Outcome(@import("source_scope_ordered.zig").Outcome),
    orderedSourceScopeOutcome: *const fn (*DB, @import("source_scope_ordered.zig").Recovery) Outcome(@import("source_scope_ordered.zig").Outcome),
    applyOrderedSourceRetirement: *const fn (*DB, @import("source_scope_retirement.zig").Command, types.OrderedApplyReceipt, bool, ?[16]u8) Outcome(@import("source_scope_retirement_ordered.zig").Recovery),
    orderedSourceRetirementOutcome: *const fn (*DB, @import("source_scope_retirement_ordered.zig").Query) Outcome(@import("source_scope_retirement_ordered.zig").Recovery),
    legacyRecoveryInventory: *const fn (*DB, Allocator, @import("source_legacy_inventory.zig").Query) Outcome(@import("source_legacy_inventory.zig").Observation),
    legacyTerminalOutcome: *const fn (*DB, @import("source_legacy_terminal_ordered.zig").Query) Outcome(@import("source_legacy_terminal_ordered.zig").Observation),
    sourceProducerClosureObservation: *const fn (*DB, @import("source_producer_policy.zig").Query) Outcome(@import("source_producer_policy.zig").Observation),
    sourceScopeObservation: *const fn (*DB, @import("source_scope_control.zig").Query) Outcome(@import("source_scope_control.zig").Observation),
    sourceCheckpointObservation: *const fn (*DB, @import("source_checkpoint_read.zig").Request) Outcome(@import("source_checkpoint_read.zig").Reply),
    sourcePlanObservation: *const fn (*DB, @import("source_plan_control.zig").Query) Outcome(@import("source_plan_control.zig").Observation),
    sourcePlanChunk: *const fn (*DB, std.mem.Allocator, @import("source_plan_control.zig").ReadRequest) Outcome(@import("source_plan_control.zig").Read),
    orderedSourcePlanOutcome: *const fn (*DB, @import("source_plan_control.zig").Recovery) Outcome(@import("source_plan_control.zig").Outcome),
    nativeHistoryConsumerControl: *const fn (self: *DB, command: @import("history_consumer.zig").Command) Outcome(@import("history_consumer.zig").Result),
    artifactPublicationHistory: *const fn (*DB, std.mem.Allocator, @import("db/artifact_publication.zig").HistoryRead, ?u64) Outcome(@import("db/artifact_publication.zig").HistoryObservation),
    nativeHistoryPage: *const fn (self: *DB, allocator: std.mem.Allocator, request: @import("history_page.zig").Request) Outcome(@import("history_page.zig").Page),
    provisionNativeHistoryAuthority: *const fn (self: *DB, expected_namespace: [24]u8) Outcome(void),
    applyOrderedHistoryConsumerControl: *const fn (*DB, @import("history_consumer.zig").Command, types.OrderedApplyReceipt, bool, ?[16]u8) Outcome(@import("history_ordered.zig").Outcome),
    historyBootstrapPage: *const fn (*DB, std.mem.Allocator, @import("history_page.zig").BootstrapRequest, ?u64) Outcome(@import("history_page.zig").BootstrapPage),
    orderedSplitHistoryCut: *const fn (*DB, @import("committed_history.zig").SplitCut.Request, u64) Outcome(?@import("committed_history.zig").SplitCut),
    orderedMergeHistoryCut: *const fn (*DB, @import("committed_history.zig").MergeCut.Request, u64) Outcome(?@import("committed_history.zig").MergeCut),
    orderedHistoryPage: *const fn (*DB, std.mem.Allocator, @import("history_page.zig").Request, u64) Outcome(@import("history_page.zig").Page),
    orderedHistoryOutcome: *const fn (*DB, std.mem.Allocator, @import("history_ordered.zig").Lookup) Outcome(@import("history_ordered.zig").Outcome),
    nativeHistoryGrant: *const fn (*DB, @import("history_consumer.zig").GrantIdentity) Outcome(@import("history_consumer.zig").GrantObservation),
    orderedHistoryGrant: *const fn (*DB, @import("history_consumer.zig").GrantIdentity, u64) Outcome(@import("history_consumer.zig").GrantObservation),
    releaseReplicatedCompletionCertificate: *const fn (*DB, types.TxnId, @import("transaction_completion.zig").RoutedOwner, types.CompletionCollectionAuthority, types.OrderedApplyReceipt) Outcome(void),
    publishReplicatedCompletionCertificate: *const fn (*DB, []const u8, @import("transaction_completion.zig").RoutedOwner, types.OrderedApplyReceipt) Outcome(@import("committed_history.zig").CompletionPublication),
    historyCompletionDecision: *const fn (*DB, Allocator, @import("history_decision_wire.zig").Query) Outcome([]u8),
    historyAdmission: *const fn (*DB, @import("history_admission_wire.zig").Query) Outcome(@import("history_admission_wire.zig").Reply),
    historyCompletionPublication: *const fn (*DB, Allocator, @import("committed_history.zig").CompletionPublicationQuery) Outcome(@import("committed_history.zig").CompletionPublicationObservation),
    historyResolution: *const fn (*DB, Allocator, @import("history_resolution_wire.zig").Request) Outcome(@import("history_resolution_wire.zig").Reply),
};
pub const Boundary = callback.Boundary(VTable);
pub const FieldLayout = extern struct { name: [*:0]const u8, type_name: [*:0]const u8, offset: usize, size: usize, alignment: usize };
pub fn fieldsFor(comptime T: type) []const FieldLayout {
    const Holder = struct {
        const fields = blk: {
            const info = @typeInfo(T).@"struct";
            var value: [info.field_names.len]FieldLayout = undefined;
            for (info.field_names, info.field_types, 0..) |name, Field, index|
                value[index] = .{ .name = name ++ "", .type_name = @typeName(Field) ++ "", .offset = @offsetOf(T, name), .size = @sizeOf(Field), .alignment = @alignOf(Field) };
            break :blk value;
        };
    };
    return &Holder.fields;
}
/// Version 49 changes the by-value history command/result contract with root
/// policy variants and typed policy observations. Older engines must not be
/// called with the new union tags or enlarged result layout.
/// Version 50 adds source-purpose completion methods and changes the by-value
/// transaction intent/mutation layouts. Version 49 callers cannot share it.
/// Version 51 adds native/ordered frozen source-plan control and qualified reads.
/// Version 52 adds source-global checkpoint BEGIN/PREPARE contracts.
/// Version 53 adds bounded checkpoint receipt-window command layouts.
/// Version 54 adds qualified source checkpoint observations.
/// Version 56 adds qualified source-scope registry observations.
/// Version 57 adds physical ordered source-scope controls and outcome recovery.
/// Version 58 adds ordered source attempt retirement and exact outcome recovery.
/// Version 59 adds physical-root producer closure and trusted classification.
/// Version 60 requires producer closure on transaction-record mutation.
/// Version 61 retains immutable ordinary transaction producer provenance.
/// Version 62 adds explicitly classified ordinary completion BEGIN.
/// Version 63 preserves row producer provenance through primary materialization.
/// Version 64 retains immutable legacy completion transaction origin.
/// Version 65 adds native and applying-entry non-history producer BEGIN.
/// Version 66 adds snapshot-bound producer closure observations.
/// Version 67 adds original terminal legacy resolution under physical closure.
/// Version 68 returns atomically retained legacy resolution outcomes.
/// Version 69 adds snapshot-bound read-only legacy recovery outcomes.
/// Version 74 combines committed history with staged producer durability.
/// Version 75 adds snapshot-qualified artifact publication history reads.
/// Version 76 also includes SQL native lifetime and publication owner ports.
/// Version 77 carries physical history ownership in SQL completion calls.
/// Version 78 retains the query policy guard through the owner callback.
/// Version 79 separates frozen PREPARE time from external vote admission time.
/// Version 83 adds reprocess state to the returned artifact manifest.
/// Version 84 adds the committed reprocess acceptance and its write option.
/// Version 85 includes durable retry diagnostics and extraction receipt publication fencing.
/// Version 86 carries resumable progress across repair result layouts.
/// Version 87 carries the single-table check in portable export options.
/// Version 88 adds per-operation protection for the split destination.
/// Version 89 adds encrypted positional portable import into an unpublished generation.
/// Version 94 adds optional, combined LSM status sampling.
/// Version 95 adds the stored write-version option to retained relational reads.
/// Version 96 carries a recorded producer audience on graph edge reads.
/// Version 97 carries placement and limits for private portable export scratch.
/// Version 98 publishes a slice of enrichment definitions in one catalog operation.
/// Version 99 adds range-bound ranked readers and temporal reduction on pinned statements.
/// Version 100 reports the committed row time through the caller's batch options.
/// Version 101 keeps model replay selection and ordered admission in the storage owner.
/// Version 102 adds the synchronous failed-prefix cursor to RankedInput.
/// Version 103 carries per-request catalog timing in the native SearchRequest.
/// Version 104 distinguishes missing enrollment during owner proof validation.
/// Version 105 passes the recipient LEANN mode to native snapshot repair
/// and adds bounded split vector capture on the leased donor.
/// Version 106 resolves grouped unit evidence on the captured ranked reader.
/// Version 107 adds bounded timeline merge pages and receiver progress.
/// Version 108 preserves the ordered merge write versions and TTL sources.
/// Version 111 separates the typed scan projection from point hydration.
/// Version 112 carries the caller cancellation token through portable staging.
/// Version 113 admits per-page primary end checks and metered hydration.
/// A retained index choice carries its authorized names and order requirement.
/// Version 114 carries cancellation through encrypted portable imports and full replay drains.
pub const descriptor_version: u32 = 114;
pub const Descriptor = extern struct {
    version: u32 = descriptor_version,
    table_layout: native.TypeContract,
    db_layout: native.TypeContract,
    core_layout: native.TypeContract,
    handle_layout: native.TypeContract,
    registry_layout: native.TypeContract,
    backend_runtime_layout: native.TypeContract,
    resource_manager_layout: native.TypeContract,
    prepared_owner_layout: native.TypeContract,
    prepared_allocator_layout: native.TypeContract,
    batch_execution_options_layout: native.TypeContract,
    checked_native_atomic_layout: native.TypeContract,
    lookup_options_layout: native.TypeContract,
    row_policy_installed_layout: native.TypeContract,
    physical_row_layout: native.TypeContract,
    external_retention_layout: native.TypeContract,
    external_transaction_begin_layout: native.TypeContract,
    external_transaction_resolution_layout: native.TypeContract,
    completion_release_layout: native.TypeContract,
    prepared_commit_disposition_layout: native.TypeContract,
    prepared_commit_disposition_state_layout: native.TypeContract,
    embedding_memo_layout: native.TypeContract,
    async_context_layout: native.TypeContract,
    enrichment_runtime_layout: native.TypeContract,
    read_session_release_layout: native.TypeContract,
    read_reader_typed_cells_layout: native.TypeContract,
    read_reader_datum_layout: native.TypeContract,
    read_reader_datum_kind_layout: native.TypeContract,
    read_numeric_value_layout: native.TypeContract,
    read_numeric_kind_layout: native.TypeContract,
    read_array_value_layout: native.TypeContract,
    read_array_dimension_layout: native.TypeContract,
    read_array_element_type_layout: native.TypeContract,
    read_array_stored_view_layout: native.TypeContract,
    read_array_stored_validation_layout: native.TypeContract,
    read_session_handle_layout: native.TypeContract,
    retained_query_lease_layout: native.TypeContract,
    publication_read_lease_layout: native.TypeContract,
    raw_graph_read_lease_layout: native.TypeContract,
    query_read_lease_handle_layout: native.TypeContract,
    query_read_lease_operations_layout: native.TypeContract,
    read_reader_request_layout: native.TypeContract,
    read_reader_filter_layout: native.TypeContract,
    read_reader_hydrated_layout: native.TypeContract,
    read_reader_lookup_budget_layout: native.TypeContract,
    read_reader_typed_layout: native.TypeContract,
    read_reader_ordinal_view_layout: native.TypeContract,
    document_source_kind_layout: native.TypeContract,
    document_source_layout: native.TypeContract,
    document_field_layout: native.TypeContract,
    document_batch_layout: native.TypeContract,
    document_projected_batch_layout: native.TypeContract,
    read_session_kind_layout: native.TypeContract,
    read_session_budget_layout: native.TypeContract,
    read_session_operations_layout: native.TypeContract,
    restore_decoder_plan_layout: native.TypeContract,
    restore_decoder_format_layout: native.TypeContract,
    relational_page_layout: native.TypeContract,
    relational_row_layout: native.TypeContract,
    read_view_page_layout: native.TypeContract,
    read_view_row_layout: native.TypeContract,

    index_manager_layout: native.TypeContract,
    index_manager_fields: [*]const FieldLayout,
    index_manager_field_count: usize,
    enrichment_set_layout: native.TypeContract,
    backup_snapshot_layout: native.TypeContract,
    algebraic_index_layout: native.TypeContract,
    docstore_layout: native.TypeContract,
    rewrite_program_layout: native.TypeContract,
    resolution_runtime_layout: native.TypeContract,
    promotion_runtime_layout: native.TypeContract,
    pinned_snapshot_layout: native.TypeContract,
    native_manifest_layout: native.TypeContract,
    writer_layout: native.TypeContract,
    generation_manager_layout: native.TypeContract,
    staged_generation_layout: native.TypeContract,
    table_fields: [*]const FieldLayout,
    table_field_count: usize,
    backend_fields: [*]const FieldLayout,
    backend_field_count: usize,
    resource_fields: [*]const FieldLayout,
    resource_field_count: usize,
    db_fields: [*]const FieldLayout,
    db_field_count: usize,
    core_fields: [*]const FieldLayout,
    core_field_count: usize,
    dispatch: callback.CallbackDispatch,
};
pub const table_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(VTable);
};
pub const db_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(DB);
};
pub const core_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@typeInfo(@FieldType(DB, "core")).pointer.child);
};
pub const handle_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../capi/handles.zig").Handle);
};
pub const registry_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../capi/handles.zig").HandleRegistry);
};
pub const backend_runtime_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("background_runtime.zig").BackendRuntime);
};
pub const resource_manager_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("resource_manager.zig").ResourceManager);
};
const pipeline_metrics = @import("antfly_platform").document_pipeline_metrics;

pub extern fn antfly_storage_engine_allocation_scope_v1() callconv(.c) u8;
pub extern fn antfly_storage_engine_posting_memory_v1(out: *[6]u64) callconv(.c) void;

extern fn antfly_storage_engine_pipeline_metrics_v1(out: *pipeline_metrics.Snapshot) callconv(.c) void;

pub fn pipelineMetricsSnapshot() pipeline_metrics.Snapshot {
    var snapshot: pipeline_metrics.Snapshot = undefined;
    antfly_storage_engine_pipeline_metrics_v1(&snapshot);
    return snapshot;
}

extern fn antfly_storage_engine_get_descriptor_v37() callconv(.c) *const Descriptor;
fn Result(comptime name: []const u8) type {
    const Function = @typeInfo(@FieldType(VTable, name)).pointer.child;
    const Wire = @typeInfo(Function).@"fn".return_type.?;
    return anyerror!@FieldType(Wire, "value");
}
// libc's allocation family is process-wide, but each native compilation owns
// a distinct std allocator vtable. Canonicalize only that exact stateless root
// so owner-local optional admission can recognize it. Never peel a quota,
// tracking, arena, failure or other custom allocator at this boundary.
extern fn antfly_storage_engine_c_allocator_v1() callconv(.c) ?*const Allocator;
fn ownerAllocator(value: Allocator) Allocator {
    if (comptime enabled and @import("builtin").link_libc) {
        if (value.vtable == std.heap.c_allocator.vtable) {
            if (antfly_storage_engine_c_allocator_v1()) |owned| return owned.*;
        }
    }
    return value;
}

test "logical query engine allocator normalization preserves custom quotas" {
    var constrained = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const input = constrained.allocator();
    const output = ownerAllocator(input);
    try std.testing.expect(input.ptr == output.ptr and input.vtable == output.vtable);
}

pub fn call(comptime name: []const u8, args: anytype) Result(name) {
    @setEvalBranchQuota(100_000);
    const descriptor = antfly_storage_engine_get_descriptor_v37();
    try validateDescriptor(descriptor);
    // Individual hidden accessors let final links discard unused operations.
    // A global table would retain every physical operation in every consumer.
    const getter = @extern(*const fn () callconv(.c) *const anyopaque, .{ .name = "antfly_storage_engine_" ++ name ++ "_v37" });
    const method: @FieldType(VTable, name) = @ptrCast(@alignCast(getter()));
    const Function = @typeInfo(@FieldType(VTable, name)).pointer.child;
    const Args = std.meta.ArgsTuple(Function);
    var wire_args: Args = undefined;
    inline for (@typeInfo(Args).@"struct".field_names, @typeInfo(Args).@"struct".field_types) |field, T| {
        const value = @field(args, field);
        @field(wire_args, field) = if (comptime T == Allocator)
            ownerAllocator(value)
        else if (comptime T == native.IoBorrow and @TypeOf(value) == std.Io)
            native.IoBorrow.init(&value)
        else if (comptime T == ?native.IoBorrow and @TypeOf(value) == ?std.Io)
            if (value) |io| native.IoBorrow.init(&io) else null
        else if (comptime T == ?native.IoBorrow and @TypeOf(value) == std.Io)
            native.IoBorrow.init(&value)
        else if (comptime T == WriterBorrow and @TypeOf(value) == *std.Io.Writer)
            WriterBorrow.init(value)
        else if (comptime T == PortableExportOptions and @TypeOf(value) != PortableExportOptions) blk: {
            var plan = value;
            const spool: @FieldType(PortableExportOptions, "spool") = if (plan.spool) |entry| .{ .io = native.IoBorrow.init(&entry.io), .directory = entry.directory, .max_bytes = entry.max_bytes } else null;
            plan.spool = null;
            break :blk PortableExportOptions{ .value = plan, .spool = spool };
        } else if (comptime T == BackupPlan and @TypeOf(value) != BackupPlan) blk: {
            var plan = value;
            const io: ?native.IoBorrow = if (plan.io) |borrowed| native.IoBorrow.init(&borrowed) else null;
            plan.io = null;
            break :blk BackupPlan{ .value = plan, .io = io };
        } else value;
    }
    const outcome = try Boundary.callRemote(name, descriptor.dispatch, method, wire_args);
    if (outcome.failure.ptr) |ptr| return @import("storage_engine_errors").fromName(ptr[0..outcome.failure.len]);
    return outcome.value;
}

pub fn descriptorForValidation() *const Descriptor {
    return antfly_storage_engine_get_descriptor_v37();
}
pub fn validateCheckedNativeAtomicContract(version: u32, contract: native.TypeContract) !void {
    if (version != descriptor_version or !contract.matches(checked_native_atomic_layout)) return error.UnsupportedVersion;
}
pub fn validateLookupOptionsContract(version: u32, contract: native.TypeContract) !void {
    if (version != descriptor_version or !contract.matches(lookup_options_layout)) return error.UnsupportedVersion;
}
pub fn validateRowPolicyInstalledContract(version: u32, contract: native.TypeContract) !void {
    if (version != descriptor_version or !contract.matches(row_policy_installed_layout)) return error.UnsupportedVersion;
}
pub fn validatePhysicalRowLayoutContract(version: u32, contract: native.TypeContract) !void {
    if (version != descriptor_version or !contract.matches(physical_row_layout)) return error.UnsupportedVersion;
}
pub fn validateExternalRetentionContract(version: u32, contract: native.TypeContract) !void {
    if (version != descriptor_version or !contract.matches(external_retention_layout)) return error.UnsupportedVersion;
}
pub fn validateDescriptor(descriptor: *const Descriptor) !void {
    // Check the fixed prefix before reading any later versioned field.
    if (descriptor.version != descriptor_version) return error.UnsupportedVersion;
    try validateCheckedNativeAtomicContract(descriptor.version, descriptor.checked_native_atomic_layout);
    try validateLookupOptionsContract(descriptor.version, descriptor.lookup_options_layout);
    try validateRowPolicyInstalledContract(descriptor.version, descriptor.row_policy_installed_layout);
    try validatePhysicalRowLayoutContract(descriptor.version, descriptor.physical_row_layout);
    try validateExternalRetentionContract(descriptor.version, descriptor.external_retention_layout);
    if (!descriptor.table_layout.matches(table_layout) or
        !descriptor.external_transaction_begin_layout.matches(external_transaction_begin_layout) or
        !descriptor.external_transaction_resolution_layout.matches(external_transaction_resolution_layout) or
        !descriptor.completion_release_layout.matches(completion_release_layout) or
        !descriptor.db_layout.matches(db_layout) or !descriptor.core_layout.matches(core_layout) or
        !descriptor.handle_layout.matches(handle_layout) or !descriptor.registry_layout.matches(registry_layout) or
        !descriptor.backend_runtime_layout.matches(backend_runtime_layout) or
        !descriptor.resource_manager_layout.matches(resource_manager_layout) or
        !descriptor.prepared_owner_layout.matches(prepared_owner_layout) or
        !descriptor.prepared_allocator_layout.matches(prepared_allocator_layout) or
        !descriptor.batch_execution_options_layout.matches(batch_execution_options_layout) or
        !descriptor.prepared_commit_disposition_layout.matches(prepared_commit_disposition_layout) or
        !descriptor.prepared_commit_disposition_state_layout.matches(prepared_commit_disposition_state_layout) or
        !descriptor.embedding_memo_layout.matches(embedding_memo_layout) or
        !descriptor.async_context_layout.matches(async_context_layout) or
        !descriptor.enrichment_runtime_layout.matches(enrichment_runtime_layout) or
        !descriptor.read_session_release_layout.matches(read_session_release_layout) or
        !descriptor.read_reader_typed_cells_layout.matches(read_reader_typed_cells_layout) or
        !descriptor.read_reader_datum_layout.matches(read_reader_datum_layout) or
        !descriptor.read_reader_datum_kind_layout.matches(read_reader_datum_kind_layout) or
        !descriptor.read_numeric_value_layout.matches(read_numeric_value_layout) or
        !descriptor.read_numeric_kind_layout.matches(read_numeric_kind_layout) or
        !descriptor.read_array_value_layout.matches(read_array_value_layout) or
        !descriptor.read_array_dimension_layout.matches(read_array_dimension_layout) or
        !descriptor.read_array_element_type_layout.matches(read_array_element_type_layout) or
        !descriptor.read_array_stored_view_layout.matches(read_array_stored_view_layout) or
        !descriptor.read_array_stored_validation_layout.matches(read_array_stored_validation_layout) or
        !descriptor.read_session_handle_layout.matches(read_session_handle_layout) or
        !descriptor.retained_query_lease_layout.matches(retained_query_lease_layout) or
        !descriptor.publication_read_lease_layout.matches(publication_read_lease_layout) or
        !descriptor.raw_graph_read_lease_layout.matches(raw_graph_read_lease_layout) or
        !descriptor.query_read_lease_handle_layout.matches(query_read_lease_handle_layout) or
        !descriptor.query_read_lease_operations_layout.matches(query_read_lease_operations_layout) or
        !descriptor.read_reader_request_layout.matches(read_reader_request_layout) or
        !descriptor.read_reader_filter_layout.matches(read_reader_filter_layout) or
        !descriptor.read_reader_hydrated_layout.matches(read_reader_hydrated_layout) or
        !descriptor.read_reader_lookup_budget_layout.matches(read_reader_lookup_budget_layout) or
        !descriptor.read_reader_typed_layout.matches(read_reader_typed_layout) or
        !descriptor.read_reader_ordinal_view_layout.matches(read_reader_ordinal_view_layout) or
        !descriptor.document_source_kind_layout.matches(document_source_kind_layout) or
        !descriptor.document_source_layout.matches(document_source_layout) or
        !descriptor.document_field_layout.matches(document_field_layout) or
        !descriptor.document_batch_layout.matches(document_batch_layout) or
        !descriptor.document_projected_batch_layout.matches(document_projected_batch_layout) or
        !descriptor.read_session_kind_layout.matches(read_session_kind_layout) or
        !descriptor.read_session_budget_layout.matches(read_session_budget_layout) or
        !descriptor.read_session_operations_layout.matches(read_session_operations_layout) or
        !descriptor.restore_decoder_plan_layout.matches(restore_decoder_plan_layout) or
        !descriptor.restore_decoder_format_layout.matches(restore_decoder_format_layout) or
        !descriptor.relational_page_layout.matches(relational_page_layout) or
        !descriptor.relational_row_layout.matches(relational_row_layout) or
        !descriptor.read_view_page_layout.matches(read_view_page_layout) or
        !descriptor.read_view_row_layout.matches(read_view_row_layout) or
        !descriptor.index_manager_layout.matches(index_manager_layout) or
        !descriptor.algebraic_index_layout.matches(algebraic_index_layout) or
        !descriptor.docstore_layout.matches(docstore_layout) or
        !descriptor.rewrite_program_layout.matches(rewrite_program_layout) or
        !descriptor.enrichment_set_layout.matches(enrichment_set_layout) or
        !descriptor.backup_snapshot_layout.matches(backup_snapshot_layout) or
        !descriptor.resolution_runtime_layout.matches(resolution_runtime_layout) or
        !descriptor.promotion_runtime_layout.matches(promotion_runtime_layout) or
        !descriptor.staged_generation_layout.matches(staged_generation_layout) or !descriptor.generation_manager_layout.matches(generation_manager_layout) or !descriptor.writer_layout.matches(writer_layout) or !descriptor.native_manifest_layout.matches(native_manifest_layout) or !descriptor.pinned_snapshot_layout.matches(pinned_snapshot_layout))
        return error.UnsupportedVersion;
}

pub const table_fields = fieldsFor(VTable);
pub const db_fields = fieldsFor(DB);
pub const core_fields = fieldsFor(@typeInfo(@FieldType(DB, "core")).pointer.child);

pub const backend_fields = fieldsFor(@import("background_runtime.zig").BackendRuntime);
pub const resource_fields = fieldsFor(@import("resource_manager.zig").ResourceManager);

pub const prepared_owner_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(DB.PreparedBatchOwner);
};
pub const prepared_allocator_layout = native.TypeContract.of(@import("db/execution_resources.zig").PreparedRowAllocator);
// Batch options cross the storage boundary by value in batchInternal
// and batchPrepared. Validate field layout even if tuple size is unchanged.
pub const batch_execution_options_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(BatchExecutionOptions);
};
pub const checked_native_atomic_layout = native.TypeContract.of(@import("db/execution_resources.zig").CheckedNativeAtomic);
pub const lookup_options_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(types.LookupOptions);
};
pub const external_transaction_begin_layout = native.TypeContract.of(types.ExternalTransactionBegin);
pub const external_transaction_resolution_layout = native.TypeContract.of(types.ExternalTransactionResolution);
pub const completion_release_layout = native.TypeContract.of(types.CompletionRelease);
pub const external_retention_layout = native.TypeContract.of(@import("transactions.zig").ExternalRetentionSnapshot);
pub const physical_row_layout = native.TypeContract.of(@import("db/algebraic/relational_row_codec.zig").PhysicalLayout);
pub const row_policy_installed_layout = native.TypeContract.of(@import("db/row_policy_bundle.zig").Installed);
pub const prepared_commit_disposition_layout = native.TypeContract.of(@import("db/execution_resources.zig").PreparedCommitDisposition);
pub const prepared_commit_disposition_state_layout = native.TypeContract.of(@import("db/execution_resources.zig").PreparedCommitDisposition.State);
pub const embedding_memo_layout = native.TypeContract.of(@import("db/execution_resources.zig").GeneratedEmbeddingMemo);

pub const async_context_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("db/execution_resources.zig").AsyncContext);
};

pub const enrichment_runtime_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("db/enrichment/enrichment_runtime.zig").EnrichmentRuntime);
};

// Shared immutable transport values replace private session layout borrows.
pub const read_session_kind_layout = native.TypeContract.of(session_contract.Kind);
pub const read_session_budget_layout = native.TypeContract.of(@import("read_session_values.zig").Budget);
pub const query_read_lease_handle_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(DB.QueryReadLease.Protocol.Handle);
};
pub const query_read_lease_operations_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(DB.QueryReadLease.Protocol.Operations);
};
pub const read_reader_request_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_reader_values.zig").Request);
};
pub const read_reader_filter_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_reader_values.zig").RowFilter);
};
pub const read_reader_lookup_budget_layout = native.TypeContract.of(@import("read_reader_values.zig").LookupBudget);
pub const read_reader_hydrated_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_reader_values.zig").Hydrated);
};
pub const read_reader_typed_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_reader_values.zig").TypedLayout);
};
pub const read_reader_ordinal_view_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_reader_values.zig").OrdinalRowView);
};
pub const publication_read_lease_layout = native.TypeContract.of(@import("read_session_values.zig").PublicationReadLease);
pub const retained_query_lease_layout = native.TypeContract.of(@import("db/native_query_cut_contract.zig").ReadLease);
pub const read_session_handle_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(session_contract.Handle);
};
pub const read_session_operations_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(session_contract.Operations);
};
pub const restore_decoder_format_layout = native.TypeContract.of(@import("restore_decoder_contract.zig").Format);
pub const restore_decoder_plan_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("restore_decoder_contract.zig").Plan);
};
pub const relational_page_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_session_values.zig").Page);
};
pub const relational_row_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_session_values.zig").Row);
};
pub const read_view_page_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("relational_read_view.zig").View.Page);
};
pub const read_view_row_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("relational_read_view.zig").View.Row);
};

pub const index_manager_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/catalog/index_manager.zig").IndexManager);
};
pub const algebraic_index_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/algebraic/index.zig").Index);
};
pub const docstore_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("docstore.zig").DocStore);
};
pub const rewrite_program_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/relational/schema_change/rewrite_program.zig").ProgramSet);
};

pub const index_manager_fields = fieldsFor(@import("db/catalog/index_manager.zig").IndexManager);
pub const enrichment_set_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("write.zig").ManagedDbEnrichmentSet);
};
pub const backup_snapshot_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("write.zig").NativeBackupShardSnapshot);
};

pub const resolution_runtime_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/resolution_runtime.zig").ResolutionRuntime);
};
pub const promotion_runtime_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/promotion_runtime.zig").PromotionRuntime);
};
pub const pinned_snapshot_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/core.zig").PinnedStoreSnapshot);
};

pub const staged_generation_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/generation_lifecycle.zig").StagedGeneration);
};

pub const generation_manager_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@typeInfo(@FieldType(@import("db/generation_lifecycle.zig").StagedGeneration, "manager")).pointer.child);
};

pub const native_manifest_layout = blk: {
    @setEvalBranchQuota(1_000_000);
    break :blk native.TypeContract.of(@import("db/native_backup.zig").LoadedManifest);
};

pub const writer_layout = native.TypeContract.of(std.Io.Writer);

pub const document_source_kind_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_document_values.zig").SourceKind);
};

pub const document_source_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_document_values.zig").Source);
};

pub const document_field_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_document_values.zig").FieldValue);
};

pub const document_batch_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_document_values.zig").Batch);
};

pub const document_projected_batch_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("read_document_values.zig").ProjectedBatch);
};

pub const read_session_release_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(session_contract.Release);
};

pub const read_reader_typed_cells_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../sql/catalog.zig").Row.TypedCells);
};

pub const read_reader_datum_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../sql/catalog.zig").Row.Cell);
};

pub const read_reader_datum_kind_layout = native.TypeContract.of(@import("../sql/scalar.zig").Datum.ExtensionKind);

pub const read_numeric_value_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../sql/numeric/value.zig").Value);
};

pub const read_numeric_kind_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../sql/numeric/value.zig").Kind);
};

pub const read_array_value_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../sql/array/value.zig").Value);
};

pub const read_array_dimension_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../sql/array/value.zig").Dimension);
};

pub const read_array_element_type_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../common/sql_builtin_type.zig").Type);
};

pub const read_array_stored_view_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../common/sql_array_layout.zig").View);
};

pub const read_array_stored_validation_layout = blk: {
    @setEvalBranchQuota(100_000);
    break :blk native.TypeContract.of(@import("../common/sql_array_layout.zig").View.Validation);
};

pub const raw_graph_read_lease_layout = native.TypeContract.of(@import("raw_graph_read_lease.zig").Handle);
