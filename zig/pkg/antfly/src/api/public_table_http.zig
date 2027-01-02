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
const ant_json = @import("antfly-json");
const builtin = @import("builtin");
const metadata_openapi = @import("antfly_metadata_openapi");
const backups_api = @import("backups.zig");
const batch_api = @import("antfly_local_sources").api_internal_batch;
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const graph_pattern_mod = @import("antfly_local_sources").graph_pattern;
const graph_query_mod = @import("antfly_local_sources").graph_query;
const graph_distinct_budget_diagnostic = @import("antfly_local_sources").graph_distinct_budget_diagnostic;
const graph_work_budget_diagnostic = @import("antfly_local_sources").graph_work_budget_diagnostic;
const graph_path_weight_diagnostic = @import("antfly_local_sources").graph_path_weight_diagnostic;
const graph_query_diagnostic = @import("graph_query_diagnostic.zig");
const inference_validation_errors = @import("inference_validation_errors.zig");
const query_request_diagnostics = @import("query_request_diagnostics.zig");
const common_secrets = @import("antfly_local_sources").common_secrets;
const common_config = @import("antfly_local_sources").common_config;
const http_route_helpers = @import("http_route_helpers.zig");
const coverage_policy = @import("antfly_local_sources").api_coverage_policy;
const query_contract = @import("antfly_local_sources").api_query_contract;
const operation = @import("antfly_local_sources").api_operation;
const reranking_contract = @import("antfly_reranking");

pub const DocumentArtifactManifestDetail = enum {
    summary,
    raw,
};

pub const DocumentArtifactManifestOptions = struct {
    detail: DocumentArtifactManifestDetail = .raw,
};

pub fn parseDocumentArtifactManifestOptions(alloc: std.mem.Allocator, query: []const u8) !DocumentArtifactManifestOptions {
    var opts = DocumentArtifactManifestOptions{};
    if (query.len == 0) return opts;
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |part| {
        if (!std.mem.startsWith(u8, part, "detail=")) continue;
        const value = try http_route_helpers.decodePercentEncodedPathComponentAlloc(alloc, part["detail=".len..]);
        defer alloc.free(value);
        if (std.mem.eql(u8, value, "summary")) {
            opts.detail = .summary;
        } else if (std.mem.eql(u8, value, "raw")) {
            opts.detail = .raw;
        } else {
            return error.InvalidDetail;
        }
    }
    return opts;
}

pub const TableApi = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    /// Required transport-neutral context. Detached and test callers must opt
    /// into `.none` explicitly via an empty RequestContext.
    request: operation.RequestContext,
    native_primary_backup: bool = false,

    fn ensureActive(self: TableApi) error{ Canceled, DeadlineExceeded }!void {
        self.request.ensureActive() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.DeadlineExceeded => return error.DeadlineExceeded,
            else => unreachable,
        };
    }

    pub const ExecuteBatchError = error{
        RelationalIndexKeyTooLarge,
        InvalidBatchRequest,
        IdentifiedBatchUnsupported,
        IdentifiedReceiptAbsent,
        IdentifiedGraphIndexRemoved,
        RequestConflict,
        RequestExpired,
        RequestFromFuture,
        WrongRequestScope,
        Forbidden,
        UnsupportedSyncLevel,
        UnsupportedCommitRequirement,
        GraphCycle,
        GraphConstraintCapacity,
        GraphConstraintNotReady,
        GraphMetricFeatureNotEnabled,
        GraphMetricMaterializationRejected,
        NotFound,
        Conflict,
        IntegrityTopologyBusy,
        UniqueConstraintViolation,
        TemporalOverlapViolation,
        TemporalEmptyRange,
        RelationalCheckViolation,
        ForeignKeyParentMissing,
        ForeignKeyReferenced,
        ForeignKeyMatchFullViolation,
        MethodNotAllowed,
        Backpressured,
        StorageDescriptorPressure,
        DenseRepairBackpressure,
        Unavailable,
        WriteUnavailable,
        WritePrecommitReadUnavailable,
        ConstraintActivationUnavailable,
        TransactionPrepareAbortedRowPolicyDenied,
        WriteDefinitelyAbortedUnavailable,
        HAWriteDurabilityPending,
        OutcomeUnknown,
        CommittedPending,
        CommittedRepairRequired,
        CommittedGraphMetricMaterializationRejected,
        WriteOutcomeUnknown,
        DocIdentityUnavailable,
        ExternalLakeReadOnly,
        MaterializedViewReadOnly,
        HAReadOnlyStandby,
        HAPromotedStandbyRequiresPrimaryOpen,
        HAFencedPrimary,
        Canceled,
        DeadlineExceeded,
        InternalFailure,
    };

    pub const ExecuteQueryError = error{
        CapacityUnavailable,
        RowPolicyAuthenticationRequired,
        RowPolicyCatalogChanged,
        RowPolicyUnsupported,
        RowPolicyAuthorityUnavailable,
        InvalidQueryRequest,
        InvalidFilterQueryRequest,
        InvalidExclusionQueryRequest,
        UnsupportedFilterQueryRequest,
        UnsupportedNodeFilterQuery,
        UnsupportedExclusionQueryRequest,
        UnsupportedQueryRequest,
        UnsupportedHierarchyGrouping,
        NotFound,
        DocIdentityUnavailable,
        ReadRequiresPrimary,
        ReadUnavailable,
        DistributedQueryUnavailable,
        StorageReadTemporarilyUnavailable,
        IndexRebuilding,
        ModelNotFound,
        UnsupportedExactSort,
        GraphMetricGlobalMaterializationRequired,
        MetricNotReady,
        MetricStale,
        GraphMetricPersonalizationUnsupported,
        GraphMetricFeatureNotEnabled,
        GraphMetricMaterializationRejected,
        GraphMetricQueryBudgetExceeded,
        QueryCandidateBudgetExceeded,
        DecisionLimitExceeded,
        ValueSearchRequiresScan,
        ValueSearchLimitExceeded,
        RerankerCandidateLimitExceeded,
        GraphWorkBudgetExceeded,
        GraphMinWeightDomainViolation,
        GraphMaxWeightDomainViolation,
        GraphPathWeightOverflow,
        GraphDistinctBudgetExceeded,
        GraphAnchorFilterRequiresIndex,
        GraphMatchOperationLimitExceeded,
        GraphQueryModeUnsupported,
        GraphStartIdentityRequired,
        GraphExternalAliasDocumentFilterUnsupported,
        GraphExternalAliasSourceUnsupported,
        GraphReverseVariablePathUnsupported,
        HierarchyCursorStale,
        RetainedQuerySnapshotUnavailable,
        ReadReceiptGenerationMismatch,
        DocumentArtifactPublicationFailed,
        TopologyChanged,
        QueryEmbeddingInputTooLarge,
        EmbeddingIndexNotFound,
        QueryIndexNotFound,
        SemanticIndexRequired,
        AmbiguousSemanticIndex,
        AmbiguousTextIndex,
        QueryEmbeddingOverloaded,
        EmbedRateLimited,
        EmbedTransientFailure,
        EmbedUpstreamFailure,
        InferenceAttributionDenied,
        RerankRateLimited,
        RerankTransientFailure,
        RerankUpstreamFailure,
        Timeout,
        Canceled,
        DeadlineExceeded,
        InvalidManifest,
        InvalidTableFile,
        TableBlockChecksumMismatch,
        CorruptInput,
        UnsupportedVersion,
        Corrupted,
        IncompletePublishedSnapshot,
        ReembedBudgetExceeded,
        ReembedSetupRetry,
        ForeignConnectionFailed,
        ForeignQueryFailed,
        ForeignAuthFailed,
        ForeignTableNotFound,
        LibpqUnavailable,
        InternalFailure,
    };

    pub const ExecuteQueryViewError = error{
        NotFound,
        DocIdentityUnavailable,
        ReadRequiresPrimary,
        ReadUnavailable,
        StorageReadTemporarilyUnavailable,
        ModelNotFound,
        Canceled,
        DeadlineExceeded,
        InternalFailure,
    };

    pub const ExecuteBackupError = error{
        TenantPolicyBackupConflict,
        CoordinatedConstraintPortableBackupUnsupported,
        Canceled,
        DeadlineExceeded,
        MetadataCapabilityUnavailable,
        NotLeader,
        NotFound,
        CatalogChanged,
        BackupAlreadyExists,
        BackupOutcomeAmbiguous,
        BackupDecoderUnavailable,
        MethodNotAllowed,
        BackupSealWalBudgetExceeded,
        BackupManifestTooLarge,
        UnsupportedBackupFormat,
        UnsupportedBackupMigrationState,
        UnsupportedMultiRangeTable,
        NativeBackupUnavailable,
        NativeBackupManifestSigningRequired,
        NativeBackupManifestPolicyChanged,
        NativeBackupCipherPolicyMismatch,
        NativeBackupRequiresPortableFormat,
        InternalFailure,
    };

    /// Request-owned diagnostic receipt. The execution layer records the
    /// opaque physical generation before any repository mutation, allowing an
    /// ambiguous response to remain informative without performing fresh I/O
    /// after the operation deadline or failure.
    pub const BackupExecutionReceipt = struct {
        artifact_backup_id_buffer: [128]u8 = undefined,
        artifact_backup_id_len: usize = 0,

        pub fn recordArtifactBackupId(self: *@This(), value: []const u8) void {
            // A diagnostic must never turn an otherwise recoverable failure
            // into a panic or expose a truncated identity.
            if (value.len > self.artifact_backup_id_buffer.len) {
                self.artifact_backup_id_len = 0;
                return;
            }
            @memcpy(self.artifact_backup_id_buffer[0..value.len], value);
            self.artifact_backup_id_len = value.len;
        }

        pub fn artifactBackupId(self: *const @This()) ?[]const u8 {
            if (self.artifact_backup_id_len == 0) return null;
            return self.artifact_backup_id_buffer[0..self.artifact_backup_id_len];
        }
    };

    pub const ExecuteRestoreError = error{
        CoordinatedConstraintPortableBackupUnsupported,
        CoordinatedConstraintRestoreRequired,
        Canceled,
        DeadlineExceeded,
        NotLeader,
        TableAlreadyExists,
        MethodNotAllowed,
        BackupManifestTooLarge,
        UnsupportedBackupMigrationState,
        UnsupportedMultiRangeTable,
        UnsupportedBackupFormat,
        RestoreValidationPending,
        RestoreDurabilityPending,
        RestoreDurabilityConfirmed,
        BackupIntegrityFailure,
        RestoreDestinationReauthorizationRequired,
        UnsupportedArtifactIndexSources,
        ArtifactIndexSourcesTemporarilyUnavailable,
        InvalidBackupRequest,
        InternalFailure,
    };

    pub const ExecuteListIndexesError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        InternalFailure,
        Conflict,
        Unavailable,
    };

    pub const ExecuteGetIndexError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        InternalFailure,
        Conflict,
        Unavailable,
    };

    pub const ExecuteCreateIndexError = error{
        ResolverMergeNamespaceChange,
        Canceled,
        DeadlineExceeded,
        MetadataMutationOutcomeUnknown,
        MetadataMutationNotApplied,
        NotLeader,
        NotFound,
        Conflict,
        MethodNotAllowed,
        InvalidIndexRequest,
        UseEmbeddingSources,
        UseGraphTtl,
        UseNestedEmbeddingRetrieval,
        UseTypedProducer,
        UseTypedScorer,
        UseTypedChunker,
        GraphMetricConfigurationLimitExceeded,
        MissingEmbeddingArtifactEnrichment,
        MissingEmbeddingArtifactProducer,
        InvalidEmbeddingArtifactProducer,
        EmbeddingArtifactDimensionRequired,
        ConflictingEmbeddingArtifactDimensions,
        UnsupportedArtifactIndexSources,
        ArtifactIndexSourcesTemporarilyUnavailable,
        ProbeUnavailable,
        ResourceLimitExceeded,
        MemoryBudgetExceeded,
        InferenceEndpointAccessDenied,
        ModelNotFound,
        Backpressured,
        InternalFailure,
    };

    pub const ExecuteDeleteIndexError = error{
        Canceled,
        DeadlineExceeded,
        MetadataMutationOutcomeUnknown,
        MetadataMutationNotApplied,
        NotLeader,
        NotFound,
        Conflict,
        DependencyConflict,
        MethodNotAllowed,
        InternalFailure,
    };

    pub const ExecuteGraphMetricActionError = error{
        Canceled,
        DeadlineExceeded,
        NotLeader,
        Conflict,
        Backpressured,
        InvalidGraphMetricAction,
        NotFound,
        MethodNotAllowed,
        InternalFailure,
    };

    pub const ExecuteIndexMaintenanceError = error{ Canceled, DeadlineExceeded, NotLeader, Conflict, Backpressured, InvalidIndexMaintenance, NotFound, MethodNotAllowed, Unavailable, InternalFailure };

    pub const ExecutePutArtifactEnrichmentError = error{
        ArtifactProjectionPending,
        MetadataMutationOutcomeUnknown,
        MetadataMutationNotApplied,
        ArtifactAlreadyExists,
        DependencyConflict,
        Canceled,
        DeadlineExceeded,
        NotLeader,
        NotFound,
        Conflict,
        MethodNotAllowed,
        InvalidEnrichmentRequest,
        UseNestedEmbeddingRetrieval,
        UseTypedProducer,
        UseTypedScorer,
        UseTypedChunker,
        MissingEmbeddingArtifactEnrichment,
        MissingEmbeddingArtifactProducer,
        InvalidEmbeddingArtifactProducer,
        EmbeddingArtifactDimensionRequired,
        ConflictingEmbeddingArtifactDimensions,
        ProbeUnavailable,
        ResourceLimitExceeded,
        MemoryBudgetExceeded,
        InferenceEndpointAccessDenied,
        ModelNotFound,
        AmbiguousModelIdentifier,
        Forbidden,
        InvalidContextSources,
        ContextSourceTableUnavailable,
        ContextSourceFeedbackCycle,
        ContextSourceRequiresSnapshot,
        InternalFailure,
    };

    pub const ExecuteDeleteArtifactEnrichmentError = error{
        ArtifactProjectionPending,
        MetadataMutationOutcomeUnknown,
        MetadataMutationNotApplied,
        Canceled,
        DeadlineExceeded,
        NotLeader,
        NotFound,
        Conflict,
        DependencyConflict,
        MethodNotAllowed,
        InvalidEnrichmentRequest,
        InternalFailure,
    };

    pub const ExecuteListArtifactEnrichmentsError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        InternalFailure,
    };

    pub const ExecuteDocumentArtifactManifestError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        MethodNotAllowed,
        DocIdentityUnavailable,
        ReadRequiresPrimary,
        ReadUnavailable,
        StorageReadTemporarilyUnavailable,
        InternalFailure,
        ResourceBudgetExceeded,
    };

    pub const ExecuteDocumentArtifactManifestsError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        MethodNotAllowed,
        DocIdentityUnavailable,
        ReadRequiresPrimary,
        ReadUnavailable,
        StorageReadTemporarilyUnavailable,
        InternalFailure,
    };

    pub const ExecuteReprocessDocumentArtifactError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        MethodNotAllowed,
        ArtifactPublicationPending,
        DocIdentityUnavailable,
        InternalFailure,
        InferenceUnavailable,
    };

    pub const ExecuteReprocessDocumentArtifactRangeError = error{
        Canceled,
        DeadlineExceeded,
        NotFound,
        MethodNotAllowed,
        InvalidRequest,
        ArtifactPublicationPending,
        DocIdentityUnavailable,
        InternalFailure,
    };

    pub const TableQueryView = enum {
        default_view,
        published,
        latest,
    };

    pub const VTable = struct {
        execute_table_batch: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            req: db_mod.types.BatchRequest,
            request: operation.RequestContext,
        ) ExecuteBatchError!void,
        execute_table_query_request: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            body: []const u8,
            row_filter_json: ?[]const u8,
            request: operation.RequestContext,
        ) ExecuteQueryError![]u8,
        execute_table_query_view: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            view: TableQueryView,
            request: operation.RequestContext,
        ) ExecuteQueryViewError![]u8,
        execute_table_backup: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            backup_id: []const u8,
            format: backups_api.BackupFormat,
            expected_fence: ?backups_api.TableBackupFence,
            location_uri: []const u8,
            connection: []const u8,
            location: *backups_api.BackupLocation,
            receipt: *BackupExecutionReceipt,
            request: operation.RequestContext,
        ) ExecuteBackupError!void,
        execute_native_primary_backup: ?*const fn (
            ptr: *anyopaque,
            table_name: []const u8,
            backup_id: []const u8,
            format: backups_api.BackupFormat,
            expected_fence: ?backups_api.TableBackupFence,
            location: *backups_api.BackupLocation,
            request: operation.RequestContext,
        ) ExecuteBackupError!void = null,
        execute_table_restore: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            backup_id: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            location: *backups_api.BackupLocation,
            request: operation.RequestContext,
        ) ExecuteRestoreError!void,
        execute_table_list_indexes: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteListIndexesError![]u8,
        execute_table_get_index: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            index_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteGetIndexError![]u8,
        execute_table_create_index: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            index_name: []const u8,
            body: []const u8,
            request: operation.RequestContext,
        ) ExecuteCreateIndexError![]u8,
        execute_table_delete_index: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            index_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteDeleteIndexError!void,
        execute_table_index_maintenance: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            index_name: []const u8,
            action: @import("antfly_local_sources").storage_db_relational_index_maintenance_contract.Action,
            body: []const u8,
            request: operation.RequestContext,
        ) ExecuteIndexMaintenanceError![]u8 = null,
        execute_table_graph_metric_action: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            index_name: []const u8,
            metric_name: []const u8,
            action: []const u8,
            request: operation.RequestContext,
        ) ExecuteGraphMetricActionError![]u8 = null,
        execute_put_artifact_enrichment: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            artifact_name: []const u8,
            body: []const u8,
            request: operation.RequestContext,
        ) ExecutePutArtifactEnrichmentError!void = null,
        execute_delete_artifact_enrichment: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            artifact_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteDeleteArtifactEnrichmentError!void = null,
        execute_list_artifact_enrichments: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            logical_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteListArtifactEnrichmentsError![]u8 = null,
        execute_document_artifact_manifest: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteDocumentArtifactManifestError!db_mod.types.DocumentArtifactManifest = null,
        execute_document_artifact_manifests: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            request: operation.RequestContext,
        ) ExecuteDocumentArtifactManifestsError!db_mod.types.DocumentArtifactManifestList = null,
        execute_reprocess_document_artifact: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            request: operation.RequestContext,
        ) ExecuteReprocessDocumentArtifactError!db_mod.types.DocumentArtifactReprocessAcceptance = null,
        execute_reprocess_document_artifact_range: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            artifact_name: []const u8,
            req: db_mod.types.DocumentArtifactTableReprocessRequest,
            request: operation.RequestContext,
        ) ExecuteReprocessDocumentArtifactRangeError!db_mod.types.DocumentArtifactTableReprocessResult = null,
    };

    pub fn executeTableBatch(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        req: db_mod.types.BatchRequest,
    ) ExecuteBatchError!void {
        try self.ensureActive();
        return try self.vtable.execute_table_batch(self.ptr, alloc, table_name, req, self.request);
    }

    pub fn executeTableQueryRequest(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        body: []const u8,
        row_filter_json: ?[]const u8,
    ) ExecuteQueryError![]u8 {
        try self.ensureActive();
        return try self.vtable.execute_table_query_request(self.ptr, alloc, table_name, body, row_filter_json, self.request);
    }

    pub fn executeTableQueryView(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        view: TableQueryView,
    ) ExecuteQueryViewError![]u8 {
        try self.ensureActive();
        return try self.vtable.execute_table_query_view(self.ptr, alloc, table_name, view, self.request);
    }

    pub fn executeTableBackup(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        backup_id: []const u8,
        format: backups_api.BackupFormat,
        expected_fence: ?backups_api.TableBackupFence,
        location_uri: []const u8,
        connection: []const u8,
        location: *backups_api.BackupLocation,
        receipt: *BackupExecutionReceipt,
    ) ExecuteBackupError!void {
        try self.ensureActive();
        if (self.native_primary_backup) {
            const execute = self.vtable.execute_native_primary_backup orelse return error.NativeBackupUnavailable;
            receipt.recordArtifactBackupId(backup_id);
            return execute(self.ptr, table_name, backup_id, format, expected_fence, location, self.request);
        }
        return try self.vtable.execute_table_backup(self.ptr, alloc, table_name, backup_id, format, expected_fence, location_uri, connection, location, receipt, self.request);
    }

    pub fn executeTableRestore(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        backup_id: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        location: *backups_api.BackupLocation,
    ) ExecuteRestoreError!void {
        try self.ensureActive();
        return try self.vtable.execute_table_restore(self.ptr, alloc, table_name, backup_id, location_uri, connection, location, self.request);
    }

    pub fn executeTableListIndexes(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) ExecuteListIndexesError![]u8 {
        try self.ensureActive();
        return try self.vtable.execute_table_list_indexes(self.ptr, alloc, table_name, self.request);
    }

    pub fn executeTableGetIndex(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
    ) ExecuteGetIndexError![]u8 {
        try self.ensureActive();
        return try self.vtable.execute_table_get_index(self.ptr, alloc, table_name, index_name, self.request);
    }

    pub fn executeTableCreateIndex(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
        body: []const u8,
    ) ExecuteCreateIndexError![]u8 {
        try self.ensureActive();
        return try self.vtable.execute_table_create_index(self.ptr, alloc, table_name, index_name, body, self.request);
    }

    pub fn executeTableDeleteIndex(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
    ) ExecuteDeleteIndexError!void {
        try self.ensureActive();
        return try self.vtable.execute_table_delete_index(self.ptr, alloc, table_name, index_name, self.request);
    }

    pub fn executeTableGraphMetricAction(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        index_name: []const u8,
        metric_name: []const u8,
        action: []const u8,
    ) ExecuteGraphMetricActionError![]u8 {
        try self.ensureActive();
        const fn_ptr = self.vtable.execute_table_graph_metric_action orelse return error.MethodNotAllowed;
        return try fn_ptr(self.ptr, alloc, table_name, index_name, metric_name, action, self.request);
    }

    pub fn executePutArtifactEnrichment(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        artifact_name: []const u8,
        body: []const u8,
    ) ExecutePutArtifactEnrichmentError!void {
        const fn_ptr = self.vtable.execute_put_artifact_enrichment orelse return error.MethodNotAllowed;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, artifact_name, body, self.request);
    }

    pub fn executeDeleteArtifactEnrichment(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        artifact_name: []const u8,
    ) ExecuteDeleteArtifactEnrichmentError!void {
        const fn_ptr = self.vtable.execute_delete_artifact_enrichment orelse return error.MethodNotAllowed;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, artifact_name, self.request);
    }

    pub fn executeListArtifactEnrichments(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        logical_name: []const u8,
    ) ExecuteListArtifactEnrichmentsError![]u8 {
        const fn_ptr = self.vtable.execute_list_artifact_enrichments orelse return error.NotFound;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, logical_name, self.request);
    }

    pub fn executeDocumentArtifactManifest(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) ExecuteDocumentArtifactManifestError!db_mod.types.DocumentArtifactManifest {
        const fn_ptr = self.vtable.execute_document_artifact_manifest orelse return error.MethodNotAllowed;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, doc_key, artifact_name, self.request);
    }

    pub fn executeDocumentArtifactManifests(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        doc_key: []const u8,
    ) ExecuteDocumentArtifactManifestsError!db_mod.types.DocumentArtifactManifestList {
        const fn_ptr = self.vtable.execute_document_artifact_manifests orelse return error.MethodNotAllowed;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, doc_key, self.request);
    }

    pub fn executeReprocessDocumentArtifact(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        doc_key: []const u8,
        artifact_name: []const u8,
    ) ExecuteReprocessDocumentArtifactError!db_mod.types.DocumentArtifactReprocessAcceptance {
        const fn_ptr = self.vtable.execute_reprocess_document_artifact orelse return error.MethodNotAllowed;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, doc_key, artifact_name, self.request);
    }

    pub fn executeReprocessDocumentArtifactRange(
        self: TableApi,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        artifact_name: []const u8,
        req: db_mod.types.DocumentArtifactTableReprocessRequest,
    ) ExecuteReprocessDocumentArtifactRangeError!db_mod.types.DocumentArtifactTableReprocessResult {
        const fn_ptr = self.vtable.execute_reprocess_document_artifact_range orelse return error.MethodNotAllowed;
        try self.ensureActive();
        return try fn_ptr(self.ptr, alloc, table_name, artifact_name, req, self.request);
    }
};

pub const testing = if (builtin.is_test) struct {
    pub fn hasInternalShardQueryFields(alloc: std.mem.Allocator, body: []const u8) !bool {
        return bodyHasInternalShardQueryFields(alloc, body);
    }
} else struct {};

pub const MetadataMutationOutcome = @import("../metadata/authority.zig").MutationOutcome;

const enrichment_mutation_outcome_unknown_json =
    "{\"error\":\"metadata_mutation_outcome_unknown\",\"message\":\"artifact enrichment mutation outcome is unknown; observe the producer definition before retrying\",\"retryable\":false}";

const index_mutation_outcome_unknown_json =
    "{\"error\":\"metadata_mutation_outcome_unknown\",\"message\":\"index mutation outcome is unknown; observe index state before retrying\",\"retryable\":false}";

pub const OwnedResponse = struct {
    status: u16,
    body: []u8,
    json: bool = false,
    retry_after_seconds: ?u32 = null,
    metadata_mutation_outcome: ?MetadataMutationOutcome = null,

    pub fn deinit(self: *OwnedResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

fn metadataMutationOutcomeUnknownResponse(alloc: std.mem.Allocator, body: []const u8) !OwnedResponse {
    return .{
        .status = 409,
        .body = try alloc.dupe(u8, body),
        .json = true,
        .metadata_mutation_outcome = .unknown,
    };
}

fn metadataMutationNotAppliedResponse(alloc: std.mem.Allocator, message: []const u8) !OwnedResponse {
    return .{
        .status = 503,
        .body = try std.json.Stringify.valueAlloc(alloc, .{
            .@"error" = "metadata_mutation_not_applied",
            .message = message,
            .retryable = true,
        }, .{}),
        .json = true,
        .retry_after_seconds = 1,
        .metadata_mutation_outcome = .not_applied,
    };
}

pub const storage_read_temporarily_unavailable_body = "{\"code\":\"storage_read_temporarily_unavailable\",\"message\":\"storage read temporarily unavailable\",\"retryable\":true}";
pub const storage_read_temporarily_unavailable_retry_after_seconds: u32 = 1;

/// Stable, machine-readable reasons for a retryable query 503. Keep this set in
/// sync with QueryTemporarilyUnavailableError in the public OpenAPI contract.
pub const QueryTemporarilyUnavailableReason = enum {
    decision_provider_unavailable,
    doc_identity_unavailable,
    read_requires_primary,
    standby_read_unavailable,
    distributed_query_unavailable,
    storage_read_temporarily_unavailable,
    capacity_unavailable,
    index_rebuilding,
    metric_not_ready,
    metric_stale,
    query_embedding_temporarily_unavailable,
    reranker_temporarily_unavailable,
};

test "execution separates queue pressure from all public retry reasons" {
    const alloc = std.testing.allocator;
    inline for (@typeInfo(QueryTemporarilyUnavailableReason).@"enum".field_names) |name| {
        var response = try queryTemporarilyUnavailableOwnedResponse(alloc, @field(QueryTemporarilyUnavailableReason, name));
        defer response.deinit(alloc);
        try std.testing.expectEqual(503, response.status);
        try std.testing.expectEqualStrings(name, query_contract.operation_trace.availabilityCause(QueryTemporarilyUnavailableReason, response.status, response.body));
    }
}

pub fn queryTemporarilyUnavailableOwnedResponse(
    alloc: std.mem.Allocator,
    reason: QueryTemporarilyUnavailableReason,
) !OwnedResponse {
    const message: []const u8 = switch (reason) {
        .decision_provider_unavailable => "decision provider unavailable",
        .doc_identity_unavailable => "doc identity unavailable",
        .read_requires_primary => "read requires primary",
        .standby_read_unavailable => "standby read unavailable",
        .distributed_query_unavailable => "distributed query unavailable",
        .storage_read_temporarily_unavailable => "storage read temporarily unavailable",
        .capacity_unavailable => "Insufficient disk capacity for the storage reservation. Check available space and the disk safety floor.",
        .index_rebuilding => "required index is rebuilding",
        .metric_not_ready => "graph metric has no published generation",
        .metric_stale => "graph metric is awaiting a fresh generation",
        .query_embedding_temporarily_unavailable => "query embedding temporarily unavailable",
        .reranker_temporarily_unavailable => "reranker temporarily unavailable",
    };
    return .{
        .status = 503,
        .body = try std.json.Stringify.valueAlloc(alloc, .{
            .code = @tagName(reason),
            .@"error" = if (reason == .capacity_unavailable) "CapacityUnavailable" else null,
            .message = message,
            .retryable = true,
        }, .{ .emit_null_optional_fields = false }),
        .json = true,
        .retry_after_seconds = storage_read_temporarily_unavailable_retry_after_seconds,
    };
}

/// Preserve malformed versus unsupported aggregation failures at every public
/// query boundary, including errors discovered while reading source values.
pub fn normalizePublicAggregationError(err: anyerror) anyerror {
    return switch (err) {
        error.InvalidQueryRequest, error.InvalidAggregation => error.InvalidQueryRequest,
        error.UnsupportedQueryRequest, error.UnsupportedAggregation => error.UnsupportedQueryRequest,
        else => err,
    };
}

test "time series public aggregation failures retain client and operational classes" {
    try std.testing.expectEqual(error.InvalidQueryRequest, normalizePublicAggregationError(error.InvalidAggregation));
    try std.testing.expectEqual(error.InvalidQueryRequest, normalizePublicAggregationError(error.InvalidQueryRequest));
    try std.testing.expectEqual(error.UnsupportedQueryRequest, normalizePublicAggregationError(error.UnsupportedAggregation));
    try std.testing.expectEqual(error.UnsupportedQueryRequest, normalizePublicAggregationError(error.UnsupportedQueryRequest));
    for ([_]anyerror{ error.OutOfMemory, error.Timeout, error.Canceled, error.QueryCandidateBudgetExceeded }) |failure| {
        try std.testing.expectEqual(failure, normalizePublicAggregationError(failure));
    }
}

/// Preserve operation outcomes across query adapters before dependency-error
/// classification can mistake cancellation for an upstream provider failure.
pub fn queryCancellationError(err: anyerror) ?error{ Timeout, DeadlineExceeded, Canceled } {
    return switch (err) {
        error.Timeout => error.Timeout,
        error.DeadlineExceeded => error.DeadlineExceeded,
        error.Canceled, error.Cancelled => error.Canceled,
        else => null,
    };
}

test "highlight query cancellation classification preserves deadline identity before dependency normalization" {
    try std.testing.expectEqual(error.Timeout, queryCancellationError(error.Timeout).?);
    try std.testing.expectEqual(error.DeadlineExceeded, queryCancellationError(error.DeadlineExceeded).?);
    try std.testing.expectEqual(error.Canceled, queryCancellationError(error.Canceled).?);
    try std.testing.expectEqual(error.Canceled, queryCancellationError(error.Cancelled).?);
    try std.testing.expect(queryCancellationError(error.ConnectionResetByPeer) == null);
    try std.testing.expect(queryCancellationError(error.OutOfMemory) == null);
}

/// Do not expose libpq's raw diagnostic: it can contain a credential-bearing DSN.
pub const ForeignSourceFailure = enum { connection, driver, execution, authentication, missing_relation };

pub fn foreignSourceFailureOwnedResponse(alloc: std.mem.Allocator, source: []const u8, failure: ForeignSourceFailure) !OwnedResponse {
    const code, const message = switch (failure) {
        .driver => .{ "foreign_source_driver_unavailable", "PostgreSQL foreign source driver is unavailable on this server" },
        .connection => .{ "foreign_source_unavailable", "foreign source could not connect; check the source connection and availability" },
        .execution => .{ "foreign_source_query_failed", "foreign source could not execute the query; check the remote relation and permissions" },
        .authentication => .{ "foreign_source_auth_failed", "foreign source rejected authentication; check the configured credentials" },
        .missing_relation => .{ "foreign_source_relation_not_found", "foreign source relation was not found; check the configured remote schema and table" },
    };
    // libpq does not expose a reliable SQLSTATE for startup failures.
    // A failed connection can therefore be a permanent credential rejection.
    return .{
        .status = switch (failure) {
            .connection, .driver => 503,
            else => 502,
        },
        .body = try std.json.Stringify.valueAlloc(alloc, .{
            .code = code,
            .@"error" = code,
            .source = source,
            .message = message,
            .retryable = false,
        }, .{}),
        .json = true,
    };
}

/// 404 `index_not_found` naming the index; never retryable, since the request
/// names an index the table does not declare.
pub fn queryIndexNotFoundOwnedResponse(alloc: std.mem.Allocator) !OwnedResponse {
    const name = query_request_diagnostics.missingIndex() orelse
        return queryDependencyErrorOwnedResponse(alloc, 404, "index_not_found", "index not found", false);
    const message = try std.fmt.allocPrint(alloc, "index {s} not found", .{name});
    defer alloc.free(message);
    return .{
        .status = 404,
        .body = try std.json.Stringify.valueAlloc(alloc, .{ .code = "index_not_found", .message = message, .index = name, .retryable = false }, .{}),
        .json = true,
    };
}

/// 400 `semantic_index_required`: no embedding index on the table can serve
/// a semantic retriever that names none.
pub fn semanticIndexRequiredOwnedResponse(alloc: std.mem.Allocator) !OwnedResponse {
    return queryDependencyErrorOwnedResponse(alloc, 400, "semantic_index_required", "no embedding index on this table can serve the semantic retriever; name one with index", false);
}

/// 400 `ambiguous_text_index`: a text retriever without `index` on a table
/// with several full-text indexes and none active; name one.
pub fn ambiguousTextIndexOwnedResponse(alloc: std.mem.Allocator) !OwnedResponse {
    return candidatesResponse(alloc, "ambiguous_text_index", "several full-text indexes match");
}

/// 400 `ambiguous_semantic_index` listing the indexes a semantic retriever
/// without `index` could use. Name one; Antfly never guesses between them.
pub fn ambiguousSemanticIndexOwnedResponse(alloc: std.mem.Allocator) !OwnedResponse {
    return candidatesResponse(alloc, "ambiguous_semantic_index", "several embedding indexes match");
}

fn candidatesResponse(alloc: std.mem.Allocator, code: []const u8, lead: []const u8) !OwnedResponse {
    const candidates = query_request_diagnostics.indexCandidates();
    const message = try std.fmt.allocPrint(alloc, "{s}; name one with index", .{lead});
    defer alloc.free(message);
    return .{
        .status = 400,
        .body = try std.json.Stringify.valueAlloc(alloc, .{ .code = code, .message = message, .candidates = candidates, .retryable = false }, .{}),
        .json = true,
    };
}

pub fn queryDependencyErrorOwnedResponse(
    alloc: std.mem.Allocator,
    status: u16,
    code: []const u8,
    message: []const u8,
    retryable: bool,
) !OwnedResponse {
    return codedErrorOwnedResponse(false, alloc, status, code, message, retryable);
}

pub fn codedErrorOwnedResponse(
    comptime include_error: bool,
    alloc: std.mem.Allocator,
    status: u16,
    code: []const u8,
    message: []const u8,
    retryable: bool,
) !OwnedResponse {
    const body = if (include_error)
        try std.json.Stringify.valueAlloc(alloc, .{ .code = code, .@"error" = code, .message = message, .retryable = retryable }, .{})
    else
        try std.json.Stringify.valueAlloc(alloc, .{ .code = code, .message = message, .retryable = retryable }, .{});
    return .{
        .status = status,
        .body = body,
        .json = true,
        .retry_after_seconds = if (retryable) 1 else null,
    };
}

test "query dependency errors expose a stable JSON retry contract" {
    const alloc = std.testing.allocator;
    var response = try queryDependencyErrorOwnedResponse(
        alloc,
        429,
        "reranker_rate_limited",
        "reranker rate limited",
        true,
    );
    defer response.deinit(alloc);

    try std.testing.expectEqual(@as(u16, 429), response.status);
    try std.testing.expect(response.json);
    try std.testing.expectEqual(@as(?u32, 1), response.retry_after_seconds);

    const Parsed = struct {
        code: []const u8,
        message: []const u8,
        retryable: bool,
    };
    var parsed = try std.json.parseFromSlice(Parsed, alloc, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("reranker_rate_limited", parsed.value.code);
    var conflict = try codedErrorOwnedResponse(true, alloc, 409, "document_artifact_publication_failed", "publication failed", false);
    defer conflict.deinit(alloc);
    var envelope = try std.json.parseFromSlice(std.json.Value, alloc, conflict.body, .{});
    defer envelope.deinit();
    try std.testing.expectEqualStrings("document_artifact_publication_failed", envelope.value.object.get("error").?.string);
    try std.testing.expectEqualStrings("reranker rate limited", parsed.value.message);
    try std.testing.expect(parsed.value.retryable);
}

pub const schema_authority_unavailable_message = "The metadata service is temporarily unavailable. Retry the schema change.";

/// Only for reads known to precede *every* mutation attempt. This code
/// authorizes replay, including by callers without an idempotency key.
pub fn precommitReadUnavailable(alloc: std.mem.Allocator, comptime read: enum { routing, integrity }) !OwnedResponse {
    if (db_mod.types.write_stall_trace.enabled()) std.log.info("antfly_stall_batch phase=precommit_read_unavailable stage={s} at_ns={d}", .{ @tagName(read), @import("antfly_platform").time.monotonicNs() });
    const message = switch (read) {
        .routing => "Table routing is unavailable. No mutation was admitted.",
        .integrity => "a required integrity read is unavailable; no mutation was admitted",
    };
    return .{
        .status = 503,
        .body = try std.json.Stringify.valueAlloc(alloc, .{
            .code = "transaction_precommit_read_unavailable",
            .message = message,
            .retryable = true,
            .retry_after_ms = @as(u32, 1000),
        }, .{}),
        .json = true,
        .retry_after_seconds = 1,
    };
}

pub fn storageReadTemporarilyUnavailableOwnedResponse(alloc: std.mem.Allocator) !OwnedResponse {
    return queryTemporarilyUnavailableOwnedResponse(alloc, .storage_read_temporarily_unavailable);
}

fn expectQueryTemporarilyUnavailableResponse(
    alloc: std.mem.Allocator,
    response: OwnedResponse,
    code: []const u8,
    message: []const u8,
) !void {
    const expected = try std.json.Stringify.valueAlloc(alloc, .{
        .code = code,
        .message = message,
        .retryable = true,
    }, .{});
    defer alloc.free(expected);
    try ant_json.testing.expectSubsetJsonText(alloc, expected, response.body);
    try std.testing.expect(response.json);
    try std.testing.expectEqual(@as(?u32, 1), response.retry_after_seconds);
}

pub const read_receipt_generation_mismatch_body = "{\"error\":\"read_receipt_generation_mismatch\"}";
pub const retained_snapshot_unavailable_body = "{\"error\":\"retained_query_snapshot_unavailable\"}";

pub fn hierarchyCursorStaleBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = 409,
        .@"error" = "hierarchy_cursor_stale",
        .message = "the source hierarchy changed after this cursor was issued",
        .action = "restart_hierarchy_traversal",
        .restart_without = "search_after",
        .retryable = false,
    }, .{});
}

pub fn topologyChangedBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = 409,
        .@"error" = "topology_changed",
        .message = "the table topology changed while the query was running",
        .action = "retry_query",
        .retryable = true,
    }, .{});
}

/// Stable, non-retryable public error for hierarchy grouping that cannot be
/// represented because at least one selected member lacks durable unit
/// identity. Keep this in
/// sync with UnsupportedHierarchyGroupingError in the public OpenAPI contract.
pub const UnsupportedHierarchyGroupingError = struct {
    status: u16 = 422,
    @"error": []const u8 = "unsupported_hierarchy_grouping",
    message: []const u8 = "the selected index contains members without durable unit identity; group by _hierarchy.source (hierarchy.group_by.field), omit hierarchy.group_by for direct members, or query an index whose every source is unit-backed",
    reason: []const u8 = "unit_identity_unavailable",
    field: []const u8 = "hierarchy.group_by.level",
    action: []const u8 = "use_source_grouping_or_direct_members",
    retryable: bool = false,
};

pub fn unsupportedHierarchyGroupingBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, UnsupportedHierarchyGroupingError{}, .{});
}

/// Stable fallback for unsupported queries that do not have a more specific
/// structured diagnostic. Keep this in sync with UnsupportedQueryError in the
/// public OpenAPI contract.
pub const UnsupportedQueryError = struct {
    status: u16 = 422,
    @"error": []const u8 = "unsupported_query_request",
    message: []const u8 = "unsupported query request",
    retryable: bool = false,
};

pub fn unsupportedMatchBody(alloc: std.mem.Allocator, body: []const u8) !?[]u8 {
    var parsed = ant_json.parseFromSlice(std.json.Value, alloc, body, .{}) catch return null;
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    const queries = parsed.value.object.get("graph_queries") orelse return null;
    if (queries != .object or queries.object.count() != 1) return null;
    const op = queries.object.values()[0];
    if (op != .object) return null;
    const pattern = op.object.get("match") orelse return null;
    if (pattern != .object) return null;
    const edges = pattern.object.get("edges") orelse return null;
    const nodes = pattern.object.get("nodes") orelse return null;
    if (edges != .array or edges.array.items.len < 2 or nodes != .object) return null;
    for (nodes.object.values()) |node| {
        if (node == .object and node.object.contains("table")) {
            return try graphQueryUnsupportedBodyForDiagnostic(alloc, .{ .operation = queries.object.keys()[0], .feature = "match", .reason = "qualified_multi_hop_match_not_supported" });
        }
    }
    return null;
}

pub fn unsupportedQueryBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, UnsupportedQueryError{}, .{});
}

/// Stable, non-retryable response for a reranker window that the selected
/// provider cannot rank in one request. Vertex is currently the only public
/// provider with a ceiling below Antfly's global 1,000-candidate bound.
pub const RerankerCandidateLimitExceededError = struct {
    status: u16 = 422,
    @"error": []const u8 = "reranker_candidate_limit_exceeded",
    message: []const u8 = "reranker candidate window exceeds the selected provider limit",
    provider: reranking_contract.Provider,
    maximum: u32,
    retryable: bool = false,
};

pub fn rerankerCandidateLimitExceededBody(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = reranking_contract.takeCandidateLimitDiagnostic() orelse
        return error.MissingRerankerCandidateLimitDiagnostic;
    return try std.json.Stringify.valueAlloc(alloc, RerankerCandidateLimitExceededError{
        .provider = diagnostic.provider,
        .maximum = diagnostic.maximum,
    }, .{});
}

pub fn rerankerCandidateLimitExceededMessageAlloc(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = reranking_contract.takeCandidateLimitDiagnostic() orelse
        return error.MissingRerankerCandidateLimitDiagnostic;
    return try std.fmt.allocPrint(
        alloc,
        "{s} reranker supports at most {d} candidates per query",
        .{ @tagName(diagnostic.provider), diagnostic.maximum },
    );
}

pub fn isNonRetryableTableStorageReadError(err: anyerror) bool {
    return switch (err) {
        error.InvalidManifest,
        error.InvalidTableFile,
        error.TableBlockChecksumMismatch,
        error.CorruptInput,
        error.UnsupportedVersion,
        error.Corrupted,
        => true,
        else => false,
    };
}

pub fn tableStorageUnreadableBody(alloc: std.mem.Allocator, err: anyerror) ![]u8 {
    std.debug.assert(isNonRetryableTableStorageReadError(err));
    return try std.json.Stringify.valueAlloc(alloc, .{
        .code = "table_storage_unreadable",
        .@"error" = @errorName(err),
        .message = "table storage unreadable",
        .retryable = false,
    }, .{});
}

fn unsupportedExactSortBody(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = db_mod.takeLastSortRejectionDiagnostic() orelse db_mod.SortRejectionDiagnostic{};
    const public_rejection = query_contract.publicExactSortRejection(diagnostic.reason, diagnostic.detail);
    return try std.json.Stringify.valueAlloc(alloc, struct {
        @"error": []const u8 = "unsupported_exact_sort",
        message: []const u8 = "exact sort is unsupported for this query",
        reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
        status: u16 = 422,
    }{
        .reason = public_rejection.reason,
        .sort_rejection_reason = public_rejection.reason,
        .sort_rejection_detail = public_rejection.detail,
        .sort_rejection_field = diagnostic.field,
    }, .{});
}

pub fn graphMetricGlobalMaterializationRequiredBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .code = "graph_metric_global_materialization_required",
        .message = "graph metric scoring is unavailable for multi-shard tables until a globally coordinated metric snapshot is published",
        .retryable = false,
    }, .{});
}

pub fn graphMetricPersonalizationUnsupportedBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .code = "graph_metric_personalization_unsupported",
        .message = "seeded graph metric reads require a distributed graph computation that is not available for this query",
        .retryable = false,
    }, .{});
}

pub fn graphMetricMaterializationRejectedBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .code = "graph_metric_materialization_rejected",
        .message = "graph metric materialization exceeded the serverless work budget; narrow the graph or metric edge filter, then update the metric configuration to rebuild",
        .reason = "build_budget_exceeded",
        .retryable = false,
    }, .{});
}

pub fn graphMetricFeatureNotEnabledBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .code = "graph_metric_feature_not_enabled",
        .message = "graph metric publication is not enabled for this serverless deployment; an operator must complete the manifest writer rollout before graph metric queries or full_index synchronization can be used",
        .retryable = false,
    }, .{});
}

pub fn graphMetricMaterializationRejectedBodyWithContext(
    alloc: std.mem.Allocator,
    graph_index_name: []const u8,
    metric_name: []const u8,
    materializer_fingerprint: u64,
) ![]u8 {
    const policy = try std.fmt.allocPrint(alloc, "{x:0>16}", .{materializer_fingerprint});
    defer alloc.free(policy);
    const message = try std.fmt.allocPrint(
        alloc,
        "graph metric '{s}' on index '{s}' exceeded the current serverless materialization policy; narrow the graph or edge filter, or change the metric configuration to rebuild",
        .{ metric_name, graph_index_name },
    );
    defer alloc.free(message);
    return try std.json.Stringify.valueAlloc(alloc, .{
        .code = "graph_metric_materialization_rejected",
        .message = message,
        .reason = "build_budget_exceeded",
        .retryable = false,
        .graph_index_name = graph_index_name,
        .metric_name = metric_name,
        .materializer_fingerprint = policy,
    }, .{});
}

test "multi-shard graph metric rejection is actionable and non-retryable" {
    const encoded = try graphMetricGlobalMaterializationRequiredBody(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    const parsed = try std.json.parseFromSlice(struct {
        code: []const u8,
        message: []const u8,
        retryable: bool,
    }, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("graph_metric_global_materialization_required", parsed.value.code);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.message, "globally coordinated metric snapshot") != null);
    try std.testing.expect(!parsed.value.retryable);
}

test "serverless graph metric build-budget rejection is actionable and non-retryable" {
    const encoded = try graphMetricMaterializationRejectedBody(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    const parsed = try std.json.parseFromSlice(struct {
        code: []const u8,
        message: []const u8,
        reason: []const u8,
        retryable: bool,
    }, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("graph_metric_materialization_rejected", parsed.value.code);
    try std.testing.expectEqualStrings("build_budget_exceeded", parsed.value.reason);
    try std.testing.expect(!parsed.value.retryable);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.message, "narrow the graph") != null);

    const contextual = try graphMetricMaterializationRejectedBodyWithContext(std.testing.allocator, "graph_idx", "pagerank", 0x1234);
    defer std.testing.allocator.free(contextual);
    const contextual_parsed = try std.json.parseFromSlice(struct {
        graph_index_name: []const u8,
        metric_name: []const u8,
        materializer_fingerprint: []const u8,
    }, std.testing.allocator, contextual, .{ .ignore_unknown_fields = true });
    defer contextual_parsed.deinit();
    try std.testing.expectEqualStrings("graph_idx", contextual_parsed.value.graph_index_name);
    try std.testing.expectEqualStrings("pagerank", contextual_parsed.value.metric_name);
    try std.testing.expectEqualStrings("0000000000001234", contextual_parsed.value.materializer_fingerprint);
}

test "serverless graph metric rollout rejection is explicit and non-retryable" {
    const encoded = try graphMetricFeatureNotEnabledBody(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    const parsed = try std.json.parseFromSlice(struct {
        code: []const u8,
        message: []const u8,
        retryable: bool,
    }, std.testing.allocator, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("graph_metric_feature_not_enabled", parsed.value.code);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.message, "manifest writer rollout") != null);
    try std.testing.expect(!parsed.value.retryable);
}

test "public table query maps multi-shard graph metric rejection" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            return error.GraphMetricGlobalMaterializationRequired;
        }
    };

    var response = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"graph_metric":{"index":"graph_idx","metric":"pagerank"}}
    , null, Backend.iface());
    defer response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), response.status);
    try std.testing.expect(response.json);

    const parsed = try std.json.parseFromSlice(struct {
        code: []const u8,
        message: []const u8,
        retryable: bool,
    }, std.testing.allocator, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("graph_metric_global_materialization_required", parsed.value.code);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.message, "globally coordinated metric snapshot") != null);
    try std.testing.expect(!parsed.value.retryable);
}

fn queryCandidateBudgetExceededBody(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = db_mod.takeLastSortRejectionDiagnostic() orelse db_mod.SortRejectionDiagnostic{
        .reason = "candidate_budget_exceeded",
        .detail = "candidate_budget_exceeded",
    };
    const public_rejection = query_contract.publicExactSortRejection(diagnostic.reason, diagnostic.detail);
    return try std.json.Stringify.valueAlloc(alloc, struct {
        @"error": []const u8 = "query_candidate_budget_exceeded",
        message: []const u8 = "query candidate budget exceeded",
        reason: []const u8,
        budget_rejection_reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
        status: u16 = 422,
    }{
        .reason = public_rejection.reason,
        .budget_rejection_reason = diagnostic.detail,
        .sort_rejection_reason = public_rejection.reason,
        .sort_rejection_detail = public_rejection.detail,
        .sort_rejection_field = diagnostic.field,
    }, .{});
}

pub fn graphWorkBudgetExceededBody(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = graph_work_budget_diagnostic.take() orelse graph_work_budget_diagnostic.Diagnostic{
        .operation = "$request",
        .mode = "graph_queries",
        .dimension = .explored_edges,
        .maximum = graph_pattern_mod.default_max_explored_edges,
    };
    const dimension = graph_work_budget_diagnostic.dimensionName(diagnostic.dimension);
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_work_budget_exceeded",
        .message = "exact graph execution exceeded its bounded work budget",
        .retryable = false,
        .operation = diagnostic.operation,
        .mode = diagnostic.mode,
        .dimension = dimension,
        .maximum = diagnostic.maximum,
        .remediation = "narrow the operation's anchor/filter, reduce path breadth or depth, or split the query",
    }, .{});
}

pub fn graphMetricQueryBudgetExceededBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_metric_query_budget_exceeded",
        .message = "graph metric reads exceeded the request-wide I/O or memory budget",
        .retryable = false,
        .remediation = "request fewer graph metrics or candidates, reduce graph result breadth, or split the query",
    }, .{});
}

pub fn graphPathWeightDomainErrorBody(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = graph_path_weight_diagnostic.take() orelse
        return error.MissingGraphPathWeightDiagnostic;
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_path_weight_domain_error",
        .message = "an edge weight or accumulated path score is outside the path algorithm's exact numeric domain",
        .retryable = false,
        .operation = diagnostic.operation,
        .objective = @tagName(diagnostic.objective),
        .violation = @tagName(diagnostic.violation),
        .remediation = "normalize edge weights or select a compatible path weight mode",
    }, .{});
}

test "graph path weight error body fails closed without its diagnostic" {
    var storage: graph_path_weight_diagnostic.Storage = .{};
    const binding = graph_path_weight_diagnostic.bind(&storage);
    defer binding.deinit();
    graph_path_weight_diagnostic.reset();
    try std.testing.expectError(
        error.MissingGraphPathWeightDiagnostic,
        graphPathWeightDomainErrorBody(std.testing.allocator),
    );
}

pub fn graphDistinctBudgetExceededBody(alloc: std.mem.Allocator) ![]u8 {
    const diagnostic = graph_distinct_budget_diagnostic.take() orelse
        return error.MissingGraphDistinctBudgetDiagnostic;
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_distinct_budget_exceeded",
        .message = "exact graph distinct aggregation exceeded its request budget",
        .retryable = false,
        .operation = diagnostic.operation,
        .dimension = graph_distinct_budget_diagnostic.dimensionName(diagnostic.dimension),
        .maximum = diagnostic.maximum,
        .remediation = "narrow match.anchor, reduce matching cardinality, split the query, or remove distinct",
    }, .{});
}

pub fn graphAnchorFilterRequiresIndexBody(alloc: std.mem.Allocator) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_anchor_filter_requires_index",
        .message = "exact graph anchor enumeration requires native index coverage for stored-field and authorization filters; ids-only filters use the primary identity index",
        .retryable = false,
    }, .{});
}

const GraphQueryUnsupportedDiagnostic = struct {
    operation: []const u8 = "$request",
    feature: []const u8 = "graph_queries",
    reason: []const u8 = "unsupported_mode",
};

pub fn graphQueryUnsupportedBody(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    var parsed = ant_json.parseFromSlice(std.json.Value, alloc, body, .{}) catch null;
    defer if (parsed) |*value| value.deinit();
    var diagnostic = if (parsed) |value| graphQueryUnsupportedDiagnostic(value.value) else GraphQueryUnsupportedDiagnostic{};
    if (graph_query_diagnostic.take()) |recorded| {
        diagnostic = .{
            .operation = recorded.operation,
            .feature = recorded.feature,
            .reason = @tagName(recorded.reason),
        };
    }
    return try graphQueryUnsupportedBodyForDiagnostic(alloc, diagnostic);
}

pub fn graphQueryCapabilityUnsupportedBody(
    alloc: std.mem.Allocator,
    body: []const u8,
    reason: ?[]const u8,
) ![]u8 {
    var parsed = ant_json.parseFromSlice(std.json.Value, alloc, body, .{}) catch null;
    defer if (parsed) |*value| value.deinit();
    var diagnostic = if (parsed) |value| graphQueryUnsupportedDiagnostic(value.value) else GraphQueryUnsupportedDiagnostic{};
    if (reason) |value| {
        if (graph_query_diagnostic.take()) |recorded| {
            if (std.mem.eql(u8, value, @tagName(recorded.reason))) {
                diagnostic = .{
                    .operation = recorded.operation,
                    .feature = recorded.feature,
                    .reason = value,
                };
            } else {
                diagnostic.reason = value;
            }
        } else {
            diagnostic.reason = value;
        }
    }
    return try graphQueryUnsupportedBodyForDiagnostic(alloc, diagnostic);
}

fn graphQueryUnsupportedBodyForDiagnostic(
    alloc: std.mem.Allocator,
    diagnostic: GraphQueryUnsupportedDiagnostic,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_query_unsupported",
        .message = graphQueryUnsupportedMessage(diagnostic.reason),
        .retryable = false,
        .operation = diagnostic.operation,
        .feature = diagnostic.feature,
        .reason = diagnostic.reason,
    }, .{});
}

fn graphQueryUnsupportedMessage(reason: []const u8) []const u8 {
    if (std.mem.eql(u8, reason, "qualified_multi_hop_match_not_supported"))
        return "this qualified multi-hop MATCH plan cannot run in one query. Split at the table boundary and start the next traversal with table-qualified identities";
    if (std.mem.eql(u8, reason, "qualified_start_identity_required"))
        return "incoming traversal on a cross-table resolver graph requires start.identities with an explicit table and key; bare keys name source-table documents";
    if (std.mem.eql(u8, reason, "deduplicate_nodes_must_be_true"))
        return "coordinator graph traversal requires deduplicate_nodes=true; use one traversal per seed with include_paths=true to retain seed provenance";
    if (std.mem.eql(u8, reason, "expand_strategy_not_supported"))
        return "expand_strategy is a legacy graph_searches result-merging control; remove it when using graph_queries and consume the named typed graph_results directly";
    if (std.mem.eql(u8, reason, "legacy_graph_searches_not_supported"))
        return "use named operations under graph_queries; graph_searches was removed in v0.4";
    if (std.mem.eql(u8, reason, "request_control_not_supported"))
        return "this request control cannot be combined with exact graph execution in this runtime; remove the field or run the graph query separately";
    if (std.mem.eql(u8, reason, "external_alias_document_filter_not_supported"))
        return "this runtime snapshot cannot evaluate stored-document filters on aliases outside the queried table; remove that alias filter or use coordinator-backed execution";
    if (std.mem.eql(u8, reason, "external_alias_source_not_supported"))
        return "this runtime snapshot cannot expand relationships from an alias outside the queried table; use coordinator-backed execution or express table boundaries as terminal aliases";
    if (std.mem.eql(u8, reason, "reverse_variable_path_not_supported"))
        return "exact execution cannot prove a planner-required reverse variable-length expansion; use explicit single-hop relationships at table boundaries";
    return "this graph query mode is not supported by exact public execution; use graph_queries with outgoing, deduplicated traversal semantics";
}

fn graphQueryUnsupportedDiagnostic(root: std.json.Value) GraphQueryUnsupportedDiagnostic {
    if (root != .object) return .{};
    if (root.object.get("expand_strategy")) |value| {
        if (value != .null) return .{
            .feature = "expand_strategy",
            .reason = "expand_strategy_not_supported",
        };
    }
    if (root.object.get("graph_queries")) |queries| {
        if (queries == .object) return canonicalGraphUnsupportedDiagnostic(queries.object);
    }
    if (root.object.contains("graph_searches")) return .{ .feature = "graph_searches", .reason = "legacy_graph_searches_not_supported" };
    return .{};
}

fn canonicalGraphUnsupportedDiagnostic(queries: std.json.ObjectMap) GraphQueryUnsupportedDiagnostic {
    var fallback: ?GraphQueryUnsupportedDiagnostic = null;
    var it = queries.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .object) continue;
        const operation_name = entry.key_ptr.*;
        const value = entry.value_ptr.object;
        const mode = canonicalGraphMode(value) orelse "unknown";
        if (fallback == null) fallback = .{ .operation = operation_name, .feature = mode };
        const params = value.get(mode) orelse continue;
        if (params != .object) continue;
        if (std.mem.eql(u8, mode, "traverse") and jsonBool(params.object, "deduplicate_nodes") == false) {
            return .{
                .operation = operation_name,
                .feature = mode,
                .reason = "deduplicate_nodes_must_be_true",
            };
        }
        if (jsonString(params.object, "direction")) |direction| {
            if (!std.mem.eql(u8, direction, "out")) return .{
                .operation = operation_name,
                .feature = mode,
                .reason = "direction_must_be_out",
            };
        }
        if (params.object.get("start")) |selector| {
            if (selectorRefUnsupported(selector)) return .{
                .operation = operation_name,
                .feature = mode,
                .reason = "start_selector_not_supported",
            };
        }
    }
    return fallback orelse .{};
}

fn canonicalGraphMode(value: std.json.ObjectMap) ?[]const u8 {
    inline for ([_][]const u8{ "match", "traverse", "shortest_path", "k_shortest_paths" }) |mode| {
        if (value.get(mode) != null) return mode;
    }
    return null;
}

fn jsonString(value: std.json.ObjectMap, key: []const u8) ?[]const u8 {
    const item = value.get(key) orelse return null;
    return if (item == .string) item.string else null;
}

fn jsonBool(value: std.json.ObjectMap, key: []const u8) ?bool {
    const item = value.get(key) orelse return null;
    return if (item == .bool) item.bool else null;
}

fn selectorRefUnsupported(selector: std.json.Value) bool {
    if (selector != .object) return false;
    const result_ref = jsonString(selector.object, "result_ref") orelse return false;
    if (std.mem.eql(u8, result_ref, "$query_results")) return false;
    return !std.mem.startsWith(u8, result_ref, "$graph_results.") or result_ref.len == "$graph_results.".len;
}

fn graphMatchOperationCountFromBody(alloc: std.mem.Allocator, body: []const u8) usize {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, body, .{}) catch return graph_query_mod.max_match_queries_per_request + 1;
    defer parsed.deinit();
    if (parsed.value != .object) return graph_query_mod.max_match_queries_per_request + 1;
    if (parsed.value.object.get("graph_queries")) |queries| {
        if (queries != .object) return graph_query_mod.max_match_queries_per_request + 1;
        var count: usize = 0;
        var it = queries.object.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.* == .object and entry.value_ptr.object.get("match") != null) count += 1;
        }
        return count;
    }
    return graph_query_mod.max_match_queries_per_request + 1;
}

pub fn graphMatchOperationLimitExceededBody(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .status = @as(u16, 422),
        .@"error" = "graph_match_operation_limit_exceeded",
        .message = "too many named MATCH operations; put multiple aggregates over one pattern in the same MATCH return object",
        .retryable = false,
        .maximum = graph_query_mod.max_match_queries_per_request,
        .actual = graphMatchOperationCountFromBody(alloc, body),
    }, .{});
}

pub fn handleTableBatch(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    body: []const u8,
    api: TableApi,
) !OwnedResponse {
    var public_request = @import("antfly_local_sources").api_batch.parseBatchRequest(alloc, body) catch |err| {
        switch (err) {
            error.ValueTooLong => return .{ .status = 413, .body = try alloc.dupe(u8, "value too large") },
            error.InvalidBatchRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid batch request") },
            else => return err,
        }
    };
    var batch_req = batch_api.takePublic(alloc, &public_request) catch |err| {
        public_request.deinit(alloc);
        return err;
    };
    defer batch_req.deinit(alloc);

    return executeOwnedTableBatch(alloc, table_name, batch_req, api);
}

pub fn handleRelationalRowsMutation(alloc: std.mem.Allocator, table_name: []const u8, body: []const u8, api: TableApi) !OwnedResponse {
    var parsed = record_reader.parseFromSlice(@import("antfly_metadata_openapi").types.RelationalRowMutationRequest, alloc, body, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"invalid relational mutation request\"}"), .json = true },
    };
    defer parsed.deinit();
    return handleTypedRelationalRowsMutation(alloc, table_name, parsed.value, api);
}

/// Native callers share the exact public ownership/coordinator/outcome path
/// without serializing and reparsing a request envelope.
pub fn handleTypedRelationalRowsMutation(alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_metadata_openapi").types.RelationalRowMutationRequest, api: TableApi) !OwnedResponse {
    var req = @import("relational_rows.zig").prepareMutation(alloc, request) catch |err| switch (err) {
        error.InvalidBatchRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"invalid relational mutation request\"}"), .json = true },
        else => return err,
    };
    defer req.deinit(alloc);
    var response = try executeOwnedTableBatch(alloc, table_name, req, api);
    errdefer response.deinit(alloc);
    if (response.status >= 400 and !response.json) {
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .@"error" = response.body }, .{});
        alloc.free(response.body);
        response.body = encoded;
        response.json = true;
    }
    return response;
}

pub fn handleRelationalConstraintRetry(alloc: std.mem.Allocator, table_name: []const u8, body: []const u8, api: TableApi) !OwnedResponse {
    var parsed = record_reader.parseFromSlice(struct { schema_version: u32 }, alloc, body, .{}) catch
        return .{ .status = 400, .json = true, .body = try alloc.dupe(u8, "{\"error\":\"schema_version is required\"}") };
    defer parsed.deinit();
    return executeRelationalLifecycle(alloc, table_name, parsed.value.schema_version, api);
}

pub fn handleRelationalConstraintRetirement(alloc: std.mem.Allocator, table_name: []const u8, body: []const u8, api: TableApi) !OwnedResponse {
    // The generated public contract owns these fields. Preserve target_schema
    // as exact JSON here: generated optional/default normalization must not
    // turn an omitted property into a new property in subtract-only DDL.
    var parsed = record_reader.parseFromSlice(struct { schema_version: u32, target_schema: ?std.json.Value = null, drop: bool = false }, alloc, body, .{ .allocate = .alloc_always, .parse_numbers = false }) catch
        return .{ .status = 400, .json = true, .body = try alloc.dupe(u8, "{\"error\":\"invalid retirement request\"}") };
    defer parsed.deinit();
    if (parsed.value.drop == (parsed.value.target_schema != null)) return .{ .status = 400, .json = true, .body = try alloc.dupe(u8, "{\"error\":\"provide target_schema or drop=true, and schema_version\"}") };
    const target = if (parsed.value.target_schema) |value| try std.json.Stringify.valueAlloc(alloc, value, .{}) else null;
    defer if (target) |bytes| alloc.free(bytes);
    var operation_api = api;
    operation_api.request.relational_retirement_target = target;
    operation_api.request.relational_retirement_drop = parsed.value.drop;
    return executeRelationalLifecycle(alloc, table_name, parsed.value.schema_version, operation_api);
}

fn executeRelationalLifecycle(alloc: std.mem.Allocator, table_name: []const u8, schema_version: u32, api: TableApi) !OwnedResponse {
    // Retry is idempotent per owner. A failure after partial progress can be
    // safely retried; ordinary row writes never gain repair authority.
    api.executeTableBatch(alloc, table_name, .{ .relational_schema_version = schema_version }) catch |err| {
        const status: u16 = switch (err) {
            error.NotFound => 404,
            error.Forbidden => 403,
            error.InvalidBatchRequest => 400,
            error.Conflict => 409,
            error.Canceled, error.DeadlineExceeded => return err,
            else => 503,
        };
        return .{ .status = status, .json = true, .body = try std.json.Stringify.valueAlloc(alloc, .{ .@"error" = @errorName(err) }, .{}) };
    };
    return .{ .status = 202, .json = true, .body = try alloc.dupe(u8, "{\"status\":\"accepted\"}") };
}

/// Internal typed callers retain their request buffers for this synchronous
/// call. In particular SQL predicate-only fences must not become deletes.
pub fn handleNativeTableBatch(alloc: std.mem.Allocator, table_name: []const u8, req: db_mod.types.BatchRequest, api: TableApi) !OwnedResponse {
    return executeOwnedTableBatch(alloc, table_name, .{ .req = req, .writes = @constCast(req.writes), .deletes = @constCast(req.deletes) }, api);
}

/// Receives a write's per-item seed outcomes from the proposing Raft leader
/// (`SeedReportSink`, #1791): the JSON array of the leader's preparation
/// packet, kept as the response's `seeds`.
pub const SeedCollector = struct {
    alloc: std.mem.Allocator,
    json: ?[]u8 = null,

    pub fn sink(self: *SeedCollector) @import("antfly_local_sources").storage_db_types.SeedReportSink {
        return .{ .ptr = self, .report = report };
    }

    fn report(ptr: *anyopaque, seeds_json: []const u8) void {
        const self: *SeedCollector = @ptrCast(@alignCast(ptr));
        if (self.json != null) return;
        self.json = self.alloc.dupe(u8, seeds_json) catch null;
    }

    pub fn deinit(self: *SeedCollector) void {
        if (self.json) |bytes| self.alloc.free(bytes);
        self.json = null;
    }

    /// `body` (a JSON object) with `"seeds": <collected>` appended; takes
    /// ownership of `body`.
    pub fn spliceAlloc(self: *const SeedCollector, alloc: std.mem.Allocator, body: []u8) ![]u8 {
        const seeds = self.json orelse return body;
        defer alloc.free(body);
        const end = std.mem.lastIndexOfScalar(u8, body, '}') orelse return error.InvalidResponse;
        const separator: []const u8 = if (std.mem.trim(u8, body[0..end], " \t\r\n").len > 1) "," else "";
        return std.mem.concat(alloc, u8, &.{ body[0..end], separator, "\"seeds\":", seeds, body[end..] });
    }
};

test "seed collector splices leader outcomes into a batch response" {
    const alloc = std.testing.allocator;
    var collector = SeedCollector{ .alloc = alloc };
    defer collector.deinit();
    const sink = collector.sink();
    sink.report(sink.ptr, "[{\"key\":\"a\",\"name\":\"s\",\"outcome\":\"accepted\"}]");
    // Only the first report counts.
    sink.report(sink.ptr, "[]");
    const body = try collector.spliceAlloc(alloc, try alloc.dupe(u8, "{\"status\":\"committed\",\"inserted\":1}"));
    defer alloc.free(body);
    try std.testing.expectEqualStrings("{\"status\":\"committed\",\"inserted\":1,\"seeds\":[{\"key\":\"a\",\"name\":\"s\",\"outcome\":\"accepted\"}]}", body);
    var empty = SeedCollector{ .alloc = alloc };
    const unchanged = try empty.spliceAlloc(alloc, try alloc.dupe(u8, "{}"));
    defer alloc.free(unchanged);
    try std.testing.expectEqualStrings("{}", unchanged);
}

fn batchFailureForRequest(request: operation.RequestContext, failure: TableApi.ExecuteBatchError) TableApi.ExecuteBatchError {
    if (request.batch_identity == null) return failure;
    // The dispatch evidence is local to this attempt. A previous gateway
    // may already have committed the same key and lost its reply. Direct
    // the caller to recover that receipt using the unchanged request.
    return switch (failure) {
        error.WriteDefinitelyAbortedUnavailable, error.WriteOutcomeUnknown => error.OutcomeUnknown,
        else => failure,
    };
}

fn executeOwnedTableBatch(alloc: std.mem.Allocator, table_name: []const u8, batch_req: batch_api.OwnedBatchRequest, api: TableApi) !OwnedResponse {
    // The proposing leader reports per-item seed outcomes through this
    // process-local sink; writes without a seed packet report none.
    var seed_collector = SeedCollector{ .alloc = alloc };
    defer seed_collector.deinit();
    var execute_req = batch_req.req;
    execute_req.seed_report = seed_collector.sink();
    var receipt: ?db_mod.types.StatementMinimum = null;
    var failure: operation.BatchFailure = .{};
    var caller = api;
    caller.request.batch_failure = &failure;
    if (execute_req.sync_level == .propose) caller.request.batch_decision = &receipt;
    caller.executeTableBatch(alloc, table_name, execute_req) catch |err| switch (batchFailureForRequest(api.request, err)) {
        error.RelationalIndexKeyTooLarge => return .{ .status = 413, .json = true, .body = try alloc.dupe(u8, "{\"error\":\"RelationalIndexKeyTooLarge\",\"message\":\"encoded relational index keys, including the document ID, must not exceed 1048576 bytes\"}") },
        error.Forbidden => return .{ .status = 403, .body = try alloc.dupe(u8, "write permission required for every table affected by this mutation") },
        error.IdentifiedReceiptAbsent => return .{ .status = 503, .json = true, .body = try alloc.dupe(u8, "{\"error\":\"mutation is not continuously replicated while HA is active\",\"code\":\"ha_mutation_not_replicated\",\"surface\":\"document_batch\"}") },
        error.IdentifiedBatchUnsupported => return .{ .status = 400, .body = try alloc.dupe(u8, "Idempotency-Key requires a single document shard with idempotent writes enabled and sync_level=write") },
        error.RequestConflict => return .{ .status = 409, .body = try alloc.dupe(u8, "Idempotency-Key was already used for a different batch") },
        error.RequestExpired => return .{ .status = 410, .body = try alloc.dupe(u8, "windowed Idempotency-Key expired") },
        error.WrongRequestScope, error.RequestFromFuture => return .{ .status = 409, .body = try alloc.dupe(u8, "windowed Idempotency-Key does not match the current shard history") },
        error.IdentifiedGraphIndexRemoved => return .{
            .status = 409,
            .json = true,
            .body = try alloc.dupe(u8, "{\"code\":\"graph_index_removed\",\"message\":\"The DAG index was removed before the write was admitted. This Idempotency-Key is closed.\",\"retryable\":false}"),
        },
        error.InvalidBatchRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid batch request") },
        error.UnsupportedCommitRequirement => return .{ .status = 400, .body = try alloc.dupe(u8, "unsupported commit_requires on this mutation surface") },
        error.UnsupportedSyncLevel => return .{ .status = 400, .body = try alloc.dupe(u8, "unsupported sync_level") },
        error.GraphCycle, error.GraphConstraintCapacity, error.GraphConstraintNotReady => return .{
            .status = if (err == error.GraphCycle) 409 else 503,
            .json = true,
            .body = try std.json.Stringify.valueAlloc(alloc, .{
                .code = switch (err) {
                    error.GraphCycle => "graph_cycle",
                    error.GraphConstraintCapacity => "graph_constraint_capacity",
                    else => "graph_constraint_not_ready",
                },
                .retryable = err != error.GraphCycle,
            }, .{}),
        },
        error.GraphMetricFeatureNotEnabled => return .{
            .status = 422,
            .body = try graphMetricFeatureNotEnabledBody(alloc),
            .json = true,
        },
        error.GraphMetricMaterializationRejected => return .{
            .status = 422,
            .body = try graphMetricMaterializationRejectedBody(alloc),
            .json = true,
        },
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "batch transaction conflicted") },
        error.IntegrityTopologyBusy => return .{
            .status = 409,
            .body = try alloc.dupe(u8, "{\"code\":\"integrity_topology_busy\",\"message\":\"table integrity topology is changing; retry this batch after publication\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.UniqueConstraintViolation, error.TemporalOverlapViolation, error.TemporalEmptyRange, error.RelationalCheckViolation, error.ForeignKeyParentMissing, error.ForeignKeyReferenced, error.ForeignKeyMatchFullViolation => return .{
            .status = 409,
            .json = true,
            .body = try std.json.Stringify.valueAlloc(alloc, .{ .@"error" = @errorName(err) }, .{}),
        },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.StorageDescriptorPressure => return .{
            .status = 503,
            .json = true,
            .body = try alloc.dupe(u8, "{\"error\":\"storage_descriptor_pressure\",\"message\":\"Storage file descriptors are exhausted. Reduce concurrent storage work and check RLIMIT_NOFILE and system file limits; see the production open-file limit guidance.\"}"),
            .retry_after_seconds = 1,
        },
        error.Backpressured => return .{
            .status = 429,
            .body = try alloc.dupe(u8, "{\"code\":\"table_backpressured\",\"message\":\"write capacity is temporarily exhausted\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.DenseRepairBackpressure => return .{
            .status = 429,
            .body = try alloc.dupe(u8, "{\"code\":\"dense_repair_backpressure\",\"message\":\"writes are temporarily limited while a dense index rebuild catches up\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.Unavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "maintenance routes unavailable on query-only runtime") },
        error.WriteUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "write unavailable") },
        error.WritePrecommitReadUnavailable => return precommitReadUnavailable(alloc, .integrity),
        error.ConstraintActivationUnavailable => return .{
            .status = 503,
            .body = try alloc.dupe(u8, "{\"code\":\"constraint_activation_pending\",\"message\":\"constraint activation is not ready; no mutation was admitted\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.TransactionPrepareAbortedRowPolicyDenied => return .{
            .status = 403,
            .body = try alloc.dupe(u8, "{\"status\":\"aborted\",\"error\":\"row_policy_denied\",\"code\":\"row_policy_denied\",\"message\":\"Row policy denied the write.\",\"retryable\":false}"),
            .json = true,
        },
        error.WriteDefinitelyAbortedUnavailable => return .{
            .status = 503,
            .body = try alloc.dupe(u8, "{\"status\":\"aborted\",\"error\":\"transaction_precommit_aborted\",\"code\":\"transaction_precommit_aborted\",\"message\":\"The transaction did not commit. Retrying the batch is safe.\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.HAWriteDurabilityPending => return .{
            .status = 503,
            .body = try alloc.dupe(u8, "write committed locally; standby durability acknowledgment pending"),
        },
        error.OutcomeUnknown => return if (api.request.batch_identity != null) .{
            .status = 409,
            .body = try alloc.dupe(u8, "{\"code\":\"transaction_outcome_unknown\",\"message\":\"The transaction outcome is unknown. Retry the same batch with the same Idempotency-Key.\",\"retryable\":true}"),
            .json = true,
        } else .{
            // An ambiguous commit is a stable, non-retryable application
            // outcome, not an internal server failure. Include the immutable
            // transaction identity for logs/support and reconciliation.
            .status = 409,
            .body = if (failure.transaction_id) |txn_id| try std.json.Stringify.valueAlloc(alloc, .{
                .code = "transaction_outcome_unknown",
                .message = "transaction outcome is unknown; do not replay this stateless batch because it may already have committed",
                .retryable = false,
                .transaction_id = txn_id[0..],
                .recovery = "use an explicit transaction session for client-retryable commits",
            }, .{}) else try std.json.Stringify.valueAlloc(alloc, .{
                .code = "transaction_outcome_unknown",
                .message = "transaction outcome is unknown; do not replay this stateless batch because it may already have committed",
                .retryable = false,
                .recovery = "use an explicit transaction session for client-retryable commits",
            }, .{}),
            .json = true,
        },
        error.CommittedPending => {
            var pending = batch_req.resultWithStatus("committed_pending");
            // Encoding a hint must never turn a known commit into a retry.
            if (receipt) |floor| pending.revision_token = query_contract.encodeStatementRevision(alloc, table_name, floor) catch null;
            defer if (pending.revision_token) |token| alloc.free(token);
            return .{ .status = 202, .body = try batch_api.encodeBatchResponse(alloc, pending), .json = true };
        },
        error.CommittedRepairRequired => return .{
            .status = 202,
            .body = try batch_api.encodeBatchResponse(alloc, batch_req.resultWithStatus("committed_repair_required")),
            .json = true,
        },
        error.CommittedGraphMetricMaterializationRejected => return .{
            .status = 202,
            .body = try batch_api.encodeBatchResponse(alloc, batch_req.resultWithFailure(.{
                .code = "graph_metric_materialization_rejected",
                .message = "graph metric materialization exceeded the serverless work budget; narrow the graph or metric edge filter, then update the metric configuration to rebuild",
                .reason = "build_budget_exceeded",
                .retryable = false,
            })),
            .json = true,
        },
        // Do not use a retryable 5xx: clients must reconcile an ambiguous
        // commit result instead of blindly replaying non-idempotent transforms.
        error.WriteOutcomeUnknown => return .{ .status = 409, .body = try alloc.dupe(u8, "write outcome unknown") },
        error.DocIdentityUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "doc identity unavailable") },
        error.ExternalLakeReadOnly => return .{ .status = 400, .body = try alloc.dupe(u8, "external lake tables are read-only") },
        error.MaterializedViewReadOnly => return .{ .status = 400, .body = try alloc.dupe(u8, "materialized views are read-only; use REFRESH MATERIALIZED VIEW") },
        error.HAReadOnlyStandby => return .{ .status = 409, .body = try alloc.dupe(u8, "standby is read-only") },
        error.HAPromotedStandbyRequiresPrimaryOpen => return .{ .status = 409, .body = try alloc.dupe(u8, "promoted standby requires primary open") },
        error.HAFencedPrimary => return .{ .status = 409, .body = try alloc.dupe(u8, "fenced primary rejects writes") },
        error.Canceled => return error.Canceled,
        error.DeadlineExceeded => return error.DeadlineExceeded,
        error.InternalFailure => {
            const error_name = failure.error_name orelse @errorName(error.InternalFailure);
            return .{
                .status = 500,
                .body = try std.json.Stringify.valueAlloc(alloc, .{
                    .@"error" = error_name,
                    .message = "batch failed",
                }, .{}),
                .json = true,
            };
        },
    };

    var completed = batch_req.result();
    if (receipt) |floor| completed.revision_token = query_contract.encodeStatementRevision(alloc, table_name, floor) catch null;
    defer if (completed.revision_token) |token| alloc.free(token);
    return .{
        .status = 201,
        .body = try seed_collector.spliceAlloc(alloc, try batch_api.encodeBatchResponse(alloc, completed)),
        .json = true,
    };
}

pub fn handleTableQueryRequest(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    raw_body: []const u8,
    row_filter_json: ?[]const u8,
    api: TableApi,
) !OwnedResponse {
    var diagnostic_context: query_request_diagnostics.Context = .{};
    const diagnostic_scope = query_request_diagnostics.Scope.init(&diagnostic_context);
    defer diagnostic_scope.deinit();

    if (try bodyHasInternalShardQueryFields(alloc, raw_body)) {
        std.log.warn("public table query rejected internal fields table={s}", .{table_name});
        return .{ .status = 400, .body = try alloc.dupe(u8, "invalid query request") };
    }
    // Lower stage keys after the raw internal-field check: lowering emits
    // the wire fields for per-list `k` and several text lists.
    const shaped_body = query_contract.lowerPublicQueryShapeAlloc(alloc, raw_body) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.UnsupportedQueryRequest => return .{ .status = 422, .body = try alloc.dupe(u8, "unsupported query request") },
        error.InvalidQueryRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid query request") },
    };
    defer if (shaped_body) |owned| alloc.free(owned);
    const body = shaped_body orelse raw_body;

    db_mod.resetLastSortRejectionDiagnostic();
    query_request_diagnostics.reset();
    query_contract.validatePublicQuerySortTupleContract(alloc, body) catch |err| switch (err) {
        error.InvalidQueryRequest => {
            std.log.warn("public table query invalid exact sort table={s} err={}", .{ table_name, err });
            return .{ .status = 422, .body = try unsupportedExactSortBody(alloc), .json = true };
        },
        error.OutOfMemory => return error.OutOfMemory,
    };
    const response_body = api.executeTableQueryRequest(alloc, table_name, body, row_filter_json) catch |err| {
        switch (err) {
            error.RowPolicyAuthenticationRequired => return .{ .status = 403, .body = try alloc.dupe(u8, "row policy authentication required") },
            error.RowPolicyCatalogChanged => return .{ .status = 409, .body = try alloc.dupe(u8, "row policy publication changed") },
            error.RowPolicyUnsupported => return .{ .status = 409, .body = try alloc.dupe(u8, "row policy does not support this query") },
            error.RowPolicyAuthorityUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "row policy authority unavailable") },
            error.InvalidQueryRequest => {
                if (db_mod.peekLastSortRejectionDiagnostic() != null) {
                    std.log.warn("public table query invalid exact sort table={s} err={}", .{ table_name, err });
                    return .{ .status = 422, .body = try unsupportedExactSortBody(alloc), .json = true };
                }
                std.log.err("public table query invalid table={s} err={}", .{ table_name, err });
                if (try query_request_diagnostics.validationErrorBodyForRequest(alloc, table_name, body)) |error_body| return .{
                    .status = 400,
                    .body = error_body,
                    .json = true,
                };
                return .{ .status = 400, .body = try alloc.dupe(u8, "invalid query request") };
            },
            error.InvalidFilterQueryRequest => return publicFilterQueryErrorResponse(
                alloc,
                body,
                "filter_query",
                .invalid,
            ),
            error.InvalidExclusionQueryRequest => return publicFilterQueryErrorResponse(
                alloc,
                body,
                "exclusion_query",
                .invalid,
            ),
            error.UnsupportedNodeFilterQuery => return .{
                .status = 400,
                .body = try alloc.dupe(u8, "unsupported graph node_filter.filter_query"),
            },
            error.UnsupportedFilterQueryRequest => return publicFilterQueryErrorResponse(
                alloc,
                body,
                "filter_query",
                .unsupported,
            ),
            error.UnsupportedExclusionQueryRequest => return publicFilterQueryErrorResponse(
                alloc,
                body,
                "exclusion_query",
                .unsupported,
            ),
            error.UnsupportedQueryRequest => return .{
                .status = 422,
                .body = (try unsupportedMatchBody(alloc, body)) orelse try unsupportedQueryBody(alloc),
                .json = true,
            },
            error.UnsupportedHierarchyGrouping => return .{
                .status = 422,
                .body = try unsupportedHierarchyGroupingBody(alloc),
                .json = true,
            },
            error.NotFound => {
                std.log.err("public table query missing table={s} err={}", .{ table_name, err });
                return .{ .status = 404, .body = try alloc.dupe(u8, "not found") };
            },
            error.DocIdentityUnavailable => {
                std.log.warn("public table query doc identity unavailable table={s} err={}", .{ table_name, err });
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .doc_identity_unavailable);
            },
            error.ReadRequiresPrimary => {
                std.log.warn("public table query requires primary table={s} err={}", .{ table_name, err });
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .read_requires_primary);
            },
            error.ReadUnavailable => {
                std.log.warn("public table query standby unavailable table={s} err={}", .{ table_name, err });
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .standby_read_unavailable);
            },
            error.DistributedQueryUnavailable => {
                std.log.info("public table distributed query temporarily unavailable table={s}", .{table_name});
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .distributed_query_unavailable);
            },
            error.StorageReadTemporarilyUnavailable => {
                std.log.warn("public table query storage temporarily unavailable table={s}", .{table_name});
                return try storageReadTemporarilyUnavailableOwnedResponse(alloc);
            },
            error.IndexRebuilding => {
                std.log.info("public table query index rebuilding table={s}", .{table_name});
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .index_rebuilding);
            },
            error.MetricNotReady => return try queryTemporarilyUnavailableOwnedResponse(alloc, .metric_not_ready),
            error.MetricStale => return try queryTemporarilyUnavailableOwnedResponse(alloc, .metric_stale),
            error.ModelNotFound => {
                std.log.warn("public table query model not found table={s} err={}", .{ table_name, err });
                return .{ .status = 404, .body = try alloc.dupe(u8, "{\"error\":\"MODEL_NOT_FOUND\",\"message\":\"model not found\"}") };
            },
            error.QueryCandidateBudgetExceeded => {
                std.log.warn("public table query candidate budget exceeded table={s} err={}", .{ table_name, err });
                return .{ .status = 422, .body = try queryCandidateBudgetExceededBody(alloc), .json = true };
            },
            error.GraphMetricQueryBudgetExceeded => {
                std.log.warn("public table graph metric request budget exceeded table={s}", .{table_name});
                return .{ .status = 422, .body = try graphMetricQueryBudgetExceededBody(alloc), .json = true };
            },
            error.RerankerCandidateLimitExceeded => {
                std.log.warn("public table query exceeds reranker provider candidate limit table={s}", .{table_name});
                return .{ .status = 422, .body = try rerankerCandidateLimitExceededBody(alloc), .json = true };
            },
            error.GraphWorkBudgetExceeded => {
                std.log.warn("public table graph work budget exceeded table={s}", .{table_name});
                return .{ .status = 422, .body = try graphWorkBudgetExceededBody(alloc), .json = true };
            },
            error.GraphMinWeightDomainViolation, error.GraphMaxWeightDomainViolation, error.GraphPathWeightOverflow => {
                std.log.warn("public table graph path weight domain violation table={s}", .{table_name});
                return .{ .status = 422, .body = try graphPathWeightDomainErrorBody(alloc), .json = true };
            },
            error.GraphDistinctBudgetExceeded => {
                std.log.warn("public table graph distinct budget exceeded table={s}", .{table_name});
                return .{ .status = 422, .body = try graphDistinctBudgetExceededBody(alloc), .json = true };
            },
            error.GraphAnchorFilterRequiresIndex => {
                std.log.warn("public table graph anchor filter lacks native index coverage table={s}", .{table_name});
                return .{ .status = 422, .body = try graphAnchorFilterRequiresIndexBody(alloc), .json = true };
            },
            error.GraphMatchOperationLimitExceeded => {
                std.log.warn("public table graph MATCH operation limit exceeded table={s}", .{table_name});
                return .{ .status = 422, .body = try graphMatchOperationLimitExceededBody(alloc, body), .json = true };
            },
            error.GraphStartIdentityRequired => {
                return .{ .status = 422, .body = try graphQueryCapabilityUnsupportedBody(alloc, body, "qualified_start_identity_required"), .json = true };
            },
            error.GraphQueryModeUnsupported => {
                std.log.warn("public table graph mode lacks exact public execution table={s}", .{table_name});
                return .{ .status = 422, .body = try graphQueryUnsupportedBody(alloc, body), .json = true };
            },
            error.GraphExternalAliasDocumentFilterUnsupported => {
                std.log.warn("public table graph external alias filter lacks exact runtime support table={s}", .{table_name});
                return .{ .status = 422, .body = try graphQueryCapabilityUnsupportedBody(alloc, body, "external_alias_document_filter_not_supported"), .json = true };
            },
            error.GraphExternalAliasSourceUnsupported => {
                std.log.warn("public table graph external alias source lacks exact runtime support table={s}", .{table_name});
                return .{ .status = 422, .body = try graphQueryCapabilityUnsupportedBody(alloc, body, "external_alias_source_not_supported"), .json = true };
            },
            error.GraphReverseVariablePathUnsupported => {
                std.log.warn("public table graph reverse variable path lacks exact runtime support table={s}", .{table_name});
                return .{ .status = 422, .body = try graphQueryCapabilityUnsupportedBody(alloc, body, "reverse_variable_path_not_supported"), .json = true };
            },
            error.ReadReceiptGenerationMismatch => return .{ .status = 409, .body = try alloc.dupe(u8, read_receipt_generation_mismatch_body), .json = true },
            error.CapacityUnavailable => return try queryTemporarilyUnavailableOwnedResponse(alloc, .capacity_unavailable),
            error.RetainedQuerySnapshotUnavailable => return .{ .status = 409, .body = try alloc.dupe(u8, retained_snapshot_unavailable_body), .json = true },
            error.HierarchyCursorStale => {
                std.log.info("public hierarchy traversal cursor stale table={s}", .{table_name});
                return .{ .status = 409, .body = try hierarchyCursorStaleBody(alloc), .json = true };
            },
            error.TopologyChanged => {
                std.log.info("public table query topology changed after retry table={s}", .{table_name});
                return .{
                    .status = 409,
                    .body = try topologyChangedBody(alloc),
                    .json = true,
                };
            },
            error.QueryEmbeddingInputTooLarge => {
                return try queryDependencyErrorOwnedResponse(alloc, 413, "query_embedding_input_too_large", "query embedding input too large", false);
            },
            error.DocumentArtifactPublicationFailed => {
                return try codedErrorOwnedResponse(true, alloc, 409, "document_artifact_publication_failed", "document extraction failed; inspect the artifact manifest and reprocess after correcting the failure", false);
            },
            error.EmbeddingIndexNotFound => {
                return try queryDependencyErrorOwnedResponse(alloc, 422, "embedding_index_not_found", "embedding index not found", false);
            },
            error.QueryIndexNotFound => return try queryIndexNotFoundOwnedResponse(alloc),
            error.SemanticIndexRequired => return try semanticIndexRequiredOwnedResponse(alloc),
            error.AmbiguousSemanticIndex => return try ambiguousSemanticIndexOwnedResponse(alloc),
            error.AmbiguousTextIndex => return try ambiguousTextIndexOwnedResponse(alloc),
            error.QueryEmbeddingOverloaded => {
                return try queryDependencyErrorOwnedResponse(alloc, 429, "query_embedding_overloaded", "query embedding overloaded", true);
            },
            error.EmbedRateLimited => {
                var response = try queryDependencyErrorOwnedResponse(alloc, 429, "query_embedding_rate_limited", "query embedding rate limited", true);
                if (api.request.diagnostics) |diagnostics| response.retry_after_seconds = operation.remainingRetryAfterSeconds(diagnostics.query_embedding_retry_not_before_ns) orelse response.retry_after_seconds;
                return response;
            },
            error.EmbedTransientFailure => {
                std.log.warn("public table query embedding temporarily unavailable table={s}", .{table_name});
                var response = try queryTemporarilyUnavailableOwnedResponse(alloc, .query_embedding_temporarily_unavailable);
                if (api.request.diagnostics) |diagnostics| response.retry_after_seconds = operation.remainingRetryAfterSeconds(diagnostics.query_embedding_retry_not_before_ns) orelse response.retry_after_seconds;
                return response;
            },
            error.EmbedUpstreamFailure => {
                std.log.warn("public table query embedding upstream failure table={s}", .{table_name});
                return try queryDependencyErrorOwnedResponse(alloc, 502, "query_embedding_upstream_failure", "query embedding provider failed", false);
            },
            error.ValueSearchRequiresScan => return try queryDependencyErrorOwnedResponse(alloc, 422, "value_verification_requires_scan", "no compatible indexed candidate plan; explicitly permit scans with execution.value_verification.allow_scan", false),
            error.ValueSearchLimitExceeded => return try queryDependencyErrorOwnedResponse(alloc, 422, "value_verification_limit_exceeded", "logical value search exceeded its verification budget", false),
            error.DecisionLimitExceeded => return try queryDependencyErrorOwnedResponse(alloc, 422, "decision_limit_exceeded", "decision evaluation budget exceeded", false),
            error.InferenceAttributionDenied => return try codedErrorOwnedResponse(true, alloc, 403, "inference_attribution_denied", "inference attribution denied", false),
            error.RerankRateLimited => {
                return try queryDependencyErrorOwnedResponse(alloc, 429, "reranker_rate_limited", "reranker rate limited", true);
            },
            error.RerankTransientFailure => {
                std.log.warn("public table reranker temporarily unavailable table={s}", .{table_name});
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .reranker_temporarily_unavailable);
            },
            error.RerankUpstreamFailure => {
                std.log.warn("public table reranker upstream failure table={s}", .{table_name});
                return try queryDependencyErrorOwnedResponse(alloc, 502, "reranker_upstream_failure", "reranker provider failed", false);
            },
            error.Timeout => {
                return try queryDependencyErrorOwnedResponse(alloc, 504, "query_timeout", "query timed out", true);
            },
            error.ReembedBudgetExceeded => return try codedErrorOwnedResponse(true, alloc, 422, "reembed_budget_exceeded", "re-embedding budget exceeded; increase reembed_budget_ms or set it to zero", false),
            error.ReembedSetupRetry => return try codedErrorOwnedResponse(true, alloc, 503, "reembed_setup_retry", "re-embedding provider setup temporarily unavailable", true),
            error.IncompletePublishedSnapshot => {
                std.log.warn("public table query detected incomplete index generation table={s}", .{table_name});
                return try queryTemporarilyUnavailableOwnedResponse(alloc, .index_rebuilding);
            },
            error.InvalidManifest,
            error.InvalidTableFile,
            error.TableBlockChecksumMismatch,
            error.CorruptInput,
            error.UnsupportedVersion,
            error.Corrupted,
            => {
                std.log.err("public table query storage unreadable table={s} err={}", .{ table_name, err });
                return .{
                    .status = 500,
                    .body = try tableStorageUnreadableBody(alloc, err),
                    .json = true,
                };
            },
            error.UnsupportedExactSort => {
                std.log.warn("public table query unsupported exact sort table={s} err={}", .{ table_name, err });
                return .{ .status = 422, .body = try unsupportedExactSortBody(alloc), .json = true };
            },
            error.GraphMetricGlobalMaterializationRequired => {
                std.log.info("public table query requires global graph metric materialization table={s}", .{table_name});
                return .{ .status = 422, .body = try graphMetricGlobalMaterializationRequiredBody(alloc), .json = true };
            },
            error.GraphMetricPersonalizationUnsupported => {
                return .{ .status = 422, .body = try graphMetricPersonalizationUnsupportedBody(alloc), .json = true };
            },
            error.GraphMetricFeatureNotEnabled => {
                std.log.info("public table query graph metric publication is not enabled table={s}", .{table_name});
                return .{ .status = 422, .body = try graphMetricFeatureNotEnabledBody(alloc), .json = true };
            },
            error.GraphMetricMaterializationRejected => {
                std.log.info("public table query graph metric materialization rejected table={s}", .{table_name});
                return .{ .status = 422, .body = try graphMetricMaterializationRejectedBody(alloc), .json = true };
            },
            error.Canceled => return error.Canceled,
            error.DeadlineExceeded => return error.DeadlineExceeded,
            error.ForeignConnectionFailed => return try foreignSourceFailureOwnedResponse(alloc, table_name, .connection),
            error.ForeignQueryFailed => return try foreignSourceFailureOwnedResponse(alloc, table_name, .execution),
            error.ForeignAuthFailed => return try foreignSourceFailureOwnedResponse(alloc, table_name, .authentication),
            error.ForeignTableNotFound => return try foreignSourceFailureOwnedResponse(alloc, table_name, .missing_relation),
            error.LibpqUnavailable => return try foreignSourceFailureOwnedResponse(alloc, table_name, .driver),
            error.InternalFailure => {
                std.log.err("public table query failed table={s} err={}", .{ table_name, err });
                return .{ .status = 500, .body = try alloc.dupe(u8, "query failed") };
            },
        }
    };
    return .{
        .status = 200,
        .body = response_body,
    };
}

fn publicFilterQueryErrorResponse(
    alloc: std.mem.Allocator,
    body: []const u8,
    field: []const u8,
    kind: query_contract.PublicFilterQueryErrorKind,
) !OwnedResponse {
    return .{
        .status = query_contract.publicFilterQueryErrorStatus(kind),
        .body = try query_contract.encodePublicFilterQueryErrorBodyAlloc(
            alloc,
            body,
            field,
            kind,
        ),
        .json = true,
    };
}

fn bodyHasInternalShardQueryFields(alloc: std.mem.Allocator, body: []const u8) !bool {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, body, .{}) catch return error.InvalidQueryRequest;
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidQueryRequest;
    return objectHasInternalShardQueryField(parsed.value.object);
}

fn objectHasInternalShardQueryField(object: std.json.ObjectMap) bool {
    const internal_fields = [_][]const u8{
        "_distributed_text_stats",
        "native_doc_id_constraints",
        "_filter_query_json",
        "_exclusion_query_json",
        "_filter_predicate",
        "_exclusion_predicate",
        "_fusion_union",
        "_identity_read_generation",
        "identity_read_generation",
        "_filter_doc_ids",
        "_filter_doc_ids_positive",
        "_exclude_doc_ids",
        "allow_doc_identity_reassignment",
    };
    inline for (internal_fields) |field| {
        if (object.get(field) != null) return true;
    }
    return false;
}

pub fn handleTableQueryView(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    view: TableApi.TableQueryView,
    api: TableApi,
) !OwnedResponse {
    const response_body = api.executeTableQueryView(alloc, table_name, view) catch |err| switch (err) {
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.DocIdentityUnavailable => return try queryTemporarilyUnavailableOwnedResponse(alloc, .doc_identity_unavailable),
        error.ReadRequiresPrimary => return try queryTemporarilyUnavailableOwnedResponse(alloc, .read_requires_primary),
        error.ReadUnavailable => return try queryTemporarilyUnavailableOwnedResponse(alloc, .standby_read_unavailable),
        error.StorageReadTemporarilyUnavailable => return try storageReadTemporarilyUnavailableOwnedResponse(alloc),
        error.ModelNotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "{\"error\":\"MODEL_NOT_FOUND\",\"message\":\"model not found\"}") },
        error.Canceled => return error.Canceled,
        error.DeadlineExceeded => return error.DeadlineExceeded,
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "query failed") },
    };
    return .{
        .status = 200,
        .body = response_body,
    };
}

pub fn handleTableBackup(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    body: []const u8,
    api: TableApi,
    secret_store: ?*common_secrets.FileStore,
    node_config: ?*const common_config.Config,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !OwnedResponse {
    return handleTableBackupExpectedFence(alloc, table_name, body, null, api, secret_store, node_config, network_io, filesystem_io);
}

pub fn handleTableBackupExpectedFence(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    body: []const u8,
    expected_fence: ?backups_api.TableBackupFence,
    api: TableApi,
    secret_store: ?*common_secrets.FileStore,
    node_config: ?*const common_config.Config,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !OwnedResponse {
    const parsed_req = backups_api.parseBackupRequest(alloc, body) catch {
        return .{ .status = 400, .body = try alloc.dupe(u8, "invalid backup request") };
    };
    defer parsed_req.deinit();
    backups_api.validateBackupId(parsed_req.value.backup_id) catch {
        return .{ .status = 400, .body = try alloc.dupe(u8, "invalid backup id") };
    };

    const backup_format = parseBackupFormat(parsed_req.value.format) catch {
        return .{ .status = 400, .body = try alloc.dupe(u8, "unsupported backup format") };
    };
    var location = backups_api.openBackupLocationWithOptions(alloc, parsed_req.value.location, .{
        .secret_store = secret_store,
        .node_config = node_config,
        .connection = parsed_req.value.connection,
        .required_capability = "backup.write",
        .network_io = network_io,
        .filesystem_io = filesystem_io,
    }) catch |err| {
        if (backups_api.backupLocationErrorMessage(err)) |msg| {
            return .{ .status = 400, .body = try alloc.dupe(u8, msg) };
        }
        return err;
    };
    defer location.deinit(alloc);

    var execution_receipt: TableApi.BackupExecutionReceipt = .{};
    api.executeTableBackup(
        alloc,
        table_name,
        parsed_req.value.backup_id,
        backup_format,
        expected_fence,
        parsed_req.value.location,
        parsed_req.value.connection,
        &location,
        &execution_receipt,
    ) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.BackupDecoderUnavailable => return .{
            .status = 503,
            .body = try alloc.dupe(u8, backups_api.backup_decoder_unavailable_body),
            .json = true,
        },
        error.MetadataCapabilityUnavailable => return .{
            .status = 503,
            .body = try alloc.dupe(u8, backups_api.metadata_capability_unavailable_body),
            .json = true,
            .retry_after_seconds = backups_api.metadata_capability_retry_after_seconds,
        },
        error.NotLeader => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.CatalogChanged => return .{ .status = 409, .body = try alloc.dupe(u8, backups_api.catalog_changed_body), .json = true },
        error.BackupAlreadyExists => return .{ .status = 409, .body = try alloc.dupe(u8, backups_api.backup_already_exists_body), .json = true },
        error.BackupOutcomeAmbiguous => return .{
            .status = 409,
            .body = try backups_api.encodeBackupOutcomeAmbiguousBody(
                alloc,
                parsed_req.value.backup_id,
                execution_receipt.artifactBackupId(),
            ),
            .json = true,
        },
        error.BackupSealWalBudgetExceeded => return .{
            .status = 409,
            .body = try alloc.dupe(u8, backups_api.backup_wal_budget_body),
            .json = true,
        },
        error.BackupManifestTooLarge => return .{ .status = 400, .body = try alloc.dupe(u8, backups_api.manifest_too_large_message) },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.UnsupportedBackupFormat => return .{ .status = 400, .body = try alloc.dupe(u8, "native backup does not support one or more configured index backends") },
        error.CoordinatedConstraintPortableBackupUnsupported => return .{ .status = 409, .body = try alloc.dupe(u8, "portable backup of coordinated constraints requires cluster-wide integrity export, which is not yet supported") },
        error.UnsupportedBackupMigrationState => return .{
            .status = 400,
            .body = try backups_api.encodeErrorBody(alloc, "backup does not support active schema migration"),
            .json = true,
        },
        error.UnsupportedMultiRangeTable => return .{ .status = 400, .body = try alloc.dupe(u8, "backup does not support multi-range tables") },
        error.NativeBackupUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "encrypted backup unavailable") },
        error.NativeBackupManifestSigningRequired => return .{ .status = 503, .body = try alloc.dupe(u8, "encrypted backup requires configured manifest signers") },
        error.NativeBackupManifestPolicyChanged => return .{ .status = 503, .body = try alloc.dupe(u8, "encrypted backup signer policy does not match the required policy") },
        error.NativeBackupCipherPolicyMismatch => return .{ .status = 503, .body = try alloc.dupe(u8, "no eligible shard backup matched the required archive cipher") },
        error.NativeBackupRequiresPortableFormat => return .{ .status = 400, .body = try alloc.dupe(u8, "encrypted table backup requires portable format") },
        error.TenantPolicyBackupConflict => return .{ .status = 409, .body = try alloc.dupe(u8, backups_api.tenant_policy_backup_conflict) },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "backup failed") },
    };

    return .{
        .status = 201,
        .body = try backups_api.encodeBackupSuccess(alloc),
        .json = true,
    };
}

fn parseBackupFormat(value: ?[]const u8) !backups_api.BackupFormat {
    return backups_api.parseBackupFormat(value);
}

pub fn handleTableRestore(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    body: []const u8,
    api: TableApi,
    secret_store: ?*common_secrets.FileStore,
    node_config: ?*const common_config.Config,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !OwnedResponse {
    const parsed_req = backups_api.parseRestoreRequest(alloc, body) catch {
        return .{ .status = 400, .body = try alloc.dupe(u8, "invalid restore request") };
    };
    defer parsed_req.deinit();
    backups_api.validateBackupId(parsed_req.value.backup_id) catch {
        return .{ .status = 400, .body = try alloc.dupe(u8, "invalid backup id") };
    };

    var location = backups_api.openBackupLocationWithOptions(alloc, parsed_req.value.location, .{
        .secret_store = secret_store,
        .node_config = node_config,
        .connection = parsed_req.value.connection,
        .required_capability = "restore.read",
        .network_io = network_io,
        .filesystem_io = filesystem_io,
    }) catch |err| {
        if (backups_api.backupLocationErrorMessage(err)) |msg| {
            return .{ .status = 400, .body = try alloc.dupe(u8, msg) };
        }
        return err;
    };
    defer location.deinit(alloc);

    api.executeTableRestore(
        alloc,
        table_name,
        parsed_req.value.backup_id,
        parsed_req.value.location,
        parsed_req.value.connection,
        &location,
    ) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotLeader => return err,
        error.TableAlreadyExists => return .{ .status = 400, .body = try alloc.dupe(u8, "restore target already exists") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.BackupManifestTooLarge => return .{ .status = 400, .body = try alloc.dupe(u8, backups_api.manifest_too_large_message) },
        error.UnsupportedBackupMigrationState => return .{ .status = 400, .body = try alloc.dupe(u8, "restore does not support active schema migration") },
        error.UnsupportedMultiRangeTable => return .{ .status = 400, .body = try alloc.dupe(u8, "restore does not support multi-range tables") },
        error.UnsupportedBackupFormat => return .{ .status = 400, .body = try alloc.dupe(u8, "restore does not support this backup layout") },
        error.CoordinatedConstraintPortableBackupUnsupported => return .{ .status = 409, .body = try alloc.dupe(u8, "portable restore of coordinated constraints requires cluster-wide integrity restoration") },
        error.CoordinatedConstraintRestoreRequired => return .{ .status = 409, .body = try alloc.dupe(u8, "restoring a constrained table requires coordinated restoration of parent claims and references") },
        error.RestoreValidationPending => return .{ .status = 503, .body = try alloc.dupe(u8, "restore validation is temporarily unavailable; retry later") },
        error.RestoreDurabilityPending => return .{ .status = 202, .body = try backups_api.encodeRestoreDurabilityPending(alloc), .json = true },
        error.RestoreDurabilityConfirmed => return .{ .status = 200, .body = try backups_api.encodeRestoreDurabilityConfirmed(alloc), .json = true },
        error.BackupIntegrityFailure => return .{ .status = 422, .body = try alloc.dupe(u8, backups_api.integrity_failure_message) },
        error.RestoreDestinationReauthorizationRequired => return .{
            .status = 409,
            .body = try alloc.dupe(u8, "restore was queued before destination authorization was recorded; resubmit it to reauthorize CDC and graph destinations"),
        },
        error.UnsupportedArtifactIndexSources => return .{
            .status = 400,
            .body = try alloc.dupe(u8, "{\"error\":\"unsupported_index_capability\",\"message\":\"artifact-backed index sources are not supported by this deployment\",\"retryable\":false}"),
            .json = true,
        },
        error.ArtifactIndexSourcesTemporarilyUnavailable => return .{
            .status = 503,
            .body = try alloc.dupe(u8, "{\"error\":\"index_capability_upgrade_pending\",\"message\":\"artifact-backed index sources are temporarily unavailable until every live table-serving store supports them\",\"retryable\":true}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.InvalidBackupRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid restore request") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "restore failed") },
    };

    return .{
        .status = 202,
        .body = try backups_api.encodeRestoreTriggered(alloc),
        .json = true,
    };
}

test "public table backup and restore require named connections" {
    var backup = try handleTableBackup(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"s3://archive/snap\"}",
        undefined,
        null,
        null,
        null,
        null,
    );
    defer backup.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), backup.status);
    try std.testing.expectEqualStrings("invalid backup request", backup.body);

    var restore = try handleTableRestore(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"s3://archive/snap\"}",
        undefined,
        null,
        null,
        null,
        null,
    );
    defer restore.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), restore.status);
    try std.testing.expectEqualStrings("invalid restore request", restore.body);
}

fn testBackupNodeConfig(alloc: std.mem.Allocator) !common_config.Config {
    return common_config.Config.parseFromSlice(alloc,
        \\{
        \\  "connections": {
        \\    "test-backups": {
        \\      "kind": "external_io",
        \\      "capabilities": ["backup.write", "restore.read"],
        \\      "external_io": { "protocol": "filesystem", "root": "/" }
        \\    }
        \\  }
        \\}
    );
}

pub fn handleTableListIndexes(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    api: TableApi,
) !OwnedResponse {
    const response_body = api.executeTableListIndexes(alloc, table_name) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "index list failed") },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "index schema or ownership changed; refresh and retry") },
        error.Unavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "index owners unavailable; retry status collection") },
    };
    return .{ .status = 200, .body = response_body, .json = true };
}

pub fn handleTableGetIndex(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    api: TableApi,
) !OwnedResponse {
    const response_body = api.executeTableGetIndex(alloc, table_name, index_name) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "index lookup failed") },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "index schema or ownership changed; refresh and retry") },
        error.Unavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "index owners unavailable; retry status collection") },
    };
    return .{ .status = 200, .body = response_body, .json = true };
}

pub const inference_endpoint_access_denied_message = "embedder.api_url denied inference access; check endpoint credentials and permissions. For local Antfly inference omit embedder.api_url. An HTTP /ai/v1 endpoint requires public_inference.enabled and inference permissions.";

pub fn embeddingValidationFailureResponse(alloc: std.mem.Allocator, err: anyerror) !OwnedResponse {
    const failure = inference_validation_errors.classify(err) orelse return error.InvalidArgument;
    return .{
        .status = failure.status,
        .body = try failure.bodyAlloc(alloc),
        .json = true,
        .retry_after_seconds = failure.retry_after_seconds,
    };
}

pub fn handleTableCreateIndex(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    body: []const u8,
    api: TableApi,
) !OwnedResponse {
    const response_body = api.executeTableCreateIndex(alloc, table_name, index_name, body) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.MetadataMutationOutcomeUnknown => return try metadataMutationOutcomeUnknownResponse(alloc, index_mutation_outcome_unknown_json),
        error.MetadataMutationNotApplied => return try metadataMutationNotAppliedResponse(alloc, "index creation was superseded before application"),
        error.NotLeader => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "{\"error\":\"not_found\",\"message\":\"not found\",\"retryable\":false}"), .json = true },
        error.ResolverMergeNamespaceChange => {
            const parsed = try record_reader.parseFromSlice(struct { resolvers: []const struct { name: []const u8 } = &.{} }, alloc, body, .{ .ignore_unknown_fields = true });
            defer parsed.deinit();
            return .{ .status = 409, .json = true, .body = try std.json.Stringify.valueAlloc(alloc, .{
                .@"error" = "resolver_namespace_conflict",
                .resolvers = parsed.value.resolvers,
                .message = "An existing or retired resolver has a different table or key_template. Reuse the namespace, choose a new resolver name, or explicitly migrate via POST /db/v1/tables/{table}/resolvers/{resolver}:namespace. reset_merges discards existing merges.",
                .retryable = false,
            }, .{}) };
        },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "{\"error\":\"table_mutation_conflict\",\"message\":\"table mutation conflict; retry request\",\"retryable\":true}"), .json = true },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "{\"error\":\"method_not_allowed\",\"message\":\"method not allowed\",\"retryable\":false}"), .json = true },
        error.InferenceEndpointAccessDenied => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"invalid_index_request\",\"message\":\"embedder.api_url denied inference access; check endpoint credentials and permissions. For local Antfly inference omit embedder.api_url. An HTTP /ai/v1 endpoint requires public_inference.enabled and inference permissions.\",\"retryable\":false}"), .json = true },
        error.UseEmbeddingSources => return .{ .status = 400, .body = try alloc.dupe(u8, "use sources on the index and source_artifact_name on the embedding enrichment") },
        error.UseGraphTtl => return .{ .status = 400, .body = try alloc.dupe(u8, "replace ttl_duration with ttl.duration") },
        error.UseNestedEmbeddingRetrieval => return .{ .status = 400, .body = try alloc.dupe(u8, coverage_policy.nested_embedding_retrieval_message) },
        error.UseTypedProducer => return .{ .status = 400, .body = try alloc.dupe(u8, "replace producer_json with a producer object") },
        error.UseTypedScorer => return .{ .status = 400, .body = try alloc.dupe(u8, "replace scorer_json with a scorer object") },
        error.UseTypedChunker => return .{ .status = 400, .body = try alloc.dupe(u8, "replace chunker_json with a chunker object") },
        error.InvalidIndexRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"invalid_index_request\",\"message\":\"unsupported index configuration\",\"retryable\":false}"), .json = true },
        error.GraphMetricConfigurationLimitExceeded => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"graph_metric_configuration_limit_exceeded\",\"message\":\"graph metric configuration exceeds serverless limits (maximum 16 graph metric indexes, 16 metrics per graph, 64 metrics total, 64 edge types per filter, 256-byte index names, 128-byte metric names, and 256-byte edge type names)\",\"retryable\":false}"), .json = true },
        error.MissingEmbeddingArtifactEnrichment => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"missing_embedding_artifact_enrichment\",\"message\":\"embedding index source has no matching embedding enrichment\",\"retryable\":false}"), .json = true },
        error.MissingEmbeddingArtifactProducer => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"missing_embedding_artifact_producer\",\"message\":\"embedding enrichment has no producer configuration\",\"retryable\":false}"), .json = true },
        error.InvalidEmbeddingArtifactProducer => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"invalid_embedding_artifact_producer\",\"message\":\"embedding enrichment producer is not runnable\",\"retryable\":false}"), .json = true },
        error.EmbeddingArtifactDimensionRequired => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"embedding_artifact_dimension_required\",\"message\":\"embedding enrichment must declare positive expected_dims\",\"retryable\":false}"), .json = true },
        error.ConflictingEmbeddingArtifactDimensions => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"conflicting_embedding_artifact_dimensions\",\"message\":\"embedding index sources declare different dimensions\",\"retryable\":false}"), .json = true },
        error.UnsupportedArtifactIndexSources => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"unsupported_index_capability\",\"message\":\"artifact-backed index sources are not supported by this deployment\",\"retryable\":false}"), .json = true },
        error.ArtifactIndexSourcesTemporarilyUnavailable => return .{
            .status = 503,
            .body = try alloc.dupe(u8, "{\"error\":\"index_capability_upgrade_pending\",\"message\":\"artifact-backed index sources are temporarily unavailable until every live table-serving store supports them\",\"retryable\":true}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.ResourceLimitExceeded, error.MemoryBudgetExceeded => return embeddingValidationFailureResponse(alloc, err),
        error.ProbeUnavailable => return embeddingValidationFailureResponse(alloc, err),
        error.ModelNotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "{\"error\":\"model_not_found\",\"message\":\"model not found\",\"retryable\":false}"), .json = true },
        error.Backpressured => return .{
            .status = 429,
            .body = try alloc.dupe(u8, "{\"code\":\"storage_resource_exhausted\",\"error\":\"storage_resource_exhausted\",\"message\":\"storage descriptors are temporarily exhausted\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "{\"error\":\"internal_error\",\"message\":\"index create failed\",\"retryable\":false}"), .json = true },
    };
    return .{ .status = 201, .body = response_body, .json = true };
}

pub fn handleTableDeleteIndex(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    api: TableApi,
) !OwnedResponse {
    api.executeTableDeleteIndex(alloc, table_name, index_name) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.MetadataMutationOutcomeUnknown => return try metadataMutationOutcomeUnknownResponse(alloc, index_mutation_outcome_unknown_json),
        error.MetadataMutationNotApplied => return try metadataMutationNotAppliedResponse(alloc, "index deletion was superseded before application"),
        error.NotLeader => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "{\"error\":\"not_found\",\"message\":\"not found\",\"retryable\":false}"), .json = true },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "{\"error\":\"table_mutation_conflict\",\"message\":\"table mutation conflict; retry request\",\"retryable\":true}"), .json = true },
        error.DependencyConflict => return .{ .status = 409, .body = try alloc.dupe(u8, "{\"error\":\"artifact_dependency_conflict\",\"message\":\"artifact dependency prevents deletion\",\"retryable\":false}"), .json = true },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "{\"error\":\"method_not_allowed\",\"message\":\"method not allowed\",\"retryable\":false}"), .json = true },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "{\"error\":\"internal_error\",\"message\":\"index delete failed\",\"retryable\":false}"), .json = true },
    };
    return .{ .status = 201, .body = try alloc.dupe(u8, "{}"), .json = true };
}

pub fn handleTableIndexMaintenance(alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, action: @import("antfly_local_sources").storage_db_relational_index_maintenance_contract.Action, body: []const u8, api: TableApi) !OwnedResponse {
    try api.ensureActive();
    const callback = api.vtable.execute_table_index_maintenance orelse return .{ .status = 405, .body = try alloc.dupe(u8, "index maintenance is not supported") };
    const response = callback(api.ptr, alloc, table_name, index_name, action, body, api.request) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded, error.NotLeader => return err,
        error.InvalidIndexMaintenance => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid index maintenance proof") },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "index generation, owner, or maintenance observation changed; some selected owners may already be admitted") },
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "index not found") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "index maintenance is not supported") },
        error.Backpressured => return .{ .status = 429, .body = try alloc.dupe(u8, "index maintenance admission is busy; retry the identical request"), .retry_after_seconds = 1 },
        error.Unavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "index maintenance acknowledgement unavailable; retry the identical request") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "index maintenance failed; retry the identical request") },
    };
    return .{ .status = 200, .json = true, .body = response };
}

pub fn handleTableGraphMetricAction(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    index_name: []const u8,
    metric_name: []const u8,
    action: []const u8,
    api: TableApi,
) !OwnedResponse {
    const response_body = api.executeTableGraphMetricAction(alloc, table_name, index_name, metric_name, action) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotLeader => return err,
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "table mutation conflict; retry request") },
        error.Backpressured => return .{
            .status = 429,
            .body = try alloc.dupe(u8, "{\"code\":\"storage_resource_exhausted\",\"message\":\"storage descriptors are temporarily exhausted\",\"retryable\":true,\"retry_after_ms\":1000}"),
            .json = true,
            .retry_after_seconds = 1,
        },
        error.InvalidGraphMetricAction => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid graph metric action") },
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "graph metric action failed") },
    };
    return .{ .status = 200, .body = response_body, .json = true };
}

pub fn artifactProjectionPendingResponse(alloc: std.mem.Allocator) !OwnedResponse {
    return .{
        .status = 503,
        .retry_after_seconds = 1,
        .body = try alloc.dupe(u8, "artifact catalog updated but local projection pending"),
    };
}

pub fn handlePutArtifactEnrichment(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    artifact_name: []const u8,
    body: []const u8,
    api: TableApi,
) !OwnedResponse {
    api.executePutArtifactEnrichment(alloc, table_name, artifact_name, body) catch |err| switch (err) {
        error.ArtifactProjectionPending => return artifactProjectionPendingResponse(alloc),
        error.MetadataMutationOutcomeUnknown => return try metadataMutationOutcomeUnknownResponse(alloc, enrichment_mutation_outcome_unknown_json),
        error.MetadataMutationNotApplied => return try metadataMutationNotAppliedResponse(alloc, "artifact enrichment update was superseded before application"),
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotLeader => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.ArtifactAlreadyExists => return .{ .status = 412, .body = try std.json.Stringify.valueAlloc(alloc, .{
            .@"error" = "artifact_already_exists",
            .artifact = artifact_name,
            .retryable = false,
        }, .{}), .json = true },
        error.DependencyConflict => return .{ .status = 409, .body = try std.json.Stringify.valueAlloc(alloc, .{
            .@"error" = "artifact_producer_in_use",
            .artifact = artifact_name,
            .message = "A physical index depends on this producer. Create a separate producer and replacement index, or change execution settings only.",
            .retryable = false,
        }, .{}), .json = true },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "table mutation conflict; retry request") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.ResourceLimitExceeded, error.MemoryBudgetExceeded => return embeddingValidationFailureResponse(alloc, err),
        error.ProbeUnavailable => return embeddingValidationFailureResponse(alloc, err),
        error.ModelNotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "{\"error\":\"model_not_found\",\"message\":\"model not found while validating the enrichment or existing table configuration; inspect authenticated model discovery\",\"retryable\":false}"), .json = true },
        error.AmbiguousModelIdentifier => return .{ .status = 409, .body = try alloc.dupe(u8, "{\"error\":\"ambiguous_model\",\"message\":\"model selection matches multiple installed artifacts; specify a variant and revision\",\"retryable\":false}"), .json = true },
        error.InferenceEndpointAccessDenied => return .{ .status = 400, .body = try alloc.dupe(u8, inference_endpoint_access_denied_message) },
        error.UseNestedEmbeddingRetrieval => return .{ .status = 400, .body = try alloc.dupe(u8, coverage_policy.nested_embedding_retrieval_message) },
        error.UseTypedProducer => return .{ .status = 400, .body = try alloc.dupe(u8, "replace producer_json with a producer object") },
        error.UseTypedScorer => return .{ .status = 400, .body = try alloc.dupe(u8, "replace scorer_json with a scorer object") },
        error.UseTypedChunker => return .{ .status = 400, .body = try alloc.dupe(u8, "replace chunker_json with a chunker object") },
        error.InvalidEnrichmentRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "unsupported artifact enrichment configuration") },
        error.Forbidden => return .{ .status = 403, .body = try alloc.dupe(u8, "{\"error\":\"forbidden\",\"message\":\"the declaring principal may not read a context source (missing read permission, or a row filter on a document source, a ranked graph operation, or the text/vector shorthands)\",\"retryable\":false}"), .json = true },
        error.InvalidContextSources => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"invalid_context_sources\",\"message\":\"context_sources declaration is not supported\",\"retryable\":false}"), .json = true },
        error.ContextSourceTableUnavailable => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"context_source_table_not_found\",\"message\":\"a context source names a table that does not exist\",\"retryable\":false}"), .json = true },
        error.ContextSourceFeedbackCycle => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"context_source_cycle\",\"message\":\"context sources would form a generated-input cycle\",\"retryable\":false}"), .json = true },
        error.ContextSourceRequiresSnapshot => return .{ .status = 400, .body = try alloc.dupe(u8, "{\"error\":\"context_source_requires_snapshot\",\"message\":\"a query with ranking clauses (full_text_search, semantic_search, embeddings, indexes, merge_config, reranker, exclusion_query, graph_queries, limit, or the text/vector shorthands) is a snapshot: remove tracking: live, or remove the ranking clause to keep the source live\",\"retryable\":false}"), .json = true },
        error.MissingEmbeddingArtifactEnrichment => return .{ .status = 400, .body = try alloc.dupe(u8, "embedding index source has no matching embedding enrichment") },
        error.MissingEmbeddingArtifactProducer => return .{ .status = 400, .body = try alloc.dupe(u8, "embedding enrichment has no producer configuration") },
        error.InvalidEmbeddingArtifactProducer => return .{ .status = 400, .body = try alloc.dupe(u8, "embedding enrichment producer is not runnable") },
        error.EmbeddingArtifactDimensionRequired => return .{ .status = 400, .body = try alloc.dupe(u8, "embedding enrichment must declare positive expected_dims") },
        error.ConflictingEmbeddingArtifactDimensions => return .{ .status = 400, .body = try alloc.dupe(u8, "embedding index sources declare different dimensions") },
        error.InternalFailure => return .{ .status = 500, .body = try std.json.Stringify.valueAlloc(alloc, .{
            .@"error" = "internal_error",
            .message = "artifact enrichment update failed; inspect server logs using request_id",
            .request_id = api.request.request_id,
            .retryable = false,
        }, .{}), .json = true },
    };
    return .{ .status = 201, .body = try putEnrichmentResponseAlloc(alloc, body), .json = true };
}

/// Registration response. With `context_sources`, reports each source's
/// effective tracking (and what made a snapshot one), so a ranking clause
/// can never silently turn a live source into a snapshot.
fn putEnrichmentResponseAlloc(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    var parsed = ant_json.parseFromSlice(ant_json.Value, alloc, body, .{}) catch return alloc.dupe(u8, "{}");
    defer parsed.deinit();
    if (parsed.value != .object) return alloc.dupe(u8, "{}");
    const sources = parsed.value.object.get("context_sources") orelse return alloc.dupe(u8, "{}");
    const summary = try @import("antfly_local_sources").storage_db_enrichment_context_sources.trackingSummaryJsonAlloc(alloc, sources);
    defer alloc.free(summary);
    return std.fmt.allocPrint(alloc, "{{\"context_sources\":{s}}}", .{summary});
}

pub fn handleDeleteArtifactEnrichment(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    artifact_name: []const u8,
    api: TableApi,
) !OwnedResponse {
    api.executeDeleteArtifactEnrichment(alloc, table_name, artifact_name) catch |err| switch (err) {
        error.ArtifactProjectionPending => return artifactProjectionPendingResponse(alloc),
        error.MetadataMutationOutcomeUnknown => return try metadataMutationOutcomeUnknownResponse(alloc, enrichment_mutation_outcome_unknown_json),
        error.MetadataMutationNotApplied => return try metadataMutationNotAppliedResponse(alloc, "artifact enrichment deletion was superseded before application"),
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotLeader => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.Conflict => return .{ .status = 409, .body = try alloc.dupe(u8, "table mutation conflict; retry request") },
        error.DependencyConflict => return .{ .status = 409, .body = try alloc.dupe(u8, "artifact dependency prevents deletion") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.InvalidEnrichmentRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "unsupported artifact enrichment configuration") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "artifact enrichment delete failed") },
    };
    return .{ .status = 201, .body = try alloc.dupe(u8, "{}") };
}

pub fn handleListArtifactEnrichments(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    logical_name: []const u8,
    api: TableApi,
) !OwnedResponse {
    const response_body = api.executeListArtifactEnrichments(alloc, table_name, logical_name) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "artifact enrichment list failed") },
    };
    return .{ .status = 200, .body = response_body, .json = true };
}

pub fn handleDocumentArtifactManifest(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    doc_key: []const u8,
    artifact_name: []const u8,
    opts: DocumentArtifactManifestOptions,
    api: TableApi,
) !OwnedResponse {
    var manifest = api.executeDocumentArtifactManifest(alloc, table_name, doc_key, artifact_name) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.DocIdentityUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "doc identity unavailable") },
        error.ReadRequiresPrimary => return .{ .status = 503, .body = try alloc.dupe(u8, "read requires primary") },
        error.ReadUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "standby read unavailable") },
        error.StorageReadTemporarilyUnavailable => return try storageReadTemporarilyUnavailableOwnedResponse(alloc),
        error.ResourceBudgetExceeded => return .{
            .status = 413,
            .json = true,
            .body = try std.json.Stringify.valueAlloc(alloc, .{
                .code = "inspection_limit_exceeded",
                .retryable = false,
                .message = "Dense index inspection exceeds supported limits; use a smaller source or recipe.",
                .limits = db_mod.types.dense_index_inspection_limits,
            }, .{}),
        },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "artifact manifest lookup failed") },
    };
    defer manifest.deinit(alloc);

    var resolution: ?std.json.Parsed(std.json.Value) = if (std.mem.eql(u8, manifest.content_type, "application/vnd.antfly.resolution+json"))
        try ant_json.parseFromSlice(ant_json.Value, alloc, manifest.manifest_json, .{})
    else
        null;
    defer if (resolution) |*parsed| parsed.deinit();
    const ChildRangeResponse = struct {
        range_id: []const u8,
        range_kind: []const u8,
        artifact_name: []const u8,
        split_boundary: []const u8,
        placement: []const u8,
        owner_group_id: ?u64,
        placement_generation: ?u64,
        route_status: ?[]const u8,
        split_eligible: ?bool,
        start_key: []const u8,
        end_key_exclusive: []const u8,
        last_key: []const u8,
        child_count: usize,
        text_bytes: ?usize,
    };
    const Response = struct {
        document_id: []const u8,
        artifact_name: []const u8,
        artifact_id: []const u8,
        manifest_version: u64,
        generation: u64,
        source_url: []const u8,
        source_fingerprint: []const u8,
        content_type: []const u8,
        route_type: []const u8,
        unsupported_reason: ?[]const u8,
        unit_count: usize,
        chunk_count: usize,
        quality_counts: ?db_mod.types.QualitySummary = null,
        ocr_attempted_count: usize,
        ocr_selected_count: usize,
        ocr_retained_embedded_count: usize,
        ocr_failed_count: usize,
        ocr_failed_page_numbers: []const i64,
        ocr_failed_pages_truncated: bool,
        child_ranges: []const ChildRangeResponse,
        child_range_count: usize,
        merge_status: []const u8,
        merge_from_generation: u64,
        merge_to_generation: u64,
        merge_operation_granularity: []const u8,
        merge_operation_count: usize,
        last_error_code: ?[]const u8,
        last_error_message: ?[]const u8,
        resolution: ?std.json.Value = null,
        manifest_json: ?[]const u8 = null,
        state_json: ?[]const u8,
        reprocess: ?db_mod.types.DocumentArtifactReprocessStatus,
    };
    const child_ranges = try alloc.alloc(ChildRangeResponse, manifest.child_ranges.len);
    defer alloc.free(child_ranges);
    for (manifest.child_ranges, child_ranges) |child_range, *out| {
        out.* = .{
            .range_id = child_range.range_id,
            .range_kind = child_range.range_kind,
            .artifact_name = child_range.artifact_name,
            .split_boundary = child_range.split_boundary,
            .placement = child_range.placement,
            .owner_group_id = child_range.owner_group_id,
            .placement_generation = child_range.placement_generation,
            .route_status = child_range.route_status,
            .split_eligible = child_range.split_eligible,
            .start_key = child_range.start_key,
            .end_key_exclusive = child_range.end_key_exclusive,
            .last_key = child_range.last_key,
            .child_count = child_range.child_count,
            .text_bytes = child_range.text_bytes,
        };
    }
    return .{
        .status = 200,
        .body = try std.json.Stringify.valueAlloc(alloc, Response{
            .document_id = manifest.document_id,
            .artifact_name = manifest.artifact_name,
            .artifact_id = manifest.artifact_id,
            .manifest_version = manifest.manifest_version,
            .generation = manifest.generation,
            .source_url = manifest.source_url,
            .source_fingerprint = manifest.source_fingerprint,
            .content_type = manifest.content_type,
            .route_type = manifest.route_type,
            .unsupported_reason = manifest.unsupported_reason,
            .unit_count = manifest.unit_count,
            .chunk_count = manifest.chunk_count,
            .quality_counts = manifest.quality_counts,
            .ocr_attempted_count = manifest.ocr_attempted_count,
            .ocr_selected_count = manifest.ocr_selected_count,
            .ocr_retained_embedded_count = manifest.ocr_retained_embedded_count,
            .ocr_failed_count = manifest.ocr_failed_count,
            .ocr_failed_page_numbers = manifest.ocr_failed_page_numbers,
            .ocr_failed_pages_truncated = manifest.ocr_failed_pages_truncated,
            .child_ranges = child_ranges,
            .child_range_count = manifest.child_range_count,
            .merge_status = manifest.merge_status,
            .merge_from_generation = manifest.merge_from_generation,
            .merge_to_generation = manifest.merge_to_generation,
            .merge_operation_granularity = manifest.merge_operation_granularity,
            .merge_operation_count = manifest.merge_operation_count,
            .last_error_code = manifest.last_error_code,
            .last_error_message = manifest.last_error_message,
            .reprocess = manifest.reprocess,
            .resolution = if (resolution) |parsed| parsed.value else null,
            .manifest_json = if (opts.detail == .raw and (manifest.manifest_json.len != 0 or manifest.reprocess == null)) manifest.manifest_json else null,
            .state_json = if (opts.detail == .raw) manifest.state_json else null,
        }, .{ .emit_null_optional_fields = false }),
    };
}

pub fn handleDocumentArtifactManifests(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    doc_key: []const u8,
    opts: DocumentArtifactManifestOptions,
    api: TableApi,
) !OwnedResponse {
    var list = api.executeDocumentArtifactManifests(alloc, table_name, doc_key) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.DocIdentityUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "doc identity unavailable") },
        error.ReadRequiresPrimary => return .{ .status = 503, .body = try alloc.dupe(u8, "read requires primary") },
        error.ReadUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "standby read unavailable") },
        error.StorageReadTemporarilyUnavailable => return try storageReadTemporarilyUnavailableOwnedResponse(alloc),
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "artifact manifest list failed") },
    };
    defer list.deinit(alloc);

    const ChildRangeResponse = struct {
        range_id: []const u8,
        range_kind: []const u8,
        artifact_name: []const u8,
        split_boundary: []const u8,
        placement: []const u8,
        owner_group_id: ?u64,
        placement_generation: ?u64,
        route_status: ?[]const u8,
        split_eligible: ?bool,
        start_key: []const u8,
        end_key_exclusive: []const u8,
        last_key: []const u8,
        child_count: usize,
        text_bytes: ?usize,
    };
    const ManifestResponse = struct {
        document_id: []const u8,
        artifact_name: []const u8,
        artifact_id: []const u8,
        manifest_version: u64,
        generation: u64,
        source_url: []const u8,
        source_fingerprint: []const u8,
        content_type: []const u8,
        route_type: []const u8,
        unsupported_reason: ?[]const u8,
        unit_count: usize,
        chunk_count: usize,
        quality_counts: ?db_mod.types.QualitySummary = null,
        ocr_attempted_count: usize,
        ocr_selected_count: usize,
        ocr_retained_embedded_count: usize,
        ocr_failed_count: usize,
        ocr_failed_page_numbers: []const i64,
        ocr_failed_pages_truncated: bool,
        child_ranges: []const ChildRangeResponse,
        child_range_count: usize,
        merge_status: []const u8,
        merge_from_generation: u64,
        merge_to_generation: u64,
        merge_operation_granularity: []const u8,
        merge_operation_count: usize,
        last_error_code: ?[]const u8,
        last_error_message: ?[]const u8,
        manifest_json: ?[]const u8 = null,
        state_json: ?[]const u8,
    };
    const Response = struct {
        document_id: []const u8,
        artifacts: []const ManifestResponse,
    };

    const artifacts = try alloc.alloc(ManifestResponse, list.artifacts.len);
    defer alloc.free(artifacts);
    var child_range_sets = std.ArrayListUnmanaged([]ChildRangeResponse).empty;
    defer {
        for (child_range_sets.items) |child_ranges| alloc.free(child_ranges);
        child_range_sets.deinit(alloc);
    }
    for (list.artifacts, artifacts) |manifest, *out| {
        const child_ranges = try alloc.alloc(ChildRangeResponse, manifest.child_ranges.len);
        errdefer alloc.free(child_ranges);
        for (manifest.child_ranges, child_ranges) |child_range, *child_out| {
            child_out.* = .{
                .range_id = child_range.range_id,
                .range_kind = child_range.range_kind,
                .artifact_name = child_range.artifact_name,
                .split_boundary = child_range.split_boundary,
                .placement = child_range.placement,
                .owner_group_id = child_range.owner_group_id,
                .placement_generation = child_range.placement_generation,
                .route_status = child_range.route_status,
                .split_eligible = child_range.split_eligible,
                .start_key = child_range.start_key,
                .end_key_exclusive = child_range.end_key_exclusive,
                .last_key = child_range.last_key,
                .child_count = child_range.child_count,
                .text_bytes = child_range.text_bytes,
            };
        }
        try child_range_sets.append(alloc, child_ranges);
        out.* = .{
            .document_id = manifest.document_id,
            .artifact_name = manifest.artifact_name,
            .artifact_id = manifest.artifact_id,
            .manifest_version = manifest.manifest_version,
            .generation = manifest.generation,
            .source_url = manifest.source_url,
            .source_fingerprint = manifest.source_fingerprint,
            .content_type = manifest.content_type,
            .route_type = manifest.route_type,
            .unsupported_reason = manifest.unsupported_reason,
            .unit_count = manifest.unit_count,
            .chunk_count = manifest.chunk_count,
            .quality_counts = manifest.quality_counts,
            .ocr_attempted_count = manifest.ocr_attempted_count,
            .ocr_selected_count = manifest.ocr_selected_count,
            .ocr_retained_embedded_count = manifest.ocr_retained_embedded_count,
            .ocr_failed_count = manifest.ocr_failed_count,
            .ocr_failed_page_numbers = manifest.ocr_failed_page_numbers,
            .ocr_failed_pages_truncated = manifest.ocr_failed_pages_truncated,
            .child_ranges = child_ranges,
            .child_range_count = manifest.child_range_count,
            .merge_status = manifest.merge_status,
            .merge_from_generation = manifest.merge_from_generation,
            .merge_to_generation = manifest.merge_to_generation,
            .merge_operation_granularity = manifest.merge_operation_granularity,
            .merge_operation_count = manifest.merge_operation_count,
            .last_error_code = manifest.last_error_code,
            .last_error_message = manifest.last_error_message,
            .manifest_json = if (opts.detail == .raw) manifest.manifest_json else null,
            .state_json = if (opts.detail == .raw) manifest.state_json else null,
        };
    }

    return .{
        .status = 200,
        .body = try std.json.Stringify.valueAlloc(alloc, Response{
            .document_id = list.document_id,
            .artifacts = artifacts,
        }, .{ .emit_null_optional_fields = false }),
    };
}

pub fn handleReprocessDocumentArtifact(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    doc_key: []const u8,
    artifact_name: []const u8,
    api: TableApi,
) !OwnedResponse {
    const accepted = api.executeReprocessDocumentArtifact(alloc, table_name, doc_key, artifact_name) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.ArtifactPublicationPending => return .{ .status = 503, .body = try alloc.dupe(u8, "artifact publication pending") },
        error.DocIdentityUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "doc identity unavailable") },
        error.InferenceUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "{\"error\":\"artifact_inference_unavailable\",\"message\":\"Artifact inference is temporarily unavailable\",\"retryable\":true}") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "artifact reprocess failed") },
    };
    return .{
        .status = 202,
        .body = try std.json.Stringify.valueAlloc(alloc, .{
            .reprocess = "triggered",
            .accepted_sequence = accepted.accepted_sequence,
        }, .{ .emit_null_optional_fields = false }),
    };
}

pub fn handleReprocessDocumentArtifactRange(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    artifact_name: []const u8,
    body: []const u8,
    api: TableApi,
) !OwnedResponse {
    const Request = struct {
        dry_run: bool = false,
        selection: db_mod.types.ArtifactReprocessSelection = .all,
        reasons: []const db_mod.types.ReviewReason = &.{},
        // A present but invalid key must never become an unrestricted range.
        exact_key: struct {
            value: ?[]const u8 = null,

            pub fn jsonParse(allocator: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
                if (try source.peekNextTokenType() != .string) return error.UnexpectedToken;
                return .{ .value = try std.json.innerParse([]const u8, allocator, source, options) };
            }
        } = .{},
        from_key: []const u8 = "",
        to_key: []const u8 = "",
        limit: u32 = 100,
        shard_cursors: []const db_mod.types.DocumentArtifactReprocessShardResume = &.{},
    };
    const FailureResponse = struct {
        key: []const u8,
        error_code: []const u8,
    };
    const ShardCursorResponse = struct {
        group_id: ?u64,
        next_key: []const u8,
        scanned: usize,
        reprocessed: usize,
        skipped: usize,
        failed: usize,
        limit: u32,
    };
    const Response = struct {
        reprocess: []const u8,
        review_preview: ?db_mod.types.ReviewPreview = null,
        reprocess_status: []const u8,
        artifact_name: []const u8,
        scanned: usize,
        reprocessed: usize,
        skipped: usize,
        failed: usize,
        limit: u32,
        next_key: ?[]const u8,
        pending_shards: usize,
        failures: []const FailureResponse,
        shard_cursors: []const ShardCursorResponse,
    };

    var parsed = record_reader.parseFromSlice(Request, alloc, if (body.len > 0) body else "{}", .{}) catch {
        return .{ .status = 400, .body = try alloc.dupe(u8, "invalid request") };
    };
    defer parsed.deinit();

    if (parsed.value.reasons.len != 0 and parsed.value.selection != .needs_review) return .{ .status = 400, .body = try alloc.dupe(u8, "reasons require needs_review") };
    if (parsed.value.dry_run and parsed.value.selection != .needs_review) return .{ .status = 400, .body = try alloc.dupe(u8, "dry_run requires needs_review") };
    if (parsed.value.selection == .previous_model) return .{ .status = 400, .body = try alloc.dupe(u8, "previous_model requires a model replacement") };
    if (parsed.value.selection == .preview_review) return .{ .status = 400, .body = try alloc.dupe(u8, "use dry_run with needs_review") };
    if (parsed.value.exact_key.value) |key| {
        if (key.len == 0 or parsed.value.from_key.len != 0 or parsed.value.to_key.len != 0 or parsed.value.shard_cursors.len != 0)
            return .{ .status = 400, .body = try alloc.dupe(u8, "exact_key requires one nonempty key without bounds or cursors") };
    }
    const preview = parsed.value.dry_run;
    var result = api.executeReprocessDocumentArtifactRange(alloc, table_name, artifact_name, .{
        .selection = if (preview) .preview_review else parsed.value.selection,
        .reasons = parsed.value.reasons,
        .exact = parsed.value.exact_key.value != null,
        .from_key = parsed.value.exact_key.value orelse parsed.value.from_key,
        .to_key = parsed.value.exact_key.value orelse parsed.value.to_key,
        .limit = if (parsed.value.exact_key.value != null) 1 else parsed.value.limit,
        .shard_cursors = parsed.value.shard_cursors,
    }) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded => return err,
        error.NotFound => return .{ .status = 404, .body = try alloc.dupe(u8, "not found") },
        error.MethodNotAllowed => return .{ .status = 405, .body = try alloc.dupe(u8, "method not allowed") },
        error.InvalidRequest => return .{ .status = 400, .body = try alloc.dupe(u8, "invalid request") },
        error.ArtifactPublicationPending => return .{ .status = 503, .body = try alloc.dupe(u8, "artifact publication pending") },
        error.DocIdentityUnavailable => return .{ .status = 503, .body = try alloc.dupe(u8, "doc identity unavailable") },
        error.InternalFailure => return .{ .status = 500, .body = try alloc.dupe(u8, "artifact reprocess failed") },
    };
    defer result.deinit(alloc);

    const failures = try alloc.alloc(FailureResponse, result.failures.len);
    defer alloc.free(failures);
    for (result.failures, failures) |failure, *out| {
        out.* = .{
            .key = failure.key,
            .error_code = failure.error_code,
        };
    }
    const shard_cursors = try alloc.alloc(ShardCursorResponse, result.shard_cursors.len);
    defer alloc.free(shard_cursors);
    for (result.shard_cursors, shard_cursors) |cursor, *out| {
        out.* = .{
            .group_id = cursor.group_id,
            .next_key = cursor.next_key,
            .scanned = cursor.scanned,
            .reprocessed = cursor.reprocessed,
            .skipped = cursor.skipped,
            .failed = cursor.failed,
            .limit = cursor.limit,
        };
    }
    const pending_shards = if (result.shard_cursors.len > 0)
        result.shard_cursors.len
    else if (result.next_key != null)
        @as(usize, 1)
    else
        @as(usize, 0);

    return .{
        .status = 202,
        .body = try std.json.Stringify.valueAlloc(alloc, Response{
            .review_preview = result.review_preview,
            .reprocess = if (preview) "preview" else "triggered",
            .reprocess_status = if (pending_shards == 0) "complete" else "in_progress",
            .artifact_name = artifact_name,
            .scanned = result.scanned,
            .reprocessed = result.reprocessed,
            .skipped = result.skipped,
            .failed = result.failed,
            .limit = result.limit,
            .next_key = result.next_key,
            .pending_shards = pending_shards,
            .failures = failures,
            .shard_cursors = shard_cursors,
        }, .{}),
    };
}

fn unsupportedBatch(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: db_mod.types.BatchRequest,
    _: operation.RequestContext,
) TableApi.ExecuteBatchError!void {
    return error.InternalFailure;
}

fn unsupportedQueryRequest(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: []const u8,
    _: ?[]const u8,
    _: operation.RequestContext,
) TableApi.ExecuteQueryError![]u8 {
    return error.InternalFailure;
}

fn unsupportedQueryView(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: TableApi.TableQueryView,
    _: operation.RequestContext,
) TableApi.ExecuteQueryViewError![]u8 {
    return error.InternalFailure;
}

fn unsupportedBackup(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: []const u8,
    _: backups_api.BackupFormat,
    _: ?backups_api.TableBackupFence,
    _: []const u8,
    _: []const u8,
    _: *backups_api.BackupLocation,
    _: *TableApi.BackupExecutionReceipt,
    _: operation.RequestContext,
) TableApi.ExecuteBackupError!void {
    return error.InternalFailure;
}

fn unsupportedListIndexes(
    _: *anyopaque,
    alloc: std.mem.Allocator,
    _: []const u8,
    _: operation.RequestContext,
) TableApi.ExecuteListIndexesError![]u8 {
    _ = alloc;
    return error.InternalFailure;
}

fn unsupportedGetIndex(
    _: *anyopaque,
    alloc: std.mem.Allocator,
    _: []const u8,
    _: []const u8,
    _: operation.RequestContext,
) TableApi.ExecuteGetIndexError![]u8 {
    _ = alloc;
    return error.InternalFailure;
}

fn unsupportedCreateIndex(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: []const u8,
    _: []const u8,
    _: operation.RequestContext,
) TableApi.ExecuteCreateIndexError![]u8 {
    return error.InternalFailure;
}

fn unsupportedDeleteIndex(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: []const u8,
    _: operation.RequestContext,
) TableApi.ExecuteDeleteIndexError!void {
    return error.InternalFailure;
}

fn unsupportedRestore(
    _: *anyopaque,
    _: std.mem.Allocator,
    _: []const u8,
    _: []const u8,
    _: []const u8,
    _: []const u8,
    _: *backups_api.BackupLocation,
    _: operation.RequestContext,
) TableApi.ExecuteRestoreError!void {
    return error.InternalFailure;
}

test "SQL relational mutation HTTP and typed paths preserve conditional coordinator inputs" {
    const Backend = struct {
        called: bool = false,
        missing: bool = false,
        fn execute(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, req: db_mod.types.BatchRequest, _: operation.RequestContext) TableApi.ExecuteBatchError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.missing) return error.NotFound;
            if (!std.mem.eql(u8, table, "rows") or req.relational_schema_version != 8 or req.writes.len != 1 or req.predicates.len != 1 or
                req.predicates[0].expected_version != 9007199254740993) return error.InternalFailure;
            self.called = true;
        }
    };
    var backend: Backend = .{};
    const api = TableApi{ .ptr = &backend, .request = .{}, .vtable = &.{
        .execute_table_batch = Backend.execute,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = unsupportedCreateIndex,
        .execute_table_delete_index = unsupportedDeleteIndex,
    } };
    var response = try handleRelationalRowsMutation(std.testing.allocator, "rows",
        \\{"schema_version":8,"mutations":[{"key":"a","expected_version":"9007199254740993","row":{"id":9007199254740993}}]}
    , api);
    defer response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 201), response.status);
    try std.testing.expect(backend.called);
    backend.called = false;
    var typed = try handleTypedRelationalRowsMutation(std.testing.allocator, "rows", .{
        .schema_version = 8,
        .mutations = &.{.{ .key = "a", .expected_version = "9007199254740993", .row = .{ .map = .empty } }},
    }, api);
    defer typed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 201), typed.status);
    try std.testing.expect(backend.called);
    backend.called = false;
    var invalid_typed = try handleTypedRelationalRowsMutation(std.testing.allocator, "rows", .{
        .schema_version = 8,
        .mutations = &.{ .{ .key = "a", .expected_version = "0" }, .{ .key = "a", .expected_version = "0" } },
    }, api);
    defer invalid_typed.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), invalid_typed.status);
    try std.testing.expect(!backend.called);
    var invalid = try handleRelationalRowsMutation(std.testing.allocator, "rows", "{}", api);
    defer invalid.deinit(std.testing.allocator);
    try std.testing.expect(invalid.json);
    try std.testing.expectEqual(@as(u16, 400), invalid.status);
    var invalid_json = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, invalid.body, .{});
    defer invalid_json.deinit();
    try std.testing.expect(invalid_json.value.object.contains("error"));
    backend.missing = true;
    var missing = try handleRelationalRowsMutation(std.testing.allocator, "rows",
        \\{"schema_version":8,"mutations":[{"key":"a","expected_version":"0","row":{}}]}
    , api);
    defer missing.deinit(std.testing.allocator);
    try std.testing.expect(missing.json);
    try std.testing.expectEqual(@as(u16, 404), missing.status);
    try std.testing.expectEqualStrings("{\"error\":\"not found\"}", missing.body);
}

test "public table constraint lifecycle accepts explicit epoch zero but never missing versions" {
    const Backend = struct {
        called: usize = 0,
        fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, req: db_mod.types.BatchRequest, _: operation.RequestContext) TableApi.ExecuteBatchError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (req.relational_schema_version != 0) return error.InternalFailure;
            self.called += 1;
        }
    };
    var backend: Backend = .{};
    const api: TableApi = .{ .ptr = &backend, .request = .{}, .vtable = &.{
        .execute_table_batch = Backend.execute,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = unsupportedCreateIndex,
        .execute_table_delete_index = unsupportedDeleteIndex,
    } };
    var retry = try handleRelationalConstraintRetry(std.testing.allocator, "initial", "{\"schema_version\":0}", api);
    defer retry.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), retry.status);
    var retire = try handleRelationalConstraintRetirement(std.testing.allocator, "initial", "{\"schema_version\":0,\"drop\":true}", api);
    defer retire.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), retire.status);
    var missing_retry = try handleRelationalConstraintRetry(std.testing.allocator, "initial", "{}", api);
    defer missing_retry.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), missing_retry.status);
    var missing_retire = try handleRelationalConstraintRetirement(std.testing.allocator, "initial", "{\"drop\":true}", api);
    defer missing_retire.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), missing_retire.status);
    try std.testing.expectEqual(@as(usize, 2), backend.called);
}

test "public table batch handler returns created batch response" {
    const Backend = struct {
        called: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            table_name: []const u8,
            req: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.called = true;
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (req.writes.len != 1) return error.InternalFailure;
        }
    };

    var backend = Backend{};
    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , backend.iface());
    defer resp.deinit(std.testing.allocator);
    var parsed = try std.json.parseFromSlice(batch_api.BatchResult, std.testing.allocator, resp.body, .{});
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u16, 201), resp.status);
    try std.testing.expect(backend.called);
    try std.testing.expectEqual(@as(u32, 1), parsed.value.inserted);
}

test "public table api carries borrowed cancellation into batch execution" {
    const Backend = struct {
        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            req: db_mod.types.BatchRequest,
            request: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            _ = req;
            const token = request.cancellation;
            if (!token.isCancelled()) return error.InternalFailure;
            return error.Canceled;
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            request: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            _ = alloc;
            const token = request.cancellation;
            if (!token.isCancelled()) return error.InternalFailure;
            return error.Canceled;
        }

        fn executeTableQueryView(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            _: []const u8,
            _: TableApi.TableQueryView,
            request: operation.RequestContext,
        ) TableApi.ExecuteQueryViewError![]u8 {
            _ = alloc;
            const token = request.cancellation;
            if (!token.isCancelled()) return error.InternalFailure;
            return error.Canceled;
        }
    };

    var signal = std.atomic.Value(bool).init(true);
    var state: u8 = 0;
    const api = TableApi{
        .ptr = &state,
        .request = .{ .cancellation = db_mod.types.CancellationToken.fromAtomic(&signal) },
        .vtable = &.{
            .execute_table_batch = Backend.executeTableBatch,
            .execute_table_query_request = Backend.executeTableQueryRequest,
            .execute_table_query_view = Backend.executeTableQueryView,
            .execute_table_backup = unsupportedBackup,
            .execute_table_restore = unsupportedRestore,
            .execute_table_list_indexes = unsupportedListIndexes,
            .execute_table_get_index = unsupportedGetIndex,
            .execute_table_create_index = unsupportedCreateIndex,
            .execute_table_delete_index = unsupportedDeleteIndex,
        },
    };

    try std.testing.expectError(error.Canceled, api.executeTableBatch(std.testing.allocator, "docs", .{}));
    try std.testing.expectError(error.Canceled, api.executeTableQueryRequest(std.testing.allocator, "docs", "{}", null));
    try std.testing.expectError(error.Canceled, api.executeTableQueryView(std.testing.allocator, "docs", .published));
}

test "public index mutations preserve an explicit outcome-unknown contract" {
    const Backend = struct {
        delete_dependency_conflict: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = executeCreateIndex,
                    .execute_table_delete_index = executeDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {}

        fn executeCreateIndex(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteCreateIndexError![]u8 {
            return error.MetadataMutationOutcomeUnknown;
        }

        fn executeDeleteIndex(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteDeleteIndexError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.delete_dependency_conflict) return error.DependencyConflict;
            return error.MetadataMutationOutcomeUnknown;
        }
    };

    var backend = Backend{};
    var create_response = try handleTableCreateIndex(
        std.testing.allocator,
        "docs",
        "search",
        "{}",
        backend.iface(),
    );
    defer create_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 409), create_response.status);
    try std.testing.expect(create_response.json);
    try std.testing.expectEqual(MetadataMutationOutcome.unknown, create_response.metadata_mutation_outcome.?);
    try std.testing.expectEqual(@as(?u32, null), create_response.retry_after_seconds);
    try ant_json.testing.expectEqualJsonText(std.testing.allocator, index_mutation_outcome_unknown_json, create_response.body);

    var delete_response = try handleTableDeleteIndex(
        std.testing.allocator,
        "docs",
        "search",
        backend.iface(),
    );
    defer delete_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 409), delete_response.status);
    try std.testing.expect(delete_response.json);
    try std.testing.expectEqual(MetadataMutationOutcome.unknown, delete_response.metadata_mutation_outcome.?);
    try std.testing.expectEqual(@as(?u32, null), delete_response.retry_after_seconds);
    try ant_json.testing.expectEqualJsonText(std.testing.allocator, index_mutation_outcome_unknown_json, delete_response.body);

    backend.delete_dependency_conflict = true;
    var dependency_response = try handleTableDeleteIndex(
        std.testing.allocator,
        "docs",
        "search",
        backend.iface(),
    );
    defer dependency_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 409), dependency_response.status);
    try std.testing.expect(dependency_response.json);
    try std.testing.expect(dependency_response.metadata_mutation_outcome == null);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"error\":\"artifact_dependency_conflict\",\"message\":\"artifact dependency prevents deletion\",\"retryable\":false}",
        dependency_response.body,
    );
}

test "public create index exposes retryable storage descriptor exhaustion" {
    const Backend = struct {
        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = executeCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {}

        fn executeCreateIndex(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteCreateIndexError![]u8 {
            return error.Backpressured;
        }
    };

    var backend = Backend{};
    var resp = try handleTableCreateIndex(std.testing.allocator, "docs", "search", "{}", backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 429), resp.status);
    try std.testing.expect(resp.json);
    try std.testing.expectEqual(@as(?u32, 1), resp.retry_after_seconds);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "storage_resource_exhausted") != null);
}

test "public create index exposes unsupported deployment capability" {
    const Backend = struct {
        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = executeCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {}

        fn executeCreateIndex(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteCreateIndexError![]u8 {
            return error.UnsupportedArtifactIndexSources;
        }
    };

    var backend = Backend{};
    var resp = try handleTableCreateIndex(std.testing.allocator, "docs", "search", "{}", backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), resp.status);
    try std.testing.expect(resp.json);
    try std.testing.expectEqualStrings(
        "{\"error\":\"unsupported_index_capability\",\"message\":\"artifact-backed index sources are not supported by this deployment\",\"retryable\":false}",
        resp.body,
    );
}

test "public create index returns normalized created resource" {
    const Backend = struct {
        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = executeCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {}

        fn executeCreateIndex(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteCreateIndexError![]u8 {
            return alloc.dupe(u8, "{\"name\":\"search\",\"type\":\"full_text\"}") catch error.InternalFailure;
        }
    };

    var backend = Backend{};
    var resp = try handleTableCreateIndex(std.testing.allocator, "docs", "search", "{\"type\":\"full_text\"}", backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 201), resp.status);
    try std.testing.expect(resp.json);
    try std.testing.expectEqualStrings("{\"name\":\"search\",\"type\":\"full_text\"}", resp.body);
}

test "public table batch handler forwards pull transforms" {
    const Backend = struct {
        called: bool = false,
        op: ?db_mod.types.TransformOpType = null,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            request: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.called = true;
            if (request.transforms.len != 1 or request.transforms[0].operations.len != 1)
                return error.InternalFailure;
            self.op = request.transforms[0].operations[0].op;
        }
    };

    var backend = Backend{};
    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"transforms":[{"key":"doc:missing","operations":[{"op":"$pull","path":"tags","value":"new"}]}]}
    , backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 201), resp.status);
    try std.testing.expect(backend.called);
    try std.testing.expectEqual(db_mod.types.TransformOpType.pull, backend.op.?);
}

test "public table batch handler maps backend errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.Backpressured;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 429), resp.status);
    try std.testing.expect(resp.json);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "table_backpressured") != null);
    try std.testing.expectEqual(@as(?u32, 1), resp.retry_after_seconds);
}

test "public table batch handler returns concise dense repair backpressure" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.DenseRepairBackpressure;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 429), resp.status);
    try std.testing.expect(resp.json);
    try std.testing.expectEqual(@as(?u32, 1), resp.retry_after_seconds);
    var parsed = try std.json.parseFromSlice(struct {
        code: []const u8,
        message: []const u8,
        retryable: bool,
        retry_after_ms: u32,
    }, std.testing.allocator, resp.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("dense_repair_backpressure", parsed.value.code);
    try std.testing.expect(parsed.value.message.len != 0);
    try std.testing.expect(parsed.value.retryable);
    try std.testing.expectEqual(@as(u32, 1000), parsed.value.retry_after_ms);
}

test "public table batch handler returns actionable descriptor pressure" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.StorageDescriptorPressure;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try std.testing.expect(resp.json);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "storage_descriptor_pressure") != null);
    try std.testing.expectEqualStrings("storage_descriptor_pressure", query_contract.operation_trace.availabilityCause(QueryTemporarilyUnavailableReason, resp.status, resp.body));
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "RLIMIT_NOFILE") != null);
    try std.testing.expectEqual(@as(?u32, 1), resp.retry_after_seconds);
}

test "public table batch handler maps unavailable errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.Unavailable;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try std.testing.expectEqualStrings("maintenance routes unavailable on query-only runtime", resp.body);
}

test "public table batch handler maps write unavailable errors" {
    const Backend = struct {
        err: TableApi.ExecuteBatchError,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            request: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.err == error.InternalFailure)
                request.noteBatchFailure(error.InferenceProviderFailure);
            if (self.err == error.OutcomeUnknown) {
                const Report = struct {
                    fn onWorker(failure: *operation.BatchFailure) void {
                        failure.transaction_id = "00112233445566778899aabbccddeeff".*;
                    }
                };
                const worker = std.Thread.spawn(.{}, Report.onWorker, .{request.batch_failure.?}) catch return error.InternalFailure;
                worker.join();
            }
            return self.err;
        }
    };

    const cases = [_]struct {
        err: TableApi.ExecuteBatchError,
        status: u16,
        body: []const u8,
        json: bool = false,
        retry_after_seconds: ?u32 = null,
    }{
        .{ .err = error.GraphCycle, .status = 409, .body = "{\"code\":\"graph_cycle\",\"retryable\":false}", .json = true },
        .{ .err = error.GraphConstraintCapacity, .status = 503, .body = "{\"code\":\"graph_constraint_capacity\",\"retryable\":true}", .json = true },
        .{ .err = error.GraphConstraintNotReady, .status = 503, .body = "{\"code\":\"graph_constraint_not_ready\",\"retryable\":true}", .json = true },
        .{ .err = error.WriteUnavailable, .status = 503, .body = "write unavailable" },
        .{ .err = error.WritePrecommitReadUnavailable, .status = 503, .body = "{\"code\":\"transaction_precommit_read_unavailable\",\"message\":\"a required integrity read is unavailable; no mutation was admitted\",\"retryable\":true,\"retry_after_ms\":1000}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.ConstraintActivationUnavailable, .status = 503, .body = "{\"code\":\"constraint_activation_pending\",\"message\":\"constraint activation is not ready; no mutation was admitted\",\"retryable\":true,\"retry_after_ms\":1000}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.TransactionPrepareAbortedRowPolicyDenied, .status = 403, .body = "{\"status\":\"aborted\",\"error\":\"row_policy_denied\",\"code\":\"row_policy_denied\",\"message\":\"Row policy denied the write.\",\"retryable\":false}", .json = true },
        .{ .err = error.WriteDefinitelyAbortedUnavailable, .status = 503, .body = "{\"status\":\"aborted\",\"error\":\"transaction_precommit_aborted\",\"code\":\"transaction_precommit_aborted\",\"message\":\"The transaction did not commit. Retrying the batch is safe.\",\"retryable\":true,\"retry_after_ms\":1000}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.IntegrityTopologyBusy, .status = 409, .body = "{\"code\":\"integrity_topology_busy\",\"message\":\"table integrity topology is changing; retry this batch after publication\",\"retryable\":true,\"retry_after_ms\":1000}", .json = true, .retry_after_seconds = 1 },
        .{
            .err = error.OutcomeUnknown,
            .status = 409,
            .body = "{\"code\":\"transaction_outcome_unknown\",\"message\":\"transaction outcome is unknown; do not replay this stateless batch because it may already have committed\",\"retryable\":false,\"transaction_id\":\"00112233445566778899aabbccddeeff\",\"recovery\":\"use an explicit transaction session for client-retryable commits\"}",
            .json = true,
        },
        .{
            .err = error.InternalFailure,
            .status = 500,
            .body = "{\"error\":\"InferenceProviderFailure\",\"message\":\"batch failed\"}",
            .json = true,
        },
    };
    for (cases) |tc| {
        var backend = Backend{ .err = tc.err };
        var resp = try handleTableBatch(std.testing.allocator, "docs",
            \\{"inserts":{"doc-a":{"title":"alpha"}}}
        , backend.iface());
        defer resp.deinit(std.testing.allocator);

        try std.testing.expectEqual(tc.status, resp.status);
        try std.testing.expectEqualStrings(tc.body, resp.body);
        try std.testing.expectEqual(tc.json, resp.json);
        try std.testing.expectEqual(tc.retry_after_seconds, resp.retry_after_seconds);
        if (resp.status == 503) {
            const cause: []const u8 = switch (tc.err) {
                error.GraphConstraintCapacity => "graph_constraint_capacity",
                error.GraphConstraintNotReady => "graph_constraint_not_ready",
                error.WriteUnavailable => "write_unavailable",
                error.WritePrecommitReadUnavailable => "transaction_precommit_read_unavailable",
                error.ConstraintActivationUnavailable => "constraint_activation_pending",
                error.WriteDefinitelyAbortedUnavailable => "transaction_precommit_aborted",
                else => return error.UnexpectedWriteAvailabilityFailure,
            };
            try std.testing.expectEqualStrings(cause, query_contract.operation_trace.availabilityCause(QueryTemporarilyUnavailableReason, resp.status, resp.body));
        }
    }
    var routing = try precommitReadUnavailable(std.testing.allocator, .routing);
    defer routing.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("transaction_precommit_read_unavailable", query_contract.operation_trace.availabilityCause(QueryTemporarilyUnavailableReason, routing.status, routing.body));
    inline for (.{ "transaction_precommit_read_unavailable", "constraint_activation_pending", "storage_descriptor_pressure" }) |name| {
        inline for (.{ "code", "error" }) |field| {
            const private = "{\"" ++ field ++ "\":\"" ++ name ++ "_private\",\"message\":\"secret\"}";
            try std.testing.expectEqualStrings("unclassified_unavailable", query_contract.operation_trace.availabilityCause(QueryTemporarilyUnavailableReason, 503, private));
        }
    }

    // Rejecting today's attempt says nothing about an earlier submission
    // of the same key, including a reply lost before a voter replacement.
    for ([_]TableApi.ExecuteBatchError{ error.WriteDefinitelyAbortedUnavailable, error.WriteOutcomeUnknown, error.OutcomeUnknown }) |failure| {
        var backend = Backend{ .err = failure };
        var api = backend.iface();
        api.request.batch_identity = .{ .group = 7, .id = 11 };
        var resp = try handleTableBatch(std.testing.allocator, "docs",
            \\{"inserts":{"doc-a":{"title":"alpha"}},"sync_level":"write"}
        , api);
        defer resp.deinit(std.testing.allocator);
        try std.testing.expectEqual(409, resp.status);
        try std.testing.expect(resp.json);
        try std.testing.expectEqual(null, resp.retry_after_seconds);
        try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"code\":\"transaction_outcome_unknown\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp.body, "same Idempotency-Key") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp.body, "aborted") == null);
    }
}

test "public table batch handler returns accepted for durable pending commits" {
    const Backend = struct {
        fn iface() TableApi {
            return .{ .ptr = undefined, .request = .{}, .vtable = &.{
                .execute_table_batch = executeTableBatch,
                .execute_table_query_request = unsupportedQueryRequest,
                .execute_table_query_view = unsupportedQueryView,
                .execute_table_backup = unsupportedBackup,
                .execute_table_restore = unsupportedRestore,
                .execute_table_list_indexes = unsupportedListIndexes,
                .execute_table_get_index = unsupportedGetIndex,
                .execute_table_create_index = unsupportedCreateIndex,
                .execute_table_delete_index = unsupportedDeleteIndex,
            } };
        }

        fn executeTableBatch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest, ctx: operation.RequestContext) TableApi.ExecuteBatchError!void {
            if (ctx.batch_decision) |receipt| receipt.* = .{ .table_id = 9, .lineage = @splat(4), .instant = 123 };
            return error.CommittedPending;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"inserted\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"status\":\"committed_pending\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"revision_token\":\"rev3_") != null);
    var sync = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}},"sync_level":"write"}
    , Backend.iface());
    defer sync.deinit(std.testing.allocator);
    try std.testing.expect(std.mem.indexOf(u8, sync.body, "revision_token") == null);
}

test "public table batch handler identifies committed repair-required writes" {
    const Backend = struct {
        fn iface() TableApi {
            return .{ .ptr = undefined, .request = .{}, .vtable = &.{
                .execute_table_batch = executeTableBatch,
                .execute_table_query_request = unsupportedQueryRequest,
                .execute_table_query_view = unsupportedQueryView,
                .execute_table_backup = unsupportedBackup,
                .execute_table_restore = unsupportedRestore,
                .execute_table_list_indexes = unsupportedListIndexes,
                .execute_table_get_index = unsupportedGetIndex,
                .execute_table_create_index = unsupportedCreateIndex,
                .execute_table_delete_index = unsupportedDeleteIndex,
            } };
        }

        fn executeTableBatch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest, _: operation.RequestContext) TableApi.ExecuteBatchError!void {
            return error.CommittedRepairRequired;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"inserted\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"status\":\"committed_repair_required\"") != null);
}

test "serverless public table batch handler identifies committed graph metric rejections" {
    const Backend = struct {
        fn iface() TableApi {
            return .{ .ptr = undefined, .request = .{}, .vtable = &.{
                .execute_table_batch = executeTableBatch,
                .execute_table_query_request = unsupportedQueryRequest,
                .execute_table_query_view = unsupportedQueryView,
                .execute_table_backup = unsupportedBackup,
                .execute_table_restore = unsupportedRestore,
                .execute_table_list_indexes = unsupportedListIndexes,
                .execute_table_get_index = unsupportedGetIndex,
                .execute_table_create_index = unsupportedCreateIndex,
                .execute_table_delete_index = unsupportedDeleteIndex,
            } };
        }

        fn executeTableBatch(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db_mod.types.BatchRequest, _: operation.RequestContext) TableApi.ExecuteBatchError!void {
            return error.CommittedGraphMetricMaterializationRejected;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expect(resp.json);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"status\":\"committed_repair_required\",\"inserted\":1,\"deleted\":0,\"transformed\":0,\"failure\":{\"code\":\"graph_metric_materialization_rejected\",\"message\":\"graph metric materialization exceeded the serverless work budget; narrow the graph or metric edge filter, then update the metric configuration to rebuild\",\"reason\":\"build_budget_exceeded\",\"retryable\":false}}",
        resp.body,
    );
}

test "public table batch handler preserves ambiguous write outcomes" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.WriteOutcomeUnknown;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 409), resp.status);
    try std.testing.expectEqualStrings("write outcome unknown", resp.body);
}

test "public table batch handler exposes pending HA durability without claiming rollback" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.HAWriteDurabilityPending;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try std.testing.expectEqualStrings(
        "write committed locally; standby durability acknowledgment pending",
        resp.body,
    );
    try std.testing.expectEqualStrings("standby_durability_pending", query_contract.operation_trace.availabilityCause(QueryTemporarilyUnavailableReason, resp.status, resp.body));
}

test "public table batch handler maps doc identity unavailable errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            return error.DocIdentityUnavailable;
        }
    };

    var resp = try handleTableBatch(std.testing.allocator, "docs",
        \\{"inserts":{"doc-a":{"title":"alpha"}}}
    , Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try std.testing.expectEqualStrings("doc identity unavailable", resp.body);
}

test "public table batch handler maps HA write gate errors" {
    const Backend = struct {
        err: TableApi.ExecuteBatchError,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = executeTableBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBatch(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteBatchError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.err;
        }
    };

    const Case = struct {
        err: TableApi.ExecuteBatchError,
        body: []const u8,
    };
    const cases = [_]Case{
        .{ .err = error.HAReadOnlyStandby, .body = "standby is read-only" },
        .{ .err = error.HAPromotedStandbyRequiresPrimaryOpen, .body = "promoted standby requires primary open" },
        .{ .err = error.HAFencedPrimary, .body = "fenced primary rejects writes" },
    };

    for (cases) |tc| {
        var backend = Backend{ .err = tc.err };
        var resp = try handleTableBatch(std.testing.allocator, "docs",
            \\{"inserts":{"doc-a":{"title":"alpha"}}}
        , backend.iface());
        defer resp.deinit(std.testing.allocator);

        try std.testing.expectEqual(@as(u16, 409), resp.status);
        try std.testing.expectEqualStrings(tc.body, resp.body);
    }
}

test "public table query handler maps doc identity unavailable errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            return error.DocIdentityUnavailable;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}}}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try expectQueryTemporarilyUnavailableResponse(
        std.testing.allocator,
        resp,
        "doc_identity_unavailable",
        "doc identity unavailable",
    );
}

test "public table query reports the selected reranker candidate ceiling" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const cfg = reranking_contract.Config{
                .provider = .antfly,
                .field = "body",
                .candidate_count = reranking_contract.max_candidate_count + 1,
            };
            cfg.validate() catch |err| switch (err) {
                error.RerankerCandidateLimitExceeded => return error.RerankerCandidateLimitExceeded,
                else => return error.InvalidQueryRequest,
            };
            return error.InvalidQueryRequest;
        }
    };

    var response = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"full_text_search":{"query":"raft"},"reranker":{"provider":"antfly","model":"reranker","field":"body","candidate_count":1001}}
    , null, Backend.iface());
    defer response.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), response.status);
    var parsed = try std.json.parseFromSlice(
        RerankerCandidateLimitExceededError,
        std.testing.allocator,
        response.body,
        .{},
    );
    defer parsed.deinit();
    try std.testing.expectEqual(reranking_contract.Provider.antfly, parsed.value.provider);
    try std.testing.expectEqual(reranking_contract.max_candidate_count, parsed.value.maximum);
}

test "public table query handler preserves structured filter and hierarchy diagnostics" {
    const Backend = struct {
        err: TableApi.ExecuteQueryError,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.err;
        }
    };
    const Case = struct {
        err: TableApi.ExecuteQueryError,
        field: []const u8,
        status: u16,
    };
    const cases = [_]Case{
        .{ .err = error.InvalidFilterQueryRequest, .field = "filter_query", .status = 400 },
        .{ .err = error.InvalidExclusionQueryRequest, .field = "exclusion_query", .status = 400 },
        .{ .err = error.UnsupportedFilterQueryRequest, .field = "filter_query", .status = 422 },
        .{ .err = error.UnsupportedExclusionQueryRequest, .field = "exclusion_query", .status = 422 },
    };
    const body =
        \\{"filter_query":{"disjuncts":[{"query_string":"status:active"}]},"exclusion_query":{"disjuncts":[{"query_string":"status:deleted"}]}}
    ;
    const Parsed = struct {
        status: u16,
        field: []const u8,
        offending_node: []const u8,
        retryable: bool,
    };

    for (cases) |tc| {
        var backend = Backend{ .err = tc.err };
        var resp = try handleTableQueryRequest(
            std.testing.allocator,
            "docs",
            body,
            null,
            backend.iface(),
        );
        defer resp.deinit(std.testing.allocator);
        try std.testing.expectEqual(tc.status, resp.status);
        try std.testing.expect(resp.json);

        var parsed = try std.json.parseFromSlice(
            Parsed,
            std.testing.allocator,
            resp.body,
            .{ .ignore_unknown_fields = true },
        );
        defer parsed.deinit();
        try std.testing.expectEqual(tc.status, parsed.value.status);
        try std.testing.expectEqualStrings(tc.field, parsed.value.field);
        try std.testing.expectEqualStrings("query_string", parsed.value.offending_node);
        try std.testing.expect(!parsed.value.retryable);
    }

    var graph_backend = Backend{ .err = error.UnsupportedNodeFilterQuery };
    var graph_resp = try handleTableQueryRequest(std.testing.allocator, "docs", "{}", null, graph_backend.iface());
    defer graph_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), graph_resp.status);
    try std.testing.expectEqualStrings("unsupported graph node_filter.filter_query", graph_resp.body);

    var hierarchy_backend = Backend{ .err = error.UnsupportedHierarchyGrouping };
    var hierarchy_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{}",
        null,
        hierarchy_backend.iface(),
    );
    defer hierarchy_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), hierarchy_resp.status);
    try std.testing.expect(hierarchy_resp.json);
    var hierarchy_error = try std.json.parseFromSlice(UnsupportedHierarchyGroupingError, std.testing.allocator, hierarchy_resp.body, .{});
    defer hierarchy_error.deinit();
    try std.testing.expectEqualStrings("unsupported_hierarchy_grouping", hierarchy_error.value.@"error");
    try std.testing.expectEqualStrings("unit_identity_unavailable", hierarchy_error.value.reason);
    try std.testing.expectEqualStrings("hierarchy.group_by.level", hierarchy_error.value.field);
    try std.testing.expectEqualStrings("use_source_grouping_or_direct_members", hierarchy_error.value.action);
    try std.testing.expect(std.mem.indexOf(u8, hierarchy_error.value.message, "return_mode") == null);
    try std.testing.expect(!hierarchy_error.value.retryable);

    var failed_backend = Backend{ .err = error.DocumentArtifactPublicationFailed };
    var failed_response = try handleTableQueryRequest(std.testing.allocator, "docs", "{}", null, failed_backend.iface());
    defer failed_response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 409), failed_response.status);
    try std.testing.expect(failed_response.json);
    try std.testing.expect(failed_response.retry_after_seconds == null);
    const PublicationFailure = struct { code: []const u8, @"error": []const u8, message: []const u8, retryable: bool };
    var failure = try std.json.parseFromSlice(PublicationFailure, std.testing.allocator, failed_response.body, .{});
    defer failure.deinit();
    try std.testing.expectEqualStrings("document_artifact_publication_failed", failure.value.code);
    try std.testing.expectEqualStrings(failure.value.code, failure.value.@"error");
    try std.testing.expect(!failure.value.retryable);

    var unsupported_backend = Backend{ .err = error.UnsupportedQueryRequest };
    var unsupported_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{}",
        null,
        unsupported_backend.iface(),
    );
    defer unsupported_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), unsupported_resp.status);
    try std.testing.expect(unsupported_resp.json);
    var unsupported_error = try std.json.parseFromSlice(UnsupportedQueryError, std.testing.allocator, unsupported_resp.body, .{});
    defer unsupported_error.deinit();
    try std.testing.expectEqualStrings("unsupported_query_request", unsupported_error.value.@"error");
    try std.testing.expectEqualStrings("unsupported query request", unsupported_error.value.message);
    try std.testing.expect(!unsupported_error.value.retryable);
}

test "public table query handler preserves retryable failure status" {
    // Corrupt persistent storage is intentionally logged at error severity;
    // the strict CI runner requires tests to declare those exercised paths.
    @import("antfly_test_error_logs").expectErrorLogs(2);

    const Backend = struct {
        err: ?TableApi.ExecuteQueryError,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.err) |err| return err;
            return alloc.dupe(u8, "{\"hits\":[]}") catch return error.InternalFailure;
        }
    };
    const Case = struct {
        err: TableApi.ExecuteQueryError,
        status: u16,
        body: []const u8,
        json: bool = false,
        retry_after_seconds: ?u32 = null,
        unavailable_code: ?[]const u8 = null,
        unavailable_message: []const u8 = "",
    };
    const cases = [_]Case{
        .{ .err = error.MetricNotReady, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "metric_not_ready", .unavailable_message = "graph metric has no published generation" },
        .{ .err = error.MetricStale, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "metric_stale", .unavailable_message = "graph metric is awaiting a fresh generation" },
        .{ .err = error.QueryEmbeddingInputTooLarge, .status = 413, .body = "{\"code\":\"query_embedding_input_too_large\",\"message\":\"query embedding input too large\",\"retryable\":false}", .json = true },
        .{ .err = error.RerankTransientFailure, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "reranker_temporarily_unavailable", .unavailable_message = "reranker temporarily unavailable" },
        .{ .err = error.RerankRateLimited, .status = 429, .body = "{\"code\":\"reranker_rate_limited\",\"message\":\"reranker rate limited\",\"retryable\":true}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.RerankUpstreamFailure, .status = 502, .body = "{\"code\":\"reranker_upstream_failure\",\"message\":\"reranker provider failed\",\"retryable\":false}", .json = true },
        .{ .err = error.QueryEmbeddingOverloaded, .status = 429, .body = "{\"code\":\"query_embedding_overloaded\",\"message\":\"query embedding overloaded\",\"retryable\":true}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.EmbedRateLimited, .status = 429, .body = "{\"code\":\"query_embedding_rate_limited\",\"message\":\"query embedding rate limited\",\"retryable\":true}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.EmbedTransientFailure, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "query_embedding_temporarily_unavailable", .unavailable_message = "query embedding temporarily unavailable" },
        .{ .err = error.DistributedQueryUnavailable, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "distributed_query_unavailable", .unavailable_message = "distributed query unavailable" },
        .{ .err = error.DecisionLimitExceeded, .status = 422, .body = "{\"code\":\"decision_limit_exceeded\",\"message\":\"decision evaluation budget exceeded\",\"retryable\":false}", .json = true },
        .{ .err = error.EmbedUpstreamFailure, .status = 502, .body = "{\"code\":\"query_embedding_upstream_failure\",\"message\":\"query embedding provider failed\",\"retryable\":false}", .json = true },
        .{ .err = error.CapacityUnavailable, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "capacity_unavailable", .unavailable_message = "Insufficient disk capacity for the storage reservation. Check available space and the disk safety floor." },
        .{ .err = error.IndexRebuilding, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "index_rebuilding", .unavailable_message = "required index is rebuilding" },
        .{ .err = error.StorageReadTemporarilyUnavailable, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "storage_read_temporarily_unavailable", .unavailable_message = "storage read temporarily unavailable" },
        .{ .err = error.RetainedQuerySnapshotUnavailable, .status = 409, .body = "{\"error\":\"retained_query_snapshot_unavailable\"}", .json = true },
        .{ .err = error.HierarchyCursorStale, .status = 409, .body = "{\"status\":409,\"error\":\"hierarchy_cursor_stale\",\"message\":\"the source hierarchy changed after this cursor was issued\",\"action\":\"restart_hierarchy_traversal\",\"restart_without\":\"search_after\",\"retryable\":false}", .json = true },
        .{ .err = error.InvalidManifest, .status = 500, .body = "{\"code\":\"table_storage_unreadable\",\"error\":\"InvalidManifest\",\"message\":\"table storage unreadable\",\"retryable\":false}", .json = true },
        .{ .err = error.CorruptInput, .status = 500, .body = "{\"code\":\"table_storage_unreadable\",\"error\":\"CorruptInput\",\"message\":\"table storage unreadable\",\"retryable\":false}", .json = true },
        .{ .err = error.ReembedBudgetExceeded, .status = 422, .body = "{\"code\":\"reembed_budget_exceeded\",\"error\":\"reembed_budget_exceeded\",\"message\":\"re-embedding budget exceeded; increase reembed_budget_ms or set it to zero\",\"retryable\":false}", .json = true },
        .{ .err = error.ReembedSetupRetry, .status = 503, .body = "{\"code\":\"reembed_setup_retry\",\"error\":\"reembed_setup_retry\",\"message\":\"re-embedding provider setup temporarily unavailable\",\"retryable\":true}", .json = true, .retry_after_seconds = 1 },
        .{ .err = error.IncompletePublishedSnapshot, .status = 503, .body = "", .json = true, .retry_after_seconds = 1, .unavailable_code = "index_rebuilding", .unavailable_message = "required index is rebuilding" },
    };

    for (cases) |tc| {
        var backend = Backend{ .err = tc.err };
        var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
            \\{"query":{"match_all":{}}}
        , null, backend.iface());
        defer resp.deinit(std.testing.allocator);
        try std.testing.expectEqual(tc.status, resp.status);
        if (tc.unavailable_code) |code| {
            try expectQueryTemporarilyUnavailableResponse(std.testing.allocator, resp, code, tc.unavailable_message);
        } else {
            try std.testing.expectEqualStrings(tc.body, resp.body);
        }
        try std.testing.expectEqual(tc.json, resp.json);
        try std.testing.expectEqual(tc.retry_after_seconds, resp.retry_after_seconds);
        if (tc.err == error.ReembedSetupRetry) {
            backend.err = null;
            var retry = try handleTableQueryRequest(std.testing.allocator, "docs",
                \\{"query":{"match_all":{}}}
            , null, backend.iface());
            defer retry.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u16, 200), retry.status);
            try std.testing.expectEqualStrings("{\"hits\":[]}", retry.body);
        }
    }
}

test "public table query handler maps HA read gate errors" {
    const Backend = struct {
        err: TableApi.ExecuteQueryError,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.err;
        }
    };

    var primary_backend = Backend{ .err = error.ReadRequiresPrimary };
    var primary_resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}}}
    , null, primary_backend.iface());
    defer primary_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), primary_resp.status);
    try expectQueryTemporarilyUnavailableResponse(
        std.testing.allocator,
        primary_resp,
        "read_requires_primary",
        "read requires primary",
    );

    var lag_backend = Backend{ .err = error.ReadUnavailable };
    var lag_resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}}}
    , null, lag_backend.iface());
    defer lag_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), lag_resp.status);
    try expectQueryTemporarilyUnavailableResponse(
        std.testing.allocator,
        lag_resp,
        "standby_read_unavailable",
        "standby read unavailable",
    );
}

test "public table query handler returns json response" {
    const Backend = struct {
        called: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            body: []const u8,
            row_filter_json: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.called = true;
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            var parsed = std.json.parseFromSlice(metadata_openapi.QueryRequest, alloc, body, .{ .ignore_unknown_fields = true }) catch return error.InternalFailure;
            defer parsed.deinit();
            if (parsed.value.full_text_search == null) return error.InternalFailure;
            if (row_filter_json == null or !std.mem.eql(u8, row_filter_json.?, "{\"term\":{\"status\":\"published\"}}")) return error.InternalFailure;
            return alloc.dupe(u8, "{\"responses\":[]}") catch error.InternalFailure;
        }
    };

    var backend = Backend{};
    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"full_text_search":{"query":"alpha"}}
    , "{\"term\":{\"status\":\"published\"}}", backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expect(backend.called);
    try std.testing.expectEqualStrings("{\"responses\":[]}", resp.body);
}

test "public table query handler rejects only top-level internal fields" {
    const Backend = struct {
        called: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.called = true;
            return alloc.dupe(u8, "{\"responses\":[]}") catch error.InternalFailure;
        }
    };

    var rejected_backend = Backend{};
    var rejected = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"_identity_read_generation":1}
    , null, rejected_backend.iface());
    defer rejected.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), rejected.status);
    try std.testing.expect(!rejected_backend.called);

    var rejected_plain_generation_backend = Backend{};
    var rejected_plain_generation = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"with":{"visible":{"match_all":{}}},"identity_read_generation":1}
    , null, rejected_plain_generation_backend.iface());
    defer rejected_plain_generation.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), rejected_plain_generation.status);
    try std.testing.expect(!rejected_plain_generation_backend.called);

    var rejected_reassignment_backend = Backend{};
    var rejected_reassignment = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"allow_doc_identity_reassignment":true}
    , null, rejected_reassignment_backend.iface());
    defer rejected_reassignment.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), rejected_reassignment.status);
    try std.testing.expect(!rejected_reassignment_backend.called);

    var accepted_backend = Backend{};
    var accepted = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"full_text_search":{"query":"mentions \"_identity_read_generation\" and \"native_doc_id_constraints\""}}
    , null, accepted_backend.iface());
    defer accepted.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 200), accepted.status);
    try std.testing.expect(accepted_backend.called);
    try std.testing.expectEqualStrings("{\"responses\":[]}", accepted.body);
}

test "public table query handler maps backend errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            return error.InvalidQueryRequest;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"bad":true}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 400), resp.status);
    try std.testing.expectEqualStrings("invalid query request", resp.body);
}

test "public table query handler maps invalid exact sort diagnostics" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            db_mod.testing.recordSortRejectionDiagnostic(
                "_score",
                "invalid_sort_tuple",
                "non_numeric_score",
            );
            return error.InvalidQueryRequest;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"full_text_search":{"match":"raft","field":"body"},"order_by":[{"field":"_score","desc":true}]}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    try std.testing.expect(resp.json);
    var parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        message: []const u8,
        reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
    }, std.testing.allocator, resp.body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u16, 422), parsed.value.status);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.@"error");
    try std.testing.expectEqualStrings("exact sort is unsupported for this query", parsed.value.message);
    try std.testing.expectEqualStrings("invalid_sort_tuple", parsed.value.reason);
    try std.testing.expectEqualStrings("invalid_sort_tuple", parsed.value.sort_rejection_reason);
    try std.testing.expectEqualStrings("invalid_sort_tuple", parsed.value.sort_rejection_detail);
    try std.testing.expectEqualStrings("_score", parsed.value.sort_rejection_field);
}

test "public table query handler rejects unknown sort tuple properties before dispatch" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            return error.InternalFailure;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"order_by":[{"field":"created_at","descc":true}]}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    try std.testing.expect(resp.json);
    var parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
    }, std.testing.allocator, resp.body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();

    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.@"error");
    try std.testing.expectEqualStrings("invalid_sort_tuple", parsed.value.reason);
    try std.testing.expectEqualStrings("invalid_sort_tuple", parsed.value.sort_rejection_reason);
    try std.testing.expectEqualStrings("invalid_sort_tuple", parsed.value.sort_rejection_detail);
    try std.testing.expectEqualStrings("created_at", parsed.value.sort_rejection_field);
}

test "public table query handler maps candidate budget exhaustion" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            db_mod.testing.recordSortRejectionDiagnostic(
                "full_text_index_v0",
                "candidate_budget_exceeded",
                "text_field_sort_candidate_window",
            );
            return error.QueryCandidateBudgetExceeded;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"order_by":[{"field":"created_at"}]}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    try std.testing.expect(resp.json);
    var parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        message: []const u8,
        reason: []const u8,
        budget_rejection_reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
    }, std.testing.allocator, resp.body, .{});
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u16, 422), parsed.value.status);
    try std.testing.expectEqualStrings("query_candidate_budget_exceeded", parsed.value.@"error");
    try std.testing.expectEqualStrings("query candidate budget exceeded", parsed.value.message);
    try std.testing.expectEqualStrings("candidate_budget_exceeded", parsed.value.reason);
    try std.testing.expectEqualStrings("text_field_sort_candidate_window", parsed.value.budget_rejection_reason);
    try std.testing.expectEqualStrings("candidate_budget_exceeded", parsed.value.sort_rejection_reason);
    try std.testing.expectEqualStrings("candidate_budget_exceeded", parsed.value.sort_rejection_detail);
    try std.testing.expectEqualStrings("full_text_index_v0", parsed.value.sort_rejection_field);
}

test "serverless public table query handler maps aggregate graph metric budget exhaustion" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            return error.GraphMetricQueryBudgetExceeded;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"graph_metric":{"index":"graph_idx","metric":"pagerank"}}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    try std.testing.expect(resp.json);
    const parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        message: []const u8,
        retryable: bool,
        remediation: []const u8,
    }, std.testing.allocator, resp.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u16, 422), parsed.value.status);
    try std.testing.expectEqualStrings("graph_metric_query_budget_exceeded", parsed.value.@"error");
    try std.testing.expect(parsed.value.message.len > 0);
    try std.testing.expect(!parsed.value.retryable);
    try std.testing.expect(parsed.value.remediation.len > 0);
}

test "public table query handler maps exact graph execution failures" {
    const Kind = enum {
        work_budget,
        path_weight_domain,
        distinct_budget,
        anchor_filter,
        match_operation_limit,
        graph_query_mode,
        external_alias_filter,
        external_alias_source,
        reverse_variable_path,
        topology_changed,
    };
    const Backend = struct {
        fn iface(kind: *Kind) TableApi {
            return .{
                .ptr = kind,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            const kind: *Kind = @ptrCast(@alignCast(ptr));
            return switch (kind.*) {
                .work_budget => {
                    graph_work_budget_diagnostic.record("pattern", .{
                        .query_type = .pattern,
                        .index_name = "relationships",
                        .start_nodes = .{ .keys = &.{} },
                        .match_pattern = .{ .nodes = &.{}, .edges = &.{} },
                    }, .{ .dimension = .intermediate_states, .maximum = 100_000 });
                    return error.GraphWorkBudgetExceeded;
                },
                .path_weight_domain => {
                    graph_path_weight_diagnostic.record("strongest", .{
                        .query_type = .neighbors,
                        .index_name = "relationships",
                        .start_nodes = .{ .keys = &.{} },
                        .params = .{ .weight_mode = .max_weight },
                    }, error.GraphMaxWeightDomainViolation);
                    return error.GraphMaxWeightDomainViolation;
                },
                .distinct_budget => {
                    graph_distinct_budget_diagnostic.record("unique_people", .{
                        .dimension = .distinct_identities,
                        .maximum = 512,
                    });
                    return error.GraphDistinctBudgetExceeded;
                },
                .anchor_filter => error.GraphAnchorFilterRequiresIndex,
                .match_operation_limit => error.GraphMatchOperationLimitExceeded,
                .graph_query_mode => error.GraphQueryModeUnsupported,
                .external_alias_filter => {
                    graph_query_diagnostic.record("pattern", "match", .external_alias_document_filter_not_supported);
                    return error.GraphExternalAliasDocumentFilterUnsupported;
                },
                .external_alias_source => {
                    graph_query_diagnostic.record("pattern", "match", .external_alias_source_not_supported);
                    return error.GraphExternalAliasSourceUnsupported;
                },
                .reverse_variable_path => {
                    graph_query_diagnostic.record("pattern", "match", .reverse_variable_path_not_supported);
                    return error.GraphReverseVariablePathUnsupported;
                },
                .topology_changed => error.TopologyChanged,
            };
        }
    };

    var kind = Kind.work_budget;
    var work_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{\"query\":{\"match_all\":{}}}",
        null,
        Backend.iface(&kind),
    );
    defer work_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), work_resp.status);
    var work = try ant_json.parseFromSlice(
        metadata_openapi.QueryUnprocessableError,
        std.testing.allocator,
        work_resp.body,
        .{},
    );
    defer work.deinit();
    const work_error = switch (work.value) {
        .graph_work_budget_exceeded_error => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expect(!work_error.retryable);
    try std.testing.expectEqualStrings("pattern", work_error.operation);
    try std.testing.expectEqualStrings("match", work_error.mode);
    try std.testing.expectEqualStrings("intermediate_states", work_error.dimension);
    try std.testing.expectEqual(@as(u64, 100_000), work_error.maximum);

    kind = .path_weight_domain;
    var weight_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{\"query\":{\"match_all\":{}}}",
        null,
        Backend.iface(&kind),
    );
    defer weight_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), weight_resp.status);
    var weight = try ant_json.parseFromSlice(
        metadata_openapi.QueryUnprocessableError,
        std.testing.allocator,
        weight_resp.body,
        .{},
    );
    defer weight.deinit();
    const weight_error = switch (weight.value) {
        .graph_path_weight_domain_error => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expect(!weight_error.retryable);
    try std.testing.expectEqualStrings("strongest", weight_error.operation);
    try std.testing.expectEqual(.max_weight_product, weight_error.objective);

    kind = .distinct_budget;
    var resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{\"query\":{\"match_all\":{}}}",
        null,
        Backend.iface(&kind),
    );
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), resp.status);
    var distinct = try ant_json.parseFromSlice(
        metadata_openapi.QueryUnprocessableError,
        std.testing.allocator,
        resp.body,
        .{},
    );
    defer distinct.deinit();
    const distinct_error = switch (distinct.value) {
        .graph_distinct_budget_exceeded_error => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expect(!distinct_error.retryable);
    try std.testing.expectEqualStrings("unique_people", distinct_error.operation);
    try std.testing.expectEqualStrings("distinct_identities", distinct_error.dimension);
    try std.testing.expectEqual(@as(u64, 512), distinct_error.maximum);
    try std.testing.expect(distinct_error.remediation.len > 0);

    kind = .anchor_filter;
    var anchor_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{\"query\":{\"match_all\":{}}}",
        null,
        Backend.iface(&kind),
    );
    defer anchor_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), anchor_resp.status);
    var anchor = try ant_json.parseFromSlice(
        metadata_openapi.QueryUnprocessableError,
        std.testing.allocator,
        anchor_resp.body,
        .{},
    );
    defer anchor.deinit();
    const anchor_error = switch (anchor.value) {
        .graph_anchor_filter_requires_index_error => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expect(!anchor_error.retryable);

    kind = .match_operation_limit;
    var match_body = std.ArrayListUnmanaged(u8).empty;
    defer match_body.deinit(std.testing.allocator);
    try match_body.appendSlice(std.testing.allocator, "{\"graph_queries\":{");
    for (0..graph_query_mod.max_match_queries_per_request + 1) |i| {
        if (i > 0) try match_body.append(std.testing.allocator, ',');
        try match_body.print(std.testing.allocator, "\"q{d}\":{{\"match\":{{}}}}", .{i});
    }
    try match_body.appendSlice(std.testing.allocator, "}}");
    var limit_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        match_body.items,
        null,
        Backend.iface(&kind),
    );
    defer limit_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), limit_resp.status);
    var limit = try ant_json.parseFromSlice(
        metadata_openapi.QueryUnprocessableError,
        std.testing.allocator,
        limit_resp.body,
        .{},
    );
    defer limit.deinit();
    const limit_error = switch (limit.value) {
        .graph_match_operation_limit_exceeded_error => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expect(!limit_error.retryable);
    try std.testing.expectEqual(@as(u64, graph_query_mod.max_match_queries_per_request), limit_error.maximum);
    try std.testing.expectEqual(@as(u64, graph_query_mod.max_match_queries_per_request + 1), limit_error.actual);

    kind = .graph_query_mode;
    var cross_range_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{\"graph_queries\":{\"incoming\":{\"index\":\"relationships\",\"traverse\":{\"start\":{\"keys\":[\"doc:a\"]},\"direction\":\"in\"}}}}",
        null,
        Backend.iface(&kind),
    );
    defer cross_range_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 422), cross_range_resp.status);
    var graph_mode = try ant_json.parseFromSlice(
        metadata_openapi.QueryUnprocessableError,
        std.testing.allocator,
        cross_range_resp.body,
        .{},
    );
    defer graph_mode.deinit();
    const graph_mode_error = switch (graph_mode.value) {
        .graph_query_unsupported_error => |value| value,
        else => return error.TestUnexpectedResult,
    };
    try std.testing.expect(!graph_mode_error.retryable);
    try std.testing.expectEqualStrings("incoming", graph_mode_error.operation);
    try std.testing.expectEqualStrings("traverse", graph_mode_error.feature);
    try std.testing.expectEqualStrings("direction_must_be_out", graph_mode_error.reason);

    const CapabilityCase = struct { kind: Kind, reason: []const u8 };
    const capability_cases = [_]CapabilityCase{
        .{ .kind = .external_alias_filter, .reason = "external_alias_document_filter_not_supported" },
        .{ .kind = .external_alias_source, .reason = "external_alias_source_not_supported" },
        .{ .kind = .reverse_variable_path, .reason = "reverse_variable_path_not_supported" },
    };
    for (capability_cases) |case| {
        kind = case.kind;
        var capability_resp = try handleTableQueryRequest(
            std.testing.allocator,
            "docs",
            "{\"graph_queries\":{\"first_walk\":{\"index\":\"relationships\",\"traverse\":{\"start\":{\"keys\":[\"doc:a\"]}}},\"pattern\":{\"index\":\"relationships\",\"match\":{\"anchor\":\"a\",\"nodes\":{\"a\":{}},\"edges\":[]},\"return\":{\"bindings\":[\"a\"]}}}}",
            null,
            Backend.iface(&kind),
        );
        defer capability_resp.deinit(std.testing.allocator);
        try std.testing.expectEqual(@as(u16, 422), capability_resp.status);
        var capability = try ant_json.parseFromSlice(
            metadata_openapi.QueryUnprocessableError,
            std.testing.allocator,
            capability_resp.body,
            .{},
        );
        defer capability.deinit();
        const capability_error = switch (capability.value) {
            .graph_query_unsupported_error => |value| value,
            else => return error.TestUnexpectedResult,
        };
        try std.testing.expectEqualStrings(case.reason, capability_error.reason);
        try std.testing.expectEqualStrings("pattern", capability_error.operation);
        try std.testing.expectEqualStrings("match", capability_error.feature);
    }

    kind = .topology_changed;
    var topology_resp = try handleTableQueryRequest(
        std.testing.allocator,
        "docs",
        "{\"graph_queries\":{\"neighbors\":{\"index\":\"relationships\",\"traverse\":{\"start\":{\"keys\":[\"doc:a\"]}}}}}",
        null,
        Backend.iface(&kind),
    );
    defer topology_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 409), topology_resp.status);
    try ant_json.testing.expectSubsetJsonText(
        std.testing.allocator,
        "{\"status\":409,\"error\":\"topology_changed\",\"action\":\"retry_query\",\"retryable\":true}",
        topology_resp.body,
    );
}

test "unsupported graph diagnostics identify the rejected operation feature" {
    const Case = struct {
        body: []const u8,
        operation: []const u8,
        feature: []const u8,
        reason: []const u8,
        message: ?[]const u8 = null,
    };
    const cases = [_]Case{
        .{
            .body = "{\"graph_queries\":{\"incoming\":{\"index\":\"g\",\"traverse\":{\"start\":{\"identities\":[{\"table\":\"entities\",\"key\":\"concept/a\"}]},\"direction\":\"in\",\"deduplicate_nodes\":false}}}}",
            .operation = "incoming",
            .feature = "traverse",
            .reason = "deduplicate_nodes_must_be_true",
            .message = "coordinator graph traversal requires deduplicate_nodes=true; use one traversal per seed with include_paths=true to retain seed provenance",
        },
        .{
            .body = "{\"expand_strategy\":\"union\",\"graph_queries\":{}}",
            .operation = "$request",
            .feature = "expand_strategy",
            .reason = "expand_strategy_not_supported",
            .message = "expand_strategy is a legacy graph_searches result-merging control; remove it when using graph_queries and consume the named typed graph_results directly",
        },
    };

    for (cases) |case| {
        const body = try graphQueryUnsupportedBody(std.testing.allocator, case.body);
        defer std.testing.allocator.free(body);
        var parsed = try ant_json.parseFromSlice(
            metadata_openapi.GraphQueryUnsupportedError,
            std.testing.allocator,
            body,
            .{},
        );
        defer parsed.deinit();
        try std.testing.expectEqualStrings(case.operation, parsed.value.operation);
        try std.testing.expectEqualStrings(case.feature, parsed.value.feature);
        try std.testing.expectEqualStrings(case.reason, parsed.value.reason);
        if (case.message) |message| try std.testing.expectEqualStrings(message, parsed.value.message);
    }
}

test "unsupported graph diagnostics identify the rejected operation feature across named operations" {
    const distributed_graph = @import("distributed_graph.zig");
    var diagnostic_context: query_request_diagnostics.Context = .{};
    const diagnostic_scope = query_request_diagnostics.Scope.init(&diagnostic_context);
    defer diagnostic_scope.deinit();
    const queries = [_]db_mod.types.NamedGraphQuery{
        .{ .name = "supported_incoming", .query = .{
            .query_type = .traverse,
            .index_name = "knowledge",
            .start_nodes = .{ .identities = &.{.{ .table = "concepts", .key = "antfly" }} },
            .params = .{ .direction = .in },
        } },
        .{ .name = "weighted_incoming", .query = .{
            .query_type = .traverse,
            .index_name = "knowledge",
            .start_nodes = .{ .identities = &.{.{ .table = "concepts", .key = "antfly" }} },
            .params = .{ .direction = .in, .weight_mode = .min_weight },
        } },
    };
    const req: db_mod.types.SearchRequest = .{
        .graph_queries = &queries,
        .graph_query_diagnostic_sink = graph_query_diagnostic.sink(),
    };
    try std.testing.expect(!distributed_graph.supportsCrossRange(req));
    // Planning probes must not publish a rejection into another execution.
    try std.testing.expect(graph_query_diagnostic.take() == null);
    try std.testing.expectError(error.GraphQueryModeUnsupported, distributed_graph.rejectUnsupportedCrossRange(req));
    // The typed execution diagnostic must survive without reverse-engineering
    // the original request, including strategies from non-canonical callers.
    const body = try graphQueryUnsupportedBody(std.testing.allocator, "{}");
    defer std.testing.allocator.free(body);
    var parsed = try ant_json.parseFromSlice(metadata_openapi.GraphQueryUnsupportedError, std.testing.allocator, body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("weighted_incoming", parsed.value.operation);
    try std.testing.expectEqualStrings("traverse", parsed.value.feature);
    try std.testing.expectEqualStrings("weight_mode_must_be_min_hops", parsed.value.reason);
}

test "runtime graph capability diagnostics preserve the failing named operation" {
    var diagnostic_context: query_request_diagnostics.Context = .{};
    const diagnostic_scope = query_request_diagnostics.Scope.init(&diagnostic_context);
    defer diagnostic_scope.deinit();
    graph_query_diagnostic.reset();
    graph_query_diagnostic.record(
        "later_match",
        "match",
        .external_alias_source_not_supported,
    );
    const body = try graphQueryCapabilityUnsupportedBody(
        std.testing.allocator,
        "{\"graph_queries\":{\"first_walk\":{\"index\":\"g\",\"traverse\":{\"start\":{\"keys\":[\"a\"]}}},\"later_match\":{\"index\":\"g\",\"match\":{}}}}",
        "external_alias_source_not_supported",
    );
    defer std.testing.allocator.free(body);
    var parsed = try ant_json.parseFromSlice(
        metadata_openapi.GraphQueryUnsupportedError,
        std.testing.allocator,
        body,
        .{},
    );
    defer parsed.deinit();
    try std.testing.expectEqualStrings("later_match", parsed.value.operation);
    try std.testing.expectEqualStrings("match", parsed.value.feature);
    try std.testing.expectEqualStrings("external_alias_source_not_supported", parsed.value.reason);
}

test "recorded graph diagnostics explain serverless legacy rejection" {
    var diagnostic_context: query_request_diagnostics.Context = .{};
    const diagnostic_scope = query_request_diagnostics.Scope.init(&diagnostic_context);
    defer diagnostic_scope.deinit();
    graph_query_diagnostic.reset();
    defer graph_query_diagnostic.reset();
    graph_query_diagnostic.record(
        "$request",
        "graph_searches",
        .legacy_graph_searches_not_supported,
    );

    const body = try graphQueryUnsupportedBody(
        std.testing.allocator,
        "{\"graph_searches\":{\"neighbors\":{\"type\":\"neighbors\"}}}",
    );
    defer std.testing.allocator.free(body);
    var parsed = try ant_json.parseFromSlice(
        metadata_openapi.GraphQueryUnsupportedError,
        std.testing.allocator,
        body,
        .{},
    );
    defer parsed.deinit();

    try std.testing.expectEqualStrings("$request", parsed.value.operation);
    try std.testing.expectEqualStrings("graph_searches", parsed.value.feature);
    try std.testing.expectEqualStrings(
        "legacy_graph_searches_not_supported",
        parsed.value.reason,
    );
    try std.testing.expectEqualStrings(
        "use named operations under graph_queries; graph_searches was removed in v0.4",
        parsed.value.message,
    );
}

test "recorded graph diagnostics identify unsupported request controls" {
    var diagnostic_context: query_request_diagnostics.Context = .{};
    const diagnostic_scope = query_request_diagnostics.Scope.init(&diagnostic_context);
    defer diagnostic_scope.deinit();
    graph_query_diagnostic.reset();
    defer graph_query_diagnostic.reset();
    graph_query_diagnostic.record(
        "$request",
        "order_by",
        .request_control_not_supported,
    );

    const body = try graphQueryUnsupportedBody(
        std.testing.allocator,
        "{\"graph_queries\":{\"walk\":{\"index\":\"g\",\"match\":{}}},\"order_by\":[{\"field\":\"created_at\"}]}",
    );
    defer std.testing.allocator.free(body);
    var parsed = try ant_json.parseFromSlice(
        metadata_openapi.GraphQueryUnsupportedError,
        std.testing.allocator,
        body,
        .{},
    );
    defer parsed.deinit();

    try std.testing.expectEqualStrings("$request", parsed.value.operation);
    try std.testing.expectEqualStrings("order_by", parsed.value.feature);
    try std.testing.expectEqualStrings("request_control_not_supported", parsed.value.reason);
    try std.testing.expectEqualStrings(
        "this request control cannot be combined with exact graph execution in this runtime; remove the field or run the graph query separately",
        parsed.value.message,
    );
}

test "public table query handler maps unsupported exact sort" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            return error.UnsupportedExactSort;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"order_by":[{"field":"created_at"}]}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    try std.testing.expect(resp.json);
    var parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        message: []const u8,
        reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
    }, std.testing.allocator, resp.body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u16, 422), parsed.value.status);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.@"error");
    try std.testing.expectEqualStrings("exact sort is unsupported for this query", parsed.value.message);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.reason);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.sort_rejection_reason);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.sort_rejection_detail);
    try std.testing.expectEqualStrings("", parsed.value.sort_rejection_field);
}

test "public table query handler exposes stable count-only sort rejection reason" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            db_mod.testing.recordSortRejectionDiagnostic(
                "*",
                "unsupported_exact_sort",
                "count_only_ordered_page",
            );
            return error.UnsupportedExactSort;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"count":true,"order_by":[{"field":"created_at"}]}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    var parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
    }, std.testing.allocator, resp.body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u16, 422), parsed.value.status);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.@"error");
    try std.testing.expectEqualStrings("count_only_ordered_page", parsed.value.reason);
    try std.testing.expectEqualStrings("count_only_ordered_page", parsed.value.sort_rejection_reason);
    try std.testing.expectEqualStrings("count_only_ordered_page", parsed.value.sort_rejection_detail);
    try std.testing.expectEqualStrings("*", parsed.value.sort_rejection_field);
}

test "public table query handler surfaces exact sort rejection diagnostics" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = executeTableQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryRequest(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: ?[]const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryError![]u8 {
            db_mod.testing.recordSortRejectionDiagnostic(
                "created_at",
                "missing_doc_values_coverage",
                "missing_doc_values_section",
            );
            return error.UnsupportedExactSort;
        }
    };

    var resp = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"query":{"match_all":{}},"order_by":[{"field":"created_at"}]}
    , null, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    var parsed = try std.json.parseFromSlice(struct {
        status: u16,
        @"error": []const u8,
        message: []const u8,
        reason: []const u8,
        sort_rejection_reason: []const u8,
        sort_rejection_detail: []const u8,
        sort_rejection_field: []const u8,
    }, std.testing.allocator, resp.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u16, 422), parsed.value.status);
    try std.testing.expectEqualStrings("unsupported_exact_sort", parsed.value.@"error");
    try std.testing.expectEqualStrings("exact sort is unsupported for this query", parsed.value.message);
    try std.testing.expectEqualStrings("field_not_sort_ready", parsed.value.reason);
    try std.testing.expectEqualStrings("field_not_sort_ready", parsed.value.sort_rejection_reason);
    try std.testing.expectEqualStrings("field_not_sort_ready", parsed.value.sort_rejection_detail);
    try std.testing.expectEqualStrings("created_at", parsed.value.sort_rejection_field);
}

test "public table query view handler maps doc identity unavailable errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = executeTableQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryView(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: TableApi.TableQueryView,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryViewError![]u8 {
            return error.DocIdentityUnavailable;
        }
    };

    var resp = try handleTableQueryView(std.testing.allocator, "docs", .latest, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try expectQueryTemporarilyUnavailableResponse(
        std.testing.allocator,
        resp,
        "doc_identity_unavailable",
        "doc identity unavailable",
    );
}

test "public table query view handler maps HA read gate errors" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = executeTableQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryView(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: TableApi.TableQueryView,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryViewError![]u8 {
            return error.ReadRequiresPrimary;
        }
    };

    var resp = try handleTableQueryView(std.testing.allocator, "docs", .latest, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 503), resp.status);
    try expectQueryTemporarilyUnavailableResponse(
        std.testing.allocator,
        resp,
        "read_requires_primary",
        "read requires primary",
    );
}

test "public table query view handler returns json response" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = executeTableQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableQueryView(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            view: TableApi.TableQueryView,
            _: operation.RequestContext,
        ) TableApi.ExecuteQueryViewError![]u8 {
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (view != .latest) return error.InternalFailure;
            return alloc.dupe(u8, "{\"table_name\":\"docs\",\"view\":\"latest\"}") catch error.InternalFailure;
        }
    };

    var resp = try handleTableQueryView(std.testing.allocator, "docs", .latest, Backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expectEqualStrings("{\"table_name\":\"docs\",\"view\":\"latest\"}", resp.body);
}

test "public table backup handler maps unsupported multi-range error" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = executeTableBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBackup(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: backups_api.BackupFormat,
            _: ?backups_api.TableBackupFence,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: *TableApi.BackupExecutionReceipt,
            _: operation.RequestContext,
        ) TableApi.ExecuteBackupError!void {
            return error.UnsupportedMultiRangeTable;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableBackup(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 400), resp.status);
    try std.testing.expectEqualStrings("backup does not support multi-range tables", resp.body);
}

test "public table backup handler rejects an existing backup id" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = executeTableBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBackup(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: backups_api.BackupFormat,
            _: ?backups_api.TableBackupFence,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: *TableApi.BackupExecutionReceipt,
            _: operation.RequestContext,
        ) TableApi.ExecuteBackupError!void {
            return error.BackupAlreadyExists;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableBackup(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 409), resp.status);
    try ant_json.testing.expectEqualJsonText(std.testing.allocator, backups_api.backup_already_exists_body, resp.body);
}

test "public table backup handler exposes non-retryable fenced outcomes" {
    const Backend = struct {
        failure: TableApi.ExecuteBackupError,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = executeTableBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBackup(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: backups_api.BackupFormat,
            _: ?backups_api.TableBackupFence,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            receipt: *TableApi.BackupExecutionReceipt,
            _: operation.RequestContext,
        ) TableApi.ExecuteBackupError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.failure == error.BackupOutcomeAmbiguous)
                receipt.recordArtifactBackupId("artifact-123");
            return self.failure;
        }
    };

    const cases = [_]struct { failure: TableApi.ExecuteBackupError, status: u16 = 409, expected: []const u8 }{
        .{ .failure = error.CatalogChanged, .expected = backups_api.catalog_changed_body },
        .{ .failure = error.BackupSealWalBudgetExceeded, .expected = backups_api.backup_wal_budget_body },
        .{
            .failure = error.BackupOutcomeAmbiguous,
            .expected = "{\"code\":\"backup_outcome_ambiguous\",\"error\":\"backup outcome is ambiguous; inspect the backup id before retrying\",\"message\":\"backup outcome is ambiguous; inspect the backup id and artifact id before retrying\",\"retryable\":false,\"backup_id\":\"snap\",\"artifact_backup_id\":\"artifact-123\"}",
        },
        .{
            .failure = error.UnsupportedBackupMigrationState,
            .status = 400,
            .expected = "{\"error\":\"backup does not support active schema migration\"}",
        },
    };
    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    for (cases) |case| {
        var backend = Backend{ .failure = case.failure };
        var resp = try handleTableBackup(
            std.testing.allocator,
            "docs",
            "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
            backend.iface(),
            null,
            &node_config,
            null,
            null,
        );
        defer resp.deinit(std.testing.allocator);
        try std.testing.expectEqual(case.status, resp.status);
        try std.testing.expect(resp.json);
        try ant_json.testing.expectEqualJsonText(std.testing.allocator, case.expected, resp.body);
    }
}

test "public table backup handler accepts portable format" {
    const Backend = struct {
        seen_portable: bool = false,
        seen_connection: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = executeTableBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableBackup(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            format: backups_api.BackupFormat,
            _: ?backups_api.TableBackupFence,
            _: []const u8,
            connection: []const u8,
            _: *backups_api.BackupLocation,
            _: *TableApi.BackupExecutionReceipt,
            _: operation.RequestContext,
        ) TableApi.ExecuteBackupError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.seen_portable = format == .portable;
            self.seen_connection = std.mem.eql(u8, connection, "test-backups");
        }
    };

    var backend = Backend{};
    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableBackup(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\",\"format\":\"portable\"}",
        backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 201), resp.status);
    try std.testing.expect(backend.seen_portable);
    try std.testing.expect(backend.seen_connection);
}

test "public table restore handler maps target already exists" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = executeTableRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableRestore(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: operation.RequestContext,
        ) TableApi.ExecuteRestoreError!void {
            return error.TableAlreadyExists;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableRestore(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 400), resp.status);
    try std.testing.expectEqualStrings("restore target already exists", resp.body);
}

test "public table restore handler maps unsupported multi-range error" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = executeTableRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableRestore(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: operation.RequestContext,
        ) TableApi.ExecuteRestoreError!void {
            return error.UnsupportedMultiRangeTable;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableRestore(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 400), resp.status);
    try std.testing.expectEqualStrings("restore does not support multi-range tables", resp.body);
}

test "public table restore handler reports artifact integrity failures" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = executeTableRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableRestore(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: operation.RequestContext,
        ) TableApi.ExecuteRestoreError!void {
            return error.BackupIntegrityFailure;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableRestore(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 422), resp.status);
    try std.testing.expectEqualStrings(backups_api.integrity_failure_message, resp.body);
}

test "public table restore handler reports committed durability pending" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = executeTableRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableRestore(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: operation.RequestContext,
        ) TableApi.ExecuteRestoreError!void {
            return error.RestoreDurabilityPending;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableRestore(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expectEqualStrings("{\"restore\":\"committed\",\"durability\":\"pending\"}", resp.body);
}

test "public table restore handler reports confirmed durability" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = executeTableRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                },
            };
        }

        fn executeTableRestore(
            _: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: *backups_api.BackupLocation,
            _: operation.RequestContext,
        ) TableApi.ExecuteRestoreError!void {
            return error.RestoreDurabilityConfirmed;
        }
    };

    var node_config = try testBackupNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var resp = try handleTableRestore(
        std.testing.allocator,
        "docs",
        "{\"backup_id\":\"snap\",\"location\":\"file:///tmp/out\",\"connection\":\"test-backups\"}",
        Backend.iface(),
        null,
        &node_config,
        null,
        null,
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expectEqualStrings("{\"restore\":\"committed\",\"durability\":\"durable\"}", resp.body);
}

test "public document artifact manifest handlers map HA read gate errors" {
    const Backend = struct {
        storage_unavailable: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                    .execute_document_artifact_manifest = executeDocumentArtifactManifest,
                    .execute_document_artifact_manifests = executeDocumentArtifactManifests,
                },
            };
        }

        fn executeDocumentArtifactManifest(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteDocumentArtifactManifestError!db_mod.types.DocumentArtifactManifest {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.storage_unavailable) return error.StorageReadTemporarilyUnavailable;
            return error.ReadUnavailable;
        }

        fn executeDocumentArtifactManifests(
            ptr: *anyopaque,
            _: std.mem.Allocator,
            _: []const u8,
            _: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteDocumentArtifactManifestsError!db_mod.types.DocumentArtifactManifestList {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.storage_unavailable) return error.StorageReadTemporarilyUnavailable;
            return error.ReadRequiresPrimary;
        }
    };

    var backend = Backend{};

    var manifest_resp = try handleDocumentArtifactManifest(
        std.testing.allocator,
        "docs",
        "doc:a",
        "document_units_v1",
        .{},
        backend.iface(),
    );
    defer manifest_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), manifest_resp.status);
    try std.testing.expectEqualStrings("standby read unavailable", manifest_resp.body);

    var list_resp = try handleDocumentArtifactManifests(
        std.testing.allocator,
        "docs",
        "doc:a",
        .{},
        backend.iface(),
    );
    defer list_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), list_resp.status);
    try std.testing.expectEqualStrings("read requires primary", list_resp.body);

    backend.storage_unavailable = true;
    var storage_resp = try handleDocumentArtifactManifest(
        std.testing.allocator,
        "docs",
        "doc:a",
        "document_units_v1",
        .{},
        backend.iface(),
    );
    defer storage_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), storage_resp.status);
    try std.testing.expect(storage_resp.json);
    try std.testing.expectEqual(@as(?u32, 1), storage_resp.retry_after_seconds);
    try std.testing.expectEqualStrings(
        "{\"code\":\"storage_read_temporarily_unavailable\",\"message\":\"storage read temporarily unavailable\",\"retryable\":true}",
        storage_resp.body,
    );

    var storage_list_resp = try handleDocumentArtifactManifests(
        std.testing.allocator,
        "docs",
        "doc:a",
        .{},
        backend.iface(),
    );
    defer storage_list_resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), storage_list_resp.status);
    try std.testing.expect(storage_list_resp.json);
    try std.testing.expectEqual(@as(?u32, 1), storage_list_resp.retry_after_seconds);
}

test "public document artifact manifest handler returns summary and raw state" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                    .execute_document_artifact_manifest = executeDocumentArtifactManifest,
                    .execute_document_artifact_manifests = executeDocumentArtifactManifests,
                },
            };
        }

        fn makeManifest(
            alloc: std.mem.Allocator,
            doc_key: []const u8,
            artifact_name: []const u8,
        ) TableApi.ExecuteDocumentArtifactManifestError!db_mod.types.DocumentArtifactManifest {
            return .{
                .document_id = alloc.dupe(u8, doc_key) catch return error.InternalFailure,
                .artifact_name = alloc.dupe(u8, artifact_name) catch return error.InternalFailure,
                .artifact_id = alloc.dupe(u8, "af1:asset:doc:a:document_units_v1") catch return error.InternalFailure,
                .manifest_json = alloc.dupe(u8, "{\"manifest_version\":2}") catch return error.InternalFailure,
                .state_json = alloc.dupe(u8, "{\"kind\":\"document_extraction_state_v1\"}") catch return error.InternalFailure,
                .generation = 7,
                .route_type = alloc.dupe(u8, "text") catch return error.InternalFailure,
                .unit_count = 2,
                .chunk_count = 3,
                .child_range_count = 1,
                .merge_status = alloc.dupe(u8, "converged") catch return error.InternalFailure,
                .merge_operation_count = 4,
                .reprocess = .{ .requested_generation = 8, .status = .pending },
            };
        }

        fn executeDocumentArtifactManifest(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteDocumentArtifactManifestError!db_mod.types.DocumentArtifactManifest {
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (!std.mem.eql(u8, doc_key, "doc:a")) return error.InternalFailure;
            if (std.mem.eql(u8, artifact_name, "oversized")) return error.ResourceBudgetExceeded;
            if (!std.mem.eql(u8, artifact_name, "document_units_v1")) return error.InternalFailure;
            return makeManifest(alloc, doc_key, artifact_name);
        }

        fn executeDocumentArtifactManifests(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteDocumentArtifactManifestsError!db_mod.types.DocumentArtifactManifestList {
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (!std.mem.eql(u8, doc_key, "doc:a")) return error.InternalFailure;
            const document_id = alloc.dupe(u8, doc_key) catch return error.InternalFailure;
            errdefer alloc.free(document_id);
            var artifacts = alloc.alloc(db_mod.types.DocumentArtifactManifest, 1) catch return error.InternalFailure;
            errdefer alloc.free(artifacts);
            artifacts[0] = makeManifest(alloc, doc_key, "document_units_v1") catch return error.InternalFailure;
            return .{
                .document_id = document_id,
                .artifacts = artifacts,
            };
        }
    };

    var limited = try handleDocumentArtifactManifest(std.testing.allocator, "docs", "doc:a", "oversized", .{ .detail = .raw }, Backend.iface());
    defer limited.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 413), limited.status);
    const limit_json = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, limited.body, .{});
    defer limit_json.deinit();
    try std.testing.expectEqualStrings("inspection_limit_exceeded", limit_json.value.object.get("code").?.string);
    try std.testing.expect(!limit_json.value.object.get("retryable").?.bool);
    try std.testing.expectEqual(@as(i64, 512), limit_json.value.object.get("limits").?.object.get("scan_visits").?.integer);

    var resp = try handleDocumentArtifactManifest(
        std.testing.allocator,
        "docs",
        "doc:a",
        "document_units_v1",
        .{ .detail = .raw },
        Backend.iface(),
    );
    defer resp.deinit(std.testing.allocator);

    const Parsed = struct {
        document_id: []const u8,
        generation: u64,
        route_type: []const u8,
        unit_count: usize,
        manifest_json: []const u8,
        state_json: ?[]const u8,
        reprocess: ?db_mod.types.DocumentArtifactReprocessStatus = null,
    };
    var parsed = try std.json.parseFromSlice(Parsed, std.testing.allocator, resp.body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expectEqualStrings("doc:a", parsed.value.document_id);
    try std.testing.expectEqual(@as(u64, 7), parsed.value.generation);
    try std.testing.expectEqual(@as(u64, 8), parsed.value.reprocess.?.requested_generation);
    try std.testing.expectEqual(.pending, parsed.value.reprocess.?.status);
    try std.testing.expectEqualStrings("text", parsed.value.route_type);
    try std.testing.expectEqual(@as(usize, 2), parsed.value.unit_count);
    try std.testing.expectEqualStrings("{\"manifest_version\":2}", parsed.value.manifest_json);
    try std.testing.expectEqualStrings("{\"kind\":\"document_extraction_state_v1\"}", parsed.value.state_json.?);

    var list_resp = try handleDocumentArtifactManifests(
        std.testing.allocator,
        "docs",
        "doc:a",
        .{ .detail = .raw },
        Backend.iface(),
    );
    defer list_resp.deinit(std.testing.allocator);
    const ParsedList = struct {
        document_id: []const u8,
        artifacts: []const Parsed,
    };
    var parsed_list = try std.json.parseFromSlice(ParsedList, std.testing.allocator, list_resp.body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed_list.deinit();

    try std.testing.expectEqual(@as(u16, 200), list_resp.status);
    try std.testing.expectEqualStrings("doc:a", parsed_list.value.document_id);
    try std.testing.expectEqual(@as(usize, 1), parsed_list.value.artifacts.len);
    try std.testing.expect(parsed_list.value.artifacts[0].reprocess == null);
    try std.testing.expectEqualStrings("doc:a", parsed_list.value.artifacts[0].document_id);
    try std.testing.expectEqual(@as(u64, 7), parsed_list.value.artifacts[0].generation);

    var summary_resp = try handleDocumentArtifactManifest(
        std.testing.allocator,
        "docs",
        "doc:a",
        "document_units_v1",
        .{ .detail = .summary },
        Backend.iface(),
    );
    defer summary_resp.deinit(std.testing.allocator);
    var parsed_summary = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, summary_resp.body, .{});
    defer parsed_summary.deinit();
    try std.testing.expect(parsed_summary.value.object.get("manifest_json") == null);
    try std.testing.expect(parsed_summary.value.object.get("state_json") == null);
}

test "public document artifact reprocess handler returns accepted" {
    const Backend = struct {
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                    .execute_reprocess_document_artifact = executeReprocessDocumentArtifact,
                },
            };
        }

        fn executeReprocessDocumentArtifact(
            _: *anyopaque,
            _: std.mem.Allocator,
            table_name: []const u8,
            doc_key: []const u8,
            artifact_name: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteReprocessDocumentArtifactError!db_mod.types.DocumentArtifactReprocessAcceptance {
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (std.mem.eql(u8, doc_key, "doc:moved")) return error.ArtifactPublicationPending;
            if (std.mem.eql(u8, doc_key, "doc:retry")) return error.InferenceUnavailable;
            if (!std.mem.eql(u8, doc_key, "doc:a")) return error.InternalFailure;
            if (!std.mem.eql(u8, artifact_name, "document_units_v1")) return error.InternalFailure;
            return .{ .handled = true, .accepted_sequence = 41 };
        }
    };

    var resp = try handleReprocessDocumentArtifact(
        std.testing.allocator,
        "docs",
        "doc:a",
        "document_units_v1",
        Backend.iface(),
    );
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expectEqualStrings("{\"reprocess\":\"triggered\",\"accepted_sequence\":41}", resp.body);
    var moved = try handleReprocessDocumentArtifact(std.testing.allocator, "docs", "doc:moved", "document_units_v1", Backend.iface());
    defer moved.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), moved.status);
    var retry = try handleReprocessDocumentArtifact(std.testing.allocator, "docs", "doc:retry", "document_units_v1", Backend.iface());
    defer retry.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), retry.status);
    var body = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, retry.body, .{});
    defer body.deinit();
    try std.testing.expectEqualStrings("artifact_inference_unavailable", body.value.object.get("error").?.string);
    try std.testing.expect(body.value.object.get("retryable").?.bool);
}

test "public document artifact range reprocess handler returns bounded summary" {
    const Backend = struct {
        var expected_selection: db_mod.types.ArtifactReprocessSelection = .incomplete;
        fn iface() TableApi {
            return .{
                .ptr = undefined,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                    .execute_reprocess_document_artifact_range = executeReprocessDocumentArtifactRange,
                },
            };
        }

        fn executeReprocessDocumentArtifactRange(
            _: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            artifact_name: []const u8,
            req: db_mod.types.DocumentArtifactTableReprocessRequest,
            _: operation.RequestContext,
        ) TableApi.ExecuteReprocessDocumentArtifactRangeError!db_mod.types.DocumentArtifactTableReprocessResult {
            if (std.mem.eql(u8, table_name, "moving")) return error.ArtifactPublicationPending;
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (!std.mem.eql(u8, artifact_name, "document_units_v1")) return error.InternalFailure;
            if (req.selection != expected_selection) return error.InternalFailure;
            if (req.exact) {
                if (req.limit != 1 or !std.mem.eql(u8, req.from_key, "doc:b") or !std.mem.eql(u8, req.to_key, req.from_key)) return error.InternalFailure;
                return .{ .scanned = 1, .skipped = 1, .limit = 1 };
            }
            if (req.selection == .preview_review) {
                if (req.reasons.len != 1 or req.reasons[0] != .footer_only) return error.InternalFailure;
                return .{ .review_preview = .{ .pages = 3 } };
            }
            if (!std.mem.eql(u8, req.from_key, "doc:a")) return error.InternalFailure;
            if (req.shard_cursors.len != 1) return error.InternalFailure;
            if (req.shard_cursors[0].group_id != 42) return error.InternalFailure;
            if (!std.mem.eql(u8, req.shard_cursors[0].next_key, "doc:b")) return error.InternalFailure;
            if (req.shard_cursors[0].limit != 10) return error.InternalFailure;
            if (req.limit != 10) return error.InternalFailure;
            const failures = alloc.alloc(db_mod.types.DocumentArtifactReprocessFailure, 1) catch return error.InternalFailure;
            failures[0] = .{
                .key = alloc.dupe(u8, "doc:b") catch return error.InternalFailure,
                .error_code = alloc.dupe(u8, "InvalidDataUri") catch return error.InternalFailure,
            };
            const shard_cursors = alloc.alloc(db_mod.types.DocumentArtifactReprocessShardCursor, 1) catch return error.InternalFailure;
            shard_cursors[0] = .{
                .group_id = 42,
                .next_key = alloc.dupe(u8, "doc:b") catch return error.InternalFailure,
                .scanned = 2,
                .reprocessed = 1,
                .skipped = 0,
                .failed = 1,
                .limit = 10,
            };
            return .{
                .scanned = 2,
                .reprocessed = 1,
                .skipped = 0,
                .failed = 1,
                .limit = 10,
                .next_key = alloc.dupe(u8, "doc:b") catch return error.InternalFailure,
                .failures = failures,
                .shard_cursors = shard_cursors,
            };
        }
    };

    var moved = try handleReprocessDocumentArtifactRange(std.testing.allocator, "moving", "document_units_v1", "{}", Backend.iface());
    defer moved.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 503), moved.status);
    var resp = try handleReprocessDocumentArtifactRange(
        std.testing.allocator,
        "docs",
        "document_units_v1",
        "{\"selection\":\"incomplete\",\"from_key\":\"doc:a\",\"limit\":10,\"shard_cursors\":[{\"group_id\":42,\"next_key\":\"doc:b\",\"limit\":10}]}",
        Backend.iface(),
    );
    defer resp.deinit(std.testing.allocator);

    const Parsed = struct {
        reprocess: []const u8,
        reprocess_status: []const u8,
        artifact_name: []const u8,
        scanned: usize,
        reprocessed: usize,
        failed: usize,
        next_key: ?[]const u8,
        pending_shards: usize,
        failures: []const struct {
            key: []const u8,
            error_code: []const u8,
        },
        shard_cursors: []const struct {
            group_id: ?u64,
            next_key: []const u8,
            scanned: usize,
            reprocessed: usize,
            failed: usize,
            limit: u32,
        },
    };
    var parsed = try std.json.parseFromSlice(Parsed, std.testing.allocator, resp.body, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u16, 202), resp.status);
    try std.testing.expectEqualStrings("triggered", parsed.value.reprocess);
    try std.testing.expectEqualStrings("in_progress", parsed.value.reprocess_status);
    try std.testing.expectEqualStrings("document_units_v1", parsed.value.artifact_name);
    try std.testing.expectEqual(@as(usize, 2), parsed.value.scanned);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.reprocessed);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.failed);
    try std.testing.expectEqualStrings("doc:b", parsed.value.next_key.?);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.pending_shards);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.failures.len);
    try std.testing.expectEqualStrings("doc:b", parsed.value.failures[0].key);
    try std.testing.expectEqualStrings("InvalidDataUri", parsed.value.failures[0].error_code);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.shard_cursors.len);
    try std.testing.expectEqual(@as(?u64, 42), parsed.value.shard_cursors[0].group_id);
    try std.testing.expectEqualStrings("doc:b", parsed.value.shard_cursors[0].next_key);
    try std.testing.expectEqual(@as(usize, 2), parsed.value.shard_cursors[0].scanned);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.shard_cursors[0].reprocessed);
    try std.testing.expectEqual(@as(usize, 1), parsed.value.shard_cursors[0].failed);
    try std.testing.expectEqual(@as(u32, 10), parsed.value.shard_cursors[0].limit);

    // Controllers hand the full array back, including the previous
    // page's counters. Short cursors remain accepted below.
    const page = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, resp.body, .{});
    defer page.deinit();
    const resume_body = try std.json.Stringify.valueAlloc(std.testing.allocator, .{
        .selection = "incomplete",
        .from_key = "doc:a",
        .limit = 10,
        .shard_cursors = page.value.object.get("shard_cursors").?,
    }, .{});
    defer std.testing.allocator.free(resume_body);
    var continued = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1", resume_body, Backend.iface());
    defer continued.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), continued.status);
    try std.testing.expectEqualStrings(resp.body, continued.body);
    Backend.expected_selection = .preview_review;
    var preview = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1", "{\"selection\":\"needs_review\",\"dry_run\":true,\"reasons\":[\"footer_only\"]}", Backend.iface());
    defer preview.deinit(std.testing.allocator);
    try std.testing.expectEqual(202, preview.status);
    try std.testing.expect(std.mem.indexOf(u8, preview.body, "\"pages\":3") != null);
    var bad = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1", "{\"dry_run\":true}", Backend.iface());
    defer bad.deinit(std.testing.allocator);
    try std.testing.expectEqual(400, bad.status);
    Backend.expected_selection = .needs_review;
    var exact = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1",
        \\{"selection":"needs_review","exact_key":"doc:b"}
    , Backend.iface());
    defer exact.deinit(std.testing.allocator);
    try std.testing.expectEqual(202, exact.status);
    for ([_][]const u8{
        \\{"exact_key":null}
        ,
        \\{"exact_key":[65]}
        ,
        \\{"exact_key":""}
        ,
        \\{"exact_key":"doc:b","from_key":"doc:a"}
        ,
        \\{"exact_key":"doc:b","to_key":"doc:c"}
        ,
        \\{"exact_key":"doc:b","shard_cursors":[{"next_key":"doc:a"}]}
        ,
    }) |body| {
        var rejected = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1", body, Backend.iface());
        defer rejected.deinit(std.testing.allocator);
        try std.testing.expectEqual(400, rejected.status);
    }
    // Omitted selection keeps the all default; unknown policies must not be
    // silently interpreted as a request to regenerate accepted artifacts.
    Backend.expected_selection = .all;
    var defaults = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1", "{\"from_key\":\"doc:a\",\"limit\":10,\"shard_cursors\":[{\"group_id\":42,\"next_key\":\"doc:b\",\"limit\":10}]}", Backend.iface());
    defer defaults.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 202), defaults.status);
    var invalid = try handleReprocessDocumentArtifactRange(std.testing.allocator, "docs", "document_units_v1", "{\"selection\":\"unknown\"}", Backend.iface());
    defer invalid.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), invalid.status);
}
test "public table graph metric action handler returns status response" {
    const Backend = struct {
        called: bool = false,

        fn iface(self: *@This()) TableApi {
            return .{
                .ptr = self,
                .request = .{},
                .vtable = &.{
                    .execute_table_batch = unsupportedBatch,
                    .execute_table_query_request = unsupportedQueryRequest,
                    .execute_table_query_view = unsupportedQueryView,
                    .execute_table_backup = unsupportedBackup,
                    .execute_table_restore = unsupportedRestore,
                    .execute_table_list_indexes = unsupportedListIndexes,
                    .execute_table_get_index = unsupportedGetIndex,
                    .execute_table_create_index = unsupportedCreateIndex,
                    .execute_table_delete_index = unsupportedDeleteIndex,
                    .execute_table_graph_metric_action = executeGraphMetricAction,
                },
            };
        }

        pub fn executeGraphMetricAction(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            index_name: []const u8,
            metric_name: []const u8,
            action: []const u8,
            _: operation.RequestContext,
        ) TableApi.ExecuteGraphMetricActionError![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!std.mem.eql(u8, table_name, "docs")) return error.InternalFailure;
            if (!std.mem.eql(u8, index_name, "graph_idx")) return error.InternalFailure;
            if (!std.mem.eql(u8, metric_name, "degree")) return error.InternalFailure;
            if (!std.mem.eql(u8, action, "pause")) return error.InternalFailure;
            self.called = true;
            return alloc.dupe(u8, "{\"status\":{\"state\":\"fresh\",\"maintenance_paused\":true}}") catch return error.InternalFailure;
        }
    };

    var backend = Backend{};
    var resp = try handleTableGraphMetricAction(std.testing.allocator, "docs", "graph_idx", "degree", "pause", backend.iface());
    defer resp.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expect(backend.called);
    try std.testing.expectEqualStrings("{\"status\":{\"state\":\"fresh\",\"maintenance_paused\":true}}", resp.body);
}

test "public table create index explains embedding endpoint access rejection" {
    const Denied = struct {
        fn create(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: @FieldType(TableApi, "request")) TableApi.ExecuteCreateIndexError![]u8 {
            return error.InferenceEndpointAccessDenied;
        }
    };
    const api: TableApi = .{ .ptr = undefined, .request = .{}, .vtable = &.{
        .execute_table_batch = unsupportedBatch,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = Denied.create,
        .execute_table_delete_index = unsupportedDeleteIndex,
    } };
    var response = try handleTableCreateIndex(std.testing.allocator, "docs", "semantic", "{}", api);
    defer response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), response.status);
    try std.testing.expect(std.mem.indexOf(u8, response.body, "embedder.api_url") != null);
    try std.testing.expect(std.mem.indexOf(u8, response.body, "public_inference.enabled") != null);
}

test "public table create index preserves permanent inference budget identity" {
    const Denied = struct {
        fn create(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: @FieldType(TableApi, "request")) TableApi.ExecuteCreateIndexError![]u8 {
            return error.ResourceLimitExceeded;
        }
    };
    const api: TableApi = .{ .ptr = undefined, .request = .{}, .vtable = &.{
        .execute_table_batch = unsupportedBatch,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = Denied.create,
        .execute_table_delete_index = unsupportedDeleteIndex,
    } };
    var response = try handleTableCreateIndex(std.testing.allocator, "docs", "semantic", "{}", api);
    defer response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), response.status);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("MODEL_RESOURCE_LIMIT", parsed.value.object.get("error").?.string);
    try std.testing.expect(!parsed.value.object.get("retryable").?.bool);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.object.get("message").?.string, "scratch") != null);
}

test "public table query returns hierarchy validation pointers without leaking between requests" {
    @import("antfly_test_error_logs").expectErrorLogs(2);
    const Backend = struct {
        fn query(_: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8, _: ?[]const u8, _: operation.RequestContext) TableApi.ExecuteQueryError![]u8 {
            var parsed = query_contract.parseQueryRequest(a, null, table, body) catch return error.InvalidQueryRequest;
            defer parsed.deinit(a);
            return a.dupe(u8, "{}") catch return error.InternalFailure;
        }
    };
    const api: TableApi = .{ .ptr = undefined, .request = .{}, .vtable = &.{
        .execute_table_batch = unsupportedBatch,
        .execute_table_query_request = Backend.query,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = unsupportedCreateIndex,
        .execute_table_delete_index = unsupportedDeleteIndex,
    } };
    var response = try handleTableQueryRequest(std.testing.allocator, "docs",
        \\{"fields":[],"hierarchy":{"group_by":{"level":"source","matches":{}}}}
    , null, api);
    defer response.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 400), response.status);
    var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, response.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("/hierarchy/group_by/matches/fields", parsed.value.object.get("pointer").?.string);
    try std.testing.expect(!parsed.value.object.get("retryable").?.bool);
    var next = try handleTableQueryRequest(std.testing.allocator, "docs", "{\"bad\":true}", null, api);
    defer next.deinit(std.testing.allocator);
    try std.testing.expect(std.mem.indexOf(u8, next.body, "/hierarchy/") == null);
}

test "public artifact enrichment preserves consensus outcomes for updates and deletions" {
    const Backend = struct {
        failure: error{ MetadataMutationNotApplied, MetadataMutationOutcomeUnknown },
        fn put(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: operation.RequestContext) TableApi.ExecutePutArtifactEnrichmentError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }
        fn delete(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: operation.RequestContext) TableApi.ExecuteDeleteArtifactEnrichmentError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }
    };
    var backend = Backend{ .failure = error.MetadataMutationOutcomeUnknown };
    const api: TableApi = .{ .ptr = &backend, .request = .{}, .vtable = &.{
        .execute_table_batch = unsupportedBatch,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = unsupportedCreateIndex,
        .execute_table_delete_index = unsupportedDeleteIndex,
        .execute_put_artifact_enrichment = Backend.put,
        .execute_delete_artifact_enrichment = Backend.delete,
    } };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |not_applied| {
        backend.failure = if (not_applied) error.MetadataMutationNotApplied else error.MetadataMutationOutcomeUnknown;
        for ([_]bool{ false, true }) |delete| {
            var response = if (delete)
                try handleDeleteArtifactEnrichment(a, "docs", "vectors", api)
            else
                try handlePutArtifactEnrichment(a, "docs", "vectors", "{}", api);
            defer response.deinit(a);
            try std.testing.expectEqual(@as(u16, if (not_applied) 503 else 409), response.status);
            try std.testing.expectEqual(@as(?u32, if (not_applied) 1 else null), response.retry_after_seconds);
            try std.testing.expectEqual(@as(MetadataMutationOutcome, if (not_applied) .not_applied else .unknown), response.metadata_mutation_outcome.?);
            const parsed = try std.json.parseFromSlice(std.json.Value, a, response.body, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(not_applied, parsed.value.object.get("retryable").?.bool);
            try std.testing.expectEqualStrings(if (not_applied) "metadata_mutation_not_applied" else "metadata_mutation_outcome_unknown", parsed.value.object.get("error").?.string);
        }
    }
}

test "public artifact enrichment preserves permanent inference budget and retryable probes" {
    const Backend = struct {
        failure: TableApi.ExecutePutArtifactEnrichmentError,
        fn put(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: operation.RequestContext) TableApi.ExecutePutArtifactEnrichmentError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }
    };
    var backend = Backend{ .failure = error.ResourceLimitExceeded };
    const api: TableApi = .{ .ptr = &backend, .request = .{}, .vtable = &.{
        .execute_table_batch = unsupportedBatch,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = unsupportedCreateIndex,
        .execute_table_delete_index = unsupportedDeleteIndex,
        .execute_put_artifact_enrichment = Backend.put,
    } };
    for ([_]TableApi.ExecutePutArtifactEnrichmentError{ error.ResourceLimitExceeded, error.MemoryBudgetExceeded, error.ProbeUnavailable }) |failure| {
        backend.failure = failure;
        var response = try handlePutArtifactEnrichment(std.testing.allocator, "docs", "vectors", "{}", api);
        defer response.deinit(std.testing.allocator);
        const retryable = failure == error.ProbeUnavailable;
        try std.testing.expectEqual(@as(u16, if (retryable) 503 else 400), response.status);
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, response.body, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(retryable, parsed.value.object.get("retryable").?.bool);
        try std.testing.expectEqualStrings(if (retryable) "index_probe_unavailable" else "MODEL_RESOURCE_LIMIT", parsed.value.object.get("error").?.string);
    }
}

test "public artifact enrichment preserves missing ambiguous and internal failures" {
    const Backend = struct {
        failure: TableApi.ExecutePutArtifactEnrichmentError,
        fn put(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: operation.RequestContext) TableApi.ExecutePutArtifactEnrichmentError!void {
            return @as(*@This(), @ptrCast(@alignCast(ptr))).failure;
        }
    };
    var backend = Backend{ .failure = error.ModelNotFound };
    const api: TableApi = .{ .ptr = &backend, .request = .{ .request_id = "enrichment-test" }, .vtable = &.{
        .execute_table_batch = unsupportedBatch,
        .execute_table_query_request = unsupportedQueryRequest,
        .execute_table_query_view = unsupportedQueryView,
        .execute_table_backup = unsupportedBackup,
        .execute_table_restore = unsupportedRestore,
        .execute_table_list_indexes = unsupportedListIndexes,
        .execute_table_get_index = unsupportedGetIndex,
        .execute_table_create_index = unsupportedCreateIndex,
        .execute_table_delete_index = unsupportedDeleteIndex,
        .execute_put_artifact_enrichment = Backend.put,
    } };
    for ([_]struct { anyerror, u16, []const u8 }{
        .{ error.ModelNotFound, 404, "model_not_found" },
        .{ error.AmbiguousModelIdentifier, 409, "ambiguous_model" },
        .{ error.InternalFailure, 500, "internal_error" },
    }) |case| {
        backend.failure = @errorCast(case[0]);
        var response = try handlePutArtifactEnrichment(std.testing.allocator, "docs", "ocr", "{}", api);
        defer response.deinit(std.testing.allocator);
        try std.testing.expectEqual(case[1], response.status);
        try std.testing.expect(response.json);
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, response.body, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(case[2], parsed.value.object.get("error").?.string);
        try std.testing.expect(!parsed.value.object.get("retryable").?.bool);
        if (case[0] == error.InternalFailure) try std.testing.expectEqualStrings("enrichment-test", parsed.value.object.get("request_id").?.string);
    }
}

test "native memory graph join reports a qualified multi-hop MATCH error" {
    const a = std.testing.allocator;
    const diagnostic = (try unsupportedMatchBody(a,
        \\{"graph_queries":{"relation":{"match":{"nodes":{"a":{"table":"entities"}},"edges":[{},{}]}}}}
    )).?;
    defer a.free(diagnostic);
    try std.testing.expect(std.mem.indexOf(u8, diagnostic, "qualified_multi_hop_match_not_supported") != null);
    try std.testing.expect(std.mem.indexOf(u8, diagnostic, "\"operation\":\"relation\"") != null);
    try std.testing.expect(try unsupportedMatchBody(a, "{}") == null);
}
