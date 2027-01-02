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
const storage_engine = @import("../storage/engine_selection.zig");

pub const Slice = extern struct {
    pub fn fromSlice(value: []const u8) Slice {
        return .{ .ptr = value.ptr, .len = value.len };
    }

    ptr: ?[*]const u8 = null,
    len: usize = 0,

    pub fn bytes(self: Slice) []const u8 {
        if (self.ptr == null or self.len == 0) return "";
        return self.ptr.?[0..self.len];
    }
};

pub const WriteIntent = extern struct {
    key: Slice,
    value: Slice,
    is_delete: bool = false,
};

pub const VersionPredicate = extern struct {
    key: Slice,
    expected_version: u64,
};

pub const Buffer = extern struct {
    ptr: ?[*]u8 = null,
    len: usize = 0,
};

pub const threading_serialized: u32 = 1;

pub const open_mode_writer: u32 = 0;
pub const open_mode_readonly: u32 = 1;
pub const open_mode_status_only: u32 = 2;

pub const storage_kind_directory: u32 = 0;
pub const storage_kind_lite: u32 = 1;

pub const profile_native: u32 = 0;
pub const profile_hosted: u32 = 1;

pub const open_flag_no_sync: u32 = 1 << 0;
pub const open_flag_ttl_cleanup: u32 = 1 << 1;
pub const open_flag_remote_provider_configured: u32 = 1 << 2;
pub const open_flag_local_runtime_configured: u32 = 1 << 3;
pub const open_flag_generated_enrichment_replay: u32 = 1 << 4;

pub const OpenOptions = extern struct {
    abi_size: u32 = @sizeOf(OpenOptions),
    storage_kind: u32 = storage_kind_directory,
    open_mode: u32 = open_mode_writer,
    profile: u32 = profile_native,
    flags: u32 = 0,
    reserved0: u32 = 0,
    map_size: u64 = 0,
    ttl_cleanup_enabled: bool = false,
    ttl_cleanup_lease_owned: bool = false,
    ttl_cleanup_batch_size: u32 = 0,
    ttl_cleanup_owner_id: Slice = .{},
    ttl_cleanup_lease_ttl_ms: u64 = 0,
    ttl_cleanup_interval_ms: u64 = 0,
    ttl_cleanup_grace_period_ns: u64 = 0,
    // Explicit embedded-inference resource-budget overrides in MiB, 0
    // meaning automatic/host-detected sizing. Only consulted when `flags`
    // carries `open_flag_local_runtime_configured`; mirror the CLI's
    // `--inference-host-budget-mb`/`--inference-backend-budget-mb`/
    // `--process-memory-budget-mb` (see standalone/runtime.zig,
    // inference_runtime/runtime.zig, and
    // inference_provider.EmbeddedInferenceNodeOptions).
    inference_host_budget_mb: u32 = 0,
    inference_backend_budget_mb: u32 = 0,
    inference_process_memory_budget_mb: u32 = 0,
    inference_combined_budget_mb: u32 = 0,
    inference_kv_budget_mb: u32 = 0,
    inference_scratch_budget_mb: u32 = 0,
    // Milliseconds to retry an operation while another writer holds the
    // database's writer lock (ANTFLY_BUSY), like sqlite3_busy_timeout. 0
    // fails immediately.
    busy_timeout_ms: u64 = 0,
    reserved: [4]u64 = @splat(0),
    /// Operator-owned JSON connection map for remote inference. Copied on open.
    inference_connections_json: Slice = .{},
    /// Keep the legacy OpenOptions layout when pointers are narrower than u64.
    inference_connections_padding: [16 - @sizeOf(Slice)]u8 = @splat(0),
    /// Base directory for models used by database enrichments.
    models_dir: Slice = .{},
};

/// Options for `antfly_inference_open`. Same prefix-compatible contract as
/// `OpenOptions`: initialize with `antfly_inference_options_init`.
pub const InferenceOptions = extern struct {
    abi_size: u32 = @sizeOf(InferenceOptions),
    /// No flags are defined yet; must be zero.
    flags: u32 = 0,
    /// Models directory; empty uses `$ANTFLY_INFERENCE_MODELS_DIR`, else
    /// `~/.antfly/inference/models`.
    models_dir: Slice = .{},
    // Resource budgets in MiB, 0 meaning automatic. Same meaning as the
    // `inference_*_budget_mb` fields of `OpenOptions`.
    host_budget_mb: u32 = 0,
    backend_budget_mb: u32 = 0,
    process_memory_budget_mb: u32 = 0,
    combined_budget_mb: u32 = 0,
    kv_budget_mb: u32 = 0,
    scratch_budget_mb: u32 = 0,
    /// Per-call deadline in milliseconds; 0 means none.
    call_timeout_ms: u64 = 0,
    reserved: [8]u64 = @splat(0),
};

/// One progress report passed to an `antfly_inference_pull_json` callback.
pub const InferencePullProgress = extern struct {
    abi_size: u32 = @sizeOf(InferencePullProgress),
    reserved0: u32 = 0,
    model: Slice = .{},
    file: Slice = .{},
    bytes_downloaded: u64 = 0,
    total_bytes: u64 = 0,
    files_done: u64 = 0,
    files_total: u64 = 0,
    cached: bool = false,
};

/// Returns false to cancel the pull.
pub const InferencePullProgressFn = *const fn (?*anyopaque, *const InferencePullProgress) callconv(.c) bool;

/// Receives one streamed chunk's JSON; returns false to stop generating.
pub const InferenceStreamFn = *const fn (?*anyopaque, Slice) callconv(.c) bool;

pub const DenseSearchHit = extern struct {
    id_ptr: ?[*]u8 = null,
    id_len: usize = 0,
    score: f32 = 0,
};

pub const DenseSearchResult = extern struct {
    hits_ptr: ?[*]DenseSearchHit = null,
    hit_count: usize = 0,
    total_hits: u32 = 0,
    identity_read_generation: u64 = 0,
};

pub const PackedDenseSearchHit = extern struct {
    id_offset: usize = 0,
    id_len: usize = 0,
    score: f32 = 0,
};

pub const PackedDenseSearchResult = extern struct {
    hits_ptr: ?[*]PackedDenseSearchHit = null,
    hit_count: usize = 0,
    total_hits: u32 = 0,
    ids_ptr: ?[*]u8 = null,
    ids_len: usize = 0,
    identity_read_generation: u64 = 0,
};

pub const DenseSearchProfile = extern struct {
    total_ns: u64 = 0,
    index_lookup_ns: u64 = 0,
    search_ns: u64 = 0,
    hits_ns: u64 = 0,
    fallback_ns: u64 = 0,
    hbc_total_ns: u64 = 0,
    hbc_setup_ns: u64 = 0,
    hbc_root_load_ns: u64 = 0,
    hbc_node_cache_miss_ns: u64 = 0,
    hbc_node_cache_misses: u64 = 0,
    hbc_quantized_cache_miss_ns: u64 = 0,
    hbc_quantized_cache_misses: u64 = 0,
    hbc_child_expand_ns: u64 = 0,
    hbc_leaf_score_ns: u64 = 0,
    hbc_rerank_ns: u64 = 0,
    hbc_rerank_vector_load_ns: u64 = 0,
    hbc_rerank_distance_ns: u64 = 0,
    hbc_nodes_visited: u64 = 0,
    hbc_leaves_explored: u64 = 0,
    hbc_reranked_vectors: u64 = 0,
    hit_count: u32 = 0,
    total_hits: u32 = 0,
    used_fast_path: bool = false,
};

pub const DenseWireSearchProfile = extern struct {
    total_ns: u64 = 0,
    decode_ns: u64 = 0,
    search_ns: u64 = 0,
    resolve_ns: u64 = 0,
    encode_ns: u64 = 0,
    fallback_ns: u64 = 0,
    hbc_total_ns: u64 = 0,
    hbc_setup_ns: u64 = 0,
    hbc_root_load_ns: u64 = 0,
    hbc_node_cache_miss_ns: u64 = 0,
    hbc_node_cache_misses: u64 = 0,
    hbc_quantized_cache_miss_ns: u64 = 0,
    hbc_quantized_cache_misses: u64 = 0,
    hbc_child_expand_ns: u64 = 0,
    hbc_leaf_score_ns: u64 = 0,
    hbc_rerank_ns: u64 = 0,
    hbc_rerank_vector_load_ns: u64 = 0,
    hbc_rerank_distance_ns: u64 = 0,
    hbc_nodes_visited: u64 = 0,
    hbc_leaves_explored: u64 = 0,
    hbc_reranked_vectors: u64 = 0,
    hit_count: u32 = 0,
    total_hits: u32 = 0,
    used_fast_path: bool = false,
};

pub const ScanHashEntry = extern struct {
    id_ptr: ?[*]u8 = null,
    id_len: usize = 0,
    hash: u64 = 0,
};

pub const ScanHashResult = extern struct {
    entries_ptr: ?[*]ScanHashEntry = null,
    entry_count: usize = 0,
};

pub const ErrorCode = enum(c_int) {
    ok = 0,
    invalid_argument = 1,
    not_found = 2,
    version_conflict = 3,
    intent_conflict = 4,
    txn_not_found = 5,
    busy = 6,
    outcome_unknown = 7,
    unsupported = 8,
    /// A bounded background/foreground drain (e.g. `antfly_db_run_until_idle`)
    /// detected that a managed index made no forward progress for its
    /// configured stall window and gave up instead of spinning forever. Not a
    /// malformed request or a generic server fault: retrying after operator
    /// intervention (or waiting for a slow-but-legitimate backlog) may
    /// succeed. See `antfly_db_run_until_idle_json`
    /// for the stuck index name and indexed/expected counters.
    stalled = 9,
    /// The operation was cancelled, including a pending replacement or a
    /// progress/stream callback returning false.
    cancelled = 10,
    replacement_failed = 11,
    replacement_pending = 12,
    replacement_configuration_mismatch = 13,
    internal = 255,
};

pub fn errorCodeName(code: c_int) [*:0]const u8 {
    return switch (code) {
        @backingInt(ErrorCode.ok) => "ANTFLY_OK",
        @backingInt(ErrorCode.invalid_argument) => "ANTFLY_INVALID_ARGUMENT",
        @backingInt(ErrorCode.not_found) => "ANTFLY_NOT_FOUND",
        @backingInt(ErrorCode.version_conflict) => "ANTFLY_VERSION_CONFLICT",
        @backingInt(ErrorCode.intent_conflict) => "ANTFLY_INTENT_CONFLICT",
        @backingInt(ErrorCode.txn_not_found) => "ANTFLY_TXN_NOT_FOUND",
        @backingInt(ErrorCode.busy) => "ANTFLY_BUSY",
        @backingInt(ErrorCode.outcome_unknown) => "ANTFLY_OUTCOME_UNKNOWN",
        @backingInt(ErrorCode.unsupported) => "ANTFLY_UNSUPPORTED",
        @backingInt(ErrorCode.stalled) => "ANTFLY_STALLED",
        @backingInt(ErrorCode.cancelled) => "ANTFLY_CANCELLED",
        @backingInt(ErrorCode.replacement_failed) => "ANTFLY_REPLACEMENT_FAILED",
        @backingInt(ErrorCode.replacement_pending) => "ANTFLY_REPLACEMENT_PENDING",
        @backingInt(ErrorCode.replacement_configuration_mismatch) => "ANTFLY_REPLACEMENT_CONFIGURATION_MISMATCH",
        @backingInt(ErrorCode.internal) => "ANTFLY_INTERNAL",
        else => "ANTFLY_UNKNOWN_ERROR",
    };
}

pub fn errorCodeDescription(code: c_int) [*:0]const u8 {
    return switch (code) {
        @backingInt(ErrorCode.ok) => "operation completed successfully",
        @backingInt(ErrorCode.invalid_argument) => "an argument, request, path, or open mode is invalid",
        @backingInt(ErrorCode.not_found) => "the requested database object was not found",
        @backingInt(ErrorCode.version_conflict) => "a version predicate did not match the current document version",
        @backingInt(ErrorCode.intent_conflict) => "a transaction intent conflicts with the requested operation",
        @backingInt(ErrorCode.txn_not_found) => "the requested transaction was not found",
        @backingInt(ErrorCode.busy) => "the requested resource is temporarily busy or changed during streaming; stabilize it and retry",
        @backingInt(ErrorCode.outcome_unknown) => "the operation may have taken effect, but whether it applied or became durable could not be confirmed; inspect the affected data and do not retry automatically",
        @backingInt(ErrorCode.unsupported) => "the operation requires a capability that is not supported by this platform or filesystem",
        @backingInt(ErrorCode.stalled) => "derived work stalled or failed; inspect pending-work diagnostics and repair or reopen the database",
        @backingInt(ErrorCode.cancelled) => "the caller cancelled the operation",
        @backingInt(ErrorCode.replacement_failed) => "replacement failed after its retry budget; inspect diagnostics and cancel before retrying",
        @backingInt(ErrorCode.replacement_pending) => "index name is reserved by a pending replacement",
        @backingInt(ErrorCode.replacement_configuration_mismatch) => "replacement configuration differs from the reserved request",
        @backingInt(ErrorCode.internal) => "an internal error occurred",
        else => "unknown Antfly error code",
    };
}

// Thread-local diagnostics, valid until the next error-returning C call.
// Bindings must copy the detail on the same OS thread as the native call.
threadlocal var last_error_code: ErrorCode = .ok;
threadlocal var last_error_detail: [:0]const u8 = "";

pub fn clearLastError() void {
    if (comptime storage_engine.enabled) return antfly_storage_error_clear_v1();
    last_error_code = .ok;
    last_error_detail = "";
    @import("outcome_receipts.zig").clearLast();
}

pub fn lastErrorDetail() [*:0]const u8 {
    if (comptime storage_engine.enabled) return antfly_storage_error_detail_v1();
    return last_error_detail.ptr;
}

pub fn lastErrorCode() ErrorCode {
    if (comptime storage_engine.enabled) return antfly_storage_error_code_v1();
    return last_error_code;
}

threadlocal var last_error_buffer: [2048]u8 = undefined;

/// Copy a diagnostic before temporary request/SQL storage is released.
pub fn recordError(code: ErrorCode, detail: []const u8) ErrorCode {
    if (comptime storage_engine.enabled) {
        antfly_storage_error_set_v1(code, detail.ptr, detail.len);
        return code;
    }
    last_error_code = code;
    const count = @min(detail.len, last_error_buffer.len - 1);
    if (detail.ptr != last_error_buffer[0..].ptr) @memcpy(last_error_buffer[0..count], detail[0..count]);
    last_error_buffer[count] = 0;
    last_error_detail = last_error_buffer[0..count :0];
    return code;
}

pub fn ensureError(code: ErrorCode, context: []const u8) ErrorCode {
    if (code == .ok) {
        clearLastError();
        return code;
    }
    if (lastErrorCode() == code and std.mem.span(lastErrorDetail()).len != 0) return code;
    return recordError(code, context);
}

pub fn mapErrorContext(err: anyerror, context: []const u8) ErrorCode {
    const code = classifyError(err);
    const detail = std.fmt.bufPrint(&last_error_buffer, "{s}: {s}", .{ context, @errorName(err) }) catch @errorName(err);
    return recordError(code, detail);
}

/// The caller knows whether a disk reservation blocked new work or
/// post-commit maintenance. A global retry classification would lose that distinction.
pub fn isCapacityAdmissionError(err: anyerror) bool {
    return err == error.CapacityUnavailable or err == error.CapacityObservationStale;
}

pub fn mapError(err: anyerror) ErrorCode {
    if (err == error.StandaloneLiteCatalogRequiresApi)
        return mapErrorContext(err, "this Lite catalog is owned by standalone; use antfly standalone and the /db/v1 API for catalog changes");
    const code = classifyError(err);
    if (comptime storage_engine.enabled) return recordError(code, @errorName(err));
    last_error_detail = @errorName(err);
    last_error_code = code;
    return code;
}

fn classifyError(err: anyerror) ErrorCode {
    if (err == error.GeneratedColumnRewriteRequired) return .intent_conflict;
    return switch (err) {
        error.GraphCycle, error.InvalidDagDomain, error.InvalidDagMutation => .invalid_argument,
        error.GraphConstraintNotReady, error.GraphConstraintCapacity, error.GraphConstraintBusy, error.GraphConstraintOwnerChanged, error.GraphConstraintRevisionChanged => .busy,
        error.GraphConstraintAttemptConflict => .intent_conflict,
        error.CoordinatedConstraintPortableBackupUnsupported, error.CoordinatedConstraintRestoreRequired => .unsupported,
        error.IndexReplacementFailed => .replacement_failed,
        error.IndexReplacementPending => .replacement_pending,
        error.IndexReplacementConfigurationMismatch => .replacement_configuration_mismatch,
        error.Canceled, error.Cancelled => .cancelled,
        error.VersionConflict, error.MemoryRevisionConflict, error.MemoryIdempotencyConflict, error.MemoryEvidenceConflict, error.MemoryAssertionConflict, error.MemoryOutcomeConflict, error.MemoryEntityConflict, error.MemoryProducerConflict, error.MemoryCursorStale, error.MemoryConfigurationChanged, error.MemoryResourceChanged => .version_conflict,
        error.MemorySpaceExists => .version_conflict,
        error.MemorySpaceNotFound, error.MemoryNotFound => .not_found,
        error.MemorySourceAccessDenied, error.MemoryVisibilityConflict, error.Forbidden, error.Unauthorized => .invalid_argument,
        error.MemoryCapabilityUnavailable, error.MemoryModelRequired, error.MemoryModelRevisionMismatch, error.MemoryModelRevisionUnavailable, error.MemoryEmbeddingDimensionsRequired, error.MemoryEmbeddingDimensionsUnsupported, error.MemoryExternalVectorRequired, error.MemoryExecutionIdentityRequired => .unsupported,
        error.MemoryConfigurationTransition, error.MemoryRetryNotReady => .busy,
        error.MemoryRetryExhausted => .stalled,
        error.MemoryEntitySuppressed => .not_found,
        error.MemorySecretDetected, error.InvalidResourceReference, error.InvalidMemoryRequest, error.InvalidMemoryAssertion, error.InvalidMemoryConfig, error.InvalidMemoryId, error.InvalidMemorySpan, error.InvalidMemoryCursor, error.MemoryIdempotencyKeyRequired, error.MemoryForgotten, error.MemoryEvidenceRequired, error.MemoryInvalidSupersession, error.MemoryUngroundedOutput, error.MemoryEmbeddingMismatch, error.MemoryEntityRequired, error.MemoryOntologyMismatch, error.MemoryDependencyMissing, error.MemoryDependencyCycle, error.MemoryDependencyStale, error.MemoryInputTooLarge, error.MemoryWorkLimit => .invalid_argument,
        error.UnsupportedCommitRequirement, error.CommitRequirementUnavailable => .unsupported,
        error.CommitRequirementTooLarge, error.CommitRequirementFailed => .invalid_argument,
        error.StandaloneLiteCatalogRequiresApi, error.SqlFeatureNotSupported, error.UnsupportedOperation, error.UnsupportedProtectedDocument, error.UnsupportedProtectedSql, error.UnsupportedResolverCatalogVersion, error.UnsupportedDatabaseReaderVersion => .unsupported,
        error.IntentConflict, error.DecisionConflict, error.SchemaInUse => .intent_conflict,
        error.TxnNotFound => .txn_not_found,
        error.NotFound, error.IndexNotFound, error.TableNotFound, error.UndefinedTable => .not_found,
        error.InvalidGraphMetricDirection,
        error.GraphMetricDirectionRequiresSeeds,
        error.SyntaxError,
        error.UnexpectedEndOfInput,
        error.DuplicateField,
        error.InvalidNumber,
        error.Overflow,
        error.InvalidUtf8,
        error.InvalidCharacter,
        error.InvalidPadding,
        error.UnexpectedToken,
        error.UnknownField,
        error.MissingField,
        error.InvalidEnumTag,
        error.InvalidResolverAlias,
        error.InvalidResolverAliasCycle,
        error.ResolverMergeNamespaceChange,
        error.ResolverAlreadyExists,
        error.ResolverArtifactAlreadyExists,
        error.ResolverLabelRoutingConflict,
        error.ResolverReplacementOwnershipConflict,
        error.ResolverReplacementRequiresFreshArtifacts,
        error.ResolverSourceArtifactImmutable,
        error.ResolverArtifactImmutable,
        error.InvalidResolverConfig,
        error.InvalidAdjudicationConfig,
        error.InvalidAdjudicationDescriptions,
        error.InvalidResolverSuppression,
        error.InvalidResolverDistinctPair,
        error.InvalidResolverCurationKey,
        error.InvalidResolverCurationVersion,
        error.InvalidResolverCurationRequest,
        error.ResolverCurationLimitExceeded,
        error.ResolverNamespaceCurationRequired,
        error.ResolverRedirectExists,
        error.SuppressedResolverRedirectTarget,
        error.ResolverDistinctPair,
        error.ResolverIdentityActive,
        error.EmptyEntityKey,
        error.InvalidProtectedColumnPolicy,
        error.InvalidProtectedDocumentKey,
        error.InvalidProtectedFieldPolicy,
        error.InvalidProtectedIndexValue,
        error.InvalidProtectedRow,
        error.ProtectedFieldKeyRequired,
        error.ProtectedFieldRequired,
        error.ProtectedFieldTooLarge,
        error.ProtectedReadLimitExceeded,
        error.UndefinedColumn,
        error.UnknownColumn,
        error.InvalidSqlSyntax,
        error.InvalidSqlParameters,
        error.SqlTypeMismatch,
        error.LiteFileKeyRequired,
        error.InvalidLiteWriteCipherPolicy,
        error.LiteWriteCipherPolicyMismatch,
        error.InvalidLsmWalCipher,
        error.LsmDirectoryWriteCipherMismatch,
        error.UnexpectedFileKeyring,
        error.InvalidLiteFileCredentials,
        error.InvalidDirectoryCredentials,
        error.LsmDirectoryKeyMissing,
        error.LsmDirectoryKeyRequired,
        error.LsmWalKeyRequired,
        error.InvalidArgument,
        error.SqlResultTooLarge,
        error.SqlProgramLimitExceeded,
        error.SqlLimitExceeded,
        error.SqlWorkingMemoryLimitExceeded,
        error.RelationalRowResultTooLarge,
        error.SqlArraySubscriptError,
        error.SqlCardinalityViolation,
        error.SqlDivisionByZero,
        error.SqlInvalidTextRepresentation,
        error.RelationalExpressionOverflow,
        error.RelationalExpressionDivisionByZero,
        error.SqlInvalidPowerArgument,
        error.RelationalExpressionBudgetExceeded,
        error.InvalidRelationalExpressionInput,
        error.InvalidRelationalGeneratedValue,
        error.InvalidBatchRequest,
        error.InvalidArtifactSeed,
        error.UnknownArtifactSeed,
        error.ArtifactSeedNotAccepted,
        error.ArtifactSeedDocumentNotFound,
        error.ArtifactSeedSourceBindingRequired,
        error.ArtifactSeedConflict,
        error.ArtifactSeedMissing,
        error.ArtifactSeedSourceMismatch,
        error.TransactionTooLarge,
        error.UnsupportedBatchRequestEncoding,
        error.ValueTooLong,
        error.InvalidQueryRequest,
        error.SemanticIndexRequired,
        error.AmbiguousSemanticIndex,
        error.AmbiguousTextIndex,
        error.InvalidRelationshipFilter,
        error.InvalidSchemaUpdateRequest,
        error.UnsupportedQueryRequest,
        error.UnsupportedHierarchyGrouping,
        error.InvalidFilterQueryRequest,
        error.InvalidExclusionQueryRequest,
        error.UnsupportedFilterQueryRequest,
        error.UnsupportedExclusionQueryRequest,
        error.IdentityReadGenerationChanged,
        error.InvalidAggregation,
        error.UnsupportedAggregation,
        error.ReadOnly,
        error.InvalidNativeSnapshotPath,
        error.InvalidNativeMagic,
        error.TruncatedNativeHeader,
        error.UnsupportedNativeFormatVersion,
        error.LsmDirectoryIndexProtectionRequired,
        error.InvalidNativeHeaderSize,
        error.NativeHeaderChecksumMismatch,
        error.InvalidNativePageSize,
        error.InvalidNativeCheckpoint,
        error.TruncatedNativeFile,
        error.PathAlreadyExists,
        error.EndOfStream,
        error.Truncated,
        error.InvalidMagic,
        error.HeaderCrcMismatch,
        error.UnsupportedVersion,
        error.BlockCrcMismatch,
        error.InvalidBackupRequest,
        error.LiteImportTargetNotEmpty,
        // A backup is caller-supplied input at the C boundary. Structural,
        // capability, inventory, and integrity failures are therefore invalid
        // arguments rather than opaque server faults.
        error.BackupBlockTooLarge,
        error.BackupManifestTooLarge,
        error.BackupSchemaHistoryTooLarge,
        error.IncompleteBackupInventory,
        error.InvalidBackupDigest,
        error.InvalidBackupManifest,
        error.InvalidBackupPath,
        error.InvalidBundleFooter,
        error.InvalidNativeFileChunk,
        error.InvalidNativeFileHeader,
        error.NonCanonicalBackupManifest,
        error.UnsupportedBackupCompression,
        error.UnsupportedBackupEncryption,
        error.UnsupportedBackupManifestVersion,
        error.BackupArtifactFormatMismatch,
        error.BackupArtifactIntegrityMismatch,
        error.BackupArtifactMissing,
        error.BatchTooShort,
        error.IdentityNamespaceMismatch,
        error.InvalidDocIdentity,
        error.InvalidDocIdentityBatch,
        error.InvalidDocumentMutationRevision,
        error.InvalidInternalUserKey,
        error.InvalidMetadataBatch,
        // Index/enrichment config translation and validation errors (see
        // `table_index_config.zig`, `inference/managed_embedder.zig`, and
        // `storage/db/catalog/index_manager.zig`'s enrichment catalog graph
        // validation) are caller mistakes -- a malformed or self-inconsistent
        // index/enrichment definition, not a server fault. Lite's native
        // `antfly_db_add_index_json`/`antfly_db_add_enrichment_json` run the
        // same translation and catalog validation the server runs during
        // table provisioning, and previously fell through to the generic
        // `else => .internal` below, which is indistinguishable from an
        // actual bug from the caller's side of the C ABI.
        error.InvalidCreateTableRequest,
        error.UnsupportedCreateTableRequest,
        error.InvalidIndexRequest,
        error.InvalidIndexName,
        error.MissingIndexName,
        error.InvalidIndexType,
        error.MissingIndexType,
        error.InvalidIndexConfig,
        error.InvalidEnrichmentConfig,
        error.InvalidContextSourcesConfig,
        error.UnsupportedContextPredicate,
        error.ContextSourceRequiresSnapshot,
        error.ContextSourceFeedbackCycle,
        error.UnresolvedContextSourceTable,
        error.UnknownContextSourceTable,
        error.ConflictingEnrichmentConfig,
        error.MissingEmbeddingArtifactEnrichment,
        error.MissingEmbeddingArtifactProducer,
        error.InvalidEmbeddingArtifactProducer,
        error.EmbeddingArtifactDimensionRequired,
        error.ConflictingEmbeddingArtifactDimensions,
        error.ModelNotFound,
        => .invalid_argument,
        error.FileNotFound => .not_found,
        error.Busy,
        error.ContextSourceTableUnavailable,
        error.ResolverCurationConflict,
        error.IndexRebuilding,
        error.ReadUnavailable,
        error.IndexArtifactCleanupPending,
        error.WouldBlock,
        error.WriterLocked,
        error.LsmRootWriterAlreadyOpen,
        error.QueuedDependencyRejected,
        error.FileBusy,
        error.TextMergeBackpressureTimeout,
        error.LiteRetirementBacklogExceeded,
        error.SourceFileChanged,
        error.PortableImportPublicationInProgress,
        error.PortableRuntimeActivationPending,
        error.GenerationTransitionActive,
        error.RowPolicyCatalogChanged,
        error.RowPolicyReadersActive,
        error.InvalidRowPolicyReceipt,
        error.InvalidRowPolicyBundle,
        => .busy,
        error.FileLocksUnsupported,
        error.HardLinkedDatabase,
        error.GenerationFileLocksUnsupported,
        error.UnsupportedSqlShape,
        error.UnsupportedSqlExecution,
        error.RowPolicyAuthenticationRequired,
        error.RowPolicyAuthorityUnavailable,
        error.RowPolicyDenied,
        error.RowPolicyTopologyUnsupported,
        error.RowPolicyMutationUnsupported,
        error.RowPolicyUnsupported,
        // The inference runtime needs a sandboxed worker process on this
        // backend and no `antfly` executable was found to run it.
        error.InferenceWorkerExecutableNotConfigured,
        // The runtime, or the worker process it runs models in, could not
        // start; the process log has the cause.
        error.InferenceRuntimeStartupFailed,
        => .unsupported,
        error.InferenceProviderCallCapacityExhausted => .busy,
        error.DurabilityOutcomeUnknown,
        error.OutcomeUnknown,
        error.WriteOutcomeUnknown,
        error.SqlTransactionOutcomeUnknown,
        error.SqlMutationOutcomeUnknown,
        error.CommitDecisionUnknown,
        => .outcome_unknown,
        error.RunUntilIdleNoProgress, error.EnrichmentWaitTimeout, error.AsyncWorkerFailed, error.CommitVisibilityNotSatisfied => .stalled,
        // Refused before running because an earlier commit's outcome is
        // unresolved. Not applied; Lite connections reconcile on their next
        // call, other handles after reopening.
        error.OutcomeReconciliationRequired, error.SqlReconciliationRequired => .stalled,
        // Classified at a commit boundary: refused before the decision.
        error.SqlMutationNotAppliedBusy => .busy,
        error.SqlMutationNotApplied, error.SqlMutationNotAppliedNoSpace => .internal,
        // A dimension probe against a live embedder hit an operational
        // (network/transport) failure rather than a malformed request --
        // matches `managed_embedder.isOperationalEmbeddingProbeError`'s
        // retryable classification.
        error.EmbeddingProbeUnavailable => .busy,
        else => {
            // The generic code is indistinguishable from a bug on the caller's
            // side of the ABI, so leave the concrete name in the process log.
            std.log.warn("unmapped error crossing the C ABI as ANTFLY_INTERNAL: {s}", .{@errorName(err)});
            return .internal;
        },
    };
}

test "DAG violations retain their identity and distinguish retryable admission at the C boundary" {
    try std.testing.expectEqual(ErrorCode.invalid_argument, mapError(error.GraphCycle));
    try std.testing.expectEqualStrings("GraphCycle", std.mem.span(lastErrorDetail()));
    for ([_]anyerror{ error.GraphConstraintCapacity, error.GraphConstraintNotReady, error.GraphConstraintRevisionChanged, error.GraphConstraintBusy }) |err| {
        try std.testing.expectEqual(ErrorCode.busy, mapError(err));
        try std.testing.expectEqualStrings(@errorName(err), std.mem.span(lastErrorDetail()));
    }
}

test "run until idle no-progress error maps to a dedicated stalled ABI code, not internal" {
    // Regression guard for the dogfood ingest livelock follow-up: a bounded
    // stall must be distinguishable at the C ABI from an opaque server fault.
    try std.testing.expectEqual(ErrorCode.stalled, mapError(error.RunUntilIdleNoProgress));
    try std.testing.expectEqual(ErrorCode.stalled, mapError(error.EnrichmentWaitTimeout));
    try std.testing.expectEqual(ErrorCode.stalled, mapError(error.AsyncWorkerFailed));
    try std.testing.expect(ErrorCode.stalled != ErrorCode.internal);
    try std.testing.expectEqualStrings("ANTFLY_STALLED", std.mem.span(errorCodeName(@backingInt(ErrorCode.stalled))));
    try std.testing.expectEqualStrings(
        "ANTFLY_INTERNAL",
        std.mem.span(errorCodeName(@backingInt(ErrorCode.internal))),
    );
}

test "managed SQL parameter and capability errors keep their public ABI classes" {
    inline for (.{ error.InvalidSqlSyntax, error.InvalidSqlParameters, error.SqlTypeMismatch, error.SqlCardinalityViolation, error.SqlDivisionByZero }) |err| {
        try std.testing.expectEqual(ErrorCode.invalid_argument, mapError(err));
        try std.testing.expectEqualStrings(@errorName(err), std.mem.span(lastErrorDetail()));
    }
    inline for (.{ error.UnsupportedSqlExecution, error.UnsupportedSqlShape }) |err|
        try std.testing.expectEqual(ErrorCode.unsupported, mapError(err));
}

test "embedded SQL work and result limits surface a bounded request error" {
    inline for (.{ error.SqlResultTooLarge, error.SqlProgramLimitExceeded, error.SqlLimitExceeded, error.SqlWorkingMemoryLimitExceeded, error.RelationalRowResultTooLarge }) |err| {
        try std.testing.expectEqual(ErrorCode.invalid_argument, mapError(err));
    }
}

test "unauthenticated Lite access to an RLS table is a nonretryable capability error" {
    try std.testing.expectEqual(ErrorCode.unsupported, mapError(error.RowPolicyAuthenticationRequired));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.RowPolicyCatalogChanged));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.RowPolicyReadersActive));
    try std.testing.expectEqual(ErrorCode.unsupported, mapError(error.RowPolicyDenied));
    try std.testing.expectEqual(ErrorCode.unsupported, mapError(error.RowPolicyTopologyUnsupported));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.InvalidRowPolicyReceipt));
}

test "bounded Lite retirement admission is retryable while uncertain publication is not" {
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.IndexRebuilding));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.ReadUnavailable));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.LiteRetirementBacklogExceeded));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.FileBusy));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.QueuedDependencyRejected));
    try std.testing.expectEqual(ErrorCode.stalled, mapError(error.CommitVisibilityNotSatisfied));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.TextMergeBackpressureTimeout));
    try std.testing.expectEqualStrings("TextMergeBackpressureTimeout", std.mem.span(lastErrorDetail()));
    inline for (.{ error.DurabilityOutcomeUnknown, error.OutcomeUnknown, error.WriteOutcomeUnknown, error.SqlTransactionOutcomeUnknown, error.SqlMutationOutcomeUnknown, error.CommitDecisionUnknown }) |err| {
        try std.testing.expectEqual(ErrorCode.outcome_unknown, mapError(err));
    }
    // A refusal caused by an earlier unknown outcome is not itself unknown.
    try std.testing.expectEqual(ErrorCode.stalled, mapError(error.OutcomeReconciliationRequired));
    try std.testing.expectEqual(ErrorCode.busy, mapError(error.SqlMutationNotAppliedBusy));
}

test "capi C ABI retains codes for generic failures and copies contextual diagnostics" {
    clearLastError();
    try std.testing.expectEqual(ErrorCode.busy, recordError(.busy, "SQL session limit reached"));
    try std.testing.expectEqual(ErrorCode.busy, lastErrorCode());
    try std.testing.expectEqualStrings("SQL session limit reached", std.mem.span(lastErrorDetail()));
    try std.testing.expectEqual(ErrorCode.invalid_argument, mapErrorContext(error.InvalidCharacter, "scan: invalid base64 key"));
    _ = mapErrorContext(error.InvalidArgument, "add_index: sparse must be boolean");
    try std.testing.expectEqualStrings("add_index: sparse must be boolean: InvalidArgument", std.mem.span(lastErrorDetail()));
    _ = ensureError(.internal, "serialization failed");
    try std.testing.expectEqual(ErrorCode.internal, lastErrorCode());
    clearLastError();
    try std.testing.expectEqual(ErrorCode.ok, lastErrorCode());
    try std.testing.expectEqualStrings("", std.mem.span(lastErrorDetail()));
}

test "capi query retry errors retain the busy ABI diagnostic" {
    try std.testing.expectEqual(ErrorCode.busy, mapErrorContext(error.Busy, "resolver changed; retry"));
    try std.testing.expectEqual(ErrorCode.busy, last_error_code);
}

test "capi resolver replacement preconditions have distinct ABI codes" {
    try std.testing.expectEqual(ErrorCode.cancelled, mapError(error.Cancelled));
    try std.testing.expectEqual(ErrorCode.cancelled, mapError(error.Canceled));
    try std.testing.expectEqual(ErrorCode.replacement_failed, mapError(error.IndexReplacementFailed));
    try std.testing.expectEqual(ErrorCode.replacement_pending, mapError(error.IndexReplacementPending));
    try std.testing.expectEqual(ErrorCode.replacement_configuration_mismatch, mapError(error.IndexReplacementConfigurationMismatch));
}

// C-layout-only error state calls keep physical DB declarations out of control roots.
extern fn antfly_storage_error_clear_v1() callconv(.c) void;
extern fn antfly_storage_error_code_v1() callconv(.c) ErrorCode;
extern fn antfly_storage_error_detail_v1() callconv(.c) [*:0]const u8;
extern fn antfly_storage_error_set_v1(ErrorCode, [*]const u8, usize) callconv(.c) void;
