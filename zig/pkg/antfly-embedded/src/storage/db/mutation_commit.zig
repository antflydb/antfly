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

//! Authoritative local commit, durable receipts and ordered publication.
//! Receivers borrow local resources; lifetime and scheduling remain with DB.

const replication_outbox = @import("durable_outbox.zig");
const DurableReplicationOutboxKind = replication_outbox.Kind;
const write_stage_profile = @import("../write_stage_profile.zig");
pub const IndexTargetVisibility = @import("query_visibility.zig").IndexTargetVisibility;
pub const QueryVisibilityEvent = @import("query_visibility.zig").QueryVisibilityEvent;
const apply_state = @import("derived/apply_state.zig");
const backend_types = @import("../backend_types.zig");
const builtin = @import("builtin");
const change_journal_mod = @import("derived/change_journal.zig");
const derived_executor_mod = @import("derived/derived_executor.zig");
const derived_types = @import("derived/derived_types.zig");
const doc_identity = @import("doc_identity.zig");
const docstore_mod = @import("../docstore.zig");
const document_child_range_effects = @import("document_child_range_effects.zig");
const durable_outbox_store = @import("durable_outbox_store.zig");
const enrichment_artifact_codec = @import("enrichment/artifact_codec.zig");
const enrichment_runtime_mod = @import("enrichment/enrichment_runtime.zig");
const enrichment_state = @import("enrichment/enrichment_state.zig");
const enrichment_worker = @import("enrichment/enrichment_worker.zig");
const execution_resources = @import("execution_resources.zig");
const group_mutations = @import("group_source_mutations.zig");
const graph_mod = @import("../../graph/graph.zig");
const graph_edge_contender = @import("graph_edge_contender.zig");
const graph_edge_ttl_tombstone = @import("graph_edge_ttl_tombstone.zig");
const index_manager_mod = @import("catalog/index_manager.zig");
const index_repair_state = @import("derived/index_repair_state.zig");
const internal_keys = @import("../internal_keys.zig");
const mapper = @import("document_mapper.zig");

fn preparationValidator(input: anytype, historical: bool) @TypeOf(input) {
    if (input) |validator| if (historical) return validator.forHistoricalImport();
    return input;
}
const merge_state_mod = @import("merge_state.zig");
const platform = @import("antfly_platform");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const range_cardinality = @import("range_cardinality.zig");
const range_state_mod = @import("range_state.zig");
const relational_index_catalog = @import("relational/indexes/catalog.zig");
const relational_index_jobs = @import("relational/indexes/jobs.zig");
const relational_index_plans = @import("relational/indexes/plan.zig");
const relational_index_records = @import("relational/indexes/records.zig");
const wal_trace = @import("../write_amplification_trace.zig");
const relational_row_codec = @import("algebraic/relational_row_codec.zig");
const relational_store = @import("relational/rows/store.zig");
const replay_reference = @import("derived/replay_reference.zig");
const replication_commit = @import("commit_integration.zig");
const replication_contract = @import("replication_contract.zig");
const replication_effects_mod = @import("replication_effects.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const row_policy_authority_mod = @import("../../usermgr/row_policy_authority.zig");
const row_policy_bundle_mod = @import("row_policy_bundle.zig");
const runtime_failure_abi = @import("runtime_failure_abi");
const schema_registry_mod = @import("schema_registry.zig");
const std = @import("std");
const record_reader = @import("antfly-json").records;
/// Fails the next primary batch just after it became durable, then disarms.
/// Exercises every caller's committed-but-failed classification.
pub var test_fail_after_primary_commit: if (@import("builtin").is_test) ?anyerror else void = if (@import("builtin").is_test) null else {};
/// Runs once just before the next primary batch's durable store write
/// (including transaction resolution), then disarms. Returning an error fails
/// the batch before its decision; a hook may instead arm a storage fault.
pub const TestHook = struct { ptr: *anyopaque, run: *const fn (*anyopaque) anyerror!void };
pub var test_before_primary_commit: if (@import("builtin").is_test) ?TestHook else void = if (@import("builtin").is_test) null else {};
const table_catalog_mod = @import("table_catalog.zig");
const transactions_mod = @import("../transactions.zig");
const types = @import("types.zig");

pub fn ImplementationFor(comptime S: type, comptime D: type) type {
    return struct {
        const Implementation = S;
        const Allocator = execution_resources.Allocator;
        const AsyncContext = execution_resources.AsyncContext;
        const BatchExecutionContext = execution_resources.BatchExecutionContext;
        const BatchExecutionOptions = execution_resources.BatchExecutionOptions;
        const BatchProfile = execution_resources.BatchProfile;
        const DocumentChildRangeDispatchGroup = execution_resources.DocumentChildRangeDispatchGroup;
        const DurableReplicationOutbox = execution_resources.DurableReplicationOutbox;
        const GeneratedBatchWritePlan = execution_resources.GeneratedBatchWritePlan;
        const GeneratedEmbeddingMemo = execution_resources.GeneratedEmbeddingMemo;
        const GraphArtifactClear = execution_resources.GraphArtifactClear;
        const ManagedSyncTargets = execution_resources.ManagedSyncTargets;
        const MutationBarrier = execution_resources.MutationBarrier;
        const MutexContentionStats = execution_resources.MutexContentionStats;
        const NeighborContextReplayHints = execution_resources.NeighborContextReplayHints;
        const OpenOptions = D.OpenOptions;
        const OrderedApplyReceipt = execution_resources.OrderedApplyReceipt;
        const OverwriteProbeEntry = execution_resources.OverwriteProbeEntry;
        const PrecomputedGeneratedBatch = execution_resources.PrecomputedGeneratedBatch;
        const PreparedRowAllocator = execution_resources.PreparedRowAllocator;
        const PreparedRowEffects = execution_resources.PreparedRowEffects;
        const ProfiledLock = execution_resources.ProfiledLock;
        const RelationalPriorMembership = execution_resources.RelationalPriorMembership;
        const ReplicationAsyncEffectMirror = execution_resources.ReplicationAsyncEffectMirror;
        const ReplicationDeferredCommitGate = execution_resources.ReplicationDeferredCommitGate;
        const ReplicationDeferredCommitGates = execution_resources.ReplicationDeferredCommitGates;
        const RequestPreparationContext = execution_resources.RequestPreparationContext;
        const ShadowState = execution_resources.ShadowState;
        const appendDocumentChildRangeOutboxWrites = D.appendDocumentChildRangeOutboxWrites;
        const decodeDurableReplicationOutbox = D.decodeDurableReplicationOutbox;
        const durableReplicationOutboxKeyAlloc = D.durableReplicationOutboxKeyAlloc;
        const durableReplicationOutboxKindFromKey = D.durableReplicationOutboxKindFromKey;
        const enforceReplicationWriteGateOptional = D.enforceReplicationWriteGateOptional;
        const graph_merge_import_recovery_key = D.graph_merge_import_recovery_key;
        const orderedApplyDisposition = D.orderedApplyDisposition;
        const orderedApplyReceiptWrite = D.orderedApplyReceiptWrite;
        const ordered_apply_receipt_value_len = D.ordered_apply_receipt_value_len;
        const readOrderedApplyReceipt = D.readOrderedApplyReceipt;
        const replicationAppliedSequenceWrite = D.replicationAppliedSequenceWrite;
        const replicationMirrorRequiresDurableOutbox = D.replicationMirrorRequiresDurableOutbox;
        const replicationMirrorSyncEnabled = D.replicationMirrorSyncEnabled;
        const replication_applied_lsn_value_len = D.replication_applied_lsn_value_len;
        const replication_batch_outbox_key = D.replication_batch_outbox_key;
        const replication_replay_outbox_key = D.replication_replay_outbox_key;
        const replication_schema_outbox_key = D.replication_schema_outbox_key;
        const saveAppliedSequencesBatchLockedContext = D.saveAppliedSequencesBatchLockedContext;
        const GeneratedWriteReadSnapshot = S.GeneratedWriteReadSnapshot;
        const appendSourceRevisionWritesForEffects = S.appendSourceRevisionWritesForEffects;
        const appendAssetArtifactSourceIndexMutations = S.appendAssetArtifactSourceIndexMutations;
        const appendDenseArtifactCounterMutations = S.appendDenseArtifactCounterMutations;
        const appendDirectGraphTtlDueWrite = S.appendDirectGraphTtlDueWrite;
        const appendEmbeddingArtifactWrite = S.appendEmbeddingArtifactWrite;
        const appendGraphEdgeArtifactWrite = S.appendGraphEdgeArtifactWrite;
        const appendGraphEndpointRetirements = S.appendGraphEndpointRetirements;
        const appendGraphLifecycleGeneration = S.appendGraphLifecycleGeneration;
        const appendImportedGraphContenderMutations = S.appendImportedGraphContenderMutations;
        const appendMixedDirectGraphContenderMutations = S.appendMixedDirectGraphContenderMutations;
        const appendPrecomputedCoverageOutcomeMutations = S.appendPrecomputedCoverageOutcomeMutations;
        const appendPreparedGraphEdgeArtifactWrite = S.appendPreparedGraphEdgeArtifactWrite;
        const appendRetiredDirectGraphTtlDueDeletes = S.appendRetiredDirectGraphTtlDueDeletes;
        const appendSparseEmbeddingArtifactWrite = S.appendSparseEmbeddingArtifactWrite;
        const appendUniqueBorrowedKeyWithSet = S.appendUniqueBorrowedKeyWithSet;
        const appendUniqueOwnedKeyIndexed = S.appendUniqueOwnedKeyIndexed;
        const appendUniqueReplayRecordHint = S.appendUniqueReplayRecordHint;
        const appendUniqueReplayRecordKeyWithSet = S.appendUniqueReplayRecordKeyWithSet;
        const applyDerivedBacklogPressureContext = S.applyDerivedBacklogPressureContext;
        const applyDerivedBatchToIndexContext = S.applyDerivedBatchToIndexContext;
        const InlineTextPublication = S.InlineTextPublication;
        const prepareInlineTextPublication = S.prepareInlineTextPublication;
        const InlineGraphPublication = S.InlineGraphPublication;
        const prepareInlineGraphPublication = S.prepareInlineGraphPublication;
        const InlineSparsePublication = S.InlineSparsePublication;
        const prepareInlineSparsePublication = S.prepareInlineSparsePublication;
        const InlineDensePublication = S.InlineDensePublication;
        const prepareInlineDensePublication = S.prepareInlineDensePublication;
        const InlineAlgebraicPublication = S.InlineAlgebraicPublication;
        const prepareInlineAlgebraicPublication = S.prepareInlineAlgebraicPublication;
        const attachPreparedUpsertDocumentProjections = S.attachPreparedUpsertDocumentProjections;
        const augmentExtractedWriteWithGraphFieldEdges = S.augmentExtractedWriteWithGraphFieldEdges;
        const augmentExtractedWriteWithGraphFieldEdgesFromSnapshotParsed = S.augmentExtractedWriteWithGraphFieldEdgesFromSnapshotParsed;
        const augmentExtractedWriteWithGraphFieldEdgesParsed = S.augmentExtractedWriteWithGraphFieldEdgesParsed;
        const batchAffectsManagedIndex = S.batchAffectsManagedIndex;
        const buildDerivedBatch = S.buildDerivedBatch;
        const buildOverwrittenDocKeys = S.buildOverwrittenDocKeys;
        const childRangeManifestReader = S.childRangeManifestReader;
        const coalesceKeyValueRequest = S.coalesceKeyValueRequest;
        const collectEnrichmentArtifactDeletesForBatch = S.collectEnrichmentArtifactDeletesForBatch;
        const collectGraphArtifactsForDocIndex = S.collectGraphArtifactsForDocIndex;
        const collectManagedSyncTargetsForRecord = S.collectManagedSyncTargetsForRecord;
        const collectManagedSyncTargetsForRecordWithBatch = S.collectManagedSyncTargetsForRecordWithBatch;
        const directGraphNeighborContextHintsAlloc = S.directGraphNeighborContextHintsAlloc;
        const documentRangeLowerAlloc = S.documentRangeLowerAlloc;
        const encodeTimestampValue = S.encodeTimestampValue;
        const encodeDocumentTimestampValue = S.encodeDocumentTimestampValue;
        const freeOwnedKeySlice = S.freeOwnedKeySlice;
        const capturePreparedEnrichments = S.capturePreparedEnrichments;
        const captureSeedPreparation = S.captureSeedPreparation;
        const validatePreparedEnrichments = S.validatePreparedEnrichments;
        const restorePreparedEnrichments = S.restorePreparedEnrichments;
        const restorePreparedEnrichmentsForRows = S.restorePreparedEnrichmentsForRows;
        const restoreSeedPreparation = S.restoreSeedPreparation;
        const generatedPrecomputeMode = S.generatedPrecomputeMode;
        const graphCleanupReplayWritesAlloc = S.graphCleanupReplayWritesAlloc;
        const graphEndpointCleanupDeletesAlloc = S.graphEndpointCleanupDeletesAlloc;
        const isMergeArtifactKey = S.isMergeArtifactKey;
        const loadDenseArtifactTargetCounter = S.loadDenseArtifactTargetCounter;
        const makeTimestampKey = S.makeTimestampKey;
        const overwriteProbeLessThan = S.overwriteProbeLessThan;
        const planGeneratedEnrichmentsForRows = S.planGeneratedEnrichmentsForRows;
        const prepareGeneratedEnrichments = S.prepareGeneratedEnrichments;
        const prepareRelationalRows = S.prepareRelationalRows;
        const projectedBatchLsmAdmissionBytes = S.projectedBatchLsmAdmissionBytes;
        const relationalColumns = S.relationalColumns;
        const requireRelationalConsumerFields = S.requireRelationalConsumerFields;
        const resolveWriteTimestampFromValue = S.resolveWriteTimestampFromValue;
        const resolveWriteTimestampNs = S.resolveWriteTimestampNs;
        const resolverReplayRetentionRequired = S.resolverReplayRetentionRequired;
        const retainPreparedTextRoots = S.retainPreparedTextRoots;
        const shouldWriteTimestamp = S.shouldWriteTimestamp;
        const storeHasUserDataBounded = S.storeHasUserDataBounded;
        const storedDocumentValuesEqual = S.storedDocumentValuesEqual;
        const strippedStoredDocumentValueAlloc = S.strippedStoredDocumentValueAlloc;
        const takeOwnedSlice = S.takeOwnedSlice;
        const validateDocumentExtractionInlineSources = S.validateDocumentExtractionInlineSources;
        const validateDocumentExtractionInlineSourcesSnapshotParsed = S.validateDocumentExtractionInlineSourcesSnapshotParsed;
        pub fn acquireReplicationMutationShared(self: anytype) ?MutationBarrier.SharedLease {
            const barrier = self.replicationMutationBarrier() orelse return null;
            return barrier.acquireShared();
        }

        pub fn batchContext(self: anytype) BatchExecutionContext {
            return batchContextForRows(self, relationalColumns(self) != null);
        }

        /// A shadow generation already has an immutable source projection.
        /// Do not consult the mutable serving schema during private replay.
        pub fn batchContextForRows(self: anytype, relational: bool) BatchExecutionContext {
            const resources = S.ownerField(self, "core").*.batchExecutionResources();
            return .{
                .ordered_artifact_publication_required = S.ownerField(self, "local_execution").*.artifact_publication_dispatcher != null,
                .alloc = S.ownerField(self, "alloc").*,
                .store = resources.store,
                .index_repair_checkpoint = resources.index_repair_checkpoint,
                .shard_manager = resources.shard_manager,
                .change_journal = resources.change_journal,
                .replay_source = resources.replay_source,
                .index_manager = resources.index_manager,
                .apply_mutex = resources.apply_mutex,
                .portable_runtime_activation_pending = &S.ownerField(self, "async_context").*.portable_runtime_activation_pending,
                .snapshot_admission = resources.snapshot_admission,
                .snapshot_replay_admission = resources.snapshot_replay_admission,
                .repair_replay_mutex = resources.repair_replay_mutex,
                .log_mutex = resources.log_mutex,
                .identity_namespace = resources.identity_namespace,
                .root_generation = S.ownerField(self, "core").*.root_generation,
                .identity_visibility = &S.ownerField(self, "core").*.identity_visibility,
                .artifact_cleanup_maybe = resources.artifact_cleanup_maybe,
                .executor = S.ownerField(self, "executor").*,
                .io = S.ownerField(self, "backend_runtime").*.io(),
                .enrichment_runtime = S.ownerField(self, "enrichment_runtime").*,
                .resolution_runtime = S.ownerField(self, "resolution_runtime").*,
                .promotion_runtime = S.ownerField(self, "promotion_runtime").*,
                .async_context = S.ownerField(self, "async_context").*,
                .relational_base_rows = relational,
                .table_catalog = &S.ownerField(self, "core").*.table_catalog,
                .replication_async_effect_mirror = S.ownerField(self, "local_execution").*.replication_async_effect_mirror,
                .replication_async_batch_mirror = S.ownerField(self, "local_execution").*.replication_async_batch_mirror,
                .replication_async_metadata_mirror = S.ownerField(self, "local_execution").*.replication_async_metadata_mirror,
                .replication_write_gate = S.ownerField(self, "local_execution").*.replication_write_gate,
            };
        }

        // A queued publication contributes one mutation and advances
        // durable progress through its sequence. A post-install cursor
        // CAS cannot repair an earlier hole after its hint is gone.
        // The workerless path proves the same condition at a storage cut.
        fn workerPrecedes(self: *S.PreparedBatchOwner, index_name: []const u8, sequence: u64) bool {
            const previous = S.ownerField(self, "executor").*.appliedSequence(index_name) orelse return false;
            return sequence != 0 and previous == sequence - 1;
        }

        /// Zero can mean either a new, empty projection or a pending
        /// admission. Only the former permits inline sequence one. Prove
        /// that distinction while apply is held, before taking index guards.
        fn mayPublishFirstAlgebraic(self: *S.PreparedBatchOwner, names: []const []const u8) !bool {
            const core = S.ownerField(self, "core").*;
            if (core.index_manager.algebraic_indexes.items.len == 0) return false;
            var cut = try core.store.beginReadTxn();
            defer cut.abort();
            if (try core.store.lastReplaySequenceFromTxn(&cut, 0) != 0) return false;
            const stats = try doc_identity.fastStatsFromTxn(&cut);
            if (stats.next_ordinal != 1 or stats.live_ordinals != 0) return false;
            for (names) |name| {
                if (core.index_manager.algebraicIndex(name) == null) continue;
                if (!core.index_manager.indexLoadComplete(name)) return false;
                const checkpoint = @import("core.zig").DBCore.callerReplayCheckpoint(core.index_manager, core.store, name, .{ .publish_inline = &cut }) catch |err| switch (err) {
                    error.ArtifactRepairRequired => return false,
                    else => return err,
                };
                if (checkpoint.applied_sequence != 0) return false;
            }
            return true;
        }

        /// Leave the entire batch on the journal if any synchronous consumer
        /// still owes earlier work. Probe only under apply. Never replay here.
        fn needsSynchronousReplay(self: *S.PreparedBatchOwner, names: []const []const u8, sequence: u64) !bool {
            if (names.len == 0 or sequence == 0) return false;
            const core = S.ownerField(self, "core").*;
            const through = sequence - 1;
            // An older reservation may still be in group commit. An empty
            // hint lane cannot certify an entry that has not landed yet.
            var cut = try core.store.beginReadTxn();
            defer cut.abort();
            const tip = try core.store.lastReplaySequenceFromTxn(&cut, 0);
            // Deferring inline work is enough for an older prefix. A
            // future cursor would become indistinguishable from a valid
            // one after this append. Check every selected consumer, even
            // when an earlier consumer already needs ordered replay.
            var replay = tip != through;
            for (names) |name| {
                // A queued Lite commit can finish after releasing apply.
                // Its serving checkpoint is mutable until the completion
                // callback releases the per-index guard. Check the durable
                // cursor even on a busy index. The full_index path omits the
                // separate append fence, and an inline commit preserves a
                // higher progress-v2 watermark even on an older HBC root.
                const dense = core.index_manager.denseIndex(name);
                if (dense) |entry| {
                    try core.checkReplayAppendCursors(&cut, &.{name}, &.{});
                    if (!entry.apply_mutex.tryLock()) {
                        replay = true;
                        continue;
                    }
                }
                defer if (dense) |entry| entry.apply_mutex.unlock();
                const checkpoint = @import("core.zig").DBCore.callerReplayCheckpoint(core.index_manager, core.store, name, .{ .publish_inline = &cut }) catch |err| switch (err) {
                    error.ArtifactRepairRequired => {
                        replay = true;
                        continue;
                    },
                    else => return err,
                };
                const applied = checkpoint.applied_sequence;
                if (applied > tip) return error.ArtifactRepairRequired;
                if (replay or applied >= through) continue;
                const cfg = core.index_manager.get(name) orelse return error.ArtifactRepairRequired;
                const hint = @import("derived/derived_worker.zig").targetHintForManagedIndex(.{ .name = name, .kind = cfg.kind });
                replay = try docstore_mod.DocStore.replayHintRecordBetweenAtCut(&cut, hint, applied, through) orelse true;
            }
            return replay;
        }

        pub fn batchInternalPrepared(
            self: anytype,
            req: types.BatchRequest,
            profile: ?*BatchProfile,
            opts: BatchExecutionOptions,
            generated_memo: *GeneratedEmbeddingMemo,
            prepared_row_allocator: *PreparedRowAllocator,
        ) anyerror!void {
            if (@TypeOf(self) == *S.PreparedBatchOwner) return batchInternalPreparedOwned(self, req, profile, opts, generated_memo, prepared_row_allocator);
            var owner = S.PreparedBatchOwner.from(self);
            return batchInternalPreparedOwned(&owner, req, profile, opts, generated_memo, prepared_row_allocator);
        }

        // These resources share the entire preparation/commit lifetime. Keeping
        // their ownership in one frame makes each fallible exit invoke one
        // cleanup, rather than expanding every collection walk at every try.
        const PreparedBatchResources = struct {
            alloc: Allocator,
            effects_arena: std.heap.ArenaAllocator,
            rows: ?[]?mapper.PreparedRelationalWrite = null,
            effects: ?[]PreparedRowEffects = null,
            generated: ?PrecomputedGeneratedBatch = null,
            generated_plan: ?GeneratedBatchWritePlan = null,
            write_plan: ?index_manager_mod.IndexManager.WritePlanSnapshotView = null,
            document_generated: ?PrecomputedGeneratedBatch = null,
            generated_snapshot: GeneratedWriteReadSnapshot = .{},

            noinline fn deinit(resources: *@This()) void {
                const alloc = resources.alloc;
                // Preserve reverse acquisition order: plans and row borrows
                // are released before their catalog lease and backing arena.
                resources.generated_snapshot.deinit(alloc);
                if (resources.document_generated) |*generated| generated.deinit(alloc);
                if (resources.generated_plan) |*plan| plan.deinit();
                if (resources.generated) |*generated| generated.deinit(alloc);
                if (resources.effects) |effects| alloc.free(effects);
                if (resources.rows) |rows| {
                    for (rows) |*maybe_row| if (maybe_row.*) |*row| row.deinit(alloc);
                    alloc.free(rows);
                }
                if (resources.write_plan) |*plan| plan.release();
                resources.effects_arena.deinit();
                resources.* = undefined;
            }
        };

        // Keep one cleanup path for partial reservation and every later exit
        // from the batch. Extracted rows own payloads in the store allocator.
        const MutationWorkspace = struct {
            artifact_only: std.ArrayList([]const u8) = .empty,
            extracted: []mapper.ExtractedWrite = &.{},
            extracted_initialized: usize = 0,
            overwritten_flags: []bool = &.{},
            derived_changed_flags: []bool = &.{},
            overwrite_probe_keys: [][]const u8 = &.{},
            overwrite_probe_values: []?[]const u8 = &.{},
            semantic_noop_store_keys: std.StringHashMapUnmanaged(void) = .empty,

            fn reserve(workspace: *@This(), alloc: Allocator, count: usize) !void {
                workspace.extracted = try alloc.alloc(mapper.ExtractedWrite, count);
                workspace.overwritten_flags = try alloc.alloc(bool, count);
                @memset(workspace.overwritten_flags, false);
                workspace.derived_changed_flags = try alloc.alloc(bool, count);
                @memset(workspace.derived_changed_flags, true);
                workspace.overwrite_probe_keys = try alloc.alloc([]const u8, count);
                workspace.overwrite_probe_values = try alloc.alloc(?[]const u8, count);
            }

            noinline fn deinit(workspace: *@This(), alloc: Allocator, owner_alloc: Allocator) void {
                workspace.semantic_noop_store_keys.deinit(alloc);
                alloc.free(workspace.overwrite_probe_values);
                alloc.free(workspace.overwrite_probe_keys);
                alloc.free(workspace.derived_changed_flags);
                alloc.free(workspace.overwritten_flags);
                for (workspace.extracted[0..workspace.extracted_initialized]) |*item| item.deinit(owner_alloc);
                alloc.free(workspace.extracted);
                workspace.artifact_only.deinit(alloc);
                workspace.* = undefined;
            }
        };

        const MutationWriteBuffers = struct {
            alloc: Allocator,
            preparation_alloc: Allocator,
            batch_envelope: ?[]u8 = null,
            replay_envelope: ?[]u8 = null,
            use_preprepared_rows: bool,
            // All receipt and document revision writes borrow the same
            // sequence through staging and the durability wait.
            source_revision: [8]u8 = undefined,
            store_writes: std.ArrayListUnmanaged(docstore_mod.KVPair) = .empty,
            owned_store_keys: std.ArrayListUnmanaged([]u8) = .empty,
            owned_store_values: std.ArrayListUnmanaged([]u8) = .empty,
            timestamp_writes: std.ArrayListUnmanaged(docstore_mod.KVPair) = .empty,
            explicit_embedding_artifact_writes: std.ArrayListUnmanaged(types.BatchWrite) = .empty,
            explicit_graph_artifact_writes: std.ArrayListUnmanaged(types.BatchWrite) = .empty,
            delete_keys: std.ArrayListUnmanaged([]const u8) = .empty,
            owned_delete_keys: std.ArrayListUnmanaged([]u8) = .empty,
            graph_artifact_clears: std.ArrayListUnmanaged(GraphArtifactClear) = .empty,
            timestamp_delete_keys: std.ArrayListUnmanaged([]const u8) = .empty,
            overwrite_probe_entries: std.ArrayListUnmanaged(OverwriteProbeEntry) = .empty,
            identity_upsert_keys: std.ArrayListUnmanaged([]const u8) = .empty,
            identity_upsert_write_indexes: std.ArrayListUnmanaged(usize) = .empty,
            identity_writes: std.ArrayListUnmanaged(docstore_mod.KVPair) = .empty,
            identity_visibility_deletes: std.ArrayListUnmanaged([]u8) = .empty,
            prepared_embedding_artifact_count: usize = 0,
            prepared_graph_artifact_count: usize = 0,

            fn stageBatchEnvelope(
                buffers: *@This(),
                mirror: ReplicationAsyncEffectMirror,
                from_lsn: u64,
                owner: *?[]u8,
            ) !replication_outbox.Encoded {
                if (owner.* == null) return error.ReplicationPublisherUnavailable;
                std.debug.assert(buffers.batch_envelope == null);
                const pending = try replication_outbox.takeBoundPending(buffers.preparation_alloc, from_lsn, owner, mirror.recoveryBinding());
                buffers.batch_envelope = pending.value;
                return pending;
            }

            fn stageReplayEnvelope(
                buffers: *@This(),
                mirror: ReplicationAsyncEffectMirror,
                from_lsn: u64,
                payload: []const u8,
            ) !replication_outbox.Encoded {
                // The journal still borrows the original for local apply.
                std.debug.assert(buffers.replay_envelope == null);
                const pending = try mirror.pending(buffers.preparation_alloc, from_lsn, payload);
                buffers.replay_envelope = pending.value;
                return pending;
            }

            fn stageTransactionMirror(buffers: *@This(), name: []const u8, pending: replication_outbox.Encoded) ![]const u8 {
                try buffers.store_writes.ensureUnusedCapacity(buffers.alloc, 1);
                try buffers.owned_store_keys.ensureUnusedCapacity(buffers.alloc, 1);
                const key = try buffers.alloc.dupe(u8, name);
                buffers.owned_store_keys.appendAssumeCapacity(key);
                buffers.store_writes.appendAssumeCapacity(.{ .key = key, .value = pending.value });
                return pending.payload;
            }

            fn stageCoverage(
                buffers: *@This(),
                core: anytype,
                outcomes: []const execution_resources.PrecomputedCoverageOutcome,
            ) !index_manager_mod.IndexManager.LocalCoverageGuard {
                return appendPrecomputedCoverageOutcomeMutations(
                    buffers.alloc,
                    core.store,
                    core.index_manager,
                    outcomes,
                    &buffers.source_revision,
                    &buffers.store_writes,
                    &buffers.delete_keys,
                    &buffers.owned_store_keys,
                    &buffers.owned_store_values,
                );
            }

            noinline fn deinit(buffers: *@This()) void {
                if (buffers.batch_envelope) |value| buffers.preparation_alloc.free(value);
                if (buffers.replay_envelope) |value| buffers.preparation_alloc.free(value);
                for (buffers.identity_visibility_deletes.items) |key| buffers.alloc.free(key);
                buffers.identity_visibility_deletes.deinit(buffers.alloc);

                for (buffers.identity_writes.items) |item| {
                    buffers.alloc.free(@constCast(item.key));
                    buffers.alloc.free(@constCast(item.value));
                }
                buffers.identity_writes.deinit(buffers.alloc);

                buffers.identity_upsert_write_indexes.deinit(buffers.alloc);
                buffers.identity_upsert_keys.deinit(buffers.alloc);
                buffers.overwrite_probe_entries.deinit(buffers.alloc);

                for (buffers.timestamp_delete_keys.items) |key| buffers.alloc.free(@constCast(key));
                buffers.timestamp_delete_keys.deinit(buffers.alloc);

                if (!buffers.use_preprepared_rows)
                    for (buffers.graph_artifact_clears.items) |*item| item.deinit(buffers.alloc);
                buffers.graph_artifact_clears.deinit(buffers.alloc);

                for (buffers.owned_delete_keys.items) |key| buffers.alloc.free(key);
                buffers.owned_delete_keys.deinit(buffers.alloc);

                buffers.delete_keys.deinit(buffers.alloc);

                for (buffers.explicit_graph_artifact_writes.items[buffers.prepared_graph_artifact_count..]) |item| {
                    buffers.alloc.free(@constCast(item.key));
                    buffers.alloc.free(@constCast(item.value));
                }
                buffers.explicit_graph_artifact_writes.deinit(buffers.alloc);

                for (buffers.explicit_embedding_artifact_writes.items[buffers.prepared_embedding_artifact_count..]) |item| {
                    buffers.alloc.free(@constCast(item.key));
                    buffers.alloc.free(@constCast(item.value));
                }
                buffers.explicit_embedding_artifact_writes.deinit(buffers.alloc);

                if (!buffers.use_preprepared_rows) {
                    for (buffers.timestamp_writes.items) |item| {
                        buffers.alloc.free(@constCast(item.key));
                        buffers.alloc.free(@constCast(item.value));
                    }
                }
                buffers.timestamp_writes.deinit(buffers.alloc);

                for (buffers.owned_store_values.items) |value| buffers.alloc.free(value);
                buffers.owned_store_values.deinit(buffers.alloc);

                for (buffers.owned_store_keys.items) |key| buffers.alloc.free(key);
                buffers.owned_store_keys.deinit(buffers.alloc);

                buffers.store_writes.deinit(buffers.alloc);
                buffers.* = undefined;
            }
        };

        // Only failures of the frozen input check before a row can be
        // written admit a durable rejection. A later I/O failure must be
        // replayed and an incomplete local catalog must catch up.
        fn frozenInputError(timeline: bool, err: anyerror) anyerror {
            if (!timeline) return err;
            return switch (err) {
                error.VersionConflict, error.EnrichmentSourceChanged, error.ArtifactCatalogDrift => error.StalePreparedTimelineVote,
                else => err,
            };
        }

        // Debug emits deferred work at every fallible exit. Keep the ordered
        // unwind in one place, including failures before admission completes.
        const BatchExit = struct {
            maintenance_attempted: bool = false,
            sync_targets: ManagedSyncTargets = .{},
            replay_sequence: u64 = 0,
            replay_level: types.SyncLevel = .write,
            replay_durable: bool = false,
            target_delivered: bool = false,
            executor_delivered: bool = false,
            replication_mutation: ?MutationBarrier.SharedLease = null,
            total_start_ns: ?u64 = null,
            schedule_replication_recovery_on_exit: bool = false,
            foreground_write: resource_manager_mod.ResourceManager.ForegroundWriteLease = .{},
            failed: bool = false,

            noinline fn finish(state: *BatchExit, self: *S.PreparedBatchOwner, profile: ?*BatchProfile) void {
                state.foreground_write.release();
                if (state.schedule_replication_recovery_on_exit) self.scheduleDurableReplicationOutboxRecovery();
                if (state.total_start_ns) |start| {
                    if (profile) |active| active.total_ns += monotonicTimeNs() - start;
                }
                if (state.replication_mutation) |*lease| lease.release();

                // Notify after releasing the guards, while scoped targets live.
                const sequence = state.replay_sequence;
                if (state.failed and state.replay_durable and sequence != 0) {
                    const targets = state.sync_targets;
                    if (!state.target_delivered) notifyQueryVisibilityTargetAdvancedScoped(S.ownerField(self, "async_context").*, sequence, targets.target_identities, targets.target_scope_known);
                    if (!state.executor_delivered and S.ownerField(self, "executor").*.hasWorkers()) notifyExecutorForSyncLevelWithDenseBulkDeferral(S.ownerField(self, "async_context").*, S.ownerField(self, "executor").*, state.replay_level, sequence, targets);
                    if (S.ownerField(self, "enrichment_runtime").*) |runtime| runtime.notifySequence(sequence);
                    self.notifyResolverReplayRuntimes(sequence);
                }
                state.sync_targets.deinit(S.ownerField(self, "alloc").*);
                if (state.maintenance_attempted) {
                    // Wake even on an ambiguous commit. The worker re-reads durable state.
                    S.ownerField(self, "local_execution").*.relational_index_maintenance_sweep.request();
                    S.ownerField(self, "local_execution").*.relational_index_retry_after_ns.store(0, .release);
                }
            }
        };

        noinline fn batchInternalPreparedOwned(
            self: *S.PreparedBatchOwner,
            incoming_req: types.BatchRequest,
            profile: ?*BatchProfile,
            opts: BatchExecutionOptions,
            generated_memo: *GeneratedEmbeddingMemo,
            prepared_row_allocator: *PreparedRowAllocator,
        ) anyerror!void {
            self.preparation_context = opts.preparation_context;
            if (opts.preparation_context) |context| try context.check();
            // Validate and resolve the original transform exactly once, in
            // the engine that applies it. A substituted request has lost
            // the transform paths that establish seed-only ownership.
            if (comptime @import("../engine_selection.zig").enabled) {
                prepared_row_allocator.captureIoDomain();
                return @import("antfly_source_root").antfly_sources.storage_engine.call("batchPrepared", .{ self, incoming_req, profile, opts, generated_memo, prepared_row_allocator });
            }
            // The isolated command has already been validated. Its inner
            // batch carries no user rows. Commit the curation and its replay
            // sequence together with control progress at the same log index.
            const timeline_review = opts.timeline_clock != null and opts.resolver_review_command != null;
            const timeline_cleanup = opts.timeline_clock != null and incoming_req.graph_endpoint_cleanup;
            if (timeline_cleanup) {
                try @import("../statement_range.zig").ArtifactEffect.requireGraphCleanup(incoming_req);
            }
            const timeline_activation = opts.timeline_clock != null and incoming_req.activate_range_tracking;
            if (timeline_activation) {
                // Carry the marker and ordered receipt in one primary commit.
                // An activation cannot advance the logical row frontier.
                if (opts.source_producer != .unlabelled or opts.group_source_command != null or
                    opts.extra_store_writes.len != 0 or opts.extra_store_deletes.len != 0 or
                    opts.outcome_marker_writes.len != 0 or opts.client_receipt != null)
                    return error.InvalidBatchRequest;
                try @import("../range_protection.zig").requireStatementActivation(incoming_req);
            }
            const timeline_group = opts.timeline_clock != null and opts.group_source_command != null;
            if (timeline_group) {
                // DB extracts the isolated command into the execution options.
                // Check that its inner batch cannot smuggle rows past the clock.
                if (incoming_req.group_source != null or opts.source_producer != .unlabelled or
                    opts.extra_store_writes.len != 0 or opts.extra_store_deletes.len != 0 or
                    opts.outcome_marker_writes.len != 0) return error.InvalidGroupedSourceCommand;
                var control = incoming_req;
                control.group_source = opts.group_source_command.?.*;
                try @import("../statement_range.zig").ArtifactEffect.requireOrderedGroupSource(control);
            }
            const timeline_merge = opts.timeline_clock != null and incoming_req.merge_replication != null;
            if (!timeline_merge and (incoming_req.timeline_merge_vectors.len != 0 or incoming_req.timeline_merge_timestamps.len != 0))
                return error.InvalidBatchRequest;
            if (timeline_merge) {
                // Structural controls have a separate ordered transaction.
                if (incoming_req.merge_checkpoint != null) return error.InvalidBatchRequest;
                try incoming_req.requireTimelineMerge();
            }
            var decoded_prepared = if (incoming_req.prepared_enrichments_json) |json|
                try record_reader.parseFromSlice(execution_resources.PreparedEnrichments, S.ownerField(self, "alloc").*, json, .{ .allocate = .alloc_always })
            else
                null;
            defer if (decoded_prepared) |*packet| packet.deinit();
            var req = incoming_req;
            if (decoded_prepared) |packet| {
                // A seeds packet replaces apply-time seed acceptance for an
                // ordinary write; a direct packet serves only its requirement.
                const seeds_packet = packet.value.mode == .seeds;
                if (seeds_packet == (req.commit_requires == .direct_enrichments)) return error.InvalidBatchRequest;
                // A transaction's seeds packet is consumed at its resolution.
                if (seeds_packet and req.transaction != null) return error.InvalidBatchRequest;
                if (!seeds_packet and packet.value.seed_only_documents.len != 0) return error.InvalidBatchRequest;
                if (opts.transaction_resolution == null) {
                    if (seeds_packet) try @import("artifact_seeds.zig").validateSeedOnlyDocuments(S.ownerField(self, "alloc").*, req, packet.value.seed_only_documents);
                    req.writes = packet.value.writes;
                    req.deletes = packet.value.deletes;
                    req.transforms = &.{};
                    req.graph_writes = packet.value.graph_writes;
                    req.graph_deletes = packet.value.graph_deletes;
                }
            }

            @setEvalBranchQuota(100_000);
            const maintenance_contract = @import("relational/indexes/maintenance_contract.zig");
            var exit: BatchExit = .{};
            const sync_targets = &exit.sync_targets;
            defer exit.finish(self, profile);
            errdefer exit.failed = true;
            for (req.writes) |write| if (relational_index_catalog.Controller.isReservedMetadataKey(write.key)) {
                const trusted = opts.transaction_resolution != null or opts.replication_applied_lsn_marker != null;
                const validation = @import("relational/integrity/activation_contract.zig");
                if (trusted and std.mem.eql(u8, write.key, validation.validation_key)) {
                    _ = try validation.ForeignKeyValidationRecord.decode(write.value);
                    continue;
                }
                if (trusted and std.mem.eql(u8, write.key, validation.validation_inputs_key)) {
                    _ = try @import("relational/schema_change/schema_owner_contract.zig").inputParts(write.value);
                    continue;
                }
                if (!trusted or !maintenance_contract.isControlKey(write.key)) return error.ReservedRelationalIndexMetadataKey;
                _ = try maintenance_contract.Control.decode(write.value);
                exit.maintenance_attempted = true;
            };
            for (req.deletes) |key| if (relational_index_catalog.Controller.isReservedMetadataKey(key)) return error.ReservedRelationalIndexMetadataKey;
            for (req.transforms) |transform| if (relational_index_catalog.Controller.isReservedMetadataKey(transform.key)) return error.ReservedRelationalIndexMetadataKey;
            const schema_namespace = if (opts.transaction_resolution) |resolution|
                resolution.schema_namespace_generation orelse S.ownerField(self, "core").*.schemaNamespaceGeneration()
            else
                S.ownerField(self, "core").*.schemaNamespaceGeneration();
            if (schema_namespace != S.ownerField(self, "core").*.schemaNamespaceGeneration()) return error.PreparedGenerationChanged;
            if (openModeRequiresReadOnlyBackends(S.ownerField(self, "open_mode").*)) return error.ReadOnly;
            if (!opts.bypass_replication_write_gate and self.denseRepairWriteBackpressured()) return error.DenseRepairBackpressure;
            if (!opts.bypass_replication_write_gate) {
                if (opts.checked_native_atomic) |checked| {
                    // Real preflight completed before row-policy/preparation
                    // admission. Recheck flags without repeating waits.
                    if (checked.schema_namespace_generation != S.ownerField(self, "core").*.schemaNamespaceGeneration() or
                        S.ownerField(self, "async_context").*.primary_replication_append_pending.load(.acquire) or
                        S.ownerField(self, "local_execution").*.durable_replication_startup_barrier_pending.load(.acquire) or
                        S.ownerField(self, "local_execution").*.row_policy_replication_outbox_pending.load(.acquire)) return error.PreparedReadSetChanged;
                } else try self.ensureDurableReplicationStartupBarrier();
            }
            if (S.ownerField(self, "core").*.index_manager.resource_manager) |manager| {
                // Soft delay before apply admission only. Never wait for a
                // replay frontier after committing the caller's primary WAL.
                if (manager.storage_io.enabled and opts.checked_native_atomic == null and
                    opts.transaction_resolution == null and !opts.bypass_replication_write_gate and
                    S.ownerField(self, "executor").*.backlogThrottleTargetSequence() != null)
                {
                    sleepNs(manager.storage_io.ingestDelayNs());
                    if (opts.preparation_context) |context| try context.check();
                }
            }
            exit.replication_mutation = if (opts.checked_native_atomic) |checked| moved: {
                const owned = checked.replication_owner.*;
                checked.replication_owner.* = null;
                break :moved owned;
            } else if (opts.bypass_replication_write_gate) null else self.acquireReplicationMutationShared();
            if (!opts.bypass_replication_write_gate) try self.enforceReplicationWriteGate();
            // Checked native admission ran the real synchronous policy preflight
            // before RLS/preparation/apply admission. Its moved shared lease
            // pins that configuration; do not reacquire the publisher log mutex
            // while the native planner already owns apply. Normal commit still
            // performs the configured durable append and acknowledgement checks.
            if (!opts.bypass_replication_write_gate and opts.checked_native_atomic == null) try self.preflightReplicationBatchSyncCommit();
            exit.total_start_ns = monotonicTimeNs();
            try S.ownerField(self, "executor").*.checkSyncLevelHealth(req.sync_level);

            // Admit projected LSM pressure before spending CPU, memory, or provider
            // calls on a PreparedRow that cannot yet commit. Maintenance workers
            // remain able to drain the pressure because no DB apply lock is held.
            if (S.ownerField(self, "core").*.index_manager.resource_manager) |manager| {
                if (opts.checked_native_atomic != null) {
                    // The real pressure wait ran before native apply admission.
                    // A changed hard limit must reject here rather than park
                    // while retaining the checked planner fence.
                    const bytes = projectedBatchLsmAdmissionBytes(req);
                    const decision = manager.admissionDecision(.lsm_in_memory_state, bytes);
                    if ((decision.hard_limit_bytes != 0 and bytes > decision.hard_limit_bytes) or decision.action == .reject_work) return error.ResourceBudgetExceeded;
                    if (decision.action == .throttle_writes and decision.pressure == .hard) return error.ResourceTemporarilyUnavailable;
                } else try manager.awaitAdmission(.lsm_in_memory_state, projectedBatchLsmAdmissionBytes(req));
            }
            const preparation_timestamp_ns = if (req.document_version_scheme == .revision_v1 or req.timestamp_ns != 0) req.timestamp_ns else S.ownerField(self, "backend_runtime").*.clock().nowRealtimeNs();
            const ordered_relational_version = if (opts.ordered_relational_version)
                try @import("../ttl.zig").orderedRelationalVersion((opts.ordered_apply_receipt orelse return error.InvalidOrderedApplyReceipt).index)
            else
                null;
            const preparation_alloc = prepared_row_allocator.allocator();
            var reserved_document_versions = std.StringHashMapUnmanaged(u64).empty;
            defer reserved_document_versions.deinit(preparation_alloc);
            if (opts.transaction_resolution) |resolution| {
                for (resolution.document_revision_references) |reference| {
                    if (reference.version == 0 or reference.version > @import("../document_revision_reservation.zig").max_version) return error.InvalidTxnRecord;
                    const slot = try reserved_document_versions.getOrPut(preparation_alloc, reference.key);
                    if (slot.found_existing) return error.InvalidTxnRecord;
                    slot.value_ptr.* = reference.version;
                }
            }

            // Everything below through the index-plan/writer scratch lives only
            // until this attempt's commit completes (same lifetime the explicit
            // frees already gave it): the coalesced write/delete order map, the
            // transform read snapshot, the merged graph write/delete arrays, the
            // relational index-ready flags, and the index-record writer. Bump
            // allocation from one arena replaces many small tracked
            // allocator calls (each independently charged against the
            // DebugAllocator's per-allocation bookkeeping) with a handful of
            // page requests; the individual `.deinit`/`.free` calls below stay
            // in place (a no-op against an arena allocator) so a retry/error
            // path that forgets one costs nothing extra, and `commit_arena`
            // itself is torn down, once, when this attempt returns.
            var commit_arena = std.heap.ArenaAllocator.init(preparation_alloc);
            defer commit_arena.deinit();
            const commit_alloc = commit_arena.allocator();

            // Resolve request ordering and transforms before row preparation. A
            // transform that reads durable state carries an optimistic version
            // predicate into the commit fence; retries rebuild both the effective
            // JSON and every derived artifact from a fresh base.
            const resolve_transforms_start_ns = monotonicTimeNs();
            var transform_snapshot = try self.captureTransformReadSnapshot(
                commit_alloc,
                types.BatchWrite,
                req.writes,
                req.deletes,
                req.transforms,
            );
            defer transform_snapshot.deinit(commit_alloc);
            var effective_ops = try coalesceKeyValueRequest(
                self,
                commit_alloc,
                types.BatchWrite,
                req.writes,
                req.deletes,
                req.transforms,
                &transform_snapshot,
            );
            // After coalescing, so a missing document reports as such.
            defer effective_ops.deinit(commit_alloc);
            const seeds = @import("artifact_seeds.zig");
            const BindingCatalog = struct {
                manager: *index_manager_mod.IndexManager,
                view: ?index_manager_mod.IndexManager.WritePlanSnapshotView = null,

                fn external(ctx: *@This(), name: []const u8) !bool {
                    if (ctx.view == null) ctx.view = try ctx.manager.acquireWritePlanSnapshot();
                    return seeds.externallyMaintainedAsset(&ctx.view.?.plan().seed_catalog, name);
                }

                fn validate(ctx: *const @This()) !void {
                    if (ctx.view) |view| if (view.generation() != ctx.manager.writePlanGeneration()) return error.PreparedGenerationChanged;
                }
            };
            var bindings = BindingCatalog{ .manager = S.ownerField(self, "core").*.index_manager };
            defer if (bindings.view) |*view| view.release();
            try seeds.requireSeedOnlyTransformBindings(commit_alloc, req, &bindings, BindingCatalog.external);
            if (req.commit_requires == .direct_enrichments)
                _ = try @import("commit_requirements.zig").sourceBudget(effective_ops.writes, effective_ops.deletes);
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.resolve_transforms_ns, resolve_transforms_start_ns);

            if (req.reject_graph_transform_projections and
                (effective_ops.graph_writes.items.len != 0 or effective_ops.graph_deletes.items.len != 0))
            {
                return error.UnsupportedTransformOperation;
            }

            const merge_effective_req_start_ns = monotonicTimeNs();
            var owned_effective_graph_writes: ?[]types.GraphEdgeWrite = null;
            defer if (owned_effective_graph_writes) |owned| commit_alloc.free(owned);
            const effective_graph_writes = if (effective_ops.graph_writes.items.len == 0)
                req.graph_writes
            else blk: {
                const combined = try commit_alloc.alloc(types.GraphEdgeWrite, req.graph_writes.len + effective_ops.graph_writes.items.len);
                @memcpy(combined[0..req.graph_writes.len], req.graph_writes);
                @memcpy(combined[req.graph_writes.len..], effective_ops.graph_writes.items);
                owned_effective_graph_writes = combined;
                break :blk combined;
            };

            var owned_effective_graph_deletes: ?[]types.GraphEdgeDelete = null;
            defer if (owned_effective_graph_deletes) |owned| commit_alloc.free(owned);
            const effective_graph_deletes = if (effective_ops.graph_deletes.items.len == 0)
                req.graph_deletes
            else blk: {
                const combined = try commit_alloc.alloc(types.GraphEdgeDelete, req.graph_deletes.len + effective_ops.graph_deletes.items.len);
                @memcpy(combined[0..req.graph_deletes.len], req.graph_deletes);
                @memcpy(combined[req.graph_deletes.len..], effective_ops.graph_deletes.items);
                owned_effective_graph_deletes = combined;
                break :blk combined;
            };

            var effective_req: types.BatchRequest = .{
                // A receipt and the afterimage form one replay operation.
                // Preserve its original producer across a standby cutover.
                .source_producer = if (opts.client_receipt != null) req.source_producer else .unlabelled,
                .artifact_catalog = req.artifact_catalog,
                .row_policy_principal_proof = req.row_policy_principal_proof,
                .row_policy_database = req.row_policy_database,
                .row_policy_admitted_at_seconds = req.row_policy_admitted_at_seconds,
                .trigger_receipts = req.trigger_receipts,
                .trigger_preparation_proof = req.trigger_preparation_proof,
                .trigger_preparation_group_id = req.trigger_preparation_group_id,
                .trigger_preparation_command_digest = req.trigger_preparation_command_digest,
                .trigger_preparation_admitted_at_seconds = req.trigger_preparation_admitted_at_seconds,
                .normalized_graph_rows = req.normalized_graph_rows,
                .range_guards = req.range_guards,
                .restore_staging_scope = req.restore_staging_scope,
                .restore_staging_plan_id = req.restore_staging_plan_id,
                .schema_version = req.schema_version,
                .relational_schema_version = req.relational_schema_version,
                .relational_integrity_generation_set = req.relational_integrity_generation_set,
                .relational_repair = req.relational_repair,
                .activate_range_tracking = req.activate_range_tracking,
                .integrity = req.integrity,
                .integrity_commands = req.integrity_commands,
                .relational_activation = req.relational_activation,
                .relational_retirement = req.relational_retirement,
                .relational_index_maintenance = req.relational_index_maintenance,
                .writes = effective_ops.writes,
                .deletes = effective_ops.deletes,
                .graph_endpoint_cleanup = req.graph_endpoint_cleanup,
                .graph_endpoint_cleanup_planned = req.graph_endpoint_cleanup_planned,
                .graph_endpoint_cleanup_guards = req.graph_endpoint_cleanup_guards,
                .graph_writes = effective_graph_writes,
                .graph_deletes = effective_graph_deletes,
                .transforms = &.{},
                .predicates = req.predicates,
                .timestamp_ns = preparation_timestamp_ns,
                .document_version_scheme = if (req.document_version_scheme != .admit_current) req.document_version_scheme else if (opts.ordered_apply_receipt != null) .legacy else .revision_v1,
                .sync_level = req.sync_level,
                .commit_requires = req.commit_requires,
                .reject_graph_transform_projections = req.reject_graph_transform_projections,
                .split_checkpoint = req.split_checkpoint,
                .split_replication = req.split_replication,
                .split_transition = req.split_transition,
                .merge_source_transition = req.merge_source_transition,
                .merge_checkpoint = req.merge_checkpoint,
                .merge_replication = req.merge_replication,
                .merge_page = req.merge_page,
                .merge_artifacts = req.merge_artifacts,
                .transaction = req.transaction,
            };
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.merge_effective_req_ns, merge_effective_req_start_ns);

            // Pin one immutable layout for the request and do the allocation-heavy
            // parse/extract/hash/encode work before entering the serialized apply
            // section. A concurrent schema/index publication or transform-base
            // mutation is detected after admission by comparing pinned epochs.
            // A committed entry retains the schema version used when its write
            // was admitted. Metadata may have published a newer active schema
            // before this replica applies the entry, just as a prepared durable
            // transaction may finish after publication. Use the immutable
            // historical write view for both cases without changing the active
            // schema or its durable catalog.
            const request_schema_binding: ?transactions_mod.SchemaBinding = if (opts.transaction_resolution) |resolution|
                resolution.schema_binding
            else if (opts.ordered_apply_receipt != null and (req.relational_schema_version != null or req.schema_version != null))
                .{ .version = req.relational_schema_version orelse req.schema_version }
            else
                null;
            var request_schema_view = try self.acquireTransactionSchemaView(preparation_alloc, request_schema_binding);
            defer if (request_schema_view) |*view| view.release();
            if (req.schema_version) |version| {
                const view = request_schema_view orelse return error.PreparedGenerationChanged;
                if (view.version() != version) return error.PreparedGenerationChanged;
            }
            // Only authenticated hot-standby replay may supply final scoped metadata effects
            // without local participant intents. Scope, key kinds, owner range and
            // generation are revalidated below under the apply fence.
            const historical_restore = if (opts.restore_staging) |admission| admission.population == null else false;
            const scoped_restore_replication_apply = opts.replication_applied_lsn_marker != null and effective_req.restore_staging_scope != null and opts.restore_staging == null;
            const live_replication_apply = opts.replication_applied_lsn_marker != null and effective_req.restore_staging_scope == null and opts.restore_staging == null;
            // lite-single-commit-write-path.md §3.3c: a single-table write
            // deciding its own UNIQUE claims for the first time, in this
            // same call (`capi/sql.zig`'s `commitCoordinated`). Unlike
            // `live_replication_apply`/`scoped_restore_replication_apply`
            // (replaying a decision some OTHER writer already made), this
            // caller is the first and only decider, so it still runs full
            // validation below -- see `prepareLocalIntegrityDecision`.
            const local_decision_apply = opts.integrity_authority == .local_decision;
            if (opts.transaction_resolution == null and !scoped_restore_replication_apply and !live_replication_apply and !local_decision_apply) {
                for (effective_ops.writes) |write| if (isProtectedIntegrityKey(write.key) or isProtectedRangeWriteKey(write.key)) return error.InvalidIntegrityOperation;
                for (effective_ops.deletes) |key| if (isProtectedIntegrityKey(key) or isProtectedRangeWriteKey(key)) return error.InvalidIntegrityOperation;
                if (opts.checked_native_atomic == null and !req.graph_endpoint_cleanup_planned and hasCoordinatedConstraints(request_schema_view) and opts.restore_staging == null and req.split_replication == null and req.merge_replication == null and (effective_ops.writes.len != 0 or effective_ops.deletes.len != 0))
                    return error.ForeignKeyCoordinationRequired;
            }
            // Physical population/resolution already carries owner-authenticated
            // row provenance and never runs triggers. Every logical mutation,
            // including ordered replay of prepared statements, verifies the
            // immutable trigger receipt before parsing or entering apply.
            if (opts.checked_native_atomic == null and opts.transaction_resolution == null and opts.restore_staging == null and
                !scoped_restore_replication_apply and !live_replication_apply and
                req.split_replication == null and req.merge_replication == null)
            {
                try @import("../../sql/trigger_native_admission.zig").requireSchemaView(req, request_schema_view != null);
                try @import("../../sql/trigger_native_admission.zig").requireOwnerTable(req, S.ownerField(self, "core").*.identity_namespace.table_id);
                if (request_schema_view) |view| try @import("../../sql/trigger_native_admission.zig").verify(
                    preparation_alloc,
                    view,
                    req,
                    S.ownerField(self, "local_execution").*.sql_preparation_secret,
                    S.ownerField(self, "local_execution").*.sql_preparation_issuer,
                    @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)),
                    opts.ordered_apply_receipt != null or opts.native_initial_child_entry != null,
                ) else try @import("../../sql/trigger_native_admission.zig").verifyNoSchema(
                    preparation_alloc,
                    req,
                    S.ownerField(self, "local_execution").*.sql_preparation_secret,
                    S.ownerField(self, "local_execution").*.sql_preparation_issuer,
                    @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)),
                    opts.ordered_apply_receipt != null or opts.native_initial_child_entry != null,
                );
            }
            if (req.relational_schema_version) |version| {
                const view = request_schema_view orelse return error.InvalidRelationalRowsRequest;
                if (view.storageMode() != .relational) return error.InvalidRelationalRowsRequest;
                if (view.version() != version) return error.PreparedGenerationChanged;
            }
            var prepared_document: ?mapper.PreparedDocumentBatch = null;
            defer if (prepared_document) |*prepared| prepared.deinit();
            if (request_schema_view) |view| if (view.storageMode() == .document and (if (view.validator()) |validator| validator.requiresDocumentPreparation() else false) and effective_req.writes.len != 0) {
                const validator = preparationValidator(view.validator(), historical_restore) orelse return error.InvalidSchemaUpdateRequest;
                prepared_document = try mapper.PreparedDocumentBatch.init(preparation_alloc, effective_req.writes, validator, historical_restore or opts.preserve_logical_values or opts.replication_applied_lsn_marker != null or req.split_replication != null or req.merge_replication != null);
                effective_req.writes = prepared_document.?.writes;
            };
            // Integrity effects may only enter through durable transaction
            // prepare, or (new) a `.local_decision` call's own
            // `integrity_commands` -- validated and applied below, in this
            // same apply-locked section, never read back from storage.
            if (req.integrity.len != 0 or req.relational_activation != null or req.relational_retirement != null or req.relational_index_maintenance != null) return error.InvalidIntegrityOperation;
            if (req.integrity_commands.len != 0 and !local_decision_apply) return error.InvalidIntegrityOperation;
            var relational_index_snapshot = S.ownerField(self, "core").*.relational_indexes.acquire();
            defer if (relational_index_snapshot) |*index_snapshot| index_snapshot.deinit();
            // index_ready is a one-shot flag array sized once per batch, unlike
            // prepared_index_keys/index_writer below, which the comments on
            // their own types document as reusable flat buffers meant to
            // amortize across every row of a multi-row batch via
            // clearRetainingCapacity/ensureTotalCapacity; those stay on
            // preparation_alloc so a large batch keeps reusing one backing
            // allocation instead of abandoning a page per row inside an arena.
            const index_ready = try commit_alloc.alloc(bool, if (relational_index_snapshot) |index_snapshot| index_snapshot.plan.boundIndexes().len else 0);
            defer commit_alloc.free(index_ready);
            var prepared_index_keys: ?relational_index_plans.Batch = if (relational_index_snapshot) |index_snapshot|
                relational_index_plans.Batch.init(preparation_alloc, index_snapshot.plan)
            else
                null;
            defer if (prepared_index_keys) |*keys| keys.deinit();
            if (relational_index_snapshot) |index_snapshot| {
                const view = request_schema_view orelse return error.PreparedGenerationChanged;
                if (index_snapshot.plan.schemaView().epoch != view.epoch and opts.ordered_apply_receipt == null)
                    return error.PreparedGenerationChanged;
            }
            var index_writer = relational_index_records.Writer.init(preparation_alloc);
            defer index_writer.deinit();
            // Row side effects outlive speculative preparation but are consumed as
            // borrowed slices by the serialized commit. A batch arena turns their
            // many small keys/payloads into bump allocations and one release.
            var preparation = PreparedBatchResources{
                .alloc = preparation_alloc,
                .effects_arena = std.heap.ArenaAllocator.init(preparation_alloc),
            };
            defer preparation.deinit();
            var prepared_write_plan_generation: ?u64 = null;
            // Document-mode analogue of the relational hoist below: extraction and
            // generated-enrichment precompute (asset/chunk/embedding requests) run
            // here, before the exclusive apply lock, instead of unconditionally
            // in-lock. `preparation.document_generated` is reused under the lock
            // only if the catalog generation this precompute observed is still
            // current (`document_generated_write_plan_generation`) and this
            // batch's own write keys have not been touched by another commit
            // since (`preparation.generated_snapshot`, validated unconditionally
            // alongside `transform_snapshot` below). Either check failing forces
            // `PreparedGenerationChanged`/`PreparedReadSetChanged`, which the
            // existing bounded retry in `batchInternalWithPreparationAllocator`
            // already handles by recomputing from a fresh snapshot -- never by
            // silently reusing stale precompute.
            var document_generated_write_plan_generation: ?u64 = null;
            if (prepared_document != null) {
                preparation.write_plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                document_generated_write_plan_generation = preparation.write_plan.?.generation();
            }
            if (request_schema_view) |view| if (view.storageMode() == .relational) {
                var stable_keys = std.StringHashMapUnmanaged(void).empty;
                defer stable_keys.deinit(preparation_alloc);
                try stable_keys.ensureTotalCapacity(preparation_alloc, std.math.cast(u32, effective_req.writes.len) orelse
                    return error.InvalidBatchRequest);
                var eligible = true;
                for (effective_req.writes) |write| if (isMetadataKey(write.key)) {
                    eligible = false;
                    break;
                } else {
                    const result = stable_keys.getOrPutAssumeCapacity(write.key);
                    if (result.found_existing) {
                        eligible = false;
                        break;
                    }
                };
                if (eligible) for (effective_req.deletes) |key| if (stable_keys.contains(key)) {
                    eligible = false;
                    break;
                };
                if (eligible) {
                    if (req.commit_requires == .direct_enrichments) preparation.generated_snapshot = try self.captureGeneratedWriteReadSnapshot(preparation_alloc, effective_req.writes);
                    const requires_inline_generated =
                        (req.sync_level == .full_text or req.sync_level == .enrichments or req.sync_level == .full_index or req.commit_requires == .direct_enrichments) or
                        opts.force_generated_artifact_names.len != 0 or
                        splitShadowRequiresMaterializedDerivedBatch(self);
                    const rows = try preparation_alloc.alloc(?mapper.PreparedRelationalWrite, effective_req.writes.len);
                    @memset(rows, null);
                    preparation.rows = rows;
                    const effects = try preparation_alloc.alloc(PreparedRowEffects, effective_req.writes.len);
                    for (effects) |*effect| effect.* = .{};
                    preparation.effects = effects;
                    const prepare_start_ns = monotonicTimeNs();
                    preparation.write_plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                    prepared_write_plan_generation = preparation.write_plan.?.generation();
                    try prepareRelationalRows(
                        prepared_row_allocator,
                        S.ownerField(self, "backend_runtime").*.io(),
                        self,
                        effective_req.writes,
                        preparationValidator(view.validator(), historical_restore),
                        view.tableSchema().*,
                        view.physicalLayout(),
                        preparation.write_plan.?.plan().*,
                        retainPreparedTextRoots(req.sync_level, preparation.write_plan.?.plan().has_text_consumers, splitShadowRequiresMaterializedDerivedBatch(self)),
                        preparation_timestamp_ns,
                        rows,
                        opts.durable_rows,
                        opts.restore_timestamps,
                        opts.restore_ttl_sources,
                        historical_restore or opts.preserve_logical_values,
                    );
                    // Authorize the exact old/postimage pair before exposing
                    // source fields to any producer. The policy lease pins the
                    // bundle; source/schema fences tie this short locked check
                    // to the rows prepared above. No inference runs under this
                    // lock, and admission repeats authorization after inference.
                    if (decoded_prepared == null and (requires_inline_generated or opts.preparation_capture != null)) if (opts.row_policy_principal) |principal| {
                        if (opts.ordered_apply_receipt != null) {
                            try lockOrderedApply(self, opts.ordered_worker);
                        } else {
                            try self.lockApplyForPortableRuntime();
                        }
                        defer S.ownerField(self, "core").*.unlockApply();
                        if (schema_namespace != S.ownerField(self, "core").*.schemaNamespaceGeneration()) return error.PreparedGenerationChanged;
                        if (request_schema_binding == null) try self.validatePreparedSchemaViewLocked(request_schema_view);
                        try self.validateTransformReadSnapshot(transform_snapshot);
                        try self.validateGeneratedWriteReadSnapshot(preparation.generated_snapshot);
                        try self.enforceRowPolicyMutationLocked(view, effective_req, rows, null, principal);
                    };
                    if (prepared_index_keys) |*keys| {
                        var largest_document: usize = 0;
                        var largest_tuple: usize = 0;
                        var largest_payload: usize = 0;
                        for (rows, effective_req.writes) |*maybe_row, write| {
                            const index_row = if (relational_index_snapshot.?.plan.schemaView().epoch == view.epoch)
                                try keys.appendPrepared(&maybe_row.*.?)
                            else
                                try keys.appendPreparedFromSchema(&maybe_row.*.?, view);
                            largest_document = @max(largest_document, internal_keys.encodedComponentLen(write.key));
                            for (keys.view.boundIndexes(), 0..) |_, index| {
                                const key = try keys.key(index_row, index);
                                largest_tuple = @max(largest_tuple, key.bytes.len);
                                largest_payload = @max(largest_payload, key.payload.len);
                            }
                        }
                        try index_writer.reserve(largest_document, largest_tuple);
                        try index_writer.reservePayload(largest_payload);
                    }
                    // Copy every borrowed catalog input into request-owned effects
                    // while holding only the catalog read lease. Schema/index
                    // publication may proceed after this short phase; the commit
                    // fence validates both generations before consuming the plan.
                    if ((request_schema_binding == null and !S.ownerField(self, "core").*.isSchemaViewCurrent(view)) or
                        S.ownerField(self, "core").*.index_manager.writePlanGeneration() != prepared_write_plan_generation.?)
                        return error.PreparedGenerationChanged;
                    {
                        const effects_alloc = preparation.effects_arena.allocator();
                        for (effective_req.writes, rows, effects) |write, *maybe_row, *effect| {
                            if (maybe_row.*) |*row| {
                                row.extracted.artifact_keys_owned_individually = false;
                                if (row.extracted.hasDocument()) {
                                    effect.store_key = try encodeStoreLookupKeyAlloc(self, effects_alloc, write.key);
                                    if (shouldWriteTimestamp(write.key)) {
                                        const write_timestamp_ns = try relational_row_codec.rowWriteTimestampNsTrusted(row.packed_row);
                                        const restored_version = if (opts.restore_timestamps) |versions| versions.get(write.key) else null;
                                        const restored_source = if (opts.restore_ttl_sources) |sources| sources.get(write.key) else null;
                                        effect.timestamp_key = try makeTimestampKey(effects_alloc, write.key);
                                        effect.timestamp_value = try @import("../ttl.zig").encodeTimestampAlloc(effects_alloc, ordered_relational_version orelse restored_version orelse write_timestamp_ns, restored_source orelse write_timestamp_ns);
                                    }
                                }
                                // Receipt validation ran against the pinned plan
                                // before preparation released its parsed scratch.
                                for (row.extracted.dense_embeddings) |*embedding| {
                                    if (embedding.artifact_key != null) continue;
                                    embedding.artifact_key = try appendEmbeddingArtifactWrite(
                                        effects_alloc,
                                        &effect.embedding_writes,
                                        write.key,
                                        write.key,
                                        embedding.index_name,
                                        "_embeddings",
                                        null,
                                        .authored,
                                        embedding.vector,
                                    );
                                }
                                for (row.extracted.sparse_embeddings) |*embedding| {
                                    if (embedding.artifact_key != null) continue;
                                    embedding.artifact_key = try appendSparseEmbeddingArtifactWrite(
                                        effects_alloc,
                                        &effect.embedding_writes,
                                        write.key,
                                        embedding.index_name,
                                        .authored,
                                        embedding.indices,
                                        embedding.values,
                                    );
                                }
                                for (row.extracted.graph_writes) |graph_write| {
                                    const generation = preparation.write_plan.?.plan().graphCoverageGeneration(graph_write.index_name) orelse return error.IndexNotFound;
                                    const graph_entry = S.ownerField(self, "core").*.index_manager.graphIndex(graph_write.index_name) orelse return error.IndexNotFound;
                                    try appendPreparedGraphEdgeArtifactWrite(effects_alloc, S.ownerField(self, "core").*.store, &effect.graph_writes, graph_write, generation, graph_entry.ttl_duration_ns, preparation_timestamp_ns);
                                }
                                for (row.extracted.mentioned_graph_indexes) |index_name| {
                                    const clear = try GraphArtifactClear.initAlloc(effects_alloc, write.key, index_name);
                                    effect.graph_clears.append(effects_alloc, clear) catch |err| {
                                        var owned_clear = clear;
                                        owned_clear.deinit(effects_alloc);
                                        return err;
                                    };
                                }
                            }
                        }
                        if (requires_inline_generated) {
                            const extracted_rows = try preparation_alloc.alloc(mapper.ExtractedWrite, rows.len);
                            defer preparation_alloc.free(extracted_rows);
                            for (rows, 0..) |maybe_row, index| extracted_rows[index] = maybe_row.?.extracted;
                            preparation.generated_plan = try planGeneratedEnrichmentsForRows(
                                preparation_alloc,
                                effective_req,
                                extracted_rows,
                                preparation.write_plan.?.plan(),
                            );
                        }
                    }
                    if (preparation.generated_plan != null) {
                        var extracted_rows = try preparation_alloc.alloc(mapper.ExtractedWrite, rows.len);
                        defer preparation_alloc.free(extracted_rows);
                        for (rows, 0..) |maybe_row, index| extracted_rows[index] = maybe_row.?.extracted;
                        // The source row version stays fixed across seed-only writes.
                        // Fence the retained inputs that off-lock asset preparation
                        // can read, including ordinary extraction after a repair.
                        if (decoded_prepared == null and preparation.generated_snapshot.entries.len == 0) capture: {
                            for (preparation.generated_plan.?.rows) |row| for (row.requests) |producer| {
                                if (producer.kind != .asset) continue;
                                preparation.generated_snapshot = try self.captureGeneratedWriteReadSnapshot(preparation_alloc, effective_req.writes);
                                break :capture;
                            };
                        }
                        preparation.generated = if (decoded_prepared) |packet| if (opts.transaction_resolution != null) try restorePreparedEnrichments(preparation_alloc, packet.value) else (restorePreparedEnrichmentsForRows(self, preparation_alloc, effective_req, extracted_rows, preparation.write_plan.?.plan(), packet.value) catch |err| return frozenInputError(opts.timeline_clock != null, err)) else try prepareGeneratedEnrichments(
                            self,
                            preparation_alloc,
                            effective_req,
                            extracted_rows,
                            generatedPrecomputeMode(req),
                            &opts,
                            &preparation.generated_plan.?,
                            generated_memo,
                        );
                    }
                    if (profile) |active_profile| {
                        recordProfileNs(profile, &active_profile.relational_prepare_ns, prepare_start_ns);
                        active_profile.relational_rows_prepared += @intCast(rows.len);
                        for (effective_req.writes, rows) |write, maybe_row| {
                            active_profile.relational_logical_bytes += @intCast(write.value.len);
                            active_profile.relational_encoded_bytes += @intCast(maybe_row.?.packed_row.len);
                        }
                    }
                }
            };
            // Documents use the normalized JSON image. Relational mutations
            // must supply the prepared physical row to the policy gate.
            if (opts.row_policy_principal != null and preparation.rows == null and
                (request_schema_view == null or request_schema_view.?.storageMode() != .document) and
                (effective_req.writes.len != 0 or effective_req.deletes.len != 0 or effective_req.graph_writes.len != 0 or effective_req.graph_deletes.len != 0))
                return error.RowPolicyMutationUnsupported;
            // Document-mode tables have no `PreparedRelationalWrite`/write-plan
            // row encoding to hoist, but generated-enrichment precompute (asset
            // extraction, chunking, embedding) for `.enrichments`/`.full_index`/
            // `.full_text` sync levels is exactly as safe to run before the lock:
            // it only needs this write's own submitted value, the enrichment
            // catalog, and a handful of read-only store lookups (existing
            // asset/chunk state used to skip unchanged work). The catalog-epoch
            // and per-document mutation revisions below make stale precompute retry
            // instead of silently committing.
            // Transaction resolution publishes keys that still carry their
            // prepared intents; those reads are only valid under the apply lock,
            // so resolution keeps the in-lock precompute path.
            if (opts.transaction_resolution == null and
                !(if (request_schema_view) |view| view.storageMode() == .relational else false))
            {
                const requires_inline_generated =
                    (effective_req.sync_level == .full_text or effective_req.sync_level == .enrichments or effective_req.sync_level == .full_index or effective_req.commit_requires == .direct_enrichments) or
                    opts.force_generated_artifact_names.len != 0 or
                    splitShadowRequiresMaterializedDerivedBatch(self);
                if (!timeline_merge and requires_inline_generated and effective_req.writes.len > 0) {
                    const precompute_generated_start_ns = monotonicTimeNs();
                    preparation.generated_snapshot = try self.captureGeneratedWriteReadSnapshot(preparation_alloc, effective_req.writes);
                    // Every catalog-derived input this loop needs (dense/sparse
                    // direct-field vectors, graph field-edge configs) is read
                    // from an owned, refcounted WritePlanSnapshot acquired here
                    // -- the same mechanism the relational-row hoist above uses
                    // via `preparation.write_plan` -- instead of touching
                    // `S.ownerField(self, "core").*.index_manager`'s live catalog arrays directly.
                    // The snapshot is cloned under `catalog_mutex.lockShared()`
                    // once per generation and stays valid after that lock is
                    // released, so a concurrent catalog publish can replace or
                    // free the live entries without this precompute observing
                    // freed memory. Pinned before prepareGeneratedEnrichments
                    // runs (which may take slightly longer than this read), so
                    // any catalog publication racing with this precompute is
                    // also caught as a generation change under the lock, never
                    // silently used.
                    if (preparation.write_plan == null) preparation.write_plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                    document_generated_write_plan_generation = preparation.write_plan.?.generation();
                    const extracted_rows = try preparation_alloc.alloc(mapper.ExtractedWrite, effective_req.writes.len);
                    var extracted_rows_initialized: usize = 0;
                    defer {
                        for (extracted_rows[0..extracted_rows_initialized]) |*item| item.deinit(preparation_alloc);
                        preparation_alloc.free(extracted_rows);
                    }
                    const doc_plan = preparation.write_plan.?.plan().*;
                    const doc_plan_needs_parse = doc_plan.graph_fields.len != 0 or doc_plan.dense_fields.len != 0 or doc_plan.sparse_fields.len != 0;
                    for (effective_req.writes, 0..) |write, i| {
                        if (isMetadataKey(write.key)) {
                            extracted_rows[i] = .{
                                .cleaned_value = null,
                                .graph_writes = &.{},
                                .mentioned_graph_indexes = &.{},
                                .dense_embeddings = &.{},
                                .sparse_embeddings = &.{},
                            };
                            extracted_rows_initialized += 1;
                            continue;
                        }
                        const root = if (prepared_document) |prepared| prepared.roots[i] else null;
                        extracted_rows[i] = if (root) |value| try mapper.extractWriteFromParsed(preparation_alloc, write.key, write.value, value) else try mapper.extractWrite(preparation_alloc, write.key, write.value);
                        extracted_rows_initialized += 1;
                        if (doc_plan_needs_parse) {
                            var parsed = if (root == null) try std.json.parseFromSlice(std.json.Value, preparation_alloc, write.value, .{}) else null;
                            defer if (parsed) |*value| value.deinit();
                            const value = root orelse parsed.?.value;
                            try augmentExtractedWriteWithGraphFieldEdgesFromSnapshotParsed(doc_plan, preparation_alloc, write.key, value, &extracted_rows[i]);
                            try doc_plan.appendIndexFieldEmbeddingsFromParsedToExtractedWrite(preparation_alloc, write.key, value, &extracted_rows[i]);
                        }
                    }
                    preparation.document_generated = if (decoded_prepared) |packet| if (opts.transaction_resolution != null) try restorePreparedEnrichments(preparation_alloc, packet.value) else (restorePreparedEnrichmentsForRows(self, preparation_alloc, effective_req, extracted_rows[0..extracted_rows_initialized], preparation.write_plan.?.plan(), packet.value) catch |err| return frozenInputError(opts.timeline_clock != null, err)) else try prepareGeneratedEnrichments(
                        self,
                        preparation_alloc,
                        effective_req,
                        extracted_rows[0..extracted_rows_initialized],
                        generatedPrecomputeMode(effective_req),
                        &opts,
                        null,
                        generated_memo,
                    );
                    if (profile) |active_profile| recordProfileNs(profile, &active_profile.precompute_generated_ns, precompute_generated_start_ns);
                }
            }

            for (effective_req.writes) |write| if ((@import("group_source_identity.zig").isAnchor(write.key) or @import("group_source_transfer.zig").isKey(write.key))) return error.InvalidBatchRequest;
            for (effective_req.deletes) |document| if ((@import("group_source_identity.zig").isAnchor(document) or @import("group_source_transfer.zig").isKey(document))) return error.InvalidBatchRequest;

            // hot-standby encoding is a pure function of the admitted request and can be
            // proportional to the entire batch. Prepare it before the serialized
            // apply section, then reuse the exact bytes for durable outboxes and
            // the stream append. This also avoids holding the hot-standby log mutex while
            // walking and encoding every document in a large request.
            var preencoded_replication_batch_payload: ?[]u8 = null;
            defer if (preencoded_replication_batch_payload) |payload| preparation_alloc.free(payload);
            const scoped_replication = opts.restore_staging != null or replication_contract.requiresDurableLifecycleReplication(effective_req);
            const local_graph_cleanup = req.graph_endpoint_cleanup and !req.graph_endpoint_cleanup_planned;
            // Cleanup identities depend on the current incoming directory. Encode
            // that bounded page under apply after selection, never the planner command.
            if (!opts.bypass_replication_write_gate and !local_graph_cleanup) if (S.ownerField(self, "local_execution").*.replication_async_batch_mirror) |mirror| {
                preencoded_replication_batch_payload = (if (req.artifact_catalog != null)
                    replication_effects_mod.encodeArtifactCatalogMutationRequestAlloc(preparation_alloc, req, opts.ordered_apply_receipt orelse return error.InvalidArtifactCatalogCommand)
                else if (opts.ordered_apply_receipt) |entry|
                    replication_effects_mod.encodeRaftBatchMutationRequestWithClientReceiptAlloc(preparation_alloc, opts.restore_replication_request orelse effective_req, entry, opts.client_receipt)
                else
                    replication_effects_mod.encodeBatchMutationRequestWithClientReceiptAlloc(preparation_alloc, opts.restore_replication_request orelse effective_req, opts.client_receipt)) catch |err| blk: {
                    if (err == error.OutOfMemory) return err;
                    // Non-resource encoding failures retain best-effort async
                    // behavior. Admission failures must never retry allocation
                    // uncharged after commit.
                    if (opts.client_receipt != null or scoped_replication or replicationMirrorSyncEnabled(mirror)) return err;
                    break :blk null;
                };
            };

            // Reserve the fixed-size apply workspace before admission to the
            // serialized section. These buffers are request-owned and contain no
            // mutable store state; allocating them while holding apply only extends
            // tail latency for every writer queued behind this batch.
            var workspace = MutationWorkspace{};
            defer workspace.deinit(preparation_alloc, S.ownerField(self, "alloc").*);
            try workspace.reserve(preparation_alloc, effective_req.writes.len);
            const artifact_only = &workspace.artifact_only;
            const extracted = workspace.extracted;
            const overwritten_flags = workspace.overwritten_flags;
            const derived_changed_flags = workspace.derived_changed_flags;
            const overwrite_probe_keys = workspace.overwrite_probe_keys;
            const overwrite_probe_values = workspace.overwrite_probe_values;
            const semantic_noop_store_keys = &workspace.semantic_noop_store_keys;
            const can_elide_primary_noops = decoded_prepared == null and (if (request_schema_view) |view|
                view.storageMode() == .document
            else
                true);
            if (can_elide_primary_noops) {
                try semantic_noop_store_keys.ensureTotalCapacity(
                    preparation_alloc,
                    std.math.cast(u32, effective_req.writes.len) orelse return error.InvalidBatchRequest,
                );
            }

            if (opts.preparation_context) |context| try context.check();
            if (opts.preparation_capture) |capture| {
                if (req.commit_requires != .direct_enrichments) return error.InvalidBatchRequest;
                if (preparation.write_plan == null) preparation.write_plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                if (preparation.generated == null and preparation.document_generated == null)
                    preparation.document_generated = try prepareGeneratedEnrichments(self, preparation_alloc, effective_req, &.{}, .direct, &opts, null, generated_memo);
                try capturePreparedEnrichments(self, capture, effective_req, preparation.write_plan.?.plan(), if (preparation.generated) |*generated| generated else &preparation.document_generated.?);
                errdefer if (capture.json) |json| {
                    capture.alloc.free(json);
                    capture.json = null;
                };
                try bindings.validate();
                try self.validateTransformReadSnapshot(transform_snapshot);
                try self.validateGeneratedWriteReadSnapshot(preparation.generated_snapshot);
                if (preparation.write_plan.?.generation() != S.ownerField(self, "core").*.index_manager.writePlanGeneration()) return error.PreparedGenerationChanged;
                return;
            }

            var snapshot_mutation = if (opts.checked_native_atomic) |checked| checked.snapshot_owner.take() else if (opts.snapshot_mutation) |lease| lease.retain() else S.ownerField(self, "core").*.snapshot_admission.acquireMutation();
            defer snapshot_mutation.release();
            std.debug.assert(snapshot_mutation.admission == S.ownerField(self, "core").*.snapshot_admission);
            if (builtin.is_test) {
                if (D.test_portable_runtime_batch_prelock_hook.*) |hook| {
                    hook.entered.store(true, .release);
                    while (!hook.release.load(.acquire)) @import("antfly_platform").time.yieldNow();
                }
            }

            // hot-standby replay may bypass the primary-role gate, but it must never bypass
            // portable runtime activation. Rechecking under apply also closes the
            // interval between the fast preflight above and lock acquisition.
            var prepared_artifacts = try self.prepareMergeArtifactEffects(preparation_alloc, req);
            defer prepared_artifacts.deinit();
            if (preparation.write_plan == null and (S.ownerField(self, "core").*.index_manager.hasGroupSources() or opts.group_source_command != null) and
                (effective_req.writes.len != 0 or effective_req.deletes.len != 0 or opts.group_source_command != null))
                preparation.write_plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
            var native_atomic_effects: execution_resources.NativeAtomicEffects = .{};
            const stall_batch = types.write_stall_trace.batch(req.writes);
            const previous_trace = types.write_stall_trace.enter(stall_batch);
            defer _ = types.write_stall_trace.enter(previous_trace);
            types.write_stall_trace.phase(stall_batch, "apply_lock");
            const apply_lock_wait_start_ns = monotonicTimeNs();
            if (opts.ordered_apply_receipt != null) {
                lockOrderedApply(self, opts.ordered_worker) catch |err| {
                    if (err == error.WriterLocked)
                        S.ownerField(self, "core").*.apply_mutex.traceDeferral("ordered_batch_apply", opts.ordered_apply_receipt.?.index);
                    return err;
                };
            } else {
                try self.lockApplyForPortableRuntime();
            }
            types.write_stall_trace.phase(stall_batch, "apply_acquired");
            if (profile) |active_profile| active_profile.apply_lock_wait_ns += monotonicTimeNs() - apply_lock_wait_start_ns;
            if (S.ownerField(self, "local_execution").*.source_vectors.load(.acquire)) |source| source.recordBatchLockWait(monotonicTimeNs() -| apply_lock_wait_start_ns);
            var filtered_cleanup_edges: ?[]types.GraphEdgeDelete = null;
            defer if (filtered_cleanup_edges) |items| preparation_alloc.free(items);
            var filtered_cleanup_jobs: ?[][]const u8 = null;
            defer if (filtered_cleanup_jobs) |items| preparation_alloc.free(items);
            var cleanup_replay_writes: ?[]types.BatchWrite = null;
            defer if (cleanup_replay_writes) |items| preparation_alloc.free(items);
            var filtered_cleanup_replay_writes: ?[]types.BatchWrite = null;
            defer if (filtered_cleanup_replay_writes) |items| preparation_alloc.free(items);
            var graph_cleanup_page: ?docstore_mod.DocStore.GraphEndpointCleanupPage = null;
            defer if (graph_cleanup_page) |*page| page.deinit();
            var cleanup_graph_deletes: ?[]types.GraphEdgeDelete = null;
            var initialized_cleanup_deletes: usize = 0;
            defer if (cleanup_graph_deletes) |items| {
                for (items[0..initialized_cleanup_deletes]) |*item| item.deinit(preparation_alloc);
                preparation_alloc.free(items);
            };
            var apply_mutex_held = true;
            const apply_lock_acquired_ns = monotonicTimeNs();
            // Successful source sealing and receipt replay both return before primary commit.
            defer if (apply_mutex_held) unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
            if (opts.transaction_resolution == null) {
                var publication = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer publication.abort();
                try @import("logical_replication_outbox.zig").requireOrdinaryRequest(preparation_alloc, &publication, effective_req);
            }
            // A durable epoch survives active-schema publication, not replacement
            // of the entire database namespace with reused version/transaction IDs.
            try bindings.validate();
            if (schema_namespace != S.ownerField(self, "core").*.schemaNamespaceGeneration()) return error.PreparedGenerationChanged;
            // A document batch has no AROW preparation to perform this fence on
            // its behalf. Check the pinned epoch again under exclusive admission.
            if (S.ownerField(self, "local_execution").*.initial_child_hidden.load(.acquire) and
                (effective_req.relational_topology == null or
                    (effective_req.relational_topology.?.action != .provision_initial_child and
                        effective_req.relational_topology.?.action != .release_initial_child and
                        effective_req.relational_topology.?.action != .cancel_initial_child)))
                return error.InitialChildNotPublished;
            // Durable intents already retain a historical schema identity.
            // Ordinary requests must still prove their speculative epoch current.
            if (request_schema_binding == null) try self.validatePreparedSchemaViewLocked(request_schema_view);
            try @import("prepared_graph_effects.zig").requireIndexes(preparation_alloc, S.ownerField(self, "core").*.index_manager, opts.prepared_graph_indexes);
            if (req.graph_preparation) |proof| try @import("prepared_graph_effects.zig").requireDefinitions(preparation_alloc, S.ownerField(self, "core").*.index_manager, proof);
            if (prepared_document != null and S.ownerField(self, "core").*.index_manager.writePlanGeneration() != document_generated_write_plan_generation.?) return error.PreparedGenerationChanged;
            if (!S.ownerField(self, "core").*.relational_indexes.isCurrent(relational_index_snapshot)) return error.PreparedGenerationChanged;
            if (live_replication_apply) {
                var integrity_read = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer integrity_read.abort();
                try self.validateLiveReplicationIntegrityEffects(preparation_alloc, &integrity_read, effective_req);
            }
            if (S.ownerField(self, "local_execution").*.restore_staging_required.load(.acquire) or S.ownerField(self, "local_execution").*.materialized_view_read_only.load(.acquire) or opts.restore_staging != null or effective_req.restore_staging_scope != null) {
                var restore_read = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer restore_read.abort();
                if (opts.restore_staging == null and (effective_req.writes.len != 0 or effective_req.deletes.len != 0 or effective_req.graph_writes.len != 0 or effective_req.graph_deletes.len != 0))
                    try @import("restore_staging.zig").requirePrimaryWritable(preparation_alloc, &restore_read);
                if (opts.restore_staging) |admission| {
                    if (admission.population != null) for (req.writes) |write| {
                        if (!S.ownerField(self, "core").*.index_manager.byte_range.contains(write.key)) return error.KeyOutOfRange;
                    };
                    try @import("restore_staging.zig").validateImport(preparation_alloc, &restore_read, admission, effective_req.writes.len, effective_req.deletes.len, req.writes);
                } else if (opts.transaction_resolution == null) {
                    if (opts.replication_applied_lsn_marker != null and effective_req.restore_staging_scope != null) {
                        try @import("restore_staging.zig").requireMutableScope(preparation_alloc, &restore_read, effective_req.restore_staging_scope);
                        try self.validateRestoreStagingReplicationEffects(preparation_alloc, &restore_read, effective_req);
                    } else try @import("restore_staging.zig").requireScope(preparation_alloc, &restore_read, null, false);
                }
            }

            // The optimistic lookup precedes preparation. A restore can
            // invalidate it before apply, so confirm absence in this owner.
            if (opts.client_receipt) |client| {
                const history = try @import("apply_receipts.zig").clientHistory(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, client);
                if (history != .absent) return error.CommitDecisionUnknown;
            }
            const Receipt = @import("../statement_range.zig").MetadataReceipt;
            var timeline_receipt: Receipt = .{};
            var ordered_writes: []const docstore_mod.KVPair = &.{};
            if (opts.timeline_clock != null and (opts.timeline_assignment != null or opts.ordered_apply_receipt == null or opts.transaction_resolution != null))
                return error.InvalidTimelinePosition;
            if (opts.timeline_assignment != null and (opts.ordered_apply_receipt == null or opts.transaction_resolution != null)) return error.InvalidTimelinePosition;
            var dag_seal_writes: []const docstore_mod.KVPair = &.{};
            if (opts.dag_source_preview) |preview| {
                // This pass only materializes a source packet. Its ordered
                // control does not publish the preview rows or resolve debt.
                const resolution = opts.transaction_resolution orelse return error.InvalidBatchRequest;
                if (resolution.status != .committed or resolution.timeline_decision != null or preview.result.* != null or
                    opts.ordered_apply_receipt != null or opts.replication_applied_lsn_marker != null or
                    opts.restore_staging != null or opts.seed_preparation != null or opts.seed_plan != null)
                    return error.InvalidBatchRequest;
                dag_seal_writes = (try dagSourceMarkers(self, &timeline_receipt, resolution.txn_id, resolution.commit_version, preview)) orelse {
                    preview.already_applied.* = true;
                    unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
                    return;
                };
            } else if (opts.ordered_apply_receipt) |identity| {
                // Use the original replicated input, never preparation_timestamp_ns
                // which can include a local fallback on legacy commands.
                const effect: Receipt.Effect = if (opts.timeline_assignment) |at|
                    .{ .explicit = at }
                else if (opts.transaction_resolution) |resolution|
                    // Probe duplicate disposition here. The transaction
                    // manager owns the actual receipt for a stamped decision.
                    if (resolution.timeline_decision != null) .metadata else .legacy_resolution
                else if (timeline_merge or timeline_group or timeline_review or timeline_activation)
                    .{ .control = opts.timeline_clock.?.lineage }
                else
                    .mutation(&incoming_req, opts.timeline_clock);
                ordered_writes = (try timeline_receipt.prepareAt(S.ownerField(self, "core").*.store, identity, effect, .{
                    .root = S.ownerField(self, "root_incarnation").*,
                    .namespace = S.ownerField(self, "core").*.identity_namespace,
                })) orelse {
                    if (opts.transaction_resolution) |resolution| {
                        if (resolution.timeline_decision) |stamp| try transactions_mod.verifyDecisionReplay(
                            S.ownerField(self, "core").*.store,
                            resolution.txn_id,
                            resolution.commit_version,
                            stamp,
                        );
                    }
                    unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
                    return;
                };
            } else {
                // Under apply admission, direct row producers cannot skip
                // the owner clock after installation of the durable baseline.
                var probe = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer probe.abort();
                const visibility = @import("../statement_range.zig");
                if (opts.seed_preparation != null or opts.seed_plan != null) {
                    // Seed planning returns the captured effects before
                    // publication. The later ordered entry assigns the clock.
                    // Never exempt a mutation or maintenance command here.
                    if (try visibility.hasInstalledTimeline(&probe)) {
                        if (opts.transaction_resolution != null or opts.replication_applied_lsn_marker != null or
                            opts.restore_staging != null) return error.InvalidTimelinePosition;
                        try Receipt.requireEnvelope(&incoming_req);
                    }
                } else try visibility.requireLegacyMutation(&probe);
            }

            // The apply mutex is held across this check and primary commit;
            // ordered producer closure takes the same mutex. Replay was already
            // recognized above and cannot execute stale row effects here.
            {
                var producer_read = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer producer_read.abort();
                // Scoped resolution already carries original native scope and
                // admission identity; it is not ordinary/legacy row inference.
                const policy = @import("../source_producer_policy.zig");
                const row_producer = try policy.rowProducer(req.source_producer, opts.source_producer);
                // Ordered split/merge copies materialize existing effects.
                // Their scope and receipts are validated below before the
                // primary write, independently of legacy producer fencing.
                const ordered_topology = opts.ordered_apply_receipt != null and
                    (req.split_replication != null or req.split_checkpoint != null or
                        req.merge_replication != null or req.merge_checkpoint != null);
                const producer = if (opts.transaction_resolution != null and opts.transaction_resolution.?.source_scope != null) scoped: {
                    if (row_producer != .unlabelled and row_producer != .scoped_source) return error.SourceTransactionIdentityConflict;
                    break :scoped policy.Producer.scoped_source;
                } else ordinary: {
                    if (row_producer == .scoped_source) return error.InvalidSourceAdmission;
                    // The isolated, stamped worker mutates only private units.
                    // Keep the physical owner check after legacy producer closure.
                    break :ordinary if ((ordered_topology or timeline_group or timeline_review or timeline_cleanup) and row_producer == .unlabelled) policy.Producer.ordinary else row_producer;
                };
                if (opts.transaction_resolution != null and opts.transaction_resolution.?.legacy_terminal != null) {
                    const resolution = opts.transaction_resolution.?;
                    const proof = resolution.legacy_terminal.?;
                    if (resolution.source_scope != null or !std.mem.eql(u8, &proof.transaction_id, &resolution.txn_id) or (producer != .unlabelled and producer != .legacy_cdc)) return error.SourceTransactionIdentityConflict;
                    const decision = try S.ownerField(self, "core").*.closedLegacyTerminalDecision(proof);
                    if (decision.status != resolution.status or decision.timestamp != resolution.commit_version) return error.SourceTransactionIdentityConflict;
                } else try @import("../source_producer_policy.zig").Store.requirePhysical(preparation_alloc, &producer_read, @import("online_source_contract.zig").namespaceBytes(S.ownerField(self, "core").*.identity_namespace), S.ownerField(self, "core").*.root_generation, producer);
            }

            var dag_merge_copy: ?@import("../artifact_input_capture.zig").DagMergeCopy = null;
            const vector_proof = @import("timeline_vector_proof.zig");
            var timeline_producers = vector_proof.Prepared{ .alloc = S.ownerField(self, "alloc").* };
            var timeline_graphs = @import("online_graph_artifacts.zig").Timeline{};
            var timeline_cursor: ?[]u8 = null;
            defer if (timeline_cursor) |value| S.ownerField(self, "alloc").*.free(value);
            var merge_page_value: ?[]u8 = null;
            defer if (merge_page_value) |value| S.ownerField(self, "alloc").*.free(value);
            var merge_source_catalog_value: ?[]u8 = null;
            defer if (merge_source_catalog_value) |value| S.ownerField(self, "alloc").*.free(value);
            // Checkpoints certify a copy; payloads must use a separately fenced
            // command so a stale checkpoint cannot smuggle destructive mutations.
            if (req.merge_checkpoint != null and (req.writes.len != 0 or req.deletes.len != 0 or
                effective_req.merge_artifacts.len != 0 or req.transforms.len != 0 or
                req.graph_writes.len != 0 or req.graph_deletes.len != 0))
                return error.InvalidBatchRequest;
            if (timeline_merge) {
                const core = S.ownerField(self, "core").*;
                // Ordered DAG enrollment enumerates all producer domains.
                // A point probe cannot prove that the set is complete.
                var read = try core.store.beginReadTxn();
                defer read.abort();
                var copy = (try @import("merge_contract.zig").TimelineCopy.load(S.ownerField(self, "alloc").*, &read)) orelse return error.MergeCopyFenced;
                defer copy.deinit(S.ownerField(self, "alloc").*);
                timeline_cursor = try copy.advancePageAlloc(S.ownerField(self, "alloc").*, core.byteRange(), core.identity_namespace, incoming_req);
                if (try copy.remoteDag(S.ownerField(self, "alloc").*, &read, core.identity_namespace)) |proof| {
                    if (opts.ordered_apply_receipt == null or opts.transaction_resolution != null) return error.InvalidMergePage;
                    dag_merge_copy = .{ .timeline = proof };
                }
                if (incoming_req.timeline_merge_vectors.len != 0) {
                    const namespace = @import("online_source_contract.zig").namespaceBytes(core.identity_namespace);
                    try timeline_producers.init(preparation.effects_arena.allocator(), core.index_manager, &read, namespace, copy, opts.ordered_apply_receipt.?.index);
                    timeline_graphs = try @import("online_graph_artifacts.zig").Timeline.capture(preparation.effects_arena.allocator(), &read, namespace);
                }
            } else if (req.merge_replication) |replication| if (req.merge_checkpoint == null) {
                const raw = try merge_state_mod.loadRawAlloc(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store);
                defer if (raw) |value| S.ownerField(self, "alloc").*.free(value);
                var state = if (raw) |value| try merge_state_mod.decodeAlloc(S.ownerField(self, "alloc").*, value) else null;
                defer if (state) |*value| value.deinit(S.ownerField(self, "alloc").*);
                if (!merge_state_mod.copyAllowed(state, replication)) {
                    if (!opts.bypass_replication_write_gate) return error.MergeCopyFenced;
                    // A delayed committed command must advance the receipt without
                    // touching documents, artifacts, indexes or visibility state.
                    if (opts.ordered_apply_receipt) |identity| {
                        var marker_buf: [ordered_apply_receipt_value_len]u8 = undefined;
                        try S.ownerField(self, "core").*.store.putBatch(&.{orderedApplyReceiptWrite(identity, &marker_buf)}, &.{});
                    }
                    if (opts.replication_applied_lsn_marker) |lsn| {
                        var marker_buf: [replication_applied_lsn_value_len]u8 = undefined;
                        try S.ownerField(self, "core").*.store.putBatch(&.{replicationAppliedSequenceWrite(lsn, &marker_buf)}, &.{});
                    }
                    S.ownerField(self, "core").*.unlockApply();
                    apply_mutex_held = false;
                    return;
                }
                const pages = @import("merge_page_contract.zig");
                const page_raw = try S.ownerField(self, "core").*.getStoreValue(S.ownerField(self, "alloc").*, pages.key);
                defer if (page_raw) |value| S.ownerField(self, "alloc").*.free(value);
                if (req.merge_page != null or page_raw != null) {
                    var progress = if (page_raw) |value| try pages.decode(S.ownerField(self, "alloc").*, value) else return error.MergePageSourceMissing;
                    defer progress.deinit();
                    if (progress.value.matches(replication)) {
                        if (req.merge_page == null) return error.MergePageRequired;
                        if (!replication.identity_namespace.eql(S.ownerField(self, "core").*.identity_namespace)) return error.DocIdentityNamespaceMismatch;
                        try pages.validateRange(S.ownerField(self, "alloc").*, state.?, req);
                        switch (try pages.plan(progress.value, req)) {
                            .replay => {
                                var marker_writes: [2]docstore_mod.KVPair = undefined;
                                var count: usize = 0;
                                var raft_buffer: [ordered_apply_receipt_value_len]u8 = undefined;
                                var standby_buffer: [replication_applied_lsn_value_len]u8 = undefined;
                                if (opts.ordered_apply_receipt) |identity| {
                                    marker_writes[count] = orderedApplyReceiptWrite(identity, &raft_buffer);
                                    count += 1;
                                }
                                if (opts.replication_applied_lsn_marker) |lsn| {
                                    marker_writes[count] = replicationAppliedSequenceWrite(lsn, &standby_buffer);
                                    count += 1;
                                }
                                if (count != 0) try S.ownerField(self, "core").*.store.putBatch(marker_writes[0..count], &.{});
                                S.ownerField(self, "core").*.unlockApply();
                                apply_mutex_held = false;
                                return;
                            },
                            .apply => |next| {
                                if (req.merge_page.?.tail) |tail| if (tail == .finish and tail.finish.adoption_end != null) {
                                    var read = try S.ownerField(self, "core").*.store.beginReadTxn();
                                    defer read.abort();
                                    try @import("merge_proof_adoption.zig").validateCompletion(&read, progress.value, tail.finish);
                                };
                                if (req.merge_page.?.chunk != null) {
                                    const expected = opts.merge_chunk_expected_progress orelse return error.InvalidMergePage;
                                    if (!std.mem.eql(u8, &expected, &@import("merge_page_chunks.zig").checksum(page_raw.?))) return error.MergePageSequenceGap;
                                }
                                if (req.merge_page.?.phase == .cleanup) try self.validateMergeCleanupPageLocked(state.?, req);
                                if (req.merge_page.?.phase == .cleanup_integrity) {
                                    const merged = state.?.merged_range orelse return error.InvalidMergeState;
                                    const base = state.?.receiver_base_range;
                                    const donor: types.ByteRange = if (!std.mem.eql(u8, merged.start, base.start)) .{ .start = merged.start, .end = base.start } else .{ .start = base.end, .end = merged.end };
                                    var cleanup_scan = try S.ownerField(self, "core").*.store.beginCurrentScanTxn();
                                    defer cleanup_scan.abort();
                                    var cleanup_arena = std.heap.ArenaAllocator.init(S.ownerField(self, "alloc").*);
                                    defer cleanup_arena.deinit();
                                    const expected = try @import("online_integrity_shadow.zig").cleanup(cleanup_arena.allocator(), &cleanup_scan, donor, req.merge_page.?.after);
                                    if (expected.effects.len != req.merge_page.?.integrity.len or expected.exhausted != req.merge_page.?.exhausted) return error.InvalidMergePage;
                                    for (expected.effects, req.merge_page.?.integrity) |left, right| if (!std.mem.eql(u8, left.key, right.key) or right.value != null) return error.InvalidMergePage;
                                }
                                if (next.source.dag_enrollment) |enrollment| {
                                    if (!enrollment.authority().eql(next.receiver_namespace)) {
                                        if (opts.ordered_apply_receipt == null or opts.transaction_resolution != null)
                                            return error.InvalidMergePage;
                                        dag_merge_copy = .{ .page = .{
                                            .source = next.source,
                                            .receiver = next.receiver_namespace,
                                            .transition_id = next.transition_id,
                                        } };
                                    }
                                }
                                merge_page_value = try pages.encode(S.ownerField(self, "alloc").*, next);
                            },
                        }
                    } else if (req.merge_page != null) return error.MergePageSourceMissing;
                }
            };

            // A fenced or already committed page has no artifact effects left to
            // validate. Retire its committed marker above even if local catalog
            // reconciliation has since advanced or removed the old projection.
            const transferred_artifacts = prepared_artifacts.effects;
            const artifact_source = if (req.merge_page) |page| @as(?@import("merge_page_contract.zig").Source, page.source) else if (req.merge_checkpoint) |checkpoint| checkpoint.page_source else null;
            if (artifact_source) |source| if (source.artifact_catalog) |binding| {
                var read = try S.ownerField(self, "core").*.store.beginReadTxn();
                defer read.abort();
                var namespace: [24]u8 = undefined;
                doc_identity.encodeNamespace(&namespace, S.ownerField(self, "core").*.identity_namespace);
                if (req.artifact_catalog) |install| {
                    if (!install.binding.compatible(binding) or !std.mem.eql(u8, &install.binding.digest, &(try @import("artifact_inventory.zig").local(&read)).digest)) return error.ArtifactCatalogDrift;
                } else try @import("artifact_inventory.zig").requireCompatibleReady(S.ownerField(self, "alloc").*, &read, namespace, binding);
                if (!try self.artifactMaterializationsReady(&read, try @import("artifact_inventory.zig").catalogs(&read))) return error.ArtifactCatalogDrift;
                if (prepared_artifacts.receiver_binding) |prepared_binding| {
                    const inventory = @import("artifact_inventory.zig");
                    const observed = try inventory.status(S.ownerField(self, "alloc").*, &read, namespace);
                    if (!observed.ready or !std.meta.eql(observed.ordered, @as(?inventory.Binding, prepared_binding))) return error.ArtifactCatalogDrift;
                }
                if (req.merge_page) |page| for (page.artifact_effects) |effect| {
                    if (@import("group_source_transfer.zig").isKey(effect.key)) {
                        try @import("merge_page_contract.zig").validateArtifactEffect(page.source, effect.key, effect.value);
                        continue;
                    }
                    if (@import("online_graph_artifacts.zig").isKey(effect.key)) {
                        if (prepared_artifacts.receiver_binding == null) return error.PreparedGenerationChanged;
                        continue;
                    }
                    try @import("online_vector_artifacts.zig").validate(effect.key, effect.value);
                    const identity = (try internal_keys.parseEmbeddingArtifactKeyAlloc(S.ownerField(self, "alloc").*, effect.key)) orelse return error.InvalidMergePage;
                    defer S.ownerField(self, "alloc").*.free(identity.doc_key);
                    defer S.ownerField(self, "alloc").*.free(identity.artifact_name);
                    const dense = S.ownerField(self, "core").*.index_manager.denseIndex(identity.artifact_name);
                    const sparse = S.ownerField(self, "core").*.index_manager.sparseIndex(identity.artifact_name);
                    if (dense) |entry| {
                        if (!entry.managed_direct_field) {
                            if (opts.ordered_apply_receipt == null or req.artifact_catalog != null) return error.InvalidMergePage;
                            try @import("guarded_vector_merge.zig").requireSnapshotOutput(
                                S.ownerField(self, "alloc").*,
                                &read,
                                namespace,
                                page,
                                identity.artifact_name,
                                effect.value,
                            );
                        }
                        if (effect.value) |value| {
                            const header = try enrichment_artifact_codec.decodeHeader(value);
                            if (header.kind != .dense_embedding or std.mem.readInt(u32, value[enrichment_artifact_codec.header_len..][0..4], .little) != entry.dims) return error.InvalidMergePage;
                        }
                    } else if (sparse) |entry| {
                        if (!entry.managed_direct_field) return error.InvalidMergePage;
                        if (effect.value) |value| if ((try enrichment_artifact_codec.decodeHeader(value)).kind != .sparse_embedding) return error.InvalidMergePage;
                    }
                    // Historical base values have no current projection but are
                    // still document-owned data. Preserve their bytes, with the
                    // same range, effect-language and Raft ordering proof; never
                    // synthesize an index from an unknown artifact name.
                };
            };

            if (req.split_replication) |replication| {
                if (replication.operation == .bootstrap_vectors) {
                    if (opts.ordered_apply_receipt == null or req.deletes.len != 0 or req.transforms.len != 0 or
                        req.split_checkpoint != null or req.relational_topology != null or req.transaction != null or
                        req.merge_replication != null or req.merge_artifacts.len != 0 or replication.sequence != 0 or
                        replication.previous_sequence != null or relationalColumns(self) != null)
                        return error.InvalidBatchRequest;
                    if (!replication.identity_namespace.eql(S.ownerField(self, "core").*.identity_namespace))
                        return error.DocIdentityNamespaceMismatch;
                    try types.SplitReplicationContext.embeddings.validate(preparation_alloc, effective_req.writes, replication.vectors);
                    for (effective_req.writes) |write| {
                        if (isMetadataKey(write.key) or !S.ownerField(self, "core").*.byteRange().contains(write.key))
                            return error.KeyOutOfRange;
                    }
                }
            }

            if (effective_req.merge_artifacts.len > 0 and !req.graph_endpoint_cleanup) {
                if (!req.merge_replication.?.identity_namespace.eql(S.ownerField(self, "core").*.identity_namespace))
                    return error.DocIdentityNamespaceMismatch;
                for (effective_req.merge_artifacts) |row| {
                    const owner = (try internal_keys.decodeDocumentComponentAlloc(S.ownerField(self, "alloc").*, row.key)) orelse
                        return error.InvalidBatchRequest;
                    defer S.ownerField(self, "alloc").*.free(owner);
                    if (!S.ownerField(self, "core").*.byteRange().contains(owner)) return error.KeyOutOfRange;
                }
            }

            if (opts.transaction_resolution) |resolution| {
                const intent_snapshot = try S.ownerField(self, "core").*.validateTransactionIntentSnapshot(
                    resolution.txn_id,
                    resolution.expected_intent_revision,
                );
                if (!intent_snapshot.has_intents) {
                    if (opts.dag_source_preview != null) return error.IntentSnapshotChanged;
                    // Validate the requested decision while still avoiding mapper
                    // and index preparation on an idempotent resolve retry. Intent
                    // resolution does not advance the prepare revision, so another
                    // resolver can legitimately remove the intents between the
                    // optimistic collection and this apply fence. The replicated
                    // receipt and coordinator acknowledgement must still commit in
                    // the same terminal batch before Raft advances this entry.
                    var raft_marker_value_buf: [ordered_apply_receipt_value_len]u8 = undefined;
                    const completion_writes: []const docstore_mod.KVPair = if (opts.ordered_apply_receipt) |identity|
                        if (resolution.legacy_outcome_write) |outcome| &.{ orderedApplyReceiptWrite(identity, &raft_marker_value_buf), outcome } else &.{orderedApplyReceiptWrite(identity, &raft_marker_value_buf)}
                    else
                        &.{};
                    const outcome = try S.ownerField(self, "core").*.resolveTransactionIntentsWithExtraBatchAndLegacy(
                        resolution.txn_id,
                        resolution.status,
                        resolution.commit_version,
                        .{
                            .external_decision_owner = resolution.external_decision_owner,
                            .replication_resolution = resolution.replication_resolution,
                            .dag_source_acceptances = resolution.dag_source_acceptances,
                            .publication_ordered_position = if (opts.ordered_apply_receipt) |cut| .{ .term = cut.term, .index = cut.index } else null,
                            .source_purpose = resolution.source_purpose,
                            .source_scope = resolution.source_scope,
                            .source_scope_cut = if (opts.ordered_apply_receipt) |entry| .{ .term = entry.term, .index = entry.index } else null,
                            .completion_owner = resolution.completion_owner,
                            .timeline_decision = resolution.timeline_decision,
                            .completion_writes = if (resolution.timeline_decision != null) &.{} else completion_writes,
                            .resolved_participant = resolution.resolved_participant,
                            .expected_intent_revision = resolution.expected_intent_revision,
                            .prepared_graph_effects_checked = resolution.prepared_graph_effects_checked,
                            .known_intent_keys = resolution.intent_keys,
                        },
                        resolution.legacy_terminal,
                    );
                    unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
                    if (!opts.bypass_replication_write_gate) try self.flushTransactionReplicationOutbox(resolution.txn_id);
                    try self.waitForResolvedTransactionSync(req.sync_level, outcome.replay_sequence);
                    return;
                }
            }

            // Every batch on a graph database can change source inputs or remove
            // contributor state. Fence preparation through primary/replay commit,
            // including ordinary graph writes and document/relational deletes.
            // Acquire without retaining a catalog lease.
            if (!opts.bypass_replication_write_gate and S.ownerField(self, "async_context").*.primary_replication_append_pending.load(.acquire)) return error.ReplicationPublisherUnavailable;
            var graph_publication = if (S.ownerField(self, "core").*.index_manager.hasGraphIndexes())
                S.ownerField(self, "core").*.index_manager.beginGraphPrimaryMutation()
            else
                null;
            defer if (graph_publication) |*lease| lease.release();

            // perf/lwa-write-overhead: a single probe/read `Txn` opened lazily
            // here and reused by every read-only prep check below (instead of
            // each check opening and aborting its own) -- see this function's
            // own `batchProbe` helper just below. Nothing in this prep phase
            // durably writes to `core.store` before the batch's own commit
            // runs much further down, and Lite's probe reads are a "current
            // tip, no snapshot clone" view that never holds a store-wide lock
            // past its own `beginProbeTxn()` call -- so every one of these
            // checks sees exactly the state it would have seen opening its
            // own probe at that same point, and holding this one open a
            // while longer costs nothing a later `beginWrite` would notice.
            var batch_probe: ?docstore_mod.DocStore.Txn = null;
            defer if (batch_probe) |*t| t.abort();
            const batchProbe = struct {
                fn get(probe: *?docstore_mod.DocStore.Txn, inner_self: anytype) !*docstore_mod.DocStore.Txn {
                    if (probe.* == null) probe.* = try S.ownerField(inner_self, "core").*.store.beginProbeTxn();
                    return &probe.*.?;
                }
            }.get;

            var coordinated_handoff = false;
            if (req.split_replication != null or req.split_checkpoint != null) {
                const topology_read = try batchProbe(&batch_probe, self);
                coordinated_handoff = try @import("relational/integrity/handoff.zig").admitSplitRequest(S.ownerField(self, "alloc").*, topology_read, req);
                if (hasCoordinatedConstraints(request_schema_view) and !coordinated_handoff) return error.CoordinatedConstraintTopologyUnsupported;
            }
            if (try req.validateMergeCutoverReceipt()) {
                const topology_read = try batchProbe(&batch_probe, self);
                if (try @import("relational/integrity/topology.zig").current(topology_read)) |fence| {
                    if (fence.transition_id == req.merge_checkpoint.?.transition_id)
                        return error.IntegrityTopologyBusy;
                }
            } else if (req.merge_replication != null or req.merge_checkpoint != null or req.merge_page != null) {
                const topology_read = try batchProbe(&batch_probe, self);
                // Source retention remains authoritative after its brief pin
                // fence is released. Receiving another merge would replace that
                // source's range state while its immutable cut/tail are in use.
                if (try @import("../retained_effects.zig").load(topology_read)) |retained| {
                    const namespace = @import("online_source_contract.zig").namespaceBytes(S.ownerField(self, "core").*.identity_namespace);
                    if (retained.active() and std.mem.eql(u8, &retained.namespace, &namespace)) return error.IntegrityTopologyBusy;
                }
                coordinated_handoff = try @import("online_integrity_shadow.zig").admit(S.ownerField(self, "alloc").*, topology_read, req, S.ownerField(self, "core").*.identity_namespace);
                if (!coordinated_handoff) coordinated_handoff = try @import("relational/integrity/handoff.zig").admitMergeRequest(S.ownerField(self, "alloc").*, topology_read, req);
                if (hasCoordinatedConstraints(request_schema_view) and !coordinated_handoff) return error.CoordinatedConstraintTopologyUnsupported;
            }
            // hot-standby carries already committed effects, including prepared decisions
            // drained after a topology fence. It must not rerun fresh-write
            // admission on the replica and strand an authoritative commit.
            if (!coordinated_handoff and opts.transaction_resolution == null and !live_replication_apply and !scoped_restore_replication_apply and (effective_req.writes.len != 0 or effective_req.deletes.len != 0 or
                effective_req.graph_writes.len != 0 or effective_req.graph_deletes.len != 0))
            {
                const topology_read = try batchProbe(&batch_probe, self);
                const topology = @import("relational/integrity/topology.zig");
                topology.requireWriteUnfenced(topology_read) catch |err| {
                    // A replicated topology fence is part of the ordered prefix.
                    // Its refusal must advance the same receipt on every voter.
                    // Local writer contention cannot establish that outcome.
                    if (err == error.IntegrityTopologyBusy and opts.timeline_clock != null and
                        opts.ordered_apply_receipt != null and !timeline_merge and
                        try topology.current(topology_read) != null) return error.TimelineTopologyBusy;
                    return err;
                };
            }

            // A pending coalescer flush may itself run a complete nested batch and
            // visibility wait. Enter foreground scheduling only for this batch's
            // own primary mutation so nested `.full_index` work cannot be hidden
            // behind an outer maintenance-deferral lease.
            if (S.ownerField(self, "core").*.index_manager.resource_manager) |manager|
                exit.foreground_write = manager.beginForegroundWrite();

            if (!try self.shouldApplySplitReplicationLocked(req)) {
                unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
                return;
            }

            // Validate the final post-transform rows at the storage boundary. API
            // preflight remains useful for early UX feedback, but every embedded,
            // replicated, recovery, and direct DB caller gets the same contract.
            try bindings.validate();
            if (schema_namespace != S.ownerField(self, "core").*.schemaNamespaceGeneration()) return error.PreparedGenerationChanged;
            // Coalescer draining above can release/reacquire apply. Even a
            // schemaless or unconstrained document write must not bypass a newly
            // published schema. Durable decisions retain their admitted epoch.
            if (request_schema_binding == null) try self.validatePreparedSchemaViewLocked(request_schema_view);
            try @import("prepared_graph_effects.zig").requireIndexes(preparation_alloc, S.ownerField(self, "core").*.index_manager, opts.prepared_graph_indexes);
            if (req.graph_preparation) |proof| try @import("prepared_graph_effects.zig").requireDefinitions(preparation_alloc, S.ownerField(self, "core").*.index_manager, proof);
            // An index-only publication need not change the schema generation.
            if (!S.ownerField(self, "core").*.relational_indexes.isCurrent(relational_index_snapshot)) return error.PreparedGenerationChanged;
            if (timeline_group and preparation.write_plan.?.generation() != S.ownerField(self, "core").*.index_manager.writePlanGeneration())
                return error.StorageOwnerAdmissionPending;
            if (preparation.write_plan) |pinned| if (pinned.plan().group_sources) |group_plan| {
                if (group_plan.entries.len > 0 and pinned.generation() != S.ownerField(self, "core").*.index_manager.writePlanGeneration()) return error.PreparedGenerationChanged;
            };
            if (opts.transaction_resolution == null) if (decoded_prepared) |packet| {
                if (preparation.write_plan == null) preparation.write_plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                validatePreparedEnrichments(self, preparation_alloc, packet.value, preparation.write_plan.?.plan()) catch |err|
                    return frozenInputError(opts.timeline_clock != null, err);
            };
            const use_preprepared_rows = blk: {
                const rows = preparation.rows orelse break :blk false;
                const pinned = request_schema_view orelse break :blk false;
                if ((request_schema_binding == null and !S.ownerField(self, "core").*.isSchemaViewCurrent(pinned)) or
                    rows.len != effective_req.writes.len) break :blk false;
                const expected_plan_generation = prepared_write_plan_generation orelse break :blk false;
                if (S.ownerField(self, "core").*.index_manager.writePlanGeneration() != expected_plan_generation) break :blk false;
                break :blk true;
            };
            // Never convert an optimistic generation race into allocation-heavy
            // work under the exclusive apply lock. batchInternal retries this
            // request from a freshly pinned immutable schema/catalog generation.
            if (preparation.rows != null and !use_preprepared_rows)
                return error.PreparedGenerationChanged;
            // Same fence for document-mode's pre-lock generated-enrichment
            // precompute: a catalog publication (new/changed enrichment, index)
            // between the pre-lock read and this lock acquisition invalidates it.
            const use_preprepared_document_generated = preparation.document_generated != null and
                document_generated_write_plan_generation != null and
                S.ownerField(self, "core").*.index_manager.writePlanGeneration() == document_generated_write_plan_generation.?;
            if (preparation.document_generated != null and !use_preprepared_document_generated)
                return error.PreparedGenerationChanged;
            // Transform expansion or an epoch/index-plan race invalidates the
            // speculative rows. Pin the currently published epoch once for the
            // serialized fallback; AROW v2 never encodes without its compiled
            // physical layout.
            var apply_schema_view: ?schema_registry_mod.SchemaView = if (!use_preprepared_rows and relationalColumns(self) != null)
                if (request_schema_binding != null)
                    if (request_schema_view) |view| view.clone() else null
                else
                    S.ownerField(self, "core").*.acquireSchemaView()
            else
                null;
            defer if (apply_schema_view) |*view| view.release();
            if (apply_schema_view) |view| if (view.tableSchema().external_base_source != null and
                (effective_req.writes.len != 0 or effective_req.deletes.len != 0 or effective_req.graph_writes.len != 0 or effective_req.graph_deletes.len != 0)) return error.ExternalLakeReadOnly;
            if (relationalColumns(self) == null) for (effective_req.writes) |write| if (write.json_null_fields.len != 0) return error.InvalidBatchRequest;
            if (!use_preprepared_rows and relationalColumns(self) != null and apply_schema_view == null)
                return error.InvalidSchemaUpdateRequest;
            const batch_timestamp_ns = if (use_preprepared_rows)
                preparation_timestamp_ns
            else if (effective_req.timestamp_ns != 0)
                effective_req.timestamp_ns
            else
                preparation_timestamp_ns;

            // Current local writes and tagged ordered commands allocate a
            // revision independently of their admitted wall-clock timestamp.
            // Untagged historical commands retain their original semantics.
            const document_revisions = effective_req.document_version_scheme != .legacy;
            if (reserved_document_versions.count() != 0 and (!document_revisions or relationalColumns(self) != null or opts.restore_timestamps != null or opts.restore_document_version_floor != 0)) return error.InvalidTxnRecord;
            // Hidden merge pages restore the signed donor versions. The live
            // receiver allocator advances only when the successor is installed.
            const document_version = if (!timeline_merge and reserved_document_versions.count() == 0 and document_revisions and relationalColumns(self) == null)
                try @import("../ttl.zig").nextDocumentVersionTxn(try batchProbe(&batch_probe, self), S.ownerField(self, "alloc").*, batch_timestamp_ns, effective_req.writes, effective_req.deletes)
            else
                null;

            if (opts.row_policy_principal) |principal| {
                const policy_schema_view = if (use_preprepared_rows or relationalColumns(self) == null)
                    request_schema_view orelse return error.RowPolicyCatalogChanged
                else
                    apply_schema_view orelse return error.RowPolicyCatalogChanged;
                try self.enforceRowPolicyMutationLocked(
                    policy_schema_view,
                    effective_req,
                    if (use_preprepared_rows) preparation.rows else null,
                    if (use_preprepared_rows) preparation.effects else null,
                    principal,
                );
            }

            // Prepared transaction intents fence the ordinary single-group fast
            // path too. The key-oriented intent index keeps this O(touched keys)
            // instead of scanning every outstanding transaction.
            if (opts.transaction_resolution == null) {
                try S.ownerField(self, "core").*.checkOrdinaryWriteConflictsWithProbe(effective_ops.writes, effective_ops.deletes, try batchProbe(&batch_probe, self));
                var graph_sources: std.ArrayList(types.BatchWrite) = .empty;
                defer graph_sources.deinit(S.ownerField(self, "alloc").*);
                for (effective_req.graph_writes) |edge| try graph_sources.append(S.ownerField(self, "alloc").*, .{ .key = edge.producingDocument(), .value = "" });
                for (effective_req.graph_deletes) |edge| try graph_sources.append(S.ownerField(self, "alloc").*, .{ .key = edge.producingDocument(), .value = "" });
                try S.ownerField(self, "core").*.checkOrdinaryWriteConflictsWithProbe(graph_sources.items, &.{}, try batchProbe(&batch_probe, self));
            }
            var pessimistic = try @import("pessimistic_access.zig").Guard.init(preparation_alloc, S.ownerField(self, "core").*, if (opts.transaction_resolution) |resolution| resolution.txn_id else null);
            defer pessimistic.deinit();
            const user_writes = for (effective_req.writes) |write| {
                if (!isMetadataKey(write.key)) break true;
            } else false;
            const user_changes = user_writes or for (effective_req.deletes) |key| {
                if (!isMetadataKey(key)) break true;
            } else false;
            if (user_changes) try pessimistic.table(.row_exclusive);
            for (effective_req.deletes) |key| try pessimistic.row(key, .update);
            try self.validateTransformReadSnapshot(transform_snapshot);
            // Catches a concurrent commit to one of this batch's own write keys
            // between the pre-lock precompute read and this lock acquisition --
            // the race the catalog-generation check above cannot see, since it
            // only tracks schema/enrichment catalog changes, not per-document
            // data changes. use_preprepared_document_generated already forced a
            // retry on a stale catalog; this call does the same for a stale key.
            try self.validateGeneratedWriteReadSnapshot(preparation.generated_snapshot);

            if (opts.checked_native_atomic) |checked| {
                if (checked.schema_namespace_generation != S.ownerField(self, "core").*.schemaNamespaceGeneration()) return error.PreparedGenerationChanged;
                native_atomic_effects = try checked.finalize_fn(checked.ptr);
            }

            if (effective_req.predicates.len > 0) {
                const predicates_start_ns = monotonicTimeNs();
                var predicates = std.ArrayListUnmanaged(transactions_mod.VersionPredicate).empty;
                defer predicates.deinit(S.ownerField(self, "alloc").*);
                for (effective_req.predicates) |predicate| {
                    try predicates.append(S.ownerField(self, "alloc").*, .{
                        .key = predicate.key,
                        .expected_version = predicate.expected_version,
                        .expected_content_digest = predicate.expected_content_digest,
                        .expected_mutation_revision = predicate.expected_mutation_revision,
                        .unique_absence = predicate.unique_absence,
                    });
                }
                try S.ownerField(self, "core").*.checkVersionPredicates(predicates.items, null);
                if (opts.model_replay_guard) |guard| {
                    const core = S.ownerField(self, "core").*;
                    try guard.check(S.ownerField(self, "alloc").*, core.store, core.index_manager.writePlanGeneration());
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.predicates_ns, predicates_start_ns);
            }

            // Bypassing routing checks for ordered or prevalidated batches
            // cannot bypass the local parent's durable split fence.
            if (opts.validate_range_ownership or S.ownerField(self, "core").*.shard_manager.splitWriteFenceActive()) {
                const validate_range_start_ns = monotonicTimeNs();
                if (opts.transaction_resolution != null or scoped_restore_replication_apply or live_replication_apply) {
                    // Participant preparation routes private claims/references by
                    // their logical address, never by their NUL-prefixed physical
                    // key. Repeat that same ownership check at resolution. Other
                    // prepared catalog/checkpoint records are owner-local state.
                    for (effective_req.writes) |write| try self.validateResolvedKeyOwnership(write.key);
                    for (effective_req.deletes) |key| try self.validateResolvedKeyOwnership(key);
                    var graph_request = effective_req;
                    graph_request.writes = &.{};
                    graph_request.deletes = &.{};
                    try S.ownerField(self, "core").*.validateBatchRangeOwnership(graph_request);
                } else try S.ownerField(self, "core").*.validateBatchRangeOwnership(effective_req);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.validate_range_ns, validate_range_start_ns);
            }

            const extract_writes_start_ns = monotonicTimeNs();
            var index_read: ?docstore_mod.DocStore.Txn = if (relational_index_snapshot != null) try S.ownerField(self, "core").*.store.beginReadTxn() else null;
            defer if (index_read) |*read| read.abort();
            if (relational_index_snapshot) |index_snapshot| for (index_snapshot.plan.boundIndexes(), index_ready) |index, *ready| {
                ready.* = (try relational_index_jobs.status(&index_read.?, index)).state == .ready;
            };
            var index_stage: ?relational_index_records.Staged = if (index_read) |*read| relational_index_records.Staged.init(preparation_alloc, read) else null;
            defer if (index_stage) |*stage| stage.deinit();
            var prior_membership = try RelationalPriorMembership.init(preparation_alloc, if (relational_index_snapshot) |index_snapshot| index_snapshot.plan else null);
            defer prior_membership.deinit();
            // Consume the coalesced logical request, not raw input ordering. API
            // deletes win over writes; transforms may subsequently recreate a row.
            // Its effective write/delete sets are disjoint.
            if (index_stage) |*stage| for (effective_req.deletes) |key| {
                if (isMetadataKey(key)) continue;
                const plan = relational_index_snapshot.?.plan;
                const members = try prior_membership.read(&.{ .core = S.ownerField(self, "core").* }, &index_read.?, plan, index_ready, key);
                if (members.len != 0) for (plan.boundIndexes(), members) |index, member| {
                    if (member) _ = try stage.deleteIndex(&index_writer, index.id(), key, .indexed);
                };
                try stage.deleteDocument(&index_writer, key);
            };
            var write_buffers = MutationWriteBuffers{
                .preparation_alloc = preparation_alloc,
                .alloc = S.ownerField(self, "alloc").*,
                .use_preprepared_rows = use_preprepared_rows,
            };
            defer write_buffers.deinit();
            if (local_decision_apply) {
                // `preparation.effects_arena` outlives this call through
                // the rest of the native commit below (see its own use for
                // other inline-publication effects, e.g. line ~701), so
                // the claim writes returned here stay valid without
                // tracking individual frees against `preparation_alloc`.
                const local_integrity_writes = try prepareLocalIntegrityDecision(
                    self,
                    preparation.effects_arena.allocator(),
                    req.relational_schema_version orelse req.schema_version,
                    req.relational_integrity_generation_set,
                    req.integrity_commands,
                    opts.relational_child_existence_check,
                );
                for (local_integrity_writes) |intent| {
                    if (intent.value) |value| {
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = intent.key, .value = value });
                    } else {
                        try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, intent.key);
                    }
                }
            }
            // Live rows alone cannot preserve the history of absent keys.
            // Max-merge the certified source floor with restored versions and
            // local admission, in the same transaction as the page receipt.
            var incoming_floor: u64 = @max(opts.restore_document_version_floor, if (effective_req.merge_page) |page| page.document_version_floor else 0);
            // An unversioned legacy apply must not introduce new allocator
            // state on only the upgraded replicas of a rolling deployment.
            // Copy senders carry an explicit protected floor; local/current
            // admissions already require the document revision protocol.
            if (!timeline_merge and (document_revisions or incoming_floor != 0)) if (opts.restore_timestamps) |timestamps| {
                var versions = timestamps.valueIterator();
                while (versions.next()) |version| incoming_floor = @max(incoming_floor, version.*);
            };
            var persisted_floor = document_version;
            if (incoming_floor != 0 and relationalColumns(self) == null) {
                const previous = if (document_version) |version| version else blk: {
                    const store = S.ownerField(self, "core").*.store;
                    const raw = store.get(S.ownerField(self, "alloc").*, @import("../ttl.zig").document_version_watermark_key) catch |err| switch (err) {
                        error.NotFound => break :blk @as(u64, 0),
                        else => return err,
                    };
                    defer S.ownerField(self, "alloc").*.free(raw);
                    if (raw.len != 8) return error.InvalidTimestamp;
                    break :blk std.mem.readInt(u64, raw[0..8], .little);
                };
                persisted_floor = @max(previous, incoming_floor);
            }
            if (persisted_floor) |version| {
                const bytes = try encodeTimestampValue(S.ownerField(self, "alloc").*, version);
                write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, bytes) catch |err| {
                    S.ownerField(self, "alloc").*.free(bytes);
                    return err;
                };
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = @import("../ttl.zig").document_version_watermark_key, .value = bytes });
            }
            if (S.ownerField(self, "local_execution").*.row_policy_table_name) |table_name| {
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = internal_keys.graph_owning_table_key, .value = table_name });
            }
            if (req.activate_range_tracking) {
                const ranges = @import("../range_protection.zig");
                try ranges.validateRequest(req);
                var probe = try S.ownerField(self, "core").*.store.beginReadTxn();
                defer probe.abort();
                if (!try ranges.isActive(&probe)) {
                    var manager = try S.ownerField(self, "core").*.initTxnManager();
                    defer manager.deinit();
                    if (try manager.hasRangeActivationTransactions()) return error.IntentConflict;
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = ranges.activation_key, .value = ranges.activation_value });
                }
            }
            // The producing document owns the physical relationship rows.
            // Touch its primary storage key so range observations and prepared
            // writers fence mutations to the same contribution.
            var touched_graph_sources = std.StringHashMapUnmanaged(void).empty;
            defer touched_graph_sources.deinit(S.ownerField(self, "alloc").*);
            inline for (.{ effective_req.graph_writes, effective_req.graph_deletes }) |edges| for (edges) |edge| {
                const document = edge.producingDocument();
                if (touched_graph_sources.contains(document)) continue;
                try touched_graph_sources.put(S.ownerField(self, "alloc").*, document, {});
                var primary_written = false;
                for (effective_ops.writes) |write| if (std.mem.eql(u8, write.key, document)) {
                    primary_written = true;
                    break;
                };
                for (effective_ops.deletes) |key| if (std.mem.eql(u8, key, document)) {
                    primary_written = true;
                    break;
                };
                if (primary_written) continue;
                const key = try encodeStoreLookupKeyAlloc(self, S.ownerField(self, "alloc").*, document);
                defer S.ownerField(self, "alloc").*.free(key);
                const existing = S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, key) catch |err| switch (err) {
                    error.NotFound => continue,
                    else => return err,
                };
                write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, existing) catch |err| {
                    S.ownerField(self, "alloc").*.free(existing);
                    return err;
                };
                const copied_key = try S.ownerField(self, "alloc").*.dupe(u8, key);
                write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, copied_key) catch |err| {
                    S.ownerField(self, "alloc").*.free(copied_key);
                    return err;
                };
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = copied_key, .value = existing });
            };
            const vector_field_names_start_ns = monotonicTimeNs();
            const vector_fields: *const mapper.TopLevelFieldSet = if (effective_req.writes.len != 0 and relationalColumns(self) == null)
                try S.ownerField(self, "core").*.index_manager.vectorStoreFieldsForApply()
            else
                &.empty;
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_vector_field_names_ns, vector_field_names_start_ns);

            if (req.graph_endpoint_cleanup and !req.graph_endpoint_cleanup_planned) {
                // Recheck under the apply fence: ownership may have changed since
                // the scheduler or foreground drain probed it.
                if (try self.maintenanceRequiresOrderedApply()) return error.InvalidBatchRequest;
                effective_req.graph_endpoint_cleanup_planned = true;
                graph_cleanup_page = try S.ownerField(self, "core").*.store.prepareGraphEndpointCleanupPage(S.ownerField(self, "alloc").*);
                if (graph_cleanup_page) |page| {
                    const graph_deletes = try graphEndpointCleanupDeletesAlloc(preparation_alloc, page);
                    cleanup_graph_deletes = graph_deletes;
                    initialized_cleanup_deletes = graph_deletes.len;
                    effective_req.graph_deletes = graph_deletes;
                    effective_req.graph_endpoint_cleanup_guards = page.guards;
                    effective_req.deletes = page.deletes;
                    cleanup_replay_writes = try graphCleanupReplayWritesAlloc(preparation_alloc, page);
                    effective_req.merge_artifacts = cleanup_replay_writes.?;
                }
                // The selected identities and job removals share the primary apply
                // fence. Both the durable hot-standby outbox and stream reuse these bytes.
                // Encoding failures abort before commit even for async mirroring:
                // falling back to a planner command could fork authoritative state.
                if (!opts.bypass_replication_write_gate and S.ownerField(self, "local_execution").*.replication_async_batch_mirror != null) {
                    try types.validateGraphEndpointCleanupCommand(effective_req);
                    preencoded_replication_batch_payload = try replication_effects_mod.encodeBatchMutationRequestAlloc(preparation_alloc, effective_req);
                }
            }

            if (effective_req.graph_endpoint_cleanup_planned) {
                const contract = @import("../graph_cleanup_contract.zig");
                var live_endpoints = std.StringHashMapUnmanaged(void).empty;
                defer live_endpoints.deinit(preparation_alloc);
                var live_owners = std.StringHashMapUnmanaged(contract.Guard).empty;
                defer live_owners.deinit(preparation_alloc);
                var live_jobs = std.StringHashMapUnmanaged(void).empty;
                defer live_jobs.deinit(preparation_alloc);
                defer {
                    var iterator = live_jobs.keyIterator();
                    while (iterator.next()) |job| preparation_alloc.free(job.*);
                }
                var read = try S.ownerField(self, "core").*.store.beginReadTxn();
                defer read.abort();
                for (effective_req.graph_endpoint_cleanup_guards) |guard| {
                    const job = try contract.guardKeyAlloc(preparation_alloc, guard);
                    defer preparation_alloc.free(job);
                    const value = read.get(job) catch |err| switch (err) {
                        error.NotFound => continue,
                        else => return err,
                    };
                    if (!try contract.guardMatches(guard, job, value)) continue;
                    if (guard.kind == .endpoint) try live_endpoints.put(preparation_alloc, guard.endpoint, {}) else try live_owners.put(preparation_alloc, guard.endpoint, guard);
                    const retained_job = try preparation_alloc.dupe(u8, job);
                    live_jobs.put(preparation_alloc, retained_job, {}) catch |err| {
                        preparation_alloc.free(retained_job);
                        return err;
                    };
                }
                var edges = std.ArrayListUnmanaged(types.GraphEdgeDelete).empty;
                defer edges.deinit(preparation_alloc);
                for (effective_req.graph_deletes) |edge| if (live_endpoints.contains(edge.target)) {
                    const artifact = try internal_keys.graphRelationshipArtifactKeyAlloc(preparation_alloc, if (edge.owner_document.len > 0) edge.owner_document else if (edge.owner.len > 0) edge.owner else edge.source, edge.index_name, edge.edge_type, edge.target, edge.source, edge.edge_id);
                    defer preparation_alloc.free(artifact);
                    if (!try docstore_mod.DocStore.graphRelationshipLocallyOwned(&read, preparation_alloc, artifact)) continue;
                    try edges.append(preparation_alloc, edge);
                };
                var jobs = std.ArrayListUnmanaged([]const u8).empty;
                defer jobs.deinit(preparation_alloc);
                for (effective_req.deletes) |key| {
                    if (live_jobs.contains(key)) {
                        try jobs.append(preparation_alloc, key);
                        continue;
                    }
                    if (!internal_keys.isGraphRetirementKey(key)) continue;
                    var owners = live_owners.iterator();
                    while (owners.next()) |owner| {
                        if (!try contract.ownedBy(preparation_alloc, key, owner.key_ptr.*)) continue;
                        const current = read.get(key) catch |err| switch (err) {
                            error.NotFound => break,
                            else => return err,
                        };
                        // A new deletion after planning must retain its suppression.
                        if (try contract.retirementGeneration(current) < owner.value_ptr.generation) try jobs.append(preparation_alloc, key);
                        break;
                    }
                }
                var replay = std.ArrayListUnmanaged(types.BatchWrite).empty;
                defer replay.deinit(preparation_alloc);
                for (effective_req.merge_artifacts) |row| {
                    if (live_jobs.contains(row.key)) {
                        try replay.append(preparation_alloc, row);
                        continue;
                    }
                    if (!contract.isReplayInput(row.key)) continue;
                    var owners = live_owners.keyIterator();
                    while (owners.next()) |owner| {
                        if (!try contract.ownedBy(preparation_alloc, row.key, owner.*)) continue;
                        const current = read.get(row.key) catch |err| switch (err) {
                            error.NotFound => break,
                            else => return err,
                        };
                        // Replay an exact durable beforeimage only. An input update
                        // publishes its own graph effects and cannot be overwritten
                        // by an older queued page.
                        if (std.mem.eql(u8, current, row.value)) try replay.append(preparation_alloc, row);
                        break;
                    }
                }
                const selected_edges = try preparation_alloc.dupe(types.GraphEdgeDelete, edges.items);
                filtered_cleanup_edges = selected_edges;
                const selected_jobs = try preparation_alloc.dupe([]const u8, jobs.items);
                filtered_cleanup_jobs = selected_jobs;
                effective_req.graph_deletes = selected_edges;
                effective_req.deletes = selected_jobs;
                filtered_cleanup_replay_writes = try preparation_alloc.dupe(types.BatchWrite, replay.items);
                effective_req.merge_artifacts = filtered_cleanup_replay_writes.?;
            }

            const group_plan: ?*const group_mutations.Plan = if (preparation.write_plan) |pinned|
                if (pinned.plan().group_sources) |*plan| if (plan.entries.len > 0) plan else null else null
            else
                null;
            const group_alloc = preparation.effects_arena.allocator();
            const group_changes: []?[]const group_mutations.Plan.Change = if (group_plan != null) try group_alloc.alloc(?[]const group_mutations.Plan.Change, effective_req.writes.len) else &.{};
            @memset(group_changes, null);
            const timeline_catalog = if (timeline_merge and incoming_req.timeline_merge_vectors.len != 0)
                try @import("merge_contract.zig").TimelineVectorCatalog.capture(group_alloc, S.ownerField(self, "core").*.index_manager, timeline_producers.catalog)
            else
                @import("merge_contract.zig").TimelineVectorCatalog{};
            var authored_row = AuthoredMergeRow{};
            if (timeline_merge and (use_preprepared_rows or effective_req.writes.len != incoming_req.writes.len)) return error.InvalidBatchRequest;
            for (effective_req.writes, 0..) |write, i| {
                if (isMetadataKey(write.key)) {
                    extracted[i] = .{
                        .cleaned_value = null,
                        .graph_writes = &.{},
                        .mentioned_graph_indexes = &.{},
                        .dense_embeddings = &.{},
                        .sparse_embeddings = &.{},
                    };
                    workspace.extracted_initialized += 1;
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                        .key = write.key,
                        .value = write.value,
                    });
                    continue;
                }
                const relational_prepare_start_ns = monotonicTimeNs();
                var prepared_relational: ?mapper.PreparedRelationalWrite = if (use_preprepared_rows) blk: {
                    const prepared = preparation.rows.?[i].?;
                    preparation.rows.?[i] = null;
                    break :blk prepared;
                } else if (apply_schema_view) |view|
                    if (write.json_null_fields.len != 0 or write.prepared_domain != null)
                        try mapper.PreparedRelationalWrite.initTyped(S.ownerField(self, "alloc").*, S.ownerField(self, "alloc").*, S.ownerField(self, "alloc").*, false, write.key, write.value, preparationValidator(view.validator(), historical_restore), view.tableSchema().*, view.physicalLayout(), write.json_null_fields, try @import("../../schema/domain_handoff.zig").preserveFor(view.validator(), write.prepared_domain, historical_restore or opts.preserve_logical_values))
                    else if (historical_restore or opts.preserve_logical_values)
                        try mapper.PreparedRelationalWrite.initPreserved(S.ownerField(self, "alloc").*, write.key, write.value, preparationValidator(view.validator(), historical_restore), view.tableSchema().*, view.physicalLayout())
                    else
                        try mapper.PreparedRelationalWrite.initFromIntent(
                            S.ownerField(self, "alloc").*,
                            write.key,
                            write.value,
                            view.validator(),
                            view.tableSchema().*,
                            view.physicalLayout(),
                            if (opts.durable_rows) |durable| durable.get(write.key) else null,
                        )
                else
                    null;
                defer if (prepared_relational) |*prepared| prepared.deinit(S.ownerField(self, "alloc").*);
                try pessimistic.write(S.ownerField(self, "core").*, write.key, if (prepared_relational) |prepared| prepared.packed_row else write.value);
                var fallback_consumer_plan = if (!use_preprepared_rows and prepared_relational != null) try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot() else null;
                defer if (fallback_consumer_plan) |*plan| plan.release();
                if (fallback_consumer_plan) |plan| try requireRelationalConsumerFields(&prepared_relational.?, apply_schema_view.?.tableSchema().*, plan.plan().*, false);
                if (!use_preprepared_rows) if (prepared_relational) |prepared| if (profile) |active_profile| {
                    recordProfileNs(profile, &active_profile.relational_prepare_ns, relational_prepare_start_ns);
                    active_profile.relational_rows_prepared += 1;
                    active_profile.relational_logical_bytes += @intCast(write.value.len);
                    active_profile.relational_encoded_bytes += @intCast(prepared.packed_row.len);
                };
                // Consume logical grouping while the parse is still owned. Worker
                // preparations carry only the bounded projection beyond this point.
                if (group_plan) |plan| if (prepared_relational) |*prepared| {
                    group_changes[i] = prepared.group_changes orelse try plan.prepareRow(group_alloc, write.key, prepared.parsedValue());
                };
                const mapper_extract_start_ns = monotonicTimeNs();
                const semantic_hash = if (prepared_relational) |*prepared| prepared.semantic_hash else null;
                extracted[i] = if (prepared_relational) |*prepared|
                    prepared.takeExtracted()
                else if (if (prepared_document) |prepared| prepared.roots[i] else null) |root|
                    try mapper.extractWriteFromParsed(S.ownerField(self, "alloc").*, write.key, write.value, root)
                else
                    try mapper.extractWrite(S.ownerField(self, "alloc").*, write.key, write.value);
                // Ownership has transferred even if a later graph/vector consumer
                // rejects this row. Include it in error cleanup immediately.
                workspace.extracted_initialized += 1;
                if (if (prepared_document) |prepared| prepared.roots[i] else null) |root| {
                    extracted[i].prepared_text_root = root;
                    extracted[i].prepared_text_source_bytes = mapper.estimateJsonValueRetainedBytes(root);
                    extracted[i].prepared_schema_version = request_schema_view.?.version();
                    extracted[i].prepared_write_plan_generation = document_generated_write_plan_generation.?;
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_mapper_ns, mapper_extract_start_ns);
                const graph_field_extract_start_ns = monotonicTimeNs();
                // The sealed image includes the exact graph postimage. A
                // fresh extraction could recreate a removed edge or replace
                // its weight, timestamp, source priority or generation.
                if (!timeline_merge and !use_preprepared_rows) {
                    if (prepared_relational) |*prepared|
                        try augmentExtractedWriteWithGraphFieldEdgesParsed(self, S.ownerField(self, "alloc").*, write.key, prepared.parsedValue(), &extracted[i])
                    else if (if (prepared_document) |prepared| prepared.roots[i] else null) |root|
                        try augmentExtractedWriteWithGraphFieldEdgesFromSnapshotParsed(preparation.write_plan.?.plan().*, S.ownerField(self, "alloc").*, write.key, root, &extracted[i])
                    else
                        try augmentExtractedWriteWithGraphFieldEdges(self, S.ownerField(self, "alloc").*, write.key, write.value, &extracted[i]);
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_graph_fields_ns, graph_field_extract_start_ns);
                const index_field_embeddings_start_ns = monotonicTimeNs();
                if (!use_preprepared_rows) {
                    if (prepared_relational) |*prepared|
                        try S.ownerField(self, "core").*.index_manager.appendIndexFieldEmbeddingsFromPreparedToExtractedWrite(S.ownerField(self, "alloc").*, write.key, prepared.parsedValue(), try prepared.typedView(apply_schema_view.?.tableSchema().*, apply_schema_view.?.physicalLayout()), &extracted[i])
                    else if (if (prepared_document) |prepared| prepared.roots[i] else null) |root|
                        try preparation.write_plan.?.plan().*.appendIndexFieldEmbeddingsFromParsedToExtractedWrite(S.ownerField(self, "alloc").*, write.key, root, &extracted[i])
                    else
                        try S.ownerField(self, "core").*.index_manager.appendIndexFieldEmbeddingsToExtractedWrite(S.ownerField(self, "alloc").*, write.key, write.value, &extracted[i]);
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_index_field_embeddings_ns, index_field_embeddings_start_ns);
                if (req.split_replication) |replication| {
                    for (replication.vectors) |row| try types.SplitReplicationContext.embeddings.attachAuthored(
                        S.ownerField(self, "alloc").*,
                        S.ownerField(self, "core").*.index_manager,
                        write.key,
                        &extracted[i],
                        row,
                    );
                }
                const first_timeline_vector = write_buffers.explicit_embedding_artifact_writes.items.len;
                if (timeline_merge) {
                    const source = incoming_req.timelineDocument(i);
                    if (!std.mem.eql(u8, source.key, write.key) or !std.mem.eql(u8, source.value, write.value))
                        return error.InvalidMergePage;
                    for (source.vectors) |sidecar| {
                        if (sidecar.isGraph()) {
                            const record = try timeline_graphs.importArtifact(group_alloc, sidecar.key, sidecar.value);
                            try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = record.key, .value = record.value.? });
                            continue;
                        }
                        if (vector_proof.Frame.tagged(sidecar.value)) {
                            const exact = try timeline_producers.add(group_alloc, source, sidecar);
                            try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = sidecar.key, .value = exact });
                            continue;
                        }
                        if (!try authored_row.attach(
                            group_alloc,
                            S.ownerField(self, "alloc").*,
                            S.ownerField(self, "core").*.index_manager,
                            timeline_catalog,
                            write.key,
                            &extracted[i],
                            sidecar,
                        )) {
                            // Historical bytes have no current consumer. The
                            // raw postimage participates in the same transaction,
                            // but must never acquire an authored acceptance.
                            try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = sidecar.key, .value = sidecar.value });
                            continue;
                        }
                    }
                }
                const embedding_artifacts_start_ns = monotonicTimeNs();
                if (use_preprepared_rows) {
                    const effects = &preparation.effects.?[i];
                    try write_buffers.explicit_embedding_artifact_writes.appendSlice(S.ownerField(self, "alloc").*, effects.embedding_writes.items);
                    write_buffers.prepared_embedding_artifact_count = write_buffers.explicit_embedding_artifact_writes.items.len;
                    effects.embedding_writes.clearRetainingCapacity();
                } else {
                    if (prepared_relational) |*prepared|
                        try S.ownerField(self, "core").*.index_manager.validateExternalVectorSpacesParsed(extracted[i].dense_embeddings, prepared.parsedValue())
                    else
                        try S.ownerField(self, "core").*.index_manager.validateExternalVectorSpaces(S.ownerField(self, "alloc").*, extracted[i].dense_embeddings, write.value);
                    try encodeAuthoredVectors(S.ownerField(self, "alloc").*, write.key, &extracted[i], &write_buffers.explicit_embedding_artifact_writes);
                }
                if (timeline_merge) {
                    try authored_row.match(write_buffers.explicit_embedding_artifact_writes.items[first_timeline_vector..]);
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_embedding_artifacts_ns, embedding_artifacts_start_ns);
                const graph_artifacts_start_ns = monotonicTimeNs();
                if (use_preprepared_rows) {
                    const effects = &preparation.effects.?[i];
                    try write_buffers.explicit_graph_artifact_writes.appendSlice(S.ownerField(self, "alloc").*, effects.graph_writes.items);
                    write_buffers.prepared_graph_artifact_count = write_buffers.explicit_graph_artifact_writes.items.len;
                    effects.graph_writes.clearRetainingCapacity();
                    try write_buffers.graph_artifact_clears.appendSlice(S.ownerField(self, "alloc").*, effects.graph_clears.items);
                    effects.graph_clears.clearRetainingCapacity();
                } else if (!timeline_merge) {
                    for (extracted[i].graph_writes) |graph_write| {
                        const generation = (S.ownerField(self, "core").*.index_manager.graphIndex(graph_write.index_name) orelse return error.IndexNotFound).config.coverage_generation;
                        const graph_entry = S.ownerField(self, "core").*.index_manager.graphIndex(graph_write.index_name) orelse return error.IndexNotFound;
                        try appendGraphEdgeArtifactWrite(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, &write_buffers.explicit_graph_artifact_writes, graph_write, generation, graph_entry.ttl_duration_ns, batch_timestamp_ns);
                    }
                    for (extracted[i].mentioned_graph_indexes) |index_name| {
                        const clear = try GraphArtifactClear.initAlloc(S.ownerField(self, "alloc").*, write.key, index_name);
                        write_buffers.graph_artifact_clears.append(S.ownerField(self, "alloc").*, clear) catch |err| {
                            var owned_clear = clear;
                            owned_clear.deinit(S.ownerField(self, "alloc").*);
                            return err;
                        };
                    }
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_graph_artifacts_ns, graph_artifacts_start_ns);
                if (extracted[i].hasDocument()) {
                    // Only the document-mode branch consumes JSON here. Relational
                    // persistence and timestamps use the prepared typed authority.
                    const cleaned = if (prepared_relational == null) extracted[i].cleaned_value.? else "";
                    if (prepared_relational == null) if (group_plan) |plan| {
                        const logical = (if (prepared_document) |prepared| prepared.roots[i] else null) orelse try std.json.parseFromSliceLeaky(std.json.Value, group_alloc, cleaned, .{});
                        group_changes[i] = try plan.prepareRow(group_alloc, write.key, logical);
                    };
                    const restored_source = if (opts.restore_ttl_sources) |sources| sources.get(write.key) else null;
                    const restored_version = if (opts.restore_timestamps) |timestamps| timestamps.get(write.key) else null;
                    const restored_row_timestamp = if (restored_source) |source| std.math.cast(u64, source) else null;
                    const resolved_write_timestamp_ns: ?i128 = if (!use_preprepared_rows and shouldWriteTimestamp(write.key))
                        if (prepared_relational) |*prepared|
                            if (restored_row_timestamp orelse restored_version) |version| @as(i128, version) else try resolveWriteTimestampFromValue(self, batch_timestamp_ns, prepared.parsedValue())
                        else if (restored_source) |source| source else if (opts.restore_ttl_sources != null and restored_version != null and restored_version.? == 0) 0 else try resolveWriteTimestampNs(self, restored_version orelse batch_timestamp_ns, write.value)
                    else
                        null;
                    if (!use_preprepared_rows) if (prepared_relational) |*prepared|
                        try prepared.finalizeMetadata(std.math.cast(u64, resolved_write_timestamp_ns orelse 0) orelse return error.InvalidArgument);
                    // Covering values carry the authoritative full-row timestamp
                    // and semantic hash. Prepare/stage fallback index effects only
                    // after those metadata fields have been finalized.
                    if (index_stage) |*stage| if (prepared_relational) |*prepared| {
                        const keys = &prepared_index_keys.?;
                        const row = if (use_preprepared_rows) i else if (apply_schema_view) |view|
                            if (relational_index_snapshot.?.plan.schemaView().epoch == view.epoch)
                                try keys.appendPrepared(prepared)
                            else
                                try keys.appendPreparedFromSchema(prepared, view)
                        else
                            return error.PreparedGenerationChanged;
                        const plan = relational_index_snapshot.?.plan;
                        // Effective writes/deletes are coalesced before this loop,
                        // so the pinned base is the exact prior row for each key.
                        const members = try prior_membership.read(&.{ .core = S.ownerField(self, "core").* }, &index_read.?, plan, index_ready, write.key);
                        try stage.upsertPreparedWithMembership(&index_writer, plan, keys, row, write.key, index_ready, members);
                    };
                    if (!use_preprepared_rows) {
                        if (prepared_relational) |*prepared|
                            try validateDocumentExtractionInlineSourcesSnapshotParsed(S.ownerField(self, "alloc").*, self, fallback_consumer_plan.?.plan().*, prepared.parsedValue(), extracted[i])
                        else if (if (prepared_document) |prepared| prepared.roots[i] else null) |root|
                            try validateDocumentExtractionInlineSourcesSnapshotParsed(S.ownerField(self, "alloc").*, self, preparation.write_plan.?.plan().*, root, extracted[i])
                        else
                            try validateDocumentExtractionInlineSources(self, cleaned);
                    }
                    const strip_store_value_start_ns = monotonicTimeNs();
                    const store_value = if (prepared_relational) |*prepared| blk: {
                        const packed_row = prepared.takePackedRow();
                        // A preprepared row stays alive through the ExtractedWrite's
                        // row region. Fallback rows use the DB allocator and retain
                        // the established individual ownership list.
                        if (!use_preprepared_rows) {
                            errdefer S.ownerField(self, "alloc").*.free(packed_row);
                            try write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, packed_row);
                        }
                        break :blk packed_row;
                    } else if (timeline_merge) write.value else try strippedStoredDocumentValueAlloc(
                        S.ownerField(self, "alloc").*,
                        cleaned,
                        vector_fields,
                        &write_buffers.owned_store_values,
                    );
                    if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_strip_store_value_ns, strip_store_value_start_ns);
                    const store_key = if (use_preprepared_rows) preparation.effects.?[i].store_key.? else try encodeStoreLookupKeyAlloc(self, S.ownerField(self, "alloc").*, write.key);
                    if (!use_preprepared_rows) try write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, store_key);
                    if (use_preprepared_rows) preparation.effects.?[i].store_key = null;
                    try write_buffers.overwrite_probe_entries.append(S.ownerField(self, "alloc").*, .{
                        .key = store_key,
                        .value = store_value,
                        .write_index = i,
                        .semantic_hash = semantic_hash,
                    });
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                        .key = store_key,
                        .value = store_value,
                    });
                    try write_buffers.identity_upsert_keys.append(S.ownerField(self, "alloc").*, write.key);
                    try write_buffers.identity_upsert_write_indexes.append(S.ownerField(self, "alloc").*, i);
                    if (shouldWriteTimestamp(write.key)) timestamp: {
                        // The transfer map uses zero with no source slot for a
                        // missing sidecar. An explicit epoch source has a slot,
                        // so absence never becomes a receiver-policy timestamp.
                        if (!use_preprepared_rows and prepared_relational == null and restored_version != null and restored_version.? == 0 and restored_source == null and opts.restore_ttl_sources != null) {
                            const missing_key = try makeTimestampKey(S.ownerField(self, "alloc").*, write.key);
                            write_buffers.timestamp_delete_keys.append(S.ownerField(self, "alloc").*, missing_key) catch |err| {
                                S.ownerField(self, "alloc").*.free(missing_key);
                                return err;
                            };
                            try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, missing_key);
                            break :timestamp;
                        }
                        const timestamp_start_ns = monotonicTimeNs();
                        const timestamp_key = if (use_preprepared_rows) preparation.effects.?[i].timestamp_key.? else try makeTimestampKey(S.ownerField(self, "alloc").*, write.key);
                        errdefer if (!use_preprepared_rows) S.ownerField(self, "alloc").*.free(timestamp_key);
                        const timestamp_value = if (use_preprepared_rows) preparation.effects.?[i].timestamp_value.? else blk: {
                            break :blk if (prepared_relational != null)
                                try @import("../ttl.zig").encodeTimestampAlloc(S.ownerField(self, "alloc").*, ordered_relational_version orelse restored_version orelse @intCast(resolved_write_timestamp_ns.?), restored_source orelse resolved_write_timestamp_ns.?)
                            else if (!document_revisions and restored_version == null)
                                try encodeTimestampValue(S.ownerField(self, "alloc").*, std.math.cast(u64, resolved_write_timestamp_ns.?) orelse return error.InvalidArgument)
                            else
                                try encodeDocumentTimestampValue(S.ownerField(self, "alloc").*, if (reserved_document_versions.count() != 0) reserved_document_versions.get(write.key) orelse return error.InvalidTxnRecord else if (effective_req.document_version_scheme == .revision_v1) document_version orelse batch_timestamp_ns else batch_timestamp_ns, resolved_write_timestamp_ns.?, restored_version);
                        };
                        errdefer if (!use_preprepared_rows) S.ownerField(self, "alloc").*.free(timestamp_value);
                        try write_buffers.timestamp_writes.append(S.ownerField(self, "alloc").*, .{
                            .key = timestamp_key,
                            .value = timestamp_value,
                        });
                        if (use_preprepared_rows) {
                            preparation.effects.?[i].timestamp_key = null;
                            preparation.effects.?[i].timestamp_value = null;
                        }
                        if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_timestamp_ns, timestamp_start_ns);
                    }
                } else if (opts.transaction_resolution != null and relationalColumns(self) == null) {
                    // The mapper has materialized only artifacts. Replaying the
                    // literal intent would overwrite the existing primary row
                    // and invalidate the graph image sealed at prepare.
                    try artifact_only.append(preparation_alloc, write.key);
                }
            }
            if (profile) |active_profile| {
                active_profile.identity_upsert_keys += @intCast(write_buffers.identity_upsert_keys.items.len);
                active_profile.identity_delete_keys += @intCast(effective_req.deletes.len);
            }
            const identity_capacity_start_ns = monotonicTimeNs();
            if (!S.ownerField(self, "bulk_identity").*.enabled or effective_req.deletes.len != 0) {
                try failIfIdentityOrdinalExhaustedForNewUpsertsTxn(self, try batchProbe(&batch_probe, self), write_buffers.identity_upsert_keys.items);
            }
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.identity_capacity_check_ns, identity_capacity_start_ns);

            var assume_all_new_identity_upserts = false;
            if (S.ownerField(self, "bulk_identity").*.enabled and effective_req.deletes.len == 0 and write_buffers.identity_upsert_keys.items.len > 0) {
                assume_all_new_identity_upserts = try self.rememberBulkIngestAllNewIdentityUpserts(write_buffers.identity_upsert_keys.items);
                if (!assume_all_new_identity_upserts) self.clearBulkIngestIdentityAllNewLocked();
            }

            var changed_graph_artifact_keys = std.ArrayListUnmanaged([]u8).empty;
            defer {
                for (changed_graph_artifact_keys.items) |key| S.ownerField(self, "alloc").*.free(key);
                changed_graph_artifact_keys.deinit(S.ownerField(self, "alloc").*);
            }
            var changed_graph_artifact_key_set = std.StringHashMapUnmanaged(void).empty;
            defer changed_graph_artifact_key_set.deinit(S.ownerField(self, "alloc").*);

            if (!assume_all_new_identity_upserts and write_buffers.overwrite_probe_entries.items.len > 0) {
                const overwrite_probe_start_ns = monotonicTimeNs();
                const unchanged_derived_targets_serviceable = try self.unchangedDerivedReplayTargetsServiceable(S.ownerField(self, "alloc").*);
                std.sort.pdq(OverwriteProbeEntry, write_buffers.overwrite_probe_entries.items, {}, overwriteProbeLessThan);
                const probe_keys = overwrite_probe_keys[0..write_buffers.overwrite_probe_entries.items.len];
                const probe_values = overwrite_probe_values[0..write_buffers.overwrite_probe_entries.items.len];
                for (write_buffers.overwrite_probe_entries.items, 0..) |entry, i| {
                    probe_keys[i] = entry.key;
                }
                const overwrite_probe_admission: backend_types.Namespace.BlockCacheAdmission = if (opts.store_batch_options.mode == .bulk_ingest or self.bulkSessionActive()) .transient else .retain;
                var overwrite_probe_txn = try S.ownerField(self, "core").*.store.beginProbeTxnWithBlockCacheAdmission(overwrite_probe_admission);
                defer overwrite_probe_txn.abort();
                try overwrite_probe_txn.getManySorted(probe_keys, probe_values);
                for (write_buffers.overwrite_probe_entries.items, 0..) |entry, i| {
                    const existing = probe_values[i] orelse continue;
                    overwritten_flags[entry.write_index] = true;
                    const extracted_write = extracted[entry.write_index];
                    const values_equal = if (entry.semantic_hash) |expected_hash| blk: {
                        const stored_hash = try relational_store.rowSemanticHash(existing);
                        break :blk std.mem.eql(u8, &expected_hash, &stored_hash);
                    } else storedDocumentValuesEqual(S.ownerField(self, "alloc").*, existing, entry.value);
                    if (!values_equal and extracted_write.mentioned_graph_indexes.len != 0) {
                        try appendPreviousGraphFieldKeys(
                            S.ownerField(self, "alloc").*,
                            S.ownerField(self, "core").*.index_manager,
                            effective_req.writes[entry.write_index].key,
                            entry.key,
                            existing,
                            extracted_write.mentioned_graph_indexes,
                            &changed_graph_artifact_keys,
                            &changed_graph_artifact_key_set,
                        );
                    }
                    if (unchanged_derived_targets_serviceable and
                        values_equal and
                        extracted_write.dense_embeddings.len == 0 and
                        extracted_write.sparse_embeddings.len == 0 and
                        extracted_write.deleted_embedding_indexes.len == 0 and
                        extracted_write.graph_writes.len == 0 and
                        extracted_write.mentioned_graph_indexes.len == 0 and
                        // Seeds change outputs outside the logical row: an
                        // externally maintained asset's consumers replay.
                        extracted_write.artifact_seeds_json == null)
                    {
                        derived_changed_flags[entry.write_index] = false;
                    }
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.overwrite_probe_ns, overwrite_probe_start_ns);
            }

            // Only ordinary replacements can retain local external outputs.
            // Copies and restores carry their own evidence. Keep the physical
            // row in the transaction even on a semantic no-op when its new
            // timestamp must be observed by a retained receipt.
            const external_names: []const []const u8 = retained: {
                if (S.ownerField(self, "root_incarnation").* == 0 or
                    opts.restore_staging != null or effective_req.restore_staging_scope != null or
                    effective_req.merge_replication != null or effective_req.split_replication != null or
                    effective_req.merge_page != null or effective_req.merge_artifacts.len != 0 or
                    (write_buffers.explicit_embedding_artifact_writes.items.len == 0 and
                        std.mem.indexOfScalar(bool, overwritten_flags, true) == null)) break :retained &.{};
                const names = try S.ownerField(self, "core").*.index_manager.externalVectorNames(commit_alloc);
                if (names.len == 0 or try @import("artifact_publication.zig").authority(try batchProbe(&batch_probe, self)) == null)
                    break :retained &.{};
                break :retained names;
            };
            const retain_external = external_names.len != 0;

            // A document-mode semantic no-op may avoid rewriting the primary value
            // while retaining its timestamp sidecar. AROW carries the authoritative
            // TTL timestamp in its checksummed header, so relational rows must still
            // publish the newly prepared physical row even when derived content is
            // unchanged. The derived journal remains safely elided in both modes.
            for (write_buffers.overwrite_probe_entries.items) |entry| {
                // Prepared retention credits bind the new physical afterimage.
                // Keeping a semantically equal but arbitrarily larger old JSON
                // value while updating TTL would violate that durable bound.
                if (opts.transaction_resolution != null) continue;
                // Capacity is reserved only when elision applies (no packet).
                if (!can_elide_primary_noops or retain_external) continue;
                if (derived_changed_flags[entry.write_index]) continue;
                if (internal_keys.isRelationalRowKey(entry.key)) continue;
                semantic_noop_store_keys.putAssumeCapacity(entry.key, {});
            }
            if (semantic_noop_store_keys.count() != 0) {
                var retained: usize = 0;
                for (write_buffers.store_writes.items) |write| {
                    if (semantic_noop_store_keys.contains(write.key)) continue;
                    write_buffers.store_writes.items[retained] = write;
                    retained += 1;
                }
                write_buffers.store_writes.shrinkRetainingCapacity(retained);
            }

            for (effective_req.graph_writes) |graph_write| {
                const generation = (S.ownerField(self, "core").*.index_manager.graphIndex(graph_write.index_name) orelse return error.IndexNotFound).config.coverage_generation;
                const graph_entry = S.ownerField(self, "core").*.index_manager.graphIndex(graph_write.index_name) orelse return error.IndexNotFound;
                try appendGraphEdgeArtifactWrite(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, &write_buffers.explicit_graph_artifact_writes, graph_write, generation, graph_entry.ttl_duration_ns, batch_timestamp_ns);
            }

            const cleanup_contract = @import("../graph_cleanup_contract.zig");
            // derived_changed_flags defaults to true for every write (it is
            // only cleared for proven semantic no-ops), so "some write's
            // content changed" is true for almost every ordinary commit.
            // Advancing the lifecycle generation only matters for fencing
            // stale graph retirement stamps against fresh graph artifacts;
            // without any graph index there is nothing to fence, so a store
            // with no graph indexes configured no longer pays a
            // document_index write for this on every primary-only update.
            var graph_lifecycle_generation: u64 = if (S.ownerField(self, "core").*.index_manager.hasGraphIndexes() and
                (effective_req.graph_endpoint_cleanup or effective_req.graph_deletes.len != 0 or effective_req.deletes.len != 0 or
                    (std.mem.indexOfScalar(bool, derived_changed_flags, true) != null)))
                try appendGraphLifecycleGeneration(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, if (opts.ordered_apply_receipt) |entry| entry.index else 0, &write_buffers.store_writes, &write_buffers.owned_store_values)
            else
                0;

            if (opts.restore_staging) |admission| if (admission.projection_page) {
                for (opts.restore_artifacts) |write| if (isMergeArtifactKey(write.key)) {
                    try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, write.key);
                };
            };
            var explicit_graph_write_key_set = std.StringHashMapUnmanaged(void).empty;
            defer explicit_graph_write_key_set.deinit(S.ownerField(self, "alloc").*);
            try explicit_graph_write_key_set.ensureTotalCapacity(
                S.ownerField(self, "alloc").*,
                std.math.cast(u32, write_buffers.explicit_graph_artifact_writes.items.len) orelse return error.OutOfMemory,
            );
            for (write_buffers.explicit_graph_artifact_writes.items) |write|
                explicit_graph_write_key_set.putAssumeCapacity(write.key, {});
            var graph_delete_key_set = std.StringHashMapUnmanaged(void).empty;
            defer graph_delete_key_set.deinit(S.ownerField(self, "alloc").*);
            try graph_delete_key_set.ensureTotalCapacity(
                S.ownerField(self, "alloc").*,
                std.math.cast(u32, write_buffers.owned_delete_keys.items.len) orelse return error.OutOfMemory,
            );
            for (write_buffers.owned_delete_keys.items) |key| graph_delete_key_set.putAssumeCapacity(key, {});
            for (write_buffers.graph_artifact_clears.items) |clear| {
                const existing = try collectGraphArtifactsForDocIndex(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, clear.doc_key, clear.index_name);
                defer docstore_mod.DocStore.freeResults(S.ownerField(self, "alloc").*, existing);
                for (existing) |entry| {
                    // Field replacement owns the direct contributor only.
                    // An unchanged asset assertion must retain its primary edge.
                    const graph_entry = S.ownerField(self, "core").*.index_manager.graphIndex(clear.index_name) orelse return error.IndexNotFound;
                    if (graph_entry.artifact_sources.len > 0) {
                        const state = try internal_keys.graphDirectStateKeyAlloc(S.ownerField(self, "alloc").*, clear.doc_key, clear.index_name);
                        defer S.ownerField(self, "alloc").*.free(state);
                        const contender = try internal_keys.graphGlobalEdgeContenderKeyAlloc(S.ownerField(self, "alloc").*, clear.index_name, graph_entry.config.coverage_generation, entry.key, @intCast(graph_mod.direct_source_priority), state);
                        defer S.ownerField(self, "alloc").*.free(contender);
                        const direct = S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, contender) catch |err| switch (err) {
                            error.NotFound => null,
                            else => return err,
                        };
                        defer if (direct) |raw| S.ownerField(self, "alloc").*.free(raw);
                        if (direct == null) continue;
                    }
                    if (explicit_graph_write_key_set.contains(entry.key)) continue;
                    if (graph_delete_key_set.contains(entry.key)) continue;
                    const owned_key = try S.ownerField(self, "alloc").*.dupe(u8, entry.key);
                    try write_buffers.owned_delete_keys.append(S.ownerField(self, "alloc").*, owned_key);
                    try graph_delete_key_set.put(S.ownerField(self, "alloc").*, owned_key, {});
                    try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, owned_key);
                    try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, entry.key);
                }
            }

            {
                // A document written only by seed-only transforms keeps its
                // stored row and version (#1791): its primary value is the
                // stored one, and neither it nor the timestamp is rewritten.
                const computed_seed_only = if (decoded_prepared == null) try @import("artifact_seeds.zig").seedOnlyDocumentsAlloc(preparation_alloc, req) else &.{};
                defer if (decoded_prepared == null) preparation_alloc.free(computed_seed_only);
                const seed_only = if (decoded_prepared) |packet| packet.value.seed_only_documents else computed_seed_only;
                if (seed_only.len == 0) {
                    try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, write_buffers.timestamp_writes.items);
                } else {
                    var skipped = std.StringHashMapUnmanaged(void).empty;
                    defer {
                        var keys = skipped.keyIterator();
                        while (keys.next()) |key| preparation_alloc.free(key.*);
                        skipped.deinit(preparation_alloc);
                    }
                    // A prepared seed-only transform also has a resolved
                    // document intent. Retire its lock and commit its effects
                    // without applying the literal row again in the manager.
                    if (opts.transaction_resolution != null and relationalColumns(self) == null)
                        try artifact_only.appendSlice(preparation_alloc, seed_only);
                    for (seed_only) |document| {
                        const store_key = try encodeStoreLookupKeyAlloc(self, preparation_alloc, document);
                        skipped.put(preparation_alloc, store_key, {}) catch |err| {
                            preparation_alloc.free(store_key);
                            return err;
                        };
                        const timestamp_key = try makeTimestampKey(preparation_alloc, document);
                        skipped.put(preparation_alloc, timestamp_key, {}) catch |err| {
                            preparation_alloc.free(timestamp_key);
                            return err;
                        };
                    }
                    var retained: usize = 0;
                    for (write_buffers.store_writes.items) |write| {
                        if (skipped.contains(write.key)) continue;
                        write_buffers.store_writes.items[retained] = write;
                        retained += 1;
                    }
                    write_buffers.store_writes.shrinkRetainingCapacity(retained);
                    for (write_buffers.timestamp_writes.items) |write| {
                        if (!skipped.contains(write.key)) try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, write);
                    }
                }
            }
            // Scoped restore artifacts share the normal presence, source-index,
            // target-cardinality and journal transaction; extra control writes are
            // appended too late in the pipeline for those derived invariants.
            const context_store = @import("enrichment/context_dependency_store.zig");
            var restored_lineage = context_store.Plan.init(commit_alloc);
            defer restored_lineage.deinit();
            if (opts.restore_staging != null and opts.restore_staging.?.artifact_lineage_page) {
                const staging = @import("restore_staging.zig");
                const core = S.ownerField(self, "core").*;
                // The audience check scans an ordered prefix as well as
                // checking point keys. Probe transactions cannot open cursors.
                var read = try core.store.beginReadTxn();
                defer read.abort();
                const current = (try staging.optional(&read)) orelse return error.RestoreStagingScopeChanged;
                var progress = try staging.Progress.decode(commit_alloc, current);
                defer progress.deinit();
                const catalog = @import("catalog/enrichment_catalog.zig");
                const encoded_configs = read.get(@import("artifact_inventory.zig").enrichment_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                const configs = if (encoded_configs) |bytes| try catalog.deserializeCatalog(commit_alloc, bytes) else &.{};
                var declarations: std.StringHashMapUnmanaged([]const u8) = .empty;
                defer declarations.deinit(commit_alloc);
                for (configs) |cfg| {
                    if (cfg.supportsRestoredLineage()) try declarations.put(commit_alloc, cfg.name, cfg.context_sources_json);
                }
                var reader: context_store.TxnReader(@TypeOf(read)) = .{ .txn = &read };
                var scratch = std.heap.ArenaAllocator.init(commit_alloc);
                defer scratch.deinit();
                for (opts.restore_artifacts) |artifact| {
                    _ = scratch.reset(.retain_capacity);
                    const a = scratch.allocator();
                    const archived = try context_store.parseArchivedLineageKey(a, artifact.key);
                    const target = declarations.get(archived.artifact) orelse continue;
                    const key = try internal_keys.artifactNamedPrefixAlloc(a, archived.doc, "asset", archived.artifact);
                    const output = read.get(key) catch |err| switch (err) {
                        error.NotFound => continue,
                        else => return err,
                    };
                    const document: ?std.json.Value = if (opts.restore_staging.?.restore_query_lineage and
                        try context_store.archivedManifestHasQueries(a, artifact.value))
                    blk: {
                        const row_key = if (relationalColumns(self) != null)
                            try internal_keys.relationalRowKeyAlloc(a, archived.doc)
                        else
                            try internal_keys.documentKeyAlloc(a, archived.doc);
                        const raw = read.get(row_key) catch |err| switch (err) {
                            error.NotFound => continue,
                            else => return err,
                        };
                        const logical = try core.index_manager.materializeStoredValueAlloc(a, row_key, raw);
                        break :blk try std.json.parseFromSliceLeaky(std.json.Value, a, logical, .{});
                    } else null;
                    _ = try context_store.planRestoreBoundManifest(a, reader.reader(), &restored_lineage, archived.doc, archived.artifact, artifact.value, output, artifact.source_context_declaration orelse return error.InvalidRestoreStagingCommand, target, progress.value.scope, document);
                }
                for (restored_lineage.puts.keys(), restored_lineage.puts.values()) |key, value| {
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = key, .value = value });
                }
            } else for (opts.restore_artifacts) |artifact| {
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = artifact.key, .value = artifact.value });
            }
            for (effective_req.merge_artifacts) |row| {
                if (internal_keys.isGraphEdgeTtlLifetimeKey(row.key) or internal_keys.isGraphEdgeTtlTombstoneKey(row.key)) {
                    var receiver_entry: ?*index_manager_mod.IndexManager.GraphIndex = null;
                    for (S.ownerField(self, "core").*.index_manager.graph_indexes.items) |*entry| {
                        if (internal_keys.matchesGraphEdgeContenderIndexName(row.key, entry.config.name)) {
                            receiver_entry = entry;
                            break;
                        }
                    }
                    const entry = receiver_entry orelse return error.IndexNotFound;
                    const key = try internal_keys.rebindGraphEdgeTtlStateKeyGenerationAlloc(S.ownerField(self, "alloc").*, row.key, entry.config.coverage_generation);
                    var key_unowned = true;
                    errdefer if (key_unowned) S.ownerField(self, "alloc").*.free(key);
                    if (internal_keys.isGraphEdgeTtlLifetimeKey(row.key)) {
                        if (row.value.len != 8) return error.InvalidGraphEdgeTtlLifetime;
                    } else _ = try graph_edge_ttl_tombstone.Tombstone.decode(row.value);
                    try write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, key);
                    key_unowned = false;
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = key, .value = row.value });
                    continue;
                }
                if (internal_keys.isGraphGlobalEdgeContenderKey(row.key)) {
                    const donor_generation = try graph_edge_contender.coverageGeneration(row.value);
                    const contender = (try graph_edge_contender.decode(row.value, donor_generation)) orelse return error.InvalidGraphEdgeContender;
                    var receiver_entry: ?*index_manager_mod.IndexManager.GraphIndex = null;
                    for (S.ownerField(self, "core").*.index_manager.graph_indexes.items) |*entry| {
                        if (internal_keys.matchesGraphGlobalEdgeContenderIndexName(row.key, entry.config.name)) {
                            receiver_entry = entry;
                            break;
                        }
                    }
                    const entry = receiver_entry orelse return error.IndexNotFound;
                    const donor_key = try internal_keys.graphGlobalEdgeContenderKeyAlloc(S.ownerField(self, "alloc").*, entry.config.name, donor_generation, contender.edge_key, contender.source_priority, contender.state_key);
                    defer S.ownerField(self, "alloc").*.free(donor_key);
                    if (!std.mem.eql(u8, donor_key, row.key)) return error.InvalidGraphEdgeContender;
                    var donor_edge = try enrichment_artifact_codec.decodeGraphEdgeAlloc(S.ownerField(self, "alloc").*, contender.payload);
                    defer donor_edge.deinit(S.ownerField(self, "alloc").*);
                    if (donor_edge.generation != donor_generation) return error.InvalidGraphEdgeContender;
                    const rebound_payload = try enrichment_artifact_codec.encodeGraphEdgeWithTtlAlloc(
                        S.ownerField(self, "alloc").*,
                        null,
                        entry.config.coverage_generation,
                        donor_edge.weight,
                        donor_edge.created_at,
                        donor_edge.updated_at,
                        donor_edge.ttl_created_ns,
                        donor_edge.metadata_json,
                    );
                    defer S.ownerField(self, "alloc").*.free(rebound_payload);
                    const key = try internal_keys.graphGlobalEdgeContenderKeyAlloc(S.ownerField(self, "alloc").*, entry.config.name, entry.config.coverage_generation, contender.edge_key, contender.source_priority, contender.state_key);
                    var key_unowned = true;
                    errdefer if (key_unowned) S.ownerField(self, "alloc").*.free(key);
                    const value = try graph_edge_contender.encodeAlloc(S.ownerField(self, "alloc").*, entry.config.coverage_generation, contender.source_priority, contender.edge_key, contender.state_key, rebound_payload);
                    var value_unowned = true;
                    errdefer if (value_unowned) S.ownerField(self, "alloc").*.free(value);
                    try write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, key);
                    key_unowned = false;
                    try write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, value);
                    value_unowned = false;
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = key, .value = value });
                    // Shared reconciliation below publishes membership, lifetime,
                    // canonical payload and deadline together, including suppression.
                    continue;
                }
                var value = row.value;
                if (internal_keys.isGraphEdgeArtifactKey(row.key)) {
                    const parsed = (try internal_keys.parseGraphEdgeArtifactKeyAlloc(S.ownerField(self, "alloc").*, row.key)) orelse return error.InvalidGraphEdgeArtifact;
                    defer {
                        S.ownerField(self, "alloc").*.free(parsed.doc_key);
                        S.ownerField(self, "alloc").*.free(parsed.index_name);
                        S.ownerField(self, "alloc").*.free(parsed.edge_type);
                        S.ownerField(self, "alloc").*.free(parsed.target_doc_key);
                        S.ownerField(self, "alloc").*.free(parsed.edge_id);
                        S.ownerField(self, "alloc").*.free(parsed.logical_source);
                    }
                    if (S.ownerField(self, "core").*.index_manager.graphIndex(parsed.index_name)) |entry| {
                        if (entry.ttl_duration_ns != 0 and
                            S.ownerField(self, "core").*.index_manager.graphArtifactSources(parsed.index_name).len == 0 and
                            enrichment_artifact_codec.isPortableUnboundGraphEdge(row.value))
                        {
                            const bound = try enrichment_artifact_codec.bindGraphEdgeGenerationAlloc(S.ownerField(self, "alloc").*, row.value, entry.config.coverage_generation);
                            var bound_unowned = true;
                            errdefer if (bound_unowned) S.ownerField(self, "alloc").*.free(bound);
                            try write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, bound);
                            bound_unowned = false;
                            value = bound;
                        }
                    }
                }
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = row.key, .value = value });
                try appendDirectGraphTtlDueWrite(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.index_manager, .{ .key = row.key, .value = value }, &write_buffers.store_writes, &write_buffers.owned_store_keys, &write_buffers.owned_store_values);
                if (internal_keys.isGraphRetirementKey(row.key)) {
                    const artifact = try internal_keys.graphRetirementArtifactKeyAlloc(S.ownerField(self, "alloc").*, row.key);
                    defer S.ownerField(self, "alloc").*.free(artifact);
                    try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, artifact);
                } else try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, row.key);
            }
            if (req.split_replication) |replication| {
                if (replication.vectors.len != 0) {
                    // store_writes borrows both slices through commit. Keep
                    // them and the decoded stamp lookup in the same budgeted
                    // arena, including on early exits and replay retries.
                    const candidate_alloc = preparation.effects_arena.allocator();
                    var namespace: [24]u8 = undefined;
                    doc_identity.encodeNamespace(&namespace, replication.identity_namespace);
                    for (replication.vectors) |row| {
                        if ((try enrichment_artifact_codec.decodeHeader(row.value)).flags.authored) continue;
                        // Inert until the new owner revalidates source and
                        // model and accepts an ordered publication. No
                        // projection, receipt, or coverage is credited here.
                        const parsed = (try internal_keys.parseEmbeddingArtifactKeyAlloc(candidate_alloc, row.key)) orelse return error.InvalidBatchRequest;
                        const stamp_key = try makeTimestampKey(candidate_alloc, parsed.doc_key);
                        const version = for (write_buffers.timestamp_writes.items) |stamp| {
                            if (std.mem.eql(u8, stamp.key, stamp_key)) break @import("../ttl.zig").writeVersion(stamp.value) orelse return error.InvalidBatchRequest;
                        } else return error.InvalidBatchRequest;
                        const key = types.SplitReplicationContext.embeddings.candidateKey(namespace, row.key);
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                            .key = try candidate_alloc.dupe(u8, &key),
                            .value = try types.SplitReplicationContext.embeddings.candidateValue(candidate_alloc, replication, row.source, version, row.value),
                        });
                    }
                }
            }
            // Typed online artifact afterimages participate in the same primary,
            // derived replay and page-receipt transaction as ordinary artifacts.
            var transferred_artifact_position_bytes: [@import("artifact_publication.zig").Position.encoded_len]u8 = undefined;
            if (transferred_artifacts.len != 0) {
                const entry = opts.ordered_apply_receipt orelse return error.InvalidMergePage;
                transferred_artifact_position_bytes = try (@import("artifact_publication.zig").Position{ .raft = .{ .term = entry.term, .index = entry.index } }).encode();
            }
            var receiver_artifact_namespace: @import("artifact_publication.zig").Namespace = undefined;
            doc_identity.encodeNamespace(&receiver_artifact_namespace, S.ownerField(self, "core").*.identity_namespace);
            for (transferred_artifacts) |effect| {
                if (@import("group_source_transfer.zig").isKey(effect.key)) continue;
                const revision_key = @import("artifact_publication.zig").artifactRevisionKey(receiver_artifact_namespace, effect.key);
                const owned_revision_key = try S.ownerField(self, "alloc").*.dupe(u8, &revision_key);
                write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, owned_revision_key) catch |err| {
                    S.ownerField(self, "alloc").*.free(owned_revision_key);
                    return err;
                };
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = owned_revision_key, .value = &transferred_artifact_position_bytes });
                if (effect.value) |value| {
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = effect.key, .value = value });
                    // Both thin and materialized journals route these keys to
                    // configured vector consumers. Storing bytes alone would
                    // acknowledge the page without advancing its projections.
                    try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, effect.key);
                }
            }
            for (write_buffers.explicit_embedding_artifact_writes.items) |write| {
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                    .key = write.key,
                    .value = write.value,
                });
            }
            for (write_buffers.explicit_graph_artifact_writes.items) |write| {
                const retired = try internal_keys.graphRetirementKeyAlloc(S.ownerField(self, "alloc").*, write.key);
                write_buffers.owned_delete_keys.append(S.ownerField(self, "alloc").*, retired) catch |err| {
                    S.ownerField(self, "alloc").*.free(retired);
                    return err;
                };
                try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, retired);
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                    .key = write.key,
                    .value = write.value,
                });
                try appendDirectGraphTtlDueWrite(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.index_manager, write, &write_buffers.store_writes, &write_buffers.owned_store_keys, &write_buffers.owned_store_values);
                try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, write.key);
            }
            var deleted_graph_owners = std.StringHashMapUnmanaged(void).empty;
            defer deleted_graph_owners.deinit(S.ownerField(self, "alloc").*);
            for (effective_req.deletes) |owner| try deleted_graph_owners.put(S.ownerField(self, "alloc").*, owner, {});
            for (effective_req.graph_deletes) |delete| {
                const artifact_key = try internal_keys.graphRelationshipArtifactKeyAlloc(S.ownerField(self, "alloc").*, if (delete.owner_document.len > 0) delete.owner_document else if (delete.owner.len > 0) delete.owner else delete.source, delete.index_name, delete.edge_type, delete.target, delete.source, delete.edge_id);
                defer S.ownerField(self, "alloc").*.free(artifact_key);
                if (explicit_graph_write_key_set.contains(artifact_key)) continue;
                // Explicit removal overrides retained projection inputs until a
                // new owner lifecycle or exact relationship write revives it.
                const owner = if (delete.owner_document.len > 0) delete.owner_document else if (delete.owner.len > 0) delete.owner else delete.source;
                if (!deleted_graph_owners.contains(owner)) {
                    const retired = try internal_keys.graphRetirementKeyAlloc(S.ownerField(self, "alloc").*, artifact_key);
                    write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, retired) catch |err| {
                        S.ownerField(self, "alloc").*.free(retired);
                        return err;
                    };
                    const retirement_generation = if (effective_req.graph_endpoint_cleanup) blk: {
                        for (effective_req.graph_endpoint_cleanup_guards) |guard| if (guard.kind == .endpoint and std.mem.eql(u8, guard.endpoint, delete.target)) break :blk guard.generation;
                        break :blk graph_lifecycle_generation;
                    } else graph_lifecycle_generation;
                    const stamp = if (retirement_generation != 0) cleanup_contract.retirementValue(retirement_generation) else undefined;
                    const value = try S.ownerField(self, "alloc").*.dupe(u8, if (retirement_generation != 0) &stamp else "1");
                    write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, value) catch |err| {
                        S.ownerField(self, "alloc").*.free(value);
                        return err;
                    };
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = retired, .value = value });
                }
                if (graph_delete_key_set.contains(artifact_key)) continue;
                const owned_key = try S.ownerField(self, "alloc").*.dupe(u8, artifact_key);
                try write_buffers.owned_delete_keys.append(S.ownerField(self, "alloc").*, owned_key);
                try graph_delete_key_set.put(S.ownerField(self, "alloc").*, owned_key, {});
                try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, owned_key);
                try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, artifact_key);
            }
            for (effective_req.deletes) |key| {
                const store_key = try encodeStoreLookupKeyAlloc(self, S.ownerField(self, "alloc").*, key);
                try write_buffers.owned_delete_keys.append(S.ownerField(self, "alloc").*, store_key);
                try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, store_key);
                if (shouldWriteTimestamp(key)) {
                    const timestamp_key = try makeTimestampKey(S.ownerField(self, "alloc").*, key);
                    write_buffers.timestamp_delete_keys.append(S.ownerField(self, "alloc").*, timestamp_key) catch |err| {
                        S.ownerField(self, "alloc").*.free(timestamp_key);
                        return err;
                    };
                    try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, timestamp_key);
                }
            }
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.extract_writes_ns, extract_writes_start_ns);

            var owner_job_writes = std.ArrayListUnmanaged(docstore_mod.KVPair).empty;
            defer owner_job_writes.deinit(S.ownerField(self, "alloc").*);
            if (S.ownerField(self, "core").*.index_manager.hasGraphIndexes()) for (effective_req.writes, 0..) |write, write_index| {
                if (!derived_changed_flags[write_index] or isMetadataKey(write.key)) continue;
                const job_key = try cleanup_contract.ownerJobKeyAlloc(S.ownerField(self, "alloc").*, write.key);
                var key_owned = true;
                defer if (key_owned) S.ownerField(self, "alloc").*.free(job_key);
                const pending = S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, job_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                defer if (pending) |value| S.ownerField(self, "alloc").*.free(value);
                var needs_revival = pending != null;
                if (!needs_revival and try S.ownerField(self, "core").*.store.mayHaveGraphRetirements()) {
                    const prefix = try internal_keys.graphRetirementPrefixAlloc(S.ownerField(self, "alloc").*, write.key);
                    defer S.ownerField(self, "alloc").*.free(prefix);
                    // One prefix seek proves presence; never enumerate owner history
                    // or retained artifact inputs in the foreground mutation.
                    const markers = try S.ownerField(self, "core").*.store.scanPrefixKeysPage(S.ownerField(self, "alloc").*, prefix, null, 1);
                    defer freeOwnedKeySlice(S.ownerField(self, "alloc").*, markers);
                    needs_revival = markers.len != 0;
                }
                if (!needs_revival) continue;
                try write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, job_key);
                key_owned = false;
                const value = try cleanup_contract.encodeOwnerJobAlloc(S.ownerField(self, "alloc").*, .{ .owner = write.key, .generation = graph_lifecycle_generation });
                write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, value) catch |err| {
                    S.ownerField(self, "alloc").*.free(value);
                    return err;
                };
                // Publish the new lifecycle before fresh graph artifact writes in
                // this transaction; older retirement stamps then cease suppression.
                try owner_job_writes.append(S.ownerField(self, "alloc").*, .{ .key = job_key, .value = value });
            };
            // Prepend all lifecycle changes once so large owner batches remain
            // linear in their write count rather than repeatedly moving the tail.
            try write_buffers.store_writes.insertSlice(S.ownerField(self, "alloc").*, 0, owner_job_writes.items);

            const delete_artifacts_start_ns = monotonicTimeNs();
            const deleted_artifact_keys = try collectEnrichmentArtifactDeletesForBatch(
                self,
                effective_req,
                transferred_artifacts,
                extracted[0..workspace.extracted_initialized],
                &write_buffers.delete_keys,
                &write_buffers.owned_delete_keys,
            );
            defer S.ownerField(self, "alloc").*.free(deleted_artifact_keys);
            const TimelineDelete = @import("artifact_producer_provenance.zig").TimelineDelete;
            var timeline_delete: ?TimelineDelete = null;
            if (timeline_merge and incoming_req.deletes.len != 0 and deleted_artifact_keys.len != 0) {
                // advancePageAlloc already fenced this delete-only cleanup to
                // the hidden donor interval, before the first copied row.
                const namespace = @import("online_source_contract.zig").namespaceBytes(S.ownerField(self, "core").*.identity_namespace);
                const read = try batchProbe(&batch_probe, self);
                timeline_delete = try TimelineDelete.prepare(preparation.effects_arena.allocator(), read, namespace, incoming_req.deletes, deleted_artifact_keys);
            }
            // Native transfer pages can delete relationship artifacts without a
            // document or tuple delete. Classify their prepared effects too, so
            // every retirement receives this commit's nonzero lifecycle stamp.
            if (graph_lifecycle_generation == 0) for (deleted_artifact_keys) |artifact| {
                if (internal_keys.graphInlineTargetComponent(artifact) == null) continue;
                graph_lifecycle_generation = try appendGraphLifecycleGeneration(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, if (opts.ordered_apply_receipt) |entry| entry.index else 0, &write_buffers.store_writes, &write_buffers.owned_store_values);
                break;
            };
            try appendGraphEndpointRetirements(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, graph_lifecycle_generation, effective_req.deletes, S.ownerField(self, "core").*.index_manager.hasGraphIndexes(), deleted_artifact_keys, &write_buffers.store_writes, &write_buffers.owned_store_keys, &write_buffers.owned_store_values);
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.delete_artifacts_ns, delete_artifacts_start_ns);

            const use_thin_replay_fast_path =
                (decoded_prepared != null or (effective_req.sync_level != .full_text and
                    effective_req.sync_level != .enrichments and
                    effective_req.sync_level != .full_index)) and
                opts.force_generated_artifact_names.len == 0 and
                !splitShadowRequiresMaterializedDerivedBatch(self);
            // Producer admission is independent of the replay representation.
            // A write/propose gate commits prepared effects with the usual thin
            // journal instead of constructing a vector-bearing derived batch.
            // Artifact seeds are accepted in producer preparation, which needs no
            // inference for the seeded outputs; their effects then commit with
            // the source like any prepared producer result.
            // A durable vote can carry mapped effects even after the last
            // mapping is removed. Its source rows have no explicit seeds.
            // Preserve the original catalog check for all v1 ordered
            // entries. A peer may already have applied the same log entry.
            const seed_packet = decoded_prepared != null and decoded_prepared.?.value.mode == .seeds;
            const retain_packet = seed_packet and (opts.ordered_apply_receipt == null or
                decoded_prepared.?.value.version == @import("artifact_seeds.zig").seed_effects_packet_version);
            const carries_artifact_seeds = retain_packet or
                S.ownerField(self, "core").*.index_manager.hasSeedMappings() or for (extracted[0..workspace.extracted_initialized]) |row|
            {
                if (row.artifact_seeds_json != null) break true;
            } else false;
            // Capture must return before staging even if the leader observed
            // a seed mapping that is no longer in this catalog generation.
            // Hidden merge pages contain the accepted postimage. Never run a
            // local producer or infer a replacement from the stripped primary.
            const prepare_generated = !timeline_merge and (opts.seed_preparation != null or opts.seed_plan != null or
                !use_thin_replay_fast_path or effective_req.commit_requires == .direct_enrichments or carries_artifact_seeds);

            var ordered_repair_index: ?u64 = null;
            var precomputed_generated: PrecomputedGeneratedBatch = .{};
            defer precomputed_generated.deinit(preparation_alloc);
            // Whether this batch's own rows needed nothing further from the
            // enrichment runtime: every generated-enrichment request for them was
            // precomputed and folded into write_buffers.store_writes above, under this same
            // apply-lock hold. Set after the precompute block below, before
            // precomputed_generated.generated_enrichment_refs is transferred into
            // materialized_derived_batch (which zeroes it). A sync_level
            // .enrichments write with this true does not owe the enrichment
            // runtime anything from its own commit, so it can skip waiting on the
            // table-wide applied watermark below -- unrelated backlog queued
            // ahead of this write's sequence is not this write's debt to drain.
            var enrichment_fully_precomputed = false;
            var remote_child_range_dispatches = std.ArrayListUnmanaged(DocumentChildRangeDispatchGroup).empty;
            defer {
                for (remote_child_range_dispatches.items) |*dispatch| dispatch.deinit(preparation_alloc);
                remote_child_range_dispatches.deinit(preparation_alloc);
            }
            var owned_child_range_outbox_keys = std.ArrayListUnmanaged([]u8).empty;
            defer {
                for (owned_child_range_outbox_keys.items) |key| S.ownerField(self, "alloc").*.free(key);
                owned_child_range_outbox_keys.deinit(S.ownerField(self, "alloc").*);
            }
            var owned_child_range_outbox_values = std.ArrayListUnmanaged([]u8).empty;
            defer {
                for (owned_child_range_outbox_values.items) |value| S.ownerField(self, "alloc").*.free(value);
                owned_child_range_outbox_values.deinit(S.ownerField(self, "alloc").*);
            }
            if (!prepare_generated and (opts.seed_preparation != null or opts.seed_plan != null)) return error.InvalidTimelinePosition;
            if (prepare_generated) {
                const precompute_generated_start_ns = monotonicTimeNs();
                if (use_preprepared_rows and preparation.generated != null) {
                    precomputed_generated = preparation.generated.?;
                    preparation.generated = null;
                } else if (use_preprepared_document_generated) {
                    precomputed_generated = preparation.document_generated.?;
                    preparation.document_generated = null;
                } else if (decoded_prepared) |packet| {
                    if (packet.value.mode == .seeds and opts.transaction_resolution == null) {
                        // The leader's seed preparation: apply its accepted
                        // output; this replica's embedder is never consulted.
                        var plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                        defer plan.release();
                        precomputed_generated = try restoreSeedPreparation(preparation_alloc, effective_req, plan.plan(), packet.value);
                    } else {
                        // Durable transaction resolution may deliberately bypass
                        // current-generation speculative preparation. It must still
                        // consume the frozen effects, never invoke a producer.
                        precomputed_generated = try restorePreparedEnrichments(preparation_alloc, packet.value);
                    }
                } else {
                    precomputed_generated = try prepareGeneratedEnrichments(
                        self,
                        preparation_alloc,
                        effective_req,
                        extracted[0..workspace.extracted_initialized],
                        generatedPrecomputeMode(effective_req),
                        &opts,
                        null,
                        generated_memo,
                    );
                }

                if (opts.seed_preparation) |capture| {
                    // The packet is this exact prepared write; nothing is
                    // staged or committed here.
                    defer {
                        S.ownerField(self, "core").*.unlockApply();
                        apply_mutex_held = false;
                    }
                    var plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                    defer plan.release();
                    const seed_only = try @import("artifact_seeds.zig").seedOnlyDocumentsAlloc(preparation_alloc, req);
                    defer preparation_alloc.free(seed_only);
                    try captureSeedPreparation(self, capture, effective_req, plan.plan(), &precomputed_generated, seed_only);
                    return;
                }
                if (opts.seed_plan) |capture| {
                    // Planning reports outcomes for the exact prepared write
                    // and returns before anything is staged or committed.
                    capture.json = try std.json.Stringify.valueAlloc(capture.alloc, .{ .seeds = precomputed_generated.seed_outcomes }, .{ .emit_null_optional_fields = false });
                    S.ownerField(self, "core").*.unlockApply();
                    apply_mutex_held = false;
                    return;
                }
                // Under `keep` a differing seed is never applied and never
                // dropped silently: preparation kept the accepted output and
                // the item reports `conflict` (with the existing origin) to
                // the caller collecting outcomes; the rest of the write
                // commits. A transaction's resolution reports to no caller.
                if (opts.transaction_resolution == null) if (opts.seed_report) |capture| if (precomputed_generated.seed_outcomes.len > 0) {
                    if (capture.json) |previous| capture.alloc.free(previous);
                    capture.json = null;
                    capture.json = try std.json.Stringify.valueAlloc(capture.alloc, precomputed_generated.seed_outcomes, .{ .emit_null_optional_fields = false });
                };
                if (opts.transaction_resolution != null) if (decoded_prepared) |packet| {
                    var plan = try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot();
                    defer plan.release();
                    if (plan.plan().artifact_catalogs == null or !std.mem.eql(u8, &packet.value.catalog_digest, &plan.plan().artifact_catalogs.?.digest())) {
                        // A durable vote retains its admitted output, but may
                        // not certify a replacement catalog. Replay owes the
                        // current requirements after this historical commit.
                        for (precomputed_generated.coverage_outcomes) |outcome| outcome.deinit(preparation_alloc);
                        if (precomputed_generated.coverage_outcomes.len != 0) preparation_alloc.free(precomputed_generated.coverage_outcomes);
                        precomputed_generated.coverage_outcomes = &.{};
                        precomputed_generated.pending_catalog_work = true;
                    }
                };

                if (opts.document_child_range_dispatcher) |dispatcher| {
                    try document_child_range_effects.partitionRemoteDocumentChildRangeGeneratedBatch(childRangeManifestReader(self), preparation_alloc, &precomputed_generated, &remote_child_range_dispatches, .{ .ptr = dispatcher.ptr, .select = dispatcher.select_destination });
                }

                var checked_receipts = false;
                for (precomputed_generated.artifact_writes) |*write| {
                    // Defer the marker probe to the first seed receipt. This
                    // walk is already required, even for mapped documents
                    // with thousands of generated outputs and no repairs.
                    if (opts.ordered_apply_receipt) |entry| {
                        if (!checked_receipts and (carries_artifact_seeds or seed_packet) and
                            @import("artifact_reprocess_intent.zig").isSeedReceipt(write.value) and
                            internal_keys.isAssetReprocessReceiptKey(write.key))
                        {
                            checked_receipts = true;
                            const probe = try batchProbe(&batch_probe, self);
                            if (try @import("artifact_publication.zig").authority(probe)) |active| {
                                if (try @import("artifact_catalog_activation.zig").repairFenced(probe, active) and
                                    try @import("artifact_seed_chunks.zig").orderRepairReceipts(preparation_alloc, precomputed_generated.artifact_writes, entry))
                                    ordered_repair_index = entry.index;
                            }
                        }
                    }
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                        .key = write.key,
                        .value = write.value,
                    });
                    try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, write.key);
                }
                var checked_heads = false;
                for (precomputed_generated.artifact_delete_keys) |key| {
                    try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, key);
                    // A receipt in the replay key list selects a newly accepted
                    // job. Clearing an old target during seed replacement must
                    // leave the ordinary producer wake intact.
                    if (internal_keys.isAssetReprocessReceiptKey(key)) {
                        if (!checked_heads and opts.ordered_apply_receipt != null) {
                            checked_heads = true;
                            try @import("artifact_seed_chunks.zig").replacedHeads(S.ownerField(self, "alloc").*, try batchProbe(&batch_probe, self), S.ownerField(self, "core").*.store, precomputed_generated.artifact_writes, precomputed_generated.artifact_delete_keys, &write_buffers);
                        }
                        continue;
                    }
                    try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, key);
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.precompute_generated_ns, precompute_generated_start_ns);
                enrichment_fully_precomputed = effective_req.sync_level == .enrichments and
                    precomputed_generated.generated_enrichment_refs.len == 0 and !precomputed_generated.pending_child_work and !precomputed_generated.pending_catalog_work;
            }
            const include_generated_enrichment_hint = use_thin_replay_fast_path and
                (if (prepare_generated) precomputed_generated.generated_enrichment_refs.len != 0 or precomputed_generated.pending_child_work or precomputed_generated.pending_catalog_work else S.ownerField(self, "core").*.hasGeneratedEnrichmentTargets());
            if (incoming_req.timeline_merge_vectors.len > 0 or effective_req.merge_artifacts.len > 0 or
                (if (req.merge_page) |page| page.artifact_effects.len != 0 else false) or write_buffers.explicit_embedding_artifact_writes.items.len > 0 or
                write_buffers.explicit_graph_artifact_writes.items.len > 0 or
                precomputed_generated.artifact_writes.len > 0)
            {
                try S.ownerField(self, "core").*.appendArtifactPresenceMarker(&write_buffers.store_writes);
            }
            try appendAssetArtifactSourceIndexMutations(
                S.ownerField(self, "alloc").*,
                &write_buffers.store_writes,
                deleted_artifact_keys,
                &write_buffers.delete_keys,
                &write_buffers.owned_store_keys,
                &write_buffers.owned_store_values,
                &write_buffers.owned_delete_keys,
            );
            try appendMixedDirectGraphContenderMutations(
                S.ownerField(self, "alloc").*,
                S.ownerField(self, "core").*.store,
                S.ownerField(self, "core").*.index_manager,
                write_buffers.explicit_graph_artifact_writes.items,
                &write_buffers.store_writes,
                &write_buffers.delete_keys,
                &write_buffers.owned_store_keys,
                &write_buffers.owned_store_values,
                &write_buffers.owned_delete_keys,
            );
            if (effective_req.merge_artifacts.len != 0) try appendImportedGraphContenderMutations(
                S.ownerField(self, "alloc").*,
                S.ownerField(self, "core").*.store,
                S.ownerField(self, "core").*.index_manager,
                effective_req.merge_artifacts,
                &write_buffers.store_writes,
                &write_buffers.delete_keys,
                &write_buffers.owned_store_keys,
                &write_buffers.owned_store_values,
                &write_buffers.owned_delete_keys,
                &changed_graph_artifact_keys,
                &changed_graph_artifact_key_set,
            );
            try appendRetiredDirectGraphTtlDueDeletes(
                S.ownerField(self, "alloc").*,
                S.ownerField(self, "core").*.store,
                S.ownerField(self, "core").*.index_manager,
                write_buffers.store_writes.items,
                write_buffers.delete_keys.items,
                &write_buffers.delete_keys,
                &write_buffers.owned_delete_keys,
            );

            var split_shadow_ticket: ?u64 = null;
            var materialized_derived_batch: ?derived_types.DerivedBatch = null;
            defer if (materialized_derived_batch) |*materialized_batch| derived_types.deinitDerivedBatch(preparation_alloc, materialized_batch);
            var materialized_deleted_artifact_keys = std.ArrayListUnmanaged([]const u8).empty;
            defer materialized_deleted_artifact_keys.deinit(S.ownerField(self, "alloc").*);
            if (!use_thin_replay_fast_path) {
                var seen_deleted_artifact_keys = std.StringHashMapUnmanaged(void).empty;
                defer seen_deleted_artifact_keys.deinit(S.ownerField(self, "alloc").*);
                for (deleted_artifact_keys) |key| try appendUniqueBorrowedKeyWithSet(S.ownerField(self, "alloc").*, &materialized_deleted_artifact_keys, &seen_deleted_artifact_keys, key);
                for (precomputed_generated.artifact_delete_keys) |key| try appendUniqueBorrowedKeyWithSet(S.ownerField(self, "alloc").*, &materialized_deleted_artifact_keys, &seen_deleted_artifact_keys, key);
            }
            // An exact source retry that only refreshes timestamp metadata has no
            // derived visibility transition. Reuse the current committed fence
            // instead of reserving a sequence that would either be lost (and make
            // the in-memory generation move backwards after restart) or require a
            // synthetic replay item that every managed consumer must drain.
            var group_overlay = group_mutations.Overlay{ .completion_root = S.ownerField(self, "root_incarnation").*, .source_revision = if (opts.ordered_apply_receipt) |receipt| receipt.index else null, .owner_incarnation = @import("group_source_owner_identity.zig").fromNamespace(S.ownerField(self, "core").*.identity_namespace, S.ownerField(self, "root_incarnation").*), .allocator = group_alloc, .reader = group_mutations.Reader.fromStore(S.ownerField(self, "core").*.store) };
            const review_plan = if (opts.resolver_review_command) |command| try @import("resolver_review.zig").plan(group_alloc, S.ownerField(self, "core").*, command.*, true) else null;
            if (review_plan) |review| if (review.source_key) |key| try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, key);
            var group_staged = @import("group_source_snapshot.zig").Staged{ .changed = &.{}, .deleted = &.{}, .sequence = 0 };
            var transferred_group_changed: std.ArrayList([]const u8) = .empty;
            var transferred_group_deleted: std.ArrayList([]const u8) = .empty;
            for (transferred_artifacts) |effect| {
                const transfer = @import("group_source_transfer.zig");
                if (!transfer.isKey(effect.key)) continue;
                const table = try group_mutations.tableIdentity(&group_overlay, S.ownerField(self, "core").*.identity_namespace.table_id, S.ownerField(self, "root_incarnation").*);
                try transfer.stage(group_alloc, &group_overlay, table, effect.key, effect.value);
                const info = try transfer.info(group_alloc, effect.key);
                if (info.kind == @import("group_source_identity.zig").primary_kind) {
                    if (effect.value != null) try transferred_group_changed.append(group_alloc, info.document) else try transferred_group_deleted.append(group_alloc, info.document);
                }
            }
            // Rows use the serving write plan. An isolated control instead
            // belongs to the last catalog installed in its ordered prefix.
            var historical_groups: ?group_mutations.Plan = null;
            defer if (historical_groups) |*historical| historical.deinit();
            var control_plan = group_plan;
            var retirement_digest: ?[32]u8 = null;
            const group_control: @TypeOf(opts.group_source_command) = selected: {
                const command = opts.group_source_command orelse break :selected null;
                if (!timeline_group) break :selected command;
                const inventory = @import("artifact_inventory.zig");
                const ordered = (try inventory.load(group_alloc, &group_overlay)) orelse break :selected null;
                defer ordered.deinit();
                const catalog = ordered.value.command;
                if (!std.meta.eql(catalog.namespace, command.namespace)) return error.IdentityNamespaceMismatch;
                const authority = (try @import("artifact_publication.zig").authority(&group_overlay)) orelse break :selected null;
                if (!catalog.binding.activatesWithCatalog() or authority.epoch != catalog.binding.epoch or
                    !std.meta.eql(authority.namespace, command.namespace) or
                    !std.meta.eql(authority.catalog_digest, catalog.binding.digest)) break :selected null;
                const local = try inventory.catalogs(&group_overlay);
                const local_digest = local.digest();
                if (!preparation.write_plan.?.plan().matchesArtifactInventory(local)) return error.StorageOwnerAdmissionPending;
                if (!std.meta.eql(local_digest, catalog.binding.digest)) {
                    // Owner refresh may already have projected a later descriptor.
                    // Never treat an absent or partially published local plan as
                    // evidence of a newer one, including during retirement.
                    const seal = (try inventory.publicationIdentity(&group_overlay)) orelse return error.StorageOwnerAdmissionPending;
                    if (!std.meta.eql(seal.digest, local_digest) or local.enrichments.len == 0) return error.StorageOwnerAdmissionPending;
                    if (!std.mem.eql(u8, local.enrichments, catalog.catalogs.enrichments)) {
                        historical_groups = try group_mutations.Plan.fromOrderedEnrichments(group_alloc, catalog.catalogs.enrichments);
                        control_plan = &historical_groups.?;
                    }
                }
                if (command.action == .retire) {
                    retirement_digest = try S.ownerField(self, "core").*.index_manager.artifact_semantic_cache.get(group_alloc, catalog.catalogs);
                    break :selected command;
                }
                // An ordered retirement may have overtaken a queued command.
                // Its durable queues drive a fresh visit.
                if (control_plan) |plan| for (plan.entries) |entry| {
                    if (std.mem.eql(u8, entry.name, command.artifact) and std.meta.eql(entry.configuration, command.definition.configuration))
                        break :selected command;
                };
                break :selected null;
            };
            // Reserve exactly once before inspecting replica-local maintenance
            // candidates. Every replica consumes the same portable clock tick,
            // even if a stale covering hint is absent on one of them. Imported
            // clocks may be ahead of this owner's Raft log after range handoff.
            if (control_plan) |plan| if (plan.entries.len != 0 and (effective_req.writes.len != 0 or effective_req.deletes.len != 0 or (if (group_control) |command| command.action == .backfill else false))) {
                const table = try group_mutations.tableIdentity(&group_overlay, S.ownerField(self, "core").*.identity_namespace.table_id, S.ownerField(self, "root_incarnation").*);
                _ = try group_overlay.eventRevision(.{ .table_incarnation = table, .configuration = plan.entries[0].configuration });
            };
            if (group_control) |command| apply_group: {
                const empty_groups = group_mutations.Plan{ .arena = undefined, .entries = &.{} };
                const plan = control_plan orelse &empty_groups;
                var matched = false;
                var matched_entry: ?group_mutations.Plan.Entry = null;
                for (plan.entries) |entry| if (std.mem.eql(u8, entry.name, command.artifact) and std.mem.eql(u8, &entry.configuration, &command.definition.configuration)) {
                    matched = true;
                    matched_entry = entry;
                    break;
                };
                if (!matched and command.action != .retire and !command.isActivation()) return error.PreparedGenerationChanged;
                const table = try group_mutations.tableIdentity(&group_overlay, S.ownerField(self, "core").*.identity_namespace.table_id, S.ownerField(self, "root_incarnation").*);
                if (table != command.definition.table_incarnation) return error.InvalidGroupedSourceCommand;
                var namespace: [24]u8 = undefined;
                doc_identity.encodeNamespace(&namespace, S.ownerField(self, "core").*.identity_namespace);
                if (!std.mem.eql(u8, &namespace, &command.namespace)) return error.InvalidGroupedSourceCommand;
                if (command.finish) |finish| {
                    if (opts.ordered_apply_receipt == null and opts.legacy_group_plan_generation == preparation.write_plan.?.generation() and opts.legacy_group_completed_through != null and opts.legacy_group_completed_through.? >= finish.through_sequence) group_overlay.legacy_completion = true;
                }
                const route = try command.routeAlloc(group_alloc);
                if (!S.ownerField(self, "core").*.byteRange().contains(route)) return error.KeyOutOfRange;
                if (command.isActivation()) {
                    const entry = opts.ordered_apply_receipt orelse return error.InvalidGroupedSourceCommand;
                    const inventory = @import("artifact_inventory.zig");
                    const publication = @import("artifact_publication.zig");
                    const catalogs = try inventory.catalogs(&group_overlay);
                    const active = try publication.authority(&group_overlay);
                    const status = try inventory.status(group_alloc, &group_overlay, namespace);
                    const planned: ?inventory.Command = if (command.action == .activate_catalog) try inventory.desiredCommand(group_alloc, &group_overlay, namespace, catalogs, status, 16) else null;
                    const required_protocol: u16 = if (planned) |current| current.binding.effect_protocol else 0;
                    const ready = if (active) |value| status.ready and status.ordered != null and status.ordered.?.effect_protocol >= required_protocol and value.epoch == status.ordered.?.epoch and std.mem.eql(u8, &value.catalog_digest, &catalogs.digest()) else false;
                    if (!ready) {
                        try @import("artifact_catalog_mutability.zig").requireMutable(group_alloc, &group_overlay, namespace, null);
                        // Legacy controls keep their original deterministic
                        // replay behavior. The versioned action shares normal
                        // inventory planning, including monotonic protocol floors.
                        const ordered = if (planned) |current| current else if (status.ready and status.ordered.?.effect_protocol >= 16) blk: {
                            var installed = (try inventory.load(group_alloc, &group_overlay)).?;
                            defer installed.deinit();
                            var current = installed.value.command;
                            current.catalogs = catalogs;
                            break :blk current;
                        } else inventory.Command{ .namespace = namespace, .previous = status.ordered, .catalogs = catalogs, .binding = .{ .epoch = try std.math.add(u64, if (status.ordered) |previous| previous.epoch else 0, 1), .digest = catalogs.digest(), .semantic_digest = try catalogs.semanticDigest(group_alloc), .effect_protocol = 16 } };
                        try inventory.stageOrdered(group_alloc, &group_overlay, ordered, entry.index);
                    }
                } else if (command.action == .retire) {
                    // Never prune source-owned unit pointers from an incomplete
                    // immutable copy. A committed pin or range handoff can only
                    // clear at a later log entry. Leave its GC cursor unchanged.
                    if (timeline_group) @import("artifact_reconcile_intent.zig").requireAbsent(&group_overlay) catch |err| switch (err) {
                        error.IntegrityTopologyBusy => return error.StorageOwnerAdmissionPending,
                        else => return err,
                    };
                    @import("artifact_catalog_mutability.zig").requireMutable(group_alloc, &group_overlay, namespace, null) catch |err| switch (err) {
                        error.IntegrityTopologyBusy, error.OnlineSourcePinPending => if (timeline_group) break :apply_group else return err,
                        else => return err,
                    };
                    // Reads already cache this digest by exact catalog bytes.
                    // Reuse the same content fence for each retirement page;
                    // unchanged large alias catalogs need no canonical rebuild.
                    const digest = retirement_digest orelse try S.ownerField(self, "core").*.index_manager.artifact_semantic_cache.get(group_alloc, try @import("artifact_inventory.zig").catalogs(&group_overlay));
                    const retired = try @import("group_source_retirement.zig").applyPage(internal_keys, group_alloc, &group_overlay, plan, table, @import("group_source_baseline.zig").retirementGeneration(@import("group_source_baseline.zig").sourceGeneration(S.ownerField(self, "core").*.index_manager.activeSchemaVersion() orelse 0, namespace, S.ownerField(self, "core").*.byteRange().start, S.ownerField(self, "core").*.byteRange().end, S.ownerField(self, "root_incarnation").*), digest), command.backfill.?.page.?, .{ .start = S.ownerField(self, "core").*.byteRange().start, .end = S.ownerField(self, "core").*.byteRange().end });
                    // Serving DDL may have re-added a definition *after* this
                    // ordered retirement. Recreate its empty baseline pin in
                    // the same batch, as DDL would after applying this page.
                    // Never restore removed readiness, members or snapshots.
                    if (historical_groups != null) if (group_plan) |serving| {
                        const baseline = @import("group_source_baseline.zig");
                        for (serving.entries) |live| {
                            const definition = @import("group_source_index.zig").Definition{ .table_incarnation = table, .configuration = live.configuration };
                            const key = try baseline.selectedKey(group_alloc, definition);
                            if (group_overlay.effects.get(key)) |value| {
                                if (value == null) try baseline.pinIncarnation(group_alloc, &group_overlay, definition);
                            }
                        }
                    };
                    group_staged.deleted = retired.deleted_sources;
                    for (retired.changed_artifacts) |key| try appendUniqueOwnedKeyIndexed(S.ownerField(self, "alloc").*, &changed_graph_artifact_keys, &changed_graph_artifact_key_set, key);
                } else if (command.action == .backfill) {
                    const Owner = @TypeOf(S.ownerField(self, "core").*);
                    const Materializer = struct {
                        fn read(ptr: *anyopaque, a: Allocator, document: []const u8) !?std.json.Value {
                            const owner: Owner = @ptrCast(@alignCast(ptr));
                            return group_mutations.currentRow(owner, a, document);
                        }
                    };
                    try @import("group_source_baseline.zig").applyPage(internal_keys, group_alloc, &group_overlay, command.definition, @import("group_source_baseline.zig").sourceGeneration(S.ownerField(self, "core").*.index_manager.activeSchemaVersion() orelse 0, namespace, S.ownerField(self, "core").*.byteRange().start, S.ownerField(self, "core").*.byteRange().end, S.ownerField(self, "root_incarnation").*), command.backfill.?.page.?, .{ .ptr = S.ownerField(self, "core").*, .read_fn = Materializer.read }, group_mutations.Plan.Projector{ .entry = matched_entry.?, .bounds = .{ .start = S.ownerField(self, "core").*.byteRange().start, .end = S.ownerField(self, "core").*.byteRange().end } });
                } else group_staged = @import("group_source_apply.zig").stage(group_alloc, &group_overlay, command.*, S.ownerField(self, "core").*.nextDerivedAppendSequence(), matched_entry.?.horizons) catch |err| switch (err) {
                    error.EnrichmentSourceChanged, error.ArtifactPublicationPending, error.GroupedSourceRetirementPending, error.GroupedSourceBusy, error.GroupedSourceEarlierWorkPending => blk: {
                        // A committed control race is an ordered rejection. No
                        // partial effects survive; its applied watermark does.
                        group_overlay.effects.clearRetainingCapacity();
                        break :blk .{ .changed = &.{}, .deleted = &.{}, .sequence = 0 };
                    },
                    else => return err,
                };
            }
            const group_control_without_replay = opts.group_source_command != null and !group_staged.hasReplay() and changed_graph_artifact_keys.items.len == 0;
            const elide_semantic_noop_replay = group_control_without_replay or (opts.resolver_review_command == null and group_plan == null and use_thin_replay_fast_path and
                opts.extra_store_writes.len == 0 and
                opts.transaction_resolution == null and
                opts.replication_applied_lsn_marker == null and
                opts.ordered_apply_receipt == null and
                !thinReplayInputsHaveDerivedWork(
                    effective_req,
                    deleted_artifact_keys,
                    changed_graph_artifact_keys.items,
                    derived_changed_flags,
                ));
            // Hidden pages never append replay. A reservation (including a
            // gap left by a failed write) can disappear on cold reopen, so
            // it cannot date their ordinal creation. The durable cut owns
            // the staged identity. Range publication controls visibility.
            // Leave the next generation to the first real replay, even if
            // no index exists at cutover and that replay is a deletion.
            const hidden_merge_rows = timeline_merge and req.writes.len != 0;
            const sequence = if (hidden_merge_rows) blk: {
                const store = S.ownerField(self, "core").*.store;
                break :blk try store.lastReplaySequenceFromTxn(try batchProbe(&batch_probe, self), 0);
            } else if (elide_semantic_noop_replay)
                S.ownerField(self, "core").*.nextDerivedSequence()
            else if (opts.dag_source_preview != null)
                S.ownerField(self, "core").*.nextDerivedAppendSequence()
            else
                S.ownerField(self, "core").*.reserveDerivedAppendSequence();
            var staged_reprocess_sequence: u64 = 0;
            // Materialized split replay can consume a v1 packet even if
            // the live catalog no longer has a mapping. Stamp it as before.
            if (opts.force_generated_artifact_names.len != 0 or carries_artifact_seeds or seed_packet) {
                for (precomputed_generated.artifact_writes) |write| {
                    const records = @import("artifact_seed_chunks.zig");
                    if (records.isRepairKey(write.key)) try records.stampRepairSequence(@constCast(write.value), ordered_repair_index orelse sequence);
                    if (!internal_keys.isAssetReprocessReceiptKey(write.key)) continue;
                    const intent = @import("artifact_reprocess_intent.zig");
                    if (ordered_repair_index != null and intent.orderedRepairDigest(write.value) != null) {
                        staged_reprocess_sequence = ordered_repair_index.?;
                    } else {
                        try intent.stampReceipt(@constCast(write.value), sequence);
                        staged_reprocess_sequence = sequence;
                    }
                }
            }
            if (group_plan) |plan| {
                const overlay = &group_overlay;
                const table = try group_mutations.tableIdentity(overlay, S.ownerField(self, "core").*.identity_namespace.table_id, S.ownerField(self, "root_incarnation").*);
                for (effective_req.writes, group_changes) |write, maybe_changes| if (maybe_changes) |changes| try group_mutations.stagePrepared(overlay, plan, table, write.key, sequence, changes);
                for (effective_req.deletes) |document| {
                    if (isMetadataKey(document)) continue;
                    try overlay.stage(plan, table, document, sequence, null);
                }
            }
            if (group_overlay.effects.count() != 0) {
                const overlay = &group_overlay;
                var retained_deletes: usize = 0;
                for (write_buffers.delete_keys.items) |deleted| {
                    if (overlay.effects.getEntry(deleted)) |effect| if (effect.value_ptr.* != null) continue;
                    write_buffers.delete_keys.items[retained_deletes] = deleted;
                    retained_deletes += 1;
                }
                write_buffers.delete_keys.shrinkRetainingCapacity(retained_deletes);
                var effects = overlay.effects.iterator();
                while (effects.next()) |effect| {
                    if (effect.value_ptr.*) |value| try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = effect.key_ptr.*, .value = value }) else try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, effect.key_ptr.*);
                }
            }
            if (review_plan) |review| {
                // Plan strings live in the bounded transaction arena. KV list
                // storage uses the writer allocator, so copy only its entries.
                var review_writes: std.ArrayList(docstore_mod.KVPair) = .empty;
                try review.stage(group_alloc, &review_writes, sequence);
                try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, review_writes.items);
            }
            if (profile) |active_profile| active_profile.source_sequence = sequence;
            const identity_metadata_start_ns = monotonicTimeNs();
            const identity_live_before = if (write_buffers.identity_upsert_keys.items.len != 0 or effective_req.deletes.len != 0)
                (try doc_identity.fastStatsFromTxn(try batchProbe(&batch_probe, self))).live_ordinals
            else
                0;
            var used_trusted_identity_path = false;
            if (effective_req.deletes.len != 0) {
                self.clearBulkIngestIdentityAllNewLocked();
            }
            if (S.ownerField(self, "bulk_identity").*.enabled and
                effective_req.deletes.len == 0 and
                write_buffers.identity_upsert_keys.items.len > 0 and
                (assume_all_new_identity_upserts or identityUpsertStoreWritesAreNew(write_buffers.identity_upsert_write_indexes.items, overwritten_flags)))
            {
                used_trusted_identity_path = try doc_identity.appendBatchIdentityMetadataAllNewTrustedStateWithVisibilityDeletesForNamespaceAlloc(
                    S.ownerField(self, "alloc").*,
                    S.ownerField(self, "core").*.identity_namespace,
                    sequence,
                    &write_buffers.identity_writes,
                    &write_buffers.identity_visibility_deletes,
                    write_buffers.identity_upsert_keys.items,
                    &S.ownerField(self, "bulk_identity").*.trusted,
                );
                if (!used_trusted_identity_path) self.clearBulkIngestIdentityAllNewLocked();
            }
            if (!used_trusted_identity_path) {
                try doc_identity.appendBatchIdentityMetadataForNamespaceWithDeletesAlloc(
                    S.ownerField(self, "alloc").*,
                    S.ownerField(self, "core").*.store,
                    S.ownerField(self, "core").*.identity_namespace,
                    sequence,
                    &write_buffers.identity_writes,
                    &write_buffers.identity_visibility_deletes,
                    write_buffers.identity_upsert_keys.items,
                    effective_req.deletes,
                );
            }
            if (profile) |active_profile| {
                recordProfileNs(profile, &active_profile.identity_metadata_ns, identity_metadata_start_ns);
                active_profile.identity_metadata_writes += @intCast(write_buffers.identity_writes.items.len);
            }
            const pending_identity_visibility_summary = try doc_identity.visibilitySummaryFromWrites(write_buffers.identity_writes.items);
            // Plan once under the apply lock: counts, page state, and the durable
            // transition must agree on whether a delayed checkpoint has authority.
            const merge_existing_raw = if (req.merge_checkpoint != null) try merge_state_mod.loadRawAlloc(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store) else null;
            defer if (merge_existing_raw) |value| S.ownerField(self, "alloc").*.free(value);
            var merge_existing_state: ?merge_state_mod.State = if (merge_existing_raw) |value| try merge_state_mod.decodeAlloc(S.ownerField(self, "alloc").*, value) else null;
            defer if (merge_existing_state) |*state| state.deinit(S.ownerField(self, "alloc").*);
            var merge_plan: ?merge_state_mod.ApplyPlan = if (req.merge_checkpoint) |checkpoint| try merge_state_mod.planCheckpointApply(S.ownerField(self, "alloc").*, if (merge_existing_state) |*state| state else null, S.ownerField(self, "core").*.byteRange(), checkpoint) else null;
            defer if (merge_plan) |plan| plan.deinit(S.ownerField(self, "alloc").*);
            var coverage_rollback: ?@import("merge_guarded_rollback.zig").Page = null;
            defer if (coverage_rollback) |*rollback| rollback.deinit();
            if (merge_plan) |*plan| if (plan.applies_checkpoint and req.merge_checkpoint.?.kind == .rollback) {
                const prior = merge_existing_state orelse return error.InvalidMergeState;
                coverage_rollback = try @import("merge_guarded_rollback.zig").prepare(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, prior);
                if (coverage_rollback) |rollback| {
                    if (rollback.next != null) plan.state.phase = .rolling_back;
                } else if (prior.phase == .rolling_back) return error.InvalidMergeState;
            };
            // Staged identities are live only outside the mounted range.
            // Successor publication recomputes the authoritative union count.
            const merge_count_prepared = !timeline_merge and try @import("merge_cardinality.zig").prepare(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, effective_req, if (merge_plan) |plan| plan.applies_checkpoint else false, write_buffers.identity_upsert_keys.items, effective_req.deletes, identity_live_before, if (pending_identity_visibility_summary) |summary| summary.live_ordinals else identity_live_before, &write_buffers.identity_writes);
            if (!merge_count_prepared) if (pending_identity_visibility_summary) |summary| {
                try range_cardinality.appendIdentityTransitionAlloc(
                    S.ownerField(self, "alloc").*,
                    S.ownerField(self, "core").*.store,
                    S.ownerField(self, "core").*.byteRange(),
                    identity_live_before,
                    if (timeline_merge) identity_live_before else summary.live_ordinals,
                    &write_buffers.identity_writes,
                );
            };
            var next_table_catalog: ?table_catalog_mod.Catalog = null;
            var table_catalog_value: table_catalog_mod.Encoded = undefined;
            if (pending_identity_visibility_summary != null or merge_count_prepared) {
                var catalog = S.ownerField(self, "core").*.table_catalog;
                const previous = catalog;
                catalog.mode_initialized = true;
                if (S.ownerField(self, "core").*.schema) |table_schema| {
                    catalog.storage_mode = table_schema.storage_mode;
                    catalog.active_schema_version = table_schema.version;
                } else {
                    catalog.storage_mode = .document;
                    catalog.active_schema_version = 0;
                }
                // Persist only the empty/non-empty transition. Exact cardinality
                // is already transactional in the range-local counter. A split
                // intentionally retains foreign identities in the shared namespace.
                catalog.row_count = @intFromBool(try range_cardinality.afterIdentityTransition(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, write_buffers.identity_writes.items) != 0);
                catalog.reconciled = true;
                if (catalog.mode_initialized != previous.mode_initialized or
                    catalog.storage_mode != previous.storage_mode or
                    catalog.active_schema_version != previous.active_schema_version or
                    catalog.row_count != previous.row_count or
                    catalog.reconciled != previous.reconciled)
                {
                    catalog.generation +|= 1;
                    table_catalog_value = try catalog.encodeDurable();
                    next_table_catalog = catalog;
                }
            } else if (S.ownerField(self, "core").*.table_catalog.row_count == 0 and
                (user_changes or (!S.ownerField(self, "core").*.table_catalog.reconciled and (effective_req.writes.len != 0 or effective_req.deletes.len != 0))))
            {
                // An older/unreconciled owner can contain primary rows but lack a
                // visibility summary. Absence of a counter is not an empty-table
                // proof: a write proves presence, while a delete keeps it unknown
                // unless one bounded user-namespace probe proves the prior root
                // empty. Never grant empty-table CHECK/rewrite admission from zero
                // metadata on a populated root. A later explicit reconciliation
                // may clear this conservative presence bit after delete-only work.
                // The same key classification used for row-lock admission
                // distinguishes actual rows from internal activation/control
                // writes. A metadata write cannot prove user-row presence.
                // Older unreconciled roots still probe even for control-only
                // work; mixed metadata-write/user-delete work also probes.
                const has_user_data = user_writes or try storeHasUserDataBounded(S.ownerField(self, "core").*.store);
                if (has_user_data) {
                    var catalog = S.ownerField(self, "core").*.table_catalog;
                    catalog.mode_initialized = true;
                    catalog.storage_mode = if (S.ownerField(self, "core").*.schema) |table_schema| table_schema.storage_mode else .document;
                    catalog.active_schema_version = if (S.ownerField(self, "core").*.schema) |table_schema| table_schema.version else 0;
                    catalog.row_count = 1;
                    catalog.generation +|= 1;
                    table_catalog_value = try catalog.encodeDurable();
                    next_table_catalog = catalog;
                }
            }
            try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, write_buffers.identity_writes.items);
            if (next_table_catalog != null) try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                .key = table_catalog_mod.key,
                .value = table_catalog_value.slice(),
            });
            var context_graph_artifact_keys = std.ArrayListUnmanaged([]const u8).empty;
            defer context_graph_artifact_keys.deinit(S.ownerField(self, "alloc").*);
            for (changed_graph_artifact_keys.items) |key| try context_graph_artifact_keys.append(S.ownerField(self, "alloc").*, key);
            for (deleted_artifact_keys) |key| if (@import("../internal_keys.zig").isGraphEdgeArtifactKey(key)) try context_graph_artifact_keys.append(S.ownerField(self, "alloc").*, key);
            // Context-source dependencies: shadow updates, change notices,
            // and dependent cleanup commit atomically with the primary rows.
            try @import("context_dependency_db.zig").stageForBatch(
                S.ownerField(self, "alloc").*,
                S.ownerField(self, "core").*.store,
                S.ownerField(self, "core").*.index_manager,
                sequence,
                effective_req.writes,
                effective_req.deletes,
                effective_req.graph_writes,
                effective_req.graph_deletes,
                context_graph_artifact_keys.items,
                &write_buffers.store_writes,
                &owned_child_range_outbox_keys,
                &owned_child_range_outbox_values,
                &write_buffers.delete_keys,
                &write_buffers.owned_delete_keys,
            );
            try appendDocumentChildRangeOutboxWrites(
                S.ownerField(self, "alloc").*,
                sequence,
                remote_child_range_dispatches.items,
                effective_req.sync_level,
                &write_buffers.store_writes,
                &owned_child_range_outbox_keys,
                &owned_child_range_outbox_values,
            );
            const build_derived_start_ns = monotonicTimeNs();
            // Journal suppression (below, after inline-publication prepare)
            // reuses this in-memory record -- when available and still in
            // sync with `replay_payload` -- to encode the suppressed local
            // journal payload exactly once, instead of decoding the bytes
            // `encodeRecord` just produced only to re-encode them. Only the
            // `else blk:` branch below (the non-thin, non-group-source-
            // command path) ever builds one; inline publication requires
            // `materialized_derived_batch != null`, which only that branch
            // sets, so suppression never has anything to do on the other
            // two paths anyway. `record_matches_replay_payload` goes false
            // if the `transferred_group_changed`/`deleted` merge below
            // re-encodes `replay_payload` from a decoded copy instead of
            // this struct, so a later reuse attempt never reads a stale
            // hint/key set for what was actually journaled.
            var maybe_record: ?change_journal_mod.Record = null;
            defer if (maybe_record) |*r| change_journal_mod.deinitRecord(S.ownerField(self, "alloc").*, r);
            var record_matches_replay_payload = true;
            var replay_payload = if (opts.group_source_command != null)
                try change_journal_mod.encodeRecord(S.ownerField(self, "alloc").*, .{ .sequence = sequence, .changed_doc_keys = try group_staged.replayDocuments(group_alloc), .deleted_doc_keys = group_staged.deleted, .changed_artifact_keys = changed_graph_artifact_keys.items, .target_hints = &.{ .enrichment, .graph, .dense_vector, .sparse_vector } })
            else if (use_thin_replay_fast_path)
                try encodeThinReplayRecordPayload(
                    S.ownerField(self, "alloc").*,
                    effective_req,
                    extracted[0..workspace.extracted_initialized],
                    .{
                        .deleted = deleted_artifact_keys,
                        .changed = changed_graph_artifact_keys.items,
                        // Ordered publication queues the selected directory's
                        // members on promotion. A local seed is already final.
                        // Both paths must retire old names in this commit,
                        // before the old inventory and head disappear.
                        .unit_writes = if (carries_artifact_seeds and opts.ordered_apply_receipt == null) precomputed_generated.artifact_writes else &.{},
                        .unit_deletes = if (carries_artifact_seeds or seed_packet) precomputed_generated.artifact_delete_keys else &.{},
                    },
                    overwritten_flags,
                    derived_changed_flags,
                    sequence,
                    include_generated_enrichment_hint,
                    S.ownerField(self, "core").*.index_manager,
                    sync_targets,
                    S.ownerField(self, "local_execution").*.row_policy_table_name,
                )
            else blk: {
                materialized_derived_batch = try buildDerivedBatch(
                    preparation_alloc,
                    effective_req,
                    extracted[0..workspace.extracted_initialized],
                    materialized_deleted_artifact_keys.items,
                    changed_graph_artifact_keys.items,
                );
                for (materialized_derived_batch.?.overwritten_doc_keys) |key| preparation_alloc.free(@constCast(key));
                if (materialized_derived_batch.?.overwritten_doc_keys.len > 0) preparation_alloc.free(materialized_derived_batch.?.overwritten_doc_keys);
                materialized_derived_batch.?.overwritten_doc_keys = &.{};
                materialized_derived_batch.?.overwritten_doc_keys = try buildOverwrittenDocKeys(preparation_alloc, effective_req.writes, overwritten_flags);
                materialized_derived_batch.?.documents = try takeOwnedSlice(derived_types.DerivedDocument, preparation_alloc, materialized_derived_batch.?.documents, &precomputed_generated.documents);
                materialized_derived_batch.?.dense_embeddings = try takeOwnedSlice(derived_types.DerivedDenseEmbeddingWrite, preparation_alloc, materialized_derived_batch.?.dense_embeddings, &precomputed_generated.dense_embeddings);
                materialized_derived_batch.?.sparse_embeddings = try takeOwnedSlice(derived_types.DerivedSparseEmbeddingWrite, preparation_alloc, materialized_derived_batch.?.sparse_embeddings, &precomputed_generated.sparse_embeddings);
                materialized_derived_batch.?.generated_enrichment_refs = precomputed_generated.generated_enrichment_refs;
                precomputed_generated.generated_enrichment_refs = &.{};
                materialized_derived_batch.?.sequence = sequence;
                var record = try prepareDirectChangeRecord(&self.batchContext(), materialized_derived_batch.?, sequence, effective_req, S.ownerField(self, "local_execution").*.row_policy_table_name);
                // Ownership moves to the outer `maybe_record`/its top-level
                // `defer` immediately -- on any error after this point
                // (including from the rest of this block), that `defer`
                // still runs and frees it exactly once.
                maybe_record = record;
                if (precomputed_generated.pending_child_work and !journalRecordHasHint(record, .enrichment)) {
                    const hints = try S.ownerField(self, "alloc").*.alloc(change_journal_mod.TargetHint, record.target_hints.len + 1);
                    @memcpy(hints[0..record.target_hints.len], record.target_hints);
                    hints[record.target_hints.len] = .enrichment;
                    if (record.target_hints.len != 0) S.ownerField(self, "alloc").*.free(record.target_hints);
                    record.target_hints = hints;
                    maybe_record = record;
                }
                const payload = try change_journal_mod.encodeRecord(S.ownerField(self, "alloc").*, record);
                errdefer S.ownerField(self, "alloc").*.free(payload);
                if (preparation.write_plan == null or preparation.write_plan.?.plan().has_text_consumers or splitShadowRequiresMaterializedDerivedBatch(self))
                    try attachPreparedUpsertDocumentProjections(preparation_alloc, &materialized_derived_batch.?, effective_req, extracted[0..workspace.extracted_initialized]);

                const collect_sync_targets_start_ns = monotonicTimeNs();
                sync_targets.* = try collectManagedSyncTargetsForRecordWithBatch(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.index_manager, record, materialized_derived_batch.?);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.collect_sync_targets_ns, collect_sync_targets_start_ns);
                break :blk payload;
            };
            defer S.ownerField(self, "alloc").*.free(replay_payload);
            sync_targets.restore_staging = opts.restore_staging != null;
            if (transferred_group_changed.items.len != 0 or transferred_group_deleted.items.len != 0) {
                var decoded = try change_journal_mod.decodeRecord(group_alloc, replay_payload);
                defer decoded.deinit();
                var changed: std.ArrayList([]const u8) = .empty;
                try changed.appendSlice(group_alloc, decoded.record.changed_doc_keys);
                try changed.appendSlice(group_alloc, transferred_group_changed.items);
                // Imported private tombstones need the same producer retirement
                // replay as locally retired units.
                try changed.appendSlice(group_alloc, transferred_group_deleted.items);
                var deleted: std.ArrayList([]const u8) = .empty;
                try deleted.appendSlice(group_alloc, decoded.record.deleted_doc_keys);
                try deleted.appendSlice(group_alloc, transferred_group_deleted.items);
                var hints: std.ArrayList(change_journal_mod.TargetHint) = .empty;
                try hints.appendSlice(group_alloc, decoded.record.target_hints);
                if (std.mem.indexOfScalar(change_journal_mod.TargetHint, hints.items, .enrichment) == null) try hints.append(group_alloc, .enrichment);
                var record = decoded.record;
                record.changed_doc_keys = changed.items;
                record.deleted_doc_keys = deleted.items;
                record.target_hints = hints.items;
                const encoded = try change_journal_mod.encodeRecord(S.ownerField(self, "alloc").*, record);
                S.ownerField(self, "alloc").*.free(replay_payload);
                replay_payload = encoded;
                // `replay_payload` now reflects `decoded.record` (this
                // transfer merge's own group_alloc-backed copy), not
                // `maybe_record` (still the pre-merge, alloc-owned
                // original) -- never reuse it for the suppressed re-encode
                // below; fall back to its own decode of these new bytes
                // instead, same as before this change.
                record_matches_replay_payload = false;
            }
            // A copied row is outside the serving range. Replaying it here
            // could advance an index cursor without indexing the document.
            // The successor publishes the verified keys with the new bounds.
            // Scrub deletes still clear obsolete entries from prior ranges.
            const append_derived_replay = !hidden_merge_rows and
                !opts.suppress_derived_replay_append and !elide_semantic_noop_replay;
            if (append_derived_replay) {
                try appendSourceRevisionWritesForEffects(
                    S.ownerField(self, "alloc").*,
                    sequence,
                    &write_buffers.store_writes,
                    write_buffers.delete_keys.items,
                    &.{},
                    &.{},
                    &write_buffers.owned_store_keys,
                    &write_buffers.owned_store_values,
                );
            }
            var durable_replication_batch_payload: ?[]u8 = null;
            var durable_replication_replay_payload: ?[]u8 = null;
            var durable_replication_batch_outbox_key: ?[]const u8 = null;
            var durable_replication_replay_outbox_key: ?[]const u8 = null;
            if (!opts.bypass_replication_write_gate and (opts.transaction_resolution == null or scoped_replication)) {
                if (S.ownerField(self, "local_execution").*.replication_async_batch_mirror) |mirror| if (scoped_replication or replicationMirrorRequiresDurableOutbox(mirror)) {
                    const from_lsn = mirror.publisher.nextLsn();
                    const pending = try write_buffers.stageBatchEnvelope(mirror, from_lsn, &preencoded_replication_batch_payload);
                    const outbox = pending.value;
                    const outbox_key = try durableReplicationOutboxKeyAlloc(
                        S.ownerField(self, "alloc").*,
                        if (scoped_replication) .restore_batch else .batch,
                        from_lsn,
                        S.ownerField(self, "core").*.root_generation,
                        pending.payload,
                    );
                    var outbox_key_owned = true;
                    errdefer if (outbox_key_owned) S.ownerField(self, "alloc").*.free(outbox_key);
                    try write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, outbox_key);
                    outbox_key_owned = false;
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = outbox_key, .value = outbox });
                    durable_replication_batch_payload = pending.payload;
                    durable_replication_batch_outbox_key = outbox_key;
                };
                if (append_derived_replay and !scoped_replication) if (S.ownerField(self, "local_execution").*.replication_async_effect_mirror) |mirror| if (replicationMirrorRequiresDurableOutbox(mirror)) {
                    const from_lsn = mirror.publisher.nextLsn();
                    const pending = try write_buffers.stageReplayEnvelope(mirror, from_lsn, replay_payload);
                    const outbox = pending.value;
                    const outbox_key = try durableReplicationOutboxKeyAlloc(
                        S.ownerField(self, "alloc").*,
                        .replay,
                        from_lsn,
                        S.ownerField(self, "core").*.root_generation,
                        pending.payload,
                    );
                    var outbox_key_owned = true;
                    errdefer if (outbox_key_owned) S.ownerField(self, "alloc").*.free(outbox_key);
                    try write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, outbox_key);
                    outbox_key_owned = false;
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = outbox_key, .value = outbox });
                    durable_replication_replay_payload = pending.payload;
                    durable_replication_replay_outbox_key = outbox_key;
                };
            }
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.build_derived_ns, build_derived_start_ns);

            types.write_stall_trace.phase(stall_batch, "store_prepare");
            const store_write_start_ns = monotonicTimeNs();
            if (opts.row_policy_lease) |lease| try lease.checkAt(@intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            var store_batch_options: backend_types.BatchOptions = if (opts.store_batch_options.mode != .default)
                opts.store_batch_options
            else if (self.bulkSessionActive())
                .{ .mode = .bulk_ingest, .defer_commit_flush = true }
            else
                .{};
            if (req.split_replication != null or req.merge_replication != null)
                store_batch_options.capture_committed_rows = false;
            var replication_applied_lsn_value_buf: [replication_applied_lsn_value_len]u8 = undefined;
            if (opts.replication_applied_lsn_marker) |lsn| {
                if (lsn != 0) {
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, replicationAppliedSequenceWrite(lsn, &replication_applied_lsn_value_buf));
                }
            }
            // Commit the original identity with rows, replay cursor and outbox.
            // Both buffers remain live until the primary ticket is consumed.
            var client_marker: @import("apply_receipts.zig").ClientMarker = .{};
            if (opts.client_receipt) |client| {
                const marker = try client_marker.bindCommit(client, durable_replication_batch_outbox_key, durable_replication_replay_outbox_key);
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, marker);
            }
            // Transaction completion owns its own idempotency boundary.
            // Ordinary mutations include the range head in the row commit.
            const ordered_apply_receipt_write: ?docstore_mod.KVPair = if (ordered_writes.len != 0) ordered_writes[0] else null;
            if (opts.transaction_resolution == null and ordered_writes.len != 0)
                try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, ordered_writes);
            var split_range_value: ?[]u8 = null;
            defer if (split_range_value) |value| S.ownerField(self, "alloc").*.free(value);
            var integrity_coverage_value: ?[]u8 = null;
            defer if (integrity_coverage_value) |value| S.ownerField(self, "alloc").*.free(value);
            var merge_range_value: ?[]u8 = null;
            defer if (merge_range_value) |value| S.ownerField(self, "alloc").*.free(value);
            var merge_state_value = std.ArrayListUnmanaged(u8).empty;
            defer merge_state_value.deinit(S.ownerField(self, "alloc").*);
            // Row effects, continuation and ordered receipt must survive or
            // roll back as one primary batch, including a lost acknowledgment.
            if (timeline_cursor) |value| try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                .key = @import("merge_contract.zig").TimelineCopy.key,
                .value = value,
            });
            if (merge_page_value) |value| try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = @import("merge_page_contract.zig").key, .value = value });
            var ordered_artifact_value: ?[]u8 = null;
            defer if (ordered_artifact_value) |value| S.ownerField(self, "alloc").*.free(value);
            if (req.artifact_catalog) |command| {
                if (command.dag_activations != null) return error.InvalidArtifactCatalogCommand;
                const entry = opts.ordered_apply_receipt orelse return error.InvalidArtifactCatalogCommand;
                var read = try S.ownerField(self, "core").*.store.beginReadTxn();
                defer read.abort();
                if (!std.mem.eql(u8, &command.namespace, &@import("online_source_contract.zig").namespaceBytes(S.ownerField(self, "core").*.identity_namespace))) return error.IdentityNamespaceMismatch;
                if (!std.mem.eql(u8, &command.binding.digest, &(try @import("artifact_inventory.zig").local(&read)).digest)) return error.ArtifactCatalogDrift;
                ordered_artifact_value = try @import("artifact_inventory.zig").prepareOrdered(S.ownerField(self, "alloc").*, &read, command, entry.index);
                if (ordered_artifact_value) |value| try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = @import("artifact_inventory.zig").ordered_key, .value = value });
                if (try @import("artifact_reconcile_intent.zig").validateCompletion(S.ownerField(self, "alloc").*, &read, command, entry.index)) try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, @import("artifact_reconcile_intent.zig").key);
                try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, @import("artifact_reconcile_intent.zig").resolver_cursor_key);
            }
            const history = @import("../committed_history.zig");
            var merge_history_key: history.MergeCut.Key = undefined;
            var merge_history_cut: [history.MergeCut.encoded_size]u8 = undefined;
            if (req.merge_source_transition) |transition| {
                if (transition.kind == .finalize and opts.ordered_apply_receipt != null) {
                    const receipt = opts.ordered_apply_receipt.?;
                    const core = S.ownerField(self, "core").*;
                    const namespace = @import("online_source_contract.zig").namespaceBytes(core.identity_namespace);
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = history.MergeCut.admission_fence_key, .value = "1" });
                    var read = try core.store.beginReadTxn();
                    defer read.abort();
                    if (try history.MergeCut.load(&read, transition.transition_id)) |previous| {
                        if (!std.mem.eql(u8, &previous.namespace, &namespace) or previous.receiver_group != transition.receiver_group_id)
                            return error.HistoryResynchronizationRequired;
                    } else if (try history.load(&read)) |frontier| {
                        if (!std.mem.eql(u8, &frontier.namespace, &namespace)) return error.HistoryResynchronizationRequired;
                        merge_history_key = history.MergeCut.key(transition.transition_id);
                        merge_history_cut = (history.MergeCut{
                            .namespace = namespace,
                            .transition = transition.transition_id,
                            .receiver_group = transition.receiver_group_id,
                            .term = receipt.term,
                            .index = receipt.index,
                            .latest = frontier.latest,
                            .reclaimed = frontier.reclaimed,
                            .root_generation = core.root_generation,
                            .reserved_bytes = frontier.reserved_bytes,
                        }).encode();
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = &merge_history_key, .value = &merge_history_cut });
                    }
                }
            }
            var split_history_seed: ?history.SplitJournalSeed = null;
            var split_history_namespace: history.frame.Namespace = undefined;
            var split_history_origin: [history.SplitOrigin.encoded_size]u8 = undefined;
            var split_sequence_buf: [8]u8 = undefined;
            var split_marker_buf: [4 * @sizeOf(u64) + 1]u8 = undefined;
            var split_dag: ?[]u8 = null;
            defer if (split_dag) |bytes| S.ownerField(self, "alloc").*.free(bytes);
            var persisted_range: ?types.ByteRange = null;
            var persisted_range_start_owned: ?[]u8 = null;
            defer if (persisted_range_start_owned) |value| S.ownerField(self, "alloc").*.free(value);
            var persisted_range_end_owned: ?[]u8 = null;
            defer if (persisted_range_end_owned) |value| S.ownerField(self, "alloc").*.free(value);
            if (req.split_replication) |replication| {
                if (replication.operation == .dag_checkpoint) {
                    if (opts.ordered_apply_receipt == null) return error.InvalidBatchRequest;
                    try replication.validateDagCheckpoint(req.split_checkpoint);
                    const a = S.ownerField(self, "alloc").*;
                    split_dag = try std.json.Stringify.valueAlloc(a, replication, .{ .emit_strings_as_arrays = true });
                    if (split_dag.?.len > types.SplitReplicationContext.max_dag_bytes) return error.GraphConstraintCapacity;
                    try write_buffers.store_writes.append(a, .{ .key = range_state_mod.split_dag_key, .value = split_dag.? });
                }
                if (replication.operation == .delta) {
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                        .key = range_state_mod.split_delta_final_seq_key,
                        .value = range_state_mod.encodeSplitDeltaFinalSeq(replication.sequence, &split_sequence_buf),
                    });
                }
            }
            if (req.split_checkpoint) |checkpoint| {
                if (checkpoint.history_policy) |policy| {
                    if (checkpoint.kind != .destination_complete or opts.ordered_apply_receipt == null)
                        return error.InvalidHistoryAdmission;
                    var read = try S.ownerField(self, "core").*.store.beginReadTxn();
                    defer read.abort();
                    const namespace = @import("online_source_contract.zig").namespaceBytes(S.ownerField(self, "core").*.identity_namespace);
                    const origin: history.SplitOrigin = .{
                        .transition = checkpoint.transition_id,
                        .attempt = checkpoint.attempt_epoch,
                        .predecessor_group = checkpoint.source_group_id,
                        .successor_group = checkpoint.destination_group_id,
                    };
                    if (!origin.valid()) return error.InvalidHistoryAdmission;
                    split_history_seed = try history.SplitJournalSeed.prepare(&read, policy, namespace);
                    if (split_history_seed == null) try origin.require(&read);
                    if (split_history_seed != null) {
                        if (try doc_identity.loadNamespaceTxn(&read)) |persisted| {
                            if (!persisted.eql(S.ownerField(self, "core").*.identity_namespace)) return error.HistoryResynchronizationRequired;
                        } else {
                            split_history_namespace = namespace;
                            try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = &internal_keys.identity_namespace_key, .value = &split_history_namespace });
                            try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = &internal_keys.identity_live_directory_manifest_key, .value = internal_keys.identity_live_directory_manifest_value });
                        }
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = history.state_key, .value = &split_history_seed.?.state });
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = history.policy_key, .value = &split_history_seed.?.policy });
                        split_history_origin = origin.encode();
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = history.SplitOrigin.key, .value = &split_history_origin });
                    }
                }
                if (coordinated_handoff and checkpoint.kind == .destination_complete) {
                    const raw_catalog = (try S.ownerField(self, "core").*.getStoreValue(S.ownerField(self, "alloc").*, @import("relational/integrity/catalog.zig").key)) orelse return error.IntegrityCatalogChanged;
                    defer S.ownerField(self, "alloc").*.free(raw_catalog);
                    integrity_coverage_value = try @import("relational/integrity/handoff.zig").coverageForRange(S.ownerField(self, "alloc").*, raw_catalog, S.ownerField(self, "core").*.identity_namespace, .{ .start = checkpoint.range_start, .end = checkpoint.range_end });
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = @import("relational/integrity/activation.zig").key, .value = integrity_coverage_value.? });
                }
                if (checkpoint.kind != .source_ack) {
                    persisted_range = .{ .start = checkpoint.range_start, .end = checkpoint.range_end };
                    persisted_range_start_owned = try S.ownerField(self, "alloc").*.dupe(u8, checkpoint.range_start);
                    persisted_range_end_owned = try S.ownerField(self, "alloc").*.dupe(u8, checkpoint.range_end);
                    split_range_value = try range_state_mod.encodeRangeAlloc(S.ownerField(self, "alloc").*, persisted_range.?);
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                        .key = range_state_mod.range_key,
                        .value = split_range_value.?,
                    });
                }
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                    .key = range_state_mod.split_delta_final_seq_key,
                    .value = range_state_mod.encodeSplitDeltaFinalSeq(checkpoint.delta_sequence, &split_sequence_buf),
                });
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                    .key = range_state_mod.split_bootstrap_marker_key,
                    .value = range_state_mod.encodeSplitBootstrapRecord(.{
                        .transition_id = checkpoint.transition_id,
                        .attempt_epoch = checkpoint.attempt_epoch,
                        .source_group_id = checkpoint.source_group_id,
                        .destination_group_id = checkpoint.destination_group_id,
                        .bootstrap_complete = checkpoint.kind == .destination_complete,
                    }, split_dag != null, &split_marker_buf),
                });
            }
            if (req.merge_checkpoint) |checkpoint| {
                if (checkpoint.receiver_identity_reassignment_namespace) |namespace| {
                    if (!checkpoint.allow_doc_identity_reassignment or
                        !S.ownerField(self, "core").*.identity_namespace.eql(namespace))
                        return error.DocIdentityNamespaceMismatch;
                } else if (checkpoint.allow_doc_identity_reassignment) {
                    return error.InvalidBatchRequest;
                }
                const plan = merge_plan.?;
                const pages = @import("merge_page_contract.zig");
                if ((checkpoint.page_source != null) != (checkpoint.page_receiver_namespace != null) or
                    (checkpoint.page_source != null and checkpoint.kind != .begin_copy and !(checkpoint.kind == .accept and (checkpoint.page_source.?.integrity != null or checkpoint.page_source.?.artifact_catalog != null)))) return error.InvalidMergeCheckpoint;
                const page_raw = try S.ownerField(self, "core").*.getStoreValue(S.ownerField(self, "alloc").*, pages.key);
                defer if (page_raw) |value| S.ownerField(self, "alloc").*.free(value);
                var page_progress = if (page_raw) |value| try pages.decode(S.ownerField(self, "alloc").*, value) else null;
                defer if (page_progress) |*value| value.deinit();
                const page_plan = try pages.checkpointPlan(merge_existing_state, plan.state, checkpoint, if (page_progress) |value| value.value else null);
                const has_dag_source = if (checkpoint.page_source) |source| source.dag_enrollment != null else false;
                const has_dag_progress = if (page_progress) |value| value.value.source.dag_enrollment != null else false;
                if (has_dag_source or has_dag_progress) {
                    // Checking for pending DAG activation needs a cursor.
                    // The apply lock keeps this read at the checkpoint cut.
                    var dag_read = try S.ownerField(self, "core").*.store.beginReadTxn();
                    defer dag_read.abort();
                    try pages.requireDagCheckpoint(S.ownerField(self, "alloc").*, &dag_read, checkpoint, if (page_progress) |value| value.value else null, S.ownerField(self, "core").*.identity_namespace, .materialized);
                }
                switch (page_plan) {
                    .unchanged => {},
                    .clear => {
                        try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, pages.key);
                        try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, @import("merge_artifact_catalog.zig").key);
                    },
                    .bind => |progress| {
                        if (!progress.receiver_namespace.eql(S.ownerField(self, "core").*.identity_namespace)) return error.DocIdentityNamespaceMismatch;
                        merge_page_value = try pages.encode(S.ownerField(self, "alloc").*, progress);
                        try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = pages.key, .value = merge_page_value.? });
                        merge_source_catalog_value = try @import("merge_artifact_catalog.zig").encode(S.ownerField(self, "alloc").*, checkpoint, progress);
                        if (merge_source_catalog_value) |value| {
                            try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = @import("merge_artifact_catalog.zig").key, .value = value });
                        } else try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, @import("merge_artifact_catalog.zig").key);
                    },
                }
                if (page_plan != .unchanged) {
                    const chunks = @import("merge_page_chunks.zig");
                    const manifest = S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, chunks.manifest_key) catch |err| switch (err) {
                        error.NotFound => null,
                        else => return err,
                    };
                    defer if (manifest) |value| S.ownerField(self, "alloc").*.free(value);
                    if (manifest) |value| {
                        const count = try chunks.slotCount(value);
                        for (0..count) |i| {
                            const slot_key = try chunks.slotKey(S.ownerField(self, "alloc").*, @intCast(i));
                            write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, slot_key) catch |err| {
                                S.ownerField(self, "alloc").*.free(slot_key);
                                return err;
                            };
                            try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, slot_key);
                        }
                        try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, chunks.manifest_key);
                    }
                }
                persisted_range = plan.range;
                persisted_range_start_owned = try S.ownerField(self, "alloc").*.dupe(u8, plan.range.start);
                persisted_range_end_owned = try S.ownerField(self, "alloc").*.dupe(u8, plan.range.end);
                merge_range_value = try range_state_mod.encodeRangeAlloc(S.ownerField(self, "alloc").*, plan.range);
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                    .key = range_state_mod.range_key,
                    .value = merge_range_value.?,
                });
                try merge_state_mod.encode(&merge_state_value, S.ownerField(self, "alloc").*, plan.state);
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{
                    .key = merge_state_mod.key,
                    .value = merge_state_value.items,
                });
                try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, merge_state_mod.legacy_key);
                const shadow = @import("online_integrity_shadow.zig");
                if (plan.applies_checkpoint and (checkpoint.kind == .begin_copy or (checkpoint.kind == .accept and plan.state.copy_attempt.sequence == 0)) and plan.state.phase == .accepting and checkpoint.page_source != null and checkpoint.page_source.?.integrity != null) {
                    const shadow_state = try std.json.Stringify.valueAlloc(S.ownerField(self, "alloc").*, shadow.State{ .source = checkpoint.page_source.?, .context = .{ .transition_id = checkpoint.transition_id, .donor_group_id = checkpoint.donor_group_id, .receiver_group_id = checkpoint.receiver_group_id, .identity_namespace = S.ownerField(self, "core").*.identity_namespace, .copy_attempt = checkpoint.copy_attempt } }, .{});
                    try write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, shadow_state);
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = shadow.key, .value = shadow_state });
                    const serving_range = try range_state_mod.encodeRangeAlloc(S.ownerField(self, "alloc").*, plan.state.receiver_base_range);
                    try write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, serving_range);
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = shadow.range_key, .value = serving_range });
                }
                if (plan.applies_checkpoint and coordinated_handoff and (checkpoint.kind == .finalize or checkpoint.kind == .rollback)) {
                    // Keep one bounded exact-source terminal receipt for lost
                    // checkpoint responses. A new transition replaces it; only
                    // the serving-range override controls live shadow admission.
                    try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, shadow.range_key);
                }
                if (plan.applies_checkpoint and coordinated_handoff and (checkpoint.kind == .finalize or checkpoint.kind == .rollback)) {
                    const catalog = @import("relational/integrity/catalog.zig");
                    const raw_catalog = try S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, catalog.key);
                    defer S.ownerField(self, "alloc").*.free(raw_catalog);
                    const coverage = try @import("relational/integrity/handoff.zig").coverageForRange(S.ownerField(self, "alloc").*, raw_catalog, S.ownerField(self, "core").*.identity_namespace, plan.range);
                    try write_buffers.owned_store_values.append(S.ownerField(self, "alloc").*, coverage);
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = @import("relational/integrity/activation.zig").key, .value = coverage });
                }
            }
            if (persisted_range) |range| try S.ownerField(self, "core").*.index_manager.validateRangeTransition(range);
            try appendDenseArtifactCounterMutations(
                S.ownerField(self, "alloc").*,
                S.ownerField(self, "core").*.store,
                S.ownerField(self, "core").*.index_manager,
                &write_buffers.store_writes,
                write_buffers.delete_keys.items,
                &write_buffers.owned_store_keys,
                &write_buffers.owned_store_values,
            );
            // Synchronous enrichment is the producer for every request it consumes.
            // Commit its terminal coverage decisions in the same backend batch as
            // the source document, artifacts, and replay append. This makes
            // `.full_index` an exact coverage fence and leaves asynchronous replay
            // responsible only for requests retained in generated_enrichment_refs.
            // Local producer receipts are fenced by the latest primary mutation,
            // not by the immutable document identity. Stamp in the primary batch.
            std.mem.writeInt(u64, &write_buffers.source_revision, sequence, .little);
            if (S.ownerField(self, "core").*.hasGeneratedEnrichmentTargets() and !try orderedCoverageActive(S.ownerField(self, "core").*.store)) {
                const readiness = @import("artifact_producer_readiness.zig");
                for (write_buffers.identity_upsert_keys.items, write_buffers.identity_upsert_write_indexes.items) |document, write_index| {
                    // An identical logical row creates no producer replay debt.
                    if (!derived_changed_flags[write_index]) continue;
                    const key = try readiness.localPrimaryRevisionKeyAlloc(S.ownerField(self, "alloc").*, document);
                    write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, key) catch |err| {
                        S.ownerField(self, "alloc").*.free(key);
                        return err;
                    };
                    try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = key, .value = &write_buffers.source_revision });
                }
                for (effective_req.deletes) |document| {
                    const key = try readiness.localPrimaryRevisionKeyAlloc(S.ownerField(self, "alloc").*, document);
                    write_buffers.owned_store_keys.append(S.ownerField(self, "alloc").*, key) catch |err| {
                        S.ownerField(self, "alloc").*.free(key);
                        return err;
                    };
                    try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, key);
                }
            }
            try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, opts.extra_store_writes);
            try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, native_atomic_effects.writes);
            try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, opts.outcome_marker_writes);
            if (req.merge_page) |page| if (page.integrity.len != 0) {
                // Private page shape, exact generation/ownership and replay cursor
                // have been checked under this same apply fence. The physical
                // shadow records commit with primary/index effects and receipt.
                if (!coordinated_handoff) return error.CoordinatedConstraintTopologyUnsupported;
                const catalog_mod = @import("relational/integrity/catalog.zig");
                const raw = try S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, catalog_mod.key);
                defer S.ownerField(self, "alloc").*.free(raw);
                var compiled = try catalog_mod.decode(S.ownerField(self, "alloc").*, raw);
                defer compiled.deinit();
                for (page.integrity) |effect| {
                    const address = (try @import("relational/integrity/contract.zig").parseKey(effect.key)).address;
                    if (page.phase != .cleanup_integrity and compiled.findGeneration(address.generation) == null) return error.IntegrityCatalogChanged;
                    if (effect.value) |value| try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = effect.key, .value = value }) else try write_buffers.delete_keys.append(S.ownerField(self, "alloc").*, effect.key);
                }
            };
            if (req.merge_page) |page| for (page.provenance_effects) |effect| {
                // Inert source evidence commits with the page cursor, never with
                // donor receipt or authority records. Adoption is a separate
                // receiver-local validation and transaction.
                try write_buffers.store_writes.append(S.ownerField(self, "alloc").*, .{ .key = effect.key, .value = effect.value orelse return error.InvalidMergePage });
            };
            try write_buffers.delete_keys.appendSlice(S.ownerField(self, "alloc").*, opts.extra_store_deletes);
            try write_buffers.delete_keys.appendSlice(S.ownerField(self, "alloc").*, native_atomic_effects.deletes);
            if (index_stage) |*stage| {
                const effects = try stage.seal();
                if (opts.transaction_resolution == null and !live_replication_apply and !scoped_restore_replication_apply) {
                    var forward_keys = std.ArrayListUnmanaged([]const u8).empty;
                    defer forward_keys.deinit(S.ownerField(self, "alloc").*);
                    for (effects.writes) |effect| if (relational_index_records.isForwardKey(effect.key))
                        try forward_keys.append(S.ownerField(self, "alloc").*, effect.key);
                    for (effects.deletes) |key| if (relational_index_records.isForwardKey(key))
                        try forward_keys.append(S.ownerField(self, "alloc").*, key);
                    if (forward_keys.items.len != 0) {
                        var manager = try S.ownerField(self, "core").*.initTxnManager();
                        defer manager.deinit();
                        try manager.checkIndexForwardWriteConflicts(forward_keys.items);
                    }
                }
                try write_buffers.store_writes.appendSlice(S.ownerField(self, "alloc").*, effects.writes);
                try write_buffers.delete_keys.appendSlice(S.ownerField(self, "alloc").*, effects.deletes);
            }
            try write_buffers.delete_keys.appendSlice(S.ownerField(self, "alloc").*, write_buffers.identity_visibility_deletes.items);
            try S.ownerField(self, "core").*.shard_manager.validateSplitMetadata(write_buffers.store_writes.items, write_buffers.delete_keys.items);

            if (opts.dag_source_preview) |preview| {
                const resolution = opts.transaction_resolution.?;
                var preview_guard = try write_buffers.stageCoverage(S.ownerField(self, "core").*, precomputed_generated.coverage_outcomes);
                defer preview_guard.release();
                const source = try S.ownerField(self, "core").*.store.previewDagSourceImage(
                    preview.scratch,
                    resolution.txn_id,
                    write_buffers.store_writes.items,
                    write_buffers.delete_keys.items,
                    preview.budget,
                );
                var manager = try S.ownerField(self, "core").*.initTxnManager();
                defer manager.deinit();
                try manager.commitDagSourceSeal(source, resolution.expected_intent_revision, preview.owner, null, &.{}, .{ .markers = dag_seal_writes });
                preview.result.* = source;
                return;
            }

            // A synchronous hot-standby append can fail after the local transaction commit.
            // Persist the exact committed payloads in the same backend batch so an
            // idempotent resolve retry can finish mirroring without reconstructing
            // data from already-deleted intents.
            var transaction_replication_batch_payload: ?[]const u8 = null;
            var transaction_replication_replay_payload: ?[]const u8 = null;
            if (opts.transaction_resolution) |resolution| if (!opts.bypass_replication_write_gate and !scoped_replication) {
                if (S.ownerField(self, "local_execution").*.replication_async_batch_mirror) |mirror| if (replicationMirrorSyncEnabled(mirror)) {
                    const pending = try write_buffers.stageBatchEnvelope(mirror, mirror.publisher.nextLsn(), &preencoded_replication_batch_payload);
                    const key = transactions_mod.makeTransactionReplicationBatchOutboxKey(resolution.txn_id);
                    transaction_replication_batch_payload = try write_buffers.stageTransactionMirror(&key, pending);
                };
                if (append_derived_replay) if (S.ownerField(self, "local_execution").*.replication_async_effect_mirror) |mirror| if (replicationMirrorSyncEnabled(mirror)) {
                    const pending = try write_buffers.stageReplayEnvelope(mirror, mirror.publisher.nextLsn(), replay_payload);
                    const key = transactions_mod.makeTransactionReplicationReplayOutboxKey(resolution.txn_id);
                    transaction_replication_replay_payload = try write_buffers.stageTransactionMirror(&key, pending);
                };
            };
            // Mutable: the journal-suppression block below (after every
            // inline publication has resolved which indexes it actually
            // serviced) may repoint `.payload` at a hint-filtered re-
            // encoding for the LOCAL journal write only. `replay_payload`
            // itself is never touched -- it already fed the full-hint
            // bytes to the replication-mirror outbox above, and a
            // replica's own inline-publication state is independent of
            // this node's, so replication must keep every hint.
            var replay_append: ?docstore_mod.DocStore.ReplayAppend = if (append_derived_replay)
                .{
                    .sequence = sequence,
                    .payload = replay_payload,
                }
            else
                null;
            var suppressed_replay_payload: ?[]u8 = null;
            defer if (suppressed_replay_payload) |payload| S.ownerField(self, "alloc").*.free(payload);
            // This is the final fallible replay-retention boundary. It is an
            // immediate node-wide reservation: no reclamation, disk I/O, or wait
            // occurs while the apply fence is held. A hard-limit failure is
            // returned before the primary mutation and replay intent commit.
            const backlog_admission_start_ns = monotonicTimeNs();
            var backlog_admission = if (append_derived_replay)
                try S.ownerField(self, "executor").*.admitBacklogBytes(@intCast(replay_payload.len))
            else
                derived_executor_mod.BacklogAdmission{};
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.backlog_admission_ns, backlog_admission_start_ns);
            defer backlog_admission.cancel();
            // Direct admissions may have spent time preparing derived effects.
            // Recheck the original signed statement deadline at the irreversible
            // primary commit boundary; Raft replay leases have no wall-time limit.
            if (opts.row_policy_lease) |lease| try lease.checkAt(@intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            const authored_root = blk: {
                if (retain_external) break :blk S.ownerField(self, "root_incarnation").*;
                if (S.ownerField(self, "root_incarnation").* == 0 or write_buffers.explicit_embedding_artifact_writes.items.len == 0) break :blk 0;
                var probe = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer probe.abort();
                if (try @import("artifact_publication.zig").authority(&probe) == null) break :blk 0;
                break :blk S.ownerField(self, "root_incarnation").*;
            };
            var authored_acceptance = try @import("artifact_authored_acceptance.zig").Prepared.init(
                S.ownerField(self, "alloc").*,
                authored_root,
                write_buffers.explicit_embedding_artifact_writes.items,
                write_buffers.store_writes.items,
            );
            defer authored_acceptance.deinit();
            if (retain_external) try authored_acceptance.retainExternal(
                S.ownerField(self, "alloc").*,
                try batchProbe(&batch_probe, self),
                external_names,
                effective_req.writes,
                overwritten_flags,
                write_buffers.explicit_embedding_artifact_writes.items,
                write_buffers.store_writes.items,
                write_buffers.delete_keys.items,
            );
            // Ordinary ingress may omit an authored receipt when the batch
            // lacks a complete source postimage. An ordered copy cannot move
            // the durable cursor past any such vector. Its page and rows have
            // already rejected duplicate keys and excluded historical bytes.
            if (timeline_merge and authored_root != 0 and
                authored_acceptance.vectors.len != write_buffers.explicit_embedding_artifact_writes.items.len)
                return error.InvalidMergePage;
            if (@import("builtin").mode == .debug and write_buffers.explicit_embedding_artifact_writes.items.len != 0 and types.write_stall_trace.enabled()) {
                std.log.debug("authored vector preparation shard={d} bound={} direct={d} accepted={d} resolution={} ordered={} transfer={}", .{
                    S.ownerField(self, "core").*.identity_namespace.shard_id,   authored_root != 0,
                    write_buffers.explicit_embedding_artifact_writes.items.len, authored_acceptance.vectors.len,
                    opts.transaction_resolution != null,                        opts.ordered_apply_receipt != null,
                    req.merge_page != null,
                });
            }
            // Publish eligible text segments and their seals with the primary
            // write. Other targets remain in the ordered replay journal.
            // Sized independently of `commit_participant.List.max_participants`:
            // that constant bounds the TOTAL number of contributors one write's
            // commit may carry (authored_acceptance + inline text + inline
            // dense + inline sparse + inline graph, ...); this array bounds only
            // how many SIMULTANEOUS inline text publications one write may
            // attempt (a write touching more than `max_inline_text_publications`
            // managed full_text indexes still acks correctly -- the excess
            // indexes simply fall through to the existing worker-driven catch-up
            // path below, same as any other `prepareInlineTextPublication`
            // failure). Conflating the two used to mean raising the shared
            // commit-participant capacity for dense/sparse/graph would have
            // silently also raised how many text publications this function
            // attempts inline, with no review of whether that's still safe.
            const max_inline_text_publications = 4;
            var inline_text_publications: [max_inline_text_publications]?*InlineTextPublication = @splat(null);
            // install() clears preparation slots. Retain the handled names
            // independently to suppress only targets published inline.
            // Each entry is this function's OWN duplicate of the index name
            // (see the capture site below), never an alias into
            // `sync_targets.full_text_indexes`: the "filter
            // `sync_targets.full_text_indexes` once" block further down
            // frees every handled original entry as soon as it builds the
            // filtered array, which runs well before the `install` loop
            // at the bottom of this function reads `inline_text_handled_names`
            // to call `advanceAppliedSequenceIfContiguous`. Storing the
            // alias directly here used to make that call a guaranteed
            // use-after-free: the name compared against every registered
            // worker's name was already-freed memory, so the comparison
            // never matched and the fast-forward silently (and always)
            // failed, forcing every other write back onto the slow,
            // worker-driven catch-up path (see the regression test this
            // fix adds for the resulting alternation).
            var inline_text_handled_names: [@import("../commit_participant.zig").List.max_participants][]const u8 = undefined;
            var inline_text_publication_count: usize = 0;
            defer for (inline_text_publications[0..inline_text_publication_count]) |maybe_prepared| {
                // Only still non-null if `install` below never ran for it
                // (an error elsewhere in this function, or the primary
                // write's own commit/ticket failed) -- `install` nulls
                // its slot out once it has taken over the cleanup.
                if (maybe_prepared) |prepared| prepared.abort();
            };
            defer for (inline_text_handled_names[0..inline_text_publication_count]) |name| {
                S.ownerField(self, "alloc").*.free(name);
            };
            // Phase 2 round 2: attempt the inline fast path regardless of
            // `executor.hasWorkers()` -- the default Lite configuration runs
            // with background index workers, and the fast path's own
            // concurrency story (the per-index `lockManagedIndexApply` guard
            // held from `prepareInlineTextPublication` through
            // `install`/`abort`, below) already serializes it against a
            // worker's own `applyPreparedTextMapperPublicationByNameWithOptions`
            // call, which takes the same per-index guard
            // (mutation_materialization.zig's `applyDerivedBatchToIndexContextProfiled`).
            const inline_executor_has_workers = S.ownerField(self, "executor").*.hasWorkers();
            // A future cursor can become apparently valid when this append
            // lands, even if nobody waits for the index. Workerless full_index
            // already checks every selected cursor at its ordered replay cut.
            if (append_derived_replay and opts.restore_staging == null and opts.dag_source_preview == null and
                (inline_executor_has_workers or effective_req.sync_level != .full_index) and
                (sync_targets.all_indexes.len != 0 or sync_targets.target_identities.len != 0))
            {
                try S.ownerField(self, "core").*.checkReplayAppendCursors(
                    try batchProbe(&batch_probe, self),
                    sync_targets.all_indexes,
                    sync_targets.target_identities,
                );
            }
            const first_inline_algebraic = inline_executor_has_workers and sequence == 1 and append_derived_replay and
                effective_req.sync_level == .full_index and try mayPublishFirstAlgebraic(self, sync_targets.all_indexes);
            const replay_synchronous_prefix = append_derived_replay and !inline_executor_has_workers and
                syncLevelRequiresDerivedVisibility(effective_req.sync_level) and try needsSynchronousReplay(
                self,
                if (effective_req.sync_level == .full_text) sync_targets.full_text_indexes else sync_targets.all_indexes,
                sequence,
            );
            // `opts.transaction_resolution != null` means this commit routes
            // through `resolveTransactionIntentsWithExtraBatch` below, whose
            // own `commit_participant` is `authored_acceptance.participant()`
            // alone -- never `combined_commit_participant` (built further
            // down from this same `inline_text_publications` array). Any
            // publication prepared here for that path would stage nothing,
            // get `abort`-ed by this function's own top-level `defer`, and
            // never reach `install`. Preparing it anyway would be pure waste
            // at best; worse, the `sync_targets.full_text_indexes` filter
            // just below only looks at whether a publication was prepared,
            // not whether it was ever staged, so it would wrongly exclude
            // these names from the notify/wait call further down even
            // though their actual index effects still need that worker's
            // ordinary (non-inline) catch-up. Skip the whole attempt for
            // this path instead.
            //
            // `.full_index` requires this text index's visibility too --
            // it is `.full_text`'s superset (`types.SyncLevel`'s enum order
            // is `propose`/`write`/`full_text`/`enrichments`/`full_index`)
            // -- so the fast path must engage there as well, same as the
            // graph extension below is already gated on `.full_index`.
            // Without this, an `indexed`/`full_index` write with a text
            // index never takes the fast path at all: the exact-equality
            // check this replaces used to make every such write fall
            // through to the slow, several-commits-per-write path even
            // though the write's own effective sync level already demands
            // text visibility. The `all_indexes` filter below (not just
            // `full_text_indexes`) is what then keeps the `.full_index`
            // no-worker fallback from re-applying an index this inline
            // publication already made durable.
            if (append_derived_replay and !replay_synchronous_prefix and
                (effective_req.sync_level == .full_text or effective_req.sync_level == .full_index) and
                opts.transaction_resolution == null and materialized_derived_batch != null)
            {
                // Prepare against the identity directory this commit will publish.
                // Share the borrowed overlay across targets, never across commits.
                const ordinal_alloc = S.ownerField(self, "alloc").*;
                var pending_ordinals: ?doc_identity.PendingOrdinals = null;
                defer if (pending_ordinals) |*pending| pending.deinit(ordinal_alloc);
                for (sync_targets.full_text_indexes) |target_name| {
                    if (inline_text_publication_count >= inline_text_publications.len) break;
                    // A background worker may still be catching this index
                    // up from an earlier write that never required
                    // `.full_text` visibility (nothing else ever applies
                    // that backlog except the worker's own catch-up).
                    // Jumping straight to `sequence` here while that gap is
                    // still open would silently skip it forever: once
                    // durable progress says `sequence`, nothing ever
                    // revisits anything below it. Only take the fast path
                    // when the worker (if any is registered) is EXACTLY
                    // caught up through `sequence - 1`; otherwise fall
                    // through to the existing slow path below, which
                    // correctly forces catch-up (including the gap) before
                    // this write's own ack returns.
                    if (inline_executor_has_workers) {
                        var worker_applied = S.ownerField(self, "executor").*.appliedSequence(target_name) orelse 0;
                        // Behind only by records with no full-text work (other
                        // processes' inline publications drop their hint, and
                        // unindexed writes never carry it): skip them rather
                        // than send this write to a catch-up that has nothing
                        // to apply. Across processes the worker is otherwise
                        // always behind, and every write took the slow path.
                        if (worker_applied != 0 and worker_applied + 1 < sequence) {
                            const pending = S.ownerField(self, "core").*.store.replayHintRecordBetween(.full_text, worker_applied, sequence - 1) catch null;
                            if (pending == false and
                                S.ownerField(self, "executor").*.fastForwardAppliedSequence(target_name, worker_applied, sequence - 1))
                                worker_applied = sequence - 1;
                        }
                        // `worker_applied == 0` together with the contiguity
                        // check below (`worker_applied + 1 == sequence`)
                        // means `sequence == 1`: the very first write this
                        // worker has ever been asked to apply for this
                        // index. A worker's own first catch-up also
                        // finalizes that index's one-time admission
                        // bookkeeping (clearing its durable
                        // pending-activation marker via
                        // `finalizeCompletedIndexAdmissionLocked`) as a
                        // side effect of running through the ordinary
                        // apply path at all -- `prepareInlineTextPublication`
                        // only republishes an established index's ordinary
                        // per-write effects and does not replicate that
                        // one-time dance. Taking the fast path here would
                        // leave the index durably stuck advertising pending
                        // activation with no worker catch-up ever left to
                        // resolve it (reproduced by the "crash sweep: full
                        // text synchronous visibility" test: search() never
                        // left `IndexRebuilding` after reopen, even on the
                        // uncrashed run). Defer every index's very first
                        // apply to the slow, worker-driven path; the fast
                        // path only ever engages once steady state begins.
                        if (worker_applied == 0 or worker_applied + 1 != sequence) continue;
                    }
                    const index_ref: index_manager_mod.ManagedIndexRef = .{ .name = target_name, .kind = .full_text };
                    const prepare_span = write_stage_profile.begin(.inline_text_prepare);
                    if (pending_ordinals == null) {
                        pending_ordinals = doc_identity.pendingOrdinalsAlloc(ordinal_alloc, write_buffers.identity_writes.items) catch {
                            prepare_span.end();
                            break;
                        };
                    }
                    const prepared = prepareInlineTextPublication(
                        S.ownerField(self, "alloc").*,
                        S.ownerField(self, "core").*.store,
                        S.ownerField(self, "core").*.index_manager,
                        materialized_derived_batch.?,
                        maybe_record.?.changed_doc_keys,
                        &pending_ordinals.?,
                        index_ref,
                        S.ownerField(self, "text_merge_runtime").*,
                    ) catch {
                        prepare_span.end();
                        continue;
                    };
                    prepare_span.end();
                    // Own a copy of the name now: `target_name` aliases
                    // `sync_targets.full_text_indexes`, whose "filter once"
                    // block below frees exactly this entry (it is now
                    // known handled) long before the `install` loop at the
                    // bottom of this function reads `inline_text_handled_names`.
                    const handled_name = S.ownerField(self, "alloc").*.dupe(u8, target_name) catch |dup_err| {
                        prepared.abort();
                        return dup_err;
                    };
                    inline_text_publications[inline_text_publication_count] = prepared;
                    prepared.releaseIndexGuard();
                    inline_text_handled_names[inline_text_publication_count] = handled_name;
                    inline_text_publication_count += 1;
                }
            }
            // With a background executor running, every index this write just
            // published inline must never also be handed to that executor for
            // this same write: `notifyIndexes`/`waitForIndexes` would bump the
            // worker's `target_sequence` and either make the ack wait on a
            // worker that has nothing left to do, or -- worse -- invite it to
            // redo the same apply the inline path already made durable.
            // Remove installed names before notification and visibility
            // waits. `sync_targets.deinit()` (this function's own
            // `defer`, above) frees whatever this field holds when the
            // function returns, so the old backing array and every excluded
            // name are freed right here instead of leaking, and the new array
            // is a normal owned allocation deinit already knows how to free.
            //
            // The "which original entries are handled" decision is computed
            // into a local `handled` flag array BEFORE any free() call: the
            // original entries alias `inline_text_handled_names`' pointers
            // (set to the very same `target_name` slice elements above), so
            // comparing against them (`std.mem.eql`) after freeing even one
            // earlier entry would read already-freed memory.
            if (inline_text_publication_count != 0) {
                const filter_alloc = S.ownerField(self, "alloc").*;
                const handled = try filter_alloc.alloc(bool, sync_targets.full_text_indexes.len);
                defer filter_alloc.free(handled);
                var kept_count: usize = 0;
                for (sync_targets.full_text_indexes, 0..) |name, i| {
                    handled[i] = for (inline_text_handled_names[0..inline_text_publication_count]) |h| {
                        if (std.mem.eql(u8, h, name)) break true;
                    } else false;
                    if (!handled[i]) kept_count += 1;
                }
                if (kept_count != sync_targets.full_text_indexes.len) {
                    const filtered = try filter_alloc.alloc([]const u8, kept_count);
                    errdefer filter_alloc.free(filtered);
                    var fill: usize = 0;
                    for (sync_targets.full_text_indexes, 0..) |name, i| {
                        if (handled[i]) {
                            filter_alloc.free(@constCast(name));
                        } else {
                            filtered[fill] = name;
                            fill += 1;
                        }
                    }
                    filter_alloc.free(@constCast(sync_targets.full_text_indexes));
                    sync_targets.full_text_indexes = filtered;
                }
                // Full-index barriers use the all-index target set.
                // Every name in `full_text_indexes` is also in
                // `all_indexes` (`collectManagedSyncTargets*` adds a
                // `.full_text` candidate's name to both arrays), so the
                // same `inline_text_handled_names` set applies here too.
                // Skipping this for a `.full_text` write is harmless -- its
                // own fallback never reads `all_indexes` -- but filtering
                // unconditionally keeps this correct if that ever changes.
                const handled_all = try filter_alloc.alloc(bool, sync_targets.all_indexes.len);
                defer filter_alloc.free(handled_all);
                var kept_all_count: usize = 0;
                for (sync_targets.all_indexes, 0..) |name, i| {
                    handled_all[i] = for (inline_text_handled_names[0..inline_text_publication_count]) |h| {
                        if (std.mem.eql(u8, h, name)) break true;
                    } else false;
                    if (!handled_all[i]) kept_all_count += 1;
                }
                if (kept_all_count != sync_targets.all_indexes.len) {
                    const filtered_all = try filter_alloc.alloc([]const u8, kept_all_count);
                    errdefer filter_alloc.free(filtered_all);
                    var fill_all: usize = 0;
                    for (sync_targets.all_indexes, 0..) |name, i| {
                        if (handled_all[i]) {
                            filter_alloc.free(@constCast(name));
                        } else {
                            filtered_all[fill_all] = name;
                            fill_all += 1;
                        }
                    }
                    filter_alloc.free(@constCast(sync_targets.all_indexes));
                    sync_targets.all_indexes = filtered_all;
                }
            }
            // lite-single-commit-write-path.md §3.3a: the graph extension
            // of the fast path above. Deliberately narrow -- exactly one
            // graph edge write and nothing else graph-related in this
            // batch (no deletes, no doc clears, no OTHER artifact
            // materialization) -- so every precondition
            // `prepareInlineGraphPublication`/`graphEdgeWriteEligibleFor
            // InlinePublication` cannot itself check (multiple edges in
            // one batch, mixed writes/deletes needing a specific apply
            // order) is simply never attempted here; the caller falls back
            // to the existing `applyGraphMutationsByName` path for all of
            // those, same as before this change. Gated on `.full_index`
            // (not `.full_text`): graph has no narrower sync level of its
            // own, matching `types.SyncLevel`'s enum order and
            // `collectManagedSyncTargetsWithGeneratedSource`'s treatment
            // of non-full_text managed indexes.
            //
            // `changed_artifact_keys` is *not* required to be empty: every
            // `effective_req.graph_writes` entry unconditionally produces
            // its own "graph relationship artifact" record (`appendGraph
            // EdgeArtifactWrite`, above, well before this check) -- the
            // durable record that lets a later source-document delete find
            // and retire this edge. For the single-caller-supplied-edge
            // case (the common shape: a plain `graph_writes` batch with no
            // owner/owner_document, no document body, no field-derived
            // contributors) that one key is *always* present and is always
            // this same write's own artifact, which already lands in the
            // primary commit's `write_buffers.store_writes` unconditionally
            // above, independent of whether the graph index's own forward/
            // reverse publication below is inline or not. So a batch whose
            // only changed-artifact key is verifiably this write's own
            // artifact is exactly as narrow as the empty case this gate
            // originally required -- not a batch with unrelated/multiple
            // artifact effects needing the slow path's own ordering.
            // These callers publish effects outside the native transaction
            // while holding the DB apply lock. Keep them on the ordinary path.
            const allow_queued_index_publication = !replay_synchronous_prefix and opts.committed_batch_effects_observer == null and
                review_plan == null and next_table_catalog == null and persisted_range == null and
                !shouldAppendSplitDelta(self) and
                S.ownerField(self, "local_execution").*.replication_async_batch_mirror == null and
                S.ownerField(self, "local_execution").*.replication_async_effect_mirror == null;
            var inline_graph_publication: ?*InlineGraphPublication = null;
            var inline_graph_handled_name: []const u8 = &.{};
            defer if (inline_graph_publication) |prepared| prepared.abort();
            defer if (inline_graph_handled_name.len != 0) S.ownerField(self, "alloc").*.free(@constCast(inline_graph_handled_name));
            var graph_own_artifact_key: ?[]u8 = null;
            defer if (graph_own_artifact_key) |key| S.ownerField(self, "alloc").*.free(key);
            if (materialized_derived_batch != null and materialized_derived_batch.?.graph_writes.len == 1) {
                const w = materialized_derived_batch.?.graph_writes[0];
                const owner_key = if (w.owner_document.len > 0) w.owner_document else if (w.owner.len > 0) w.owner else w.source;
                graph_own_artifact_key = internal_keys.graphRelationshipArtifactKeyAlloc(
                    S.ownerField(self, "alloc").*,
                    owner_key,
                    w.index_name,
                    w.edge_type,
                    w.target,
                    w.source,
                    w.edge_id,
                ) catch null;
            }
            const graph_changed_artifacts_are_own_edge = materialized_derived_batch != null and
                materialized_derived_batch.?.changed_artifact_keys.len == 1 and
                graph_own_artifact_key != null and
                std.mem.eql(u8, materialized_derived_batch.?.changed_artifact_keys[0], graph_own_artifact_key.?);
            // Diagnostic (test-only, see write_amplification_trace.zig):
            // distinguishes "never attempted" (this batch's shape failed
            // the caller-level gate below) from every reason `prepare*`
            // itself can reject a write, so the write-amplification
            // harness's graph mode can report exactly why it never shows
            // one durable commit per write instead of guessing from the
            // aggregate fsync/commit counts alone.
            const graph_write_batch = materialized_derived_batch != null and materialized_derived_batch.?.graph_writes.len != 0;
            const graph_gate_ok = allow_queued_index_publication and append_derived_replay and effective_req.sync_level == .full_index and
                opts.transaction_resolution == null and materialized_derived_batch != null and
                materialized_derived_batch.?.graph_writes.len == 1 and
                materialized_derived_batch.?.graph_deletes.len == 0 and
                materialized_derived_batch.?.graph_doc_clears.len == 0 and
                (materialized_derived_batch.?.changed_artifact_keys.len == 0 or graph_changed_artifacts_are_own_edge) and
                materialized_derived_batch.?.deleted_keys.len == 0 and
                (!inline_executor_has_workers or workerPrecedes(self, materialized_derived_batch.?.graph_writes[0].index_name, sequence));
            if (graph_write_batch and !graph_gate_ok) {
                if (!append_derived_replay) wal_trace.recordOp(.graph_inline_gate_not_append_derived_replay);
                if (effective_req.sync_level != .full_index) wal_trace.recordOp(.graph_inline_gate_sync_level_not_full_index);
                if (opts.transaction_resolution != null) wal_trace.recordOp(.graph_inline_gate_transaction_resolution);
                if (materialized_derived_batch.?.graph_writes.len != 1) wal_trace.recordOp(.graph_inline_gate_multiple_graph_writes);
                if (materialized_derived_batch.?.graph_deletes.len != 0) wal_trace.recordOp(.graph_inline_gate_graph_deletes_present);
                if (materialized_derived_batch.?.graph_doc_clears.len != 0) wal_trace.recordOp(.graph_inline_gate_graph_doc_clears_present);
                if (materialized_derived_batch.?.changed_artifact_keys.len != 0 and !graph_changed_artifacts_are_own_edge) wal_trace.recordOp(.graph_inline_gate_changed_artifact_keys_present);
                if (materialized_derived_batch.?.deleted_keys.len != 0) wal_trace.recordOp(.graph_inline_gate_deleted_keys_present);
            }
            if (graph_gate_ok) {
                const write = materialized_derived_batch.?.graph_writes[0];
                const index_ref: index_manager_mod.ManagedIndexRef = .{ .name = write.index_name, .kind = .graph };
                if (prepareInlineGraphPublication(
                    S.ownerField(self, "alloc").*,
                    S.ownerField(self, "core").*.index_manager,
                    write,
                    index_ref,
                    sequence,
                )) |prepared| {
                    const handled_name = S.ownerField(self, "alloc").*.dupe(u8, write.index_name) catch |dup_err| {
                        prepared.abort();
                        return dup_err;
                    };
                    inline_graph_publication = prepared;
                    inline_graph_handled_name = handled_name;
                    wal_trace.recordOp(.graph_inline_engaged);
                } else |err| {
                    // `graphEdgeWriteEligibleForInlinePublication`/
                    // `prepareInlineEdgePublication` already recorded a
                    // specific reason for `error.InlineGraphPublicationUnsupported`/
                    // `error.InlineEdgePublicationUnsupported`; only an
                    // unexpected error (allocator failure, a real bug) needs
                    // recording here.
                    if (err != error.InlineGraphPublicationUnsupported) wal_trace.recordOp(.graph_inline_prepare_other_error);
                }
            } else if (graph_write_batch) {
                wal_trace.recordOp(.graph_inline_caller_gate_failed);
            }
            // lite-single-commit-write-path.md §3.3a's sparse extension of
            // the fast path above, mirroring the graph block immediately
            // above it. Deliberately narrow -- exactly one sparse
            // embedding write and nothing else sparse-related in this
            // batch (no deletes, no overwritten docs, no changed
            // artifacts) -- so every precondition
            // `prepareInlineSparsePublication`/`sparseEmbeddingWriteEligible
            // ForInlinePublication` cannot itself check (multiple
            // embeddings in one batch, an artifact-backed write needing its
            // own read, a document-field-derived index needing a second
            // commit) is simply never attempted here; the caller falls
            // back to the existing `applySparseEmbeddingWritesByNameWith
            // Options` path for all of those, same as before this change.
            // Gated on `.full_index`, same reasoning as graph's own gate:
            // sparse has no narrower sync level of its own.
            var inline_sparse_publication: ?*InlineSparsePublication = null;
            var inline_sparse_handled_name: []const u8 = &.{};
            defer if (inline_sparse_publication) |prepared| prepared.abort();
            defer if (inline_sparse_handled_name.len != 0) S.ownerField(self, "alloc").*.free(@constCast(inline_sparse_handled_name));
            if (allow_queued_index_publication and append_derived_replay and effective_req.sync_level == .full_index and
                opts.transaction_resolution == null and materialized_derived_batch != null and
                materialized_derived_batch.?.sparse_embeddings.len == 1 and
                materialized_derived_batch.?.deleted_keys.len == 0 and
                inlineVectorWriteOnlyTouchesItself(materialized_derived_batch.?, materialized_derived_batch.?.sparse_embeddings[0].doc_key, materialized_derived_batch.?.sparse_embeddings[0].artifact_key) and
                (!inline_executor_has_workers or workerPrecedes(self, materialized_derived_batch.?.sparse_embeddings[0].index_name, sequence)))
            {
                const write = materialized_derived_batch.?.sparse_embeddings[0];
                const index_ref: index_manager_mod.ManagedIndexRef = .{ .name = write.index_name, .kind = .sparse_vector };
                if (prepareInlineSparsePublication(
                    S.ownerField(self, "alloc").*,
                    S.ownerField(self, "core").*.store,
                    S.ownerField(self, "core").*.index_manager,
                    write,
                    index_ref,
                    sequence,
                )) |prepared| {
                    const handled_name = S.ownerField(self, "alloc").*.dupe(u8, write.index_name) catch |dup_err| {
                        prepared.abort();
                        return dup_err;
                    };
                    inline_sparse_publication = prepared;
                    inline_sparse_handled_name = handled_name;
                } else |_| {}
            }
            // lite-single-commit-write-path.md §3.3a's dense extension of
            // the fast path above, mirroring the sparse block immediately
            // above it. Deliberately narrow -- exactly one dense embedding
            // write and nothing else dense-related in this batch (no
            // deletes, no overwritten docs, no changed artifacts) -- so
            // every precondition `prepareInlineDensePublication`/
            // `denseEmbeddingWriteEligibleForInlinePublication` cannot
            // itself check (multiple embeddings in one batch, a document
            // replacement needing the slow path's own delete-then-upsert
            // ordering) is simply never attempted here; the caller falls
            // back to the existing `applyDenseEmbeddingWritesByNameWith
            // Options` path for all of those, same as before this change.
            // Gated on `.full_index`, same reasoning as graph's and
            // sparse's own gates: dense has no narrower sync level of its
            // own.
            var inline_dense_publication: ?*InlineDensePublication = null;
            var inline_dense_handled_name: []const u8 = &.{};
            defer if (inline_dense_publication) |prepared| prepared.abort();
            defer if (inline_dense_handled_name.len != 0) S.ownerField(self, "alloc").*.free(@constCast(inline_dense_handled_name));
            if (allow_queued_index_publication and append_derived_replay and effective_req.sync_level == .full_index and
                opts.transaction_resolution == null and materialized_derived_batch != null and
                materialized_derived_batch.?.dense_embeddings.len == 1 and
                materialized_derived_batch.?.deleted_keys.len == 0 and
                inlineVectorWriteOnlyTouchesItself(materialized_derived_batch.?, materialized_derived_batch.?.dense_embeddings[0].doc_key, materialized_derived_batch.?.dense_embeddings[0].artifact_key) and
                (!inline_executor_has_workers or workerPrecedes(self, materialized_derived_batch.?.dense_embeddings[0].index_name, sequence)))
            {
                var write = materialized_derived_batch.?.dense_embeddings[0];
                // `buildDerivedBatch` deliberately zeroes `.vector` whenever
                // `.artifact_key` is set (every caller-supplied-vector write
                // reaches here with `artifact_key` already set --
                // `appendEmbeddingArtifactWrite`'s own earlier, unconditional
                // artifact write, well before this block runs), so the slow
                // path's consumer knows to load the vector from the durable
                // artifact. That artifact is not durable yet here -- it is
                // only staged in `write_buffers.explicit_embedding_artifact_
                // writes`, part of this SAME not-yet-committed primary write
                // -- so resolve it from there instead of reading storage.
                // `denseEmbeddingWriteEligibleForInlinePublication` requires
                // a real inline vector; leaving `write.vector` zeroed here
                // would always and incorrectly fall back to the slow path.
                if (write.vector.len == 0) resolve: {
                    const artifact_key = write.artifact_key orelse break :resolve;
                    for (write_buffers.explicit_embedding_artifact_writes.items) |artifact_write| {
                        if (!std.mem.eql(u8, artifact_write.key, artifact_key)) continue;
                        const view = enrichment_artifact_codec.denseEmbeddingVectorView(artifact_write.value) catch break :resolve;
                        write.vector = view orelse break :resolve;
                        break;
                    }
                }
                const index_ref: index_manager_mod.ManagedIndexRef = .{ .name = write.index_name, .kind = .dense_vector };
                if (prepareInlineDensePublication(
                    S.ownerField(self, "alloc").*,
                    S.ownerField(self, "core").*.store,
                    S.ownerField(self, "core").*.index_manager,
                    write,
                    index_ref,
                    sequence,
                )) |prepared| {
                    const handled_name = S.ownerField(self, "alloc").*.dupe(u8, write.index_name) catch |dup_err| {
                        prepared.abort();
                        return dup_err;
                    };
                    inline_dense_publication = prepared;
                    inline_dense_handled_name = handled_name;
                } else |_| {}
            }
            const producer_acceptance = @import("prepared_producer_acceptance.zig");
            const ordered_seeds = seed_packet and decoded_prepared.?.value.authority != null and
                decoded_prepared.?.value.version == @import("artifact_seeds.zig").seed_effects_packet_version;
            // Prepared commands borrow producer and artifact names until
            // the commit participant finishes staging, including retries.
            var acceptance_plan = if (effective_req.commit_requires == .direct_enrichments or ordered_seeds)
                try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot()
            else
                null;
            defer if (acceptance_plan) |*view| view.release();
            var generated_acceptance: ?producer_acceptance.Prepared = if (acceptance_plan) |plan| blk: {
                var authority_read = try S.ownerField(self, "core").*.store.beginProbeTxn();
                defer authority_read.abort();
                const current_authority = try @import("artifact_publication.zig").authority(&authority_read);
                var current = if (decoded_prepared) |packet| std.meta.eql(current_authority, packet.value.authority) else true;
                if (decoded_prepared) |packet| current = current and plan.plan().artifact_catalogs != null and std.mem.eql(u8, &packet.value.catalog_digest, &plan.plan().artifact_catalogs.?.digest());
                if (seed_packet and !current) break :blk null;
                const producers: []const execution_resources.PreparedProducer = if (seed_packet)
                    try producer_acceptance.retainedAssets(preparation_alloc, plan.plan(), &decoded_prepared.?.value)
                else if (current) precomputed_generated.prepared_producers else &.{};
                defer if (seed_packet) preparation_alloc.free(producers);
                if (seed_packet and producers.len == 0) break :blk null;
                break :blk try producer_acceptance.Prepared.init(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, plan.plan(), S.ownerField(self, "root_incarnation").*, sequence, producers, seed_packet, write_buffers.store_writes.items, precomputed_generated.artifact_writes, precomputed_generated.artifact_delete_keys, if (authored_acceptance.vectors.len != 0) authored_acceptance.participant() else null);
            } else null;
            defer if (generated_acceptance) |*acceptance| acceptance.deinit();
            var commit_participants: @import("../commit_participant.zig").List = .{};
            timeline_producers.supplied = authored_row.supplied.items;
            if (timeline_producers.records.items.len != 0 or timeline_producers.supplied.len != 0)
                try commit_participants.append(timeline_producers.participant());
            if (timeline_delete) |*cleanup| try commit_participants.append(cleanup.participant());
            if (coverage_rollback) |*rollback| try commit_participants.append(rollback.participant());
            // `generated_acceptance` wraps `authored_acceptance` as its inner
            // participant, so append whichever is outermost.
            if (generated_acceptance) |*acceptance| try commit_participants.append(acceptance.participant()) else if (authored_acceptance.vectors.len != 0) try commit_participants.append(authored_acceptance.participant());
            for (inline_text_publications[0..inline_text_publication_count]) |maybe_prepared| {
                if (maybe_prepared) |prepared| try commit_participants.append(prepared.participant());
            }
            if (inline_graph_publication) |prepared| {
                if (commit_participants.append(prepared.participant())) {
                    // Appended successfully: this write's commit now
                    // carries the graph publication, so exclude its index
                    // name from every generic sync_targets consumer below
                    // (the has-workers notify/wait path reads `all_indexes`
                    // only through `target_identities`/global sequence
                    // wake, never by name for `.full_index` -- see
                    // `notifyExecutorForSyncLevel` -- but the NO-WORKERS
                    // fallback further down applies every name still left
                    // in `all_indexes`, so it must not see this one).
                    const filter_alloc = S.ownerField(self, "alloc").*;
                    var kept_count: usize = 0;
                    for (sync_targets.all_indexes) |name| {
                        if (!std.mem.eql(u8, name, inline_graph_handled_name)) kept_count += 1;
                    }
                    if (kept_count != sync_targets.all_indexes.len) {
                        const filtered = try filter_alloc.alloc([]const u8, kept_count);
                        errdefer filter_alloc.free(filtered);
                        var fill: usize = 0;
                        for (sync_targets.all_indexes) |name| {
                            if (std.mem.eql(u8, name, inline_graph_handled_name)) {
                                filter_alloc.free(@constCast(name));
                            } else {
                                filtered[fill] = name;
                                fill += 1;
                            }
                        }
                        filter_alloc.free(@constCast(sync_targets.all_indexes));
                        sync_targets.all_indexes = filtered;
                    }
                } else |_| {
                    // `commit_participant.List` is at fixed capacity
                    // (raised, but still finite -- see its own doc
                    // comment): never silently drop this write's graph
                    // effect because the list happened to be full. Abort
                    // the prepared publication now and fall through to the
                    // ordinary (non-inline) graph apply path exactly as if
                    // `prepareInlineGraphPublication` itself had returned
                    // `error.InlineGraphPublicationUnsupported` -- nothing
                    // above this point committed anything for it yet.
                    prepared.abort();
                    inline_graph_publication = null;
                }
            }
            if (inline_sparse_publication) |prepared| {
                if (commit_participants.append(prepared.participant())) {
                    // Mirrors the graph block above: exclude this write's
                    // sparse index name from `sync_targets.all_indexes` so
                    // the `.full_index` no-worker fallback further down
                    // never re-applies an index this inline publication
                    // already made durable.
                    const filter_alloc = S.ownerField(self, "alloc").*;
                    var kept_count: usize = 0;
                    for (sync_targets.all_indexes) |name| {
                        if (!std.mem.eql(u8, name, inline_sparse_handled_name)) kept_count += 1;
                    }
                    if (kept_count != sync_targets.all_indexes.len) {
                        const filtered = try filter_alloc.alloc([]const u8, kept_count);
                        errdefer filter_alloc.free(filtered);
                        var fill: usize = 0;
                        for (sync_targets.all_indexes) |name| {
                            if (std.mem.eql(u8, name, inline_sparse_handled_name)) {
                                filter_alloc.free(@constCast(name));
                            } else {
                                filtered[fill] = name;
                                fill += 1;
                            }
                        }
                        filter_alloc.free(@constCast(sync_targets.all_indexes));
                        sync_targets.all_indexes = filtered;
                    }
                } else |_| {
                    // Same reasoning as the graph block above: never
                    // silently drop this write's sparse effect because
                    // the commit-participant list happened to be full.
                    prepared.abort();
                    inline_sparse_publication = null;
                }
            }
            if (inline_dense_publication) |prepared| {
                if (commit_participants.append(prepared.participant())) {
                    // Mirrors the graph/sparse blocks above: exclude this
                    // write's dense index name from `sync_targets.all_indexes`
                    // so the `.full_index` no-worker fallback further down
                    // never re-applies an index this inline publication
                    // already made durable.
                    const filter_alloc = S.ownerField(self, "alloc").*;
                    var kept_count: usize = 0;
                    for (sync_targets.all_indexes) |name| {
                        if (!std.mem.eql(u8, name, inline_dense_handled_name)) kept_count += 1;
                    }
                    if (kept_count != sync_targets.all_indexes.len) {
                        const filtered = try filter_alloc.alloc([]const u8, kept_count);
                        errdefer filter_alloc.free(filtered);
                        var fill: usize = 0;
                        for (sync_targets.all_indexes) |name| {
                            if (std.mem.eql(u8, name, inline_dense_handled_name)) {
                                filter_alloc.free(@constCast(name));
                            } else {
                                filtered[fill] = name;
                                fill += 1;
                            }
                        }
                        filter_alloc.free(@constCast(sync_targets.all_indexes));
                        sync_targets.all_indexes = filtered;
                    }
                } else |_| {
                    // Same reasoning as the graph/sparse blocks above: never
                    // silently drop this write's dense effect because the
                    // commit-participant list happened to be full.
                    prepared.abort();
                    inline_dense_publication = null;
                }
            }
            // A full_index batch can publish its algebraic facts and
            // progress together with its primary DocStore mutation.
            // Prepared only up to whatever room is left in `commit_participants`
            // after `authored_acceptance`/text above -- a publication that
            // cannot get a slot is aborted immediately (not left prepared)
            // and simply falls back to the existing non-inline path for that
            // one index; it must never turn a write that would otherwise
            // succeed into a failure.
            //
            // Attempted regardless of `executor.hasWorkers()` -- mirroring
            // text's own "Phase 2 round 2" fix above (the default Lite
            // configuration runs with background index workers, so gating
            // on no-workers would mean this fast path almost never engages).
            // `InlineAlgebraicPublication.stage` reaches `Index.
            // applyBatchWithOptionsView`, which takes the SAME `self.
            // lockWrites()` mutex a worker's own `applyAlgebraicBatchByName
            // WithOptions` -> `applyBatchWritesLocked` call takes, so the two
            // are already mutually exclusive without needing `!hasWorkers()`
            // as a proxy for "no concurrent worker apply".
            //
            // `opts.transaction_resolution == null`, matching text's/
            // graph's/sparse's/dense's own gates above: a transaction-
            // resolution commit below stages only `authored_acceptance`'s
            // participant into `resolveTransactionIntentsWithExtraBatchStaged`
            // (not `combined_commit_participant`), so a publication prepared
            // here would never have `stage` run and would still be installed
            // by the unconditional install loop further down -- tripping
            // `InlineAlgebraicPublication.install`'s `apply_guard == null`
            // assertion, since only `stage`'s own `defer` clears it.
            var inline_algebraic_publications: [2]?*InlineAlgebraicPublication = @splat(null);
            var inline_algebraic_handled_names: [2][]const u8 = undefined;
            var inline_algebraic_publication_count: usize = 0;
            defer for (inline_algebraic_publications[0..inline_algebraic_publication_count]) |maybe_prepared| {
                if (maybe_prepared) |prepared| prepared.abort();
            };
            // A replicated row has a separate post-apply visibility barrier.
            // Never charge a caught-up worker's next aggregation to that
            // row's primary transaction. Keep the journal hint and the
            // full_index target, just as for a worker with pending replay.
            const replay_ordered_aggregates = opts.timeline_clock != null and !opts.wait_for_sync_level and inline_executor_has_workers;
            if (!replay_ordered_aggregates and !replay_synchronous_prefix and append_derived_replay and effective_req.sync_level == .full_index and
                opts.transaction_resolution == null and materialized_derived_batch != null)
            {
                for (sync_targets.all_indexes) |target_name| {
                    if (inline_algebraic_publication_count >= inline_algebraic_publications.len) break;
                    if (commit_participants.len >= @import("../commit_participant.zig").List.max_participants) break;
                    const index_ref: index_manager_mod.ManagedIndexRef = .{ .name = target_name, .kind = .algebraic };
                    // Inline staging contributes only this batch's facts but
                    // advances the durable checkpoint through the entire prefix.
                    // Leave gaps and unproven initial admission to ordered
                    // replay before suppressing hints or staging any facts.
                    if (inline_executor_has_workers and
                        (!workerPrecedes(self, target_name, sequence) or (sequence == 1 and !first_inline_algebraic))) continue;
                    const prepared = prepareInlineAlgebraicPublication(
                        S.ownerField(self, "alloc").*,
                        S.ownerField(self, "core").*.store,
                        S.ownerField(self, "core").*.index_manager,
                        materialized_derived_batch.?,
                        index_ref,
                    ) catch continue;
                    commit_participants.append(prepared.participant()) catch {
                        prepared.abort();
                        break;
                    };
                    inline_algebraic_publications[inline_algebraic_publication_count] = prepared;
                    inline_algebraic_handled_names[inline_algebraic_publication_count] = target_name;
                    inline_algebraic_publication_count += 1;
                }
            }
            // Journal suppression (lite-single-commit-write-path.md §3.2a
            // "Journal"): an inline-published index's facts and progress
            // are already proven by THIS SAME native transaction, so
            // recovery never needs its journal hint for this write. Must
            // run only now, after every inline publication above has
            // resolved which indexes it actually serviced -- never pre-
            // guessed from the gate conditions alone, since a publication
            // that failed to prepare or lost its `commit_participants`
            // slot to an earlier one falls through to the non-inline path
            // and still needs its hint kept. A kind's hint is dropped only
            // when EVERY target of that kind in this write was serviced
            // inline; a mixed batch (two indexes of the same kind, only
            // one inline-handled) keeps the hint for the other.
            if (replay_append) |entry| {
                // text/graph/sparse/dense's own blocks above already strip
                // their handled name(s) out of `sync_targets.all_indexes`
                // (and, for text, `full_text_indexes` too) on success, so
                // what's left in those lists at this point is already the
                // REMAINING, non-inline-serviced set for those four kinds
                // -- "fully serviced" is exactly "nothing of that kind is
                // left". Algebraic publications still borrow these names
                // until installation, so count their pending targets here
                // by subtracting those staged in this transaction.
                sync_targets.served_inline = inline_text_publication_count != 0 or inline_graph_publication != null or
                    inline_sparse_publication != null or inline_dense_publication != null or inline_algebraic_publication_count != 0;
                const suppress_full_text = inline_text_publication_count != 0 and
                    sync_targets.full_text_indexes.len == 0;
                var suppress_graph = false;
                var suppress_sparse = false;
                var suppress_dense = false;
                var suppress_algebraic = false;
                if (inline_graph_publication != null or inline_sparse_publication != null or
                    inline_dense_publication != null or inline_algebraic_publication_count != 0)
                {
                    // No dedicated per-kind target list exists for these
                    // four kinds the way `full_text_indexes` does, so count
                    // them out of the (already-filtered) `all_indexes` by
                    // looking each remaining name's kind up in the catalog.
                    var graph_remaining: usize = 0;
                    var sparse_remaining: usize = 0;
                    var dense_remaining: usize = 0;
                    var algebraic_remaining: usize = 0;
                    for (sync_targets.all_indexes) |target_name| {
                        const cfg = S.ownerField(self, "core").*.index_manager.get(target_name) orelse continue;
                        switch (cfg.kind) {
                            .full_text => {},
                            .graph => graph_remaining += 1,
                            .sparse_vector => sparse_remaining += 1,
                            .dense_vector => dense_remaining += 1,
                            .algebraic => algebraic_remaining += 1,
                        }
                    }
                    // Algebraic's handled targets are still counted above
                    // (its block never strips `all_indexes`); back them out
                    // so `algebraic_remaining` means the same thing the
                    // other three kinds' counts already do: how many
                    // targets of this kind still need the slow path.
                    algebraic_remaining -|= inline_algebraic_publication_count;
                    suppress_graph = inline_graph_publication != null and graph_remaining == 0;
                    suppress_sparse = inline_sparse_publication != null and sparse_remaining == 0;
                    suppress_dense = inline_dense_publication != null and dense_remaining == 0;
                    suppress_algebraic = inline_algebraic_publication_count != 0 and algebraic_remaining == 0;
                }
                if (suppress_full_text or suppress_graph or suppress_sparse or suppress_dense or suppress_algebraic) {
                    const Dropper = struct {
                        fn drop(hint: change_journal_mod.TargetHint, ft: bool, g: bool, sp: bool, d: bool, alg: bool) bool {
                            return switch (hint) {
                                .full_text => ft,
                                .graph => g,
                                .sparse_vector => sp,
                                .dense_vector => d,
                                .algebraic => alg,
                                .enrichment, .resolution, .promotion => false,
                            };
                        }
                    };
                    // Common case: the in-memory record `encodeRecord`
                    // already consumed to produce `entry.payload` is still
                    // right here and still matches those exact bytes --
                    // reuse it directly (just swapping `target_hints`,
                    // every other field borrowed as-is) instead of
                    // decoding the bytes it just encoded only to re-encode
                    // them. Falls back to decode/filter/re-encode only for
                    // the rare paths with no such record available (the
                    // thin-replay/group-source-command payload shapes,
                    // neither of which materializes a batch inline
                    // publication could ever have serviced anyway, or the
                    // transferred-group merge just above, which already
                    // repointed `replay_payload` at its own decoded copy).
                    if (maybe_record != null and record_matches_replay_payload) {
                        const record = maybe_record.?;
                        // `record.target_hints` is built per-document by
                        // `recordFromDerivedBatch` (one append per matching
                        // `doc.targets` entry, across every document in the
                        // batch) and is NOT deduplicated like the encoded
                        // on-disk bitmask is -- a batch of more than
                        // `TargetHint`'s 8 variants can carry more than 8
                        // (duplicate) hints. A fixed `[8]TargetHint` buffer
                        // here (one slot per variant, matching the *decoded*
                        // invariant, not this in-memory one) silently assumed
                        // that bound and overflowed it. `Dropper.drop` only
                        // ever filters this same slice down, never adds to
                        // it, so `kept_hints` can never exceed
                        // `record.target_hints.len` -- size it from that
                        // real input instead, the same way the sibling
                        // decode-path branch below already does.
                        var kept_hints: std.ArrayListUnmanaged(change_journal_mod.TargetHint) = .empty;
                        for (record.target_hints) |hint| {
                            if (!Dropper.drop(hint, suppress_full_text, suppress_graph, suppress_sparse, suppress_dense, suppress_algebraic)) try kept_hints.append(group_alloc, hint);
                        }
                        if (kept_hints.items.len != record.target_hints.len) {
                            var suppressed_record = record;
                            suppressed_record.target_hints = kept_hints.items;
                            const encoded = try change_journal_mod.encodeRecord(S.ownerField(self, "alloc").*, suppressed_record);
                            suppressed_replay_payload = encoded;
                            replay_append = .{ .sequence = entry.sequence, .payload = encoded };
                        }
                    } else {
                        var decoded = try change_journal_mod.decodeRecord(group_alloc, entry.payload);
                        defer decoded.deinit();
                        var kept_hints: std.ArrayListUnmanaged(change_journal_mod.TargetHint) = .empty;
                        for (decoded.record.target_hints) |hint| {
                            if (!Dropper.drop(hint, suppress_full_text, suppress_graph, suppress_sparse, suppress_dense, suppress_algebraic)) try kept_hints.append(group_alloc, hint);
                        }
                        if (kept_hints.items.len != decoded.record.target_hints.len) {
                            var suppressed_record = decoded.record;
                            suppressed_record.target_hints = kept_hints.items;
                            const encoded = try change_journal_mod.encodeRecord(S.ownerField(self, "alloc").*, suppressed_record);
                            suppressed_replay_payload = encoded;
                            replay_append = .{ .sequence = entry.sequence, .payload = encoded };
                        }
                    }
                }
            }
            const queued_index_publication = inline_text_publication_count != 0 or inline_graph_publication != null or
                inline_sparse_publication != null or inline_dense_publication != null;
            const QueuedCommitCompletion = struct {
                executor: *derived_executor_mod.Executor,
                admission: *derived_executor_mod.BacklogAdmission,
                sequence: u64,
                primary_committed: ?*bool,
                disposition: ?*execution_resources.PreparedCommitDisposition,

                fn run(ptr: *anyopaque, outcome: anyerror!u64) void {
                    const context: *@This() = @ptrCast(@alignCast(ptr));
                    _ = outcome catch return;
                    context.executor.commitBacklogAdmission(context.sequence, context.admission);
                    if (context.primary_committed) |committed| committed.* = true;
                    if (context.disposition) |disposition| disposition.markPrimaryCommitted();
                }
            };
            var queued_commit_completion: QueuedCommitCompletion = .{
                .executor = S.ownerField(self, "executor").*,
                .admission = &backlog_admission,
                .sequence = sequence,
                .primary_committed = opts.primary_committed,
                .disposition = opts.prepared_commit_disposition,
            };
            if (queued_index_publication)
                commit_participants.completion = .{ .ptr = &queued_commit_completion, .run = QueuedCommitCompletion.run };
            const combined_commit_participant: ?@import("../commit_participant.zig").Participant =
                if (commit_participants.len != 0) commit_participants.participant() else null;
            const commit_participant = if (generated_acceptance) |*acceptance| acceptance.participant() else if (authored_acceptance.vectors.len != 0) authored_acceptance.participant() else null;

            // What a replacement runtime must still match for this write to
            // finish there (`ReplacementContinuation`), taken while its
            // admission owns the catalog and before it commits, so nothing
            // after the commit can fail on it.
            const continuation_possible = opts.writer_lane_release_before_wait != null and opts.wait_for_sync_level and
                (effective_req.sync_level == .enrichments or effective_req.sync_level == .full_index);
            const admitted_obligation_digest: ?u64 = if (continuation_possible)
                try S.ownerField(self, "core").*.index_manager.visibilityObligationDigest()
            else
                null;
            if (comptime @import("builtin").is_test) if (test_before_primary_commit) |hook| {
                test_before_primary_commit = null;
                try hook.run(hook.ptr);
            };
            // Background publication owns its index guard before it updates
            // counters. Finish all catalog and index preparation before taking
            // that same coverage lock, and hold it through physical staging.
            var local_coverage_guard = try write_buffers.stageCoverage(S.ownerField(self, "core").*, precomputed_generated.coverage_outcomes);
            defer local_coverage_guard.release();
            if (opts.row_policy_lease) |lease| try lease.checkAt(@intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            // WS3: staged, not yet durable. The primary write is applied and
            // enqueued for the native store's group commit here, under the
            // apply lock (sequence assignment/validation above stays under
            // it, per WS2's durability-order-equals-apply-order guarantee),
            // but the fsync wait moves past the apply lock release below so
            // concurrent writers can share one group-commit fsync instead of
            // serializing behind each other's durability wait.
            var primary_ticket: ?docstore_mod.DocStore.StagedDocBatch = null;
            // WS3 (relational/transactional surface): like `primary_ticket`
            // above, staged but not yet durable. Only the transaction-
            // resolution branch below ever populates this; see its own
            // `errdefer`/wait pairing further down, mirrored from
            // `primary_ticket`'s.
            var txn_ticket: ?@import("../backend_erased.zig").Ticket = null;
            // Validate the actual atomic effect set, including coverage, source
            // revisions, counters and the journal. Preparation checks bound work
            // between producers; this final check bounds durable amplification.
            if (effective_req.commit_requires == .direct_enrichments) {
                var effect_budget = @import("commit_requirements.zig").OutputBudget{};
                try effect_budget.checkpoint(write_buffers.store_writes.items, write_buffers.delete_keys.items);
                if (replay_append) |entry| try effect_budget.reserve(entry.payload.len, 1);
            }
            const snapshot_manager = S.ownerField(self, "core").*.index_manager;
            const check_append = if (snapshot_manager.resource_manager) |resources| resources.dense_append_snapshot else false;
            const append_proven = if (check_append) proof: {
                // Check the exact identity transition under ordered apply, not
                // the request verb. An upsert can replace a previous vector.
                const n = effective_req.writes.len;
                const inserts = append_derived_replay and
                    opts.transaction_resolution == null and opts.group_source_command == null and
                    req.merge_checkpoint == null and req.merge_page == null and effective_req.merge_artifacts.len == 0 and
                    effective_req.graph_writes.len == 0 and effective_req.graph_deletes.len == 0 and
                    effective_req.deletes.len == 0 and effective_req.transforms.len == 0 and
                    deleted_artifact_keys.len == 0 and precomputed_generated.artifact_writes.len == 0 and
                    precomputed_generated.artifact_delete_keys.len == 0 and
                    n != 0 and n == write_buffers.identity_upsert_keys.items.len and
                    n == write_buffers.explicit_embedding_artifact_writes.items.len and
                    identityUpsertStoreWritesAreNew(write_buffers.identity_upsert_write_indexes.items, overwritten_flags) and
                    pending_identity_visibility_summary != null and
                    pending_identity_visibility_summary.?.tombstone_ordinals == 0 and
                    pending_identity_visibility_summary.?.live_ordinals -| identity_live_before == n;
                if (!inserts) break :proof false;
                const probe = batchProbe(&batch_probe, self) catch break :proof false;
                break :proof freshEmbeddingArtifacts(probe, write_buffers.identity_upsert_keys.items, write_buffers.explicit_embedding_artifact_writes.items) catch false;
            } else false;
            types.write_stall_trace.phase(stall_batch, "primary_submit");
            const primary_submit_started_ns = if (profile != null) monotonicTimeNs() else 0;
            const transaction_applied = if (opts.transaction_resolution) |resolution| blk: {
                const staged = try S.ownerField(self, "core").*.resolveTransactionIntentsWithExtraBatchStagedAndLegacy(
                    resolution.txn_id,
                    resolution.status,
                    resolution.commit_version,
                    .{
                        .external_decision_owner = resolution.external_decision_owner,
                        .replication_resolution = resolution.replication_resolution,
                        .dag_source_acceptances = resolution.dag_source_acceptances,
                        .publication_ordered_position = if (opts.ordered_apply_receipt) |cut| .{ .term = cut.term, .index = cut.index } else null,
                        .source_purpose = resolution.source_purpose,
                        .source_scope = resolution.source_scope,
                        .source_scope_cut = if (opts.ordered_apply_receipt) |entry| .{ .term = entry.term, .index = entry.index } else null,
                        .completion_owner = resolution.completion_owner,
                        .commit_participant = commit_participant,
                        .writes = write_buffers.store_writes.items,
                        .deletes = write_buffers.delete_keys.items,
                        .replay = if (replay_append) |entry| .{ .sequence = entry.sequence, .payload = entry.payload } else null,
                        .expected_intent_revision = resolution.expected_intent_revision,
                        .prepared_graph_effects_checked = resolution.prepared_graph_effects_checked,
                        .known_intent_keys = resolution.intent_keys,
                        .skip_all_intent_application = relationalColumns(self) != null,
                        .skip_intent_keys = artifact_only.items,
                        .timeline_decision = resolution.timeline_decision,
                        .completion_writes = if (resolution.timeline_decision != null) &.{} else if (ordered_apply_receipt_write) |write| if (resolution.legacy_outcome_write) |outcome| &.{ write, outcome } else &.{write} else &.{},
                        .resolved_participant = resolution.resolved_participant,
                    },
                    resolution.legacy_terminal,
                );
                if (staged.outcome.applied) {
                    // Hot path (every ordinary commitTransaction/SQL DML
                    // commit on a fresh, not-yet-resolved transaction takes
                    // this branch -- see `TxnManager.resolveIntentsWithExtraBatchStaged`'s
                    // `was_terminal` branches for the only other case).
                    // Defer the wait to the same point `primary_ticket`'s
                    // wait happens, below, so this commit's fsync can share
                    // a group-commit window instead of blocking under the
                    // apply lock and the capi writer lane.
                    txn_ticket = staged.ticket;
                    if (replay_append) |entry| S.ownerField(self, "core").*.store.observeExternalReplayCommit(entry.sequence);
                } else if (staged.ticket) |ticket| {
                    // Rare terminal-retry path (this transaction was already
                    // resolved by an earlier attempt): wait immediately,
                    // exactly like this call did before staging existed.
                    // Not performance sensitive -- no new commit happens on
                    // the common case here, only idempotent completion
                    // writes/deletes, if any.
                    var owned = ticket;
                    try owned.wait();
                }
                break :blk staged.outcome;
            } else blk: {
                if (durable_replication_batch_outbox_key != null or durable_replication_replay_outbox_key != null)
                    S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.store(true, .release);
                const stage_span = write_stage_profile.begin(.primary_stage);
                primary_ticket = S.ownerField(self, "core").*.store.putBatchWithHistoryTimeStaged(
                    S.ownerField(self, "backend_runtime").*.io(),
                    write_buffers.store_writes.items,
                    write_buffers.delete_keys.items,
                    replay_append,
                    store_batch_options,
                    combined_commit_participant,
                    if (opts.ordered_apply_receipt == null and opts.replication_applied_lsn_marker == null)
                        std.math.cast(i64, S.ownerField(self, "backend_runtime").*.clock().nowRealtimeNs()) orelse 0
                    else
                        opts.ordered_history_commit_time_ns,
                    if (opts.checked_native_atomic == null and opts.prepared_commit_disposition != null) &opts.prepared_commit_disposition.?.deferred_source else null,
                    dag_merge_copy,
                ) catch |err| {
                    if (opts.prepared_commit_disposition) |d| {
                        if (d.deferred_source != null) {
                            d.source_mutation = snapshot_mutation.retain();
                            if (err == error.VectorPayloadAdmissionPending and !elide_semantic_noop_replay) {
                                if (profile) |active_profile| active_profile.deferred_source_reservations += 1;
                            }
                        }
                    }
                    stage_span.end();
                    return err;
                };
                stage_span.end();
                exit.schedule_replication_recovery_on_exit = durable_replication_batch_outbox_key != null or durable_replication_replay_outbox_key != null;
                break :blk transactions_mod.ResolutionOutcome{ .applied = true, .replay_sequence = sequence };
            };
            types.write_stall_trace.phase(stall_batch, "primary_submitted");
            if (check_append) {
                snapshot_manager.dense_append_window.record(sequence, snapshot_manager.writePlanGeneration(), transaction_applied.applied and append_proven);
            }
            if (profile) |active_profile| {
                active_profile.store_prepare_ns += primary_submit_started_ns -| store_write_start_ns;
                recordProfileNs(profile, &active_profile.primary_submit_ns, primary_submit_started_ns);
            }
            // The write is staged regardless of what happens next in this
            // function: once `putBatchWithReplayStagedAndParticipant`
            // returns a ticket, it will become durable on its own (WS2's
            // group commit does not take instructions back). If anything
            // below fails before the normal wait point, still wait here so
            // the ticket's heap state is freed and the apply order this
            // write was assigned is honored, surfacing the later error above it.
            if (transaction_applied.applied and append_derived_replay) {
                exit.replay_sequence = sequence;
                exit.replay_level = effective_req.sync_level;
                exit.replay_durable = primary_ticket == null and txn_ticket == null;
            }
            errdefer if (primary_ticket) |*ticket| {
                if (ticket.wait()) |_| {
                    exit.replay_durable = true;
                } else |_| {}
            };
            errdefer if (txn_ticket) |*ticket| {
                if (ticket.wait()) |_| {
                    exit.replay_durable = true;
                } else |_| {}
            };
            if (inline_graph_publication) |prepared| prepared.markEnqueued();
            if (inline_sparse_publication) |prepared| prepared.markEnqueued();
            if (inline_dense_publication) |prepared| prepared.markEnqueued();
            local_coverage_guard.release();
            if (!queued_index_publication) {
                if (opts.primary_committed) |committed| committed.* = true;
                if (opts.prepared_commit_disposition) |disposition| disposition.markPrimaryCommitted();
            }
            if (graph_publication) |*lease| lease.release();
            if (comptime @import("builtin").is_test) if (test_fail_after_primary_commit) |err| {
                test_fail_after_primary_commit = null;
                return err;
            };
            if (!transaction_applied.applied) {
                // Recovery may have committed this participant before the
                // requesting owner retries it. Its visibility wait must yield
                // the foreground maintenance deferral just like a fresh commit.
                exit.foreground_write.release();
                unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
                try self.waitForResolvedTransactionSync(effective_req.sync_level, transaction_applied.replay_sequence);
                return;
            }
            if (review_plan) |review| if (review.accepted) S.ownerField(self, "core").*.index_manager.minimum_reader_version.store(review.minimum_reader, .release);
            if (next_table_catalog) |catalog| S.ownerField(self, "core").*.table_catalog = catalog;
            if (persisted_range != null) {
                S.ownerField(self, "core").*.adoptPersistedRangeOwned(persisted_range_start_owned.?, persisted_range_end_owned.?);
                persisted_range_start_owned = null;
                persisted_range_end_owned = null;
            }
            var deferred_replication_gates = ReplicationDeferredCommitGates{};
            defer deferred_replication_gates.releaseTransition();
            if (!opts.bypass_replication_write_gate) {
                var replication_ctx = self.batchContext();
                deferred_replication_gates = ReplicationDeferredCommitGates.begin(replicationTransitionMutexFromContext(&replication_ctx));
                // Publish an append failure before releasing apply ownership.
                // No later mutation may overtake this durable afterimage. Once
                // both appends succeed, a slow acknowledgement alone does not
                // hold subsequent writers behind the remote wait.
                errdefer if (exit.schedule_replication_recovery_on_exit)
                    S.ownerField(self, "async_context").*.primary_replication_append_pending.store(true, .release);
                if (transaction_replication_batch_payload) |payload| {
                    deferred_replication_gates.append(try appendReplicationEncodedBatchMutationCommitLockedContext(&replication_ctx, payload));
                } else if (durable_replication_batch_payload) |payload| {
                    deferred_replication_gates.append(try appendReplicationEncodedBatchMutationCommitLockedContextStrict(&replication_ctx, payload, scoped_replication));
                } else if (preencoded_replication_batch_payload) |payload| {
                    deferred_replication_gates.append(try appendReplicationEncodedBatchMutationCommitLockedContext(&replication_ctx, payload));
                } else deferred_replication_gates.append(try appendReplicationBatchMutationCommitLockedContext(&replication_ctx, effective_req));
                if (transaction_replication_replay_payload) |payload| {
                    deferred_replication_gates.append(try appendReplicationReplayPayloadCommitLockedContext(&replication_ctx, payload));
                } else if (durable_replication_replay_payload) |payload| {
                    deferred_replication_gates.append(try appendReplicationReplayPayloadCommitLockedContext(&replication_ctx, payload));
                } else if (append_derived_replay and !scoped_replication) deferred_replication_gates.append(try appendReplicationReplayPayloadCommitLockedContext(&replication_ctx, replay_payload));
            }
            if (opts.committed_batch_effects_observer) |observer| {
                try observer.observe(if (append_derived_replay) replay_payload else "");
            }
            if (!queued_index_publication) if (pending_identity_visibility_summary) |summary| {
                S.ownerField(self, "core").*.identity_visibility.summary = summary;
                self.clearLiveDocSetCache();
                self.clearNonVisibleDocSetCache();
            };
            if (profile) |active_profile| {
                recordProfileNs(profile, &active_profile.store_write_ns, store_write_start_ns);
                active_profile.store_write_count += @intCast(write_buffers.store_writes.items.len);
                active_profile.store_delete_count += @intCast(write_buffers.delete_keys.items.len);
            }
            const is_split_progress_checkpoint = if (req.split_checkpoint) |checkpoint|
                checkpoint.kind == .source_ack
            else
                false;
            if (shouldAppendSplitDelta(self) and !is_split_progress_checkpoint) {
                const split_delta_start_ns = monotonicTimeNs();
                try S.ownerField(self, "core").*.appendSplitDelta(batch_timestamp_ns, write_buffers.store_writes.items, write_buffers.delete_keys.items);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.split_delta_ns, split_delta_start_ns);
            }

            if (append_derived_replay and !queued_index_publication) {
                const append_replay_journal_start_ns = monotonicTimeNs();
                S.ownerField(self, "executor").*.commitBacklogAdmission(sequence, &backlog_admission);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.append_replay_journal_ns, append_replay_journal_start_ns);
            }
            if (materialized_derived_batch != null) {
                split_shadow_ticket = reserveSplitShadowApplyTicket(self);
            }
            unlockProfiledApply(self, profile, &apply_mutex_held, apply_lock_acquired_ns);
            // WS3: drop the capi connection-level locks (path lease, per-
            // connection call mutex) too, before paying for the fsync -- the
            // apply lock release above already let another thread start its
            // own staging; this lets it finish entering (admission, refresh)
            // while this call's ticket is still pending. Only called when a
            // ticket is actually outstanding: `primary_ticket` xor
            // `txn_ticket` (never both -- the transaction-resolution branch
            // above never populates `primary_ticket`, and vice versa).
            //
            // Only when nothing after the wait writes. A sync level past
            // `.write` applies this call's derived work below, and a child
            // range outbox drains: those commit, and a commit needs the
            // lease. Once released, another process (or another instance on
            // this inode) can write, and this runtime's in-memory index state
            // would then be stale.
            // An inline index install still runs on this runtime after the
            // wait. Releasing the lease before it let a same-process reopen
            // retire the generation under work that still held its
            // resources, and corrupted page-shaped values (8-thread indexed
            // `lite-mp-bench`); hold it.
            const commits_after_wait = (effective_req.sync_level != .write and effective_req.sync_level != .propose) or opts.document_child_range_dispatcher != null;
            if ((primary_ticket != null or txn_ticket != null) and !commits_after_wait) {
                if (opts.writer_lane_release_before_wait) |hook| hook.release(hook.ptr);
            }
            var finish_indexed_wait: ?execution_resources.WriterLaneReleaseHook.FinishIndexedWait = null;
            defer if (finish_indexed_wait) |finish| finish(opts.writer_lane_release_before_wait.?.ptr);
            if (primary_ticket != null and (inline_text_publication_count != 0 or inline_graph_publication != null or
                inline_sparse_publication != null or inline_dense_publication != null))
            {
                if (opts.writer_lane_release_before_wait) |hook| {
                    if (hook.resume_after_indexed_wait != null) {
                        if (hook.release_for_indexed_wait) |release| finish_indexed_wait = release(hook.ptr);
                    }
                }
            }
            // WS3: wait for the primary write's durability only now, with the
            // apply lock (and, above `batchInternalPreparedOwned`, the capi
            // connection gate) already released, so this call's fsync can
            // share a group with whatever other writers staged while this
            // one ran its own apply-lock-protected bookkeeping above.
            var committed_primary_sequence: u64 = 0;
            if (primary_ticket) |ticket| {
                const ticket_span = write_stage_profile.begin(.ticket_wait);
                defer ticket_span.end();
                // Clear before waiting, not after: `wait` must run at most
                // once. If it fails, the `errdefer` registered above this
                // would otherwise see `primary_ticket` still set and call
                // `wait` on it a second time -- a use-after-free, since
                // `wait` frees the ticket's owned heap state unconditionally
                // the first time (success or failure).
                primary_ticket = null;
                var owned_ticket = ticket;
                // `waitSequence`: the same contract and one-shot free as
                // `wait`, reporting which commit this was, for
                // `opts.committed_sequence_out` (see `execution_resources.zig`)
                // and for a resume on a replacement runtime.
                types.write_stall_trace.phase(stall_batch, "primary_ticket_wait");
                committed_primary_sequence = owned_ticket.waitSequence() catch |err| {
                    // `opts.primary_committed` was set true as soon as this
                    // write was staged into the group (above), before this
                    // wait -- the one place that actually confirms the
                    // write's own durability -- could ever resolve. A
                    // failure here (most notably a checkpoint publication
                    // that left `checkpoint_publication_uncertain` set) means
                    // that confirmation never happened: correct the flag
                    // before it reaches any caller, so "primary committed"
                    // continues to mean what its callers (`mutate`,
                    // `trackedBatchWithWriterLaneHook`'s outcome-receipt
                    // retirement, `batchFailureCode`) rely on it meaning --
                    // this write's own durability is confirmed, not merely
                    // that it was staged.
                    if (opts.primary_committed) |committed| committed.* = false;
                    return err;
                };
                if (opts.committed_sequence_out) |sequence_out| sequence_out.* = committed_primary_sequence;
            }
            // Relational/transactional surface counterpart: the hot-path
            // transaction-resolution commit (every ordinary commitTransaction/
            // SQL DML commit) staged its native transaction above, under the
            // apply lock, exactly like the primary path. Wait for it now,
            // with every lock already released, so it too can share a
            // group-commit fsync instead of blocking other writers behind it.
            if (txn_ticket) |ticket| {
                txn_ticket = null;
                var owned_ticket = ticket;
                types.write_stall_trace.phase(stall_batch, "replay_ticket_wait");
                owned_ticket.wait() catch |err| {
                    // Same reasoning as `primary_ticket`'s wait, immediately above.
                    if (opts.primary_committed) |committed| committed.* = false;
                    return err;
                };
            }
            exit.replay_durable = true;
            types.write_stall_trace.phase(stall_batch, "replay_durable");
            if (opts.row_commit_out) |out| {
                if (timeline_receipt.row_time) |at| {
                    var encoded: [16]u8 = undefined;
                    std.mem.writeInt(u128, &encoded, @backingInt(at), .big);
                    out.* = encoded;
                }
            }
            if (opts.reprocess_sequence_out) |out| out.* = staged_reprocess_sequence;
            // WS4 phase 2: the primary commit is durable now, and every
            // inline text publication's mutations rode in that SAME
            // native transaction (commit_participant.List.stage ran
            // before it, under store.putBatchWithReplayStagedAndParticipant
            // above). Install each one's in-memory snapshot and null its
            // slot out so the top-of-function `defer` no longer aborts
            // it; from here, a later failure in this function must not
            // undo an already-durable, already-installed publication.
            const install_span = write_stage_profile.begin(.inline_install);
            for (inline_text_publications[0..inline_text_publication_count], 0..) |maybe_prepared, i| {
                if (maybe_prepared) |prepared| {
                    inline_text_publications[i] = null;
                    try prepared.install();
                    // An inline commit has no later replay edge. Bind the
                    // installed generation while its primary is still current.
                    D.publishCallerTextCut(S.ownerField(self, "async_context").*, inline_text_handled_names[i], sequence);
                    // Mirror this index's now-durable progress into the
                    // background worker's own bookkeeping (a safe no-op if
                    // there is no worker for this index, or if it is not
                    // exactly caught up through `sequence - 1`; see
                    // `Executor.advanceAppliedSequenceIfContiguous`). This
                    // is what lets the worker skip ever re-scanning this
                    // exact sequence for this index, instead of only
                    // avoiding it on the next write's own pre-check above.
                    if (inline_executor_has_workers) {
                        _ = S.ownerField(self, "executor").*.advanceAppliedSequenceIfContiguous(inline_text_handled_names[i], sequence);
                    }
                }
            }
            install_span.end();
            // `install()` above may have just flipped `compaction_pending`
            // on (see `IndexManager.noteInlineTextPublicationSegments`).
            // Wake the merge worker without waiting for its idle poll.
            if (inline_text_publication_count != 0) {
                if (S.ownerField(self, "text_merge_runtime").*) |runtime| runtime.notify();
            }
            const executor = S.ownerField(self, "executor").*;
            if (inline_graph_publication) |prepared| {
                inline_graph_publication = null;
                try prepared.install();
                if (executor.hasWorkers()) _ = executor.advanceAppliedSequenceIfContiguous(inline_graph_handled_name, sequence);
            }
            if (inline_sparse_publication) |prepared| {
                inline_sparse_publication = null;
                try prepared.install();
                if (executor.hasWorkers()) _ = executor.advanceAppliedSequenceIfContiguous(inline_sparse_handled_name, sequence);
            }
            if (inline_dense_publication) |prepared| {
                inline_dense_publication = null;
                try prepared.install();
                if (executor.hasWorkers()) _ = executor.advanceAppliedSequenceIfContiguous(inline_dense_handled_name, sequence);
            }
            // Same durability boundary as the inline text publications just
            // above, for the algebraic ones. Mirror each now-durable
            // publication's sequence into the background worker's own
            // bookkeeping the same way text does above (see
            // `Executor.advanceAppliedSequenceIfContiguous`'s doc comment):
            // without this, a registered algebraic worker's `applied_
            // sequence` never advances past what catch-up itself sets, so
            // every write's `waitForAll`/notify cycle finds this worker
            // still behind target and runs a redundant catch-up turn --
            // which, finding nothing left to replay, still persists its
            // own applied-sequence advancement as a second durable commit.
            for (inline_algebraic_publications[0..inline_algebraic_publication_count], 0..) |maybe_prepared, i| {
                if (maybe_prepared) |prepared| {
                    prepared.install();
                    inline_algebraic_publications[i] = null;
                    if (S.ownerField(self, "executor").*.hasWorkers()) {
                        _ = S.ownerField(self, "executor").*.advanceAppliedSequenceIfContiguous(inline_algebraic_handled_names[i], sequence);
                    }
                }
            }
            // Algebraic participants borrow their names through install.
            // Once every remaining target has installed its facts and cursor
            // with the primary, the visibility barrier owes no suffix replay.
            // A partial set still takes the ordered, prefix-checked path.
            if (inline_algebraic_publication_count != 0 and
                inline_algebraic_publication_count == sync_targets.all_indexes.len)
            {
                const filter_alloc = S.ownerField(self, "alloc").*;
                for (sync_targets.all_indexes) |name| filter_alloc.free(@constCast(name));
                filter_alloc.free(sync_targets.all_indexes);
                sync_targets.all_indexes = &.{};
            }
            snapshot_mutation.release();
            // The inline publications retain shared catalog guards until
            // cleanup. DDL may already own the lane and be waiting for them.
            if (finish_indexed_wait) |finish| {
                const hook = opts.writer_lane_release_before_wait.?;
                finish(hook.ptr);
                finish_indexed_wait = null;
                // A fully inline publication can finish its bookkeeping on the
                // pinned runtime without checking out the writer lane again.
                // Visibility work that can write must run under the lease.
                const finish_without_lane = sync_targets.served_inline and sync_targets.all_indexes.len == 0 and
                    sync_targets.full_text_indexes.len == 0 and split_shadow_ticket == null and
                    opts.document_child_range_dispatcher == null and opts.transaction_resolution == null and
                    durable_replication_batch_payload == null and durable_replication_replay_payload == null and
                    deferred_replication_gates.gate_count == 0 and
                    !(queued_index_publication and pending_identity_visibility_summary != null) and
                    S.ownerField(self, "local_execution").*.replication_write_gate == null and
                    S.ownerField(self, "enrichment_runtime").* == null and
                    !S.ownerField(self, "core").*.index_manager.hasGroupSources() and
                    !S.ownerField(self, "core").*.index_manager.leann_replication and
                    (effective_req.sync_level != .full_index or S.ownerField(self, "text_merge_runtime").* != null) and
                    !S.ownerField(self, "core").*.hasGraphIndexes();
                // Only a write whose remaining work is the derived visibility
                // wait can finish on a replacement runtime; everything else
                // below is owed to this one.
                const replacement_shape: execution_resources.ReplacementShape = .{
                    .shadow_apply = split_shadow_ticket != null,
                    .child_range_dispatch = opts.document_child_range_dispatcher != null,
                    .transaction_resolution = opts.transaction_resolution != null,
                    .replication = durable_replication_batch_payload != null or durable_replication_replay_payload != null or
                        deferred_replication_gates.gate_count != 0 or
                        (!opts.bypass_replication_write_gate and S.ownerField(self, "local_execution").*.replication_write_gate != null),
                    .caller_visibility_completion = opts.visibility_completion != null,
                    .caller_replay = append_derived_replay and !S.ownerField(self, "executor").*.hasWorkers(),
                    .leann_coverage = opts.wait_for_sync_level and S.ownerField(self, "core").*.index_manager.waitOwesLeannCoverage(effective_req.sync_level),
                };
                const replacement_continuation: execution_resources.ReplacementContinuation = .{
                    .replay_sequence = if (append_derived_replay) sequence else 0,
                    .sync_level = if (opts.wait_for_sync_level) effective_req.sync_level else .write,
                    .enrichment_fully_precomputed = enrichment_fully_precomputed,
                    .refresh_identity_visibility = queued_index_publication and pending_identity_visibility_summary != null,
                    .targets = sync_targets.*,
                    .obligation_digest = admitted_obligation_digest,
                };
                const continuation = if (execution_resources.replacementContinuationEligible(replacement_shape)) &replacement_continuation else null;
                if (comptime @import("builtin").is_test) if (!finish_without_lane) if (execution_resources.test_before_indexed_resume) |test_hook|
                    test_hook.run(test_hook.ptr, continuation, committed_primary_sequence);
                if (!finish_without_lane) _ = hook.resume_after_indexed_wait.?(hook.ptr, false, continuation) catch |err| {
                    // Completion on a replacement belongs to the new runtime.
                    if (err == error.EnrichmentSourceChanged) exit.replay_durable = false;
                    return err;
                };
            }
            if (queued_index_publication and pending_identity_visibility_summary != null) {
                try self.lockApplyForPortableRuntime();
                defer S.ownerField(self, "core").*.unlockApply();
                const core = S.ownerField(self, "core").*;
                // A later member may already be durable. Read the current
                // committed summary instead of reinstalling a stale snapshot.
                core.identity_visibility.summary = doc_identity.visibilitySummaryFromStore(core.store) catch null;
                core.identity_visibility.clearLive();
                core.identity_visibility.clearNonvisible();
            }
            if (split_shadow_ticket) |ticket| {
                const apply_shadow_start_ns = monotonicTimeNs();
                applyCommittedBatchToShadowOrdered(self, materialized_derived_batch.?, ticket);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.apply_shadow_ns, apply_shadow_start_ns);
            }
            // Explicit derived-visibility waits are not part of foreground write
            // admission. Releasing here lets optional maintenance make progress
            // while `.full_index` deliberately waits below.
            exit.foreground_write.release();
            if (append_derived_replay)
                notifyQueryVisibilityTargetAdvancedScoped(
                    S.ownerField(self, "async_context").*,
                    sequence,
                    sync_targets.target_identities,
                    sync_targets.target_scope_known,
                );
            exit.target_delivered = true;
            releaseReplicationMutationShared(&exit.replication_mutation);
            if (builtin.is_test and opts.restore_staging != null and D.test_fail_restore_projection_apply.*) {
                D.test_fail_restore_projection_apply.* = false;
                return error.InjectedRestoreProjectionApplyFailure;
            }
            // Replay intent is locally durable at this point. Wake derived workers
            // before any remote hot-standby acknowledgment so HBC/full-text progress is
            // independent of response durability latency; explicit visibility
            // waits still occur only after the hot-standby gate below.
            if (append_derived_replay and S.ownerField(self, "executor").*.hasWorkers()) {
                const notify_executor_start_ns = monotonicTimeNs();
                notifyExecutorForSyncLevelWithDenseBulkDeferral(S.ownerField(self, "async_context").*, S.ownerField(self, "executor").*, effective_req.sync_level, sequence, sync_targets.*);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.executor_notify_ns, notify_executor_start_ns);
            }
            exit.executor_delivered = true;
            if (!opts.bypass_replication_write_gate) {
                const replication_ctx = self.batchContext();
                try deferred_replication_gates.waitForDurabilityAndAuthority(replication_ctx.replication_write_gate);
                if (opts.transaction_resolution != null or durable_replication_batch_payload != null or durable_replication_replay_payload != null) {
                    // The outbox is cleared only after every appended record has
                    // satisfied durability and the final authority recheck. Keep
                    // the cleanup atomic with other local DB mutations without
                    // retaining the apply lock across the remote wait above.
                    try lockApplyForOutboxRetirement(self);
                    defer S.ownerField(self, "core").*.unlockApply();
                    if (opts.transaction_resolution) |resolution| {
                        if (transaction_replication_batch_payload != null)
                            try S.ownerField(self, "core").*.clearTransactionReplicationOutbox(resolution.txn_id, .batch);
                        if (transaction_replication_replay_payload != null)
                            try S.ownerField(self, "core").*.clearTransactionReplicationOutbox(resolution.txn_id, .replay);
                    }
                    var durable_outbox_deletes: [2][]const u8 = undefined;
                    var durable_outbox_delete_count: usize = 0;
                    if (durable_replication_batch_outbox_key) |key| {
                        durable_outbox_deletes[durable_outbox_delete_count] = key;
                        durable_outbox_delete_count += 1;
                    }
                    if (durable_replication_replay_outbox_key) |key| {
                        durable_outbox_deletes[durable_outbox_delete_count] = key;
                        durable_outbox_delete_count += 1;
                    }
                    // The remote wait above already proved durability and
                    // authority; this clear is bookkeeping that is safe to
                    // lose on crash (the row is re-read and re-published,
                    // tolerated by the at-least-once replication adapter),
                    // so it rides along instead of forcing its own fsync
                    // (lite-single-commit-write-path.md §3.2a).
                    if (durable_outbox_delete_count != 0)
                        try S.ownerField(self, "core").*.store.putBatchWithReplayWithOptions(null, &.{}, durable_outbox_deletes[0..durable_outbox_delete_count], null, .{ .durability = .ride_along });
                }
            }
            if (opts.document_child_range_dispatcher) |dispatcher| {
                _ = try self.drainDocumentArtifactChildRangeOutbox(dispatcher, 0);
            }
            if (append_derived_replay) {
                var pressure_ctx = self.batchContext();
                const backlog_pressure_start_ns = monotonicTimeNs();
                try self.markPrecomputedEnrichmentAppliedForSync(effective_req.sync_level, sequence);
                try applyDerivedBacklogPressureContext(&pressure_ctx, sequence, effective_req.sync_level, sync_targets.*);
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.backlog_pressure_ns, backlog_pressure_start_ns);
            }
            const wait_sync_start_ns = monotonicTimeNs();
            // Only an inline participant can publish with this primary write.
            // The visibility barrier drives every remaining consumer through
            // the ordered journal. A later waiter may already have published
            // our sequence, so never dispatch a captured batch after commit.
            if (append_derived_replay and opts.wait_for_sync_level) {
                const sync_wait_start_ns = monotonicTimeNs();
                if (opts.visibility_completion) |completion| {
                    std.debug.assert(completion.sequence == null);
                    completion.sequence = sequence;
                    completion.sync_level = effective_req.sync_level;
                    completion.enrichment_fully_precomputed = enrichment_fully_precomputed;
                    completion.targets = sync_targets.*;
                    sync_targets.* = .{};
                } else {
                    const sync_span = write_stage_profile.begin(.wait_sync_level);
                    defer sync_span.end();
                    try self.waitForSyncLevelWithCancellation(effective_req.sync_level, sequence, sync_targets.*, opts.visibility_cancellation, enrichment_fully_precomputed);
                }
                if (profile) |active_profile| recordProfileNs(profile, &active_profile.sync_wait_ns, sync_wait_start_ns);
            }
            if (profile) |active_profile| recordProfileNs(profile, &active_profile.wait_sync_ns, wait_sync_start_ns);
            if (append_derived_replay) {
                if (S.ownerField(self, "enrichment_runtime").*) |runtime| {
                    const notify_enrichment_start_ns = monotonicTimeNs();
                    runtime.notifySequence(sequence);
                    if (profile) |active_profile| recordProfileNs(profile, &active_profile.notify_enrichment_ns, notify_enrichment_start_ns);
                }
                self.notifyResolverReplayRuntimes(sequence);
            }
        }

        pub fn batchInternalWithPreparationAllocator(
            self: anytype,
            req: types.BatchRequest,
            profile: ?*BatchProfile,
            opts: BatchExecutionOptions,
            allocator_guard: *PreparedRowAllocator,
        ) anyerror!void {
            if (req.commit_requires == .direct_enrichments)
                try @import("commit_requirements.zig").validateRequestBounds(req);
            if (req.commit_requires == .direct_enrichments and req.prepared_enrichments_json == null and opts.preparation_capture == null and
                (opts.ordered_apply_receipt != null or opts.replication_applied_lsn_marker != null or
                    opts.bypass_replication_write_gate or opts.transaction_resolution != null or
                    opts.document_child_range_dispatcher != null or
                    S.ownerField(self, "local_execution").*.artifact_publication_dispatcher != null or
                    S.ownerField(self, "local_execution").*.replication_async_batch_mirror != null or
                    S.ownerField(self, "local_execution").*.replication_async_effect_mirror != null))
                return error.UnsupportedCommitRequirement;
            try types.validateMergeArtifacts(req);
            const max_prepared_generation_retries = 2;
            var retry_count: usize = 0;
            // Keep provider results across optimistic retries under their
            // captured input, revision, epoch and forced document incarnation.
            // Unrelated catalog churn reuses valid work; a new target cannot
            // relabel the preceding attempt's result.
            var generated_memo = GeneratedEmbeddingMemo.init(allocator_guard.allocator());
            generated_memo.context = opts.preparation_context;
            // Cache restoration is an internal preservation operation. Ordinary
            // writes and explicit regeneration retain their provider semantics.
            generated_memo.reuse_stored_artifacts = if (opts.restore_staging) |admission| !admission.rewrite and admission.population == null else false;
            defer generated_memo.deinit();
            while (true) {
                var disposition: execution_resources.PreparedCommitDisposition = .{};
                var attempt_options = opts;
                attempt_options.prepared_commit_disposition = &disposition;
                self.batchInternalPrepared(req, profile, attempt_options, &generated_memo, allocator_guard) catch |err| {
                    if (disposition.deferred_source) |session| {
                        defer disposition.source_mutation.?.release();
                        defer session.release();
                        if (err != error.VectorPayloadAdmissionPending or disposition.state != .preparing) return err;
                        try opts.visibility_cancellation.check();
                        // The DB apply guard and backend writer have unwound.
                        // Stage the immutable inputs, then reauthorize and rebuild
                        // the primary transaction against its current generation.
                        const trace = types.write_stall_trace;
                        const previous = trace.enter(trace.batch(req.writes));
                        defer _ = trace.enter(previous);
                        trace.sourcePhase("source_deferred_prepare");
                        try session.store.vtable.prepare(session.store.ptr, session.prepared.keys());
                        trace.sourcePhase("source_deferred_prepared");
                        continue;
                    }
                    if (opts.checked_native_atomic != null or !disposition.permitsPreparationRetry(err) or retry_count >= max_prepared_generation_retries) return err;
                    retry_count += 1;
                    continue;
                };
                // Completion errors happen after commit. Keep this outside the
                // preparation retry handler so they cannot replay the user batch.
                try self.finishBatchGraphEndpointCleanup(req, opts);
                return;
            }
        }

        pub fn clearActiveIndexRepairsLocked(self: anytype) void {
            var it = S.ownerField(self, "active_index_repairs").*.keyIterator();
            while (it.next()) |key_ptr| S.ownerField(self, "alloc").*.free(@constCast(key_ptr.*));
            S.ownerField(self, "active_index_repairs").*.clearRetainingCapacity();
        }

        pub fn clearBulkIngestIdentityAllNewLocked(self: anytype) void {
            S.ownerField(self, "bulk_identity").*.reset(S.ownerField(self, "alloc").*);
        }

        fn lockApplyForOutboxRetirement(self: anytype) !void {
            try self.lockApplyForPortableRuntime();
            errdefer S.ownerField(self, "core").*.unlockApply();
            // Delivery can finish before this lock is granted. A former writer
            // must leave the obligation for recovery. Recovery itself may run
            // while an append is pending and foreground writes are suspended.
            try enforceReplicationWriteGateOptional(S.ownerField(self, "local_execution").*.replication_write_gate);
        }

        pub fn clearDurableReplicationOutbox(self: anytype, key: []const u8) !void {
            try lockApplyForOutboxRetirement(self);
            defer S.ownerField(self, "core").*.unlockApply();
            try durable_outbox_store.clearPublished(S.ownerField(self, "core").*.store, key);
        }

        pub fn clearLiveDocSetCache(self: anytype) void {
            S.ownerField(self, "core").*.identity_visibility.clearLive();
        }

        pub fn clearNonVisibleDocSetCache(self: anytype) void {
            S.ownerField(self, "core").*.identity_visibility.clearNonvisible();
        }

        pub fn enforcePortableRuntimeGate(self: anytype) !void {
            if (S.ownerField(self, "local_execution").*.vector_migration_reopen_required.load(.acquire)) return error.VectorMigrationRecoveryRequired;
            try enforcePortableRuntimeGateOptional(&S.ownerField(self, "async_context").*.portable_runtime_activation_pending);
            if (S.ownerField(self, "local_execution").*.graph_merge_import_recovery_pending.load(.acquire)) return error.GraphMaintenanceInProgress;
            // A read-only handle can predate the writer's import. Its local flag
            // cannot observe publication, so consult the shared durable fence.
            if (openModeRequiresReadOnlyBackends(S.ownerField(self, "open_mode").*)) {
                const pending = S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, graph_merge_import_recovery_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                if (pending) |record| {
                    S.ownerField(self, "alloc").*.free(record);
                    return error.GraphMaintenanceInProgress;
                }
            }
        }

        const merge_contract = @import("merge_contract.zig");

        // Both projection before proposal and ordered apply must prove the same
        // bijection. A field can still be in the primary JSON or have been
        // stripped, with only its canonical authored artifact retained.
        const AuthoredMergeRow = struct {
            expected: std.StringHashMapUnmanaged([]const u8) = .empty,
            supplied: std.ArrayListUnmanaged(@import("timeline_vector_proof.zig").Supplied) = .empty,

            fn attach(
                self: *@This(),
                scratch: std.mem.Allocator,
                a: std.mem.Allocator,
                manager: anytype,
                catalog: merge_contract.TimelineVectorCatalog,
                key: []const u8,
                extracted: *mapper.ExtractedWrite,
                sidecar: merge_contract.TimelineVector,
            ) !bool {
                const input = (try catalog.authored(scratch, sidecar)) orelse return false;
                if (input.supplied) |slot| try self.supplied.append(scratch, .{ .document = key, .name = slot.name });
                try self.expected.put(scratch, sidecar.key, sidecar.value);
                types.SplitReplicationContext.embeddings.attachAuthoredVector(
                    a,
                    manager,
                    key,
                    extracted,
                    sidecar,
                    .timeline,
                    input.supplied,
                ) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidMergePage,
                };
                return true;
            }

            fn match(self: *@This(), artifacts: []const types.BatchWrite) !void {
                // The mapper may see a retained direct field and the
                // same explicit vector. Require a byte-exact bijection.
                for (artifacts) |artifact| {
                    const expected = self.expected.fetchRemove(artifact.key) orelse return error.InvalidMergePage;
                    if (!std.mem.eql(u8, artifact.value, expected.value)) return error.InvalidMergePage;
                }
                if (self.expected.count() != 0) return error.InvalidMergePage;
            }
        };

        fn encodeAuthoredVectors(a: std.mem.Allocator, key: []const u8, extracted: *mapper.ExtractedWrite, artifacts: *std.ArrayListUnmanaged(types.BatchWrite)) !void {
            for (extracted.dense_embeddings) |*embedding| {
                if (embedding.artifact_key != null) continue;
                embedding.artifact_key = try appendEmbeddingArtifactWrite(
                    a,
                    artifacts,
                    key,
                    key,
                    embedding.index_name,
                    "_embeddings",
                    null,
                    .authored,
                    embedding.vector,
                );
            }
            for (extracted.sparse_embeddings) |*embedding| {
                if (embedding.artifact_key != null) continue;
                embedding.artifact_key = try appendSparseEmbeddingArtifactWrite(
                    a,
                    artifacts,
                    key,
                    embedding.index_name,
                    .authored,
                    embedding.indices,
                    embedding.values,
                );
            }
        }

        /// An explicit vector may be absent altogether, even on a page
        /// carrying other generated outputs. Re-project every row against
        /// the receiver's catalog before it enters the replicated log.
        pub fn checkMergeAuthoredVectors(
            a: std.mem.Allocator,
            manager: *index_manager_mod.IndexManager,
            plan: *const index_manager_mod.IndexManager.WritePlanSnapshot,
            catalog: merge_contract.TimelineVectorCatalog,
            require_receipts: bool,
            row: merge_contract.TimelineDocument,
        ) ![]const @import("timeline_vector_proof.zig").Supplied {
            const root = try std.json.parseFromSliceLeaky(std.json.Value, a, row.value, .{ .parse_numbers = false });
            var extracted = try mapper.extractWriteFromParsed(a, row.key, row.value, root);
            try plan.*.appendIndexFieldEmbeddingsFromParsedToExtractedWrite(a, row.key, root, &extracted);
            var check = AuthoredMergeRow{};
            for (row.vectors) |vector| {
                if (vector.isGraph() or @import("timeline_vector_proof.zig").Frame.tagged(vector.value)) continue;
                if (!try check.attach(a, a, manager, catalog, row.key, &extracted, vector)) continue;
                // Only active authored outputs mint a local receipt.
                if (require_receipts and (row.timestamp == null or row.timestamp.?.version == 0))
                    return error.InvalidMergePage;
            }
            try index_manager_mod.IndexManager.validateExternalVectorSpacesInPlan(a, plan, extracted.dense_embeddings, root);
            var artifacts: std.ArrayListUnmanaged(types.BatchWrite) = .empty;
            try encodeAuthoredVectors(a, row.key, &extracted, &artifacts);
            try check.match(artifacts.items);
            return check.supplied.items;
        }

        pub fn enforceReplicationWriteGate(self: anytype) !void {
            try self.enforcePortableRuntimeGate();
            try enforceReplicationWriteGateOptional(S.ownerField(self, "local_execution").*.replication_write_gate);
            if (S.ownerField(self, "async_context").*.primary_replication_append_pending.load(.acquire)) return error.ReplicationPublisherUnavailable;
        }

        pub fn enforceRowPolicyMutationLocked(
            self: anytype,
            schema_view: schema_registry_mod.SchemaView,
            req: types.BatchRequest,
            prepared_rows: ?[]?mapper.PreparedRelationalWrite,
            prepared_effects: ?[]const PreparedRowEffects,
            principal: *const row_policy_authority_mod.Payload,
        ) !void {
            if (principal.access != .write or req.graph_writes.len != 0 or req.graph_deletes.len != 0 or
                req.merge_artifacts.len != 0 or req.online_source != null or req.restore_staging != null)
                return error.RowPolicyAuthenticationRequired;
            if (schema_view.storageMode() == .relational and req.writes.len != 0 and (prepared_rows == null or prepared_rows.?.len != req.writes.len))
                return error.RowPolicyMutationUnsupported;
            const bundle = if (S.ownerField(self, "local_execution").*.row_policy_bundle) |*installed| installed else return error.RowPolicyCatalogChanged;
            const schema = schema_view.tableSchema().*;
            var requirements = try @import("row_policy_bundle.zig").MutationRequirements.init(S.ownerField(self, "alloc").*, req.predicates, principal, bundle.parsed.value.records);
            defer requirements.deinit(S.ownerField(self, "alloc").*);
            const select_check = if (requirements.needsSelect()) try bundle.captureEvaluationAtSchemaView(S.ownerField(self, "alloc").*, schema_view, principal, .select) else null;
            defer if (select_check) |evaluation| evaluation.deinit();
            var insert_check = try bundle.captureEvaluationAtSchemaView(S.ownerField(self, "alloc").*, schema_view, principal, .insert);
            defer insert_check.deinit();
            var update_old = try bundle.captureEvaluationAtSchemaView(S.ownerField(self, "alloc").*, schema_view, principal, .update_old);
            defer update_old.deinit();
            var update_new = try bundle.captureEvaluationAtSchemaView(S.ownerField(self, "alloc").*, schema_view, principal, .update_new);
            defer update_new.deinit();
            var delete_old = try bundle.captureEvaluationAtSchemaView(S.ownerField(self, "alloc").*, schema_view, principal, .delete);
            defer delete_old.deinit();
            var probe = try S.ownerField(self, "core").*.store.beginProbeTxn();
            defer probe.abort();
            for (req.writes, 0..) |write, i| {
                if (isMetadataKey(write.key)) return error.RowPolicyMutationUnsupported;
                const requirement = try requirements.forKey(write.key);
                if (requirement.isDelete()) return error.RowPolicyAuthenticationRequired;
                // When the caller already encoded this write's store key into
                // preparation.effects (the relational preprepared-rows path),
                // borrow it instead of re-encoding and re-acquiring a schema
                // view for the exact same key. The cache is owned by the
                // caller's PreparedBatchResources and freed/transferred there;
                // only a freshly-encoded key (document mode, or no cache) is
                // freed here.
                const cached_store_key: ?[]const u8 = if (prepared_effects) |effects| effects[i].store_key else null;
                const store_key = cached_store_key orelse try encodeStoreLookupKeyAlloc(self, S.ownerField(self, "alloc").*, write.key);
                defer if (cached_store_key == null) S.ownerField(self, "alloc").*.free(store_key);
                const old_bytes: ?[]const u8 = probe.getLeased(store_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                if (schema.storage_mode == .document) {
                    if (old_bytes != null and requirement.isInsert() or old_bytes == null and requirement.isUpdate()) return error.RowPolicyDenied;
                    try row_policy_bundle_mod.requireDocumentMutation(old_bytes, write.value, insert_check, update_old, update_new, delete_old, if (requirement.requiresSelect()) select_check else null);
                    continue;
                }
                if (old_bytes) |bytes| {
                    if (requirement.isInsert()) return error.RowPolicyDenied;
                    var physical = try row_policy_bundle_mod.PhysicalRow.init(S.ownerField(self, "core").*, schema_view, bytes);
                    defer physical.deinit();
                    const old = physical.row;
                    if (!try update_old.permits(old)) return error.RowPolicyDenied;
                    if (requirement.requiresSelect() and !try select_check.?.permits(old)) return error.RowPolicyDenied;
                }
                if (old_bytes == null and requirement.isUpdate()) return error.RowPolicyDenied;
                const prepared = prepared_rows.?[i] orelse return error.RowPolicyMutationUnsupported;
                const new = try relational_row_codec.ordinalRowViewTrusted(prepared.packed_row, schema, schema_view.physicalLayout());
                if (!try (if (old_bytes != null) update_new else insert_check).permits(new))
                    return error.RowPolicyDenied;
                if (requirement.requiresSelect() and !try select_check.?.permits(new)) return error.RowPolicyDenied;
            }
            for (req.deletes) |key| {
                if (isMetadataKey(key)) return error.RowPolicyMutationUnsupported;
                const requirement = try requirements.forKey(key);
                if (requirement.isInsert() or requirement.isUpdate()) return error.RowPolicyAuthenticationRequired;
                const store_key = try encodeStoreLookupKeyAlloc(self, S.ownerField(self, "alloc").*, key);
                defer S.ownerField(self, "alloc").*.free(store_key);
                const bytes = probe.getLeased(store_key) catch |err| switch (err) {
                    error.NotFound => continue,
                    else => return err,
                };
                if (schema.storage_mode == .document) {
                    try row_policy_bundle_mod.requireDocumentMutation(bytes, null, insert_check, update_old, update_new, delete_old, if (requirement.requiresSelect()) select_check else null);
                    continue;
                }
                var physical = try row_policy_bundle_mod.PhysicalRow.init(S.ownerField(self, "core").*, schema_view, bytes);
                defer physical.deinit();
                const old = physical.row;
                if (!try delete_old.permits(old)) return error.RowPolicyDenied;
                if (requirement.requiresSelect() and !try select_check.?.permits(old)) return error.RowPolicyDenied;
            }
        }

        pub fn ensureDurableReplicationStartupBarrier(self: anytype) !void {
            // A failed primary append must complete before a later mutation can
            // overtake its afterimage in the hot-standby tail.
            while (S.ownerField(self, "async_context").*.primary_replication_append_pending.load(.acquire)) {
                // The admission flag closes an ordering gap, not a hint-only
                // spin loop. Force a bounded truth scan even if another hint
                // is stale or staging aborted before its transaction commit.
                S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.store(true, .release);
                try self.flushDurableReplicationOutboxes();
            }
            if (!S.ownerField(self, "local_execution").*.durable_replication_startup_barrier_pending.load(.acquire) and
                !S.ownerField(self, "local_execution").*.row_policy_replication_outbox_pending.load(.acquire)) return;
            const io = S.ownerField(self, "backend_runtime").*.io() orelse std.Options.debug_io;
            S.ownerField(self, "local_execution").*.durable_replication_flush_mutex.lockUncancelable(io);
            defer S.ownerField(self, "local_execution").*.durable_replication_flush_mutex.unlock(io);
            if (!S.ownerField(self, "local_execution").*.durable_replication_startup_barrier_pending.load(.acquire) and
                !S.ownerField(self, "local_execution").*.row_policy_replication_outbox_pending.load(.acquire)) return;
            while (true) {
                while (S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.load(.acquire))
                    try self.flushDurableReplicationOutboxesLocked();
                // Close the race with a policy commit that published its flag just
                // after the final scan. The same apply fence orders that commit
                // and the flag clear against subsequent row writers.
                try self.lockApplyForPortableRuntime();
                const empty = !S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.load(.acquire);
                if (empty) {
                    S.ownerField(self, "local_execution").*.durable_replication_startup_barrier_pending.store(false, .release);
                    S.ownerField(self, "local_execution").*.row_policy_replication_outbox_pending.store(false, .release);
                }
                S.ownerField(self, "core").*.unlockApply();
                if (empty) return;
            }
        }

        pub fn failIfIdentityOrdinalExhaustedForNewUpserts(self: anytype, doc_ids: []const []const u8) !void {
            if (doc_ids.len == 0) return;
            var txn = try S.ownerField(self, "core").*.store.beginProbeTxn();
            defer txn.abort();
            try failIfIdentityOrdinalExhaustedForNewUpsertsTxn(self, &txn, doc_ids);
        }

        /// Same as `failIfIdentityOrdinalExhaustedForNewUpserts`, reading
        /// through an already-open probe/read transaction instead of
        /// opening (and aborting) its own. perf/lwa-write-overhead: lets a
        /// mutation's own prep phase share one transaction across this and
        /// its other read-only checks instead of paying a separate overlay
        /// pin/unpin for each.
        pub fn failIfIdentityOrdinalExhaustedForNewUpsertsTxn(self: anytype, txn: anytype, doc_ids: []const []const u8) !void {
            if (doc_ids.len == 0) return;

            const raw_next = txn.get(internal_keys.identity_next_ordinal_key[0..]) catch |err| switch (err) {
                error.NotFound => return,
                else => return err,
            };
            if (raw_next.len != @sizeOf(doc_identity.DocOrdinal)) return error.InvalidDocIdentity;
            const next_ordinal = std.mem.readInt(doc_identity.DocOrdinal, raw_next[0..4], .big);
            if (next_ordinal != 0 and next_ordinal < std.math.maxInt(doc_identity.DocOrdinal)) return;

            var seen = std.StringHashMapUnmanaged(void).empty;
            defer seen.deinit(S.ownerField(self, "alloc").*);
            for (doc_ids) |doc_id| {
                if (seen.contains(doc_id)) continue;
                try seen.put(S.ownerField(self, "alloc").*, doc_id, {});
                if (try doc_identity.lookupOrdinalTxn(S.ownerField(self, "alloc").*, txn, doc_id) != null) continue;
                return error.DocOrdinalExhausted;
            }
        }

        /// Complete only the exact Raft-authored future-schema intent. The
        /// old durable schema/bundle remain intact until this single commit.
        pub fn finalizePendingRowPolicySchemaPairLocked(self: anytype, expected: row_policy_bundle_mod.Receipt) !?row_policy_bundle_mod.Receipt {
            const alloc = S.ownerField(self, "alloc").*;
            const core = S.ownerField(self, "core").*;
            const raw = core.store.get(alloc, row_policy_bundle_mod.candidate_key) catch |err| switch (err) {
                error.NotFound => return null,
                else => return err,
            };
            defer alloc.free(raw);
            var parsed = try record_reader.parseFromSlice(@import("../../system_catalog/policies.zig").InstallSnapshot, alloc, raw, .{ .ignore_unknown_fields = false });
            defer parsed.deinit();
            const pair = parsed.value.schema_pair orelse return null;
            if (expected.phase != .serving_install or parsed.value.phase != .serving_install or
                expected.table_id != parsed.value.table_id or expected.generation != parsed.value.policy_generation or
                expected.catalog_epoch != parsed.value.catalog_epoch) return error.RowPolicyCatalogChanged;
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(raw, &digest, .{});
            if (!std.mem.eql(u8, &digest, &expected.bundle_digest)) return error.RowPolicyCatalogChanged;
            const native = @import("../schema.zig");
            const schemas = try pair.materialize(alloc);
            defer native.freeSchema(alloc, schemas.before);
            defer native.freeSchema(alloc, schemas.after);
            const observed_schema = core.schema orelse return error.RowPolicyCatalogChanged;
            const observed = try native.serializeSchema(alloc, observed_schema);
            defer alloc.free(observed);
            std.crypto.hash.Blake3.hash(observed, &digest, .{});
            if (!std.mem.eql(u8, &digest, &pair.before_schema_digest)) return error.RowPolicyCatalogChanged;
            var installed = try row_policy_bundle_mod.Installed.init(alloc, raw, core.identity_namespace.table_id, schemas.after);
            var installed_owned = true;
            defer if (installed_owned) installed.deinit();
            const public_schema = @import("../../schema/mod.zig");
            const versioned = try public_schema.versionedSchemaKeyAlloc(alloc, schemas.after.version);
            defer alloc.free(versioned);
            var receipt_buffer: [128]u8 = undefined;
            const receipt_key = try expected.key(&receipt_buffer);
            const encoded_receipt = expected.encode();
            const writes = [_]docstore_mod.KVPair{
                .{ .key = internal_keys.public_schema_json_key, .value = pair.after_schema_json },
                .{ .key = versioned, .value = pair.after_schema_json },
                .{ .key = row_policy_bundle_mod.key, .value = raw },
                .{ .key = receipt_key, .value = &encoded_receipt },
            };
            var prepared = try core.prepareSchemaMetadataAtVersion(schemas.after, &writes, schemas.before.version);
            defer prepared.deinit();
            const core_mod = @import("core.zig");
            var recovery = if (S.ownerField(self, "transaction_recovery_identity_context").* != null)
                try core_mod.PreparedRecoveryRelationalState.init(S.ownerField(self, "runtime_alloc").*, schemas.after.relational_columns, schemas.after.version)
            else
                null;
            defer if (recovery) |*state| state.deinit();
            _ = try core.commitPreparedSchemaMetadataPolicy(&prepared, &writes, &.{ row_policy_bundle_mod.pending_key, row_policy_bundle_mod.candidate_key }, .{
                .table_id = expected.table_id,
                .before_schema_version = schemas.before.version,
                .before_schema_digest = pair.before_schema_digest,
                .after_schema_digest = pair.after_schema_digest,
                .before_policy_generation = pair.before_policy_generation,
                .before_catalog_epoch = pair.before_catalog_epoch,
                .policy_generation = expected.generation,
                .catalog_epoch = expected.catalog_epoch,
            });
            if (S.ownerField(self, "transaction_recovery_identity_context").*) |context| {
                if (recovery) |*state| context.installPreparedRelationalState(state) else unreachable;
            }
            if (S.ownerField(self, "local_execution").*.row_policy_bundle) |*old| old.deinit();
            S.ownerField(self, "local_execution").*.row_policy_bundle = installed;
            installed_owned = false;
            try S.ownerField(self, "local_execution").*.row_policy_gate.publishCommitted(core.table_catalog);
            return expected;
        }

        pub fn finalizePendingRowPolicyReceiptLocked(self: anytype, expected: row_policy_bundle_mod.Receipt) !row_policy_bundle_mod.Receipt {
            const pending = (try self.pendingRowPolicyReceipt()) orelse return error.NotFound;
            if (!std.meta.eql(pending, expected)) return error.RowPolicyCatalogChanged;
            if (!S.ownerField(self, "local_execution").*.row_policy_gate.quiesced()) return error.RowPolicyReadersActive;
            var manager = try S.ownerField(self, "core").*.initTxnManager();
            defer manager.deinit();
            if (try manager.hasSchemaLeases()) return error.RowPolicyReadersActive;
            if (try self.finalizePendingRowPolicySchemaPairLocked(expected)) |receipt| return receipt;
            const schema = S.ownerField(self, "core").*.schema orelse return error.RowPolicyCatalogChanged;
            const bundle_bytes = try S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, row_policy_bundle_mod.key);
            defer S.ownerField(self, "alloc").*.free(bundle_bytes);
            var installed = try row_policy_bundle_mod.Installed.init(S.ownerField(self, "alloc").*, bundle_bytes, S.ownerField(self, "core").*.identity_namespace.table_id, schema);
            var installed_owned = true;
            defer if (installed_owned) installed.deinit();
            const publication = installed.parsed.value;
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(bundle_bytes, &digest, .{});
            if (publication.table_id != expected.table_id or
                publication.policy_generation != expected.generation or
                publication.catalog_epoch != expected.catalog_epoch or
                publication.phase != expected.phase or
                !std.mem.eql(u8, &digest, &expected.bundle_digest)) return error.RowPolicyCatalogChanged;
            const previous = S.ownerField(self, "core").*.table_catalog;
            if (previous.row_policy_phase != .preparing or
                previous.row_policy_generation != expected.generation or
                previous.row_policy_catalog_epoch != expected.catalog_epoch or
                previous.active_schema_version != publication.schema_version) return error.RowPolicyCatalogChanged;
            var next = previous;
            next.row_policy_phase = switch (publication.phase) {
                .pending_install, .pending_disable, .serving_disable => .preparing,
                .serving_install, .active => .active,
                .disabled => .disabled,
            };
            next.generation +|= 1;
            const catalog_bytes = try next.encodeDurable();
            const encoded_receipt = expected.encode();
            var receipt_key_buf: [128]u8 = undefined;
            const receipt_key = try expected.key(&receipt_key_buf);
            // Limit abort cleanup to the lifetime of the write transaction.
            // A subsequent publication failure must never abort a committed txn.
            {
                var txn = try S.ownerField(self, "core").*.store.beginWriteTxn();
                errdefer txn.abort();
                try txn.put(receipt_key, &encoded_receipt);
                try txn.put(table_catalog_mod.key, catalog_bytes.slice());
                try txn.delete(row_policy_bundle_mod.pending_key);
                try txn.commit();
            }
            S.ownerField(self, "core").*.table_catalog = next;
            if (next.row_policy_phase != .preparing) {
                if (S.ownerField(self, "local_execution").*.row_policy_bundle) |*old| old.deinit();
                S.ownerField(self, "local_execution").*.row_policy_bundle = if (next.row_policy_phase == .active) installed else null;
                if (next.row_policy_phase == .active) installed_owned = false;
                try S.ownerField(self, "local_execution").*.row_policy_gate.publishCommitted(next);
            }
            return expected;
        }

        pub fn flushDurableReplicationOutboxes(self: anytype) !void {
            if (S.ownerField(self, "async_context").*.primary_replication_outbox_pending.load(.acquire)) S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.store(true, .release);
            if (!S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.load(.acquire)) return;
            const io = S.ownerField(self, "backend_runtime").*.io() orelse std.Options.debug_io;
            S.ownerField(self, "local_execution").*.durable_replication_flush_mutex.lockUncancelable(io);
            defer S.ownerField(self, "local_execution").*.durable_replication_flush_mutex.unlock(io);
            try self.flushDurableReplicationOutboxesLocked();
        }

        pub fn flushDurableReplicationOutboxesLocked(self: anytype) !void {
            if (!S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.load(.acquire)) return;
            // Keep the existing per-flush record quota. Byte-limited pages only
            // split capture into shorter apply-lock holds and release memory
            // between deliveries.
            var remaining: usize = @import("durable_outbox.zig").replication_outbox_recovery_batch_size;
            while (remaining != 0) {
                const consumed = try flushDurableReplicationPage(self, remaining);
                if (consumed == 0) return;
                remaining -= consumed;
            }
        }

        fn flushDurableReplicationPage(self: anytype, limit: usize) !usize {
            try self.lockApplyForPortableRuntime();
            var apply_held = true;
            errdefer if (apply_held) S.ownerField(self, "core").*.unlockApply();
            var page = try durable_outbox_store.readPendingLimit(S.ownerField(self, "alloc").*, S.ownerField(self, "core").*.store, limit);
            defer page.deinit(S.ownerField(self, "alloc").*);
            const batch_raw = page.legacy_batch;
            const replay_raw = page.legacy_replay;
            const schema_raw = page.legacy_schema;
            const pending = page.entries;
            const any_pending = !page.isEmpty();
            if (!any_pending) {
                S.ownerField(self, "local_execution").*.durable_replication_outbox_maybe.store(false, .release);
                S.ownerField(self, "async_context").*.primary_replication_outbox_pending.store(false, .release);
                S.ownerField(self, "async_context").*.primary_replication_append_pending.store(false, .release);
            }
            S.ownerField(self, "core").*.unlockApply();
            apply_held = false;
            if (!any_pending) return 0;

            const batch_outbox = if (batch_raw) |raw| try decodeDurableReplicationOutbox(raw) else null;
            const replay_outbox = if (replay_raw) |raw| try decodeDurableReplicationOutbox(raw) else null;
            const schema_outbox = if (schema_raw) |raw| try decodeDurableReplicationOutbox(raw) else null;

            if (batch_outbox != null) {
                const mirror = S.ownerField(self, "local_execution").*.replication_async_batch_mirror orelse return error.ReplicationPublisherUnavailable;
                if (!replicationMirrorRequiresDurableOutbox(mirror)) return error.ReplicationPublisherUnavailable;
            }
            if (replay_outbox != null) {
                const mirror = S.ownerField(self, "local_execution").*.replication_async_effect_mirror orelse return error.ReplicationPublisherUnavailable;
                if (!replicationMirrorRequiresDurableOutbox(mirror)) return error.ReplicationPublisherUnavailable;
            }
            if (schema_outbox != null) {
                const mirror = S.ownerField(self, "local_execution").*.replication_async_metadata_mirror orelse return error.ReplicationPublisherUnavailable;
                if (!replicationMirrorRequiresDurableOutbox(mirror)) return error.ReplicationPublisherUnavailable;
            }
            // Recovery delivers the unlogged effect that closes foreground writes.
            try self.enforcePortableRuntimeGate();
            try enforceReplicationWriteGateOptional(S.ownerField(self, "local_execution").*.replication_write_gate);

            if (batch_outbox) |outbox| {
                var ctx = self.batchContext();
                try recoverDurableReplicationOutboxContext(&ctx, S.ownerField(self, "local_execution").*.replication_async_batch_mirror.?, outbox, .batch);
                try self.clearDurableReplicationOutbox(replication_batch_outbox_key);
            }
            if (replay_outbox) |outbox| {
                var ctx = self.batchContext();
                try recoverDurableReplicationOutboxContext(&ctx, S.ownerField(self, "local_execution").*.replication_async_effect_mirror.?, outbox, .replay);
                try self.clearDurableReplicationOutbox(replication_replay_outbox_key);
            }
            if (schema_outbox) |outbox| {
                var ctx = self.batchContext();
                try recoverDurableReplicationOutboxContext(&ctx, S.ownerField(self, "local_execution").*.replication_async_metadata_mirror.?, outbox, .schema);
                try self.clearDurableReplicationOutbox(replication_schema_outbox_key);
            }

            for (pending) |entry| {
                const kind = try durableReplicationOutboxKindFromKey(entry.key);
                const outbox = try decodeDurableReplicationOutbox(entry.value);
                var ctx = self.batchContext();
                if (kind == .primary_effect and ctx.replication_async_effect_mirror == null) {
                    const binding = S.ownerField(self, "local_execution").*.context_replication;
                    ctx.replication_async_effect_mirror = binding.mirror;
                    if (binding.gate) |gate| ctx.replication_write_gate = gate;
                }
                const mirror = switch (kind) {
                    .batch, .restore_batch => S.ownerField(self, "local_execution").*.replication_async_batch_mirror,
                    .replay, .primary_effect => ctx.replication_async_effect_mirror,
                    .schema, .row_policy, .metadata_control => S.ownerField(self, "local_execution").*.replication_async_metadata_mirror,
                } orelse return error.ReplicationPublisherUnavailable;
                if (kind != .restore_batch and kind != .primary_effect and kind != .row_policy and kind != .metadata_control and !replicationMirrorRequiresDurableOutbox(mirror)) return error.ReplicationPublisherUnavailable;
                try recoverDurableReplicationOutboxContext(&ctx, mirror, outbox, kind);
                // The key names this exact mutation, so concurrent publishers cannot
                // replace the record which this recovery pass is about to remove.
                try self.clearDurableReplicationOutbox(entry.key);
            }
            return if (page.byte_limited) pending.len else 0;
        }

        // Transaction sidecars previously contained the raw batch JSON or
        // change journal. Only those payloads may take the legacy path.
        // The general AHO1/2 envelopes never belonged to transaction keys.
        fn transactionPending(alloc: Allocator, raw: []const u8, kind: transactions_mod.ReplicationOutboxKind) !?DurableReplicationOutbox {
            const trimmed = std.mem.trim(u8, raw, &std.ascii.whitespace);
            if (trimmed.len > 0 and trimmed[0] == '{') {
                if (!try std.json.validate(alloc, trimmed)) return error.InvalidHAOutbox;
                return null;
            }
            if (kind == .replay and change_journal_mod.looksLikeBinaryRecord(raw)) {
                var record = try change_journal_mod.decodeBinaryRecordBorrowed(alloc, raw);
                defer record.deinit();
                return null;
            }
            const pending = try decodeDurableReplicationOutbox(raw);
            if (pending.authority == null) return error.InvalidHAOutbox;
            return pending;
        }

        pub fn flushTransactionReplicationOutbox(self: anytype, txn_id: transactions_mod.TxnId) !void {
            var outbox = try S.ownerField(self, "core").*.loadTransactionReplicationOutbox(S.ownerField(self, "alloc").*, txn_id);
            defer outbox.deinit(S.ownerField(self, "alloc").*);
            if (outbox.batch_payload == null and outbox.replay_payload == null) return;

            // An outbox entry is a durable synchronous-replication obligation. Do
            // not silently discard it if a restart temporarily removes or
            // downgrades the corresponding mirror configuration.
            if (outbox.batch_payload != null) {
                const mirror = S.ownerField(self, "local_execution").*.replication_async_batch_mirror orelse return error.ReplicationPublisherUnavailable;
                if (!replicationMirrorSyncEnabled(mirror)) return error.ReplicationPublisherUnavailable;
            }
            if (outbox.replay_payload != null) {
                const mirror = S.ownerField(self, "local_execution").*.replication_async_effect_mirror orelse return error.ReplicationPublisherUnavailable;
                if (!replicationMirrorSyncEnabled(mirror)) return error.ReplicationPublisherUnavailable;
            }
            try self.enforceReplicationWriteGate();
            var ctx = self.batchContext();
            if (outbox.batch_payload != null) try preflightReplicationMirrorSyncCommitContext(&ctx, ctx.replication_async_batch_mirror);
            if (outbox.replay_payload != null) try preflightReplicationMirrorSyncCommitContext(&ctx, ctx.replication_async_effect_mirror);
            // Decode both before publishing either. Each bound recovery
            // checks its original authority under the transition lock, then
            // waits on a matching retained record or appends a missing one.
            const batch = if (outbox.batch_payload) |raw| try transactionPending(ctx.alloc, raw, .batch) else null;
            const replay = if (outbox.replay_payload) |raw| try transactionPending(ctx.alloc, raw, .replay) else null;

            if (outbox.batch_payload) |payload| {
                if (batch) |pending| {
                    try recoverDurableReplicationOutboxContext(&ctx, ctx.replication_async_batch_mirror.?, pending, .batch);
                } else try self.mirrorReplicationEncodedBatchMutationCommit(payload);
                try lockApplyForOutboxRetirement(self);
                defer S.ownerField(self, "core").*.unlockApply();
                try S.ownerField(self, "core").*.clearTransactionReplicationOutbox(txn_id, .batch);
            }
            if (outbox.replay_payload) |payload| {
                if (replay) |pending| {
                    try recoverDurableReplicationOutboxContext(&ctx, ctx.replication_async_effect_mirror.?, pending, .replay);
                } else try self.mirrorReplicationReplayPayloadCommit(payload);
                try lockApplyForOutboxRetirement(self);
                defer S.ownerField(self, "core").*.unlockApply();
                try S.ownerField(self, "core").*.clearTransactionReplicationOutbox(txn_id, .replay);
            }
        }

        pub fn hasCoordinatedConstraints(view: ?schema_registry_mod.SchemaView) bool {
            const validator = (view orelse return false).validator() orelse return false;
            return (if (validator.schema.unique_constraints) |constraints| constraints.value.len != 0 else false) or
                (if (validator.schema.foreign_keys) |constraints| constraints.value.len != 0 else false);
        }

        // A document can acquire its first identity after an artifact-only
        // write. Prove each supplied vector is new in the pre-submit view.
        // Probe physical references in bounded batches without loading payloads.
        fn freshEmbeddingArtifacts(probe: *docstore_mod.DocStore.Txn, docs: []const []const u8, writes: []const types.BatchWrite) !bool {
            if (docs.len != writes.len) return false;
            var keys: [128][]const u8 = undefined;
            var values: [128]?[]const u8 = undefined;
            var start: usize = 0;
            while (start < writes.len) {
                const n = @min(keys.len, writes.len - start);
                for (writes[start..][0..n], docs[start..][0..n], 0..) |write, doc, idx| {
                    const parsed = try internal_keys.parseEmbeddingArtifactKeyView(write.key) orelse return false;
                    if (!std.mem.eql(u8, parsed.doc_key, doc)) return false;
                    keys[idx] = write.key;
                }
                @import("../sort_strings.zig").sort(keys[0..n]);
                try probe.getManySortedPhysical(keys[0..n], values[0..n]);
                for (values[0..n]) |value| if (value != null) return false;
                start += n;
            }
            return true;
        }

        pub fn identityUpsertStoreWritesAreNew(write_indexes: []const usize, overwritten_flags: []const bool) bool {
            for (write_indexes) |write_index| {
                if (write_index >= overwritten_flags.len) return false;
                if (overwritten_flags[write_index]) return false;
            }
            return true;
        }

        pub fn isProtectedIntegrityKey(key: []const u8) bool {
            if (transactions_mod.isDagAuthorityKey(key)) return true;
            if (@import("../source_admission.zig").isProtectedKey(key)) return true;
            if (std.mem.startsWith(u8, key, @import("../source_checkpoint.zig").prefix)) return true;
            if (@import("../artifact_footprint.zig").isKey(key)) return true;
            if (@import("relational/indexes/catalog.zig").Controller.isReservedMetadataKey(key)) return true;
            if (@import("retirement_set_summary.zig").isKey(key)) return true;
            if (@import("native_topology_receipt.zig").isKey(key)) return true;
            const generation_admission = @import("relational/integrity/generation_admission.zig");
            const validation = @import("relational/integrity/activation_contract.zig");
            if (std.mem.eql(u8, key, validation.validation_key) or std.mem.eql(u8, key, validation.validation_inputs_key)) return true;
            return std.mem.eql(u8, key, @import("restore_staging.zig").key) or std.mem.eql(u8, key, @import("restore_staging.zig").bootstrap_key) or @import("relational/integrity/integrity.zig").isKey(key) or std.mem.eql(u8, key, @import("relational/integrity/catalog.zig").key) or
                std.mem.eql(u8, key, @import("relational/integrity/activation.zig").key) or
                std.mem.eql(u8, key, @import("relational/integrity/topology.zig").fence_key) or
                std.mem.eql(u8, key, @import("relational/integrity/topology.zig").receipt_key) or
                std.mem.startsWith(u8, key, @import("relational/integrity/topology.zig").abort_prefix) or
                std.mem.eql(u8, key, @import("relational/integrity/retirement.zig").key) or
                std.mem.eql(u8, key, @import("relational/integrity/generation_retirement.zig").key) or
                std.mem.startsWith(u8, key, @import("relational/integrity/generation_retirement.zig").active_prefix) or
                std.mem.eql(u8, key, @import("relational/integrity/generation_retirement.zig").gc_progress_key) or
                std.mem.eql(u8, key, @import("relational/integrity/generation_retirement.zig").activation_receipt_key) or
                std.mem.eql(u8, key, @import("relational/integrity/generation_retirement.zig").completed_pending_key) or
                std.mem.eql(u8, key, @import("relational/integrity/generation_retirement.zig").acknowledged_receipt_key) or
                std.mem.startsWith(u8, key, generation_admission.prefix) or
                std.mem.eql(u8, key, generation_admission.staged_receipt_key) or
                std.mem.eql(u8, key, generation_admission.activation_receipt_key) or
                std.mem.eql(u8, key, generation_admission.pending_reference_coverage_key) or std.mem.eql(u8, key, generation_admission.acknowledged_receipt_key) or
                std.mem.eql(u8, key, generation_admission.dual_acknowledged_fence_key) or
                std.mem.eql(u8, key, generation_admission.dual_canceled_fence_key) or
                std.mem.eql(u8, key, generation_admission.cancel_receipt_key) or
                std.mem.eql(u8, key, generation_admission.source_cancel_receipt_key) or
                std.mem.eql(u8, key, generation_admission.source_fence_receipt_key) or
                std.mem.eql(u8, key, generation_admission.source_install_receipt_key) or
                std.mem.eql(u8, key, @import("relational/integrity/initial_child_publication.zig").key) or
                std.mem.eql(u8, key, @import("relational/integrity/handoff.zig").manifest_key) or
                std.mem.eql(u8, key, @import("relational/integrity/handoff.zig").progress_key) or
                std.mem.eql(u8, key, @import("relational/integrity/handoff.zig").prune_key);
        }

        pub fn isProtectedRangeWriteKey(key: []const u8) bool {
            const protection = @import("../range_protection.zig");
            return std.mem.eql(u8, key, protection.activation_key) or
                std.mem.startsWith(u8, key, protection.counter_prefix) or
                std.mem.startsWith(u8, key, protection.writer_prefix) or
                std.mem.startsWith(u8, key, protection.index_counter_prefix) or
                std.mem.startsWith(u8, key, protection.index_writer_prefix);
        }

        /// lite-single-commit-write-path.md §3.3c/§7.5 (FK coordinator):
        /// validates and materializes UNIQUE- and FOREIGN-KEY-constraint
        /// integrity effects for a table write deciding them for the first
        /// time in this one call (`BatchExecutionOptions.integrity_authority
        /// == .local_decision`, set only by `capi/sql.zig`'s
        /// `commitCoordinated` fast path and its multi-table FK coordinator)
        /// -- no durable intent record, no begin record. Runs the same
        /// `relational_integrity.prepare`/`validatePreparedEffects`/
        /// `checkVersionPredicates` sequence `storage/db/db.zig`'s
        /// `writeTransactionInternalOnce` runs for `req.integrity_commands`,
        /// just without the durable round trip through "intents": the
        /// caller must already be holding the SAME apply-exclusive lock
        /// this commit is about to write under (this never acquires or
        /// releases it), so the check and the write land in one native
        /// batch with no gap a concurrent writer could land in between.
        /// Both `.unique` and `.foreign_key` generation commands are
        /// accepted: a single-table call (`prepared.tables.len == 1`) is
        /// self-contained by construction (the dependency-catalog
        /// preparation in `api/relational_integrity_commit.zig` only
        /// attributes a command to a table whose own store must receive
        /// it), and a cross-table FK command (e.g. a child's `.attach`
        /// against a parent's claim) is safe here too as long as the
        /// caller also holds every OTHER participant table's apply-
        /// exclusive lock for the duration -- `capi/sql.zig`'s
        /// `commitCoordinatedFusedMultiTable` is the only caller that
        /// invokes this against a table other than the one driving the
        /// enclosing native commit, and it establishes that lock
        /// discipline itself (ascending `identity_namespace.table_id`)
        /// before calling in. Returned intents are allocated from `alloc`
        /// and remain valid for the caller's own commit lifetime (the
        /// same `preparation_alloc` arena every other per-call buffer in
        /// this function uses, for the single-table caller; the
        /// multi-table coordinator passes its own longer-lived arena).
        pub fn prepareLocalIntegrityDecision(
            self: anytype,
            alloc: Allocator,
            schema_version: ?u32,
            generation_set: ?[32]u8,
            commands: []const @import("relational/integrity/contract.zig").Command,
            child_exists: ?@import("relational/integrity/integrity.zig").ChildExistenceCheck,
        ) ![]const transactions_mod.WriteIntent {
            if (commands.len == 0) return &.{};
            const integrity_mod = @import("relational/integrity/integrity.zig");
            const catalog_mod = @import("relational/integrity/catalog.zig");
            const retirement_mod = @import("relational/integrity/retirement.zig");
            const shadow_mod = @import("online_integrity_shadow.zig");
            const store = S.ownerField(self, "core").*.store;
            const byte_range = S.ownerField(self, "core").*.byteRange();

            // Nothing was ever begun or written as an "intent" under any
            // txn id for this call, so a fresh random id only needs to
            // avoid colliding with a REAL pending transaction's id -- it
            // exists purely so the read guard below can tell this call's
            // (nonexistent) own pending writes apart from someone else's.
            var scratch_txn_id: transactions_mod.TxnId = undefined;
            const scratch_io = S.ownerField(self, "backend_runtime").*.io() orelse std.Options.debug_io;
            try scratch_io.randomSecure(&scratch_txn_id);
            var integrity_read = try integrity_mod.CurrentView.initForTransaction(store, alloc, scratch_txn_id);
            defer integrity_read.deinit();

            for (commands) |command| try shadow_mod.requireServing(&integrity_read, byte_range, &command.address.routing);

            const raw_catalog = integrity_read.get(catalog_mod.key) catch |err| switch (err) {
                error.NotFound => return error.IntegrityCatalogChanged,
                else => return err,
            };
            var catalog = try catalog_mod.decode(alloc, raw_catalog);
            defer catalog.deinit();
            if (generation_set) |expected| {
                const actual = @import("relational/integrity/activation.zig").generationSet(catalog);
                if (!std.mem.eql(u8, &expected, &actual)) return error.IntegrityCatalogChanged;
            }
            const version = schema_version orelse return error.PreparedGenerationChanged;
            if (catalog.schema_version != version) return error.PreparedGenerationChanged;
            const incarnation = try catalog_mod.incarnationFromTableId(S.ownerField(self, "core").*.identity_namespace.table_id);
            if (!std.mem.eql(u8, &incarnation, &catalog.incarnation)) return error.IntegrityCatalogIncarnationMismatch;
            for (commands) |command| {
                const generation = catalog.findGeneration(command.address.generation) orelse return error.IntegrityCatalogChanged;
                if (generation.definition.kind != .unique and generation.definition.kind != .foreign_key) return error.InvalidIntegrityOperation;
                if (generation.retired and (command.operation == .establish or command.operation == .attach)) return error.IntegrityCatalogChanged;
            }

            try retirement_mod.requireMutable(&integrity_read);
            try retirement_mod.admitCommands(&integrity_read, commands);

            var effects = try integrity_mod.prepareWithChildCheck(alloc, &integrity_read, commands, child_exists);
            defer effects.deinit();
            try integrity_mod.validatePreparedEffects(alloc, &integrity_read, effects.operations);

            var predicates = std.ArrayListUnmanaged(transactions_mod.VersionPredicate).empty;
            defer predicates.deinit(alloc);
            var intents = std.ArrayListUnmanaged(transactions_mod.WriteIntent).empty;
            errdefer intents.deinit(alloc);
            for (effects.operations) |operation| {
                try shadow_mod.requireServing(&integrity_read, byte_range, operation.routing_key);
                const parsed = try integrity_mod.parseKey(operation.key);
                const generation = catalog.findGeneration(parsed.address.generation) orelse return error.IntegrityCatalogChanged;
                if (generation.definition.kind != .unique and generation.definition.kind != .foreign_key) return error.InvalidIntegrityOperation;
                if (generation.retired and operation.kind != .delete) return error.IntegrityCatalogChanged;
                try predicates.append(alloc, integrity_mod.predicate(operation));
                if (operation.kind != .guard) {
                    // Copy out of `effects.arena` (freed by the `defer`
                    // above when this function returns) into `alloc`,
                    // which the caller keeps alive for the whole commit.
                    const key_copy = try alloc.dupe(u8, operation.key);
                    const value_copy = if (operation.value) |value| try alloc.dupe(u8, value) else null;
                    try intents.append(alloc, .{ .key = key_copy, .value = value_copy });
                }
            }

            var manager = try S.ownerField(self, "core").*.initTxnManager();
            defer manager.deinit();
            try manager.checkVersionPredicates(predicates.items, null);
            try manager.checkIntentConflicts(intents.items, null);

            return try intents.toOwnedSlice(alloc);
        }

        pub fn tryLockApplyForPortableRuntime(self: anytype) !void {
            return lockOrderedApply(self, false);
        }

        pub fn lockOrderedApply(self: anytype, worker: bool) !void {
            try self.enforcePortableRuntimeGate();
            const core = S.ownerField(self, "core").*;
            try core.apply_mutex.admitOrdered(worker, if (worker) S.ownerField(self, "backend_runtime").*.io() else null);
            errdefer S.ownerField(self, "core").*.unlockApply();
            try self.enforcePortableRuntimeGate();
        }

        pub fn lockApplyForPortableRuntime(self: anytype) !void {
            try self.enforcePortableRuntimeGate();
            S.ownerField(self, "core").*.apply_mutex.lockExclusiveFrom(@returnAddress());
            errdefer S.ownerField(self, "core").*.unlockApply();
            try self.enforcePortableRuntimeGate();
        }

        pub fn maintenanceRequiresOrderedApply(self: anytype) !bool {
            var read = try S.ownerField(self, "core").*.store.beginReadTxn();
            defer read.abort();
            return try @import("../source_authority.zig").maintenanceMode(&read) == .ordered;
        }

        pub fn markPrecomputedEnrichmentAppliedForSync(self: anytype, sync_level: types.SyncLevel, sequence: u64) !void {
            if (sync_level != .enrichments or sequence == 0) return;
            const runtime = S.ownerField(self, "enrichment_runtime").* orelse return;
            const cut = try runtime.replayCutForVisibility(sequence);
            if (cut.applied >= sequence) return;
            // A contiguous sequence may still retain a producer that requires
            // committed graph state. Only the replay lane proves no work remains.
            if (try self.noPendingEnrichmentReplayThrough(cut.applied, sequence)) {
                try runtime.markAppliedThroughAtCut(sequence, cut);
            }
        }

        pub fn maybeFinalizePendingRowPolicyPublication(self: anytype) !void {
            if (S.ownerField(self, "local_execution").*.row_policy_gate.currentPhase() != .preparing) return;
            try self.lockApplyForPortableRuntime();
            defer S.ownerField(self, "core").*.unlockApply();
            const pending = (try self.pendingRowPolicyReceipt()) orelse return;
            _ = self.finalizePendingRowPolicyReceiptLocked(pending) catch |err| switch (err) {
                error.RowPolicyReadersActive => return,
                else => return err,
            };
        }

        pub fn mirrorReplicationEncodedBatchMutationCommit(self: anytype, payload: []const u8) !void {
            var ctx = self.batchContext();
            try mirrorReplicationEncodedBatchMutationCommitContext(&ctx, payload);
        }

        pub fn mirrorReplicationReplayPayloadCommit(self: anytype, payload: []const u8) !void {
            var ctx = self.batchContext();
            try mirrorReplicationReplayPayloadCommitContext(&ctx, payload);
        }

        pub fn noPendingEnrichmentReplayThrough(self: anytype, applied_sequence: u64, sequence: u64) !bool {
            return try S.ownerField(self, "core").*.replaySource().noMatchingRecordThrough(S.ownerField(self, "alloc").*, applied_sequence, .enrichment, sequence);
        }

        pub fn notifyQueryVisibilityEvent(ctx: *AsyncContext, event: QueryVisibilityEvent) void {
            ctx.visibility_observer.notify(event);
        }

        pub fn notifyQueryVisibilityTargetAdvancedScoped(
            ctx: *AsyncContext,
            target_sequence: u64,
            target_indexes: []const IndexTargetVisibility,
            target_scope_known: bool,
        ) void {
            ctx.index_manager.expireTextCuts(target_sequence);
            if (ctx.publication_root_generation != null and !ctx.projection_only and !ctx.relational_base_rows)
                ctx.index_manager.primeTextCuts(ctx.store, target_sequence, if (target_scope_known) target_indexes else null);
            notifyQueryVisibilityEvent(ctx, .{
                .change = .target_advanced,
                .target_sequence = target_sequence,
                .target_indexes = target_indexes,
                .target_scope_known = target_scope_known,
            });
        }

        pub fn notifyResolverReplayRuntimes(self: anytype, sequence: u64) void {
            if (!self.hasConfiguredResolvers()) return;
            self.notifyResolverReplayRuntimesForced(sequence);
        }

        pub fn notifyResolverReplayRuntimesForced(self: anytype, sequence: u64) void {
            if (S.ownerField(self, "resolution_runtime").*) |runtime| runtime.notifySequence(sequence);
            if (S.ownerField(self, "promotion_runtime").*) |runtime| runtime.notifySequence(sequence);
        }

        pub fn pendingRowPolicyReceipt(self: anytype) !?row_policy_bundle_mod.Receipt {
            const bytes = S.ownerField(self, "core").*.store.get(S.ownerField(self, "alloc").*, row_policy_bundle_mod.pending_key) catch |err| switch (err) {
                error.NotFound => return null,
                else => return err,
            };
            defer S.ownerField(self, "alloc").*.free(bytes);
            return try row_policy_bundle_mod.Receipt.decode(bytes);
        }

        pub fn preflightReplicationBatchSyncCommit(self: anytype) !void {
            var ctx = self.batchContext();
            try preflightReplicationMirrorSyncCommitContext(&ctx, ctx.replication_async_batch_mirror);
            try preflightReplicationMirrorSyncCommitContext(&ctx, ctx.replication_async_effect_mirror);
        }

        pub fn rememberBulkIngestAllNewIdentityUpserts(self: anytype, doc_ids: []const []const u8) !bool {
            return S.ownerField(self, "bulk_identity").*.remember(S.ownerField(self, "alloc").*, doc_ids);
        }

        pub fn replicationMutationBarrier(self: anytype) ?*MutationBarrier {
            var barrier: ?*MutationBarrier = null;
            const mirrors = .{
                S.ownerField(self, "local_execution").*.replication_async_effect_mirror,
                S.ownerField(self, "local_execution").*.replication_async_batch_mirror,
                S.ownerField(self, "local_execution").*.replication_async_metadata_mirror,
            };
            inline for (mirrors) |maybe_mirror| {
                if (maybe_mirror) |mirror| {
                    if (mirror.mutation_barrier) |candidate| {
                        if (barrier) |configured| {
                            std.debug.assert(configured == candidate);
                        } else {
                            barrier = candidate;
                        }
                    }
                }
            }
            return barrier;
        }

        fn resolutionBinding(self: anytype) @import("../statement_range.zig").Binding {
            return .{ .root = S.ownerField(self, "root_incarnation").*, .namespace = S.ownerField(self, "core").*.identity_namespace };
        }

        fn resolutionDisposition(self: anytype, identity: OrderedApplyReceipt, decision: ?transactions_mod.TimelineDecision, id: transactions_mod.TxnId, version: u64) !@import("apply_receipts.zig").OrderedApplyDisposition {
            const store = S.ownerField(self, "core").*.store;
            var receipt: @import("../statement_range.zig").MetadataReceipt = .{};
            if (try receipt.prepareAt(store, identity, if (decision == null) .legacy_resolution else .metadata, resolutionBinding(self)) != null) return .apply;
            if (decision) |stamp| try transactions_mod.verifyDecisionReplay(store, id, version, stamp);
            return .already_applied;
        }

        /// Ordered internal phase two. TxnManager commits the decision,
        /// primary rows, replay append and receipt in one native batch.
        pub fn resolveTimelineDecision(self: anytype, id: transactions_mod.TxnId, version: u64, decision: transactions_mod.TimelineDecision) !void {
            const binding = resolutionBinding(self);
            if (!std.meta.eql(decision.entry.owner.incarnation, binding.domain() orelse return error.InvalidTimelineOwner))
                return error.InvalidTimelineOwner;
            const status: transactions_mod.TxnStatus = if (decision.commit != null) .committed else .aborted;
            const receipt: OrderedApplyReceipt = .{ .term = decision.entry.term, .index = decision.entry.index };
            var preparation: RequestPreparationContext = undefined;
            preparation.init(self);
            defer preparation.deinit();
            resolveTransactionIntentsPreparedScopedWithLegacy(self, decision, id, status, version, .write, .none, receipt, null, null, null, &preparation.guard, null, null, null, null, null, &.{}, null) catch |err| return preparation.mapError(err);
            // Notify only the coordinator range after durable application.
            // No intent, callback argument or request allocation escapes.
            const route = decision.route orelse return;
            if (route.ordinal != 0) return;
            const slot = S.ownerField(self, "transaction_runtime");
            if (@atomicLoad(@TypeOf(slot.*), slot, .acquire)) |runtime| runtime.notifyDelivery(id);
        }

        pub fn resolveTransactionIntentsInternal(
            self: anytype,
            txn_id: transactions_mod.TxnId,
            status: transactions_mod.TxnStatus,
            commit_version: u64,
            sync_level: types.SyncLevel,
            visibility_cancellation: types.CancellationToken,
            ordered_receipt: ?OrderedApplyReceipt,
            resolved_participant: ?[]const u8,
            source_purpose: ?[32]u8,
            completion_owner: ?@import("../transaction_completion.zig").RoutedOwner,
        ) !void {
            return resolveTransactionIntentsInternalScoped(self, txn_id, status, commit_version, sync_level, visibility_cancellation, ordered_receipt, resolved_participant, source_purpose, completion_owner, null, null);
        }

        pub fn resolveTransactionIntentsInternalScoped(
            self: anytype,
            txn_id: transactions_mod.TxnId,
            status: transactions_mod.TxnStatus,
            commit_version: u64,
            sync_level: types.SyncLevel,
            visibility_cancellation: types.CancellationToken,
            ordered_receipt: ?OrderedApplyReceipt,
            resolved_participant: ?[]const u8,
            source_purpose: ?[32]u8,
            completion_owner: ?@import("../transaction_completion.zig").RoutedOwner,
            source_scope: ?@import("../source_scope.zig").Reference,
            decision: ?transactions_mod.TimelineDecision,
        ) !void {
            var preparation: RequestPreparationContext = undefined;
            preparation.init(self);
            defer preparation.deinit();
            resolveTransactionIntentsPreparedScopedWithLegacy(self, decision, txn_id, status, commit_version, sync_level, visibility_cancellation, ordered_receipt, resolved_participant, source_purpose, completion_owner, &preparation.guard, source_scope, null, null, null, null, &.{}, null) catch |err| return preparation.mapError(err);
        }

        pub fn resolveExternalTransactionIntents(
            self: anytype,
            decision: ?transactions_mod.TimelineDecision,
            txn_id: transactions_mod.TxnId,
            status: transactions_mod.TxnStatus,
            commit_version: u64,
            sync_level: types.SyncLevel,
            cancellation: types.CancellationToken,
            receipt: ?OrderedApplyReceipt,
            participant: ?[]const u8,
            owner: transactions_mod.ExternalDecisionOwner,
            replication: ?transactions_mod.ReplicationOrderedPhase,
            completion_owner: ?@import("../transaction_completion.zig").RoutedOwner,
            dag_source_acceptances: []const @import("dag_graph_effects.zig").PreparedSource.Acceptance,
        ) !void {
            var preparation: RequestPreparationContext = undefined;
            preparation.init(self);
            defer preparation.deinit();
            resolveTransactionIntentsPreparedScopedWithLegacy(self, decision, txn_id, status, commit_version, sync_level, cancellation, receipt, participant, null, completion_owner, &preparation.guard, null, null, null, owner, replication, dag_source_acceptances, null) catch |err| return preparation.mapError(err);
        }

        pub fn resolveTransactionIntentsPrepared(
            self: anytype,
            txn_id: transactions_mod.TxnId,
            status: transactions_mod.TxnStatus,
            commit_version: u64,
            sync_level: types.SyncLevel,
            visibility_cancellation: types.CancellationToken,
            ordered_receipt: ?OrderedApplyReceipt,
            resolved_participant: ?[]const u8,
            source_purpose: ?[32]u8,
            completion_owner: ?@import("../transaction_completion.zig").RoutedOwner,
            preparation: *PreparedRowAllocator,
        ) !void {
            return resolveTransactionIntentsPreparedScoped(self, txn_id, status, commit_version, sync_level, visibility_cancellation, ordered_receipt, resolved_participant, source_purpose, completion_owner, preparation, null);
        }

        pub fn resolveTransactionIntentsPreparedScoped(
            self: anytype,
            txn_id: transactions_mod.TxnId,
            status: transactions_mod.TxnStatus,
            commit_version: u64,
            sync_level: types.SyncLevel,
            visibility_cancellation: types.CancellationToken,
            ordered_receipt: ?OrderedApplyReceipt,
            resolved_participant: ?[]const u8,
            source_purpose: ?[32]u8,
            completion_owner: ?@import("../transaction_completion.zig").RoutedOwner,
            preparation: *PreparedRowAllocator,
            source_scope: ?@import("../source_scope.zig").Reference,
        ) !void {
            return resolveTransactionIntentsPreparedScopedWithLegacy(self, null, txn_id, status, commit_version, sync_level, visibility_cancellation, ordered_receipt, resolved_participant, source_purpose, completion_owner, preparation, source_scope, null, null, null, null, &.{}, null);
        }

        pub fn resolveClosedLegacyTerminalInternal(self: anytype, proof: transactions_mod.LegacyTerminalResolution, receipt: OrderedApplyReceipt, owner: @import("../transaction_completion.zig").RoutedOwner, outcome_write: docstore_mod.KVPair) !void {
            const decision = try S.ownerField(self, "core").*.closedLegacyTerminalDecision(proof);
            var preparation: RequestPreparationContext = undefined;
            preparation.init(self);
            defer preparation.deinit();
            resolveTransactionIntentsPreparedScopedWithLegacy(self, null, proof.transaction_id, decision.status, decision.timestamp, .write, .none, receipt, null, null, owner, &preparation.guard, null, proof, outcome_write, null, null, &.{}, null) catch |err| return preparation.mapError(err);
        }

        pub fn sealPreparedTransactionDagSource(self: anytype, txn_id: transactions_mod.TxnId, commit_version: u64, scratch: Allocator, budget: *@import("../../graph/dag_validation.zig").Budget, ordered_receipt: ?OrderedApplyReceipt, owner: ?transactions_mod.ExternalDecisionOwner) !?@import("dag_graph_effects.zig").PreparedSource {
            return sealPreparedTransactionDagSourceAt(self, txn_id, commit_version, scratch, budget, ordered_receipt, owner, null);
        }

        fn dagSourceMarkers(
            self: anytype,
            metadata: *@import("../statement_range.zig").MetadataReceipt,
            id: transactions_mod.TxnId,
            version: u64,
            preview: execution_resources.DagSourcePreview,
        ) !?[]const docstore_mod.KVPair {
            const store = S.ownerField(self, "core").*.store;
            const identity = preview.ordered_receipt orelse {
                if (preview.lineage != null) return error.InvalidTimelinePosition;
                var read = try store.beginProbeTxn();
                defer read.abort();
                try @import("../statement_range.zig").requireLegacyMutation(&read);
                return &.{};
            };
            const binding = resolutionBinding(self);
            if (try metadata.prepareAt(store, identity, .{ .control = preview.lineage }, binding)) |writes| return writes;
            if (preview.lineage) |lineage| try transactions_mod.TxnManager.verifyRegistryDagSourcePacket(
                preview.scratch,
                store,
                id,
                preview.owner orelse return error.ExternalTransactionDecisionRequired,
                version,
                identity,
                binding,
                lineage,
                null,
            );
            return null;
        }

        pub fn sealPreparedTransactionDagSourceAt(
            self: anytype,
            txn_id: transactions_mod.TxnId,
            commit_version: u64,
            scratch: Allocator,
            budget: *@import("../../graph/dag_validation.zig").Budget,
            ordered_receipt: ?OrderedApplyReceipt,
            owner: ?transactions_mod.ExternalDecisionOwner,
            lineage: ?[16]u8,
        ) !?@import("dag_graph_effects.zig").PreparedSource {
            var already_applied = false;
            var packet: ?@import("dag_graph_effects.zig").PreparedSource = null;
            const preview: execution_resources.DagSourcePreview = .{
                .owner = owner,
                .lineage = lineage,
                .ordered_receipt = ordered_receipt,
                .already_applied = &already_applied,
                .scratch = scratch,
                .budget = budget,
                .result = &packet,
            };
            // Validate the owner even when replay can skip materializing
            // intents. The final marker is prepared again under apply.
            var probe: @import("../statement_range.zig").MetadataReceipt = .{};
            if (try dagSourceMarkers(self, &probe, txn_id, commit_version, preview) == null) return null;
            var preparation: RequestPreparationContext = undefined;
            preparation.init(self);
            defer preparation.deinit();
            try resolveTransactionIntentsPreparedScopedWithLegacy(self, null, txn_id, .committed, commit_version, .write, .none, null, null, null, null, &preparation.guard, null, null, null, null, null, &.{}, preview);
            if (already_applied) return null;
            return packet orelse error.GraphConstraintNotReady;
        }

        fn resolveTransactionIntentsPreparedScopedWithLegacy(
            self: anytype,
            decision: ?transactions_mod.TimelineDecision,
            txn_id: transactions_mod.TxnId,
            status: transactions_mod.TxnStatus,
            commit_version: u64,
            sync_level: types.SyncLevel,
            visibility_cancellation: types.CancellationToken,
            ordered_receipt: ?OrderedApplyReceipt,
            resolved_participant: ?[]const u8,
            source_purpose: ?[32]u8,
            completion_owner: ?@import("../transaction_completion.zig").RoutedOwner,
            preparation: *PreparedRowAllocator,
            source_scope: ?@import("../source_scope.zig").Reference,
            legacy_terminal: ?transactions_mod.LegacyTerminalResolution,
            legacy_outcome_write: ?docstore_mod.KVPair,
            external_decision_owner: ?transactions_mod.ExternalDecisionOwner,
            replication_resolution: ?transactions_mod.ReplicationOrderedPhase,
            dag_source_acceptances: []const @import("dag_graph_effects.zig").PreparedSource.Acceptance,
            dag_source_preview: ?execution_resources.DagSourcePreview,
        ) !void {
            const alloc = preparation.allocator();
            // Ordered apply must never await work whose publication needs a
            // subsequent Raft entry. The request coordinator owns the derived
            // visibility barrier after primary resolution is acknowledged.
            const commit_sync_level: types.SyncLevel = if (ordered_receipt != null) .write else sync_level;
            var staging_progress = if (S.ownerField(self, "local_execution").*.restore_staging_required.load(.acquire)) try self.restoreStagingStatus(alloc) else null;
            defer if (staging_progress) |*progress| progress.deinit();
            const restore_scope: ?[32]u8 = if (staging_progress) |progress| progress.value.scope.digest() else null;
            // The scheduling capability comes from this invocation, including
            // aborts and replays that no longer have any intents to hydrate.
            const ordered_worker = if (decision) |stamp| stamp.independent_worker else false;
            const mirror_scoped_restore = restore_scope != null and S.ownerField(self, "local_execution").*.replication_async_batch_mirror != null;
            const bypass_replication_write_gate = ordered_receipt != null and !mirror_scoped_restore;
            var replication_mutation = if (!bypass_replication_write_gate) self.acquireReplicationMutationShared() else null;
            defer if (replication_mutation) |*lease| lease.release();
            if (!bypass_replication_write_gate) try self.enforceReplicationWriteGate();
            if (mirror_scoped_restore) try self.flushDurableReplicationOutboxes();
            if (status != .committed) {
                if (dag_source_preview != null) return error.InvalidBatchRequest;
                if (decision != null) try lockOrderedApply(self, ordered_worker) else try self.lockApplyForPortableRuntime();
                defer S.ownerField(self, "core").*.unlockApply();
                var marker_value_buf: [ordered_apply_receipt_value_len]u8 = undefined;
                const marker_writes: []const docstore_mod.KVPair = if (ordered_receipt) |identity| blk: {
                    switch (try resolutionDisposition(self, identity, decision, txn_id, commit_version)) {
                        .already_applied => return,
                        .apply => {},
                    }
                    break :blk if (legacy_outcome_write) |outcome| &.{ orderedApplyReceiptWrite(identity, &marker_value_buf), outcome } else &.{orderedApplyReceiptWrite(identity, &marker_value_buf)};
                } else &.{};
                _ = S.ownerField(self, "core").*.resolveTransactionIntentsWithExtraBatchAndLegacy(
                    txn_id,
                    status,
                    commit_version,
                    .{
                        .external_decision_owner = external_decision_owner,
                        .replication_resolution = replication_resolution,
                        .dag_source_acceptances = dag_source_acceptances,
                        .publication_ordered_position = if (ordered_receipt) |cut| .{ .term = cut.term, .index = cut.index } else null,
                        .source_purpose = source_purpose,
                        .source_scope = source_scope,
                        .source_scope_cut = if (ordered_receipt) |entry| .{ .term = entry.term, .index = entry.index } else null,
                        .completion_owner = completion_owner,
                        .timeline_decision = decision,
                        .completion_writes = if (decision != null) &.{} else marker_writes,
                        .resolved_participant = resolved_participant,
                    },
                    legacy_terminal,
                ) catch |err| switch (err) {
                    // An abort decision for a participant that was declared but
                    // never enlisted is already satisfied. Treat it as an
                    // idempotent no-op so coordinator recovery can acknowledge it.
                    transactions_mod.TxnError.TxnNotFound => {
                        if (source_scope != null) return error.SourceOutcomeUnresolved;
                        if (decision != null) return err;
                        if (marker_writes.len != 0) try S.ownerField(self, "core").*.store.putBatch(marker_writes, &.{});
                        return;
                    },
                    else => return err,
                };
                return;
            }

            var attempts: usize = 0;
            while (attempts < 8) : (attempts += 1) {
                const schema_namespace = S.ownerField(self, "core").*.schemaNamespaceGeneration();
                var intents = try S.ownerField(self, "core").*.collectTransactionIntentBatch(alloc, txn_id);
                defer intents.deinit(alloc);
                const intent_keys = try alloc.alloc([]const u8, intents.writes.len + intents.deletes.len);
                defer alloc.free(intent_keys);
                for (intents.writes, 0..) |write, i| intent_keys[i] = write.key;
                for (intents.deletes, 0..) |key, i| intent_keys[intents.writes.len + i] = key;
                if (intents.writes.len == 0 and intents.deletes.len == 0) {
                    if (dag_source_preview != null) return error.GraphConstraintNotReady;
                    if (decision != null) try lockOrderedApply(self, ordered_worker) else try self.lockApplyForPortableRuntime();
                    if (schema_namespace != S.ownerField(self, "core").*.schemaNamespaceGeneration()) {
                        S.ownerField(self, "core").*.unlockApply();
                        return error.PreparedGenerationChanged;
                    }
                    var marker_value_buf: [ordered_apply_receipt_value_len]u8 = undefined;
                    const marker_writes: []const docstore_mod.KVPair = if (ordered_receipt) |identity| blk: {
                        errdefer S.ownerField(self, "core").*.unlockApply();
                        switch (try resolutionDisposition(self, identity, decision, txn_id, commit_version)) {
                            .already_applied => {
                                S.ownerField(self, "core").*.unlockApply();
                                return;
                            },
                            .apply => {},
                        }
                        break :blk if (legacy_outcome_write) |outcome| &.{ orderedApplyReceiptWrite(identity, &marker_value_buf), outcome } else &.{orderedApplyReceiptWrite(identity, &marker_value_buf)};
                    } else &.{};
                    if (comptime @import("builtin").is_test) if (test_before_primary_commit) |hook| {
                        test_before_primary_commit = null;
                        hook.run(hook.ptr) catch |err| {
                            S.ownerField(self, "core").*.unlockApply();
                            return err;
                        };
                    };
                    const outcome = S.ownerField(self, "core").*.resolveTransactionIntentsWithExtraBatchAndLegacy(
                        txn_id,
                        status,
                        commit_version,
                        .{
                            .external_decision_owner = external_decision_owner,
                            .replication_resolution = replication_resolution,
                            .dag_source_acceptances = dag_source_acceptances,
                            .publication_ordered_position = if (ordered_receipt) |cut| .{ .term = cut.term, .index = cut.index } else null,
                            .source_purpose = source_purpose,
                            .source_scope = source_scope,
                            .source_scope_cut = if (ordered_receipt) |entry| .{ .term = entry.term, .index = entry.index } else null,
                            .completion_owner = completion_owner,
                            .timeline_decision = decision,
                            .completion_writes = if (decision != null) &.{} else marker_writes,
                            .resolved_participant = resolved_participant,
                            .expected_intent_revision = intents.revision,
                            .known_intent_keys = intent_keys,
                        },
                        legacy_terminal,
                    ) catch |err| {
                        S.ownerField(self, "core").*.unlockApply();
                        if (err == error.IntentSnapshotChanged) continue;
                        return err;
                    };
                    S.ownerField(self, "core").*.unlockApply();
                    try self.flushTransactionReplicationOutbox(txn_id);
                    try self.waitForResolvedTransactionSyncWithCancellation(commit_sync_level, outcome.replay_sequence, visibility_cancellation);
                    return;
                }

                var graph_arena = std.heap.ArenaAllocator.init(alloc);
                defer graph_arena.deinit();
                const graph_batch = try @import("graph_transaction_effects.zig").materialize(graph_arena.allocator(), intents);
                const graph_alloc = graph_arena.allocator();
                var graph_writes: std.ArrayList(types.GraphEdgeWrite) = .empty;
                try graph_writes.appendSlice(graph_alloc, graph_batch.graph_writes);
                var graph_deletes: std.ArrayList(types.GraphEdgeDelete) = .empty;
                try graph_deletes.appendSlice(graph_alloc, graph_batch.graph_deletes);
                var graph_indexes: std.StringHashMapUnmanaged(@import("prepared_graph_effects.zig").Index) = .empty;
                for (intents.prepared_graph_effects, 0..) |maybe_effects, row_index| if (maybe_effects) |bytes| {
                    const effects = try record_reader.parseFromSliceLeaky(@import("prepared_graph_effects.zig").Effects, graph_alloc, bytes, .{ .allocate = .alloc_always });
                    try effects.validate(intents.writes[row_index].key);
                    try graph_writes.appendSlice(graph_alloc, effects.writes);
                    try graph_deletes.appendSlice(graph_alloc, effects.deletes);
                    for (effects.indexes) |index| {
                        const slot = try graph_indexes.getOrPut(graph_alloc, index.name);
                        if (slot.found_existing) {
                            if (slot.value_ptr.generation != index.generation or !std.mem.eql(u8, &slot.value_ptr.definition_digest, &index.definition_digest)) return error.PreparedGenerationChanged;
                        } else slot.value_ptr.* = index;
                    }
                };
                const required_graph_indexes = try graph_alloc.alloc(@import("prepared_graph_effects.zig").Index, graph_indexes.count());
                var index_iterator = graph_indexes.valueIterator();
                for (required_graph_indexes) |*index| index.* = index_iterator.next().?.*;
                var durable_rows = std.StringHashMapUnmanaged([]const u8).empty;
                defer durable_rows.deinit(alloc);
                for (intents.prepared_rows, 0..) |maybe_row, i| if (maybe_row) |row| {
                    try durable_rows.put(alloc, intents.writes[i].key, row);
                };
                // This transaction's intents are materialized into real rows
                // through the same combined-batch path an ordinary primary
                // write uses (`transaction_resolution` folds the resolution's
                // own KV changes into that one native commit), so without
                // this tag the commit would attribute to `.primary_commit`
                // like any other write instead of `.relational_intent_resolve`.
                const wal_trace_scope = wal_trace.scope(.relational_intent_resolve);
                defer wal_trace_scope.end();
                self.batchInternalWithPreparationAllocator(.{
                    .writes = graph_batch.writes,
                    .deletes = graph_batch.deletes,
                    .graph_writes = graph_writes.items,
                    .graph_deletes = graph_deletes.items,
                    .commit_requires = if (intents.prepared_enrichments_json) |json| if (@import("artifact_seeds.zig").seedsPacket(json)) null else .direct_enrichments else null,
                    .prepared_enrichments_json = intents.prepared_enrichments_json,
                    .timestamp_ns = commit_version,
                    .document_version_scheme = if (intents.document_revisions) .revision_v1 else .legacy,
                    .sync_level = commit_sync_level,
                    .restore_staging_scope = restore_scope,
                }, null, .{
                    .visibility_cancellation = visibility_cancellation,
                    .bypass_replication_write_gate = bypass_replication_write_gate,
                    .ordered_apply_receipt = ordered_receipt,
                    .ordered_worker = ordered_worker,
                    // Original immutable provenance travels with the captured
                    // intent revision, including restart resolution.
                    .source_producer = if (intents.ordinary_producer) .ordinary else if (intents.legacy_producer) .legacy_cdc else .unlabelled,
                    .durable_rows = &durable_rows,
                    .prepared_graph_indexes = required_graph_indexes,
                    .dag_source_preview = dag_source_preview,
                    .transaction_resolution = .{
                        .timeline_decision = decision,
                        .prepared_graph_effects_checked = true,
                        .document_revision_references = intents.document_revision_references,
                        .external_decision_owner = external_decision_owner,
                        .replication_resolution = replication_resolution,
                        .dag_source_acceptances = dag_source_acceptances,
                        .legacy_terminal = legacy_terminal,
                        .legacy_outcome_write = legacy_outcome_write,
                        .source_purpose = source_purpose,
                        .source_scope = source_scope,
                        .completion_owner = completion_owner,
                        .txn_id = txn_id,
                        .status = status,
                        .commit_version = commit_version,
                        .expected_intent_revision = intents.revision,
                        .intent_keys = intent_keys,
                        .resolved_participant = resolved_participant,
                        .schema_binding = intents.schema_binding,
                        .schema_namespace_generation = schema_namespace,
                    },
                }, preparation) catch |err| {
                    if (err == error.IntentSnapshotChanged) continue;
                    return err;
                };
                return;
            }
            return error.TransactionPrepareContention;
        }

        pub fn restoreStagingStatus(self: anytype, alloc: Allocator) !?std.json.Parsed(@import("restore_staging.zig").Progress) {
            const staging = @import("restore_staging.zig");
            const raw = (try S.ownerField(self, "core").*.getStoreValue(alloc, staging.key)) orelse return null;
            defer alloc.free(raw);
            return try staging.Progress.decode(alloc, raw);
        }

        pub fn shouldApplySplitReplicationLocked(self: anytype, req: types.BatchRequest) !bool {
            if (req.split_replication) |replication| {
                if (replication.transition_id == 0 or
                    replication.attempt_epoch == 0 or
                    replication.source_group_id == replication.destination_group_id)
                {
                    return error.InvalidBatchRequest;
                }
                const marker = try S.ownerField(self, "core").*.loadSplitBootstrapMarker(S.ownerField(self, "alloc").*);
                try replication.validateDagCheckpoint(req.split_checkpoint);
                if ((replication.operation == .bootstrap_vectors) != (replication.vectors.len != 0))
                    return error.InvalidBatchRequest;
                switch (replication.operation) {
                    .bootstrap_chunk, .bootstrap_vectors => {
                        const bootstrap_sequence = replication.bootstrap_sequence orelse
                            return error.InvalidBatchRequest;
                        const existing = marker orelse return error.SplitBootstrapIncomplete;
                        if (!splitMarkerMatches(existing, replication.transition_id, replication.attempt_epoch, replication.source_group_id, replication.destination_group_id)) {
                            return error.ConflictingSplitTransition;
                        }
                        if (existing.bootstrap_complete) return false;
                        if (bootstrap_sequence != try S.ownerField(self, "core").*.loadSplitDeltaFinalSeq(S.ownerField(self, "alloc").*))
                            return error.StaleSplitBootstrap;
                    },
                    .delta => {
                        const complete = marker orelse return error.SplitBootstrapIncomplete;
                        if (!splitMarkerMatches(complete, replication.transition_id, replication.attempt_epoch, replication.source_group_id, replication.destination_group_id)) {
                            return error.ConflictingSplitTransition;
                        }
                        if (!complete.bootstrap_complete) return error.SplitBootstrapIncomplete;
                        if (replication.sequence == 0) return error.InvalidBatchRequest;
                        const applied = try S.ownerField(self, "core").*.loadSplitDeltaFinalSeq(S.ownerField(self, "alloc").*);
                        if (replication.sequence <= applied) return false;
                        if (replication.previous_sequence) |previous| {
                            if (previous >= replication.sequence) return error.InvalidBatchRequest;
                            if (previous != applied) return error.SplitReplicationSequenceGap;
                        } else if (replication.sequence != applied + 1) {
                            return error.SplitReplicationSequenceGap;
                        }
                    },
                    .checkpoint, .dag_checkpoint => {
                        const checkpoint = req.split_checkpoint orelse return error.MissingSplitReplicationCheckpoint;
                        if (checkpoint.kind == .source_ack or
                            checkpoint.transition_id != replication.transition_id or
                            checkpoint.attempt_epoch != replication.attempt_epoch or
                            checkpoint.source_group_id != replication.source_group_id or
                            checkpoint.destination_group_id != replication.destination_group_id or
                            checkpoint.delta_sequence != replication.sequence)
                        {
                            return error.InvalidBatchRequest;
                        }
                        if (replication.bootstrap_sequence) |bootstrap_sequence| {
                            if (bootstrap_sequence != checkpoint.delta_sequence) return error.StaleSplitBootstrap;
                        } else if (checkpoint.kind == .destination_begin) {
                            return error.InvalidBatchRequest;
                        }
                        if (marker) |existing| {
                            if (!splitMarkerMatches(existing, replication.transition_id, replication.attempt_epoch, replication.source_group_id, replication.destination_group_id)) {
                                return error.ConflictingSplitTransition;
                            }
                            const applied = try S.ownerField(self, "core").*.loadSplitDeltaFinalSeq(S.ownerField(self, "alloc").*);
                            if (checkpoint.delta_sequence > applied) return error.SplitReplicationSequenceGap;
                            if (checkpoint.kind == .destination_begin or existing.bootstrap_complete) return false;
                        } else if (checkpoint.kind == .destination_complete) {
                            return error.SplitBootstrapIncomplete;
                        }
                    },
                }
            } else if (req.split_checkpoint) |checkpoint| {
                if (checkpoint.kind != .source_ack or checkpoint.transition_id == 0) return error.MissingSplitReplicationContext;
                if (try S.ownerField(self, "core").*.loadSplitBootstrapMarker(S.ownerField(self, "alloc").*)) |marker| {
                    if (!splitMarkerMatches(marker, checkpoint.transition_id, checkpoint.attempt_epoch, checkpoint.source_group_id, checkpoint.destination_group_id)) {
                        return error.ConflictingSplitTransition;
                    }
                    if (checkpoint.delta_sequence <= try S.ownerField(self, "core").*.loadSplitDeltaFinalSeq(S.ownerField(self, "alloc").*)) return false;
                }
            }
            return true;
        }

        pub fn splitMarkerMatches(marker: range_state_mod.SplitBootstrapMarker, transition_id: u64, attempt_epoch: u64, source_group_id: u64, destination_group_id: u64) bool {
            return marker.transition_id == transition_id and
                marker.attempt_epoch == attempt_epoch and
                marker.source_group_id == source_group_id and
                marker.destination_group_id == destination_group_id;
        }

        pub fn thinReplayInputsHaveDerivedWork(
            req: types.BatchRequest,
            deleted_artifact_keys: []const []u8,
            changed_artifact_keys: []const []u8,
            derived_changed_flags: []const bool,
        ) bool {
            if (req.deletes.len != 0 or
                req.graph_writes.len != 0 or
                req.graph_deletes.len != 0 or
                deleted_artifact_keys.len != 0 or
                changed_artifact_keys.len != 0 or
                req.split_checkpoint != null or
                req.split_replication != null or
                req.split_transition != null or
                req.transaction != null)
            {
                return true;
            }
            for (derived_changed_flags) |changed| {
                if (changed) return true;
            }
            return false;
        }

        pub fn unchangedDerivedReplayTargetsServiceable(self: anytype, alloc: Allocator) !bool {
            for (S.ownerField(self, "core").*.index_manager.dense_indexes.items) |*entry| {
                if (!try index_manager_mod.denseConfigRequiresArtifactCoverage(alloc, entry.config)) continue;
                const expected = (try loadDenseArtifactTargetCounter(alloc, S.ownerField(self, "core").*.store, entry.config.name)) orelse return false;
                if (expected != 0 and entry.index.stats().active_count == 0) return false;
            }
            return true;
        }

        pub fn validateLiveReplicationIntegrityEffects(self: anytype, alloc: Allocator, txn: anytype, req: types.BatchRequest) !void {
            const integrity = @import("relational/integrity/integrity.zig");
            const activation = @import("relational/integrity/activation.zig");
            const retirement = @import("relational/integrity/retirement.zig");
            const catalog_mod = @import("relational/integrity/catalog.zig");
            var loaded: ?catalog_mod.Catalog = null;
            defer if (loaded) |*catalog| catalog.deinit();
            for (req.writes) |write| {
                if (!isProtectedIntegrityKey(write.key)) continue;
                const maintenance = @import("relational/indexes/maintenance_contract.zig");
                if (maintenance.isControlKey(write.key)) {
                    // Index maintenance does not require an FK/unique catalog.
                    // The replicated desired state is fenced by its index identity,
                    // never by this replica's independent coverage progress.
                    const id = try @import("relational/indexes/records.zig").Id.decode(write.key[maintenance.control_prefix.len..]);
                    var pinned = S.ownerField(self, "core").*.relational_indexes.acquire() orelse return error.PreparedGenerationChanged;
                    defer pinned.deinit();
                    const index = for (pinned.plan.boundIndexes()) |candidate| {
                        if (candidate.id().mapKey() == id.mapKey()) break candidate;
                    } else return error.PreparedGenerationChanged;
                    const next = try maintenance.Control.decode(write.value);
                    const before = try maintenance.readControl(txn, index.id());
                    const identical = next.epoch == before.epoch and std.mem.eql(u8, &next.last_request, &before.last_request);
                    if (!identical and (before.epoch == std.math.maxInt(u64) or next.epoch != before.epoch + 1))
                        return error.PreparedGenerationChanged;
                    continue;
                }
                if (loaded == null) loaded = try catalog_mod.decode(alloc, txn.get(catalog_mod.key) catch |err| switch (err) {
                    error.NotFound => return error.IntegrityCatalogChanged,
                    else => return err,
                });
                const catalog = loaded.?;
                if (std.mem.eql(u8, write.key, activation.validation_key)) {
                    const next = try activation.ValidationRecord.decode(write.value);
                    const namespace = (try @import("doc_identity.zig").loadNamespaceTxn(txn)) orelse return error.IdentityNamespaceMismatch;
                    if (!next.binding.fence.namespace.eql(namespace) or !next.progress.matches(catalog, try activation.ownership(txn)) or
                        !std.mem.eql(u8, &next.binding.before_schema, &catalog.schema_digest) or next.binding.before_version != catalog.schema_version)
                        return error.SchemaValidationJobChanged;
                } else if (std.mem.eql(u8, write.key, activation.validation_inputs_key)) {
                    var expected: ?[32]u8 = null;
                    for (req.writes) |sibling| if (std.mem.eql(u8, sibling.key, activation.validation_key)) {
                        expected = (try activation.ValidationRecord.decode(sibling.value)).binding.inputs;
                        break;
                    };
                    if (expected == null) expected = (try activation.ValidationRecord.decode(try txn.get(activation.validation_key))).binding.inputs;
                    if (!std.mem.eql(u8, &@import("relational/schema_change/schema_owner_contract.zig").hash(write.value), &expected.?)) return error.SchemaValidationJobChanged;
                    _ = try @import("relational/schema_change/schema_owner_contract.zig").inputParts(write.value);
                } else if (std.mem.eql(u8, write.key, activation.key)) {
                    const next = try activation.Progress.decode(write.value);
                    if (!next.matches(catalog, try activation.ownership(txn)) or next.schema_version != catalog.schema_version)
                        return error.IntegrityCatalogChanged;
                } else if (std.mem.eql(u8, write.key, retirement.key)) {
                    const next = try retirement.Progress.decode(write.value);
                    if (!std.mem.eql(u8, &next.owner, &try activation.ownership(txn)) or
                        !std.mem.eql(u8, &next.generation_set, &activation.generationSet(catalog)) or
                        next.schema_version != catalog.schema_version) return error.IntegrityCatalogChanged;
                    for (next.generations) |generation| if (catalog.findGeneration(generation) == null) return error.IntegrityCatalogChanged;
                } else {
                    const parsed = try integrity.parseKey(write.key);
                    const binding = catalog.findGeneration(parsed.address.generation) orelse return error.IntegrityCatalogChanged;
                    if (binding.retired or binding.definition.kind != .unique) return error.IntegrityCatalogChanged;
                    if (!S.ownerField(self, "core").*.byteRange().contains(&parsed.address.routing)) return error.KeyOutOfRange;
                    try integrity.validateOperation(.{ .kind = .put, .key = write.key, .routing_key = &parsed.address.routing, .value = write.value });
                }
            }
            for (req.deletes) |key| {
                if (!isProtectedIntegrityKey(key)) continue;
                if (loaded == null) loaded = try catalog_mod.decode(alloc, txn.get(catalog_mod.key) catch |err| switch (err) {
                    error.NotFound => return error.IntegrityCatalogChanged,
                    else => return err,
                });
                const parsed = try integrity.parseKey(key);
                const binding = loaded.?.findGeneration(parsed.address.generation) orelse return error.IntegrityCatalogChanged;
                if (binding.definition.kind != .unique) return error.IntegrityCatalogChanged;
                if (!S.ownerField(self, "core").*.byteRange().contains(&parsed.address.routing)) return error.KeyOutOfRange;
            }
        }

        pub fn validateMergeCleanupPageLocked(self: anytype, state: merge_state_mod.State, req: types.BatchRequest) !void {
            const page = req.merge_page.?;
            const merged = state.merged_range.?;
            const donor: types.ByteRange = if (!std.mem.eql(u8, merged.start, state.receiver_base_range.start))
                .{ .start = merged.start, .end = state.receiver_base_range.start }
            else
                .{ .start = state.receiver_base_range.end, .end = merged.end };
            const lower = if (page.after.len != 0) try internal_keys.documentKeyAlloc(S.ownerField(self, "alloc").*, page.after) else try documentRangeLowerAlloc(S.ownerField(self, "alloc").*, donor.start);
            defer S.ownerField(self, "alloc").*.free(lower);
            const upper = if (donor.end.len != 0) try documentRangeLowerAlloc(S.ownerField(self, "alloc").*, donor.end) else null;
            defer if (upper) |value| S.ownerField(self, "alloc").*.free(value);
            var txn = try S.ownerField(self, "core").*.store.beginReadTxn();
            defer txn.abort();
            // Cleanup does not need row payload hydration or JSON reconstruction.
            var cursor = try txn.openPhysicalCursorAdapter();
            defer cursor.close();
            cursor.setUpperBound(upper);
            var index: usize = 0;
            var item = try cursor.seekAtOrAfter(lower);
            while (item) |row| : (item = try cursor.next()) {
                if (upper) |bound| if (std.mem.order(u8, row.key, bound) != .lt) break;
                const logical = (try internal_keys.decodeDocumentComponentAlloc(S.ownerField(self, "alloc").*, row.key)) orelse continue;
                defer S.ownerField(self, "alloc").*.free(logical);
                if (internal_keys.isInternalUserKey(logical)) continue;
                if (page.after.len != 0 and std.mem.order(u8, logical, page.after) != .gt) continue;
                if (index != 0 and std.mem.eql(u8, logical, req.deletes[index - 1])) continue;
                if (index == req.deletes.len or !std.mem.eql(u8, logical, req.deletes[index])) return error.InvalidMergePage;
                index += 1;
                if (index == req.deletes.len and !page.exhausted) return;
            }
            if (index != req.deletes.len) return error.InvalidMergePage;
        }

        pub fn validateResolvedKeyOwnership(self: anytype, key: []const u8) !void {
            return S.ownerField(self, "core").*.validateParticipantKey(key);
        }

        pub fn validateRestoreStagingReplicationEffects(self: anytype, alloc: Allocator, txn: anytype, req: types.BatchRequest) !void {
            if (req.relational_index_maintenance != null) return error.InvalidRestoreStagingCommand;
            const integrity = @import("relational/integrity/integrity.zig");
            const activation = @import("relational/integrity/activation.zig");
            const catalog_mod = @import("relational/integrity/catalog.zig");
            if (req.transforms.len != 0 or req.graph_writes.len != 0 or req.graph_deletes.len != 0 or req.relational_repair or req.relational_activation != null or req.relational_retirement != null or req.integrity.len != 0 or req.integrity_commands.len != 0) return error.InvalidRestoreStagingCommand;
            const raw_catalog = txn.get(catalog_mod.key) catch |err| switch (err) {
                error.NotFound => return error.IntegrityCatalogChanged,
                else => return err,
            };
            var catalog = try catalog_mod.decode(alloc, raw_catalog);
            defer catalog.deinit();
            for (req.writes) |write| {
                if (std.mem.eql(u8, write.key, activation.key)) {
                    const before = try activation.status(txn, catalog);
                    const after = try activation.Progress.decode(write.value);
                    if (!after.matches(catalog, before.owner) or after.schema_version != catalog.schema_version) return error.IntegrityCatalogChanged;
                } else {
                    const parsed = try integrity.parseKey(write.key);
                    if (!S.ownerField(self, "core").*.byteRange().contains(&parsed.address.routing)) return error.KeyOutOfRange;
                    const binding = catalog.findGeneration(parsed.address.generation) orelse return error.IntegrityCatalogChanged;
                    if (binding.retired or binding.definition.kind != .unique) return error.IntegrityCatalogChanged;
                    try integrity.validateOperation(.{ .kind = .put, .key = write.key, .routing_key = &parsed.address.routing, .value = write.value });
                }
            }
            for (req.deletes) |key| {
                const parsed = try integrity.parseKey(key);
                if (!S.ownerField(self, "core").*.byteRange().contains(&parsed.address.routing)) return error.KeyOutOfRange;
                const binding = catalog.findGeneration(parsed.address.generation) orelse return error.IntegrityCatalogChanged;
                if (binding.retired or binding.definition.kind != .unique) return error.IntegrityCatalogChanged;
            }
        }

        pub fn waitForResolvedTransactionSync(self: anytype, sync_level: types.SyncLevel, sequence: u64) !void {
            try self.waitForResolvedTransactionSyncWithCancellation(sync_level, sequence, .none);
        }

        pub fn activeSplitShadow(self: anytype) ?*ShadowState {
            // Recovery and the serving wrapper share the same ticket/mutex owner.
            // The context is updated under the primary apply fence during split setup
            // and teardown; a copied wrapper must not capture stale split ownership.
            if (S.ownerField(self, "transaction_recovery_local_context").*) |ctx| return ctx.split_shadow;
            return S.ownerField(self, "shadow").*;
        }

        pub fn appendNeighborContextHintsToRecord(ctx: *const BatchExecutionContext, record: *change_journal_mod.Record, keys_to_add: []const []const u8) !void {
            if (keys_to_add.len > 0) {
                const merged = merge: {
                    var keys = std.ArrayListUnmanaged([]const u8).empty;
                    defer keys.deinit(ctx.alloc);
                    try keys.appendSlice(ctx.alloc, record.changed_doc_keys);
                    errdefer for (keys.items[record.changed_doc_keys.len..]) |key| ctx.alloc.free(key);
                    var seen = std.StringHashMapUnmanaged(void).empty;
                    defer seen.deinit(ctx.alloc);
                    for (record.changed_doc_keys) |key| try seen.put(ctx.alloc, key, {});
                    for (keys_to_add) |key| try appendUniqueReplayRecordKeyWithSet(ctx.alloc, &keys, &seen, key);
                    break :merge try keys.toOwnedSlice(ctx.alloc);
                };
                ctx.alloc.free(record.changed_doc_keys);
                record.changed_doc_keys = merged;
                if (!journalRecordHasHint(record.*, .enrichment)) {
                    const targets = try std.mem.concat(ctx.alloc, change_journal_mod.TargetHint, &.{ record.target_hints, &.{.enrichment} });
                    ctx.alloc.free(record.target_hints);
                    record.target_hints = targets;
                }
            }
        }

        pub fn appendReplicationBatchMutationCommitLockedContext(ctx: *const BatchExecutionContext, request: types.BatchRequest) !?ReplicationDeferredCommitGate {
            const projected = replicationCommitContext(ctx);
            return try replication_commit.appendReplicationBatchMutationCommitLockedContext(&projected, request);
        }

        pub fn appendReplicationEncodedBatchMutationCommitLockedContext(ctx: *const BatchExecutionContext, payload: []const u8) !?ReplicationDeferredCommitGate {
            const projected = replicationCommitContext(ctx);
            return try replication_commit.appendReplicationEncodedBatchMutationCommitLockedContext(&projected, payload);
        }

        pub fn appendReplicationEncodedBatchMutationCommitLockedContextStrict(ctx: *const BatchExecutionContext, payload: []const u8, strict_append: bool) !?ReplicationDeferredCommitGate {
            const projected = replicationCommitContext(ctx);
            return try replication_commit.appendReplicationEncodedBatchMutationCommitLockedContextStrict(&projected, payload, strict_append);
        }

        pub fn appendReplicationReplayPayloadCommitLockedContext(ctx: *const BatchExecutionContext, payload: []const u8) !?ReplicationDeferredCommitGate {
            const projected = replicationCommitContext(ctx);
            return try replication_commit.appendReplicationReplayPayloadCommitLockedContext(&projected, payload);
        }

        pub fn appliedSequenceUpdatesWithConfigHashes(
            alloc: Allocator,
            index_manager: *index_manager_mod.IndexManager,
            updates: []const apply_state.AppliedSequenceUpdate,
        ) ![]apply_state.AppliedSequenceUpdate {
            const enriched = try alloc.alloc(apply_state.AppliedSequenceUpdate, updates.len);
            for (updates, 0..) |update, i| {
                enriched[i] = update;
                if (enriched[i].config_hash == 0) {
                    if (index_manager.get(update.index_name)) |cfg| {
                        enriched[i].config_hash = types.indexConfigHash(cfg.*);
                    }
                }
                // Native batches publish their WAL watermark directly; their generic
                // update never writes a count sidecar. Avoid pinning a read generation
                // on every ingest batch just to discard that count below.
                if (enriched[i].published_count == null and
                    !index_manager.densePostingWalAuthoritativeByName(update.index_name))
                {
                    if (index_manager.denseIndex(update.index_name)) |entry| {
                        enriched[i].published_count = entry.index.servingActiveCountForCheckpoint();
                    }
                }
            }
            return enriched;
        }

        pub fn applyCommittedBatchToShadow(self: anytype, shadow: *ShadowState, batch: derived_types.DerivedBatch) !void {
            const managed_indexes = try shadow.manager.managedIndexes(S.ownerField(self, "alloc").*);
            defer {
                for (managed_indexes) |index_ref| S.ownerField(self, "alloc").*.free(@constCast(index_ref.name));
                S.ownerField(self, "alloc").*.free(managed_indexes);
            }

            const async_resources = S.ownerField(self, "core").*.asyncResources();
            const ctx = AsyncContext{
                .alloc = S.ownerField(self, "alloc").*,
                .io = S.ownerField(self, "backend_runtime").*.io(),
                .store = async_resources.store,
                .relational_base_rows = relationalColumns(self) != null,
                .index_manager = shadow.manager,
                .apply_mutex = async_resources.apply_mutex,
                .snapshot_replay_admission = async_resources.snapshot_replay_admission,
                .allow_graph_materialization = false,
                .projection_only = true,
            };

            for (managed_indexes) |index_ref| {
                if (!batchAffectsManagedIndex(shadow.manager, batch, index_ref)) continue;
                try applyDerivedBatchToIndexContext(&ctx, batch, index_ref);
            }
        }

        pub fn applyCommittedBatchToShadowOrdered(self: anytype, batch: derived_types.DerivedBatch, ticket: u64) void {
            const shadow = activeSplitShadow(self) orelse return;
            const io = S.ownerField(self, "backend_runtime").*.io() orelse S.ownerField(self, "backend_runtime").*.filesystemIo() orelse std.Options.debug_io;
            shadow.apply_mutex.lockUncancelable(io);
            while (shadow.applied_ticket != ticket) {
                shadow.apply_advanced.waitUncancelable(io, &shadow.apply_mutex);
            }
            defer {
                shadow.applied_ticket = ticket + 1;
                shadow.apply_advanced.broadcast(io);
                shadow.apply_mutex.unlock(io);
            }
            if (shadow.repair_required) return;

            applyCommittedBatchToShadow(self, shadow, batch) catch |err| {
                // The primary row and its durable replay record are already committed.
                // Do not report a false write failure. Instead fail split publication
                // closed; the durable replay remains the repair source of truth.
                shadow.repair_required = true;
                std.log.err(
                    "split shadow apply failed after primary commit ticket={} sequence={} err={}",
                    .{ ticket, batch.sequence, err },
                );
            };
        }

        pub fn asyncIndexProfileEnabled() bool {
            const cached = D.async_index_profile_enabled_cache.*.load(.monotonic);
            if (cached == 1 or cached == 2) return cached == 2;
            if (cached == 3) return waitForCachedBool(&D.async_index_profile_enabled_cache.*);
            if (D.async_index_profile_enabled_cache.*.cmpxchgStrong(0, 3, .acq_rel, .monotonic) != null) {
                return waitForCachedBool(&D.async_index_profile_enabled_cache.*);
            }
            if (comptime builtin.os.tag == .freestanding) {
                D.async_index_profile_enabled_cache.*.store(1, .release);
                return false;
            }
            const enabled = if (getenv("ANTFLY_ASYNC_INDEX_PROFILE")) |raw_z|
                envBoolEnabled(raw_z)
            else
                benchMetricsEnabled();
            D.async_index_profile_enabled_cache.*.store(if (enabled) 2 else 1, .release);
            return enabled;
        }

        pub const atomicMaxU64 = execution_resources.atomicMaxU64;

        pub fn benchMetricsEnabled() bool {
            const cached = D.bench_metrics_enabled_cache.*.load(.monotonic);
            if (cached == 1 or cached == 2) return cached == 2;
            if (cached == 3) return waitForCachedBool(&D.bench_metrics_enabled_cache.*);
            if (D.bench_metrics_enabled_cache.*.cmpxchgStrong(0, 3, .acq_rel, .monotonic) != null) {
                return waitForCachedBool(&D.bench_metrics_enabled_cache.*);
            }
            if (comptime builtin.os.tag == .freestanding) {
                D.bench_metrics_enabled_cache.*.store(1, .release);
                return false;
            }
            const raw_z = getenv("ANTFLY_BENCH_METRICS") orelse
                getenv("ANTFLY_BENCH_BATCH_PROFILE") orelse {
                D.bench_metrics_enabled_cache.*.store(1, .release);
                return false;
            };
            const enabled = envBoolEnabled(raw_z);
            D.bench_metrics_enabled_cache.*.store(if (enabled) 2 else 1, .release);
            return enabled;
        }

        pub fn boundaryFailureErrorName(failure: *const runtime_failure_abi.FailureIdentity, fallback: anyerror) []const u8 {
            return if (failure.error_name_len > 0) failure.errorName() else @errorName(fallback);
        }

        pub fn cachedEnvUsize(cache: *std.atomic.Value(usize), name: [:0]const u8, default_value: usize) usize {
            const cached = cache.load(.acquire);
            if (cached != 0) return cached - 1;

            const value = readEnvUsize(name, default_value);
            const encoded = value +% 1;
            _ = cache.cmpxchgWeak(0, encoded, .acq_rel, .acquire);
            return cache.load(.acquire) - 1;
        }

        pub fn cachedOptionalEnvUsize(cache: *std.atomic.Value(usize), name: [:0]const u8) ?usize {
            const cached = cache.load(.acquire);
            if (cached != 0) return if (cached == 1) null else cached - 2;

            if (comptime builtin.os.tag == .freestanding) {
                _ = cache.cmpxchgWeak(0, 1, .acq_rel, .acquire);
            } else {
                const encoded: usize = blk: {
                    const raw = getenv(name) orelse break :blk 1;
                    if (raw.len == 0) break :blk 1;
                    const value = std.fmt.parseUnsigned(usize, raw, 10) catch break :blk 1;
                    break :blk value +% 2;
                };
                _ = cache.cmpxchgWeak(0, encoded, .acq_rel, .acquire);
            }

            const loaded = cache.load(.acquire);
            return if (loaded == 1) null else loaded - 2;
        }

        pub fn clampReplayTruncationForRepairPins(
            alloc: Allocator,
            checkpoint: ?index_repair_state.Location,
            effective: u64,
        ) !u64 {
            if (comptime builtin.os.tag == .freestanding) {
                return effective;
            } else {
                const location = checkpoint orelse return effective;
                var state = index_repair_state.loadAt(alloc, location) catch |err| switch (err) {
                    error.FileNotFound => return effective,
                    // A malformed local repair checkpoint may have contained a zero or
                    // finalized replay pin. Retain everything until an operator repairs
                    // the checkpoint; never convert corruption into replay loss.
                    error.InvalidIndexRepairState => return 0,
                    else => return err,
                };
                defer state.deinit(alloc);
                const pin = state.minimumRetainAfterSequence() orelse return effective;
                return @min(effective, pin);
            }
        }

        pub fn currentTimeNs() u64 {
            return platform_clock.Clock.real().nowRealtimeNs();
        }

        pub fn deferExternalBulkExecutorNotification(ctx: *AsyncContext, sync_level: types.SyncLevel, sequence: u64) bool {
            switch (sync_level) {
                .propose, .write, .enrichments => {},
                .full_text, .full_index => return false,
            }
            if (ctx.dense_admission.external_sessions.load(.acquire) == 0) return false;
            ctx.dense_admission.deferSequence(sequence);
            return true;
        }

        pub const elapsedSince = execution_resources.elapsedSince;

        // A backfilled field can have serving adjacency before its first
        // ordered write creates a graph artifact. Journal its previous keys
        // too so thin replay resolves each against the committed postimage.
        // A surviving contributor still supplies a write, not a deletion.
        fn appendPreviousGraphFieldKeys(
            alloc: Allocator,
            manager: anytype,
            document: []const u8,
            stored_key: []const u8,
            before: []const u8,
            indexes: []const []const u8,
            changed: *std.ArrayListUnmanaged([]u8),
            seen: *std.StringHashMapUnmanaged(void),
        ) !void {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const scratch = arena.allocator();
            var root: ?std.json.Value = null;
            for (indexes) |name| {
                const graph = manager.graphIndex(name) orelse return error.IndexNotFound;
                for (graph.edge_type_configs) |edge| {
                    const field = edge.field_name orelse continue;
                    if (root == null) {
                        const json = try manager.materializeStoredValueAlloc(scratch, stored_key, before);
                        root = try std.json.parseFromSliceLeaky(std.json.Value, scratch, json, .{});
                        if (root.? != .object) return;
                    }
                    var targets: std.ArrayListUnmanaged([]u8) = .empty;
                    try @import("graph_field_plan.zig").appendGraphFieldTargets(scratch, &targets, root.?.object, field);
                    for (targets.items) |target| {
                        const key = try internal_keys.graphEdgeArtifactKeyAlloc(scratch, document, name, edge.name, target);
                        try appendUniqueOwnedKeyIndexed(alloc, changed, seen, key);
                    }
                }
            }
        }

        pub fn encodeStoreLookupKeyAlloc(self: anytype, alloc: Allocator, key: []const u8) ![]u8 {
            // Point reads deliberately avoid the global apply lock. Fence before
            // consulting the runtime schema so a native generation swap cannot encode
            // a lookup with the old keyspace and execute it against the new store.
            if (S.ownerField(self, "core").*.store.portableImportPublicationInProgress()) {
                return error.PortableImportPublicationInProgress;
            }
            if (internal_keys.isInternalUserKey(key) or std.mem.startsWith(u8, key, "\x00\x00__metadata__:") or isSplitMetadataKey(key)) {
                return try alloc.dupe(u8, key);
            }
            var schema_view = S.ownerField(self, "core").*.acquireSchemaView();
            defer if (schema_view) |*view| view.release();
            return try encodeStoreLookupKeyWithPinnedSchemaAlloc(self, alloc, key, schema_view);
        }

        pub fn encodeStoreLookupKeyWithPinnedSchemaAlloc(self: anytype, alloc: Allocator, key: []const u8, schema_view: ?schema_registry_mod.SchemaView) ![]u8 {
            const context = .{ .core = S.ownerField(self, "core").* };
            return execution_resources.encodeStoreLookupKeyWithPinnedSchemaAlloc(&context, alloc, key, schema_view);
        }

        pub fn encodeThinReplayRecordPayload(
            alloc: Allocator,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
            artifacts: struct {
                deleted: []const []const u8 = &.{},
                changed: []const []const u8 = &.{},
                unit_writes: []const types.BatchWrite = &.{},
                unit_deletes: []const []const u8 = &.{},
            },
            overwritten_flags: []const bool,
            derived_changed_flags: []const bool,
            sequence: u64,
            include_generated_enrichment_hint: bool,
            index_manager: ?*index_manager_mod.IndexManager,
            sync_targets_out: ?*ManagedSyncTargets,
            owning_table: ?[]const u8,
        ) ![]u8 {
            if ((index_manager == null) != (sync_targets_out == null)) return error.InvalidArgument;
            if (derived_changed_flags.len != req.writes.len) return error.InvalidArgument;
            var changed_doc_keys = std.ArrayListUnmanaged([]const u8).empty;
            var changed_doc_key_set = std.StringHashMapUnmanaged(void).empty;
            errdefer {
                for (changed_doc_keys.items) |key| alloc.free(@constCast(key));
                changed_doc_keys.deinit(alloc);
            }
            var deleted_doc_keys = std.ArrayListUnmanaged([]const u8).empty;
            var deleted_doc_key_set = std.StringHashMapUnmanaged(void).empty;
            errdefer {
                for (deleted_doc_keys.items) |key| alloc.free(@constCast(key));
                deleted_doc_keys.deinit(alloc);
            }
            var overwritten_doc_keys = std.ArrayListUnmanaged([]const u8).empty;
            var overwritten_doc_key_set = std.StringHashMapUnmanaged(void).empty;
            errdefer {
                for (overwritten_doc_keys.items) |key| alloc.free(@constCast(key));
                overwritten_doc_keys.deinit(alloc);
            }
            var thin_changed_artifact_keys = std.ArrayListUnmanaged([]const u8).empty;
            var thin_changed_artifact_key_set = std.StringHashMapUnmanaged(void).empty;
            errdefer {
                for (thin_changed_artifact_keys.items) |key| alloc.free(@constCast(key));
                thin_changed_artifact_keys.deinit(alloc);
            }
            var target_hints = std.ArrayListUnmanaged(change_journal_mod.TargetHint).empty;
            errdefer target_hints.deinit(alloc);
            defer {
                changed_doc_key_set.deinit(alloc);
                deleted_doc_key_set.deinit(alloc);
                overwritten_doc_key_set.deinit(alloc);
                thin_changed_artifact_key_set.deinit(alloc);
            }

            var saw_overwritten = false;

            for (req.writes, 0..) |write, i| {
                if (!derived_changed_flags[i]) continue;
                const extracted_write = extracted[i];
                // PR #957 review, blocker 8: a write with no content (an
                // `_edges`-only document is one shape; an `_embeddings`-only write
                // is another) can never match a generated enrichment request --
                // those are declared against document FIELDS, and a content-less
                // write has none to chunk or embed. Gating this whole block on
                // hasDocument() (rather than waking the enrichment worker for
                // every write whenever any generated-enrichment target exists)
                // keeps that content-less write's key out of changed_doc_keys
                // entirely. Recording it there would otherwise put the #938 fix
                // right back where it started: full-text/algebraic replay also
                // consumes this list, and once this batch's OTHER writes give the
                // record a full_text hint, it would wait forever for a primary row
                // this key will never have.
                if (extracted_write.hasDocument()) {
                    try appendUniqueReplayRecordKeyWithSet(alloc, &changed_doc_keys, &changed_doc_key_set, write.key);
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .algebraic);
                    if (include_generated_enrichment_hint) {
                        try appendUniqueReplayRecordHint(alloc, &target_hints, .enrichment);
                    }
                }

                for (extracted_write.dense_embeddings) |embedding| {
                    if (embedding.artifact_key) |artifact_key| try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, artifact_key);
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .dense_vector);
                }
                for (extracted_write.sparse_embeddings) |embedding| {
                    if (embedding.artifact_key) |artifact_key| try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, artifact_key);
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .sparse_vector);
                }
                if (extracted_write.mentioned_graph_indexes.len > 0 or extracted_write.graph_writes.len > 0) {
                    // Graph-only content (an `_edges`-only document, for example) has
                    // no full-text/dense/sparse/algebraic payload. changed_doc_keys
                    // feeds those replay workers, which reconstruct a synthetic
                    // upsert for every key it contains and expect to find a primary
                    // row. A document whose only content is edges never has one, so
                    // recording its key here would make full-text replay retry
                    // ReplayDocumentNotVisible forever (issue #938). The graph
                    // worker replays this change through changed_artifact_keys
                    // instead, so only the hint belongs here.
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
                }
                if (overwritten_flags[i] and extracted_write.hasDocument()) {
                    try appendUniqueReplayRecordKeyWithSet(alloc, &overwritten_doc_keys, &overwritten_doc_key_set, write.key);
                    saw_overwritten = true;
                }
            }

            if (saw_overwritten) {
                try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .dense_vector);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .sparse_vector);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .algebraic);
            }

            for (artifacts.changed) |key| {
                try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, key);
                if (internal_keys.isEmbeddingArtifactKey(key) or internal_keys.isDerivedEmbeddingArtifactKey(key)) {
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .dense_vector);
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .sparse_vector);
                }
                if (internal_keys.isChunkArtifactRecordKey(key)) try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
                if (internal_keys.isGraphEdgeArtifactKey(key) or internal_keys.isAssetArtifactKey(key) or internal_keys.isChunkArtifactRecordKey(key)) try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
                if (internal_keys.isAssetArtifactKey(key)) {
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .resolution);
                    // Match generated publication records: even an unchanged
                    // source can publish a newer healthy manifest whose repair
                    // effect must reach every consumer before target advance.
                    inline for (.{ .full_text, .dense_vector, .sparse_vector, .algebraic }) |hint|
                        try appendUniqueReplayRecordHint(alloc, &target_hints, hint);
                }
                // A committed resolution artifact re-drives sibling resolvers over
                // the same source (compositional event identity composes sibling
                // canonical keys). The runtime maps the key back to its source
                // extraction; byte-stable recomputes emit no further resolution
                // record, so the fan-back terminates.
                if (internal_keys.isResolutionArtifactKey(key)) {
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .resolution);
                }
            }

            // Match recordFromDerivedBatch. Direct edge mutations identify
            // artifacts and do not imply a primary upsert for their owner.
            for (req.graph_writes) |write| {
                const artifact_key = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, if (write.owner_document.len > 0) write.owner_document else if (write.owner.len > 0) write.owner else write.source, write.index_name, write.edge_type, write.target, write.source, write.edge_id);
                defer alloc.free(artifact_key);
                try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, artifact_key);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
            }
            for (req.graph_deletes) |delete| {
                // An edge deletion changes the source document's graph projection; it
                // does not delete the source document. Classifying it as a document
                // deletion makes graph replay clear every source edge before applying
                // the targeted artifact delta.
                const artifact_key = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, if (delete.owner_document.len > 0) delete.owner_document else if (delete.owner.len > 0) delete.owner else delete.source, delete.index_name, delete.edge_type, delete.target, delete.source, delete.edge_id);
                defer alloc.free(artifact_key);
                try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, artifact_key);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
            }

            var neighbor_hints = hints: {
                const active = index_manager orelse break :hints NeighborContextReplayHints{};
                if (!active.hasAssetNeighborContext()) break :hints NeighborContextReplayHints{};
                var direct_writes = std.ArrayListUnmanaged(types.GraphEdgeWrite).empty;
                defer direct_writes.deinit(alloc);
                try direct_writes.appendSlice(alloc, req.graph_writes);
                for (extracted, 0..) |write, i| {
                    if (derived_changed_flags[i]) try direct_writes.appendSlice(alloc, write.graph_writes);
                }
                var notification_artifacts = std.ArrayListUnmanaged([]const u8).empty;
                defer notification_artifacts.deinit(alloc);
                try notification_artifacts.appendSlice(alloc, thin_changed_artifact_keys.items);
                for (artifacts.deleted) |key| try notification_artifacts.append(alloc, key);
                break :hints try directGraphNeighborContextHintsAlloc(alloc, req, direct_writes.items, notification_artifacts.items, active, owning_table);
            };
            defer neighbor_hints.deinit(alloc);
            if (neighbor_hints.keys.len > 0) try appendUniqueReplayRecordHint(alloc, &target_hints, .enrichment);
            for (neighbor_hints.keys) |key| try appendUniqueReplayRecordKeyWithSet(alloc, &changed_doc_keys, &changed_doc_key_set, key);

            for (req.deletes) |key| {
                try appendUniqueReplayRecordKeyWithSet(alloc, &deleted_doc_keys, &deleted_doc_key_set, key);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .dense_vector);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .sparse_vector);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .algebraic);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
            }
            for (artifacts.deleted) |key| {
                try appendUniqueReplayRecordKeyWithSet(alloc, &deleted_doc_keys, &deleted_doc_key_set, key);
                // Artifact removals advance the same source stream as upserts. Keep
                // them in the artifact-key lane so source-specific readiness cannot
                // report complete while a consumer still owes a delete.
                try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, key);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .dense_vector);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .sparse_vector);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .algebraic);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
                if (internal_keys.isAssetArtifactKey(key) or internal_keys.isChunkArtifactRecordKey(key) or internal_keys.isGraphEdgeArtifactKey(key)) {
                    try appendUniqueReplayRecordKeyWithSet(alloc, &thin_changed_artifact_keys, &thin_changed_artifact_key_set, key);
                    if (internal_keys.isChunkArtifactRecordKey(key)) try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
                    try appendUniqueReplayRecordHint(alloc, &target_hints, .graph);
                    if (internal_keys.isAssetArtifactKey(key)) try appendUniqueReplayRecordHint(alloc, &target_hints, .resolution);
                }
            }

            // The general artifact lane carries both writes and deletes.
            // Use the prepared effect's direction for text replay. Only
            // logical unit keys belong here, never bodies or receipts.
            for (artifacts.unit_deletes) |key| {
                if (!internal_keys.isDocumentUnitArtifactRecordKey(key)) continue;
                try appendUniqueReplayRecordKeyWithSet(alloc, &deleted_doc_keys, &deleted_doc_key_set, key);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
            }
            for (artifacts.unit_writes) |write| {
                if (!internal_keys.isDocumentUnitArtifactRecordKey(write.key) or deleted_doc_key_set.contains(write.key)) continue;
                try appendUniqueReplayRecordKeyWithSet(alloc, &changed_doc_keys, &changed_doc_key_set, write.key);
                try appendUniqueReplayRecordHint(alloc, &target_hints, .full_text);
            }
            var record: change_journal_mod.Record = .{ .sequence = sequence };
            defer change_journal_mod.deinitRecord(alloc, &record);
            record.changed_doc_keys = try changed_doc_keys.toOwnedSlice(alloc);
            record.deleted_doc_keys = try deleted_doc_keys.toOwnedSlice(alloc);
            record.overwritten_doc_keys = try overwritten_doc_keys.toOwnedSlice(alloc);
            record.changed_artifact_keys = try thin_changed_artifact_keys.toOwnedSlice(alloc);
            record.target_hints = try target_hints.toOwnedSlice(alloc);
            if (sync_targets_out) |out|
                out.* = try collectManagedSyncTargetsForRecord(alloc, index_manager.?, record);
            return try change_journal_mod.encodeRecord(alloc, record);
        }

        pub fn enforcePortableRuntimeGateOptional(pending: ?*const std.atomic.Value(bool)) !void {
            const configured = pending orelse return;
            if (configured.load(.acquire)) return error.PortableRuntimeActivationPending;
        }

        pub fn envBoolEnabled(raw: []const u8) bool {
            return !(std.mem.eql(u8, raw, "0") or
                std.ascii.eqlIgnoreCase(raw, "false") or
                std.ascii.eqlIgnoreCase(raw, "no"));
        }

        pub fn getenv(name: [*:0]const u8) ?[]const u8 {
            return platform.env.getenv(name);
        }

        pub const isMetadataKey = internal_keys.isMutationMetadataKey;

        pub const isSplitMetadataKey = execution_resources.isSplitMetadataKey;

        pub fn journalRecordHasHint(record: change_journal_mod.Record, hint: change_journal_mod.TargetHint) bool {
            for (record.target_hints) |candidate| {
                if (candidate == hint) return true;
            }
            return false;
        }

        pub fn loadManagedAppliedSequenceContext(
            alloc: Allocator,
            index_manager: *const index_manager_mod.IndexManager,
            store: anytype,
            index_ref: index_manager_mod.ManagedIndexRef,
        ) !u64 {
            // A WAL-authoritative dense index carries its exact durable replay
            // boundary in the posting checkpoint/WAL commit stream. The projection
            // metadata accessor overlays that boundary on the rarer lifecycle fields.
            if (index_ref.kind == .dense_vector and
                index_manager.densePostingWalAuthoritativeByName(index_ref.name))
            {
                const checkpoint = index_manager.denseProjectionCheckpointMetadata(index_ref.name) orelse
                    return error.InvalidDerivedApplyState;
                return checkpoint.applied_sequence;
            }
            return try apply_state.loadAppliedSequence(alloc, store, index_ref.name);
        }

        pub fn lockApply(self: anytype) void {
            S.ownerField(self, "core").*.lockApply();
        }

        pub fn lockAtomicWithBackoff(mutex: *std.atomic.Mutex) void {
            var attempts: usize = 0;
            while (!mutex.tryLock()) : (attempts += 1) {
                if (builtin.os.tag == .freestanding or builtin.single_threaded) {
                    std.atomic.spinLoopHint();
                    continue;
                }
                if (attempts < 64) {
                    std.atomic.spinLoopHint();
                    continue;
                }
                if (attempts < 128) {
                    @import("antfly_platform").time.yieldNow();
                    continue;
                }
                const backoff_step = @min(attempts - 128, 5);
                const sleep_ns = @min(@as(u64, 50_000) << @intCast(backoff_step), @as(u64, 1_000_000));
                sleepNs(sleep_ns);
            }
        }

        pub fn lockAtomicWithBackoffProfiled(mutex: *std.atomic.Mutex, stats: *MutexContentionStats) ProfiledLock {
            if (!asyncIndexProfileEnabled()) {
                lockAtomicWithBackoff(mutex);
                return .{
                    .mutex = mutex,
                    .stats = stats,
                    .hold_start_ns = 0,
                    .profiled = false,
                };
            }
            _ = stats.lock_calls.fetchAdd(1, .monotonic);
            if (mutex.tryLock()) {
                return .{
                    .mutex = mutex,
                    .stats = stats,
                    .hold_start_ns = monotonicTimeNs(),
                    .profiled = true,
                };
            }

            _ = stats.contended_calls.fetchAdd(1, .monotonic);
            const current_waiters = stats.current_waiters.fetchAdd(1, .monotonic) + 1;
            atomicMaxU64(&stats.max_waiters, current_waiters);
            defer _ = stats.current_waiters.fetchSub(1, .monotonic);

            const wait_start_ns = monotonicTimeNs();
            var attempts: usize = 0;
            var spin_loops: u64 = 0;
            var yield_loops: u64 = 0;
            var sleep_loops: u64 = 0;
            while (!mutex.tryLock()) : (attempts += 1) {
                if (builtin.os.tag == .freestanding or builtin.single_threaded) {
                    std.atomic.spinLoopHint();
                    spin_loops += 1;
                    continue;
                }
                if (attempts < 64) {
                    std.atomic.spinLoopHint();
                    spin_loops += 1;
                    continue;
                }
                if (attempts < 128) {
                    @import("antfly_platform").time.yieldNow();
                    yield_loops += 1;
                    continue;
                }
                const backoff_step = @min(attempts - 128, 5);
                const sleep_ns = @min(@as(u64, 50_000) << @intCast(backoff_step), @as(u64, 1_000_000));
                sleepNs(sleep_ns);
                sleep_loops += 1;
            }

            const wait_ns = elapsedSince(wait_start_ns);
            _ = stats.spin_loops.fetchAdd(spin_loops, .monotonic);
            _ = stats.yield_loops.fetchAdd(yield_loops, .monotonic);
            _ = stats.sleep_loops.fetchAdd(sleep_loops, .monotonic);
            _ = stats.wait_ns.fetchAdd(wait_ns, .monotonic);
            atomicMaxU64(&stats.max_wait_ns, wait_ns);
            return .{
                .mutex = mutex,
                .stats = stats,
                .hold_start_ns = monotonicTimeNs(),
                .profiled = true,
            };
        }

        /// Like `lockAtomicWithBackoff`, but yields through the given Io
        /// instead of a raw OS `nanosleep` once spinning/yielding alone
        /// stops being productive. VOPR's cooperative scheduler runs its
        /// deterministic scenario on a single logical thread; a raw
        /// `nanosleep` there blocks the exact thread a contending lock
        /// holder needs to run again (to finish its own work and release
        /// the lock), starving it forever instead of just slowing it down.
        /// Production backends see no behavior change: `io.sleep` resolves
        /// to the real OS clock there too. Used only for
        /// `applied_sequence_mutex`; see `DETERMINISM_AUDIT.md` for why the
        /// other `lockAtomicWithBackoff(Profiled)` callers were left alone.
        pub fn lockAtomicWithBackoffIo(mutex: *std.atomic.Mutex, io: std.Io) void {
            var attempts: usize = 0;
            while (!mutex.tryLock()) : (attempts += 1) {
                if (builtin.os.tag == .freestanding or builtin.single_threaded) {
                    std.atomic.spinLoopHint();
                    continue;
                }
                if (attempts < 64) {
                    std.atomic.spinLoopHint();
                    continue;
                }
                if (attempts < 128) {
                    @import("antfly_platform").time.yieldNow();
                    continue;
                }
                const backoff_step = @min(attempts - 128, 5);
                const sleep_ns = @min(@as(u64, 50_000) << @intCast(backoff_step), @as(u64, 1_000_000));
                io.sleep(std.Io.Duration.fromNanoseconds(@intCast(sleep_ns)), .awake) catch {};
            }
        }

        /// Io-aware counterpart to `lockAtomicWithBackoffProfiled`; see
        /// `lockAtomicWithBackoffIo`'s doc comment for why this variant
        /// exists and is intentionally not a drop-in replacement for the
        /// general helper above.
        pub fn lockAtomicWithBackoffProfiledIo(mutex: *std.atomic.Mutex, stats: *MutexContentionStats, io: std.Io) ProfiledLock {
            if (!asyncIndexProfileEnabled()) {
                lockAtomicWithBackoffIo(mutex, io);
                return .{
                    .mutex = mutex,
                    .stats = stats,
                    .hold_start_ns = 0,
                    .profiled = false,
                };
            }
            _ = stats.lock_calls.fetchAdd(1, .monotonic);
            if (mutex.tryLock()) {
                return .{
                    .mutex = mutex,
                    .stats = stats,
                    .hold_start_ns = monotonicTimeNs(),
                    .profiled = true,
                };
            }

            _ = stats.contended_calls.fetchAdd(1, .monotonic);
            const current_waiters = stats.current_waiters.fetchAdd(1, .monotonic) + 1;
            atomicMaxU64(&stats.max_waiters, current_waiters);
            defer _ = stats.current_waiters.fetchSub(1, .monotonic);

            const wait_start_ns = monotonicTimeNs();
            var attempts: usize = 0;
            var spin_loops: u64 = 0;
            var yield_loops: u64 = 0;
            var sleep_loops: u64 = 0;
            while (!mutex.tryLock()) : (attempts += 1) {
                if (builtin.os.tag == .freestanding or builtin.single_threaded) {
                    std.atomic.spinLoopHint();
                    spin_loops += 1;
                    continue;
                }
                if (attempts < 64) {
                    std.atomic.spinLoopHint();
                    spin_loops += 1;
                    continue;
                }
                if (attempts < 128) {
                    @import("antfly_platform").time.yieldNow();
                    yield_loops += 1;
                    continue;
                }
                const backoff_step = @min(attempts - 128, 5);
                const sleep_ns = @min(@as(u64, 50_000) << @intCast(backoff_step), @as(u64, 1_000_000));
                io.sleep(std.Io.Duration.fromNanoseconds(@intCast(sleep_ns)), .awake) catch {};
                sleep_loops += 1;
            }

            const wait_ns = elapsedSince(wait_start_ns);
            _ = stats.spin_loops.fetchAdd(spin_loops, .monotonic);
            _ = stats.yield_loops.fetchAdd(yield_loops, .monotonic);
            _ = stats.sleep_loops.fetchAdd(sleep_loops, .monotonic);
            _ = stats.wait_ns.fetchAdd(wait_ns, .monotonic);
            atomicMaxU64(&stats.max_wait_ns, wait_ns);
            return .{
                .mutex = mutex,
                .stats = stats,
                .hold_start_ns = monotonicTimeNs(),
                .profiled = true,
            };
        }

        pub fn mirrorReplicationEncodedBatchMutationCommitContext(ctx: *const BatchExecutionContext, payload: []const u8) !void {
            const projected = replicationCommitContext(ctx);
            return try replication_commit.mirrorReplicationEncodedBatchMutationCommitContext(&projected, payload);
        }

        pub fn mirrorReplicationReplayPayloadCommitContext(ctx: *const BatchExecutionContext, payload: []const u8) !void {
            const projected = replicationCommitContext(ctx);
            return try replication_commit.mirrorReplicationReplayPayloadCommitContext(&projected, payload);
        }

        pub const monotonicTimeNs = execution_resources.monotonicTimeNs;

        pub fn notifyExecutorForSyncLevel(
            executor: *derived_executor_mod.Executor,
            sync_level: types.SyncLevel,
            sequence: u64,
            sync_targets: ManagedSyncTargets,
        ) void {
            switch (sync_level) {
                .full_text => executor.notifyIndexes(sequence, sync_targets.full_text_indexes),
                .propose, .write, .enrichments, .full_index => executor.notifySequence(sequence),
            }
        }

        pub fn notifyExecutorForSyncLevelWithDenseBulkDeferral(
            async_context: ?*AsyncContext,
            executor: *derived_executor_mod.Executor,
            sync_level: types.SyncLevel,
            sequence: u64,
            sync_targets: ManagedSyncTargets,
        ) void {
            if (async_context) |ctx| {
                if (deferExternalBulkExecutorNotification(ctx, sync_level, sequence)) {
                    executor.notifyExceptKind(sequence, .dense_vector);
                    return;
                }
            }
            notifyExecutorForSyncLevel(executor, sync_level, sequence, sync_targets);
        }

        pub fn nsToMs(ns: u64) u64 {
            return ns / std.time.ns_per_ms;
        }

        pub fn openModeRequiresReadOnlyBackends(open_mode: OpenOptions.OpenMode) bool {
            return open_mode == .query_readonly or open_mode == .status_only;
        }

        pub fn orderedCoverageActive(store: *docstore_mod.DocStore) !bool {
            var probe = try store.beginProbeTxnWithBlockCacheAdmission(.transient);
            defer probe.abort();
            return try @import("artifact_publication.zig").authority(&probe) != null;
        }

        pub fn preflightReplicationMirrorSyncCommitContext(ctx: *const BatchExecutionContext, mirror: ?ReplicationAsyncEffectMirror) !void {
            try replication_commit.preflight(mirror, ctx.log_mutex);
        }

        pub fn prepareDirectChangeRecord(
            ctx: *const BatchExecutionContext,
            batch: derived_types.DerivedBatch,
            sequence: u64,
            req: types.BatchRequest,
            owning_table: ?[]const u8,
        ) !change_journal_mod.Record {
            var record = try change_journal_mod.recordFromDerivedBatch(ctx.alloc, batch, sequence);
            errdefer change_journal_mod.deinitRecord(ctx.alloc, &record);
            var hints = try directGraphNeighborContextHintsAlloc(ctx.alloc, req, batch.graph_writes, record.changed_artifact_keys, ctx.index_manager, owning_table);
            defer hints.deinit(ctx.alloc);
            try appendNeighborContextHintsToRecord(ctx, &record, hints.keys);
            return record;
        }

        pub fn profileDelta(after: u64, before: u64) u64 {
            return after -| before;
        }

        pub fn readEnvUsize(name: [:0]const u8, default_value: usize) usize {
            if (comptime builtin.os.tag == .freestanding) return default_value;
            const raw = getenv(name) orelse return default_value;
            if (raw.len == 0) return default_value;
            return std.fmt.parseUnsigned(usize, raw, 10) catch default_value;
        }

        pub fn recordProfileNs(profile: ?*BatchProfile, field: *u64, start_ns: u64) void {
            if (profile == null) return;
            field.* += monotonicTimeNs() - start_ns;
        }

        pub fn recoverDurableReplicationOutboxContext(
            ctx: *const BatchExecutionContext,
            mirror: ReplicationAsyncEffectMirror,
            outbox: DurableReplicationOutbox,
            kind: DurableReplicationOutboxKind,
        ) !void {
            try replication_commit.recoverDurableOutbox(.{
                .transition_mutex = replicationTransitionMutexFromContext(ctx),
                .log_mutex = ctx.log_mutex,
                .namespace = ctx.identity_namespace,
                .write_gate = ctx.replication_write_gate,
            }, mirror, outbox, kind);
        }

        pub fn releaseReplicationMutationShared(lease: *?MutationBarrier.SharedLease) void {
            if (lease.*) |*held| held.release();
            lease.* = null;
        }

        pub fn replayRecordHasTargetHint(
            record: change_journal_mod.Record,
            hint: change_journal_mod.TargetHint,
        ) bool {
            for (record.target_hints) |candidate| {
                if (candidate == hint) return true;
            }
            return false;
        }

        pub fn replicationCommitContext(ctx: *const BatchExecutionContext) replication_commit.CommitContext {
            return .{
                .alloc = ctx.alloc,
                .identity_namespace = ctx.identity_namespace,
                .transition_mutex = replicationTransitionMutexFromContext(ctx),
                .log_mutex = ctx.log_mutex,
                .replication_write_gate = ctx.replication_write_gate,
                .replication_async_effect_mirror = ctx.replication_async_effect_mirror,
                .replication_async_batch_mirror = ctx.replication_async_batch_mirror,
                .replication_async_metadata_mirror = ctx.replication_async_metadata_mirror,
                .append_pending = if (ctx.async_context) |async_ctx| &async_ctx.primary_replication_append_pending else null,
            };
        }

        pub fn replicationTransitionMutexFromContext(ctx: *const BatchExecutionContext) ?*std.atomic.Mutex {
            var transition_mutex: ?*std.atomic.Mutex = null;
            const mirrors = .{
                ctx.replication_async_effect_mirror,
                ctx.replication_async_batch_mirror,
                ctx.replication_async_metadata_mirror,
            };
            inline for (mirrors) |maybe_mirror| {
                if (maybe_mirror) |mirror| {
                    if (mirror.transition_mutex) |candidate| {
                        if (transition_mutex) |configured| {
                            std.debug.assert(configured == candidate);
                        } else {
                            transition_mutex = candidate;
                        }
                    }
                }
            }
            return transition_mutex;
        }

        pub fn reserveSplitShadowApplyTicket(self: anytype) ?u64 {
            const shadow = activeSplitShadow(self) orelse return null;
            const state = S.ownerField(self, "core").*.splitState() orelse return null;
            if (state.phase != .splitting) return null;
            const ticket = shadow.next_ticket;
            shadow.next_ticket = std.math.add(u64, ticket, 1) catch @panic("split shadow ticket overflow");
            return ticket;
        }

        /// `deferred_progress` is forwarded to `saveAppliedSequencesBatchLockedContext`'s
        /// progress commit: `true` for a background/catch-up flush pass (for
        /// example replay catch-up), `false` for a synchronous-ack caller.
        /// See `apply_state.contributeProgressDeferred`'s doc comment for
        /// exactly what `true` buys today.
        pub fn saveAppliedSequencesBatchContext(
            ctx: *const BatchExecutionContext,
            updates: []const apply_state.AppliedSequenceUpdate,
            deferred_progress: bool,
        ) !void {
            if (updates.len == 0) return;
            const enriched_updates = try appliedSequenceUpdatesWithConfigHashes(ctx.alloc, ctx.index_manager, updates);
            defer ctx.alloc.free(enriched_updates);
            if (ctx.async_context) |async_ctx| {
                var seq_lock = lockAtomicWithBackoffProfiled(
                    &async_ctx.applied_sequence_mutex,
                    &async_ctx.stats.applied_sequence_mutex,
                );
                defer seq_lock.unlock();
                return try saveAppliedSequencesBatchLockedContext(ctx, enriched_updates, async_ctx, deferred_progress);
            }
            return try saveAppliedSequencesBatchLockedContext(ctx, enriched_updates, null, deferred_progress);
        }

        pub fn shouldAppendSplitDelta(self: anytype) bool {
            const state = S.ownerField(self, "core").*.splitState() orelse return false;
            return state.phase == .splitting;
        }

        pub fn shouldDeferBacklogPressureForExternalDenseBulk(ctx: *const BatchExecutionContext, sync_level: types.SyncLevel) bool {
            switch (sync_level) {
                .propose, .write, .enrichments => {},
                .full_text, .full_index => return false,
            }
            const async_context = ctx.async_context orelse return false;
            return async_context.dense_admission.external_sessions.load(.acquire) != 0;
        }

        pub fn sleepNs(duration_ns: u64) void {
            if (comptime builtin.os.tag == .freestanding) {
                return;
            }

            var req = std.posix.timespec{
                .sec = @intCast(duration_ns / std.time.ns_per_s),
                .nsec = @intCast(duration_ns % std.time.ns_per_s),
            };
            while (true) switch (std.posix.errno(std.posix.system.nanosleep(&req, &req))) {
                .SUCCESS => return,
                .INTR => continue,
                else => return,
            };
        }

        pub fn splitShadowRequiresMaterializedDerivedBatch(self: anytype) bool {
            if (activeSplitShadow(self) == null) return false;
            const state = S.ownerField(self, "core").*.splitState() orelse return false;
            return state.phase == .splitting;
        }

        pub fn syncLevelParticipatesInDerivedBacklogPressure(sync_level: types.SyncLevel) bool {
            return switch (sync_level) {
                .propose => false,
                .write, .enrichments, .full_text, .full_index => true,
            };
        }

        pub fn syncLevelRequiresDerivedVisibility(sync_level: types.SyncLevel) bool {
            return switch (sync_level) {
                .propose, .write, .enrichments => false,
                .full_text, .full_index => true,
            };
        }

        /// Registered with the DB's stable async context during open.
        /// Re-read every journal consumer outside the managed index cursor
        /// set at physical retirement, even for a stale scheduling hint.
        pub fn extraConsumerMinAppliedSequenceCallback(ctx_ptr: *anyopaque, alloc: Allocator) anyerror!u64 {
            const async_ctx: *AsyncContext = @ptrCast(@alignCast(ctx_ptr));
            var min_applied: u64 = std.math.maxInt(u64);
            if (async_ctx.index_manager.hasGeneratedEnrichmentTargets()) {
                const enrichment_applied = try enrichment_state.loadAppliedSequence(
                    alloc,
                    async_ctx.store,
                    enrichment_runtime_mod.scope_name,
                );
                min_applied = @min(min_applied, enrichment_applied);
            }
            if (async_ctx.resolution_runtime) |runtime| {
                const stats = runtime.stats();
                if (resolverReplayRetentionRequired(async_ctx.index_manager, stats)) {
                    min_applied = @min(min_applied, stats.applied_sequence);
                }
            }
            if (async_ctx.promotion_runtime) |runtime| {
                const stats = runtime.stats();
                if (resolverReplayRetentionRequired(async_ctx.index_manager, stats)) {
                    min_applied = @min(min_applied, stats.applied_sequence);
                }
            }
            // A queued retirement can outlive its original safety check.
            // The successor may have advanced progress before certification.
            // On a pending repair re-read the durable rollback horizon now.
            if (async_ctx.index_repair_replay_pinned.load(.acquire)) {
                min_applied = try clampReplayTruncationForRepairPins(alloc, async_ctx.index_repair_checkpoint, min_applied);
            }
            // `ExtraConsumerProgressFn` returns the same exclusive-bound
            // unit as `apply_state.minAppliedSequenceAcrossAllConsumers`
            // (see its doc comment): a consumer whose applied_sequence is
            // N has durably consumed 1..N inclusive, so the safe ceiling
            // is N + 1.
            if (min_applied == std.math.maxInt(u64)) return min_applied;
            return min_applied + 1;
        }

        pub fn truncateReplayJournalIfSafeContext(ctx: *const BatchExecutionContext) !void {
            if (ctx.repair_replay_mutex) |mutex| mutex.lockUncancelable(ctx.index_manager.checkpointIo());
            defer if (ctx.repair_replay_mutex) |mutex| mutex.unlock(ctx.index_manager.checkpointIo());
            if (!ctx.index_manager.hasManagedIndexes()) return;

            const managed_indexes = try ctx.index_manager.managedIndexes(ctx.alloc);
            defer {
                for (managed_indexes) |index_ref| ctx.alloc.free(@constCast(index_ref.name));
                ctx.alloc.free(managed_indexes);
            }
            if (managed_indexes.len == 0) return;

            var min_applied: u64 = std.math.maxInt(u64);
            for (managed_indexes) |index_ref| {
                const applied = try loadManagedAppliedSequenceContext(
                    ctx.alloc,
                    ctx.index_manager,
                    ctx.store,
                    index_ref,
                );
                min_applied = @min(min_applied, applied);
            }
            if (ctx.index_manager.hasGeneratedEnrichmentTargets()) {
                const enrichment_applied = try enrichment_state.loadAppliedSequence(
                    ctx.alloc,
                    ctx.store,
                    enrichment_runtime_mod.scope_name,
                );
                min_applied = @min(min_applied, enrichment_applied);
            }
            if (ctx.resolution_runtime) |runtime| {
                const stats = runtime.stats();
                if (resolverReplayRetentionRequired(ctx.index_manager, stats)) {
                    min_applied = @min(min_applied, stats.applied_sequence);
                }
            }
            if (ctx.promotion_runtime) |runtime| {
                const stats = runtime.stats();
                if (resolverReplayRetentionRequired(ctx.index_manager, stats)) {
                    min_applied = @min(min_applied, stats.applied_sequence);
                }
            }
            min_applied = try ctx.index_manager.clampReplayForGraphReplacementBuilds(ctx.store, min_applied);
            min_applied = try clampReplayTruncationForRepairPins(ctx.alloc, ctx.index_repair_checkpoint, min_applied);

            // WS5 (a): diagnostic push only -- `DocStore.serviceRetirement`/
            // `Store.serviceRetirement`'s actual safety clamp is
            // `apply_state.minAppliedSequenceAcrossAllConsumers`, a fresh
            // scan of every progress-v2 record read at drain time, not
            // this pushed value. Kept so `known_safe_retirement_watermark`
            // reflects the latest consumer walk for diagnostics/tests.
            ctx.store.noteSafeRetirementWatermark(min_applied);

            // WS5: this same consumer walk is a minimal, catalog-derived
            // consumer registry for the hinted replay lanes. A durable,
            // explicitly-registered registry is WS7's job; until it lands,
            // refresh the gate every time retirement safety is evaluated so
            // a dropped index (or a never-configured resolver/promoter)
            // stops paying for lanes nothing consumes, and a newly-added one
            // starts getting them again on its very next safety pass.
            var hint_presence = replay_reference.Presence{
                .full_text = false,
                .dense_vector = false,
                .sparse_vector = false,
                .graph = false,
                .algebraic = false,
                .enrichment = ctx.index_manager.hasGeneratedEnrichmentTargets(),
                .resolution = ctx.resolution_runtime != null,
                .promotion = ctx.promotion_runtime != null,
            };
            for (managed_indexes) |index_ref| {
                switch (index_ref.kind) {
                    .full_text => hint_presence.full_text = true,
                    .dense_vector => hint_presence.dense_vector = true,
                    .sparse_vector => hint_presence.sparse_vector = true,
                    .graph => hint_presence.graph = true,
                    .algebraic => hint_presence.algebraic = true,
                }
            }
            ctx.store.setActiveConsumerHintMask(hint_presence.toMask());

            if (min_applied == 0 or min_applied == std.math.maxInt(u64)) return;
            try truncateReplayLogs(ctx, min_applied);
        }

        /// WS5: foreground/ack callers never physically retire the replay
        /// journal -- that would reintroduce the extra commit this
        /// workstream removes from the acknowledgement path. This only
        /// raises the watermark; the owner-only maintenance turn (Lite
        /// path-lease holder or Raft leader) drains it one bounded,
        /// single-transaction chunk per turn via `DocStore.serviceRetirement`.
        pub fn truncateReplayLogs(ctx: *const BatchExecutionContext, up_to_sequence: u64) !void {
            ctx.store.requestRetirement(up_to_sequence);
            ctx.executor.releaseBacklogThrough(up_to_sequence);
        }

        pub fn unlockProfiledApply(
            self: anytype,
            profile: ?*BatchProfile,
            held: *bool,
            acquired_ns: u64,
        ) void {
            std.debug.assert(held.*);
            if (profile) |active_profile| active_profile.apply_lock_held_ns += monotonicTimeNs() - acquired_ns;
            S.ownerField(self, "core").*.unlockApply();
            held.* = false;
        }

        pub fn waitForCachedBool(cache: *std.atomic.Value(u8)) bool {
            while (true) {
                switch (cache.load(.acquire)) {
                    1 => return false,
                    2 => return true,
                    else => std.atomic.spinLoopHint(),
                }
            }
        }
    };
}

/// An inline vector publication's batch may overwrite its own document and
/// change its own embedding artifact (an authored vector replacing the
/// previous one: the publication removes the old copy itself), but touch
/// nothing else the general path would have to apply.
fn inlineVectorWriteOnlyTouchesItself(batch: anytype, doc_key: []const u8, artifact_key: ?[]const u8) bool {
    for (batch.overwritten_doc_keys) |key| if (!std.mem.eql(u8, key, doc_key)) return false;
    for (batch.changed_artifact_keys) |key| {
        const own = artifact_key orelse return false;
        if (!std.mem.eql(u8, key, own)) return false;
    }
    return true;
}
