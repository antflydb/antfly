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

//! Request preparation, pinned planning, row scratch and generated memo work.
//! Receivers borrow local resources; lifetime and scheduling remain with DB.

const ant_json = @import("antfly-json");
const appendOwnedKey = @import("owned_keys.zig").appendOwnedKey;
const build_options = @import("build_options");
const builtin = @import("builtin");
const chunker_mod = if (builtin.os.tag == .freestanding or builtin.is_test or build_options.bench_minimal_deps)
    @import("enrichment/chunker_stub.zig")
else
    @import("enrichment/chunker.zig");
const db_query_graph = @import("query/graph_exec.zig");
const derived_types = @import("derived/derived_types.zig");
const embedder_mod = @import("enrichment/embedder.zig");
const enrichment_artifact_codec = @import("enrichment/artifact_codec.zig");
const enrichment_runtime_mod = @import("enrichment/enrichment_runtime.zig");
const enrichment_types = @import("enrichment/enrichment_types.zig");
const execution_resources = @import("execution_resources.zig");
const index_manager_mod = @import("catalog/index_manager.zig");
const internal_keys = @import("../internal_keys.zig");
const json_helpers = @import("../../api/json_helpers.zig");
const mapper = @import("document_mapper.zig");
const merge_state_mod = @import("merge_state.zig");
const public_table_schema = @import("../../schema/mod.zig");
const relational_row_codec = @import("algebraic/relational_row_codec.zig");
const relational_store = @import("relational/rows/store.zig");
const schema_mod = @import("../schema.zig");
const schema_registry_mod = @import("schema_registry.zig");
const std = @import("std");
const transactions_mod = @import("../transactions.zig");
const transform_mod = @import("transform.zig");
const artifact_seeds = @import("artifact_seeds.zig");
const seed_records = @import("artifact_seed_chunks.zig");
const types = @import("types.zig");

pub threadlocal var test_fail_staged_chunk_schedule: if (builtin.is_test) bool else void = if (builtin.is_test) false else {};

pub fn ImplementationFor(comptime S: type, comptime D: type) type {
    return struct {
        const Implementation = S;
        const Allocator = execution_resources.Allocator;
        const ChunkCacheEntry = execution_resources.ChunkCacheEntry;
        const ChunkEmbeddingSource = execution_resources.ChunkEmbeddingSource;
        const EmbeddingArtifactOrigin = execution_resources.EmbeddingArtifactOrigin;
        const SeedCatalog = @import("catalog/enrichment_catalog.zig").SeedCatalog;
        const GeneratedBatchWritePlan = execution_resources.GeneratedBatchWritePlan;
        const GeneratedDenseMemoJob = execution_resources.GeneratedDenseMemoJob;
        const GeneratedEmbeddingMemo = execution_resources.GeneratedEmbeddingMemo;
        const GeneratedPrecomputeMode = execution_resources.GeneratedPrecomputeMode;
        const GeneratedSparseMemoJob = execution_resources.GeneratedSparseMemoJob;
        const OverwriteProbeEntry = execution_resources.OverwriteProbeEntry;
        const PendingArtifactWriteIndex = execution_resources.PendingArtifactWriteIndex;
        const PendingChunkDeleteIndex = execution_resources.PendingChunkDeleteIndex;
        const PrecomputeAssetProducerBatchItem = execution_resources.PrecomputeAssetProducerBatchItem;
        const PrecomputedCoverageCandidate = execution_resources.PrecomputedCoverageCandidate;
        const PrecomputedCoverageOutcome = execution_resources.PrecomputedCoverageOutcome;
        const PrecomputedGeneratedBatch = execution_resources.PrecomputedGeneratedBatch;
        const PreparedRowAllocator = execution_resources.PreparedRowAllocator;
        const clearChunkEmbeddingSourceList = execution_resources.clearChunkEmbeddingSourceList;
        const collectChunkEmbeddingSourcesFromStore = D.collectChunkEmbeddingSourcesFromStore;
        const collectChunkEmbeddingSourcesFromWrites = D.collectChunkEmbeddingSourcesFromWrites;
        const generated_embed_default_batch_bytes = D.generated_embed_default_batch_bytes;
        const generated_embed_default_batch_items = D.generated_embed_default_batch_items;
        const Execution = S.Execution;
        const InlineChunkEmbeddingCleanup = S.InlineChunkEmbeddingCleanup;
        const appendDerivedSparseEmbeddingForConsumers = S.appendDerivedSparseEmbeddingForConsumers;
        const appendEmbeddingArtifactWrite = S.appendEmbeddingArtifactWrite;
        const appendGeneratedEnrichmentRef = S.appendGeneratedEnrichmentRef;
        const appendGraphTransformDelete = S.appendGraphTransformDelete;
        const appendGraphTransformWrite = S.appendGraphTransformWrite;
        const appendPrecomputedArtifactCoverageOutcomes = S.appendPrecomputedArtifactCoverageOutcomes;
        const appendPrecomputedCoverageCandidate = S.appendPrecomputedCoverageCandidate;
        const appendPrecomputedEmbeddingCoverageOutcomes = S.appendPrecomputedEmbeddingCoverageOutcomes;
        const appendSparseEmbeddingArtifactWrite = S.appendSparseEmbeddingArtifactWrite;
        const appendStalePrecomputedChunkEmbeddingDeletes = S.appendStalePrecomputedChunkEmbeddingDeletes;
        const chunkEmbeddingSourcesForRequest = S.chunkEmbeddingSourcesForRequest;
        const clearPrecomputeAssetProducerBatchItems = S.clearPrecomputeAssetProducerBatchItems;
        const computeAssetRequestDerived = S.computeAssetRequestDerived;
        const computeChunkRequestDerived = S.computeChunkRequestDerived;
        const computeDenseRequestDerived = S.computeDenseRequestDerived;
        const computeSeededAssetRequestDerived = S.computeSeededAssetRequestDerived;
        const computeSeededDenseRequestDerived = S.computeSeededDenseRequestDerived;
        const computeSeededDenseChunkRequestDerived = S.computeSeededDenseChunkRequestDerived;
        const installSeededChunks = S.installSeededChunks;
        const recordStagedSeededChunkVectors = S.recordStagedSeededChunkVectors;
        const installGeneratedChunks = S.installGeneratedChunks;
        const computeSeededSparseRequestDerived = S.computeSeededSparseRequestDerived;
        const computeSeededSparseChunkRequestDerived = S.computeSeededSparseChunkRequestDerived;
        const computeSparseRequestDerived = S.computeSparseRequestDerived;
        const containsName = S.containsName;
        const deinitOwnedGraphEdgeDelete = S.deinitOwnedGraphEdgeDelete;
        const deinitOwnedGraphEdgeWrite = S.deinitOwnedGraphEdgeWrite;
        const embeddingArtifactKeyForBaseAlloc = S.embeddingArtifactKeyForBaseAlloc;
        const encodeStoreLookupKeyWithPinnedSchemaAlloc = S.encodeStoreLookupKeyWithPinnedSchemaAlloc;
        const flushPrecomputeAssetProducerBatch = S.flushPrecomputeAssetProducerBatch;
        const generatedConsumerSetsEqual = S.generatedConsumerSetsEqual;
        const getenv = S.getenv;
        const indexPendingArtifactWrites = S.indexPendingArtifactWrites;
        const isMetadataKey = S.isMetadataKey;
        const precomputedEmbeddingCoverageOutcome = S.precomputedEmbeddingCoverageOutcome;
        const renderSourceTemplateText = S.renderSourceTemplateText;
        const requestArtifactName = S.requestArtifactName;
        const requestEmbeddingName = S.requestEmbeddingName;
        const requestUsesChunkSource = S.requestUsesChunkSource;
        const requestUsesPinnedMaterializedChunkArtifact = S.requestUsesPinnedMaterializedChunkArtifact;
        const sliceContainsDocKeyPrefix = S.sliceContainsDocKeyPrefix;
        const sliceContainsKey = S.sliceContainsKey;
        const sliceContainsKeyPrefix = S.sliceContainsKeyPrefix;
        const sliceContainsWriteKey = S.sliceContainsWriteKey;
        const sliceContainsWriteKeyPrefix = S.sliceContainsWriteKeyPrefix;
        const splitShadowRequiresMaterializedDerivedBatch = S.splitShadowRequiresMaterializedDerivedBatch;
        const storedOrPendingEmbeddingSourceHash = S.storedOrPendingEmbeddingSourceHash;
        const validateDocumentExtractionInlineSourcesSnapshotParsed = S.validateDocumentExtractionInlineSourcesSnapshotParsed;
        pub fn CoalescedKeyValueRequest(comptime T: type) type {
            if (T != types.BatchWrite) @compileError("mutation writes must use the canonical write type");
            return @import("mutation_plan.zig").PreparedMutation;
        }

        pub const GeneratedWriteReadSnapshot = struct {
            pub const revisions = @import("../document_mutation_revision.zig");
            pub const Entry = struct { key: revisions.Key, revision: u64 };
            entries: []Entry = &.{},
            pub fn deinit(self: *@This(), alloc: Allocator) void {
                alloc.free(self.entries);
                self.* = .{};
            }
        };

        pub const PreparedMergeArtifacts = struct {
            effects: []const @import("merge_page_contract.zig").IntegrityEffect,
            receiver_binding: ?@import("artifact_inventory.zig").Binding = null,
            arena: ?std.heap.ArenaAllocator = null,

            pub fn deinit(self: *@This()) void {
                if (self.arena) |*arena| arena.deinit();
            }
        };

        pub const TransformReadSnapshot = @import("mutation_plan.zig").ReadSnapshot;

        pub fn captureGeneratedWriteReadSnapshot(self: anytype, alloc: Allocator, writes: []const types.BatchWrite) !GeneratedWriteReadSnapshot {
            const revisions = GeneratedWriteReadSnapshot.revisions;
            const entries = try alloc.alloc(GeneratedWriteReadSnapshot.Entry, writes.len);
            errdefer alloc.free(entries);
            var txn = try S.ownerField(self, "core").*.store.beginReadTxn();
            defer txn.abort();
            for (writes, entries) |write, *entry| {
                const key = revisions.keyForPhysical(write.key) orelse try revisions.keyForDocumentAlloc(alloc, write.key);
                entry.* = .{ .key = key, .revision = try revisions.load(&txn, key) };
            }
            return .{ .entries = entries };
        }

        pub fn captureTransformReadSnapshot(
            self: anytype,
            alloc: Allocator,
            comptime T: type,
            writes: []const T,
            deletes: []const []const u8,
            transforms: []const types.DocumentTransform,
        ) !TransformReadSnapshot {
            if (transforms.len == 0) return .{};

            // Only transforms whose first base comes from storage need a read-set
            // predicate. Writes/deletes and an earlier transform establish an
            // entirely request-local base.
            var plan: @import("transform_read_plan.zig").Plan = .{};
            defer plan.deinit(alloc);
            for (writes) |write| try plan.establish(alloc, write.key);
            for (deletes) |key| try plan.establish(alloc, key);
            for (transforms) |transform| try plan.transform(alloc, transform.key);

            // Only request-key collection depends on the write/receiver type.
            // Share MVCC reads and row reconstruction across DB, recovery and
            // prepared receivers, just as the commit path shares its owner.
            if (@TypeOf(self) == *S.PreparedBatchOwner)
                return captureTransformReadSnapshotForKeys(self, alloc, plan.durable_bases.items);
            var owner = S.PreparedBatchOwner.from(self);
            return captureTransformReadSnapshotForKeys(&owner, alloc, plan.durable_bases.items);
        }

        noinline fn captureTransformReadSnapshotForKeys(
            self: *S.PreparedBatchOwner,
            alloc: Allocator,
            keys: []const []const u8,
        ) !TransformReadSnapshot {
            var result = TransformReadSnapshot{};
            errdefer result.deinit(alloc);

            // Read values and version timestamps from the same MVCC snapshot. This
            // replaces two point transactions per transform and allows transform
            // parsing/expansion to proceed without holding the DB-wide apply lock.
            var read_txn = try S.ownerField(self, "core").*.store.beginReadTxn();
            defer read_txn.abort();
            var schema_view = S.ownerField(self, "core").*.acquireSchemaView();
            defer if (schema_view) |*view| view.release();
            if (schema_view) |view| {
                var columns: std.ArrayList([]const u8) = .empty;
                errdefer {
                    for (columns.items) |name| alloc.free(name);
                    columns.deinit(alloc);
                }
                for (view.tableSchema().relational_columns) |column| if (column.column_type == .json) {
                    const name = try alloc.dupe(u8, column.name);
                    errdefer alloc.free(name);
                    try columns.append(alloc, name);
                };
                result.json_columns = try columns.toOwnedSlice(alloc);
            }
            const entries = try alloc.alloc(TransformReadSnapshot.Entry, keys.len);
            var initialized: usize = 0;
            errdefer {
                for (entries[0..initialized]) |entry| {
                    if (entry.value) |value| alloc.free(value);
                    for (entry.json_null_fields) |name| alloc.free(name);
                    if (entry.json_null_fields.len != 0) alloc.free(entry.json_null_fields);
                }
                alloc.free(entries);
            }
            try result.positions.ensureTotalCapacity(alloc, std.math.cast(u32, keys.len) orelse
                return error.InvalidBatchRequest);
            for (keys, 0..) |key, index| {
                const store_key = try encodeStoreLookupKeyWithPinnedSchemaAlloc(self, alloc, key, schema_view);
                defer alloc.free(store_key);
                const raw = read_txn.get(store_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                var json_null_fields: []const []const u8 = &.{};
                errdefer {
                    for (json_null_fields) |name| alloc.free(name);
                    if (json_null_fields.len != 0) alloc.free(json_null_fields);
                }
                const value = if (raw) |stored| blk: {
                    if (!internal_keys.isRelationalRowKey(store_key))
                        break :blk try alloc.dupe(u8, stored);
                    const version = try relational_store.rowSchemaVersion(stored);
                    if (schema_view) |view| if (view.version() == version) {
                        const row = if (S.ownerField(self, "core").*.store.valuesAreAuthenticated())
                            try relational_row_codec.ordinalRowViewTrusted(
                                stored,
                                view.tableSchema().*,
                                view.physicalLayout(),
                            )
                        else
                            try relational_row_codec.ordinalRowView(
                                stored,
                                view.tableSchema().*,
                                view.physicalLayout(),
                            );
                        json_null_fields = try row.jsonNullFieldsAlloc(alloc);
                        break :blk try row.reconstructValueAlloc(alloc);
                    };
                    var historical = (try S.ownerField(self, "core").*.acquireSchemaVersionView(version)) orelse
                        return error.UnknownSchemaVersion;
                    defer historical.release();
                    const row = if (S.ownerField(self, "core").*.store.valuesAreAuthenticated())
                        try relational_row_codec.ordinalRowViewTrusted(
                            stored,
                            historical.tableSchema().*,
                            historical.physicalLayout(),
                        )
                    else
                        try relational_row_codec.ordinalRowView(
                            stored,
                            historical.tableSchema().*,
                            historical.physicalLayout(),
                        );
                    json_null_fields = try row.jsonNullFieldsAlloc(alloc);
                    break :blk try row.reconstructValueAlloc(alloc);
                } else null;
                errdefer if (value) |owned| alloc.free(owned);
                const expected_version = if (internal_keys.isInternalUserKey(key))
                    0
                else blk: {
                    const timestamp_key = try makeTimestampKey(alloc, key);
                    defer alloc.free(timestamp_key);
                    const timestamp = read_txn.get(timestamp_key) catch |err| switch (err) {
                        error.NotFound => null,
                        else => return err,
                    };
                    break :blk if (timestamp) |bytes|
                        if (bytes.len >= @sizeOf(u64)) std.mem.readInt(u64, bytes[0..8], .little) else 0
                    else
                        0;
                };
                entries[index] = .{
                    .key = key,
                    .value = value,
                    .expected_version = expected_version,
                    .json_null_fields = json_null_fields,
                };
                initialized += 1;
                result.positions.putAssumeCapacity(key, index);
            }
            result.entries = entries;
            return result;
        }

        pub fn coalesceKeyValueRequest(
            self: anytype,
            alloc: Allocator,
            comptime T: type,
            writes: []const T,
            deletes: []const []const u8,
            transforms: []const types.DocumentTransform,
            transform_snapshot: ?*const TransformReadSnapshot,
        ) !CoalescedKeyValueRequest(T) {
            const planner = @import("mutation_plan.zig");
            if (transform_snapshot) |snapshot| return planner.prepare(alloc, writes, deletes, transforms, snapshot);
            if (transforms.len == 0) return planner.prepare(alloc, writes, deletes, transforms, &.{});
            for (writes) |write| if (write.json_null_fields.len != 0) return error.UnsupportedTransformOperation;
            // Recovery has no foreground lookup capability. A request-local
            // base is sufficient; every durable base still requires a pin.
            if (S.isRecoveryExecution(self)) {
                var reads: @import("transform_read_plan.zig").Plan = .{};
                defer reads.deinit(alloc);
                for (writes) |write| try reads.establish(alloc, write.key);
                for (deletes) |key| try reads.establish(alloc, key);
                for (transforms) |transform| try reads.transform(alloc, transform.key);
                if (reads.durable_bases.items.len != 0) return error.PreparedReadSetChanged;
                return planner.prepare(alloc, writes, deletes, transforms, &.{});
            }
            var snapshot = try self.captureTransformReadSnapshot(alloc, T, writes, deletes, transforms);
            defer snapshot.deinit(alloc);
            return planner.prepare(alloc, writes, deletes, transforms, &snapshot);
        }

        pub fn generatedPrecomputeModeForSyncLevel(sync_level: types.SyncLevel) GeneratedPrecomputeMode {
            return generatedPrecomputeMode(.{ .sync_level = sync_level });
        }

        pub fn generatedPrecomputeMode(req: types.BatchRequest) GeneratedPrecomputeMode {
            if (req.commit_requires) |requirement| return switch (requirement) {
                .none => .none,
                .direct_enrichments => .direct,
            };
            // Compatibility window: omission retains embedded's legacy behavior.
            return switch (req.sync_level) {
                .enrichments, .full_index => .all,
                .propose, .write, .full_text => .none,
            };
        }

        pub fn prepareMergeArtifactEffects(self: anytype, alloc: Allocator, req: types.BatchRequest) !PreparedMergeArtifacts {
            const pages = @import("merge_page_contract.zig");
            const graph = @import("online_graph_artifacts.zig");
            const inventory = @import("artifact_inventory.zig");
            const page = req.merge_page orelse return .{ .effects = &.{} };
            const unchanged: PreparedMergeArtifacts = .{ .effects = page.artifact_effects };
            const has_graph = for (page.artifact_effects) |effect| {
                if (graph.isKey(effect.key)) break true;
            } else false;
            if (!has_graph) return unchanged;
            if (page.source.artifact_catalog == null or page.source.artifact_catalog.?.effect_protocol < 15) return error.InvalidMergePage;
            var txn = try S.ownerField(self, "core").*.store.beginReadTxnWithBlockCacheAdmission(.transient);
            defer txn.abort();
            const raw_state = txn.get(merge_state_mod.key) catch |err| switch (err) {
                error.NotFound => return unchanged,
                else => return err,
            };
            var state = try merge_state_mod.decodeAlloc(alloc, raw_state);
            defer state.deinit(alloc);
            if (!merge_state_mod.copyAllowed(state, req.merge_replication.?)) return unchanged;
            const raw_progress = txn.get(pages.key) catch |err| switch (err) {
                error.NotFound => return unchanged,
                else => return err,
            };
            var progress = try pages.decode(alloc, raw_progress);
            defer progress.deinit();
            if (!progress.value.matches(req.merge_replication.?) or !progress.value.source.eql(page.source)) return unchanged;
            // Replays must remain marker-only even after catalog removal/rebuild.
            if (try pages.plan(progress.value, req) == .replay) return unchanged;
            const observed = try inventory.status(alloc, &txn, @import("online_source_contract.zig").namespaceBytes(S.ownerField(self, "core").*.identity_namespace));
            if (!observed.ready or observed.ordered == null) return error.ArtifactCatalogDrift;
            const io = S.ownerField(self, "backend_runtime").*.io() orelse std.Options.debug_io;
            try S.ownerField(self, "local_execution").*.merge_artifact_layout_mutex.lock(io);
            defer S.ownerField(self, "local_execution").*.merge_artifact_layout_mutex.unlock(io);
            const layout = try S.ownerField(self, "local_execution").*.merge_artifact_layout.get(S.ownerField(self, "alloc").*, &txn, progress.value, observed.ordered.?, try inventory.catalogs(&txn));
            var arena = std.heap.ArenaAllocator.init(alloc);
            errdefer arena.deinit();
            const owned = arena.allocator();
            const rebound = try owned.alloc(pages.IntegrityEffect, page.artifact_effects.len);
            for (page.artifact_effects, rebound) |effect, *target| {
                if (graph.isKey(effect.key)) {
                    const changed = try layout.rebind(owned, effect.key, effect.value);
                    target.* = .{ .key = changed.key, .value = changed.value };
                } else target.* = effect;
            }
            // The apply fence rechecks this exact immutable catalog. Neither the
            // request nor its source-byte digest is changed by physical rebinding.
            return .{ .effects = rebound, .receiver_binding = observed.ordered.?, .arena = arena };
        }

        pub fn projectedBatchLsmAdmissionBytes(req: types.BatchRequest) u64 {
            var payload_bytes: u64 = 0;
            var operations: u64 = 0;
            if (req.split_replication) |replication| {
                for (replication.vectors) |row| {
                    payload_bytes +|= @intCast(row.key.len);
                    payload_bytes +|= @intCast(row.value.len);
                    payload_bytes +|= types.SplitReplicationContext.embeddings.candidate_overhead;
                    operations +|= 1;
                }
            }
            for (req.merge_artifacts) |write| {
                payload_bytes +|= @intCast(write.key.len);
                payload_bytes +|= @intCast(write.value.len);
                operations +|= 1;
            }
            if (req.merge_page) |page| for (page.artifact_effects) |effect| {
                payload_bytes +|= effect.key.len;
                if (effect.value) |value| payload_bytes +|= value.len;
                // The receiver's revision witness is committed beside every
                // imported value/tombstone, including an absent postimage.
                payload_bytes +|= @sizeOf(@TypeOf(@import("artifact_publication.zig").artifactRevisionKey(@splat(0), ""))) + @import("artifact_publication.zig").Position.encoded_len;
                operations +|= 2;
            };
            if (req.merge_page) |page| for (page.provenance_effects) |effect| {
                payload_bytes +|= effect.key.len;
                if (effect.value) |value| payload_bytes +|= value.len;
                payload_bytes +|= @import("source_proof_batch.zig").witness_prefix.len + 24 + 32 + 32 + 32;
                operations +|= 2;
            };
            for (req.writes) |write| {
                payload_bytes +|= @intCast(write.key.len);
                payload_bytes +|= @intCast(write.value.len);
                operations +|= 1;
            }
            for (req.deletes) |key| {
                payload_bytes +|= @intCast(key.len);
                operations +|= 1;
            }
            for (req.transforms) |transform| {
                payload_bytes +|= @intCast(transform.key.len);
                operations +|= 1;
                for (transform.operations) |operation| {
                    payload_bytes +|= @intCast(operation.path.len);
                    if (operation.value_json) |value| payload_bytes +|= @intCast(value.len);
                    operations +|= 1;
                }
            }
            for (req.graph_writes) |write| {
                payload_bytes +|= @intCast(write.index_name.len);
                payload_bytes +|= @intCast(write.source.len);
                payload_bytes +|= @intCast(write.target.len);
                payload_bytes +|= @intCast(write.edge_type.len);
                payload_bytes +|= @intCast(write.edge_id.len +| write.owner_document.len);
                payload_bytes +|= @intCast(write.metadata_json.len);
                operations +|= 1;
            }
            for (req.graph_deletes) |delete| {
                payload_bytes +|= @intCast(delete.index_name.len);
                payload_bytes +|= @intCast(delete.source.len);
                payload_bytes +|= @intCast(delete.target.len);
                payload_bytes +|= @intCast(delete.edge_type.len);
                payload_bytes +|= @intCast(delete.edge_id.len +| delete.owner_document.len);
                operations +|= 1;
            }
            for (req.predicates) |predicate| payload_bytes +|= @intCast(predicate.key.len);

            // Primary rows are accompanied by internal identity/timestamp/replay
            // records, allocator capacity, and the memtable hash index. Two times
            // encoded payload plus a per-operation allowance is deliberately a
            // conservative preflight; the backend still performs the exact guard
            // immediately before WAL append.
            return (payload_bytes *| 2) +| (operations *| 512);
        }

        pub fn storedDocumentValuesEqual(alloc: Allocator, lhs: []const u8, rhs: []const u8) bool {
            if (std.mem.eql(u8, lhs, rhs)) return true;

            var lhs_parsed = ant_json.parseFromSlice(ant_json.Value, alloc, lhs, .{}) catch return false;
            defer lhs_parsed.deinit();
            var rhs_parsed = ant_json.parseFromSlice(ant_json.Value, alloc, rhs, .{}) catch return false;
            defer rhs_parsed.deinit();
            return json_helpers.jsonValuesEqual(lhs_parsed.value, rhs_parsed.value);
        }

        pub fn validateGeneratedWriteReadSnapshot(self: anytype, read_snapshot: GeneratedWriteReadSnapshot) !void {
            if (read_snapshot.entries.len == 0) return;
            var txn = try S.ownerField(self, "core").*.store.beginProbeTxn();
            defer txn.abort();
            for (read_snapshot.entries) |entry| {
                if (try GeneratedWriteReadSnapshot.revisions.load(&txn, entry.key) != entry.revision)
                    return error.PreparedReadSetChanged;
            }
        }

        pub fn validatePreparedSchemaViewLocked(self: anytype, prepared: ?schema_registry_mod.SchemaView) !void {
            if (prepared) |view| {
                if (!S.ownerField(self, "core").*.isSchemaViewCurrent(view)) return error.PreparedGenerationChanged;
            } else {
                var current = S.ownerField(self, "core").*.acquireSchemaView();
                defer if (current) |*view| view.release();
                if (current != null) return error.PreparedGenerationChanged;
            }
        }

        pub fn validateTransformReadSnapshot(self: anytype, read_snapshot: TransformReadSnapshot) !void {
            if (read_snapshot.entries.len == 0) return;
            const predicates = try S.ownerField(self, "alloc").*.alloc(transactions_mod.VersionPredicate, read_snapshot.entries.len);
            defer S.ownerField(self, "alloc").*.free(predicates);
            for (read_snapshot.entries, predicates) |entry, *predicate| predicate.* = .{
                .key = entry.key,
                .expected_version = entry.expected_version,
            };
            S.ownerField(self, "core").*.checkVersionPredicates(predicates, null) catch |err| switch (err) {
                error.VersionConflict => return error.PreparedReadSetChanged,
                else => return err,
            };
        }

        pub fn attachPreparedUpsertDocumentProjections(
            alloc: Allocator,
            batch: *derived_types.DerivedBatch,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
        ) !void {
            const PreparedProjection = struct {
                cleaned: ?[]const u8,
                root: ?std.json.Value,
                source_bytes: usize,
                schema_version: u32,
                write_plan_generation: u64,
            };
            var prepared_by_key = std.StringHashMapUnmanaged(PreparedProjection){};
            defer prepared_by_key.deinit(alloc);

            for (req.writes, 0..) |write, i| {
                if (!extracted[i].hasDocument()) continue;
                const cleaned = if (extracted[i].prepared_text_root == null) try extracted[i].logicalJson() else extracted[i].cleaned_value;
                try prepared_by_key.put(alloc, write.key, .{
                    .cleaned = cleaned,
                    .root = extracted[i].prepared_text_root,
                    .source_bytes = extracted[i].prepared_text_source_bytes,
                    .schema_version = extracted[i].prepared_schema_version,
                    .write_plan_generation = extracted[i].prepared_write_plan_generation,
                });
            }

            for (batch.documents) |*const_doc| {
                const doc: *derived_types.DerivedDocument = @constCast(const_doc);
                if (doc.action != .upsert or doc.cleaned_value != null) continue;
                const prepared = prepared_by_key.get(doc.key) orelse continue;
                if (prepared.root) |root| {
                    doc.prepared_text_root = root;
                    doc.prepared_text_source_bytes = if (prepared.source_bytes != 0) prepared.source_bytes else if (prepared.cleaned) |bytes| bytes.len else 1;
                    doc.prepared_schema_version = prepared.schema_version;
                    doc.prepared_write_plan_generation = prepared.write_plan_generation;
                } else {
                    // Document-mode and fallback rows have no retained typed root.
                    doc.cleaned_value = try alloc.dupe(u8, prepared.cleaned.?);
                }
            }
        }

        pub fn augmentExtractedWriteWithGraphFieldEdges(
            self: anytype,
            alloc: Allocator,
            key: []const u8,
            doc_value: []const u8,
            extracted: *mapper.ExtractedWrite,
        ) !void {
            if (!S.ownerField(self, "core").*.hasGraphIndexes() or !extracted.hasDocument()) return;

            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, doc_value, .{});
            defer parsed.deinit();
            return try augmentExtractedWriteWithGraphFieldEdgesParsed(self, alloc, key, parsed.value, extracted);
        }

        pub fn augmentExtractedWriteWithGraphFieldEdgesFromSnapshotParsed(plan: index_manager_mod.IndexManager.WritePlanSnapshot, alloc: Allocator, key: []const u8, root: std.json.Value, extracted: *mapper.ExtractedWrite) !void {
            return @import("graph_field_plan.zig").fromSnapshot(plan.graph_fields, alloc, key, root, extracted);
        }

        pub fn augmentExtractedWriteWithGraphFieldEdgesParsed(self: anytype, alloc: Allocator, key: []const u8, root: std.json.Value, extracted: *mapper.ExtractedWrite) !void {
            return @import("graph_field_plan.zig").fromCatalog(S.ownerField(self, "core").*, alloc, key, root, extracted);
        }

        pub fn buildOverwrittenDocKeys(
            alloc: Allocator,
            writes: []const types.BatchWrite,
            overwritten_flags: []const bool,
        ) ![]const []const u8 {
            var keys = std.ArrayListUnmanaged([]const u8).empty;
            errdefer {
                for (keys.items) |key| alloc.free(@constCast(key));
                keys.deinit(alloc);
            }

            for (writes, 0..) |write, i| {
                if (!overwritten_flags[i]) continue;
                try appendOwnedKey(alloc, &keys, write.key);
            }

            return try keys.toOwnedSlice(alloc);
        }

        pub fn clearGeneratedDenseMemoJobs(alloc: Allocator, jobs: *std.ArrayListUnmanaged(GeneratedDenseMemoJob)) void {
            for (jobs.items) |job| alloc.free(@constCast(job.text));
            jobs.clearRetainingCapacity();
        }

        pub fn clearGeneratedSparseMemoJobs(alloc: Allocator, jobs: *std.ArrayListUnmanaged(GeneratedSparseMemoJob)) void {
            for (jobs.items) |job| alloc.free(@constCast(job.text));
            jobs.clearRetainingCapacity();
        }

        pub fn encodeTimestampValue(alloc: Allocator, timestamp_ns: u64) ![]u8 {
            const buf = try alloc.alloc(u8, 8);
            std.mem.writeInt(u64, buf[0..8], timestamp_ns, .little);
            return buf;
        }

        pub fn extractStringField(alloc: Allocator, doc_value: []const u8, field_name: []const u8) !?[]u8 {
            const parsed = try std.json.parseFromSlice(std.json.Value, alloc, doc_value, .{});
            defer parsed.deinit();
            if (parsed.value != .object) return null;
            const field = parsed.value.object.get(field_name) orelse return null;
            if (field != .string) return null;
            return try alloc.dupe(u8, field.string);
        }

        pub fn flushGeneratedDenseChunkBatch(
            alloc: Allocator,
            runtime: *enrichment_runtime_mod.EnrichmentRuntime,
            dense_embedder: embedder_mod.DenseEmbedder,
            embedding_name: []const u8,
            request: enrichment_types.GeneratedEnrichmentRequest,
            artifact_writes: anytype,
            dense_embeddings: anytype,
            sources: []const ChunkEmbeddingSource,
            source_indexes: *std.ArrayListUnmanaged(usize),
            chunk_texts: *std.ArrayListUnmanaged([]const u8),
            consumer_indexes: []const []const u8,
            comptime appendForConsumers: anytype,
        ) !void {
            if (chunk_texts.items.len == 0) return;

            const generation = try dense_embedder.captureTextGeneration(alloc, embedding_name);
            const vectors = try enrichment_runtime_mod.embedDenseBatchTracked(runtime, consumer_indexes, alloc, dense_embedder.withTextGeneration(generation), embedding_name, chunk_texts.items, request.expected_dims);
            defer embedder_mod.freeDenseEmbeddingBatch(alloc, vectors);
            try dense_embedder.requireTextGeneration(alloc, embedding_name, generation);
            if (vectors.len != source_indexes.items.len) return error.InvalidEmbeddingResponse;

            for (source_indexes.items, vectors) |source_index, vector| {
                const source = sources[source_index];
                const source_hash = if (!source.has_metadata)
                    enrichment_runtime_mod.retainedTextEmbeddingHashAtRevision(request, source.text, generation.revision)
                else
                    enrichment_artifact_codec.hashEmbeddingSourceForGeneration(source.text, request.producer_json, request.reprocess_generation);
                const artifact_key = try appendEmbeddingArtifactWrite(
                    alloc,
                    artifact_writes,
                    source.key,
                    request.doc_key,
                    embedding_name,
                    request.source_field,
                    source.key,
                    // Inline text chunks re-embed by re-chunking the parent;
                    // stored chunk inputs cannot.
                    if (request.input_kind == .inline_chunks and !source.has_metadata and source.locally_replayable)
                        EmbeddingArtifactOrigin{ .generated_text = source_hash }
                    else
                        EmbeddingArtifactOrigin{ .generated = source_hash },
                    vector,
                );
                defer alloc.free(artifact_key);
                try appendForConsumers(alloc, dense_embeddings, source.key, request.doc_key, artifact_key, vector, consumer_indexes);
            }

            chunk_texts.clearRetainingCapacity();
            source_indexes.clearRetainingCapacity();
        }

        pub fn flushGeneratedDenseChunkSourceBatch(
            alloc: Allocator,
            db: anytype,
            runtime: *enrichment_runtime_mod.EnrichmentRuntime,
            dense_embedder: embedder_mod.DenseEmbedder,
            embedding_name: []const u8,
            request: enrichment_types.GeneratedEnrichmentRequest,
            artifact_writes: anytype,
            dense_embeddings: anytype,
            sources: *std.ArrayListUnmanaged(ChunkEmbeddingSource),
            consumer_indexes: []const []const u8,
            skip_unchanged_artifacts: bool,
            pending_lookup: ?*const PendingArtifactWriteIndex,
            comptime appendForConsumers: anytype,
        ) !void {
            if (sources.items.len == 0) return;
            defer clearChunkEmbeddingSourceList(alloc, sources);

            const generation = try dense_embedder.captureTextGeneration(alloc, embedding_name);
            const pinned_embedder = dense_embedder.withTextGeneration(generation);
            var chunk_texts = std.ArrayListUnmanaged([]const u8).empty;
            defer chunk_texts.deinit(alloc);
            var source_indexes = std.ArrayListUnmanaged(usize).empty;
            defer source_indexes.deinit(alloc);

            for (sources.items, 0..) |source, i| {
                const source_hash = if (!source.has_metadata)
                    enrichment_runtime_mod.retainedTextEmbeddingHashAtRevision(request, source.text, generation.revision)
                else
                    enrichment_artifact_codec.hashEmbeddingSourceForGeneration(source.text, request.producer_json, request.reprocess_generation);
                const artifact_key = try embeddingArtifactKeyForBaseAlloc(alloc, source.key, embedding_name);
                defer alloc.free(artifact_key);
                if (skip_unchanged_artifacts) {
                    if (try storedOrPendingEmbeddingSourceHash(db, pending_lookup, artifact_key)) |existing_hash| {
                        if (existing_hash == source_hash) {
                            try appendForConsumers(alloc, dense_embeddings, source.key, request.doc_key, artifact_key, &.{}, consumer_indexes);
                            continue;
                        }
                    }
                }
                try chunk_texts.append(alloc, source.text);
                try source_indexes.append(alloc, i);
            }

            try flushGeneratedDenseChunkBatch(alloc, runtime, pinned_embedder, embedding_name, request, artifact_writes, dense_embeddings, sources.items, &source_indexes, &chunk_texts, consumer_indexes, appendForConsumers);
            try dense_embedder.requireTextGeneration(alloc, embedding_name, generation);
        }

        pub fn flushGeneratedDenseMemoJobs(
            self: anytype,
            memo: *GeneratedEmbeddingMemo,
            jobs: *std.ArrayListUnmanaged(GeneratedDenseMemoJob),
        ) !void {
            if (jobs.items.len == 0) return;
            defer clearGeneratedDenseMemoJobs(memo.alloc, jobs);
            const runtime = S.ownerField(self, "enrichment_runtime").* orelse return;
            const embedder = (runtime.config.dense_embedder orelse return).withRequestContext(memo.context);
            const texts = try memo.alloc.alloc([]const u8, jobs.items.len);
            defer memo.alloc.free(texts);
            for (jobs.items, texts) |job, *text| text.* = job.text;
            const first = jobs.items[0].request;
            const vectors = try enrichment_runtime_mod.embedDenseBatchTracked(
                runtime,
                first.consumer_indexes,
                memo.alloc,
                embedder.withTextGeneration(jobs.items[0].generation),
                requestEmbeddingName(first),
                texts,
                first.expected_dims,
            );
            defer embedder_mod.freeDenseEmbeddingBatch(memo.alloc, vectors);
            try embedder.requireTextGeneration(memo.alloc, requestEmbeddingName(first), jobs.items[0].generation);
            for (jobs.items, vectors) |job, vector| try memo.putDenseCopy(job.key, vector);
        }

        pub fn flushGeneratedSparseChunkBatch(
            alloc: Allocator,
            runtime: *enrichment_runtime_mod.EnrichmentRuntime,
            sparse_embedder: embedder_mod.SparseEmbedder,
            embedding_name: []const u8,
            semantic_producer: []const u8,
            reprocess_generation: u64,
            revision: ?[32]u8,
            artifact_writes: anytype,
            sparse_embeddings: *std.ArrayListUnmanaged(derived_types.DerivedSparseEmbeddingWrite),
            sources: []const ChunkEmbeddingSource,
            source_indexes: *std.ArrayListUnmanaged(usize),
            chunk_texts: *std.ArrayListUnmanaged([]const u8),
            consumer_indexes: []const []const u8,
        ) !void {
            if (chunk_texts.items.len == 0) return;

            try sparse_embedder.requireRevision(alloc, embedding_name, revision);
            const sparse_batch = try enrichment_runtime_mod.embedSparseBatchTracked(runtime, consumer_indexes, alloc, sparse_embedder, embedding_name, chunk_texts.items);
            defer embedder_mod.freeSparseEmbeddingBatch(alloc, sparse_batch);
            try sparse_embedder.requireRevision(alloc, embedding_name, revision);
            if (sparse_batch.len != source_indexes.items.len) return error.InvalidEmbeddingResponse;

            for (source_indexes.items, sparse_batch) |source_index, sparse| {
                const source = sources[source_index];
                const artifact_key = try appendSparseEmbeddingArtifactWrite(
                    alloc,
                    artifact_writes,
                    source.key,
                    embedding_name,
                    .{ .generated = enrichment_runtime_mod.hashEmbeddingSourceAtRevision(source.text, semantic_producer, reprocess_generation, revision) },
                    sparse.indices,
                    sparse.values,
                );
                defer alloc.free(artifact_key);
                try appendDerivedSparseEmbeddingForConsumers(alloc, sparse_embeddings, source.key, artifact_key, sparse.indices, sparse.values, consumer_indexes);
            }

            chunk_texts.clearRetainingCapacity();
            source_indexes.clearRetainingCapacity();
        }

        pub fn flushGeneratedSparseChunkSourceBatch(
            alloc: Allocator,
            db: anytype,
            runtime: *enrichment_runtime_mod.EnrichmentRuntime,
            sparse_embedder: embedder_mod.SparseEmbedder,
            embedding_name: []const u8,
            semantic_producer: []const u8,
            reprocess_generation: u64,
            revision: ?[32]u8,
            artifact_writes: anytype,
            sparse_embeddings: *std.ArrayListUnmanaged(derived_types.DerivedSparseEmbeddingWrite),
            sources: *std.ArrayListUnmanaged(ChunkEmbeddingSource),
            consumer_indexes: []const []const u8,
            pending_lookup: *const PendingArtifactWriteIndex,
            reuse_unchanged: bool,
        ) !void {
            if (sources.items.len == 0) return;
            defer clearChunkEmbeddingSourceList(alloc, sources);

            var chunk_texts = std.ArrayListUnmanaged([]const u8).empty;
            defer chunk_texts.deinit(alloc);
            var source_indexes = std.ArrayListUnmanaged(usize).empty;
            defer source_indexes.deinit(alloc);

            for (sources.items, 0..) |source, i| {
                const source_hash = enrichment_runtime_mod.hashEmbeddingSourceAtRevision(source.text, semantic_producer, reprocess_generation, revision);
                const artifact_key = try embeddingArtifactKeyForBaseAlloc(alloc, source.key, embedding_name);
                defer alloc.free(artifact_key);
                if (reuse_unchanged) if (try storedOrPendingEmbeddingSourceHash(db, pending_lookup, artifact_key)) |existing_hash| {
                    if (existing_hash == source_hash) {
                        try sparse_embedder.requireRevision(alloc, embedding_name, revision);
                        try appendDerivedSparseEmbeddingForConsumers(alloc, sparse_embeddings, source.key, artifact_key, &.{}, &.{}, consumer_indexes);
                        continue;
                    }
                };
                try chunk_texts.append(alloc, source.text);
                try source_indexes.append(alloc, i);
            }

            try flushGeneratedSparseChunkBatch(alloc, runtime, sparse_embedder, embedding_name, semantic_producer, reprocess_generation, revision, artifact_writes, sparse_embeddings, sources.items, &source_indexes, &chunk_texts, consumer_indexes);
        }

        pub fn flushGeneratedSparseMemoJobs(
            self: anytype,
            memo: *GeneratedEmbeddingMemo,
            jobs: *std.ArrayListUnmanaged(GeneratedSparseMemoJob),
        ) !void {
            if (jobs.items.len == 0) return;
            defer clearGeneratedSparseMemoJobs(memo.alloc, jobs);
            const runtime = S.ownerField(self, "enrichment_runtime").* orelse return;
            var embedder = (runtime.config.sparse_embedder orelse return).withRequestContext(memo.context);
            embedder = embedder.withGeneration(try memo.sparseGeneration(embedder, requestEmbeddingName(jobs.items[0].request)));
            const texts = try memo.alloc.alloc([]const u8, jobs.items.len);
            defer memo.alloc.free(texts);
            for (jobs.items, texts) |job, *text| text.* = job.text;
            const first = jobs.items[0].request;
            try embedder.requireRevision(memo.alloc, requestEmbeddingName(first), jobs.items[0].revision);
            const vectors = try enrichment_runtime_mod.embedSparseBatchTracked(
                runtime,
                first.consumer_indexes,
                memo.alloc,
                embedder,
                requestEmbeddingName(first),
                texts,
            );
            defer embedder_mod.freeSparseEmbeddingBatch(memo.alloc, vectors);
            try embedder.requireRevision(memo.alloc, requestEmbeddingName(first), jobs.items[0].revision);
            for (jobs.items, vectors) |job, vector| try memo.putSparseCopy(job.key, vector);
        }

        pub const freeDocumentExtractionUnitDescriptors = execution_resources.freeDocumentExtractionUnitDescriptors;

        pub const freeOwnedConstKeySlice = execution_resources.freeOwnedConstKeySlice;

        pub fn freeOwnedKeySlice(alloc: Allocator, keys: [][]u8) void {
            for (keys) |key| alloc.free(key);
            alloc.free(keys);
        }

        pub fn generatedEmbedBatchBytes() usize {
            if (comptime builtin.os.tag == .freestanding) return generated_embed_default_batch_bytes;
            const raw = getenv("ANTFLY_ENRICHMENT_EMBED_BATCH_BYTES") orelse return generated_embed_default_batch_bytes;
            if (raw.len == 0) return generated_embed_default_batch_bytes;
            const parsed = std.fmt.parseUnsigned(usize, raw, 10) catch return generated_embed_default_batch_bytes;
            return @max(@as(usize, 1), parsed);
        }

        pub fn generatedEmbedBatchItems() usize {
            if (comptime builtin.os.tag == .freestanding) return generated_embed_default_batch_items;
            const raw = getenv("ANTFLY_ENRICHMENT_EMBED_BATCH_ITEMS") orelse return generated_embed_default_batch_items;
            if (raw.len == 0) return generated_embed_default_batch_items;
            const parsed = std.fmt.parseUnsigned(usize, raw, 10) catch return generated_embed_default_batch_items;
            return @max(@as(usize, 1), parsed);
        }

        pub fn makeTimestampKey(alloc: Allocator, key: []const u8) ![]u8 {
            return try internal_keys.ttlKeyAlloc(alloc, key);
        }

        pub fn overwriteProbeLessThan(_: void, lhs: OverwriteProbeEntry, rhs: OverwriteProbeEntry) bool {
            return std.mem.order(u8, lhs.key, rhs.key) == .lt;
        }

        pub fn parsePatternRfc3339ToNs(text: []const u8) !?u64 {
            return try db_query_graph.parsePatternRfc3339ToNs(text);
        }

        pub fn planGeneratedEnrichmentsForRows(
            alloc: Allocator,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
            write_plan: *const index_manager_mod.IndexManager.WritePlanSnapshot,
        ) !GeneratedBatchWritePlan {
            if (req.writes.len != extracted.len) return error.InvalidArgument;
            if (req.commit_requires == .direct_enrichments) return .{
                .alloc = alloc,
                .rows = &.{},
                .catalog = write_plan,
            };
            return planGeneratedWindow(alloc, req, extracted, write_plan, null, null);
        }

        fn planGeneratedWindow(
            alloc: Allocator,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
            write_plan: *const index_manager_mod.IndexManager.WritePlanSnapshot,
            budget: ?*@import("commit_requirements.zig").OutputBudget,
            context: ?@import("antfly_inference_execution_context").RequestContext,
        ) !GeneratedBatchWritePlan {
            const rows = try alloc.alloc(
                index_manager_mod.IndexManager.WritePlanSnapshot.BorrowedGeneratedRowPlan,
                req.writes.len,
            );
            var plan = GeneratedBatchWritePlan{ .alloc = alloc, .rows = rows, .catalog = write_plan };
            errdefer plan.deinit();
            for (req.writes, extracted) |write, row| {
                if (context) |control| try control.check();
                if (!row.hasDocument()) {
                    rows[plan.initialized] = .{ .alloc = alloc, .requests = &.{} };
                    plan.initialized += 1;
                    continue;
                }
                rows[plan.initialized] = try write_plan.planGeneratedEnrichmentsForRowBounded(
                    alloc,
                    write.key,
                    row,
                    budget,
                    context,
                );
                plan.initialized += 1;
            }
            return plan;
        }

        fn embeddingTargetGeneration(self: anytype, alloc: Allocator, request: enrichment_types.GeneratedEnrichmentRequest, force: []const []const u8) !u64 {
            const intent = @import("artifact_reprocess_intent.zig");
            const key = try intent.embeddingKeyAlloc(alloc, request.doc_key, requestEmbeddingName(request));
            defer alloc.free(key);
            const raw = self.core.*.store.get(alloc, key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            defer if (raw) |bytes| alloc.free(bytes);
            const current = if (raw) |bytes| try intent.generation(bytes) else 0;
            return if (containsName(force, requestEmbeddingName(request))) std.math.add(u64, current, 1) catch error.ResourceLimitExceeded else current;
        }

        pub fn capturePreparedEnrichments(self: anytype, output: *execution_resources.PreparationCapture, req: types.BatchRequest, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, generated: *const PrecomputedGeneratedBatch) !void {
            return capturePreparedEnrichmentsMode(self, output, req, plan, generated, .direct, &.{});
        }

        /// Leader seed preparation: the write's own (non-inferring)
        /// preparation becomes the packet replicas apply, so seed acceptance
        /// never depends on a replica's embedder configuration.
        pub fn captureSeedPreparation(self: anytype, output: *execution_resources.PreparationCapture, req: types.BatchRequest, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, generated: *const PrecomputedGeneratedBatch, seed_only_documents: []const []const u8) !void {
            if (generated.prepared_producers.len != 0) return error.InvalidBatchRequest;
            return capturePreparedEnrichmentsMode(self, output, req, plan, generated, .seeds, seed_only_documents);
        }

        // Keep the original wire format for unaffected prepared writes.
        // Select the reader floor from the actual effects of the pinned plan,
        // including mappings invisible in the caller's source JSON.
        fn preparationVersion(mode: execution_resources.PreparedEnrichments.Mode, transaction_vote: bool, has_unit_children: bool, generated: *const PrecomputedGeneratedBatch) u16 {
            if (generated.seed_outcomes.len == 0) return 1;
            if (mode == .direct) {
                // Direct packets containing only vector rows already apply
                // on v1 readers. Other seeded effects need metadata scope.
                for (generated.artifact_writes) |write| {
                    if (!internal_keys.isEmbeddingArtifactKey(write.key) and !internal_keys.isDerivedEmbeddingArtifactKey(write.key))
                        return artifact_seeds.seed_effects_packet_version;
                }
                for (generated.artifact_delete_keys) |key| {
                    if (!internal_keys.isEmbeddingArtifactKey(key) and !internal_keys.isDerivedEmbeddingArtifactKey(key))
                        return artifact_seeds.seed_effects_packet_version;
                }
                return 1;
            }
            if (transaction_vote) for (generated.seed_outcomes) |outcome| {
                if (outcome.via == .mapping) return artifact_seeds.seed_effects_packet_version;
            };
            for (generated.artifact_writes) |write| {
                if (seed_records.isModelState(write.key, write.value) or
                    seed_records.isBoundAssetMarker(write.key, write.value) or
                    (has_unit_children and seed_records.unitSeedName(write.key) != null))
                    return artifact_seeds.seed_effects_packet_version;
            }
            if (has_unit_children) for (generated.artifact_delete_keys) |key| {
                if (seed_records.unitSeedName(key) != null) return artifact_seeds.seed_effects_packet_version;
            };
            return 1;
        }

        fn capturePreparedEnrichmentsMode(self: anytype, output: *execution_resources.PreparationCapture, req: types.BatchRequest, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, generated: *const PrecomputedGeneratedBatch, mode: execution_resources.PreparedEnrichments.Mode, seed_only_documents: []const []const u8) !void {
            const publication = @import("artifact_publication.zig");
            var arena = std.heap.ArenaAllocator.init(output.alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var txn = try S.ownerField(self, "core").*.store.beginReadTxn();
            defer txn.abort();
            const authority = try publication.authority(&txn);
            if (authority) |value| if (!std.mem.eql(u8, &value.catalog_digest, &(plan.publicationCatalogDigest(&txn) catch return error.PreparedGenerationChanged))) return error.PreparedGenerationChanged;
            const guards = try a.alloc(execution_resources.PreparedEnrichments.Guard, req.writes.len + req.deletes.len);
            for (guards, 0..) |*guard, i| {
                const document = if (i < req.writes.len) req.writes[i].key else req.deletes[i - req.writes.len];
                const document_key = try internal_keys.documentKeyAlloc(a, document);
                const row_key = try internal_keys.relationalRowKeyAlloc(a, document);
                const doc = txn.get(document_key) catch |err| if (err == error.NotFound) null else return err;
                const row = if (doc == null) txn.get(row_key) catch |err| if (err == error.NotFound) null else return err else null;
                const value = doc orelse row;
                const revision_key = try GeneratedWriteReadSnapshot.revisions.keyForDocumentAlloc(a, document);
                guard.* = .{
                    .document = document,
                    .key = if (row != null) row_key else document_key,
                    .value_digest = if (value) |bytes| blk: {
                        var hash: [32]u8 = undefined;
                        std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
                        break :blk hash;
                    } else null,
                    .position = if (authority) |auth| try publication.inputRevision(&txn, auth.namespace, document) else null,
                    .artifact_position = if (authority) |auth| try publication.materializationRevision(&txn, auth.namespace, document) else null,
                    .local_revision = if (authority == null) try GeneratedWriteReadSnapshot.revisions.load(&txn, revision_key) else null,
                };
            }
            const packet = execution_resources.PreparedEnrichments{
                .version = preparationVersion(mode, output.transaction_vote, plan.unit_chunks.len != 0, generated),
                .request_digest = output.request_digest,
                .catalog_digest = (plan.artifact_catalogs orelse return error.ArtifactCatalogDrift).digest(),
                .authority = authority,
                .schema_version = S.ownerField(self, "core").*.index_manager.activeSchemaVersion(),
                .writes = req.writes,
                .deletes = req.deletes,
                .graph_writes = req.graph_writes,
                .graph_deletes = req.graph_deletes,
                .guards = guards,
                .artifact_writes = generated.artifact_writes,
                .artifact_deletes = generated.artifact_delete_keys,
                .pending = generated.generated_enrichment_refs,
                .coverage = generated.coverage_outcomes,
                .producers = generated.prepared_producers,
                .pending_children = generated.pending_child_work,
                .mode = mode,
                .seeds = if (mode == .seeds) generated.seed_outcomes else &.{},
                .seed_only_documents = seed_only_documents,
            };
            const json = try std.json.Stringify.valueAlloc(output.alloc, packet, .{});
            errdefer output.alloc.free(json);
            if (json.len > 64 * 1024 * 1024) return error.CommitRequirementTooLarge;
            output.json = json;
        }

        pub fn validatePreparedEnrichments(self: anytype, a: Allocator, packet: execution_resources.PreparedEnrichments, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot) !void {
            if (packet.schema_version != S.ownerField(self, "core").*.index_manager.activeSchemaVersion()) return error.VersionConflict;
            try requirePreparedEnrichmentCatalog(self, a, packet, plan);
            var txn = try S.ownerField(self, "core").*.store.beginProbeTxn();
            defer txn.abort();
            const publication = @import("artifact_publication.zig");
            if (!std.meta.eql(try publication.authority(&txn), packet.authority)) return error.VersionConflict;
            for (packet.guards) |guard| {
                const current = txn.get(guard.key) catch |err| if (err == error.NotFound) null else return err;
                const digest: ?[32]u8 = if (current) |bytes| blk: {
                    var hash: [32]u8 = undefined;
                    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
                    break :blk hash;
                } else null;
                if (!std.meta.eql(digest, guard.value_digest)) return error.VersionConflict;
                if (packet.authority) |auth| {
                    if (!std.meta.eql(try publication.inputRevision(&txn, auth.namespace, guard.document), guard.position) or
                        !std.meta.eql(try publication.materializationRevision(&txn, auth.namespace, guard.document), guard.artifact_position)) return error.VersionConflict;
                } else {
                    const key = try GeneratedWriteReadSnapshot.revisions.keyForDocumentAlloc(a, guard.document);
                    if (try GeneratedWriteReadSnapshot.revisions.load(&txn, key) != (guard.local_revision orelse return error.VersionConflict)) return error.VersionConflict;
                }
            }
        }

        pub fn restorePreparedEnrichmentsForRows(self: anytype, a: Allocator, req: types.BatchRequest, extracted: []const mapper.ExtractedWrite, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, packet: execution_resources.PreparedEnrichments) !PrecomputedGeneratedBatch {
            try requirePreparedEnrichmentCatalog(self, a, packet, plan);
            if (packet.mode == .seeds) return restoreSeedPreparation(a, req, plan, packet);
            if (!@import("commit_requirements.zig").catalogSupportedFor(plan.*, if (packet.version == 1) .replay_v1 else .admission)) return error.InvalidBatchRequest;
            var budget = try @import("commit_requirements.zig").sourceBudget(req.writes, req.deletes);
            var supplied: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
            defer supplied.deinit(a);
            for (packet.producers) |producer| {
                const identity = producer.identity();
                if ((try supplied.getOrPut(a, identity)).found_existing) return error.InvalidBatchRequest;
            }
            var start: usize = 0;
            while (start < req.writes.len) {
                const end = @import("commit_requirements.zig").windowEnd(req.writes, start);
                var window_req = req;
                window_req.writes = req.writes[start..end];
                var expected = try planGeneratedWindow(a, window_req, extracted[start..end], plan, &budget, null);
                defer expected.deinit();
                for (expected.rows) |row| for (row.requests) |producer| {
                    if (!try shouldPrecomputeGeneratedRequest(self, .direct, producer)) continue;
                    if (!supplied.remove(producerIdentity(producer))) return error.InvalidBatchRequest;
                };
                start = end;
            }
            if (supplied.count() != 0) return error.InvalidBatchRequest;
            try @import("commit_requirements.zig").validateOutputBounds(packet.artifact_writes, packet.artifact_deletes);
            try validatePreparedKeys(a, plan, packet);
            return restorePreparedEnrichments(a, packet);
        }

        fn requirePreparedEnrichmentCatalog(self: anytype, alloc: Allocator, packet: execution_resources.PreparedEnrichments, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot) !void {
            // Seed-effect packets have their own version. Apply the same
            // catalog binding and key validation as for legacy packets.
            if (!packet.supportedVersion()) return error.VersionConflict;
            if (plan.artifact_catalogs) |catalogs| {
                if (std.mem.eql(u8, &packet.catalog_digest, &catalogs.digest())) return;
            }
            // Both seeds and direct effects are frozen against the same
            // ordered authority. An older local plan cannot cast a negative
            // vote for an input the ordered catalog still accepts.
            const authority = packet.authority orelse return error.VersionConflict;
            const inventory = @import("artifact_inventory.zig");
            var txn = try S.ownerField(self, "core").*.store.beginProbeTxn();
            defer txn.abort();
            if (!std.meta.eql(try @import("artifact_publication.zig").authority(&txn), packet.authority)) return error.VersionConflict;
            var ordered = (try inventory.load(alloc, &txn)) orelse return error.VersionConflict;
            defer ordered.deinit();
            const command = ordered.value.command;
            if (!std.mem.eql(u8, &command.namespace, &authority.namespace) or command.binding.epoch != authority.epoch or
                !std.mem.eql(u8, &command.binding.digest, &authority.catalog_digest)) return error.VersionConflict;
            // An ordered definition can precede this voter's local write plan.
            // Leave the entry pending while the owner loads that catalog.
            const local_digest = plan.publicationCatalogDigest(&txn) catch |err| switch (err) {
                error.EnrichmentSourceChanged => return error.StorageReadTemporarilyUnavailable,
                else => return err,
            };
            if (!std.mem.eql(u8, &local_digest, &authority.catalog_digest)) return error.StorageReadTemporarilyUnavailable;
            return error.VersionConflict;
        }

        /// A leader's seed preparation ran no producer: its output is the
        /// write's accepted seeds and their derived records, and the pending
        /// work it left for the leader's worker. Every key must belong to an
        /// output of a document this write touches.
        pub fn restoreSeedPreparation(a: Allocator, req: types.BatchRequest, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, packet: execution_resources.PreparedEnrichments) !PrecomputedGeneratedBatch {
            if (!packet.supportedVersion() or !std.mem.eql(u8, &packet.catalog_digest, &(plan.artifact_catalogs orelse return error.VersionConflict).digest())) return error.VersionConflict;
            if (packet.producers.len != 0 or req.transaction != null) return error.InvalidBatchRequest;
            var documents = std.ArrayListUnmanaged([]const u8).empty;
            defer documents.deinit(a);
            for (req.writes) |write| try documents.append(a, write.key);
            for (req.deletes) |key| try documents.append(a, key);
            try validatePreparedKeysFor(a, plan, packet, documents.items);
            var result = try restorePreparedEnrichments(a, packet);
            errdefer result.deinit(a);
            result.seed_outcomes = try cloneSeedOutcomes(a, packet.seeds);
            return result;
        }

        fn cloneSeedOutcomes(a: Allocator, outcomes: []const artifact_seeds.OutcomeEntry) ![]artifact_seeds.OutcomeEntry {
            const out = try a.alloc(artifact_seeds.OutcomeEntry, outcomes.len);
            var initialized: usize = 0;
            errdefer {
                for (out[0..initialized]) |entry| {
                    a.free(entry.key);
                    a.free(entry.name);
                }
                a.free(out);
            }
            for (outcomes, out) |entry, *copy| {
                const key = try a.dupe(u8, entry.key);
                errdefer a.free(key);
                copy.* = entry;
                copy.key = key;
                copy.name = try a.dupe(u8, entry.name);
                initialized += 1;
            }
            return out;
        }

        fn producerIdentity(request: enrichment_types.GeneratedEnrichmentRequest) [32]u8 {
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update(&@import("artifact_producer_input.zig").definitionDigest(request));
            hash.update(request.doc_key);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }

        fn preparedScope(document: []const u8, stream: []const u8) [32]u8 {
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            var length: [8]u8 = undefined;
            std.mem.writeInt(u64, &length, document.len, .little);
            hash.update(&length);
            hash.update(document);
            hash.update(stream);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }

        fn validatePreparedKeys(backing: Allocator, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, packet: execution_resources.PreparedEnrichments) !void {
            return validatePreparedKeysFor(backing, plan, packet, null);
        }

        /// `seed_documents` null: the packet's producers own its keys. Set:
        /// every catalog output of those documents may (seeds packets ran no
        /// producer, so each seeded output is one of them).
        fn validatePreparedKeysFor(backing: Allocator, plan: *const index_manager_mod.IndexManager.WritePlanSnapshot, packet: execution_resources.PreparedEnrichments, seed_documents: ?[]const []const u8) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            const a = arena.allocator();
            var allowed: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
            var unit_scopes: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
            var metadata: std.StringHashMapUnmanaged(void) = .empty;
            var blocks: std.StringHashMapUnmanaged(void) = .empty;
            var children: std.StringHashMapUnmanaged(std.ArrayListUnmanaged([]const u8)) = .empty;
            if (plan.completion_plan) |*completion| for (completion.nodes) |node| {
                if (node.kind != .unit_children) continue;
                const entry = try children.getOrPut(a, node.upstream);
                if (!entry.found_existing) entry.value_ptr.* = .empty;
                try entry.value_ptr.append(a, node.artifact);
            };
            var definitions: std.AutoHashMapUnmanaged([32]u8, enrichment_types.GeneratedEnrichmentRequest) = .empty;
            for (plan.generated_templates) |request| try definitions.put(a, @import("artifact_producer_input.zig").definitionDigest(request), request);
            const Owner = struct { definition: [32]u8, doc_key: []const u8 };
            var owners = std.ArrayListUnmanaged(Owner).empty;
            for (packet.producers) |produced| try owners.append(a, .{ .definition = produced.definition, .doc_key = produced.doc_key });
            if (seed_documents) |documents| for (documents) |document| for (plan.generated_templates) |request| {
                try owners.append(a, .{ .definition = @import("artifact_producer_input.zig").definitionDigest(request), .doc_key = document });
            };
            // Direct packets own only their verified producer set. A seeded
            // direct packet also carries acceptance records for that set.
            const seed_records_allowed = seed_documents != null or packet.version == artifact_seeds.seed_effects_packet_version;
            // Check external assets against the pinned catalog on demand.
            // One set of document keys avoids the documents × assets product.
            var external_documents: std.StringHashMapUnmanaged(void) = .empty;
            if (seed_records_allowed and plan.seed_catalog.external_assets.items.len != 0) {
                if (seed_documents) |documents| {
                    for (documents) |document| try external_documents.put(a, document, {});
                } else {
                    for (packet.writes) |write| try external_documents.put(a, write.key, {});
                }
            }
            for (owners.items) |produced| {
                var producer = definitions.get(produced.definition) orelse return error.InvalidBatchRequest;
                producer.doc_key = produced.doc_key;
                const name = if (producer.kind == .dense_embedding or producer.kind == .sparse_embedding) requestEmbeddingName(producer) else requestArtifactName(producer);
                try allowed.put(a, preparedScope(producer.doc_key, name), {});
                if (producer.kind == .chunk_text and plan.local_coverage.needsInventory(name))
                    try metadata.put(a, try @import("artifact_chunk_manifest.zig").keyAlloc(a, producer.doc_key, name), {});
                if (producer.kind == .chunk_text and @import("artifact_seed_chunks.zig").needsRenderReceipt(producer))
                    try metadata.put(a, try @import("artifact_seed_chunks.zig").renderReceiptKey(a, producer.doc_key, name), {});
                if (seed_records_allowed) {
                    // Only authorize records this producer can emit. This
                    // also avoids allocating every key family per producer.
                    switch (producer.kind) {
                        .chunk_text => {
                            try metadata.put(a, try seed_records.keyAlloc(a, producer.doc_key, name), {});
                            // Preserve the v1 validator for ordered replay.
                            if (packet.version == 1) try metadata.put(a, try seed_records.unitKeyAlloc(a, producer.doc_key, name), {});
                        },
                        .asset => {
                            try metadata.put(a, try seed_records.extractionKeyAlloc(a, producer.doc_key, name), {});
                            try metadata.put(a, try seed_records.repairKeyAlloc(a, producer.doc_key, name), {});
                            try metadata.put(a, try seed_records.partialExtractionKeyAlloc(a, producer.doc_key, name), {});
                            try metadata.put(a, try seed_records.assetKeyAlloc(a, producer.doc_key, name), {});
                        },
                        .dense_embedding => try metadata.put(a, try seed_records.vectorsKeyAlloc(a, producer.doc_key, name), {}),
                        .sparse_embedding => {},
                    }
                }
                if (producer.kind != .asset) continue;
                if (seed_records_allowed) {
                    const intent = @import("artifact_reprocess_intent.zig");
                    try metadata.put(a, try intent.keyAlloc(a, producer.doc_key, name), {});
                    try metadata.put(a, try intent.receiptKeyAlloc(a, producer.doc_key, name), {});
                }
                if (children.get(name)) |list| for (list.items) |child| {
                    const scope = preparedScope(producer.doc_key, child);
                    try unit_scopes.put(a, scope, {});
                    // An extraction seed publishes its unit-scoped chunks.
                    if (seed_documents != null) try allowed.put(a, scope, {});
                };
                try metadata.put(a, try S.assetStateKeyAlloc(a, producer.doc_key, name), {});
                // A seeded upstream output's local publication receipt binds
                // its downstream chunks and vectors.
                if (seed_records_allowed) try metadata.put(a, try @import("artifact_local_publication.zig").key(a, try internal_keys.artifactNamedPrefixAlloc(a, producer.doc_key, "asset", name)), {});
                try metadata.put(a, try internal_keys.documentUnitNavigationSummaryKeyAlloc(a, producer.doc_key, name), {});
                const block = try internal_keys.documentUnitNavigationBlockKeyAlloc(a, producer.doc_key, name, 0);
                try blocks.put(a, block[0 .. block.len - 4], {});
            }
            const Validator = struct {
                fn check(a2: Allocator, key: []const u8, deleting: bool, names: anytype, units: anytype, allow_unit_seeds: bool, meta: anytype, nav: anytype, external: *const std.StringHashMapUnmanaged(void), catalog: *const SeedCatalog) !void {
                    if (meta.contains(key) or (key.len >= 4 and nav.contains(key[0 .. key.len - 4]))) return;
                    const document = @import("artifact_publication_owner.zig").documentAlloc(a2, key) catch |err| if (err == error.OutOfMemory) return err else return error.InvalidBatchRequest;
                    defer a2.free(document);
                    const stream = (try internal_keys.artifactNameAlloc(a2, key)) orelse {
                        // An extraction owns its child records even when the
                        // child has no standalone producer template. Check
                        // only actual records against the existing scope set.
                        if (!allow_unit_seeds) return error.InvalidBatchRequest;
                        const body = seed_records.unitSeedName(key) orelse return error.InvalidBatchRequest;
                        const child = try internal_keys.decodeBodyView(body) orelse try internal_keys.decodeBodyAlloc(a2, body);
                        if (!units.contains(preparedScope(document, child))) return error.InvalidBatchRequest;
                        return;
                    };
                    defer a2.free(stream);
                    const scope = preparedScope(document, stream);
                    if (names.contains(scope) or (deleting and units.contains(scope))) return;
                    if (external.contains(document) and internal_keys.isAssetArtifactKey(key)) {
                        const entry = catalog.getEnrichment(.asset, stream) orelse return error.InvalidBatchRequest;
                        if (@import("catalog/enrichment_catalog.zig").externallyMaintained(entry.*)) return;
                    }
                    return error.InvalidBatchRequest;
                }
            };
            const allow_unit_seeds = seed_documents != null and packet.version == artifact_seeds.seed_effects_packet_version;
            for (packet.artifact_writes) |write| try Validator.check(a, write.key, false, allowed, unit_scopes, allow_unit_seeds, metadata, blocks, &external_documents, &plan.seed_catalog);
            for (packet.artifact_deletes) |key| try Validator.check(a, key, true, allowed, unit_scopes, allow_unit_seeds, metadata, blocks, &external_documents, &plan.seed_catalog);
        }

        pub fn restorePreparedEnrichments(a: Allocator, packet: execution_resources.PreparedEnrichments) !PrecomputedGeneratedBatch {
            var result = PrecomputedGeneratedBatch{ .pending_child_work = packet.pending_children };
            errdefer result.deinit(a);
            var writes = std.ArrayListUnmanaged(types.BatchWrite).empty;
            defer writes.deinit(a);
            errdefer for (writes.items) |write| {
                a.free(write.key);
                a.free(write.value);
            };
            for (packet.artifact_writes) |write| try @import("result_collectors.zig").appendArtifact(a, &writes, write.key, write.value);
            result.artifact_writes = try writes.toOwnedSlice(a);
            var deletes = std.ArrayListUnmanaged([]const u8).empty;
            defer deletes.deinit(a);
            errdefer for (deletes.items) |key| a.free(key);
            for (packet.artifact_deletes) |key| try appendOwnedKey(a, &deletes, key);
            result.artifact_delete_keys = try deletes.toOwnedSlice(a);
            var refs = std.ArrayListUnmanaged(enrichment_types.GeneratedEnrichmentRef).empty;
            defer refs.deinit(a);
            errdefer for (refs.items) |ref| enrichment_types.freeGeneratedRef(a, ref);
            for (packet.pending) |ref| try appendGeneratedEnrichmentRef(a, &refs, .{ .kind = ref.kind, .index_name = ref.index_name, .artifact_name = ref.artifact_name, .embedding_name = ref.embedding_name, .doc_key = ref.doc_key, .source_field = "" });
            result.generated_enrichment_refs = try refs.toOwnedSlice(a);
            var outcomes = std.ArrayListUnmanaged(PrecomputedCoverageOutcome).empty;
            defer outcomes.deinit(a);
            errdefer for (outcomes.items) |outcome| outcome.deinit(a);
            for (packet.coverage) |outcome| {
                const name = try a.dupe(u8, outcome.index_name);
                errdefer a.free(name);
                const doc = try a.dupe(u8, outcome.doc_key);
                errdefer a.free(doc);
                try outcomes.append(a, .{ .index_name = name, .doc_key = doc, .outcome = outcome.outcome });
            }
            result.coverage_outcomes = try outcomes.toOwnedSlice(a);
            var producers = std.ArrayListUnmanaged(execution_resources.PreparedProducer).empty;
            defer producers.deinit(a);
            errdefer for (producers.items) |producer| a.free(producer.doc_key);
            for (packet.producers) |producer| {
                const doc = try a.dupe(u8, producer.doc_key);
                errdefer a.free(doc);
                try producers.append(a, .{ .definition = producer.definition, .doc_key = doc, .revision = producer.revision });
            }
            result.prepared_producers = try producers.toOwnedSlice(a);
            return result;
        }

        pub fn prepareGeneratedEnrichments(
            self: anytype,
            alloc: Allocator,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
            requested_mode: GeneratedPrecomputeMode,
            opts: *const execution_resources.BatchExecutionOptions,
            preplanned: ?*const GeneratedBatchWritePlan,
            generated_memo: ?*GeneratedEmbeddingMemo,
        ) !PrecomputedGeneratedBatch {
            const force_generated_artifact_names = opts.force_generated_artifact_names;
            const selection = opts.extraction_selection.coverage();
            const capture_packet = opts.seed_plan != null or opts.seed_preparation != null or opts.preparation_capture != null;
            // A synchronous wait does not authorize a voter to run providers
            // inline. Local output would lack the ordered acceptance proof and
            // selected generation head needed by replay after a cold restart.
            // Keep explicit direct preparation and supplied seeds intact.
            const precompute_mode: GeneratedPrecomputeMode = if (requested_mode == .all and
                S.ownerField(self, "local_execution").*.artifact_publication_dispatcher != null)
                .none
            else
                requested_mode;
            if (generated_memo) |memo| if (memo.context) |context| try context.check();
            if (precompute_mode == .direct) _ = try @import("commit_requirements.zig").sourceBudget(req.writes, req.deletes);
            if (precompute_mode != .direct and preplanned == null and !S.ownerField(self, "core").*.hasGeneratedEnrichmentTargets()) {
                // Seeds name producer-backed outputs; with no generated targets
                // they match nothing and must not be dropped silently.
                for (extracted) |row| if (row.artifact_seeds_json) |json| {
                    var seeds = try artifact_seeds.Seeds.parse(alloc, json);
                    defer seeds.deinit();
                    if (artifact_seeds.hasSeedFields(seeds.parsed.value.object)) return error.UnknownArtifactSeed;
                };
                return .{};
            }
            if (preplanned) |plan| if (precompute_mode != .direct and plan.rows.len != req.writes.len) return error.InvalidArgument;
            var fallback_write_plan = if (preplanned == null)
                try S.ownerField(self, "core").*.index_manager.acquireWritePlanSnapshot()
            else
                null;
            defer if (fallback_write_plan) |*view| view.release();
            const pinned = if (preplanned) |plan| plan.catalog orelse return error.InvalidArgument else fallback_write_plan.?.plan();
            const seed_catalog = &pinned.seed_catalog;
            // Bind every prewarmed result to the target resolved before any
            // provider call. The same memo survives optimistic retries, while
            // epochs may advance during the preceding attempt.
            if (precompute_mode != .direct) if (preplanned) |plan| for (plan.rows) |row| {
                for (row.requests) |*request| {
                    if (request.kind != .dense_embedding and request.kind != .sparse_embedding) continue;
                    request.reprocess_generation = try embeddingTargetGeneration(self, alloc, request.*, force_generated_artifact_names);
                }
            };
            if (precompute_mode == .direct) {
                if (!@import("commit_requirements.zig").catalogSupported(pinned)) return error.UnsupportedCommitRequirement;
            }
            var fallback_memo = GeneratedEmbeddingMemo.init(alloc);
            defer fallback_memo.deinit();
            const preparation_memo = generated_memo orelse &fallback_memo;
            if (preparation_memo.context) |context| try context.check();
            // Legacy preparation retains its ordinary batching; direct gates
            // dispatch bounded windows and account effects between windows.
            if (precompute_mode != .direct) if (preplanned) |plan| if (generated_memo) |memo| {
                try prewarmGeneratedDenseMemo(self, req, extracted, precompute_mode, plan, memo, force_generated_artifact_names);
                try prewarmGeneratedSparseMemo(self, req, extracted, precompute_mode, plan, memo, force_generated_artifact_names);
            };

            var prepared_producers = std.ArrayListUnmanaged(execution_resources.PreparedProducer).empty;
            errdefer {
                for (prepared_producers.items) |request| alloc.free(request.doc_key);
                prepared_producers.deinit(alloc);
            }
            var versioned_documents: std.StringHashMapUnmanaged(void) = .empty;
            defer versioned_documents.deinit(alloc);
            var pending_child_work = false;
            var output_budget = if (precompute_mode == .direct)
                try @import("commit_requirements.zig").sourceBudget(req.writes, req.deletes)
            else
                @import("commit_requirements.zig").OutputBudget{};
            var artifact_writes = execution_resources.PreparedArtifactWrites{ .context = preparation_memo.context, .budget = if (precompute_mode == .direct) &output_budget else null };
            errdefer {
                for (artifact_writes.items) |write| {
                    alloc.free(@constCast(write.key));
                    alloc.free(@constCast(write.value));
                }
                artifact_writes.deinit(alloc);
            }
            var artifact_delete_keys = execution_resources.PreparedArtifactDeletes{ .budget = if (precompute_mode == .direct) &output_budget else null };
            errdefer {
                for (artifact_delete_keys.items) |key| alloc.free(@constCast(key));
                artifact_delete_keys.deinit(alloc);
            }
            var pending_deletes = PendingChunkDeleteIndex{};
            defer pending_deletes.deinit(alloc);
            var pending_writes = PendingArtifactWriteIndex{};
            defer pending_writes.deinit(alloc);
            var indexed_write_count: usize = 0;
            var documents = std.ArrayListUnmanaged(derived_types.DerivedDocument).empty;
            // ArrayList.items may be shorter than its backing allocation. Release
            // owned fields item-by-item, then let the list free its exact capacity.
            errdefer {
                for (documents.items) |doc| derived_types.deinitDerivedDocument(alloc, doc);
                documents.deinit(alloc);
            }
            var dense_embeddings = std.ArrayListUnmanaged(derived_types.DerivedDenseEmbeddingWrite).empty;
            errdefer {
                for (dense_embeddings.items) |embedding|
                    derived_types.deinitDerivedDenseEmbedding(alloc, embedding);
                dense_embeddings.deinit(alloc);
            }
            var sparse_embeddings = std.ArrayListUnmanaged(derived_types.DerivedSparseEmbeddingWrite).empty;
            errdefer {
                for (sparse_embeddings.items) |embedding|
                    derived_types.deinitDerivedSparseEmbedding(alloc, embedding);
                sparse_embeddings.deinit(alloc);
            }
            var planned = std.ArrayListUnmanaged(enrichment_types.GeneratedEnrichmentRef).empty;
            errdefer {
                for (planned.items) |request| enrichment_types.freeGeneratedRef(alloc, request);
                planned.deinit(alloc);
            }
            var coverage_outcomes = std.ArrayListUnmanaged(PrecomputedCoverageOutcome).empty;
            errdefer {
                for (coverage_outcomes.items) |outcome| outcome.deinit(alloc);
                coverage_outcomes.deinit(alloc);
            }
            var seed_outcomes = SeedOutcomes{ .alloc = alloc };
            defer seed_outcomes.names.deinit(alloc);
            errdefer {
                for (seed_outcomes.entries.items) |entry| {
                    alloc.free(entry.key);
                    alloc.free(entry.name);
                }
                seed_outcomes.entries.deinit(alloc);
            }
            var coverage_candidates = std.ArrayListUnmanaged(PrecomputedCoverageCandidate).empty;
            defer {
                for (coverage_candidates.items) |candidate| candidate.deinit(alloc);
                coverage_candidates.deinit(alloc);
            }
            var deferred_asset_producer_items = std.ArrayListUnmanaged(PrecomputeAssetProducerBatchItem).empty;
            defer {
                clearPrecomputeAssetProducerBatchItems(alloc, &deferred_asset_producer_items);
                deferred_asset_producer_items.deinit(alloc);
            }

            var window_end: usize = 0;
            var window_start: usize = 0;
            var owned_window_plan: ?GeneratedBatchWritePlan = null;
            defer if (owned_window_plan) |*plan| plan.deinit();
            for (req.writes, 0..) |_, i| {
                if (preparation_memo.context) |context| try context.check();
                if (precompute_mode == .direct and i == window_end) {
                    flushPrecomputeAssetProducerBatch(alloc, self, &deferred_asset_producer_items, &artifact_writes, &documents, &coverage_outcomes) catch |err| {
                        if (err == error.InferenceResultTooLarge) return error.CommitRequirementTooLarge;
                        return err;
                    };
                    try output_budget.checkpoint(artifact_writes.items, artifact_delete_keys.items);
                    if (owned_window_plan) |*plan| plan.deinit();
                    owned_window_plan = null;
                    window_start = i;
                    window_end = @import("commit_requirements.zig").windowEnd(req.writes, i);
                    var window_req = req;
                    window_req.writes = req.writes[i..window_end];
                    owned_window_plan = try planGeneratedWindow(alloc, window_req, extracted[i..window_end], pinned, &output_budget, preparation_memo.context);
                    const window_plan = &owned_window_plan.?;
                    // Pin target generations once, after accounting the window
                    // and before any provider dispatch or memo prewarming.
                    for (window_plan.rows) |row| for (row.requests) |*request| {
                        if (preparation_memo.context) |context| try context.check();
                        if (request.kind == .dense_embedding or request.kind == .sparse_embedding)
                            request.reprocess_generation = try embeddingTargetGeneration(self, alloc, request.*, force_generated_artifact_names);
                    };
                    try prewarmGeneratedDenseMemo(self, window_req, extracted[i..window_end], precompute_mode, window_plan, preparation_memo, force_generated_artifact_names);
                    try prewarmGeneratedSparseMemo(self, window_req, extracted[i..window_end], precompute_mode, window_plan, preparation_memo, force_generated_artifact_names);
                }
                if (!extracted[i].hasDocument()) {
                    if (precompute_mode == .direct and i + 1 == window_end)
                        flushPrecomputeAssetProducerBatch(alloc, self, &deferred_asset_producer_items, &artifact_writes, &documents, &coverage_outcomes) catch |err| {
                            if (precompute_mode == .direct and err == error.InferenceResultTooLarge) return error.CommitRequirementTooLarge;
                            return err;
                        };
                    continue;
                }
                var owned_row_plan: ?GeneratedBatchWritePlan = null;
                defer if (owned_row_plan) |*plan| plan.deinit();
                const generated_templates = if (precompute_mode == .direct)
                    owned_window_plan.?.rows[i - window_start].requests
                else if (preplanned) |plan|
                    plan.rows[i].requests
                else blk: {
                    owned_row_plan = try planGeneratedEnrichmentsForRows(
                        alloc,
                        .{ .writes = req.writes[i .. i + 1] },
                        extracted[i .. i + 1],
                        pinned,
                    );
                    break :blk owned_row_plan.?.rows[0].requests;
                };
                // Externally maintained assets have no producer request; their
                // seeds are written here, unconditionally.
                seed_outcomes.names.clearRetainingCapacity();
                try applyExternalAssetSeeds(alloc, self, seed_catalog, req.writes[i].key, &extracted[i], &artifact_writes, &artifact_delete_keys, &seed_outcomes);
                if (generated_templates.len == 0) {
                    if (extracted[i].artifact_seeds_json) |json| {
                        var seeds = try artifact_seeds.Seeds.parse(alloc, json);
                        defer seeds.deinit();
                        try requireEverySeedMatchesRequest(alloc, seed_catalog, &seeds, &.{});
                    }
                    continue;
                }
                const privacy_protected = for (generated_templates) |template| {
                    if (@import("../../privacy/document.zig").isProtectedArtifactName(template.artifact_name)) break true;
                } else false;
                if (privacy_protected and (extracted[i].dense_embeddings.len != 0 or extracted[i].sparse_embeddings.len != 0)) return error.PrivacyExternalVectorsUnsupported;
                const generated = try alloc.dupe(enrichment_types.GeneratedEnrichmentRequest, generated_templates);
                defer alloc.free(generated);
                for (generated) |*request| {
                    if (request.kind != .dense_embedding and request.kind != .sparse_embedding) continue;
                    const intent = @import("artifact_reprocess_intent.zig");
                    const key = try intent.embeddingKeyAlloc(alloc, request.doc_key, requestEmbeddingName(request.*));
                    defer alloc.free(key);
                    if (precompute_mode != .direct and preplanned == null) request.reprocess_generation = try embeddingTargetGeneration(self, alloc, request.*, force_generated_artifact_names);
                    if (containsName(force_generated_artifact_names, requestEmbeddingName(request.*))) {
                        const encoded = intent.encode(request.producer_json, request.reprocess_generation);
                        const owned_key = try alloc.dupe(u8, key);
                        errdefer alloc.free(owned_key);
                        const value = try alloc.dupe(u8, &encoded);
                        errdefer alloc.free(value);
                        try artifact_writes.append(alloc, .{ .key = owned_key, .value = value });
                    }
                }

                var chunk_cache = std.ArrayListUnmanaged(ChunkCacheEntry).empty;
                defer {
                    for (chunk_cache.items) |entry| {
                        alloc.free(entry.key);
                        chunker_mod.freeChunks(alloc, entry.chunks);
                    }
                    chunk_cache.deinit(alloc);
                }
                // Artifact seeds accepted in place of this row's producers:
                // explicit `_artifacts`/`_chunks` seeds win over enrichment
                // field mappings (`seed: {field, ...}`) for the same output.
                var row_seeds: ?artifact_seeds.Seeds = if (extracted[i].artifact_seeds_json) |json| try artifact_seeds.Seeds.parse(alloc, json) else null;
                defer if (row_seeds) |*seeds| seeds.deinit();
                if (row_seeds) |*seeds| try requireEverySeedMatchesRequest(alloc, seed_catalog, seeds, generated);
                const row_policy: artifact_seeds.ConflictPolicy = if (row_seeds) |*seeds| seeds.conflictPolicy() else .keep;
                var mapping_arena = std.heap.ArenaAllocator.init(alloc);
                defer mapping_arena.deinit();
                var mapped_document: ?std.json.Value = null;
                const request_seeds = try alloc.alloc(?artifact_seeds.Entry, generated.len);
                defer alloc.free(request_seeds);
                const request_seed_mapped = try alloc.alloc(bool, generated.len);
                defer alloc.free(request_seed_mapped);
                @memset(request_seed_mapped, false);
                // Mapped outputs waiting for their seed (`on_missing: pending`).
                const request_pending = try alloc.alloc(bool, generated.len);
                defer alloc.free(request_pending);
                @memset(request_pending, false);
                // Each outcome of this row reports whether its seed was
                // explicit or came from the enrichment's field mapping.
                defer seed_outcomes.markMappings(generated, request_seed_mapped);
                var seeded_row = row_seeds != null;
                // Seeded collections above the synchronous bound publish on
                // replay: their chunk requests and chunk consumers defer.
                var staged_chunk_names = std.ArrayListUnmanaged([]const u8).empty;
                defer staged_chunk_names.deinit(alloc);
                for (generated, request_seeds, request_seed_mapped, request_pending) |request, *slot, *mapped, *pending| {
                    slot.* = if (row_seeds) |*seeds| try requestSeed(seeds, request) else null;
                    if (slot.* == null and request.seed_mapping_json.len != 0) {
                        if (mapped_document == null) mapped_document = try std.json.parseFromSliceLeaky(std.json.Value, mapping_arena.allocator(), (try extracted[i].logicalJson()).?, .{ .parse_numbers = false });
                        slot.* = try mappedSeed(mapping_arena.allocator(), request, mapped_document.?);
                        mapped.* = true;
                        pending.* = slot.* == null and try artifact_seeds.mappingWaitsForSeed(mapping_arena.allocator(), request.seed_mapping_json);
                        if (slot.* == null and !pending.*) mapped.* = false;
                    }
                    if (slot.* != null or pending.*) seeded_row = true;
                }
                if (row_seeds) |*seeds| try requireUnitChunkSeedsBound(alloc, seed_catalog, seeds, generated, request_seeds);
                // Seeded chunks become this revision's chunker output before
                // any chunk record, text or inline-embedding consumer runs.
                if (seeded_row) for (generated) |request| {
                    const consumes_chunks = request.kind == .chunk_text or (request.kind == .dense_embedding and request.input_kind == .inline_chunks);
                    if (!consumes_chunks) continue;
                    // Chunks of an upstream output bind to that output, which
                    // is prepared in order below.
                    if (request.upstream_artifact_name.len != 0) continue;
                    const source = (if (request.source_template.len > 0) try extracted[i].logicalJson() else try extracted[i].logicalJsonForField(request.source_field)).?;
                    if (chunkSeedDeleted(generated, request_seeds, requestArtifactName(request))) {
                        // A dropped collection is chunked again in this write.
                        try installGeneratedChunks(alloc, self, source, request, &chunk_cache, &artifact_delete_keys);
                        continue;
                    }
                    const explicit_chunks: ?[]const std.json.Value = if (row_seeds) |*seeds| if (seeds.chunks(requestArtifactName(request))) |explicit| switch (explicit) {
                        .chunks => |items| items,
                        .delete, .artifact => null,
                    } else null else null;
                    const entry = explicit_chunks orelse chunkSeedFor(generated, request_seeds, requestArtifactName(request)) orelse continue;
                    try requireSeedableRequest(request);
                    if (try installSeededChunks(alloc, self, source, request, entry, &chunk_cache, &artifact_writes) == .staged)
                        try staged_chunk_names.append(alloc, requestArtifactName(request));
                };
                var inline_embedding_cleanup = InlineChunkEmbeddingCleanup{};
                defer inline_embedding_cleanup.deinit(alloc);

                // Preserve bounded producer concurrency without dispatching an
                // excluded producer as a side effect of constructing the DAG.
                var direct_execution_requests = std.ArrayListUnmanaged(enrichment_types.GeneratedEnrichmentRequest).empty;
                defer direct_execution_requests.deinit(alloc);
                // Seeded requests never dispatch a producer, so they are never
                // part of the concurrent precommit execution set.
                const filter_execution = precompute_mode == .direct or seeded_row;
                var required_producers = prepared_producers.items.len;
                if (filter_execution) for (generated, request_seeds, request_pending) |request, request_seed, pending| {
                    if (precompute_mode == .direct) {
                        if (!try shouldPrecomputeGeneratedRequest(self, .direct, request)) {
                            if (request_seed != null) return error.ArtifactSeedNotAccepted;
                            continue;
                        }
                        if (pending) return error.CommitRequirementFailed;
                        required_producers += 1;
                    }
                    if (request_seed == null and !pending) try direct_execution_requests.append(alloc, request);
                };
                const execution_requests = if (filter_execution) direct_execution_requests.items else generated;
                var unseeded_index: usize = 0;
                var direct_execution_index: usize = 0;
                const controlled_asset = preparation_memo.context != null and for (execution_requests) |request| {
                    if (request.kind == .asset) break true;
                } else false;
                const document_execution: ?*enrichment_runtime_mod.PrecommitDocumentExecution = if (S.ownerField(self, "enrichment_runtime").*) |runtime|
                    if (precompute_mode != .none and (controlled_asset or enrichment_runtime_mod.PrecommitDocumentExecution.useful(execution_requests))) try enrichment_runtime_mod.PrecommitDocumentExecution.createWithContext(runtime, execution_requests, (try extracted[i].logicalJson()).?, preparation_memo.context) else null
                else
                    null;
                defer if (document_execution) |execution| execution.destroy();
                for (generated, 0..) |request, request_index| {
                    const force_asset = request.kind == .asset and containsName(force_generated_artifact_names, requestArtifactName(request));
                    // Media receipts and vector labels consume a committed
                    // chunk set. The foreground asset overlay only contains
                    // scalar upstream values and would otherwise retire them.
                    const upstream = request.upstream_artifact_name;
                    const reads_inventory = precompute_mode == .all and request.kind == .asset and upstream.len != 0 and
                        (pinned.local_coverage.label_inputs.contains(upstream) or pinned.local_coverage.needsInventory(upstream));
                    // A synchronous replacement cannot verify the previous PDF publication
                    // or replay human repairs. Let the ordered collector own these producers.
                    const retained = request.kind == .asset and try @import("artifact_inventory.zig").Catalogs.requiresRetainedReplay(alloc, request.producer_json);
                    if (retained and precompute_mode == .direct) return error.CommitRequirementFailed;
                    const precompute = !retained and !reads_inventory and try shouldPrecomputeGeneratedRequest(self, precompute_mode, request);
                    var reprocess_snapshot: @import("enrichment/document_extraction_completion.zig").Snapshot = .{};
                    var force_extraction = false;
                    const only_incomplete_assets = selection == .incomplete or selection == .needs_review or selection == .page_digests or selection == .previous_model;
                    if (force_asset and (selection != .all or !precompute)) {
                        // Generic asset bodies are not document manifests.
                        // Classify first, so forcing them never reads a second
                        // potentially large output merely to inspect coverage.
                        var producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(alloc, request.producer_json);
                        defer producer.deinit(alloc);
                        force_extraction = producer.type == .document_extraction;
                        if (only_incomplete_assets and !force_extraction) return error.InvalidArgument;
                        if (force_extraction) {
                            const key = try internal_keys.artifactNamedPrefixAlloc(alloc, request.doc_key, "asset", requestArtifactName(request));
                            defer alloc.free(key);
                            // Read the mirrored root and publication slot together. A
                            // pending review owns the same next generation as a replay.
                            const store = S.ownerField(self, "core").*.store;
                            var read = if (retained) try store.beginReadTxnWithBlockCacheAdmission(.transient) else try store.beginProbeTxn();
                            defer read.abort();
                            const manifest = read.get(key) catch |err| if (err == error.NotFound) null else return err;
                            if (manifest) |raw| reprocess_snapshot = try @import("enrichment/document_extraction_completion.zig").snapshot(alloc, raw);
                            if (retained) try @import("artifact_seed_chunks.zig").checkPublicationSlot(alloc, &read, request.doc_key, requestArtifactName(request), request.producer_json, reprocess_snapshot.generation, null, 0);
                            if (selection == .previous_model) {
                                if (manifest == null) continue;
                                if (reprocess_snapshot.pdf_sha256 == null) return error.OcrResumeRequiresFullReprocess;
                            } else if (selection == .page_digests) {
                                if (!reprocess_snapshot.canRepairDigests()) return error.OcrResumeRequiresFullReprocess;
                            } else if (selection == .needs_review) {
                                if (reprocess_snapshot.review_pages == 0 or reprocess_snapshot.quality.selected(selection.needs_review) == 0) continue;
                                if (!reprocess_snapshot.complete() or reprocess_snapshot.pdf_sha256 == null or (reprocess_snapshot.retained_ocr orelse 0) < reprocess_snapshot.review_pages) return error.OcrResumeRequiresFullReprocess;
                            } else if (only_incomplete_assets and reprocess_snapshot.complete()) continue;
                        }
                    }
                    const seed = request_seeds[request_index];
                    if (stagedChunkConsumer(request, staged_chunk_names.items)) |chunk_name| {
                        // Vectors of these chunks bind to rows this write does
                        // not prepare: the write records them for the replay
                        // that publishes the chunks.
                        if (seed) |entry| if (request.kind != .chunk_text) {
                            const items = chunkSeedFor(generated, request_seeds, chunk_name) orelse return error.ArtifactSeedNotAccepted;
                            const result = try recordStagedSeededChunkVectors(alloc, self, request, chunk_name, items, entry, &artifact_writes, &artifact_delete_keys);
                            try seed_outcomes.add(request, result);
                        };
                        if (request.kind == .chunk_text) try seed_outcomes.add(request, .{ .outcome = .accepted });
                        try appendGeneratedEnrichmentRef(alloc, &planned, request);
                        continue;
                    }
                    // Waiting for its seed: nothing runs or is scheduled.
                    if (request_pending[request_index]) {
                        try seed_outcomes.add(request, .{ .outcome = .pending });
                        continue;
                    }
                    // Planning a seeded document also names what it will generate.
                    if (seeded_row and seed == null) try seed_outcomes.add(request, .{ .outcome = .missing });
                    const execution_position = unseeded_index;
                    if (seed == null) unseeded_index += 1;
                    if (seed) |entry| {
                        try requireSeedableRequest(request);
                        if ((request.kind == .dense_embedding or request.kind == .sparse_embedding) and request.upstream_artifact_name.len != 0 and try upstreamIsDocumentExtraction(alloc, seed_catalog, request.upstream_artifact_name)) {
                            // Vectors of extraction unit chunks are accepted
                            // by the extraction seeded in this write; only
                            // an explicit seed reaches it.
                            const explicit = if (row_seeds) |*seeds| seeds.artifact(requestEmbeddingName(request)) != null else false;
                            if (!explicit) return error.ArtifactSeedNotAccepted;
                            try appendGeneratedEnrichmentRef(alloc, &planned, request);
                            continue;
                        }
                        if (entry == .delete and (((request.kind == .dense_embedding or request.kind == .sparse_embedding) and request.input_kind != .document) or request.kind == .chunk_text)) {
                            // Chunk-derived vectors live beneath each chunk
                            // and keep their index entries, and a chunk
                            // collection was chunked again above: both are
                            // regenerated below, in this write, without reuse.
                            if (request.upstream_artifact_name.len != 0) return error.ArtifactSeedNotAccepted;
                            try seed_outcomes.add(request, .{ .outcome = .deleted });
                        } else if (entry == .delete) {
                            // Drop the accepted output so its producer
                            // regenerates through ordinary replay.
                            try appendSeedDeleteKeys(alloc, request, &artifact_delete_keys);
                            try seed_outcomes.add(request, .{ .outcome = .deleted });
                            try appendGeneratedEnrichmentRef(alloc, &planned, request);
                            continue;
                        }
                    }
                    // Page reuse runs in replay. Even synchronous repair must
                    // use that path when a full rerun could lose successful OCR.
                    // Model selection can target a failed page or a caption even
                    // when the manifest records zero retained OCR successes.
                    // Only the replay worker understands the per-page binding.
                    const preserve_pages = force_extraction and selection != .all and (selection == .previous_model or selection == .page_digests or (reprocess_snapshot.retained_ocr orelse 1) != 0);
                    if (seed == null and (!precompute or preserve_pages)) {
                        if (preserve_pages and S.ownerField(self, "enrichment_runtime").* == null) return error.OcrResumeRequiresFullReprocess;
                        if (force_extraction) try appendExtractionReprocessIntent(alloc, request, reprocess_snapshot.generation, opts.extraction_selection, &artifact_writes);
                        try appendGeneratedEnrichmentRef(alloc, &planned, request);
                        continue;
                    }

                    if (seed == null) {
                        if (document_execution) |execution| execution.select(if (precompute_mode == .direct) direct_execution_index else if (filter_execution) execution_position else request_index);
                        direct_execution_index += 1;
                    }

                    // Templates may inspect arbitrary root data; document extraction
                    // also consumes configured source-metadata fields. Plain field
                    // consumers render only their requested ordinal, never a vector
                    // or JSON payload belonging to another consumer.
                    const cleaned = (if (request.source_template.len > 0 or request.kind == .asset)
                        try extracted[i].logicalJson()
                    else
                        try extracted[i].logicalJsonForField(request.source_field)).?;

                    switch (request.kind) {
                        .asset => {
                            // Synchronous asset production settles graph/full_text
                            // consumer coverage in the same commit. Classification is
                            // by THIS request's artifact key (a mid-batch producer
                            // flush may append other requests' writes): its write is
                            // produced, its delete alone is intentional no-output,
                            // and a deferred prompt producer touches neither here —
                            // it settles in the batch flush below or through replay.
                            const extraction = if (seed != null) extraction: {
                                var producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(alloc, request.producer_json);
                                defer producer.deinit(alloc);
                                break :extraction producer.type == .document_extraction;
                            } else false;
                            if (seed != null and !extraction) {
                                try seed_outcomes.add(request, try computeSeededAssetRequestDerived(alloc, self, cleaned, request, seed.?.artifact.value, &artifact_writes, &artifact_delete_keys, &documents, &coverage_outcomes, row_policy, seed.?.artifact.source, capture_packet));
                            } else {
                                // Document extraction seeds run the native text
                                // route in place of fetching and OCR.
                                var extraction_result: artifact_seeds.Result = .{ .outcome = .accepted };
                                // Rich seeds carry the units themselves; the
                                // canonical value is their identity.
                                const extraction_units: []artifact_seeds.ExtractionUnit = if (seed) |entry| try artifact_seeds.decodeExtractionUnitsAlloc(alloc, entry.artifact.value) else &.{};
                                defer artifact_seeds.freeExtractionUnits(alloc, extraction_units);
                                const partial = if (seed) |entry| artifact_seeds.extractionSeedPartial(entry.artifact.value) else false;
                                const repair = if (seed) |entry| try artifact_seeds.extractionRepair(entry.artifact.value) else null;
                                // Both records leave the required extraction to replay.
                                // Do not count a deferred request as a prepared producer.
                                if (precompute_mode == .direct and (partial or repair != null)) return error.CommitRequirementFailed;
                                const extraction_identity: ?[]u8 = if (extraction_units.len > 0) try std.json.Stringify.valueAlloc(alloc, seed.?.artifact.value, .{}) else null;
                                defer if (extraction_identity) |bytes| alloc.free(bytes);
                                var unit_vector_results = std.StringArrayHashMapUnmanaged(artifact_seeds.Result).empty;
                                defer {
                                    for (unit_vector_results.keys()) |name| alloc.free(name);
                                    unit_vector_results.deinit(alloc);
                                }
                                if (repair != null) {
                                    if (versioned_documents.count() == 0) {
                                        for (req.predicates) |predicate| try versioned_documents.put(alloc, predicate.key, {});
                                    }
                                    if (!versioned_documents.contains(request.doc_key)) return error.ArtifactSeedSourceBindingRequired;
                                }
                                var extraction_deferred = false;
                                const extraction_seed: ?S.ExtractionSeed = if (seed) |entry| .{
                                    .partial = partial,
                                    .repair = repair,
                                    .retained_replay = retained,
                                    .deferred = &extraction_deferred,
                                    .text = extraction_identity orelse try artifact_seeds.assetText(entry.artifact.value),
                                    .units = extraction_units,
                                    .chunk_seeds = if (row_seeds) |*seeds| seeds else null,
                                    .unit_vector_results = &unit_vector_results,
                                    .source = entry.artifact.source,
                                    .policy = row_policy,
                                    .result = &extraction_result,
                                } else null;
                                var invocation_request = request;
                                if (only_incomplete_assets and force_asset) invocation_request.reprocess_generation = try std.math.add(u64, reprocess_snapshot.generation, 1);
                                computeAssetRequestDerived(
                                    alloc,
                                    self,
                                    cleaned,
                                    invocation_request,
                                    &artifact_writes,
                                    &artifact_delete_keys,
                                    &documents,
                                    &dense_embeddings,
                                    &sparse_embeddings,
                                    &deferred_asset_producer_items,
                                    containsName(force_generated_artifact_names, requestArtifactName(request)),
                                    document_execution,
                                    &coverage_outcomes,
                                    preparation_memo,
                                    precompute_mode,
                                    &pending_child_work,
                                    extraction_seed,
                                ) catch |err| {
                                    if (precompute_mode == .direct and err == error.InferenceResultTooLarge) return error.CommitRequirementTooLarge;
                                    return err;
                                };
                                if (extraction_seed != null) try seed_outcomes.add(request, extraction_result);
                                for (unit_vector_results.keys(), unit_vector_results.values()) |name, result| _ = try seed_outcomes.addNamed(request.doc_key, name, result);
                                // A partial extraction seed is extracted on replay.
                                if (extraction_deferred) {
                                    if (repair) |target| try appendExtractionReprocessIntent(alloc, request, target.generation, .all, &artifact_writes);
                                    try appendGeneratedEnrichmentRef(alloc, &planned, request);
                                }
                            }
                        },
                        .chunk_text => {
                            // The seeded set becomes this revision's chunks
                            // and is kept for this input (`artifact_seed_chunks`).
                            if (seed != null and seed.? != .delete) try seed_outcomes.add(request, .{ .outcome = .accepted });
                            if (seed != null and request.upstream_artifact_name.len != 0 and try upstreamIsDocumentExtraction(alloc, seed_catalog, request.upstream_artifact_name)) {
                                // Unit-scoped chunks of a document extraction
                                // are accepted by that extraction, which must
                                // be seeded in this same write.
                                if (seed.? != .chunks or !assetSeededInWrite(generated, request_seeds, request.upstream_artifact_name)) return error.ArtifactSeedNotAccepted;
                                try appendGeneratedEnrichmentRef(alloc, &planned, request);
                                continue;
                            }
                            // Chunks of an upstream output bind to the output
                            // prepared earlier in this write.
                            var upstream_document: ?[]u8 = null;
                            defer if (upstream_document) |document| alloc.free(document);
                            if (seed != null and request.upstream_artifact_name.len != 0) {
                                const items = switch (seed.?) {
                                    .chunks => |items| items,
                                    .delete, .artifact => return error.ArtifactSeedNotAccepted,
                                };
                                const document = try upstreamChunkDocumentAlloc(alloc, seed_catalog, request, &artifact_writes);
                                upstream_document = document;
                                if (try installSeededChunks(alloc, self, document, request, items, &chunk_cache, &artifact_writes) == .staged) {
                                    if (builtin.is_test and test_fail_staged_chunk_schedule) return error.OutOfMemory;
                                    try staged_chunk_names.append(alloc, requestArtifactName(request));
                                    try appendGeneratedEnrichmentRef(alloc, &planned, request);
                                    continue;
                                }
                            }
                            const writes_before = artifact_writes.items.len;
                            const docs_before = documents.items.len;
                            const deletes_before = artifact_delete_keys.items.len;
                            try computeChunkRequestDerived(
                                alloc,
                                self,
                                upstream_document orelse cleaned,
                                request,
                                pinned.local_coverage.needsInventory(requestArtifactName(request)),
                                &pending_deletes,
                                &artifact_writes,
                                &artifact_delete_keys,
                                &documents,
                                &chunk_cache,
                            );
                            // Chunk ids vary; within this request's appended slice
                            // only its own chunk rows can carry the doc's chunk-kind
                            // prefix, so that prefix classifies exactly.
                            const chunk_prefix = try internal_keys.artifactTypePrefixAlloc(alloc, request.doc_key, "chunk");
                            defer alloc.free(chunk_prefix);
                            if (sliceContainsWriteKeyPrefix(artifact_writes.items[writes_before..], chunk_prefix) or
                                sliceContainsDocKeyPrefix(documents.items[docs_before..], chunk_prefix))
                            {
                                try appendPrecomputedArtifactCoverageOutcomes(self, alloc, &coverage_outcomes, request, .produced);
                            } else if (sliceContainsKeyPrefix(artifact_delete_keys.items[deletes_before..], chunk_prefix)) {
                                try appendPrecomputedArtifactCoverageOutcomes(self, alloc, &coverage_outcomes, request, .skipped);
                            }
                        },
                        .dense_embedding => {
                            try pending_deletes.extend(alloc, artifact_delete_keys.items);
                            try indexPendingArtifactWrites(alloc, &pending_writes, artifact_writes.items, &indexed_write_count);
                            const before = dense_embeddings.items.len;
                            const reuse_unchanged = !containsName(force_generated_artifact_names, requestArtifactName(request)) and !containsName(force_generated_artifact_names, requestEmbeddingName(request));
                            if (seed != null and seed.? == .delete) {
                                // A dropped chunk-derived output is embedded
                                // again now; with no embedder the write fails
                                // visibly rather than keep the seeded vectors.
                                computeDenseRequestDerived(alloc, self, cleaned, request, &artifact_writes, &pending_deletes.keys, &dense_embeddings, &chunk_cache, preparation_memo, &pending_writes, false) catch |err| switch (err) {
                                    error.MissingDenseEmbedder => return error.ArtifactSeedNotAccepted,
                                    else => return err,
                                };
                            } else if (seed) |entry| {
                                const result = if (request.input_kind == .document)
                                    try computeSeededDenseRequestDerived(alloc, self, cleaned, request, entry.artifact.value, &artifact_writes, &dense_embeddings, preparation_memo, row_policy, entry.artifact.source)
                                else
                                    try computeSeededDenseChunkRequestDerived(alloc, self, cleaned, request, entry.artifact.value, &artifact_writes, &dense_embeddings, &chunk_cache, preparation_memo, row_policy, entry.artifact.source);
                                try seed_outcomes.add(request, result);
                            } else computeDenseRequestDerived(alloc, self, cleaned, request, &artifact_writes, &pending_deletes.keys, &dense_embeddings, &chunk_cache, preparation_memo, &pending_writes, reuse_unchanged) catch |err| switch (err) {
                                error.MissingDenseEmbedder => {
                                    if (precompute_mode == .direct) return error.CommitRequirementUnavailable;
                                    try appendGeneratedEnrichmentRef(alloc, &planned, request);
                                    continue;
                                },
                                else => return err,
                            };
                            try appendStalePrecomputedChunkEmbeddingDeletes(alloc, self, cleaned, request, &chunk_cache, &pending_writes, pending_deletes.forDoc(request.doc_key), &artifact_delete_keys, &inline_embedding_cleanup);
                            try appendPrecomputedCoverageCandidate(
                                alloc,
                                &coverage_candidates,
                                request,
                                dense_embeddings.items.len > before,
                            );
                        },
                        .sparse_embedding => {
                            try pending_deletes.extend(alloc, artifact_delete_keys.items);
                            try indexPendingArtifactWrites(alloc, &pending_writes, artifact_writes.items, &indexed_write_count);
                            const before = sparse_embeddings.items.len;
                            const reuse_unchanged = !containsName(force_generated_artifact_names, requestArtifactName(request)) and !containsName(force_generated_artifact_names, requestEmbeddingName(request));
                            if (seed != null and seed.? == .delete) {
                                // A dropped chunk-derived output is embedded
                                // again now; with no embedder the write fails
                                // visibly rather than keep the seeded vectors.
                                computeSparseRequestDerived(alloc, self, cleaned, request, &artifact_writes, &pending_deletes.keys, &sparse_embeddings, &chunk_cache, preparation_memo, &pending_writes, false) catch |err| switch (err) {
                                    error.MissingSparseEmbedder => return error.ArtifactSeedNotAccepted,
                                    else => return err,
                                };
                            } else if (seed) |entry| {
                                const result = if (request.input_kind == .document)
                                    try computeSeededSparseRequestDerived(alloc, self, cleaned, request, entry.artifact.value, &artifact_writes, &sparse_embeddings, preparation_memo, row_policy, entry.artifact.source)
                                else
                                    try computeSeededSparseChunkRequestDerived(alloc, self, cleaned, request, entry.artifact.value, &artifact_writes, &sparse_embeddings, &chunk_cache, preparation_memo, row_policy, entry.artifact.source);
                                try seed_outcomes.add(request, result);
                            } else computeSparseRequestDerived(alloc, self, cleaned, request, &artifact_writes, &pending_deletes.keys, &sparse_embeddings, &chunk_cache, preparation_memo, &pending_writes, reuse_unchanged) catch |err| switch (err) {
                                error.MissingSparseEmbedder => {
                                    if (precompute_mode == .direct) return error.CommitRequirementUnavailable;
                                    try appendGeneratedEnrichmentRef(alloc, &planned, request);
                                    continue;
                                },
                                else => return err,
                            };
                            try appendStalePrecomputedChunkEmbeddingDeletes(alloc, self, cleaned, request, &chunk_cache, &pending_writes, pending_deletes.forDoc(request.doc_key), &artifact_delete_keys, &inline_embedding_cleanup);
                            try appendPrecomputedCoverageCandidate(
                                alloc,
                                &coverage_candidates,
                                request,
                                sparse_embeddings.items.len > before,
                            );
                        },
                    }
                    if (precompute_mode == .direct) {
                        const revision = switch (request.kind) {
                            .dense_embedding => if (preparation_memo.generations.get(requestEmbeddingName(request))) |generation| generation.revision else null,
                            .sparse_embedding => if (preparation_memo.sparse_generations.get(requestEmbeddingName(request))) |generation| generation.revision else null,
                            else => null,
                        };
                        const document = try alloc.dupe(u8, request.doc_key);
                        prepared_producers.append(alloc, .{ .definition = @import("artifact_producer_input.zig").definitionDigest(request), .doc_key = document, .revision = revision }) catch |err| {
                            alloc.free(document);
                            return err;
                        };
                        try output_budget.checkpoint(artifact_writes.items, artifact_delete_keys.items);
                    }
                }
                // A staged collection or a dropped seed may leave production
                // to replay. Never acknowledge a direct requirement with an
                // incomplete producer set that a replica would reject.
                if (precompute_mode == .direct and prepared_producers.items.len != required_producers)
                    return error.CommitRequirementFailed;
                try inline_embedding_cleanup.flush(alloc, self, req.writes[i].key, &artifact_delete_keys);
                if (precompute_mode == .direct and i + 1 == window_end) {
                    flushPrecomputeAssetProducerBatch(alloc, self, &deferred_asset_producer_items, &artifact_writes, &documents, &coverage_outcomes) catch |err| {
                        if (precompute_mode == .direct and err == error.InferenceResultTooLarge) return error.CommitRequirementTooLarge;
                        return err;
                    };
                    try output_budget.checkpoint(artifact_writes.items, artifact_delete_keys.items);
                }
            }

            flushPrecomputeAssetProducerBatch(alloc, self, &deferred_asset_producer_items, &artifact_writes, &documents, &coverage_outcomes) catch |err| {
                if (precompute_mode == .direct and err == error.InferenceResultTooLarge) return error.CommitRequirementTooLarge;
                return err;
            };

            // Resolve coverage only after every deferred producer has contributed its
            // manifest. This keeps terminal outcomes in the same primary commit while
            // preserving genuinely unresolved requests for replay.
            for (coverage_candidates.items) |candidate| {
                // A terminal no-output document revision retires this producer's
                // previous artifact in the same commit as its coverage outcome.
                // Ordinary replacements retain their member identity, and unresolved
                // or chunk-source work must not be treated as an absent embedding.
                if (!candidate.produced and candidate.request.input_kind == .document and
                    (try precomputedEmbeddingCoverageOutcome(self, alloc, candidate.request, artifact_writes.items, false)) == .skipped)
                {
                    const key = try embeddingArtifactKeyForBaseAlloc(alloc, candidate.request.doc_key, requestEmbeddingName(candidate.request));
                    errdefer alloc.free(key);
                    try artifact_delete_keys.append(alloc, key);
                }
                if (!try appendPrecomputedEmbeddingCoverageOutcomes(
                    self,
                    alloc,
                    &coverage_outcomes,
                    candidate.request,
                    artifact_writes.items,
                    candidate.produced,
                )) try appendGeneratedEnrichmentRef(alloc, &planned, candidate.request);
            }

            if (S.ownerField(self, "enrichment_runtime").*) |runtime|
                try preparation_memo.validateRevisions(runtime.config.dense_embedder, runtime.config.sparse_embedder);

            var result = PrecomputedGeneratedBatch{ .pending_child_work = pending_child_work };
            errdefer result.deinit(alloc);
            result.prepared_producers = try prepared_producers.toOwnedSlice(alloc);
            result.artifact_writes = try artifact_writes.toOwnedSlice(alloc);
            result.artifact_delete_keys = try artifact_delete_keys.toOwnedSlice(alloc);
            result.documents = try documents.toOwnedSlice(alloc);
            result.dense_embeddings = try dense_embeddings.toOwnedSlice(alloc);
            result.sparse_embeddings = try sparse_embeddings.toOwnedSlice(alloc);
            result.generated_enrichment_refs = try planned.toOwnedSlice(alloc);
            result.coverage_outcomes = try coverage_outcomes.toOwnedSlice(alloc);
            result.seed_outcomes = try seed_outcomes.entries.toOwnedSlice(alloc);
            if (precompute_mode == .direct) {
                try output_budget.checkpoint(result.artifact_writes, result.artifact_delete_keys);
                for (result.coverage_outcomes) |outcome|
                    if (outcome.outcome == .terminal_failed) return error.CommitRequirementFailed;
            }
            return result;
        }

        pub fn preparePreservedEmbeddingSources(
            alloc: Allocator,
            db: anytype,
            doc_value: []const u8,
            request: enrichment_types.GeneratedEnrichmentRequest,
            artifact_writes: []const types.BatchWrite,
            pending_deletes: *const std.StringHashMapUnmanaged(void),
            cache: *std.ArrayListUnmanaged(ChunkCacheEntry),
            shared_pending_writes: ?*const PendingArtifactWriteIndex,
        ) !?[]ChunkEmbeddingSource {
            var sources = std.ArrayListUnmanaged(ChunkEmbeddingSource).empty;
            var keep = false;
            defer if (!keep) {
                clearChunkEmbeddingSourceList(alloc, &sources);
                sources.deinit(alloc);
            };
            if (requestUsesChunkSource(request)) {
                if (requestUsesPinnedMaterializedChunkArtifact(request)) {
                    var local_pending_writes = if (shared_pending_writes == null)
                        try PendingArtifactWriteIndex.init(alloc, artifact_writes)
                    else
                        PendingArtifactWriteIndex{};
                    defer local_pending_writes.deinit(alloc);
                    const pending_writes = shared_pending_writes orelse &local_pending_writes;
                    var seen = std.StringHashMapUnmanaged(void).empty;
                    defer seen.deinit(alloc);
                    try collectChunkEmbeddingSourcesFromWrites(alloc, &sources, &seen, pending_writes.chunkWritesForDoc(request.doc_key), request.doc_key, requestArtifactName(request), request.source_field);
                    try collectChunkEmbeddingSourcesFromStore(alloc, S.ownerField(db, "core").*.store, &sources, &seen, request.doc_key, requestArtifactName(request), request.source_field, &pending_writes.values, pending_deletes);
                } else {
                    var chunks_created: usize = 0;
                    sources = .fromOwnedSlice(try chunkEmbeddingSourcesForRequest(alloc, db, doc_value, request, cache, &chunks_created));
                }
            } else {
                const text = if (request.source_template.len != 0)
                    try renderSourceTemplateText(alloc, db, request.source_template, doc_value)
                else
                    try extractStringField(alloc, doc_value, request.source_field);
                if (text) |value| {
                    var owned = true;
                    defer if (owned) alloc.free(value);
                    if (value.len != 0) {
                        const key = try alloc.dupe(u8, request.doc_key);
                        errdefer alloc.free(key);
                        try sources.append(alloc, .{ .key = key, .text = value });
                        owned = false;
                    }
                }
            }
            for (sources.items) |source| {
                const artifact_key = try embeddingArtifactKeyForBaseAlloc(alloc, source.key, requestEmbeddingName(request));
                defer alloc.free(artifact_key);
                const metadata = S.ownerField(db, "core").*.store.getArtifactMetadata(artifact_key) catch |err| switch (err) {
                    error.NotFound => return null,
                    else => return err,
                };
                const expected_kind: enrichment_artifact_codec.Kind = if (request.kind == .dense_embedding) .dense_embedding else .sparse_embedding;
                if (metadata.header.kind != expected_kind or metadata.sourceHash() != enrichment_artifact_codec.hashEmbeddingSourceForGeneration(source.text, request.producer_json, request.reprocess_generation) or
                    (request.kind == .dense_embedding and metadata.dense_dimensions != request.expected_dims)) return null;
            }
            const result = try sources.toOwnedSlice(alloc);
            keep = true;
            return result;
        }

        pub fn prewarmGeneratedDenseMemo(
            self: anytype,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
            precompute_mode: GeneratedPrecomputeMode,
            plan: *const GeneratedBatchWritePlan,
            memo: *GeneratedEmbeddingMemo,
            force_names: []const []const u8,
        ) !void {
            const runtime = S.ownerField(self, "enrichment_runtime").* orelse return;
            const embedder = (runtime.config.dense_embedder orelse return).withRequestContext(memo.context);
            var jobs = std.ArrayListUnmanaged(GeneratedDenseMemoJob).empty;
            defer {
                clearGeneratedDenseMemoJobs(memo.alloc, &jobs);
                jobs.deinit(memo.alloc);
            }
            var pending = std.AutoHashMapUnmanaged(GeneratedEmbeddingMemo.Key, void).empty;
            defer pending.deinit(memo.alloc);
            var batch_bytes: usize = 0;
            const max_items = generatedEmbedBatchItems();
            const max_bytes = generatedEmbedBatchBytes();

            for (req.writes, 0..) |_, row_index| {
                for (plan.rows[row_index].requests) |request| {
                    if (request.kind != .dense_embedding or request.input_kind != .document) continue;
                    if (!try shouldPrecomputeGeneratedRequest(self, precompute_mode, request)) continue;
                    // A seeded output is never embedded (#1791).
                    if (try requestSeededInRow(memo.alloc, &extracted[row_index], request)) continue;
                    if (request.source_template.len > 0 and embedder.supportsParts()) continue;
                    const cleaned = (if (request.source_template.len > 0) try extracted[row_index].logicalJson() else try extracted[row_index].logicalJsonForField(request.source_field)) orelse continue;
                    const source_text = if (request.source_template.len > 0)
                        renderSourceTemplateText(memo.alloc, self, request.source_template, cleaned) catch |err| switch (err) {
                            error.OutOfMemory, error.Canceled, error.Timeout, error.ResourceTemporarilyUnavailable, error.PermanentPromptFailure, error.TransientPromptFailure => return err,
                            else => null,
                        }
                    else
                        try extractStringField(memo.alloc, cleaned, request.source_field);
                    const text = source_text orelse continue;
                    if (text.len == 0) {
                        memo.alloc.free(text);
                        continue;
                    }
                    var text_owned = true;
                    errdefer if (text_owned) memo.alloc.free(text);
                    const generation = try memo.generation(embedder, requestEmbeddingName(request));
                    const forced = containsName(force_names, requestArtifactName(request)) or containsName(force_names, requestEmbeddingName(request));
                    const key_value = GeneratedEmbeddingMemo.keyAtRevision(try GeneratedEmbeddingMemo.keyForRequest(memo.alloc, self.core.*.store, request, text, forced), generation.cacheRevision());
                    if (memo.dense.contains(key_value) or pending.contains(key_value)) {
                        memo.alloc.free(text);
                        text_owned = false;
                        continue;
                    }
                    if (try prewarmGeneratedMemoFromArtifact(self, memo, request, text, key_value, !forced)) {
                        memo.alloc.free(text);
                        text_owned = false;
                        continue;
                    }
                    const incompatible = if (jobs.items.len == 0) false else blk: {
                        const first = jobs.items[0].request;
                        break :blk first.expected_dims != request.expected_dims or
                            !std.mem.eql(u8, requestEmbeddingName(first), requestEmbeddingName(request)) or
                            !std.mem.eql(u8, first.producer_json, request.producer_json) or
                            !std.mem.eql(u8, first.execution_json, request.execution_json) or
                            !generatedConsumerSetsEqual(first.consumer_indexes, request.consumer_indexes);
                    };
                    if (incompatible or (jobs.items.len > 0 and
                        (jobs.items.len >= max_items or batch_bytes + text.len > max_bytes)))
                    {
                        try flushGeneratedDenseMemoJobs(self, memo, &jobs);
                        pending.clearRetainingCapacity();
                        batch_bytes = 0;
                    }
                    try pending.put(memo.alloc, key_value, {});
                    try jobs.append(memo.alloc, .{ .key = key_value, .text = text, .request = request, .generation = generation });
                    text_owned = false;
                    batch_bytes += text.len;
                    if (jobs.items.len >= max_items or batch_bytes >= max_bytes) {
                        try flushGeneratedDenseMemoJobs(self, memo, &jobs);
                        pending.clearRetainingCapacity();
                        batch_bytes = 0;
                    }
                }
            }
            try flushGeneratedDenseMemoJobs(self, memo, &jobs);
        }

        pub fn prewarmGeneratedMemoFromArtifact(
            self: anytype,
            memo: *GeneratedEmbeddingMemo,
            request: enrichment_types.GeneratedEnrichmentRequest,
            text: []const u8,
            key_value: GeneratedEmbeddingMemo.Key,
            reuse_unchanged: bool,
        ) !bool {
            if (!memo.reuse_stored_artifacts and !reuse_unchanged) return false;
            const artifact_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(memo.alloc, request.doc_key, requestEmbeddingName(request));
            defer memo.alloc.free(artifact_key);
            const raw = S.ownerField(self, "core").*.store.get(memo.alloc, artifact_key) catch |err| switch (err) {
                error.NotFound => return false,
                else => return err,
            };
            defer memo.alloc.free(raw);
            const source_hash = enrichment_artifact_codec.sourceHash(raw) catch return false;
            const expected_hash = if (request.kind == .dense_embedding) dense: {
                const revision = if (S.ownerField(self, "enrichment_runtime").*) |runtime|
                    if (runtime.config.dense_embedder) |provider| (try memo.generation(provider, requestEmbeddingName(request))).revision else null
                else
                    null;
                break :dense enrichment_runtime_mod.retainedTextEmbeddingHashAtRevision(request, text, revision);
            } else sparse: {
                const runtime = S.ownerField(self, "enrichment_runtime").* orelse return false;
                const provider = runtime.config.sparse_embedder orelse return false;
                break :sparse enrichment_runtime_mod.retainedTextEmbeddingHashAtRevision(request, text, try memo.sparseRevision(provider, requestEmbeddingName(request)));
            };
            if (source_hash == null or source_hash.? != expected_hash) return false;
            switch (request.kind) {
                .dense_embedding => {
                    const dims = enrichment_artifact_codec.decodeDenseEmbeddingDims(raw) catch return false;
                    if (dims != request.expected_dims) return false;
                    const vector = enrichment_artifact_codec.decodeDenseEmbeddingAlloc(memo.alloc, raw) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => return false,
                    };
                    var owned = true;
                    defer if (owned) memo.alloc.free(vector);
                    for (vector) |value| if (!std.math.isFinite(value)) return false;
                    _ = try memo.adoptDense(key_value, vector);
                    owned = false;
                },
                .sparse_embedding => {
                    var vector = enrichment_artifact_codec.decodeSparseEmbeddingAlloc(memo.alloc, raw) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => return false,
                    };
                    var owned = true;
                    defer if (owned) vector.deinit(memo.alloc);
                    for (vector.values) |value| if (!std.math.isFinite(value)) return false;
                    _ = try memo.adoptSparse(key_value, .{ .indices = vector.indices, .values = vector.values });
                    owned = false;
                },
                else => return false,
            }
            return true;
        }

        pub fn prewarmGeneratedSparseMemo(
            self: anytype,
            req: types.BatchRequest,
            extracted: []const mapper.ExtractedWrite,
            precompute_mode: GeneratedPrecomputeMode,
            plan: *const GeneratedBatchWritePlan,
            memo: *GeneratedEmbeddingMemo,
            force_names: []const []const u8,
        ) !void {
            const runtime = S.ownerField(self, "enrichment_runtime").* orelse return;
            const embedder = (runtime.config.sparse_embedder orelse return).withRequestContext(memo.context);
            var jobs = std.ArrayListUnmanaged(GeneratedSparseMemoJob).empty;
            defer {
                clearGeneratedSparseMemoJobs(memo.alloc, &jobs);
                jobs.deinit(memo.alloc);
            }
            var pending = std.AutoHashMapUnmanaged(GeneratedEmbeddingMemo.Key, void).empty;
            defer pending.deinit(memo.alloc);
            var batch_bytes: usize = 0;
            const max_items = generatedEmbedBatchItems();
            const max_bytes = generatedEmbedBatchBytes();

            for (req.writes, 0..) |_, row_index| {
                for (plan.rows[row_index].requests) |request| {
                    if (request.kind != .sparse_embedding or request.input_kind != .document) continue;
                    if (!try shouldPrecomputeGeneratedRequest(self, precompute_mode, request)) continue;
                    // A seeded output is never embedded (#1791).
                    if (try requestSeededInRow(memo.alloc, &extracted[row_index], request)) continue;
                    const cleaned = (if (request.source_template.len > 0) try extracted[row_index].logicalJson() else try extracted[row_index].logicalJsonForField(request.source_field)) orelse continue;
                    const source_text = if (request.source_template.len > 0)
                        renderSourceTemplateText(memo.alloc, self, request.source_template, cleaned) catch |err| switch (err) {
                            error.OutOfMemory, error.Canceled, error.Timeout, error.ResourceTemporarilyUnavailable, error.PermanentPromptFailure, error.TransientPromptFailure => return err,
                            else => null,
                        }
                    else
                        try extractStringField(memo.alloc, cleaned, request.source_field);
                    const text = source_text orelse continue;
                    if (text.len == 0) {
                        memo.alloc.free(text);
                        continue;
                    }
                    var text_owned = true;
                    errdefer if (text_owned) memo.alloc.free(text);
                    const generation = try memo.sparseGeneration(embedder, requestEmbeddingName(request));
                    const revision = generation.revision;
                    const forced = containsName(force_names, requestArtifactName(request)) or containsName(force_names, requestEmbeddingName(request));
                    const key_value = GeneratedEmbeddingMemo.keyAtRevision(try GeneratedEmbeddingMemo.keyForRequest(memo.alloc, self.core.*.store, request, text, forced), generation.cacheRevision());
                    if (memo.sparse.contains(key_value) or pending.contains(key_value)) {
                        memo.alloc.free(text);
                        text_owned = false;
                        continue;
                    }
                    if (try prewarmGeneratedMemoFromArtifact(self, memo, request, text, key_value, !forced)) {
                        memo.alloc.free(text);
                        text_owned = false;
                        continue;
                    }
                    const incompatible = if (jobs.items.len == 0) false else blk: {
                        const first = jobs.items[0].request;
                        break :blk !std.mem.eql(u8, requestEmbeddingName(first), requestEmbeddingName(request)) or
                            !std.mem.eql(u8, first.producer_json, request.producer_json) or
                            !std.mem.eql(u8, first.execution_json, request.execution_json) or
                            !generatedConsumerSetsEqual(first.consumer_indexes, request.consumer_indexes);
                    };
                    if (incompatible or (jobs.items.len > 0 and
                        (jobs.items.len >= max_items or batch_bytes + text.len > max_bytes)))
                    {
                        try flushGeneratedSparseMemoJobs(self, memo, &jobs);
                        pending.clearRetainingCapacity();
                        batch_bytes = 0;
                    }
                    try pending.put(memo.alloc, key_value, {});
                    try jobs.append(memo.alloc, .{ .key = key_value, .text = text, .request = request, .revision = revision });
                    text_owned = false;
                    batch_bytes += text.len;
                    if (jobs.items.len >= max_items or batch_bytes >= max_bytes) {
                        try flushGeneratedSparseMemoJobs(self, memo, &jobs);
                        pending.clearRetainingCapacity();
                        batch_bytes = 0;
                    }
                }
            }
            try flushGeneratedSparseMemoJobs(self, memo, &jobs);
        }

        pub fn requireRelationalConsumerFields(prepared: *mapper.PreparedRelationalWrite, schema: schema_mod.TableSchema, plan: ?index_manager_mod.IndexManager.WritePlanSnapshot, retain_text: bool) !void {
            if (prepared.extracted.logical_source == null) return;
            if (retain_text) {
                if (plan) |snapshot| {
                    if (snapshot.text_requires_root or !snapshot.has_text_consumers) {
                        try prepared.requireLogicalRoot();
                    } else for (snapshot.text_fields) |field| {
                        // Preserve both literal dotted keys and nested-path roots;
                        // the established text selector decides their semantics.
                        try prepared.requireLogicalField(field);
                        if (std.mem.indexOfScalar(u8, field, '.')) |dot| try prepared.requireLogicalField(field[0..dot]);
                    }
                } else try prepared.requireLogicalRoot();
            }
            if (schema.ttl_duration_ns != 0) try prepared.requireLogicalField(schema.ttl_field);
            if (plan) |snapshot| {
                if (snapshot.external_vector_spaces.count() != 0) try prepared.requireLogicalField("metadata");
                if (snapshot.group_sources) |group_plan| for (group_plan.entries) |entry| {
                    if (entry.source.filter != .null) {
                        try prepared.requireLogicalRoot();
                    } else {
                        for ([_][]const u8{ entry.source.group_by, entry.source.order_by, entry.source.field }) |field| {
                            try prepared.requireLogicalField(field);
                            if (std.mem.indexOfScalar(u8, field, '.')) |dot| try prepared.requireLogicalField(field[0..dot]);
                        }
                        if (entry.source.segment_by) |field| {
                            try prepared.requireLogicalField(field);
                            if (std.mem.indexOfScalar(u8, field, '.')) |dot| try prepared.requireLogicalField(field[0..dot]);
                        }
                    }
                };
                for (snapshot.graph_fields) |graph_field| for (graph_field.edges) |edge| try prepared.requireLogicalField(edge.field_name);
                for (snapshot.sparse_fields) |field| try prepared.requireLogicalField(field.field_name);
                for (snapshot.dense_fields) |field| {
                    const row = prepared.extracted.logical_source.?.row;
                    if (row.ordinalForName(field.field_name)) |ordinal| if (try row.findCell(ordinal)) |cell| if (cell.is_null or cell.is_dense_vector) continue;
                    try prepared.requireLogicalField(field.field_name);
                }
                for (snapshot.generated_templates) |request| if (request.kind == .asset and request.source_template.len == 0) try prepared.requireLogicalField(request.source_field);
            }
            if (retain_text) {
                prepared.extracted.prepared_text_root = prepared.parsedValue();
                prepared.extracted.prepared_text_source_bytes = mapper.estimateJsonValueRetainedBytes(prepared.parsedValue());
            }
        }

        pub fn resolveWriteTimestampForSchemaValue(
            schema: schema_mod.TableSchema,
            fallback_timestamp_ns: u64,
            value: std.json.Value,
        ) !i128 {
            if (schema.ttl_duration_ns == 0) return fallback_timestamp_ns;
            const root = switch (value) {
                .object => |object| object,
                else => return fallback_timestamp_ns,
            };
            const ttl_value = root.get(schema.ttl_field) orelse return fallback_timestamp_ns;
            if (ttl_value == .null) return fallback_timestamp_ns;
            return try ttlTimestampNsFromJsonValue(ttl_value);
        }

        pub fn resolveWriteTimestampFromValue(self: anytype, fallback_timestamp_ns: u64, value: std.json.Value) !i128 {
            const schema = S.ownerField(self, "core").*.schema orelse return fallback_timestamp_ns;
            return try resolveWriteTimestampForSchemaValue(schema, fallback_timestamp_ns, value);
        }

        pub fn resolveWriteTimestampNs(self: anytype, fallback_timestamp_ns: u64, value_json: []const u8) !i128 {
            const schema = S.ownerField(self, "core").*.schema orelse return fallback_timestamp_ns;
            if (schema.ttl_duration_ns == 0) return fallback_timestamp_ns;
            return (try ttlTimestampNsFromDocumentValue(S.ownerField(self, "alloc").*, schema, value_json)) orelse @as(i128, fallback_timestamp_ns);
        }

        pub fn retainPreparedTextRoots(sync_level: types.SyncLevel, has_text_consumers: bool, split_shadow: bool) bool {
            return split_shadow or (has_text_consumers and (sync_level == .full_text or sync_level == .full_index));
        }

        /// The seed an enrichment field mapping derives from the document,
        /// or null when the field is absent and the mapping generates.
        fn mappedSeed(arena: Allocator, request: enrichment_types.GeneratedEnrichmentRequest, document: std.json.Value) !?artifact_seeds.Entry {
            const mapping = try artifact_seeds.parseMapping(arena, request.seed_mapping_json);
            return try artifact_seeds.mappedEntry(arena, mapping, document, request.kind == .chunk_text) orelse {
                if (mapping.on_missing == .fail) return error.ArtifactSeedMissing;
                return null;
            };
        }

        /// The document extraction whose unit chunks an embedding consumes.
        fn extractionVectorSource(alloc: Allocator, catalog: *const SeedCatalog, embedding_name: []const u8) !?[]const u8 {
            const embedding = catalog.getEnrichment(.embedding, embedding_name) orelse return null;
            if (embedding.source_artifact_name.len == 0) return null;
            return try extractionConsumerSource(alloc, catalog, embedding.source_artifact_name);
        }

        /// The document extraction a chunk enrichment consumes, if any.
        fn extractionConsumerSource(alloc: Allocator, catalog: *const SeedCatalog, chunk_name: []const u8) !?[]const u8 {
            const chunk = catalog.getEnrichment(.chunk, chunk_name) orelse return null;
            if (chunk.source_artifact_name.len == 0) return null;
            return if (try upstreamIsDocumentExtraction(alloc, catalog, chunk.source_artifact_name)) chunk.source_artifact_name else null;
        }

        /// Unit-scoped chunk seeds bind to units of the extraction seeded in
        /// the same write; without that seed nothing would accept them.
        fn requireUnitChunkSeedsBound(alloc: Allocator, catalog: *const SeedCatalog, seeds: *const artifact_seeds.Seeds, requests: []const enrichment_types.GeneratedEnrichmentRequest, request_seeds: []const ?artifact_seeds.Entry) !void {
            const names = try seeds.names(alloc);
            defer alloc.free(names);
            for (names) |seeded| {
                const source = (if (seeded.field == .chunks)
                    try extractionConsumerSource(alloc, catalog, seeded.name)
                else
                    try extractionVectorSource(alloc, catalog, seeded.name)) orelse continue;
                if (!assetSeededInWrite(requests, request_seeds, source)) return error.ArtifactSeedNotAccepted;
            }
        }

        fn upstreamIsDocumentExtraction(alloc: Allocator, catalog: *const SeedCatalog, name: []const u8) !bool {
            const upstream = catalog.getEnrichment(.asset, name) orelse return false;
            var producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(alloc, upstream.producer_json);
            defer producer.deinit(alloc);
            return producer.type == .document_extraction;
        }

        fn assetSeededInWrite(requests: []const enrichment_types.GeneratedEnrichmentRequest, seeds: []const ?artifact_seeds.Entry, name: []const u8) bool {
            for (requests, seeds) |request, seed| {
                if (request.kind != .asset or !std.mem.eql(u8, requestArtifactName(request), name)) continue;
                const entry = seed orelse return false;
                return entry == .artifact;
            }
            return false;
        }

        /// Whether the chunk request named `name` drops its accepted seed.
        fn chunkSeedDeleted(requests: []const enrichment_types.GeneratedEnrichmentRequest, seeds: []const ?artifact_seeds.Entry, name: []const u8) bool {
            for (requests, seeds) |request, seed| {
                if (request.kind != .chunk_text or !std.mem.eql(u8, requestArtifactName(request), name)) continue;
                const entry = seed orelse return false;
                return entry == .delete;
            }
            return false;
        }

        /// The document an upstream chunk request reads: the upstream asset
        /// output prepared earlier in this write (seeded, or generated
        /// synchronously), in the shape the replay worker chunks. An upstream
        /// whose output is not in this write cannot bind a chunk seed.
        fn upstreamChunkDocumentAlloc(alloc: Allocator, catalog: *const SeedCatalog, request: enrichment_types.GeneratedEnrichmentRequest, artifact_writes: anytype) ![]u8 {
            const privacy = @import("../../privacy/document.zig");
            if (privacy.isProtectedArtifactName(request.upstream_artifact_name) or privacy.consumerPolicyVersion(request.upstream_artifact_name) != null) return error.ArtifactSeedNotAccepted;
            const upstream = catalog.getEnrichment(.asset, request.upstream_artifact_name) orelse return error.ArtifactSeedNotAccepted;
            var producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(alloc, upstream.producer_json);
            defer producer.deinit(alloc);
            // Extraction units and transcripts chunk inside their producer.
            if (producer.type == .media_output or producer.type == .document_extraction) return error.ArtifactSeedNotAccepted;
            const key = try internal_keys.artifactNamedPrefixAlloc(alloc, request.doc_key, "asset", request.upstream_artifact_name);
            defer alloc.free(key);
            const bytes = bytes: {
                var i = artifact_writes.items.len;
                while (i > 0) {
                    i -= 1;
                    if (std.mem.eql(u8, artifact_writes.items[i].key, key)) break :bytes artifact_writes.items[i].value;
                }
                return error.ArtifactSeedNotAccepted;
            };
            return if (std.mem.eql(u8, upstream.content_type, "text/plain"))
                try std.json.Stringify.valueAlloc(alloc, .{ .text = bytes }, .{})
            else
                try alloc.dupe(u8, bytes);
        }

        /// The seeded chunk set for `name`: the chunk request's seed, which
        /// inline chunk embeddings of the same name consume too.
        fn chunkSeedFor(requests: []const enrichment_types.GeneratedEnrichmentRequest, seeds: []const ?artifact_seeds.Entry, name: []const u8) ?[]const std.json.Value {
            for (requests, seeds) |request, seed| {
                if (request.kind != .chunk_text or !std.mem.eql(u8, requestArtifactName(request), name)) continue;
                const entry = seed orelse return null;
                return switch (entry) {
                    .chunks => |items| items,
                    .delete, .artifact => null,
                };
            }
            return null;
        }

        const SeedOutcomes = struct {
            alloc: Allocator,
            entries: std.ArrayListUnmanaged(artifact_seeds.OutcomeEntry) = .empty,
            // Coalesced writes visit each document once. Consumers may share the
            // same output, so index its result within that document only.
            names: std.StringHashMapUnmanaged(usize) = .empty,

            fn nameFor(request: enrichment_types.GeneratedEnrichmentRequest) []const u8 {
                return if (request.kind == .asset or request.kind == .chunk_text) requestArtifactName(request) else requestEmbeddingName(request);
            }

            fn markMappings(self: *@This(), generated: []const enrichment_types.GeneratedEnrichmentRequest, mapped: []const bool) void {
                for (generated, mapped) |request, was_mapped| {
                    if (!was_mapped) continue;
                    const index = self.names.get(nameFor(request)) orelse continue;
                    if (self.entries.items[index].outcome != .missing) self.entries.items[index].via = .mapping;
                }
            }

            fn add(self: *@This(), request: enrichment_types.GeneratedEnrichmentRequest, result: artifact_seeds.Result) !void {
                _ = try self.addNamed(request.doc_key, nameFor(request), result);
            }

            fn addNamed(self: *@This(), doc_key: []const u8, name: []const u8, result: artifact_seeds.Result) !*artifact_seeds.OutcomeEntry {
                if (self.names.get(name)) |index| {
                    const existing = &self.entries.items[index];
                    const merged = (artifact_seeds.Result{ .outcome = existing.outcome, .existing_origin = existing.existing_origin }).merge(result);
                    existing.outcome = merged.outcome;
                    existing.existing_origin = merged.existing_origin;
                    if (existing.via == null and merged.outcome != .missing) existing.via = .explicit;
                    return existing;
                }
                try self.entries.ensureUnusedCapacity(self.alloc, 1);
                const key = try self.alloc.dupe(u8, doc_key);
                errdefer self.alloc.free(key);
                const owned_name = try self.alloc.dupe(u8, name);
                errdefer self.alloc.free(owned_name);
                try self.names.put(self.alloc, owned_name, self.entries.items.len);
                const entry = self.entries.addOneAssumeCapacity();
                entry.* = .{ .key = key, .name = owned_name, .outcome = result.outcome, .existing_origin = result.existing_origin, .via = if (result.outcome == .missing) null else .explicit };
                return entry;
            }
        };

        /// Whether `request`'s output is seeded in this row: explicitly, or by
        /// a field mapping whose field the record carries.
        fn requestSeededInRow(alloc: Allocator, extracted: anytype, request: enrichment_types.GeneratedEnrichmentRequest) !bool {
            if (extracted.artifact_seeds_json) |json| {
                var seeds = try artifact_seeds.Seeds.parse(alloc, json);
                defer seeds.deinit();
                if (seeds.artifact(requestEmbeddingName(request)) != null) return true;
            }
            if (request.seed_mapping_json.len == 0) return false;
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const json = (try extracted.logicalJson()) orelse return false;
            const document = std.json.parseFromSliceLeaky(std.json.Value, a, json, .{ .parse_numbers = false }) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return false,
            };
            const mapping = try artifact_seeds.parseMapping(a, request.seed_mapping_json);
            return (try artifact_seeds.mappedEntry(a, mapping, document, false)) != null;
        }

        /// Externally maintained assets (`enrichment_catalog.externallyMaintained`):
        /// an explicit `_artifacts` seed, else the enrichment's field mapping,
        /// writes the output as is. Nothing binds or regenerates it, so a
        /// differing value always replaces the stored one.
        fn applyExternalAssetSeeds(
            alloc: Allocator,
            self: anytype,
            catalog: *const SeedCatalog,
            doc_key: []const u8,
            extracted: anytype,
            artifact_writes: anytype,
            artifact_delete_keys: anytype,
            outcomes: *SeedOutcomes,
        ) !void {
            if (catalog.external_assets.items.len == 0) return;
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var seeds: ?artifact_seeds.Seeds = if (extracted.artifact_seeds_json) |json| try artifact_seeds.Seeds.parse(alloc, json) else null;
            defer if (seeds) |*parsed| parsed.deinit();
            var document: ?std.json.Value = null;
            for (catalog.external_assets.items) |entry| {
                var via: artifact_seeds.Via = .explicit;
                const seed: artifact_seeds.Entry = explicit: {
                    if (seeds) |*parsed| {
                        if (parsed.chunks(entry.name) != null) return error.UnknownArtifactSeed;
                        if (parsed.artifact(entry.name)) |found| break :explicit found;
                    }
                    if (entry.seed_json.len == 0) continue;
                    if (document == null) document = try std.json.parseFromSliceLeaky(std.json.Value, a, (try extracted.logicalJson()) orelse continue, .{ .parse_numbers = false });
                    const mapping = try artifact_seeds.parseMapping(a, entry.seed_json);
                    via = .mapping;
                    break :explicit (try artifact_seeds.mappedEntry(a, mapping, document.?, false)) orelse {
                        if (mapping.on_missing == .fail) return error.ArtifactSeedMissing;
                        continue;
                    };
                };
                const key = try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "asset", entry.name);
                var key_owned = true;
                defer if (key_owned) alloc.free(key);
                const stored = try S.ownerField(self, "core").*.getStoreValue(alloc, key);
                defer if (stored) |bytes| alloc.free(bytes);
                const result: artifact_seeds.Result = switch (seed) {
                    .delete => result: {
                        if (stored == null) continue;
                        try artifact_delete_keys.append(alloc, key);
                        key_owned = false;
                        break :result .{ .outcome = .deleted, .existing_origin = .external };
                    },
                    .artifact => |envelope| result: {
                        const bytes = try artifact_seeds.assetBytesAlloc(a, envelope.value, @import("document_collectors.zig").assetContentTypeIsJson(entry.content_type));
                        if (stored) |existing| if (std.mem.eql(u8, existing, bytes))
                            break :result .{ .outcome = .unchanged, .existing_origin = .external };
                        try @import("result_collectors.zig").appendArtifact(alloc, artifact_writes, key, bytes);
                        break :result if (stored != null) .{ .outcome = .replaced, .existing_origin = .external } else .{ .outcome = .accepted };
                    },
                    .chunks => return error.UnknownArtifactSeed,
                };
                const outcome = try outcomes.addNamed(doc_key, entry.name, result);
                outcome.via = via;
            }
        }

        /// The seed for `request`, if any. Assets and embeddings are seeded
        /// only under `_artifacts`, chunk collections only under `_chunks`;
        /// the other reserved field naming the same output is a kind mismatch.
        pub fn requestSeed(seeds: *const artifact_seeds.Seeds, request: enrichment_types.GeneratedEnrichmentRequest) !?artifact_seeds.Entry {
            switch (request.kind) {
                .chunk_text => {
                    const name = requestArtifactName(request);
                    if (seeds.artifact(name) != null) return error.UnknownArtifactSeed;
                    return seeds.chunks(name);
                },
                .asset, .dense_embedding, .sparse_embedding => {
                    const name = if (request.kind == .asset) requestArtifactName(request) else requestEmbeddingName(request);
                    if (seeds.chunks(name) != null) return error.UnknownArtifactSeed;
                    return seeds.artifact(name);
                },
            }
        }

        /// Every seeded name must address a producer request of this row.
        /// Names that match no declared, applicable enrichment fail visibly.
        pub fn requireEverySeedMatchesRequest(alloc: Allocator, catalog: *const SeedCatalog, seeds: *const artifact_seeds.Seeds, requests: []const enrichment_types.GeneratedEnrichmentRequest) !void {
            const names = try seeds.names(alloc);
            defer alloc.free(names);
            for (names) |seeded| {
                // Unit-scoped chunks of a document extraction's consumer, and
                // vectors of those chunks, are accepted by that extraction
                // (checked against its seed below).
                const extraction_source = if (seeded.field == .chunks)
                    try extractionConsumerSource(alloc, catalog, seeded.name)
                else
                    try extractionVectorSource(alloc, catalog, seeded.name);
                if (extraction_source) |source| {
                    for (requests) |request| {
                        if (request.kind == .asset and std.mem.eql(u8, requestArtifactName(request), source)) break;
                    } else return error.UnknownArtifactSeed;
                    continue;
                }
                if (seeded.field == .artifacts and artifact_seeds.externallyMaintainedAsset(catalog, seeded.name)) continue;
                const matched = for (requests) |request| {
                    const name = switch (request.kind) {
                        .chunk_text => if (seeded.field == .chunks) requestArtifactName(request) else continue,
                        // Inline chunks of an embedding are that revision's
                        // chunk set too; seeded chunks replace the chunker.
                        .dense_embedding => if (seeded.field == .chunks and request.input_kind == .inline_chunks)
                            requestArtifactName(request)
                        else if (seeded.field == .artifacts) requestEmbeddingName(request) else continue,
                        .asset => if (seeded.field == .artifacts) requestArtifactName(request) else continue,
                        .sparse_embedding => if (seeded.field == .artifacts) requestEmbeddingName(request) else continue,
                    };
                    if (std.mem.eql(u8, name, seeded.name)) break true;
                } else false;
                if (!matched) return error.UnknownArtifactSeed;
            }
        }

        fn appendExtractionReprocessIntent(alloc: Allocator, request: enrichment_types.GeneratedEnrichmentRequest, generation: u64, replay: execution_resources.ExtractionSelection, writes: anytype) !void {
            const selection = replay.coverage();
            const intent = @import("artifact_reprocess_intent.zig");
            const name = requestArtifactName(request);
            const next = std.math.add(u64, generation, 1) catch return error.ResourceLimitExceeded;
            const encoded = if (replay == .model) intent.modelTarget(request.producer_json, next) else intent.encodeExtraction(request.producer_json, next, selection == .page_digests);
            const key = try intent.keyAlloc(alloc, request.doc_key, name);
            defer alloc.free(key);
            try @import("result_collectors.zig").appendArtifact(alloc, writes, key, &encoded);
            const receipt_key = try intent.receiptKeyAlloc(alloc, request.doc_key, name);
            defer alloc.free(receipt_key);
            const receipt: []const u8 = if (replay == .model) &intent.modelReceipt(&encoded, replay.model.encode()) else if (selection == .page_digests) &intent.digestReceipt(&encoded) else if (selection == .needs_review) &intent.reviewReceipt(&encoded, selection.needs_review) else if (selection != .all) &intent.incompleteReceipt(&encoded) else &intent.newReceipt(&encoded);
            try @import("result_collectors.zig").appendArtifact(alloc, writes, receipt_key, receipt);
        }

        /// Seeds replace a producer whose input is this document revision.
        /// Producers whose input is committed state outside the write cannot
        /// bind a seed at write time and reject it instead of regenerating.
        pub fn requireSeedableRequest(request: enrichment_types.GeneratedEnrichmentRequest) !void {
            for ([_][]const u8{ request.artifact_name, request.embedding_name, request.upstream_artifact_name }) |name| {
                if (std.mem.startsWith(u8, name, "_privacy_")) return error.ArtifactSeedNotAccepted;
            }
            if (request.requires_committed_graph or request.neighbor_context_json.len != 0 or request.context_sources_json.len != 0) return error.ArtifactSeedNotAccepted;
            if (request.group_source_json.len != 0) return error.ArtifactSeedNotAccepted;
            // Chunks and chunk-derived vectors of an upstream asset bind to the
            // upstream output prepared in the same write.
            if (request.embedding_input == .pdf_page_images) return error.ArtifactSeedNotAccepted;
        }

        /// `"<name>": null` removes accepted output so the producer runs again.
        pub fn appendSeedDeleteKeys(alloc: Allocator, request: enrichment_types.GeneratedEnrichmentRequest, artifact_delete_keys: anytype) !void {
            switch (request.kind) {
                .asset => {
                    {
                        const key = try internal_keys.artifactNamedPrefixAlloc(alloc, request.doc_key, "asset", requestArtifactName(request));
                        errdefer alloc.free(key);
                        try artifact_delete_keys.append(alloc, key);
                    }
                    {
                        const state_key = try S.assetStateKeyAlloc(alloc, request.doc_key, requestArtifactName(request));
                        errdefer alloc.free(state_key);
                        try artifact_delete_keys.append(alloc, state_key);
                    }
                    // A dropped extraction also drops its seeded pages.
                    const records = @import("artifact_seed_chunks.zig");
                    const intent = @import("artifact_reprocess_intent.zig");
                    inline for (.{ records.partialExtractionKeyAlloc, records.repairKeyAlloc, intent.keyAlloc, intent.receiptKeyAlloc }) |make_key| {
                        const key = try make_key(alloc, request.doc_key, requestArtifactName(request));
                        errdefer alloc.free(key);
                        try artifact_delete_keys.append(alloc, key);
                    }
                },
                .dense_embedding => {
                    // Chunk-derived vectors regenerate in preparation instead.
                    if (request.input_kind != .document) return error.ArtifactSeedNotAccepted;
                    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, request.doc_key, requestEmbeddingName(request));
                    errdefer alloc.free(key);
                    try artifact_delete_keys.append(alloc, key);
                },
                // Chunk collections are chunked again in preparation.
                .chunk_text => return error.ArtifactSeedNotAccepted,
                .sparse_embedding => {
                    if (request.input_kind != .document) return error.ArtifactSeedNotAccepted;
                    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, request.doc_key, requestEmbeddingName(request));
                    errdefer alloc.free(key);
                    try artifact_delete_keys.append(alloc, key);
                },
            }
        }

        /// The staged collection `request` produces or consumes, if any.
        fn stagedChunkConsumer(request: enrichment_types.GeneratedEnrichmentRequest, staged: []const []const u8) ?[]const u8 {
            if (staged.len == 0) return null;
            const consumes = request.kind == .chunk_text or ((request.kind == .dense_embedding or request.kind == .sparse_embedding) and request.input_kind != .document);
            if (!consumes) return null;
            for (staged) |name| {
                if (std.mem.eql(u8, name, request.artifact_name) or std.mem.eql(u8, name, requestArtifactName(request))) return name;
            }
            return null;
        }

        pub fn shouldPrecomputeGeneratedRequest(
            self: anytype,
            mode: GeneratedPrecomputeMode,
            request: enrichment_types.GeneratedEnrichmentRequest,
        ) !bool {
            _ = self;
            if (mode == .direct) return @import("commit_requirements.zig").directEligibility(request) == .eligible;
            // Managed privacy work publishes through the ordered producer lane.
            // Synchronous source commits cannot substitute a local skip-state
            // digest for the receiver-owned producer witness used by serving.
            for ([_][]const u8{ request.artifact_name, request.embedding_name, request.upstream_artifact_name }) |name| {
                if (std.mem.startsWith(u8, name, "_privacy_")) return false;
            }
            // Neighbor context depends on committed adjacency, including graph effects
            // in this batch. The precommit producer path has neither that snapshot nor
            // the composed neighbor input/skip hash. Retain this request for postcommit
            // replay; synchronous levels still wait for its generated coverage there.
            if (request.requires_committed_graph or (request.neighbor_context_json.len != 0 or request.context_sources_json.len != 0)) return false;
            // An upstream asset's field is not a field of the primary row.
            // Chunk/vector descendants must consume accepted producer bytes
            // after commit, with the upstream causal witness. Precomputing them
            // here could publish empty chunks and incorrectly settle coverage.
            if (request.kind != .asset and request.upstream_artifact_name.len != 0) return false;
            // PDF page embeddings require their renderer, page-stage namespace
            // and capability lease. The ordinary text precompute path must not
            // embed the source URL as if it were document text.
            if (request.embedding_input == .pdf_page_images) return false;
            return mode == .all;
        }

        pub fn shouldWriteTimestamp(key: []const u8) bool {
            return !isMetadataKey(key) and !internal_keys.isInternalUserKey(key);
        }

        pub fn strippedStoredDocumentValueAlloc(
            alloc: Allocator,
            cleaned: []const u8,
            vector_fields: *const mapper.TopLevelFieldSet,
            owned_values: *std.ArrayListUnmanaged([]u8),
        ) ![]const u8 {
            if (vector_fields.count() == 0) return cleaned;
            const stripped = (try mapper.stripIndexedTopLevelFieldsAlloc(alloc, cleaned, vector_fields)) orelse try alloc.dupe(u8, "{}");
            errdefer alloc.free(stripped);
            try owned_values.append(alloc, stripped);
            return stripped;
        }

        pub fn ttlTimestampNsFromDocumentValue(
            alloc: Allocator,
            schema: schema_mod.TableSchema,
            value_json: []const u8,
        ) !?i128 {
            var parsed = try std.json.parseFromSlice(std.json.Value, alloc, value_json, .{ .parse_numbers = false });
            defer parsed.deinit();
            const root = switch (parsed.value) {
                .object => |object| object,
                else => return null,
            };
            const ttl_value = root.get(schema.ttl_field) orelse return null;
            if (ttl_value == .null) return null;
            return try ttlTimestampNsFromJsonValue(ttl_value);
        }

        pub fn ttlTimestampNsFromJsonValue(value: std.json.Value) !i128 {
            return @import("../ttl.zig").parseSourceTimestamp(value) catch return error.InvalidArgument;
        }

        pub fn ttlTimestampNsFromString(text: []const u8) !i128 {
            return ttlTimestampNsFromJsonValue(.{ .string = text });
        }

        pub fn encodeDocumentTimestampValue(alloc: Allocator, fallback_version: u64, source: i128, restored_version: ?u64) ![]u8 {
            // Event time is immutable across corrections; it cannot fence a
            // mutation. Only replay restores a version from the source owner.
            const version = restored_version orelse fallback_version;
            return @import("../ttl.zig").encodeTimestampAlloc(alloc, version, source);
        }

        pub fn prepareRelationalRows(
            allocator_guard: *PreparedRowAllocator,
            io: ?std.Io,
            db: anytype,
            writes: []const types.BatchWrite,
            validator: ?public_table_schema.CompiledTableValidator,
            table_schema: schema_mod.TableSchema,
            physical_layout: *const relational_row_codec.PhysicalLayout,
            write_plan: ?index_manager_mod.IndexManager.WritePlanSnapshot,
            retain_text_roots: bool,
            preparation_timestamp_ns: u64,
            rows: []?mapper.PreparedRelationalWrite,
            durable_rows: ?*const std.StringHashMapUnmanaged([]const u8),
            restore_timestamps: ?*const std.StringHashMapUnmanaged(u64),
            restore_ttl_sources: ?*const std.StringHashMapUnmanaged(i128),
            preserve_logical_values: bool,
        ) !void {
            if (writes.len != rows.len) return error.InvalidArgument;
            const Database = switch (@typeInfo(@TypeOf(db))) {
                .null => Execution,
                .pointer => |pointer| pointer.child,
                .optional => |optional| @typeInfo(optional.child).pointer.child,
                else => @compileError("expected an optional local mutation receiver"),
            };
            const maybe_db: ?*Database = db;
            var owner: ?RelationalPreparationOwner = if (maybe_db) |receiver| .{
                .alloc = S.ownerField(receiver, "alloc").*,
                .core = S.ownerField(receiver, "core").*,
                .backend_runtime = S.ownerField(receiver, "backend_runtime").*,
                .secret_store = &S.ownerField(receiver, "secret_store").*,
                .remote_content = &S.ownerField(receiver, "remote_content").*,
                .shadow = &S.ownerField(receiver, "shadow").*,
                .transaction_recovery_local_context = &S.ownerField(receiver, "transaction_recovery_local_context").*,
            } else null;
            return prepareRelationalRowsOwned(allocator_guard, io, if (owner) |*view| view else null, writes, validator, table_schema, physical_layout, write_plan, retain_text_roots, preparation_timestamp_ns, rows, durable_rows, restore_timestamps, restore_ttl_sources, preserve_logical_values);
        }

        // Borrow state rather than cloning DB/recovery scratch or capturing a
        // split decision before workers run. One concrete worker is emitted
        // for both owners; all tasks join before this synchronous view expires.
        const RelationalPreparationOwner = struct {
            alloc: Allocator,
            core: @FieldType(Execution, "core"),
            backend_runtime: @FieldType(Execution, "backend_runtime"),
            secret_store: *const @FieldType(Execution, "secret_store"),
            remote_content: *const @FieldType(Execution, "remote_content"),
            shadow: *const @FieldType(Execution, "shadow"),
            transaction_recovery_local_context: *const @FieldType(Execution, "transaction_recovery_local_context"),

            fn requiresLogicalRoot(self: *const @This()) bool {
                const shadow = if (S.ownerField(self, "transaction_recovery_local_context").*.*) |context| context.split_shadow else S.ownerField(self, "shadow").*.*;
                if (shadow == null) return false;
                const state = S.ownerField(self, "core").*.splitState() orelse return false;
                return state.phase == .splitting;
            }

            fn validateInlineSources(self: *const @This(), alloc: Allocator, plan: index_manager_mod.IndexManager.WritePlanSnapshot, value: std.json.Value, document: mapper.ExtractedWrite) !void {
                const render_owner = .{ .secret_store = S.ownerField(self, "secret_store").*.*, .remote_content = S.ownerField(self, "remote_content").*.*, .backend_runtime = S.ownerField(self, "backend_runtime").* };
                try validateDocumentExtractionInlineSourcesSnapshotParsed(alloc, &render_owner, plan, value, document);
            }
        };

        noinline fn prepareRelationalRowsOwned(
            allocator_guard: *PreparedRowAllocator,
            io: ?std.Io,
            db: ?*const RelationalPreparationOwner,
            writes: []const types.BatchWrite,
            validator: ?public_table_schema.CompiledTableValidator,
            table_schema: schema_mod.TableSchema,
            physical_layout: *const relational_row_codec.PhysicalLayout,
            write_plan: ?index_manager_mod.IndexManager.WritePlanSnapshot,
            retain_text_roots: bool,
            preparation_timestamp_ns: u64,
            rows: []?mapper.PreparedRelationalWrite,
            durable_rows: ?*const std.StringHashMapUnmanaged([]const u8),
            restore_timestamps: ?*const std.StringHashMapUnmanaged(u64),
            restore_ttl_sources: ?*const std.StringHashMapUnmanaged(i128),
            preserve_logical_values: bool,
        ) !void {
            const RowPreparationContext = struct {
                alloc: Allocator,
                scratch_child: Allocator,
                writes: []const types.BatchWrite,
                validator: ?public_table_schema.CompiledTableValidator,
                table_schema: schema_mod.TableSchema,
                physical_layout: *const relational_row_codec.PhysicalLayout,
                db: ?*const RelationalPreparationOwner,
                write_plan: ?index_manager_mod.IndexManager.WritePlanSnapshot,
                retain_text_roots: bool,
                preparation_timestamp_ns: u64,
                rows: []?mapper.PreparedRelationalWrite,
                durable_rows: ?*const std.StringHashMapUnmanaged([]const u8),
                restore_timestamps: ?*const std.StringHashMapUnmanaged(u64),
                restore_ttl_sources: ?*const std.StringHashMapUnmanaged(i128),
                preserve_logical_values: bool,
                next: std.atomic.Value(usize) = .init(0),
                failed: std.atomic.Value(bool) = .init(false),
                io: std.Io,
                error_mutex: std.Io.Mutex = .init,
                first_error: ?anyerror = null,

                fn fail(ctx: *@This(), err: anyerror) void {
                    ctx.error_mutex.lockUncancelable(ctx.io);
                    if (ctx.first_error == null) ctx.first_error = err;
                    ctx.error_mutex.unlock(ctx.io);
                    ctx.failed.store(true, .release);
                }

                fn run(ctx: *@This()) void {
                    var scratch_arena = std.heap.ArenaAllocator.init(ctx.scratch_child);
                    defer scratch_arena.deinit();
                    // One arena per worker, not per row. Rows retain the region through
                    // commit and release it independently; only page acquisition from
                    // the shared DB allocator crosses the allocator mutex.
                    const region = mapper.PreparedRelationalWrite.createSharedRegion(ctx.alloc) catch |err| {
                        ctx.fail(err);
                        return;
                    };
                    defer region.release();
                    while (!ctx.failed.load(.acquire)) {
                        const index = ctx.next.fetchAdd(1, .monotonic);
                        if (index >= ctx.writes.len) return;
                        const preserve = @import("../../schema/domain_handoff.zig").preserveFor(ctx.validator, ctx.writes[index].prepared_domain, ctx.preserve_logical_values) catch |err| {
                            ctx.fail(err);
                            return;
                        };
                        var prepared = (if (ctx.writes[index].json_null_fields.len != 0 or ctx.writes[index].prepared_domain != null)
                            mapper.PreparedRelationalWrite.initTypedInSharedRegion(region, scratch_arena.allocator(), ctx.retain_text_roots, ctx.writes[index].key, ctx.writes[index].value, ctx.validator, ctx.table_schema, ctx.physical_layout, ctx.writes[index].json_null_fields, preserve)
                        else if (preserve)
                            mapper.PreparedRelationalWrite.initInSharedRegionPreserved(region, scratch_arena.allocator(), ctx.retain_text_roots, ctx.writes[index].key, ctx.writes[index].value, ctx.validator, ctx.table_schema, ctx.physical_layout)
                        else
                            mapper.PreparedRelationalWrite.initInSharedRegionFromIntent(
                                region,
                                scratch_arena.allocator(),
                                ctx.retain_text_roots,
                                ctx.writes[index].key,
                                ctx.writes[index].value,
                                ctx.validator,
                                ctx.table_schema,
                                ctx.physical_layout,
                                if (ctx.durable_rows) |durable| durable.get(ctx.writes[index].key) else null,
                            )) catch |err| {
                            ctx.fail(err);
                            return;
                        };
                        const owner_alloc = if (ctx.db) |owner_db| owner_db.alloc else ctx.scratch_child;
                        const row_alloc = prepared.preparationAllocator(owner_alloc);
                        requireRelationalConsumerFields(&prepared, ctx.table_schema, ctx.write_plan, ctx.retain_text_roots) catch |err| {
                            prepared.deinit(owner_alloc);
                            ctx.fail(err);
                            return;
                        };
                        if (ctx.db) |owner_db| if (owner_db.requiresLogicalRoot()) {
                            prepared.requireLogicalRoot() catch |err| {
                                prepared.deinit(owner_alloc);
                                ctx.fail(err);
                                return;
                            };
                            prepared.extracted.prepared_text_root = prepared.parsedValue();
                            prepared.extracted.prepared_text_source_bytes = mapper.estimateJsonValueRetainedBytes(prepared.parsedValue());
                        };
                        if (ctx.write_plan) |pinned_write_plan| {
                            if (ctx.retain_text_roots) {
                                prepared.extracted.prepared_schema_version = ctx.table_schema.version;
                                prepared.extracted.prepared_write_plan_generation = pinned_write_plan.generation;
                            }
                            augmentExtractedWriteWithGraphFieldEdgesFromSnapshotParsed(
                                pinned_write_plan,
                                row_alloc,
                                ctx.writes[index].key,
                                prepared.parsedValue(),
                                &prepared.extracted,
                            ) catch |err| {
                                prepared.deinit(owner_alloc);
                                ctx.fail(err);
                                return;
                            };
                            pinned_write_plan.appendIndexFieldEmbeddingsFromPreparedToExtractedWrite(
                                row_alloc,
                                ctx.writes[index].key,
                                prepared.parsedValue(),
                                prepared.typedView(ctx.table_schema, ctx.physical_layout) catch |err| {
                                    prepared.deinit(owner_alloc);
                                    ctx.fail(err);
                                    return;
                                },
                                &prepared.extracted,
                            ) catch |err| {
                                prepared.deinit(owner_alloc);
                                ctx.fail(err);
                                return;
                            };
                        }
                        if (ctx.write_plan) |pinned_write_plan| {
                            pinned_write_plan.validateExternalVectorSpacesParsed(scratch_arena.allocator(), prepared.extracted.dense_embeddings, prepared.parsedValue()) catch |err| {
                                prepared.deinit(owner_alloc);
                                ctx.fail(err);
                                return;
                            };
                        }
                        if (prepared.extracted.hasDocument()) {
                            if (ctx.db) |owner_db| if (ctx.write_plan) |pinned_write_plan|
                                owner_db.validateInlineSources(
                                    scratch_arena.allocator(),
                                    pinned_write_plan,
                                    prepared.parsedValue(),
                                    prepared.extracted,
                                ) catch |err| {
                                    prepared.deinit(owner_alloc);
                                    ctx.fail(err);
                                    return;
                                };
                            if (shouldWriteTimestamp(ctx.writes[index].key)) {
                                const retained_timestamp = if (ctx.restore_timestamps) |timestamps| timestamps.get(ctx.writes[index].key) else null;
                                const source = if (ctx.restore_ttl_sources) |sources| sources.get(ctx.writes[index].key) else null;
                                const write_timestamp_ns = (if (source) |value| std.math.cast(u64, value) else null) orelse retained_timestamp orelse (resolveWriteTimestampForSchemaValue(
                                    ctx.table_schema,
                                    ctx.preparation_timestamp_ns,
                                    prepared.parsedValue(),
                                ) catch |err| {
                                    prepared.deinit(owner_alloc);
                                    ctx.fail(err);
                                    return;
                                });
                                const write_version = std.math.cast(u64, write_timestamp_ns) orelse {
                                    prepared.deinit(owner_alloc);
                                    ctx.fail(error.InvalidArgument);
                                    return;
                                };
                                prepared.finalizeMetadata(write_version) catch |err| {
                                    prepared.deinit(owner_alloc);
                                    ctx.fail(err);
                                    return;
                                };
                            }
                        }
                        prepared.finalizeMetadata(0) catch |err| {
                            prepared.deinit(owner_alloc);
                            ctx.fail(err);
                            return;
                        };
                        // Release the Parsed wrapper before publishing the completed
                        // row. When retain_text_roots is enabled, its backing pages
                        // belong to the row region (whose free operation is a no-op),
                        // so prepared_text_root remains valid until that region is
                        // released; otherwise the worker scratch arena is reset here.
                        if (ctx.write_plan) |pinned_write_plan| if (pinned_write_plan.group_sources) |group_plan| {
                            prepared.group_changes = group_plan.prepareRow(row_alloc, ctx.writes[index].key, prepared.parsedValue()) catch |err| {
                                prepared.deinit(owner_alloc);
                                ctx.fail(err);
                                return;
                            };
                        };
                        if (ctx.write_plan) |*pinned_write_plan| {
                            index_manager_mod.IndexManager.validateExternalVectorSpacesInPlan(scratch_arena.allocator(), pinned_write_plan, prepared.extracted.dense_embeddings, prepared.parsedValue()) catch |err| {
                                prepared.deinit(owner_alloc);
                                ctx.fail(err);
                                return;
                            };
                        }
                        prepared.releaseParsed();
                        ctx.rows[index] = prepared;
                        _ = scratch_arena.reset(.retain_capacity);
                    }
                }
            };

            // A handful of very large rows is just as CPU-heavy as a large row count.
            // Size the task group from both independent rows and input bytes; the
            // backend runtime already bounds the shared worker pool, while this local
            // ceiling prevents one request from monopolizing it.
            const desired_workers = relationalPreparationWorkers(writes, durable_rows);
            const parallel = io != null and desired_workers > 1;
            var ctx = RowPreparationContext{
                .alloc = allocator_guard.allocator(),
                .scratch_child = allocator_guard.allocator(),
                .writes = writes,
                .validator = if (validator) |compiled| (if (!preserve_logical_values and io != null) compiled.forPreparation(try (@import("../../schema/relational_expression.zig").PreparationRuntime{ .io = io.? }).withClock(table_schema.requires_clock_defaults)) else compiled) else null,
                .table_schema = table_schema,
                .physical_layout = physical_layout,
                .db = db,
                .write_plan = write_plan,
                .retain_text_roots = retain_text_roots,
                .preparation_timestamp_ns = preparation_timestamp_ns,
                .rows = rows,
                .durable_rows = durable_rows,
                .restore_timestamps = restore_timestamps,
                .restore_ttl_sources = restore_ttl_sources,
                .preserve_logical_values = preserve_logical_values,
                .io = io orelse std.Options.debug_io,
            };
            if (!parallel) {
                ctx.run();
                if (ctx.first_error) |err| return err;
                return;
            }

            // Reuse the backend runtime's bounded worker pool. This avoids reserving
            // fresh kernel stacks for every large request while retaining parallel
            // parsing for batches large enough to amortize coordination.
            var group: std.Io.Group = .init;
            for (1..desired_workers) |_| group.async(io.?, RowPreparationContext.run, .{&ctx});
            ctx.run();
            try group.await(io.?);
            if (ctx.first_error) |err| return err;
        }

        pub fn relationalPreparationWorkers(writes: []const types.BatchWrite, durable_rows: ?*const std.StringHashMapUnmanaged([]const u8)) usize {
            var input_bytes: usize = 0;
            for (writes) |write| {
                input_bytes +|= write.key.len;
                input_bytes +|= write.value.len;
                if (durable_rows) |rows| if (rows.get(write.key)) |row| {
                    // Commit/recovery carries only reserved fields in write.value.
                    // Packed bytes still require authentication, copying and extraction.
                    input_bytes +|= row.len;
                };
            }
            if (input_bytes < 512 * 1024) return 1;
            const size_workers = input_bytes / (256 * 1024) + @intFromBool(input_bytes % (256 * 1024) != 0);
            return @max(1, @min(8, @min(writes.len, size_workers)));
        }
    };
}
