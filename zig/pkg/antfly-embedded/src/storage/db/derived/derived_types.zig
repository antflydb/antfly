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
const Allocator = std.mem.Allocator;
const enrichment_types = @import("../enrichment/enrichment_types.zig");
const graph_edge_types = @import("../graph_edge_types.zig");

pub const DerivedAction = enum {
    upsert,
    delete,
    preserve_base_document,
};

pub const DerivedTarget = enum {
    full_text,
    dense_vector,
    sparse_vector,
    graph,
    algebraic,
};

pub const DerivedTargetRef = struct {
    kind: DerivedTarget,
    index_name: []const u8,
};

pub const DerivedDocument = struct {
    key: []const u8,
    action: DerivedAction = .upsert,
    cleaned_value: ?[]const u8 = null,
    targets: []const DerivedTargetRef = &.{},
    /// Request-local prepared projection. It borrows the prepared-row region,
    /// is omitted from the durable codec below, and is intentionally dropped by
    /// cloning. Replay rebuilds the typed root directly from schema-bound AROW.
    prepared_text_root: ?std.json.Value = null,
    prepared_text_source_bytes: usize = 0,
    prepared_schema_version: u32 = 0,
    prepared_write_plan_generation: u64 = 0,
    /// Request-local, omitted from the codec: the replay sequence of the
    /// record this document came from when a batch folds several records
    /// (0: the batch's own `sequence`). Full-text versions derive from it.
    sequence: u64 = 0,
    /// One-based position in the originating journal record before filtering,
    /// coalescing or splitting. Zero means the original batch is still intact.
    // Three bytes fit alongside the action tag in existing padding. A u24
    // field would still take four bytes and grow every replay descriptor.
    text_position: [3]u8 = .{ 0, 0, 0 },

    pub fn textPosition(self: *const DerivedDocument) u24 {
        return std.mem.readInt(u24, &self.text_position, .little);
    }

    pub fn setTextPosition(self: *DerivedDocument, position: u24) void {
        std.mem.writeInt(u24, &self.text_position, position, .little);
    }
};

/// Reconstructs the journal's unique-upsert order only for materialized
/// inputs that still lack explicit source positions.
pub const TextSourcePositions = struct {
    keys: std.StringArrayHashMapUnmanaged(void) = .empty,

    pub fn of(self: *@This(), alloc: Allocator, doc: DerivedDocument) !u24 {
        const position = doc.textPosition();
        if (position != 0 or doc.action != .upsert) return position;
        const slot = try self.keys.getOrPut(alloc, doc.key);
        return std.math.cast(u24, slot.index + 1) orelse error.InvalidDocVersion;
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.keys.deinit(alloc);
    }
};

pub const DerivedGraphDocClear = struct {
    key: []const u8,
    index_names: []const []const u8 = &.{},
};

pub const DerivedDenseEmbeddingWrite = struct {
    index_name: []const u8,
    parent_doc_key: ?[]const u8 = null,
    doc_key: []const u8,
    artifact_key: ?[]const u8 = null,
    vector: []const f32,
};

pub const DerivedSparseEmbeddingWrite = struct {
    index_name: []const u8,
    doc_key: []const u8,
    artifact_key: ?[]const u8 = null,
    indices: []const u32,
    values: []const f32,
};

/// Borrowed only for the local writer call. Logical retirements are in
/// DerivedBatch.deleted_keys. Physical deletes can additionally include
/// optional receipts or rows whose virtual chunk identity survives.
pub const LocalChunkReplacement = struct {
    writes: []const @import("../../docstore.zig").KVPair,
    deletes: []const []const u8,
    text_keys: []const []const u8,
};

pub const DerivedBatch = struct {
    /// Request-local. Neither the durable codec nor batch clones carry
    /// pending primary mutations into projection replay.
    local_chunks: ?*const LocalChunkReplacement = null,
    sequence: u64 = 0,
    documents: []const DerivedDocument = &.{},
    deleted_keys: []const []const u8 = &.{},
    overwritten_doc_keys: []const []const u8 = &.{},
    changed_artifact_keys: []const []const u8 = &.{},
    graph_doc_clears: []const DerivedGraphDocClear = &.{},
    dense_embeddings: []const DerivedDenseEmbeddingWrite = &.{},
    sparse_embeddings: []const DerivedSparseEmbeddingWrite = &.{},
    generated_enrichment_refs: []const enrichment_types.GeneratedEnrichmentRef = &.{},
    graph_writes: []const graph_edge_types.GraphEdgeWrite = &.{},
    graph_deletes: []const graph_edge_types.GraphEdgeDelete = &.{},
    /// Request-local, omitted from the codec: when a batch folds several
    /// records, each `overwritten_doc_keys` entry's record sequence (empty:
    /// every key at `sequence`).
    delete_sequences: []const u64 = &.{},
    /// Request-local, omitted from the codec: when a batch folds several
    /// records, each `deleted_keys` entry's record sequence.
    deleted_sequences: []const u64 = &.{},
    /// Request-local, omitted from the codec: the record sequence of keys
    /// without their own entry (0: `sequence`).
    key_sequence: u64 = 0,
};

/// Own all text targets and payloads before exposing a document to
/// replay. A failed clone must leave the caller's list unchanged.
pub fn appendFullTextDocument(
    alloc: Allocator,
    documents: *std.ArrayListUnmanaged(DerivedDocument),
    action: DerivedAction,
    key: []const u8,
    value: ?[]const u8,
    text_indexes: []const []const u8,
) !void {
    if (text_indexes.len == 0) return;
    try documents.ensureUnusedCapacity(alloc, 1);
    const targets = try alloc.alloc(DerivedTargetRef, text_indexes.len);
    var initialized: usize = 0;
    errdefer {
        for (targets[0..initialized]) |target| alloc.free(target.index_name);
        alloc.free(targets);
    }
    for (targets, text_indexes) |*target, name| {
        target.* = .{ .kind = .full_text, .index_name = try alloc.dupe(u8, name) };
        initialized += 1;
    }
    const owned_key = try alloc.dupe(u8, key);
    errdefer alloc.free(owned_key);
    documents.appendAssumeCapacity(.{
        .key = owned_key,
        .action = action,
        .cleaned_value = if (value) |bytes| try alloc.dupe(u8, bytes) else null,
        .targets = targets,
    });
}

test "producer readiness local receipt migration releases partially copied text documents" {
    const Case = struct {
        fn run(a: Allocator) !void {
            var docs: std.ArrayList(DerivedDocument) = .empty;
            defer {
                for (docs.items) |doc| deinitDerivedDocument(a, doc);
                docs.deinit(a);
            }
            const targets: []const []const u8 = &.{ "body", "title" };
            try appendFullTextDocument(a, &docs, .upsert, "first", null, targets);
            appendFullTextDocument(a, &docs, .upsert, "second", "payload", targets) catch |err| {
                try std.testing.expectEqual(@as(usize, 1), docs.items.len);
                return err;
            };
            try std.testing.expectEqualStrings("payload", docs.items[1].cleaned_value.?);
            try std.testing.expectEqualStrings("title", docs.items[1].targets[1].index_name);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

pub fn deinitDerivedDocument(alloc: Allocator, doc: DerivedDocument) void {
    alloc.free(doc.key);
    if (doc.cleaned_value) |value| alloc.free(value);
    for (doc.targets) |target| alloc.free(target.index_name);
    if (doc.targets.len > 0) alloc.free(doc.targets);
}

pub fn deinitDerivedGraphDocClear(alloc: Allocator, clear: DerivedGraphDocClear) void {
    alloc.free(clear.key);
    for (clear.index_names) |index_name| alloc.free(index_name);
    if (clear.index_names.len > 0) alloc.free(clear.index_names);
}

pub fn deinitDerivedDenseEmbedding(alloc: Allocator, embedding: DerivedDenseEmbeddingWrite) void {
    alloc.free(embedding.index_name);
    if (embedding.parent_doc_key) |parent_doc_key| alloc.free(parent_doc_key);
    alloc.free(embedding.doc_key);
    if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
    if (embedding.vector.len > 0) alloc.free(embedding.vector);
}

pub fn deinitDerivedSparseEmbedding(alloc: Allocator, embedding: DerivedSparseEmbeddingWrite) void {
    alloc.free(embedding.index_name);
    alloc.free(embedding.doc_key);
    if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
    if (embedding.indices.len > 0) alloc.free(embedding.indices);
    if (embedding.values.len > 0) alloc.free(embedding.values);
}

pub fn deinitDerivedGraphWrite(alloc: Allocator, write: graph_edge_types.GraphEdgeWrite) void {
    alloc.free(@constCast(write.index_name));
    alloc.free(@constCast(write.source));
    alloc.free(@constCast(write.target));
    alloc.free(@constCast(write.edge_type));
    if (write.edge_id.len > 0) alloc.free(@constCast(write.edge_id));
    if (write.owner_document.len > 0) alloc.free(@constCast(write.owner_document));
    if (write.metadata_json.len > 0) alloc.free(@constCast(write.metadata_json));
    if (write.owner.len > 0) alloc.free(@constCast(write.owner));
}

pub fn deinitDerivedGraphDelete(alloc: Allocator, delete: graph_edge_types.GraphEdgeDelete) void {
    alloc.free(@constCast(delete.index_name));
    alloc.free(@constCast(delete.source));
    alloc.free(@constCast(delete.target));
    alloc.free(@constCast(delete.edge_type));
    if (delete.edge_id.len > 0) alloc.free(@constCast(delete.edge_id));
    if (delete.owner_document.len > 0) alloc.free(@constCast(delete.owner_document));
    if (delete.owner.len > 0) alloc.free(@constCast(delete.owner));
}

fn cloneDerivedTargetRefs(alloc: Allocator, targets: []const DerivedTargetRef) ![]DerivedTargetRef {
    const cloned = try alloc.alloc(DerivedTargetRef, targets.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |target| alloc.free(target.index_name);
        if (cloned.len > 0) alloc.free(cloned);
    }
    for (targets, 0..) |target, i| {
        cloned[i] = .{
            .kind = target.kind,
            .index_name = try alloc.dupe(u8, target.index_name),
        };
        initialized += 1;
    }
    return cloned;
}

pub fn cloneDerivedDocument(alloc: Allocator, doc: DerivedDocument) !DerivedDocument {
    const key = try alloc.dupe(u8, doc.key);
    errdefer alloc.free(key);
    const cleaned_value = if (doc.cleaned_value) |value| try alloc.dupe(u8, value) else null;
    errdefer if (cleaned_value) |value| alloc.free(value);
    const targets = try cloneDerivedTargetRefs(alloc, doc.targets);
    return .{
        .key = key,
        .action = doc.action,
        .cleaned_value = cleaned_value,
        .targets = targets,
        .sequence = doc.sequence,
        .text_position = doc.text_position,
    };
}

pub fn cloneDerivedGraphDocClear(alloc: Allocator, clear: DerivedGraphDocClear) !DerivedGraphDocClear {
    const key = try alloc.dupe(u8, clear.key);
    errdefer alloc.free(key);
    const index_names = try alloc.alloc([]const u8, clear.index_names.len);
    var initialized: usize = 0;
    errdefer {
        for (index_names[0..initialized]) |index_name| alloc.free(index_name);
        if (index_names.len > 0) alloc.free(index_names);
    }
    for (clear.index_names, 0..) |index_name, i| {
        index_names[i] = try alloc.dupe(u8, index_name);
        initialized += 1;
    }
    return .{ .key = key, .index_names = index_names };
}

pub fn cloneDerivedDenseEmbedding(
    alloc: Allocator,
    embedding: DerivedDenseEmbeddingWrite,
) !DerivedDenseEmbeddingWrite {
    const index_name = try alloc.dupe(u8, embedding.index_name);
    errdefer alloc.free(index_name);
    const parent_doc_key = if (embedding.parent_doc_key) |key| try alloc.dupe(u8, key) else null;
    errdefer if (parent_doc_key) |key| alloc.free(key);
    const doc_key = try alloc.dupe(u8, embedding.doc_key);
    errdefer alloc.free(doc_key);
    const artifact_key = if (embedding.artifact_key) |key| try alloc.dupe(u8, key) else null;
    errdefer if (artifact_key) |key| alloc.free(key);
    const vector = try alloc.dupe(f32, embedding.vector);
    return .{
        .index_name = index_name,
        .parent_doc_key = parent_doc_key,
        .doc_key = doc_key,
        .artifact_key = artifact_key,
        .vector = vector,
    };
}

pub fn cloneDerivedSparseEmbedding(
    alloc: Allocator,
    embedding: DerivedSparseEmbeddingWrite,
) !DerivedSparseEmbeddingWrite {
    const index_name = try alloc.dupe(u8, embedding.index_name);
    errdefer alloc.free(index_name);
    const doc_key = try alloc.dupe(u8, embedding.doc_key);
    errdefer alloc.free(doc_key);
    const artifact_key = if (embedding.artifact_key) |key| try alloc.dupe(u8, key) else null;
    errdefer if (artifact_key) |key| alloc.free(key);
    const indices = try alloc.dupe(u32, embedding.indices);
    errdefer if (indices.len > 0) alloc.free(indices);
    const values = try alloc.dupe(f32, embedding.values);
    return .{
        .index_name = index_name,
        .doc_key = doc_key,
        .artifact_key = artifact_key,
        .indices = indices,
        .values = values,
    };
}

pub fn cloneDerivedGraphWrite(alloc: Allocator, write: graph_edge_types.GraphEdgeWrite) !graph_edge_types.GraphEdgeWrite {
    const index_name = try alloc.dupe(u8, write.index_name);
    errdefer alloc.free(index_name);
    const source = try alloc.dupe(u8, write.source);
    errdefer alloc.free(source);
    const target = try alloc.dupe(u8, write.target);
    errdefer alloc.free(target);
    const edge_type = try alloc.dupe(u8, write.edge_type);
    errdefer alloc.free(edge_type);
    const edge_id = try alloc.dupe(u8, write.edge_id);
    errdefer alloc.free(edge_id);
    const owner_document = try alloc.dupe(u8, write.owner_document);
    errdefer alloc.free(owner_document);
    const metadata_json = if (write.metadata_json.len > 0)
        try alloc.dupe(u8, write.metadata_json)
    else
        "";
    errdefer if (metadata_json.len > 0) alloc.free(metadata_json);
    const owner = if (write.owner.len > 0) try alloc.dupe(u8, write.owner) else "";
    return .{
        .index_name = index_name,
        .source = source,
        .target = target,
        .edge_type = edge_type,
        .edge_id = edge_id,
        .owner_document = owner_document,
        .weight = write.weight,
        .created_at = write.created_at,
        .updated_at = write.updated_at,
        .ttl_created_ns = write.ttl_created_ns,
        .metadata_json = metadata_json,
        .owner = owner,
    };
}

pub fn cloneDerivedGraphDelete(alloc: Allocator, delete: graph_edge_types.GraphEdgeDelete) !graph_edge_types.GraphEdgeDelete {
    const index_name = try alloc.dupe(u8, delete.index_name);
    errdefer alloc.free(index_name);
    const source = try alloc.dupe(u8, delete.source);
    errdefer alloc.free(source);
    const target = try alloc.dupe(u8, delete.target);
    errdefer alloc.free(target);
    const edge_type = try alloc.dupe(u8, delete.edge_type);
    errdefer alloc.free(edge_type);
    const edge_id = try alloc.dupe(u8, delete.edge_id);
    errdefer alloc.free(edge_id);
    const owner_document = try alloc.dupe(u8, delete.owner_document);
    errdefer alloc.free(owner_document);
    const owner = if (delete.owner.len > 0) try alloc.dupe(u8, delete.owner) else "";
    return .{
        .index_name = index_name,
        .source = source,
        .target = target,
        .edge_type = edge_type,
        .edge_id = edge_id,
        .owner_document = owner_document,
        .owner = owner,
    };
}

// This is an aggregate ownership boundary, including error unwinds. Do not
// inline its collection walks into each exit of the mutation pipeline.
pub noinline fn deinitDerivedBatch(alloc: Allocator, batch: *DerivedBatch) void {
    for (batch.documents) |doc| deinitDerivedDocument(alloc, doc);
    if (batch.documents.len > 0) alloc.free(batch.documents);

    for (batch.deleted_keys) |key| alloc.free(key);
    if (batch.deleted_keys.len > 0) alloc.free(batch.deleted_keys);

    for (batch.overwritten_doc_keys) |key| alloc.free(key);
    if (batch.overwritten_doc_keys.len > 0) alloc.free(batch.overwritten_doc_keys);

    for (batch.changed_artifact_keys) |key| alloc.free(key);
    if (batch.changed_artifact_keys.len > 0) alloc.free(batch.changed_artifact_keys);

    for (batch.graph_doc_clears) |clear| deinitDerivedGraphDocClear(alloc, clear);
    if (batch.graph_doc_clears.len > 0) alloc.free(batch.graph_doc_clears);

    for (batch.dense_embeddings) |embedding| deinitDerivedDenseEmbedding(alloc, embedding);
    if (batch.dense_embeddings.len > 0) alloc.free(batch.dense_embeddings);

    for (batch.sparse_embeddings) |embedding| deinitDerivedSparseEmbedding(alloc, embedding);
    if (batch.sparse_embeddings.len > 0) alloc.free(batch.sparse_embeddings);

    enrichment_types.deinitGeneratedRefs(alloc, batch.generated_enrichment_refs);

    for (batch.graph_writes) |write| deinitDerivedGraphWrite(alloc, write);
    if (batch.graph_writes.len > 0) alloc.free(batch.graph_writes);

    for (batch.graph_deletes) |delete| deinitDerivedGraphDelete(alloc, delete);
    if (batch.graph_deletes.len > 0) alloc.free(batch.graph_deletes);

    if (batch.delete_sequences.len > 0) alloc.free(batch.delete_sequences);
    if (batch.deleted_sequences.len > 0) alloc.free(batch.deleted_sequences);

    batch.* = undefined;
}

pub fn cloneBatch(alloc: Allocator, batch: DerivedBatch) !DerivedBatch {
    var docs = try alloc.alloc(DerivedDocument, batch.documents.len);
    var initialized_docs: usize = 0;
    errdefer {
        for (docs[0..initialized_docs]) |doc| deinitDerivedDocument(alloc, doc);
        if (docs.len > 0) alloc.free(docs);
    }

    for (batch.documents, 0..) |doc, i| {
        docs[i] = try cloneDerivedDocument(alloc, doc);
        initialized_docs += 1;
    }

    var deleted = try alloc.alloc([]const u8, batch.deleted_keys.len);
    var initialized_deleted: usize = 0;
    errdefer {
        for (deleted[0..initialized_deleted]) |key| alloc.free(key);
        alloc.free(deleted);
    }
    for (batch.deleted_keys, 0..) |key, i| {
        deleted[i] = try alloc.dupe(u8, key);
        initialized_deleted += 1;
    }

    var overwritten = try alloc.alloc([]const u8, batch.overwritten_doc_keys.len);
    var initialized_overwritten: usize = 0;
    errdefer {
        for (overwritten[0..initialized_overwritten]) |key| alloc.free(key);
        alloc.free(overwritten);
    }
    for (batch.overwritten_doc_keys, 0..) |key, i| {
        overwritten[i] = try alloc.dupe(u8, key);
        initialized_overwritten += 1;
    }

    var changed_artifact_keys = try alloc.alloc([]const u8, batch.changed_artifact_keys.len);
    var initialized_changed_artifact_keys: usize = 0;
    errdefer {
        for (changed_artifact_keys[0..initialized_changed_artifact_keys]) |key| alloc.free(key);
        alloc.free(changed_artifact_keys);
    }
    for (batch.changed_artifact_keys, 0..) |key, i| {
        changed_artifact_keys[i] = try alloc.dupe(u8, key);
        initialized_changed_artifact_keys += 1;
    }

    var graph_doc_clears = try alloc.alloc(DerivedGraphDocClear, batch.graph_doc_clears.len);
    var initialized_graph_doc_clears: usize = 0;
    errdefer {
        for (graph_doc_clears[0..initialized_graph_doc_clears]) |clear|
            deinitDerivedGraphDocClear(alloc, clear);
        if (graph_doc_clears.len > 0) alloc.free(graph_doc_clears);
    }
    for (batch.graph_doc_clears, 0..) |clear, i| {
        graph_doc_clears[i] = try cloneDerivedGraphDocClear(alloc, clear);
        initialized_graph_doc_clears += 1;
    }

    var dense_embeddings = try alloc.alloc(DerivedDenseEmbeddingWrite, batch.dense_embeddings.len);
    var initialized_dense: usize = 0;
    errdefer {
        for (dense_embeddings[0..initialized_dense]) |embedding|
            deinitDerivedDenseEmbedding(alloc, embedding);
        if (dense_embeddings.len > 0) alloc.free(dense_embeddings);
    }
    for (batch.dense_embeddings, 0..) |embedding, i| {
        dense_embeddings[i] = try cloneDerivedDenseEmbedding(alloc, embedding);
        initialized_dense += 1;
    }

    var sparse_embeddings = try alloc.alloc(DerivedSparseEmbeddingWrite, batch.sparse_embeddings.len);
    var initialized_sparse: usize = 0;
    errdefer {
        for (sparse_embeddings[0..initialized_sparse]) |embedding|
            deinitDerivedSparseEmbedding(alloc, embedding);
        if (sparse_embeddings.len > 0) alloc.free(sparse_embeddings);
    }
    for (batch.sparse_embeddings, 0..) |embedding, i| {
        sparse_embeddings[i] = try cloneDerivedSparseEmbedding(alloc, embedding);
        initialized_sparse += 1;
    }

    const generated_enrichment_refs = try enrichment_types.cloneGeneratedRefs(alloc, batch.generated_enrichment_refs);
    errdefer enrichment_types.deinitGeneratedRefs(alloc, generated_enrichment_refs);

    var graph_writes = try alloc.alloc(graph_edge_types.GraphEdgeWrite, batch.graph_writes.len);
    var initialized_graph_writes: usize = 0;
    errdefer {
        for (graph_writes[0..initialized_graph_writes]) |write|
            deinitDerivedGraphWrite(alloc, write);
        if (graph_writes.len > 0) alloc.free(graph_writes);
    }
    for (batch.graph_writes, 0..) |write, i| {
        graph_writes[i] = try cloneDerivedGraphWrite(alloc, write);
        initialized_graph_writes += 1;
    }

    var graph_deletes = try alloc.alloc(graph_edge_types.GraphEdgeDelete, batch.graph_deletes.len);
    var initialized_graph_deletes: usize = 0;
    errdefer {
        for (graph_deletes[0..initialized_graph_deletes]) |delete|
            deinitDerivedGraphDelete(alloc, delete);
        if (graph_deletes.len > 0) alloc.free(graph_deletes);
    }
    for (batch.graph_deletes, 0..) |delete, i| {
        graph_deletes[i] = try cloneDerivedGraphDelete(alloc, delete);
        initialized_graph_deletes += 1;
    }

    const deleted_sequences = try alloc.dupe(u64, batch.deleted_sequences);
    errdefer alloc.free(deleted_sequences);
    const delete_sequences = try alloc.dupe(u64, batch.delete_sequences);

    return .{
        .sequence = batch.sequence,
        .key_sequence = batch.key_sequence,
        .deleted_sequences = deleted_sequences,
        .delete_sequences = delete_sequences,
        .documents = docs,
        .deleted_keys = deleted,
        .overwritten_doc_keys = overwritten,
        .changed_artifact_keys = changed_artifact_keys,
        .graph_doc_clears = graph_doc_clears,
        .dense_embeddings = dense_embeddings,
        .sparse_embeddings = sparse_embeddings,
        .generated_enrichment_refs = generated_enrichment_refs,
        .graph_writes = graph_writes,
        .graph_deletes = graph_deletes,
    };
}

test "derived batch deinit tolerates artifact-backed empty payload slices" {
    const alloc = std.testing.allocator;

    var dense = try alloc.alloc(DerivedDenseEmbeddingWrite, 1);
    dense[0] = .{
        .index_name = try alloc.dupe(u8, "dv_v1"),
        .doc_key = try alloc.dupe(u8, "doc:a"),
        .artifact_key = try alloc.dupe(u8, "artifact:dense:doc:a"),
        .vector = &.{},
    };

    var sparse = try alloc.alloc(DerivedSparseEmbeddingWrite, 1);
    sparse[0] = .{
        .index_name = try alloc.dupe(u8, "sp_v1"),
        .doc_key = try alloc.dupe(u8, "doc:a"),
        .artifact_key = try alloc.dupe(u8, "artifact:sparse:doc:a"),
        .indices = &.{},
        .values = &.{},
    };

    var batch: DerivedBatch = .{
        .dense_embeddings = dense,
        .sparse_embeddings = sparse,
    };
    deinitDerivedBatch(alloc, &batch);
}

test "derived batch clone releases every partial allocation" {
    const source: DerivedBatch = .{
        .sequence = 19,
        .documents = &.{
            .{
                .key = "doc:a",
                .cleaned_value = "{\"body\":\"alpha\"}",
                .targets = &.{
                    .{ .kind = .full_text, .index_name = "full_text_index_v0" },
                    .{ .kind = .dense_vector, .index_name = "dense_v1" },
                },
            },
            .{
                .key = "doc:b",
                .action = .preserve_base_document,
            },
        },
        .deleted_keys = &.{ "doc:deleted-a", "doc:deleted-b" },
        .overwritten_doc_keys = &.{"doc:overwritten"},
        .changed_artifact_keys = &.{"artifact:changed"},
        .graph_doc_clears = &.{
            .{ .key = "doc:a", .index_names = &.{ "graph_v1", "graph_v2" } },
        },
        .dense_embeddings = &.{
            .{
                .index_name = "dense_v1",
                .parent_doc_key = "doc:a",
                .doc_key = "chunk:a:0",
                .artifact_key = "artifact:dense:a:0",
                .vector = &.{ 1.0, 2.0, 3.0 },
            },
        },
        .sparse_embeddings = &.{
            .{
                .index_name = "sparse_v1",
                .doc_key = "chunk:a:0",
                .artifact_key = "artifact:sparse:a:0",
                .indices = &.{ 2, 9 },
                .values = &.{ 0.25, 0.75 },
            },
        },
        .generated_enrichment_refs = &.{
            .{
                .kind = .dense_embedding,
                .index_name = "dense_v1",
                .artifact_name = "chunks_v1",
                .embedding_name = "embedding_v1",
                .doc_key = "doc:a",
            },
        },
        .graph_writes = &.{
            .{
                .index_name = "graph_v1",
                .source = "doc:a",
                .target = "doc:b",
                .edge_type = "related",
                .metadata_json = "{\"score\":1}",
            },
        },
        .graph_deletes = &.{
            .{
                .index_name = "graph_v1",
                .source = "doc:b",
                .target = "doc:c",
                .edge_type = "stale",
            },
        },
    };

    try std.testing.checkAllAllocationFailures(
        std.testing.allocator,
        struct {
            fn run(alloc: Allocator, batch: DerivedBatch) !void {
                var cloned = try cloneBatch(alloc, batch);
                defer deinitDerivedBatch(alloc, &cloned);
                try std.testing.expectEqual(batch.sequence, cloned.sequence);
                try std.testing.expectEqual(batch.documents.len, cloned.documents.len);
                try std.testing.expectEqual(batch.generated_enrichment_refs.len, cloned.generated_enrichment_refs.len);
            }
        }.run,
        .{source},
    );
}

test "derived batch clone preserves graph relationship identity and ownership" {
    const alloc = std.testing.allocator;
    const write: graph_edge_types.GraphEdgeWrite = .{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "RELATES_TO", .edge_id = "edge:1", .owner_document = "fact:1", .owner = "producer", .ttl_created_ns = 123 };
    const delete: graph_edge_types.GraphEdgeDelete = .{ .index_name = write.index_name, .source = write.source, .target = write.target, .edge_type = write.edge_type, .edge_id = write.edge_id, .owner_document = write.owner_document, .owner = write.owner };
    var cloned = try cloneBatch(alloc, .{ .graph_writes = &.{write}, .graph_deletes = &.{delete} });
    defer deinitDerivedBatch(alloc, &cloned);
    try std.testing.expectEqualDeep(write, cloned.graph_writes[0]);
    try std.testing.expectEqualDeep(delete, cloned.graph_deletes[0]);
}
