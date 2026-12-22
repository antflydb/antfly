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
};

pub const DerivedLogRecord = struct {
    version: u16 = 1,
    batch: DerivedBatch,
};

pub const DecodedLogRecord = struct {
    alloc: Allocator,
    version: u16,
    batch: DerivedBatch,
    parsed: ?std.json.Parsed(DerivedLogRecord) = null,

    pub fn deinit(self: *DecodedLogRecord) void {
        if (self.parsed) |*parsed| {
            parsed.deinit();
        } else {
            deinitDerivedBatch(self.alloc, &self.batch);
        }
        self.* = undefined;
    }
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

    return .{
        .sequence = batch.sequence,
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

const binary_magic = "ADLG";
// v6 adds the graph mutation owner (entity-sourced relations,
// zig/AUTOSCHEMA.md); older records decode with an empty owner, the legacy
// source-is-owner shape.
const binary_version: u16 = 8;
const relationship_binary_version: u16 = 8;
const min_supported_binary_version: u16 = 2;

pub fn encodeLogRecord(alloc: Allocator, batch: DerivedBatch) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    _ = try encodeLogRecordInto(alloc, &out, batch);
    return try out.toOwnedSlice(alloc);
}

pub fn encodeLogRecordInto(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), batch: DerivedBatch) ![]const u8 {
    out.clearRetainingCapacity();

    try out.appendSlice(alloc, binary_magic);
    // Preserve main's owner/TTL v7 layout unless explicit relationships require v8.
    var version: u16 = 7;
    for (batch.graph_writes) |write| if (write.edge_id.len > 0 or write.owner_document.len > 0) {
        version = binary_version;
        break;
    };
    for (batch.graph_deletes) |delete| if (delete.edge_id.len > 0 or delete.owner_document.len > 0) {
        version = binary_version;
        break;
    };
    try appendInt(out, alloc, u16, version);
    try appendInt(out, alloc, u64, batch.sequence);

    try appendInt(out, alloc, u32, @intCast(batch.documents.len));
    for (batch.documents) |doc| {
        try writeBytes(out, alloc, doc.key);
        try out.append(alloc, @backingInt(doc.action));
        try writeOptionalBytes(out, alloc, doc.cleaned_value);
        try appendInt(out, alloc, u32, @intCast(doc.targets.len));
        for (doc.targets) |target| {
            try out.append(alloc, @backingInt(target.kind));
            try writeBytes(out, alloc, target.index_name);
        }
    }

    try writeStringSlice(out, alloc, batch.deleted_keys);
    try writeStringSlice(out, alloc, batch.overwritten_doc_keys);

    try appendInt(out, alloc, u32, @intCast(batch.graph_doc_clears.len));
    for (batch.graph_doc_clears) |clear| {
        try writeBytes(out, alloc, clear.key);
        try writeStringSlice(out, alloc, clear.index_names);
    }

    try appendInt(out, alloc, u32, @intCast(batch.dense_embeddings.len));
    for (batch.dense_embeddings) |embedding| {
        try writeBytes(out, alloc, embedding.index_name);
        try writeBytes(out, alloc, embedding.doc_key);
        try writeOptionalBytes(out, alloc, embedding.parent_doc_key);
        try writeOptionalBytes(out, alloc, embedding.artifact_key);
        try appendInt(out, alloc, u32, @intCast(embedding.vector.len));
        try out.appendSlice(alloc, std.mem.sliceAsBytes(embedding.vector));
    }

    try appendInt(out, alloc, u32, @intCast(batch.sparse_embeddings.len));
    for (batch.sparse_embeddings) |embedding| {
        try writeBytes(out, alloc, embedding.index_name);
        try writeBytes(out, alloc, embedding.doc_key);
        try writeOptionalBytes(out, alloc, embedding.artifact_key);
        try appendInt(out, alloc, u32, @intCast(embedding.indices.len));
        try out.appendSlice(alloc, std.mem.sliceAsBytes(embedding.indices));
        try appendInt(out, alloc, u32, @intCast(embedding.values.len));
        try out.appendSlice(alloc, std.mem.sliceAsBytes(embedding.values));
    }

    try appendInt(out, alloc, u32, @intCast(batch.generated_enrichment_refs.len));
    for (batch.generated_enrichment_refs) |request| {
        try out.append(alloc, @backingInt(request.kind));
        try writeBytes(out, alloc, request.index_name);
        try writeBytes(out, alloc, request.artifact_name);
        try writeBytes(out, alloc, request.embedding_name);
        try writeBytes(out, alloc, request.doc_key);
    }

    try appendInt(out, alloc, u32, @intCast(batch.graph_writes.len));
    for (batch.graph_writes) |write| {
        try writeBytes(out, alloc, write.index_name);
        try writeBytes(out, alloc, write.source);
        try writeBytes(out, alloc, write.target);
        try writeBytes(out, alloc, write.edge_type);
        try appendInt(out, alloc, u64, @bitCast(write.weight));
        try appendInt(out, alloc, u64, write.created_at);
        try appendInt(out, alloc, u64, write.updated_at);
        try writeBytes(out, alloc, write.metadata_json);
        try writeBytes(out, alloc, write.owner);
        try appendInt(out, alloc, u64, write.ttl_created_ns);
        if (version >= relationship_binary_version) {
            try writeBytes(out, alloc, write.edge_id);
            try writeBytes(out, alloc, write.owner_document);
        }
    }

    try appendInt(out, alloc, u32, @intCast(batch.graph_deletes.len));
    for (batch.graph_deletes) |delete| {
        try writeBytes(out, alloc, delete.index_name);
        try writeBytes(out, alloc, delete.source);
        try writeBytes(out, alloc, delete.target);
        try writeBytes(out, alloc, delete.edge_type);
        try writeBytes(out, alloc, delete.owner);
        if (version >= relationship_binary_version) {
            try writeBytes(out, alloc, delete.edge_id);
            try writeBytes(out, alloc, delete.owner_document);
        }
    }

    return out.items;
}

pub fn decodeLogRecord(alloc: Allocator, payload: []const u8) !DecodedLogRecord {
    if (std.mem.startsWith(u8, payload, binary_magic)) {
        return try decodeBinaryLogRecord(alloc, payload);
    }

    const parsed = try std.json.parseFromSlice(DerivedLogRecord, alloc, payload, .{
        .allocate = .alloc_always,
    });
    return .{
        .alloc = alloc,
        .version = parsed.value.version,
        .batch = parsed.value.batch,
        .parsed = parsed,
    };
}

fn appendInt(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, comptime T: type, value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try out.appendSlice(alloc, &buf);
}

fn writeBytes(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, bytes: []const u8) !void {
    try appendInt(out, alloc, u32, @intCast(bytes.len));
    try out.appendSlice(alloc, bytes);
}

fn writeOptionalBytes(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, bytes: ?[]const u8) !void {
    if (bytes) |value| {
        try out.append(alloc, 1);
        try writeBytes(out, alloc, value);
    } else {
        try out.append(alloc, 0);
    }
}

fn writeStringSlice(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const []const u8) !void {
    try appendInt(out, alloc, u32, @intCast(values.len));
    for (values) |value| try writeBytes(out, alloc, value);
}

const SliceReader = struct {
    bytes: []const u8,
    offset: usize = 0,

    fn readInt(self: *SliceReader, comptime T: type) !T {
        const size = @sizeOf(T);
        if (self.offset + size > self.bytes.len) return error.EndOfStream;
        const buf: *const [size]u8 = @ptrCast(self.bytes[self.offset..][0..size]);
        const value = std.mem.readInt(T, buf, .little);
        self.offset += size;
        return value;
    }

    fn readByte(self: *SliceReader) !u8 {
        if (self.offset >= self.bytes.len) return error.EndOfStream;
        const value = self.bytes[self.offset];
        self.offset += 1;
        return value;
    }

    fn readBytesAlloc(self: *SliceReader, alloc: Allocator) ![]u8 {
        const len = try self.readInt(u32);
        if (self.offset + len > self.bytes.len) return error.EndOfStream;
        const out = try alloc.dupe(u8, self.bytes[self.offset .. self.offset + len]);
        self.offset += len;
        return out;
    }

    fn readBytesOrEmpty(self: *SliceReader, alloc: Allocator) ![]const u8 {
        const len = try self.readInt(u32);
        if (self.offset + len > self.bytes.len) return error.EndOfStream;
        defer self.offset += len;
        if (len == 0) return "";
        return try alloc.dupe(u8, self.bytes[self.offset .. self.offset + len]);
    }

    fn readMaybeBytesAlloc(self: *SliceReader, alloc: Allocator) !?[]u8 {
        return if ((try self.readByte()) == 0) null else try self.readBytesAlloc(alloc);
    }

    fn readF32SliceAlloc(self: *SliceReader, alloc: Allocator) ![]f32 {
        const len = try self.readInt(u32);
        const byte_len = len * @sizeOf(f32);
        if (self.offset + byte_len > self.bytes.len) return error.EndOfStream;
        const out = try alloc.alloc(f32, len);
        errdefer alloc.free(out);
        @memcpy(std.mem.sliceAsBytes(out), self.bytes[self.offset .. self.offset + byte_len]);
        self.offset += byte_len;
        return out;
    }

    fn readU32SliceAlloc(self: *SliceReader, alloc: Allocator) ![]u32 {
        const len = try self.readInt(u32);
        const byte_len = len * @sizeOf(u32);
        if (self.offset + byte_len > self.bytes.len) return error.EndOfStream;
        const out = try alloc.alloc(u32, len);
        errdefer alloc.free(out);
        @memcpy(std.mem.sliceAsBytes(out), self.bytes[self.offset .. self.offset + byte_len]);
        self.offset += byte_len;
        return out;
    }

    fn readStringSliceAlloc(self: *SliceReader, alloc: Allocator) ![]const []const u8 {
        const len = try self.readInt(u32);
        const out = try alloc.alloc([]const u8, len);
        errdefer alloc.free(out);
        var initialized: usize = 0;
        errdefer {
            for (out[0..initialized]) |item| alloc.free(@constCast(item));
        }
        for (0..len) |i| {
            out[i] = try self.readBytesAlloc(alloc);
            initialized += 1;
        }
        return out;
    }
};

fn decodeGraphWriteAlloc(alloc: Allocator, reader: *SliceReader, version: u32) !graph_edge_types.GraphEdgeWrite {
    var write = graph_edge_types.GraphEdgeWrite{ .index_name = "", .source = "", .target = "", .edge_type = "" };
    errdefer deinitDerivedGraphWrite(alloc, write);
    write.index_name = try reader.readBytesAlloc(alloc);
    write.source = try reader.readBytesAlloc(alloc);
    write.target = try reader.readBytesAlloc(alloc);
    write.edge_type = try reader.readBytesAlloc(alloc);
    write.weight = @bitCast(try reader.readInt(u64));
    write.created_at = try reader.readInt(u64);
    write.updated_at = try reader.readInt(u64);
    write.metadata_json = try reader.readBytesOrEmpty(alloc);
    if (version >= 6) write.owner = try reader.readBytesOrEmpty(alloc);
    if (version >= 7) write.ttl_created_ns = try reader.readInt(u64);
    if (version >= relationship_binary_version) {
        write.edge_id = try reader.readBytesOrEmpty(alloc);
        write.owner_document = try reader.readBytesOrEmpty(alloc);
    }
    return write;
}

fn decodeGraphDeleteAlloc(alloc: Allocator, reader: *SliceReader, version: u32) !graph_edge_types.GraphEdgeDelete {
    var deletion = graph_edge_types.GraphEdgeDelete{ .index_name = "", .source = "", .target = "", .edge_type = "" };
    errdefer deinitDerivedGraphDelete(alloc, deletion);
    deletion.index_name = try reader.readBytesAlloc(alloc);
    deletion.source = try reader.readBytesAlloc(alloc);
    deletion.target = try reader.readBytesAlloc(alloc);
    deletion.edge_type = try reader.readBytesAlloc(alloc);
    if (version >= 6) deletion.owner = try reader.readBytesOrEmpty(alloc);
    if (version >= relationship_binary_version) {
        deletion.edge_id = try reader.readBytesOrEmpty(alloc);
        deletion.owner_document = try reader.readBytesOrEmpty(alloc);
    }
    return deletion;
}

fn decodeBinaryLogRecord(alloc: Allocator, payload: []const u8) !DecodedLogRecord {
    if (payload.len < binary_magic.len + @sizeOf(u16)) return error.EndOfStream;
    if (!std.mem.eql(u8, payload[0..binary_magic.len], binary_magic)) return error.InvalidDerivedLogRecord;
    var reader = SliceReader{
        .bytes = payload,
        .offset = binary_magic.len,
    };
    const version = try reader.readInt(u16);
    if (version < min_supported_binary_version or version > binary_version) return error.UnsupportedDerivedLogVersion;

    var batch = DerivedBatch{
        .sequence = try reader.readInt(u64),
    };
    errdefer deinitDerivedBatch(alloc, &batch);

    batch.documents = collection: {
        const document_count = try reader.readInt(u32);
        const documents = try alloc.alloc(DerivedDocument, document_count);
        errdefer alloc.free(documents);
        var initialized_docs: usize = 0;
        errdefer {
            for (documents[0..initialized_docs]) |doc| {
                alloc.free(doc.key);
                if (doc.cleaned_value) |value| alloc.free(value);
                for (doc.targets) |target| alloc.free(target.index_name);
                if (doc.targets.len > 0) alloc.free(doc.targets);
            }
        }
        for (documents) |*doc| {
            const key = try reader.readBytesAlloc(alloc);
            errdefer alloc.free(key);
            const action: DerivedAction = @fromBackingInt(@intCast(try reader.readByte()));
            const cleaned_value = try reader.readMaybeBytesAlloc(alloc);
            errdefer if (cleaned_value) |value| alloc.free(value);
            const target_count = try reader.readInt(u32);
            const targets = try alloc.alloc(DerivedTargetRef, target_count);
            errdefer alloc.free(targets);
            var initialized_targets: usize = 0;
            errdefer {
                for (targets[0..initialized_targets]) |target| alloc.free(target.index_name);
            }
            for (targets) |*target| {
                target.* = .{
                    .kind = @fromBackingInt(@intCast(try reader.readByte())),
                    .index_name = try reader.readBytesAlloc(alloc),
                };
                initialized_targets += 1;
            }
            doc.* = .{
                .key = key,
                .action = action,
                .cleaned_value = cleaned_value,
                .targets = targets,
            };
            initialized_docs += 1;
        }
        break :collection documents;
    };

    batch.deleted_keys = try reader.readStringSliceAlloc(alloc);
    batch.overwritten_doc_keys = try reader.readStringSliceAlloc(alloc);

    batch.graph_doc_clears = collection: {
        const clear_count = try reader.readInt(u32);
        const graph_doc_clears = try alloc.alloc(DerivedGraphDocClear, clear_count);
        errdefer alloc.free(graph_doc_clears);
        var initialized_clears: usize = 0;
        errdefer {
            for (graph_doc_clears[0..initialized_clears]) |clear| {
                alloc.free(clear.key);
                for (clear.index_names) |index_name| alloc.free(index_name);
                if (clear.index_names.len > 0) alloc.free(clear.index_names);
            }
        }
        for (graph_doc_clears) |*clear| {
            clear.* = .{
                .key = try reader.readBytesAlloc(alloc),
                .index_names = try reader.readStringSliceAlloc(alloc),
            };
            initialized_clears += 1;
        }
        break :collection graph_doc_clears;
    };

    batch.dense_embeddings = collection: {
        const dense_count = try reader.readInt(u32);
        const dense_embeddings = try alloc.alloc(DerivedDenseEmbeddingWrite, dense_count);
        errdefer alloc.free(dense_embeddings);
        var initialized_dense: usize = 0;
        errdefer {
            for (dense_embeddings[0..initialized_dense]) |embedding| {
                alloc.free(embedding.index_name);
                if (embedding.parent_doc_key) |parent_doc_key| alloc.free(parent_doc_key);
                alloc.free(embedding.doc_key);
                if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
                if (embedding.vector.len > 0) alloc.free(embedding.vector);
            }
        }
        for (dense_embeddings) |*embedding| {
            embedding.* = .{
                .index_name = try reader.readBytesAlloc(alloc),
                .doc_key = try reader.readBytesAlloc(alloc),
                .parent_doc_key = if (version >= 3) try reader.readMaybeBytesAlloc(alloc) else null,
                .artifact_key = try reader.readMaybeBytesAlloc(alloc),
                .vector = try reader.readF32SliceAlloc(alloc),
            };
            initialized_dense += 1;
        }
        break :collection dense_embeddings;
    };

    batch.sparse_embeddings = collection: {
        const sparse_count = try reader.readInt(u32);
        const sparse_embeddings = try alloc.alloc(DerivedSparseEmbeddingWrite, sparse_count);
        errdefer alloc.free(sparse_embeddings);
        var initialized_sparse: usize = 0;
        errdefer {
            for (sparse_embeddings[0..initialized_sparse]) |embedding| {
                alloc.free(embedding.index_name);
                alloc.free(embedding.doc_key);
                if (embedding.artifact_key) |artifact_key| alloc.free(artifact_key);
                if (embedding.indices.len > 0) alloc.free(embedding.indices);
                if (embedding.values.len > 0) alloc.free(embedding.values);
            }
        }
        for (sparse_embeddings) |*embedding| {
            embedding.* = .{
                .index_name = try reader.readBytesAlloc(alloc),
                .doc_key = try reader.readBytesAlloc(alloc),
                .artifact_key = if (version >= 4) try reader.readMaybeBytesAlloc(alloc) else null,
                .indices = try reader.readU32SliceAlloc(alloc),
                .values = try reader.readF32SliceAlloc(alloc),
            };
            initialized_sparse += 1;
        }
        break :collection sparse_embeddings;
    };

    batch.generated_enrichment_refs = collection: {
        const generated_count = try reader.readInt(u32);
        const generated_enrichment_refs = try alloc.alloc(enrichment_types.GeneratedEnrichmentRef, generated_count);
        errdefer alloc.free(generated_enrichment_refs);
        var initialized_generated: usize = 0;
        errdefer {
            for (generated_enrichment_refs[0..initialized_generated]) |request| {
                enrichment_types.freeGeneratedRef(alloc, request);
            }
        }
        for (generated_enrichment_refs) |*request| {
            request.* = .{
                .kind = @fromBackingInt(@intCast(try reader.readByte())),
                .index_name = try reader.readBytesAlloc(alloc),
                .artifact_name = try reader.readBytesOrEmpty(alloc),
                .embedding_name = try reader.readBytesOrEmpty(alloc),
                .doc_key = try reader.readBytesAlloc(alloc),
            };
            if (version < 5) {
                const source_field = try reader.readBytesAlloc(alloc);
                defer alloc.free(source_field);
                const source_template = try reader.readBytesOrEmpty(alloc);
                defer if (source_template.len > 0) alloc.free(source_template);
                _ = try reader.readInt(u32);
                _ = try reader.readInt(u32);
                _ = try reader.readInt(u32);
                const chunker_json = try reader.readBytesOrEmpty(alloc);
                defer if (chunker_json.len > 0) alloc.free(chunker_json);
            }
            initialized_generated += 1;
        }
        break :collection generated_enrichment_refs;
    };

    batch.graph_writes = writes: {
        const count = try reader.readInt(u32);
        const entries = try alloc.alloc(graph_edge_types.GraphEdgeWrite, count);
        errdefer alloc.free(entries);
        var initialized: usize = 0;
        errdefer for (entries[0..initialized]) |entry| deinitDerivedGraphWrite(alloc, entry);
        for (entries) |*entry| {
            entry.* = try decodeGraphWriteAlloc(alloc, &reader, version);
            initialized += 1;
        }
        break :writes entries;
    };
    batch.graph_deletes = deletes: {
        const count = try reader.readInt(u32);
        const entries = try alloc.alloc(graph_edge_types.GraphEdgeDelete, count);
        errdefer alloc.free(entries);
        var initialized: usize = 0;
        errdefer for (entries[0..initialized]) |entry| deinitDerivedGraphDelete(alloc, entry);
        for (entries) |*entry| {
            entry.* = try decodeGraphDeleteAlloc(alloc, &reader, version);
            initialized += 1;
        }
        break :deletes entries;
    };

    return .{
        .alloc = alloc,
        .version = version,
        .batch = batch,
    };
}

test "derived log record binary round trips" {
    const alloc = std.testing.allocator;
    const payload = try encodeLogRecord(alloc, .{
        .sequence = 42,
        .documents = &.{
            .{
                .key = "doc:a",
                .action = .upsert,
                .cleaned_value = "{\"body\":\"alpha\"}",
                .prepared_text_root = .null,
                .prepared_text_source_bytes = 4096,
                .prepared_schema_version = 17,
                .prepared_write_plan_generation = 23,
                .targets = &.{
                    .{ .kind = .dense_vector, .index_name = "dv_v1" },
                    .{ .kind = .graph, .index_name = "gr_v1" },
                },
            },
        },
        .deleted_keys = &.{"doc:old"},
        .overwritten_doc_keys = &.{"doc:stale"},
        .graph_doc_clears = &.{
            .{ .key = "doc:a", .index_names = &.{"gr_v1"} },
        },
        .dense_embeddings = &.{
            .{ .index_name = "dv_v1", .parent_doc_key = "doc:a", .doc_key = "chunk:a:0", .vector = &.{ 1.0, 2.0, 3.0 } },
        },
        .sparse_embeddings = &.{
            .{ .index_name = "sp_v1", .doc_key = "doc:a", .indices = &.{ 1, 5 }, .values = &.{ 0.5, 0.75 } },
        },
        .generated_enrichment_refs = &.{
            .{
                .kind = .dense_embedding,
                .index_name = "dv_v1",
                .artifact_name = "body_chunks_v1",
                .embedding_name = "body_dense_v1",
                .doc_key = "doc:a",
            },
        },
        .graph_writes = &.{
            .{ .index_name = "gr_v1", .source = "doc:a", .target = "doc:b", .edge_type = "cites", .weight = 2.0 },
            .{ .index_name = "gr_v1", .source = "person/ada", .owner = "doc:a", .target = "org/antfly", .edge_type = "works_at" },
        },
        .graph_deletes = &.{
            .{ .index_name = "gr_v1", .source = "doc:b", .target = "doc:c", .edge_type = "replies" },
            .{ .index_name = "gr_v1", .source = "person/ada", .owner = "doc:a", .target = "event/x", .edge_type = "participates_in" },
        },
    });
    defer alloc.free(payload);

    var decoded = try decodeLogRecord(alloc, payload);
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u16, 7), decoded.version);
    try std.testing.expectEqual(@as(u64, 42), decoded.batch.sequence);
    try std.testing.expectEqualStrings("doc:a", decoded.batch.documents[0].key);
    try std.testing.expectEqualStrings("dv_v1", decoded.batch.documents[0].targets[0].index_name);
    try std.testing.expect(decoded.batch.documents[0].prepared_text_root == null);
    try std.testing.expectEqual(@as(usize, 0), decoded.batch.documents[0].prepared_text_source_bytes);
    try std.testing.expectEqual(@as(u32, 0), decoded.batch.documents[0].prepared_schema_version);
    try std.testing.expectEqual(@as(u64, 0), decoded.batch.documents[0].prepared_write_plan_generation);
    try std.testing.expectEqualStrings("doc:old", decoded.batch.deleted_keys[0]);
    try std.testing.expectEqualStrings("doc:a", decoded.batch.dense_embeddings[0].parent_doc_key.?);
    try std.testing.expectEqualStrings("chunk:a:0", decoded.batch.dense_embeddings[0].doc_key);
    try std.testing.expectEqual(@as(f32, 3.0), decoded.batch.dense_embeddings[0].vector[2]);
    try std.testing.expectEqual(@as(u32, 5), decoded.batch.sparse_embeddings[0].indices[1]);
    try std.testing.expectEqualStrings("body_chunks_v1", decoded.batch.generated_enrichment_refs[0].artifact_name);
    try std.testing.expectEqual(@as(f64, 2.0), decoded.batch.graph_writes[0].weight);
    try std.testing.expectEqualStrings("replies", decoded.batch.graph_deletes[0].edge_type);
    // Entity-sourced mutations round-trip owner alongside the topological
    // source (v6); legacy-shaped mutations keep an empty owner.
    try std.testing.expectEqual(@as(usize, 0), decoded.batch.graph_writes[0].owner.len);
    try std.testing.expectEqualStrings("person/ada", decoded.batch.graph_writes[1].source);
    try std.testing.expectEqualStrings("doc:a", decoded.batch.graph_writes[1].owner);
    try std.testing.expectEqual(@as(usize, 0), decoded.batch.graph_deletes[0].owner.len);
    try std.testing.expectEqualStrings("person/ada", decoded.batch.graph_deletes[1].source);
    try std.testing.expectEqualStrings("doc:a", decoded.batch.graph_deletes[1].owner);

    // The clone path preserves owner too (the derived-batch clone previously
    // dropped it, collapsing entity-sourced mutations back to their source).
    var cloned = try cloneBatch(std.testing.allocator, decoded.batch);
    defer deinitDerivedBatch(std.testing.allocator, &cloned);
    try std.testing.expectEqualStrings("doc:a", cloned.graph_writes[1].owner);
    try std.testing.expectEqualStrings("doc:a", cloned.graph_deletes[1].owner);
}

test "derived log record decodes legacy json payloads" {
    const alloc = std.testing.allocator;
    const payload = try std.json.Stringify.valueAlloc(alloc, DerivedLogRecord{
        .version = 1,
        .batch = .{
            .sequence = 7,
            .documents = &.{
                .{
                    .key = "doc:legacy",
                    .action = .upsert,
                    .cleaned_value = "{\"body\":\"legacy\"}",
                },
            },
        },
    }, .{});
    defer alloc.free(payload);

    var decoded = try decodeLogRecord(alloc, payload);
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u16, 1), decoded.version);
    try std.testing.expectEqual(@as(u64, 7), decoded.batch.sequence);
    try std.testing.expectEqualStrings("doc:legacy", decoded.batch.documents[0].key);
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

test "derived log relationship identities select v8 and survive cloning" {
    const alloc = std.testing.allocator;
    const write = graph_edge_types.GraphEdgeWrite{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "RELATES_TO", .edge_id = "fact:1", .owner_document = "fact:1" };
    const delete = graph_edge_types.GraphEdgeDelete{ .index_name = write.index_name, .source = write.source, .target = write.target, .edge_type = write.edge_type, .edge_id = write.edge_id, .owner_document = write.owner_document };
    const payload = try encodeLogRecord(alloc, .{ .sequence = 1, .graph_writes = &.{write}, .graph_deletes = &.{delete} });
    defer alloc.free(payload);
    var decoded = try decodeLogRecord(alloc, payload);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u16, 8), decoded.version);
    try std.testing.expectEqualStrings("fact:1", decoded.batch.graph_writes[0].edge_id);
    try std.testing.expectEqualStrings("fact:1", decoded.batch.graph_deletes[0].owner_document);
    var cloned = try cloneBatch(alloc, decoded.batch);
    defer deinitDerivedBatch(alloc, &cloned);
    try std.testing.expectEqualStrings("fact:1", cloned.graph_deletes[0].edge_id);
}

test "graph replay truncated relationship fields release all allocations" {
    const alloc = std.testing.allocator;
    const payload = try encodeLogRecord(alloc, .{
        .documents = &.{.{ .key = "fact:owner", .action = .upsert, .cleaned_value = "{}" }},
        .graph_writes = &.{.{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "R", .edge_id = "identity-write", .owner_document = "owner-write", .metadata_json = "metadata-write" }},
        .graph_deletes = &.{.{ .index_name = "facts", .source = "a", .target = "b", .edge_type = "R", .edge_id = "identity-delete", .owner_document = "owner-delete" }},
    });
    defer alloc.free(payload);
    const Case = struct {
        fn decode(a: Allocator, bytes: []const u8) !void {
            var record = try decodeLogRecord(a, bytes);
            defer record.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Case.decode, .{payload});
    const start = std.mem.indexOf(u8, payload, "identity-write").?;
    for (start..payload.len) |end| {
        try std.testing.expectError(error.EndOfStream, decodeLogRecord(alloc, payload[0..end]));
    }
    var decoded = try decodeLogRecord(alloc, payload);
    defer decoded.deinit();
}

test "graph relationship integration decodes legacy owner TTL and explicit identity journals" {
    const alloc = std.testing.allocator;
    const legacy = try encodeLogRecord(alloc, .{ .sequence = 1, .graph_writes = &.{.{ .index_name = "g", .source = "a", .target = "b", .edge_type = "R", .owner = "producer", .ttl_created_ns = 123 }} });
    defer alloc.free(legacy);
    try std.testing.expectEqual(@as(u16, 7), std.mem.readInt(u16, legacy[4..6], .little));
    var ttl = try decodeLogRecord(alloc, legacy);
    defer ttl.deinit();
    try std.testing.expectEqualStrings("producer", ttl.batch.graph_writes[0].owner);
    try std.testing.expectEqual(@as(u64, 123), ttl.batch.graph_writes[0].ttl_created_ns);
    // v6 ends each graph write with its owner; v7 appended an eight-byte TTL.
    const v6 = try std.mem.concat(alloc, u8, &.{ legacy[0 .. legacy.len - 12], legacy[legacy.len - 4 ..] });
    defer alloc.free(v6);
    std.mem.writeInt(u16, v6[4..6], 6, .little);
    var owner = try decodeLogRecord(alloc, v6);
    defer owner.deinit();
    try std.testing.expectEqualStrings("producer", owner.batch.graph_writes[0].owner);
    try std.testing.expectEqual(@as(u64, 0), owner.batch.graph_writes[0].ttl_created_ns);
    const modern = try encodeLogRecord(alloc, .{ .sequence = 2, .graph_writes = &.{.{ .index_name = "g", .source = "a", .target = "b", .edge_type = "R", .edge_id = "one", .owner_document = "fact:one", .ttl_created_ns = 456 }} });
    defer alloc.free(modern);
    try std.testing.expectEqual(@as(u16, 8), std.mem.readInt(u16, modern[4..6], .little));
    var fact = try decodeLogRecord(alloc, modern);
    defer fact.deinit();
    try std.testing.expectEqualStrings("one", fact.batch.graph_writes[0].edge_id);
    try std.testing.expectEqualStrings("fact:one", fact.batch.graph_writes[0].owner_document);
    try std.testing.expectEqual(@as(u64, 456), fact.batch.graph_writes[0].ttl_created_ns);
}
