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

pub const Projection = struct {
    text: []u8,
    embedding: ?[]f32 = null,
    sparse_embedding: ?[]SparseTermWeight = null,
    named_embeddings: ?[]NamedEmbedding = null,
    named_sparse_embeddings: ?[]NamedSparseEmbedding = null,
    /// Chunk-level named enrichment vectors (`_artifacts.<name>.value` rows
    /// of `{chunk_id, vector}`), consumed like built-in chunk embeddings.
    named_chunk_embeddings: ?[]NamedChunkEmbeddings = null,
    graph_edges_json: ?[]u8 = null,
    chunk_preview: ?[][]u8 = null,
    chunk_embeddings: ?[]ChunkEmbedding = null,
    rerank_terms: ?[][]u8 = null,
    prepared_catalog: ?[32]u8 = null,
    lexical_sparse_version: ?u32 = null,
    chunk_preview_version: ?u32 = null,
    chunk_embeddings_version: ?u32 = null,
    chunk_embeddings_pending: bool = false,
    chunk_embeddings_terminal: bool = false,
    has_media_checkpoint: bool = false,
    model_media_source_present: bool = false,
    rerank_terms_version: ?u32 = null,

    pub fn deinit(self: *Projection, alloc: Allocator) void {
        alloc.free(self.text);
        if (self.embedding) |embedding| alloc.free(embedding);
        if (self.sparse_embedding) |weights| {
            for (weights) |weight| alloc.free(weight.term);
            alloc.free(weights);
        }
        if (self.named_embeddings) |embeddings| {
            for (embeddings) |*embedding| embedding.deinit(alloc);
            alloc.free(embeddings);
        }
        if (self.named_sparse_embeddings) |embeddings| {
            for (embeddings) |*embedding| embedding.deinit(alloc);
            alloc.free(embeddings);
        }
        if (self.named_chunk_embeddings) |collections| {
            for (collections) |*collection| collection.deinit(alloc);
            alloc.free(collections);
        }
        if (self.graph_edges_json) |value| alloc.free(value);
        if (self.chunk_preview) |chunks| {
            for (chunks) |chunk| alloc.free(chunk);
            alloc.free(chunks);
        }
        if (self.chunk_embeddings) |chunk_embeddings| {
            for (chunk_embeddings) |*chunk_embedding| chunk_embedding.deinit(alloc);
            alloc.free(chunk_embeddings);
        }
        if (self.rerank_terms) |terms| {
            for (terms) |term| alloc.free(term);
            alloc.free(terms);
        }
        self.* = undefined;
    }

    pub fn vectorSource(self: *const Projection) VectorSource {
        if (self.chunk_embeddings) |chunk_embeddings| return .{ .chunk_embeddings = chunk_embeddings };
        if (self.embedding) |embedding| return .{ .top_level = embedding };
        return .none;
    }

    pub fn findNamedEmbedding(self: *const Projection, name: []const u8) ?[]const f32 {
        const embeddings = self.named_embeddings orelse return null;
        for (embeddings) |embedding| {
            if (std.mem.eql(u8, embedding.name, name)) return embedding.embedding;
        }
        return null;
    }

    pub fn findNamedChunkEmbeddings(self: *const Projection, name: []const u8) ?[]const ChunkEmbedding {
        const collections = self.named_chunk_embeddings orelse return null;
        for (collections) |collection| {
            if (std.mem.eql(u8, collection.name, name)) return collection.chunks;
        }
        return null;
    }

    pub fn findNamedSparseEmbedding(self: *const Projection, name: []const u8) ?[]const SparseTermWeight {
        const embeddings = self.named_sparse_embeddings orelse return null;
        for (embeddings) |embedding| {
            if (std.mem.eql(u8, embedding.name, name)) return embedding.weights;
        }
        return null;
    }
};

pub const VectorSource = union(enum) {
    none,
    top_level: []const f32,
    chunk_embeddings: []const ChunkEmbedding,

    pub fn dims(self: VectorSource) ?usize {
        return switch (self) {
            .none => null,
            .top_level => |embedding| embedding.len,
            .chunk_embeddings => |chunk_embeddings| if (chunk_embeddings.len == 0) null else chunk_embeddings[0].embedding.len,
        };
    }

    pub fn vectorCount(self: VectorSource) usize {
        return switch (self) {
            .none => 0,
            .top_level => 1,
            .chunk_embeddings => |chunk_embeddings| chunk_embeddings.len,
        };
    }
};

pub const SparseTermWeight = struct {
    term: []u8,
    weight: f32,
};

pub const ChunkEmbedding = struct {
    chunk: []u8,
    embedding: []f32,
    descriptor_json: ?[]u8 = null,

    pub fn deinit(self: *ChunkEmbedding, alloc: Allocator) void {
        alloc.free(self.chunk);
        alloc.free(self.embedding);
        if (self.descriptor_json) |recipe| alloc.free(recipe);
        self.* = undefined;
    }
};

pub const NamedEmbedding = struct {
    name: []u8,
    embedding: []f32,

    pub fn deinit(self: *NamedEmbedding, alloc: Allocator) void {
        alloc.free(self.name);
        alloc.free(self.embedding);
        self.* = undefined;
    }
};

pub const NamedSparseEmbedding = struct {
    name: []u8,
    weights: []SparseTermWeight,

    pub fn deinit(self: *NamedSparseEmbedding, alloc: Allocator) void {
        alloc.free(self.name);
        for (self.weights) |weight| alloc.free(weight.term);
        alloc.free(self.weights);
        self.* = undefined;
    }
};

pub const NamedChunkEmbeddings = struct {
    name: []u8,
    chunks: []ChunkEmbedding,

    pub fn deinit(self: *NamedChunkEmbeddings, alloc: Allocator) void {
        alloc.free(self.name);
        for (self.chunks) |*chunk| chunk.deinit(alloc);
        alloc.free(self.chunks);
        self.* = undefined;
    }
};

pub fn parseAlloc(alloc: Allocator, body: []const u8) !Projection {
    return parseAllocWithSourceFields(alloc, body, &.{});
}

pub fn parseAllocWithSourceFields(alloc: Allocator, body: []const u8, source_fields: []const []const u8) !Projection {
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, body, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return .{ .text = try alloc.dupe(u8, body) },
    };
    defer parsed.deinit();

    if (parsed.value != .object) return .{ .text = try alloc.dupe(u8, body) };
    const obj = parsed.value.object;

    const text = if (findString(obj, "text")) |value|
        try alloc.dupe(u8, value)
    else if (findString(obj, "body")) |value|
        try alloc.dupe(u8, value)
    else
        try alloc.dupe(u8, body);
    errdefer alloc.free(text);

    const embedding = if (findEmbedding(obj)) |value| try cloneEmbeddingAlloc(alloc, value) else null;
    errdefer if (embedding) |value| alloc.free(value);
    const sparse_embedding = if (findSparseEmbedding(obj)) |value| try cloneSparseEmbeddingAlloc(alloc, value) else null;
    errdefer if (sparse_embedding) |value| {
        for (value) |weight| alloc.free(weight.term);
        alloc.free(value);
    };
    const named_embeddings = try cloneNamedEmbeddingsAlloc(alloc, obj);
    errdefer if (named_embeddings) |value| {
        for (value) |*entry| entry.deinit(alloc);
        alloc.free(value);
    };
    const named_sparse_embeddings = try cloneNamedSparseEmbeddingsAlloc(alloc, obj);
    errdefer if (named_sparse_embeddings) |value| {
        for (value) |*entry| entry.deinit(alloc);
        alloc.free(value);
    };
    const named_chunk_embeddings = try cloneNamedChunkEmbeddingsAlloc(alloc, obj);
    errdefer if (named_chunk_embeddings) |value| {
        for (value) |*entry| entry.deinit(alloc);
        alloc.free(value);
    };
    const graph_edges_json = try cloneGraphEdgesJsonAlloc(alloc, obj);
    errdefer if (graph_edges_json) |value| alloc.free(value);
    const chunk_preview = if (findStringArray(obj, "chunk_preview")) |value| try cloneStringArrayAlloc(alloc, value) else null;
    errdefer if (chunk_preview) |value| {
        for (value) |chunk| alloc.free(chunk);
        alloc.free(value);
    };
    const chunk_embeddings = if (findChunkEmbeddings(obj)) |value| try cloneChunkEmbeddingsAlloc(alloc, value) else null;
    errdefer if (chunk_embeddings) |value| {
        for (value) |*chunk_embedding| chunk_embedding.deinit(alloc);
        alloc.free(value);
    };
    const rerank_terms = if (findStringArray(obj, "rerank_terms")) |value| try cloneStringArrayAlloc(alloc, value) else null;
    return .{
        .text = text,
        .embedding = embedding,
        .sparse_embedding = sparse_embedding,
        .named_embeddings = named_embeddings,
        .named_sparse_embeddings = named_sparse_embeddings,
        .named_chunk_embeddings = named_chunk_embeddings,
        .graph_edges_json = graph_edges_json,
        .chunk_preview = chunk_preview,
        .chunk_embeddings = chunk_embeddings,
        .rerank_terms = rerank_terms,
        .prepared_catalog = findPreparedCatalog(obj),
        .lexical_sparse_version = findLexicalSparseVersion(obj),
        .chunk_preview_version = findChunkPreviewVersion(obj),
        .chunk_embeddings_version = findChunkEmbeddingsVersion(obj),
        .chunk_embeddings_pending = pendingMediaOutputs(obj),
        .chunk_embeddings_terminal = hasChunkEmbeddingsTerminal(obj.get("_enrichment") orelse .null),
        .has_media_checkpoint = checkpoint: {
            const state = obj.get("_enrichment") orelse break :checkpoint false;
            break :checkpoint state == .object and state.object.contains("chunk_embeddings_checkpoint");
        },
        .model_media_source_present = source: {
            for (source_fields) |field| {
                const value = obj.get(field) orelse continue;
                if ((value == .string and value.string.len != 0) or value == .object) break :source true;
            }
            break :source false;
        },
        .rerank_terms_version = findRerankTermsVersion(obj),
    };
}

fn cloneNamedEmbeddingsAlloc(alloc: Allocator, obj: std.json.ObjectMap) !?[]NamedEmbedding {
    var out = std.ArrayListUnmanaged(NamedEmbedding).empty;
    errdefer {
        for (out.items) |*embedding| embedding.deinit(alloc);
        out.deinit(alloc);
    }
    if (obj.get("_embeddings")) |named| if (named == .object) {
        var iter = named.object.iterator();
        while (iter.next()) |entry| {
            if (entry.value_ptr.* != .array) continue;
            try appendNamedEmbedding(alloc, &out, entry.key_ptr.*, entry.value_ptr.array.items);
        }
    };
    // Named enrichment outputs (#1791): a document vector of
    // `_artifacts.<name>` (`{"value": [numbers]}`) is consumed by an index
    // using a single same-named embedding source, like `_embeddings.<name>`.
    if (obj.get("_artifacts")) |named| if (named == .object) {
        var iter = named.object.iterator();
        while (iter.next()) |entry| {
            if (entry.value_ptr.* != .object) continue;
            const value = entry.value_ptr.object.get("value") orelse continue;
            if (value != .array or value.array.items.len == 0) continue;
            switch (value.array.items[0]) {
                .integer, .float, .number_string => {},
                else => continue,
            }
            try appendNamedEmbedding(alloc, &out, entry.key_ptr.*, value.array.items);
        }
    };
    if (out.items.len == 0) {
        out.deinit(alloc);
        return null;
    }
    return try out.toOwnedSlice(alloc);
}

fn appendNamedEmbedding(alloc: Allocator, out: *std.ArrayListUnmanaged(NamedEmbedding), name: []const u8, items: []const std.json.Value) !void {
    for (out.items) |known| if (std.mem.eql(u8, known.name, name)) return;
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    const embedding = try cloneEmbeddingAlloc(alloc, items);
    errdefer alloc.free(embedding);
    try out.append(alloc, .{ .name = owned_name, .embedding = embedding });
}

fn cloneNamedSparseEmbeddingsAlloc(alloc: Allocator, obj: std.json.ObjectMap) !?[]NamedSparseEmbedding {
    var out = std.ArrayListUnmanaged(NamedSparseEmbedding).empty;
    errdefer {
        for (out.items) |*embedding| embedding.deinit(alloc);
        out.deinit(alloc);
    }
    if (obj.get("_embeddings")) |named| if (named == .object) {
        var iter = named.object.iterator();
        while (iter.next()) |entry| {
            const sparse = switch (entry.value_ptr.*) {
                .object => true,
                .array => entry.value_ptr.array.items.len > 0 and entry.value_ptr.array.items[0] == .object,
                else => false,
            };
            if (!sparse) continue;
            const weights = try cloneSparseEmbeddingAlloc(alloc, entry.value_ptr.*);
            try appendNamedSparse(alloc, &out, entry.key_ptr.*, weights);
        }
    };
    // Named enrichment sparse vectors (#1791): `_artifacts.<name>.value` as
    // `{"indices":[...],"values":[...]}` or an index-to-weight map, in the
    // feature terms (`f<index>`) the sparse indexes use.
    if (obj.get("_artifacts")) |named| if (named == .object) {
        var iter = named.object.iterator();
        while (iter.next()) |entry| {
            if (entry.value_ptr.* != .object) continue;
            const value = entry.value_ptr.object.get("value") orelse continue;
            const weights = (try namedSparseWeightsAlloc(alloc, value)) orelse continue;
            try appendNamedSparse(alloc, &out, entry.key_ptr.*, weights);
        }
    };
    if (out.items.len == 0) {
        out.deinit(alloc);
        return null;
    }
    return try out.toOwnedSlice(alloc);
}

/// Takes ownership of `weights`.
fn appendNamedSparse(alloc: Allocator, out: *std.ArrayListUnmanaged(NamedSparseEmbedding), name: []const u8, weights: []SparseTermWeight) !void {
    var owned: NamedSparseEmbedding = .{ .name = undefined, .weights = weights };
    for (out.items) |known| if (std.mem.eql(u8, known.name, name)) {
        for (weights) |weight| alloc.free(weight.term);
        alloc.free(weights);
        return;
    };
    owned.name = alloc.dupe(u8, name) catch |err| {
        for (weights) |weight| alloc.free(weight.term);
        alloc.free(weights);
        return err;
    };
    errdefer owned.deinit(alloc);
    try out.append(alloc, owned);
}

/// Null unless `value` is a sparse vector in the artifact seed shape.
fn namedSparseWeightsAlloc(alloc: Allocator, value: std.json.Value) !?[]SparseTermWeight {
    if (value != .object or value.object.count() == 0) return null;
    var out = std.ArrayListUnmanaged(SparseTermWeight).empty;
    errdefer {
        for (out.items) |weight| alloc.free(weight.term);
        out.deinit(alloc);
    }
    const indices = value.object.get("indices");
    const values = value.object.get("values");
    if (indices != null and values != null and value.object.count() == 2) {
        if (indices.? != .array or values.? != .array or indices.?.array.items.len != values.?.array.items.len) return null;
        for (indices.?.array.items, values.?.array.items) |index, weight| {
            if (index != .integer or index.integer < 0) {
                for (out.items) |item| alloc.free(item.term);
                out.deinit(alloc);
                return null;
            }
            const term = try std.fmt.allocPrint(alloc, "f{d}", .{index.integer});
            errdefer alloc.free(term);
            try out.append(alloc, .{ .term = term, .weight = jsonValueAsF32(weight) catch {
                alloc.free(term);
                for (out.items) |item| alloc.free(item.term);
                out.deinit(alloc);
                return null;
            } });
        }
    } else {
        var it = value.object.iterator();
        while (it.next()) |entry| {
            const index = std.fmt.parseUnsigned(u32, entry.key_ptr.*, 10) catch {
                for (out.items) |item| alloc.free(item.term);
                out.deinit(alloc);
                return null;
            };
            const weight = jsonValueAsF32(entry.value_ptr.*) catch {
                for (out.items) |item| alloc.free(item.term);
                out.deinit(alloc);
                return null;
            };
            const term = try std.fmt.allocPrint(alloc, "f{d}", .{index});
            errdefer alloc.free(term);
            try out.append(alloc, .{ .term = term, .weight = weight });
        }
    }
    return try out.toOwnedSlice(alloc);
}

/// `_artifacts.<name>.value` rows of `{chunk_id, vector}` (window 0 or
/// unwindowed), labeled with the chunk's text when a chunk collection of the
/// document has that chunk id.
fn cloneNamedChunkEmbeddingsAlloc(alloc: Allocator, obj: std.json.ObjectMap) !?[]NamedChunkEmbeddings {
    const named = obj.get("_artifacts") orelse return null;
    if (named != .object) return null;
    var out = std.ArrayListUnmanaged(NamedChunkEmbeddings).empty;
    errdefer {
        for (out.items) |*entry| entry.deinit(alloc);
        out.deinit(alloc);
    }
    var iter = named.object.iterator();
    while (iter.next()) |entry| {
        if (entry.value_ptr.* != .object) continue;
        const value = entry.value_ptr.object.get("value") orelse continue;
        if (value != .array or value.array.items.len == 0) continue;
        const first = value.array.items[0];
        if (first != .object or first.object.get("chunk_id") == null or first.object.get("vector") == null) continue;
        var chunks = std.ArrayListUnmanaged(ChunkEmbedding).empty;
        errdefer {
            for (chunks.items) |*chunk| chunk.deinit(alloc);
            chunks.deinit(alloc);
        }
        for (value.array.items) |row| {
            if (row != .object) continue;
            const id = row.object.get("chunk_id") orelse continue;
            const vector = row.object.get("vector") orelse continue;
            if (id != .integer or vector != .array or vector.array.items.len == 0) continue;
            if (row.object.get("window_index")) |window| if (window == .integer and window.integer != 0) continue;
            const embedding = try cloneEmbeddingAlloc(alloc, vector.array.items);
            errdefer alloc.free(embedding);
            const label = try alloc.dupe(u8, chunkText(obj, id.integer) orelse "");
            errdefer alloc.free(label);
            try chunks.append(alloc, .{ .chunk = label, .embedding = embedding });
        }
        if (chunks.items.len == 0) {
            chunks.deinit(alloc);
            continue;
        }
        const name = try alloc.dupe(u8, entry.key_ptr.*);
        errdefer alloc.free(name);
        const owned = try chunks.toOwnedSlice(alloc);
        errdefer {
            for (owned) |*chunk| chunk.deinit(alloc);
            alloc.free(owned);
        }
        try out.append(alloc, .{ .name = name, .chunks = owned });
    }
    if (out.items.len == 0) {
        out.deinit(alloc);
        return null;
    }
    return try out.toOwnedSlice(alloc);
}

fn chunkText(obj: std.json.ObjectMap, chunk_id: i64) ?[]const u8 {
    const collections = obj.get("_chunks") orelse return null;
    if (collections != .object) return null;
    var it = collections.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .array) continue;
        for (entry.value_ptr.array.items) |item| {
            if (item != .object) continue;
            const id = item.object.get("_chunk_id") orelse continue;
            if (id != .integer or id.integer != chunk_id) continue;
            const content = item.object.get("_content") orelse continue;
            if (content == .string) return content.string;
        }
    }
    return null;
}

fn findString(obj: std.json.ObjectMap, key: []const u8) ?[]const u8 {
    const value = obj.get(key) orelse return null;
    if (value != .string) return null;
    return value.string;
}

fn findEmbedding(obj: std.json.ObjectMap) ?[]const std.json.Value {
    const keys = [_][]const u8{ "embedding", "_embedding" };
    for (keys) |key| {
        const value = obj.get(key) orelse continue;
        if (value != .array) continue;
        return value.array.items;
    }
    const named = obj.get("_embeddings") orelse return null;
    if (named != .object) return null;
    var iter = named.object.iterator();
    while (iter.next()) |entry| {
        if (entry.value_ptr.* != .array) continue;
        return entry.value_ptr.array.items;
    }
    return null;
}

fn findStringArray(obj: std.json.ObjectMap, key: []const u8) ?[]const std.json.Value {
    const value = obj.get(key) orelse return null;
    if (value != .array) return null;
    return value.array.items;
}

fn cloneGraphEdgesJsonAlloc(alloc: Allocator, obj: std.json.ObjectMap) !?[]u8 {
    const value = obj.get("graph_edges") orelse return null;
    var writer: std.Io.Writer.Allocating = .init(alloc);
    errdefer writer.deinit();
    try std.json.Stringify.value(value, .{}, &writer.writer);
    const encoded = try writer.toOwnedSlice();
    return encoded;
}

fn cloneEmbeddingAlloc(alloc: Allocator, values: []const std.json.Value) ![]f32 {
    const out = try alloc.alloc(f32, values.len);
    errdefer alloc.free(out);
    for (values, 0..) |value, idx| {
        out[idx] = switch (value) {
            .float => @floatCast(value.float),
            .integer => @floatFromInt(value.integer),
            .number_string => try std.fmt.parseFloat(f32, value.number_string),
            else => return error.InvalidEmbeddingValue,
        };
    }
    return out;
}

fn findSparseEmbedding(obj: std.json.ObjectMap) ?std.json.Value {
    const keys = [_][]const u8{ "sparse_embedding", "_sparse_embedding", "sparse_terms", "_sparse_terms" };
    for (keys) |key| {
        const value = obj.get(key) orelse continue;
        return value;
    }
    const named = obj.get("_embeddings") orelse return null;
    if (named != .object) return null;
    var iter = named.object.iterator();
    while (iter.next()) |entry| {
        if (entry.value_ptr.* == .object) return entry.value_ptr.*;
    }
    iter = named.object.iterator();
    while (iter.next()) |entry| {
        if (entry.value_ptr.* != .array) continue;
        if (entry.value_ptr.array.items.len == 0) continue;
        if (entry.value_ptr.array.items[0] != .object) continue;
        return entry.value_ptr.*;
    }
    return null;
}

fn findPreparedCatalog(obj: std.json.ObjectMap) ?[32]u8 {
    const state = obj.get("_enrichment") orelse return null;
    if (state != .object) return null;
    const value = state.object.get("commit_catalog") orelse return null;
    if (value != .string or value.string.len != 64) return null;
    var result: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&result, value.string) catch return null;
    return result;
}

fn findLexicalSparseVersion(obj: std.json.ObjectMap) ?u32 {
    const enrichment = obj.get("_enrichment") orelse return null;
    if (enrichment != .object) return null;
    const version = enrichment.object.get("lexical_sparse_version") orelse return null;
    return jsonValueAsU32(version) catch null;
}

fn findChunkPreviewVersion(obj: std.json.ObjectMap) ?u32 {
    const enrichment = obj.get("_enrichment") orelse return null;
    if (enrichment != .object) return null;
    const version = enrichment.object.get("chunk_preview_version") orelse return null;
    return jsonValueAsU32(version) catch null;
}

fn findChunkEmbeddings(obj: std.json.ObjectMap) ?[]const std.json.Value {
    const value = obj.get("chunk_embeddings") orelse return null;
    if (value != .array) return null;
    return value.array.items;
}

fn pendingMediaOutputs(obj: std.json.ObjectMap) bool {
    const state = obj.get("_enrichment") orelse return false;
    if (state != .object) return false;
    const pending = state.object.get("chunk_embeddings_pending") orelse return false;
    return pending == .bool and pending.bool;
}

pub fn hasChunkEmbeddingsTerminal(state: std.json.Value) bool {
    return state == .object and state.object.contains("chunk_embeddings_terminal_error");
}

fn findChunkEmbeddingsVersion(obj: std.json.ObjectMap) ?u32 {
    const enrichment = obj.get("_enrichment") orelse return null;
    if (enrichment != .object) return null;
    if (hasChunkEmbeddingsTerminal(enrichment)) return null;
    const version = enrichment.object.get("chunk_embeddings_version") orelse return null;
    return jsonValueAsU32(version) catch null;
}

fn findRerankTermsVersion(obj: std.json.ObjectMap) ?u32 {
    const enrichment = obj.get("_enrichment") orelse return null;
    if (enrichment != .object) return null;
    const version = enrichment.object.get("rerank_terms_version") orelse return null;
    return jsonValueAsU32(version) catch null;
}

fn cloneSparseEmbeddingAlloc(alloc: Allocator, value: std.json.Value) ![]SparseTermWeight {
    return switch (value) {
        .object => cloneSparseEmbeddingObjectAlloc(alloc, value.object),
        .array => cloneSparseEmbeddingArrayAlloc(alloc, value.array.items),
        else => error.InvalidSparseEmbeddingValue,
    };
}

fn cloneStringArrayAlloc(alloc: Allocator, values: []const std.json.Value) ![][]u8 {
    const out = try alloc.alloc([]u8, values.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |item| alloc.free(item);
    }
    for (values, 0..) |value, idx| {
        if (value != .string) return error.InvalidSparseEmbeddingValue;
        out[idx] = try alloc.dupe(u8, value.string);
        initialized += 1;
    }
    return out;
}

fn cloneChunkEmbeddingsAlloc(alloc: Allocator, values: []const std.json.Value) ![]ChunkEmbedding {
    const out = try alloc.alloc(ChunkEmbedding, values.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*chunk_embedding| chunk_embedding.deinit(alloc);
    }
    for (values) |value| {
        if (value != .object) return error.InvalidSparseEmbeddingValue;
        const chunk = findString(value.object, "chunk") orelse findString(value.object, "text") orelse return error.InvalidSparseEmbeddingValue;
        const embedding = findEmbedding(value.object) orelse return error.InvalidSparseEmbeddingValue;
        out[initialized] = .{ .chunk = try alloc.dupe(u8, chunk), .embedding = &.{} };
        initialized += 1;
        out[initialized - 1].embedding = try cloneEmbeddingAlloc(alloc, embedding);
        if (value.object.get("_chunk")) |recipe| out[initialized - 1].descriptor_json = try std.json.Stringify.valueAlloc(alloc, recipe, .{});
    }
    return out;
}

fn cloneSparseEmbeddingObjectAlloc(alloc: Allocator, obj: std.json.ObjectMap) ![]SparseTermWeight {
    const out = try alloc.alloc(SparseTermWeight, obj.count());
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |weight| alloc.free(weight.term);
    }
    var iter = obj.iterator();
    while (iter.next()) |entry| {
        out[initialized] = .{
            .term = try alloc.dupe(u8, entry.key_ptr.*),
            .weight = try jsonValueAsF32(entry.value_ptr.*),
        };
        initialized += 1;
    }
    return out;
}

fn cloneSparseEmbeddingArrayAlloc(alloc: Allocator, values: []const std.json.Value) ![]SparseTermWeight {
    const out = try alloc.alloc(SparseTermWeight, values.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |weight| alloc.free(weight.term);
    }
    for (values) |value| {
        if (value != .object) return error.InvalidSparseEmbeddingValue;
        const obj = value.object;
        const term = findString(obj, "term") orelse findString(obj, "token") orelse return error.InvalidSparseEmbeddingValue;
        const weight_value = obj.get("weight") orelse obj.get("score") orelse return error.InvalidSparseEmbeddingValue;
        out[initialized] = .{
            .term = try alloc.dupe(u8, term),
            .weight = try jsonValueAsF32(weight_value),
        };
        initialized += 1;
    }
    return out;
}

fn jsonValueAsF32(value: std.json.Value) !f32 {
    return switch (value) {
        .float => @floatCast(value.float),
        .integer => @floatFromInt(value.integer),
        .number_string => try std.fmt.parseFloat(f32, value.number_string),
        else => error.InvalidSparseEmbeddingValue,
    };
}

fn jsonValueAsU32(value: std.json.Value) !u32 {
    return switch (value) {
        .integer => std.math.cast(u32, value.integer) orelse error.InvalidSparseEmbeddingValue,
        .number_string => try std.fmt.parseInt(u32, value.number_string, 10),
        else => error.InvalidSparseEmbeddingValue,
    };
}

test "document projection keeps plain text bodies" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "alpha bravo");
    defer projection.deinit(alloc);
    try std.testing.expectEqualStrings("alpha bravo", projection.text);
    try std.testing.expectEqual(@as(?[]f32, null), projection.embedding);
}

test "document projection extracts text and embedding from JSON body" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"embedding\":[1,2,3]}");
    defer projection.deinit(alloc);
    try std.testing.expectEqualStrings("alpha", projection.text);
    try std.testing.expectEqual(@as(usize, 3), projection.embedding.?.len);
    try std.testing.expectEqual(@as(f32, 2), projection.embedding.?[1]);
}

test "document projection extracts sparse embedding from JSON body" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"sparse_embedding\":{\"alpha\":1.5,\"bravo\":0.25}}");
    defer projection.deinit(alloc);
    try std.testing.expectEqualStrings("alpha", projection.text);
    try std.testing.expectEqual(@as(usize, 2), projection.sparse_embedding.?.len);
}

test "document projection extracts named dense and sparse embeddings from _embeddings map" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(
        alloc,
        "{\"text\":\"alpha\",\"_embeddings\":{\"dense_idx\":[1,2,3],\"sparse_idx\":{\"10\":1.5,\"20\":0.25}}}",
    );
    defer projection.deinit(alloc);
    try std.testing.expectEqualStrings("alpha", projection.text);
    try std.testing.expectEqual(@as(usize, 3), projection.embedding.?.len);
    try std.testing.expectEqual(@as(f32, 2), projection.embedding.?[1]);
    try std.testing.expectEqual(@as(usize, 2), projection.sparse_embedding.?.len);
    try std.testing.expectEqual(@as(f32, 3), projection.findNamedEmbedding("dense_idx").?[2]);
    try std.testing.expectEqual(@as(usize, 2), projection.findNamedSparseEmbedding("sparse_idx").?.len);
}

test "document projection extracts lexical sparse enrichment version" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"sparse_embedding\":{\"alpha\":1.0},\"_enrichment\":{\"lexical_sparse\":true,\"lexical_sparse_version\":2}}");
    defer projection.deinit(alloc);
    try std.testing.expectEqual(@as(?u32, 2), projection.lexical_sparse_version);
}

test "document projection extracts chunk preview enrichment version" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"_enrichment\":{\"chunk_preview\":true,\"chunk_preview_version\":3}}");
    defer projection.deinit(alloc);
    try std.testing.expectEqual(@as(?u32, 3), projection.chunk_preview_version);
}

test "document projection extracts chunk embeddings" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"chunk_embeddings\":[{\"chunk\":\"alpha\",\"embedding\":[1,2]}],\"_enrichment\":{\"chunk_embeddings\":true,\"chunk_embeddings_version\":2}}");
    defer projection.deinit(alloc);
    try std.testing.expectEqual(@as(?u32, 2), projection.chunk_embeddings_version);
    try std.testing.expectEqual(@as(usize, 1), projection.chunk_embeddings.?.len);
    try std.testing.expectEqualStrings("alpha", projection.chunk_embeddings.?[0].chunk);
}

test "document projection prefers chunk embeddings as vector source when present" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"embedding\":[9,9],\"chunk_embeddings\":[{\"chunk\":\"alpha\",\"embedding\":[1,2]}]}");
    defer projection.deinit(alloc);
    const source = projection.vectorSource();
    try std.testing.expectEqual(@as(usize, 1), source.vectorCount());
    try std.testing.expectEqual(@as(?usize, 2), source.dims());
    try std.testing.expect(source == .chunk_embeddings);
}

test "document projection extracts rerank terms enrichment version" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"text\":\"alpha\",\"_enrichment\":{\"rerank_terms\":true,\"rerank_terms_version\":4}}");
    defer projection.deinit(alloc);
    try std.testing.expectEqual(@as(?u32, 4), projection.rerank_terms_version);
}

test "serverless projection reads named enrichment document vectors" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc, "{\"body\":\"x\",\"_artifacts\":{\"body_vec\":{\"value\":[1,0,0.5]},\"notes\":{\"value\":\"n\"}},\"_embeddings\":{\"idx\":[0,1,0]}}");
    defer projection.deinit(alloc);
    try std.testing.expectEqualSlices(f32, &.{ 1, 0, 0.5 }, projection.findNamedEmbedding("body_vec").?);
    try std.testing.expectEqualSlices(f32, &.{ 0, 1, 0 }, projection.findNamedEmbedding("idx").?);
    try std.testing.expect(projection.findNamedEmbedding("notes") == null);
}

test "serverless projection reads named chunk and sparse enrichment vectors" {
    const alloc = std.testing.allocator;
    var projection = try parseAlloc(alloc,
        \\{"body":"x","_chunks":{"passages":[{"_chunk_id":0,"_content":"alpha"},{"_chunk_id":1,"_content":"beta"}]},
        \\ "_artifacts":{"passages_vec":{"value":[{"chunk_id":0,"vector":[1,0]},{"chunk_id":1,"vector":[0,1]}]},
        \\  "terms":{"value":{"indices":[7,3],"values":[0.5,1.5]}},"map_terms":{"value":{"42":2}},"meta":{"value":{"kind":"x"}}}}
    );
    defer projection.deinit(alloc);
    const chunks = projection.findNamedChunkEmbeddings("passages_vec").?;
    try std.testing.expectEqual(@as(usize, 2), chunks.len);
    try std.testing.expectEqualStrings("beta", chunks[1].chunk);
    try std.testing.expectEqualSlices(f32, &.{ 0, 1 }, chunks[1].embedding);
    const terms = projection.findNamedSparseEmbedding("terms").?;
    try std.testing.expectEqualStrings("f7", terms[0].term);
    try std.testing.expectEqual(@as(f32, 1.5), terms[1].weight);
    try std.testing.expectEqualStrings("f42", projection.findNamedSparseEmbedding("map_terms").?[0].term);
    try std.testing.expect(projection.findNamedSparseEmbedding("meta") == null);
    try std.testing.expect(projection.findNamedEmbedding("passages_vec") == null);
}
