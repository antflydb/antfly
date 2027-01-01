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

//! Picks the embedding index for a semantic retriever that names none. An
//! explicit index always wins; otherwise exactly one eligible index is bound
//! and anything else is an error naming the candidates. Semantic retrieval
//! never falls back to BM25: that would change scores, recall and the
//! relation a request reads depending on which indexes happen to exist.

const std = @import("std");
const record_reader = @import("antfly-json").records;

const A = std.mem.Allocator;
const V = std.json.Value;

/// Lowering's index name for a semantic retriever without one. Index names
/// cannot contain `/`, so it never collides with a real index.
pub const auto_index = "$auto/index";

pub const Need = struct {
    /// Query text the index must embed at query time.
    text: bool = false,
    /// Length of a supplied query vector.
    vector_len: ?usize = null,
};

pub const Choice = union(enum) {
    index: []const u8,
    none,
    ambiguous: []const []const u8,
};

/// Catalog control entries and policy-managed physical indexes are hidden
/// from implicit selection. Ordinary index names may begin with an underscore.
pub fn isCandidateName(name: []const u8, protected: bool) bool {
    return name.len > 0 and !@import("../system_catalog/index_metadata.zig").isReservedEntry(name) and
        !(protected and std.mem.startsWith(u8, name, "_privacy_"));
}

/// Eligible indexes, in catalog order: embeddings indexes that can embed
/// text at query time (an `embedder` and not external, the same rule the
/// managed embedder applies) for `text`; dense indexes of
/// the vector's dimension for `vector_len`. Dense indexes win over sparse
/// ones when both exist.
pub fn choose(a: A, indexes: std.json.ObjectMap, need: Need) !Choice {
    var dense = std.ArrayListUnmanaged([]const u8).empty;
    var sparse = std.ArrayListUnmanaged([]const u8).empty;
    const protected = indexes.contains("_privacy");
    var it = indexes.iterator();
    while (it.next()) |entry| {
        const name = entry.key_ptr.*;
        if (!isCandidateName(name, protected)) continue;
        const config = entry.value_ptr.*;
        if (config != .object) continue;
        const kind = config.object.get("type") orelse continue;
        if (kind != .string or !std.mem.eql(u8, kind.string, "embeddings")) continue;
        const external = flag(config.object.get("external"));
        const is_sparse = flag(config.object.get("sparse"));
        if (need.text) {
            const embedder = config.object.get("embedder") orelse continue;
            if (external or embedder != .object) continue;
        }
        if (need.vector_len) |len| {
            if (is_sparse) continue;
            const dimension = config.object.get("dimension") orelse continue;
            if (dimension != .integer or dimension.integer != len) continue;
        }
        try (if (is_sparse) &sparse else &dense).append(a, name);
    }
    const candidates = if (dense.items.len > 0) dense.items else sparse.items;
    return switch (candidates.len) {
        0 => .none,
        1 => .{ .index = candidates[0] },
        else => .{ .ambiguous = candidates },
    };
}

fn flag(value: ?V) bool {
    const present = value orelse return false;
    return present == .bool and present.bool;
}

fn member(value: *V, key: []const u8) ?*V {
    return if (value.* == .object) value.object.getPtr(key) else null;
}

fn renameKey(a: A, object: *V, index: []const u8) !void {
    if (object.* != .object) return;
    const value = object.object.get(auto_index) orelse return;
    if (object.object.contains(index)) return error.InvalidQueryRequest;
    _ = object.object.orderedRemove(auto_index);
    try object.object.put(a, index, value);
}

fn bindResultRef(a: A, value: *V, index: []const u8) !void {
    if (value.* == .string and std.mem.eql(u8, value.string, "$aknn_results." ++ auto_index))
        value.* = .{ .string = try std.mem.concat(a, u8, &.{ "$aknn_results.", index }) };
}

/// Bind only the index-bearing slots emitted by query_shape.
pub fn bindAuto(a: A, value: *V, index: []const u8) !void {
    const names = member(value, "indexes") orelse return error.InvalidQueryRequest;
    if (names.* != .array) return error.InvalidQueryRequest;
    for (names.array.items) |*name| {
        if (name.* != .string or std.mem.eql(u8, name.string, index)) return error.InvalidQueryRequest;
        if (std.mem.eql(u8, name.string, auto_index)) name.* = .{ .string = index };
    }
    for ([_][]const u8{ "embeddings", "_embedding_limits", "index_distance_bounds", "_list_filters" }) |field|
        if (member(value, field)) |map| try renameKey(a, map, index);
    if (member(value, "merge_config")) |merge| {
        if (member(merge, "weights")) |weights| try renameKey(a, weights, index);
    }
    if (member(value, "_relation_aggregations")) |relations| {
        if (relations.* == .object) for (relations.object.values()) |*relation| {
            if (member(relation, "from")) |from| try bindResultRef(a, from, index);
        };
    }
    for ([_][]const u8{ "graph_queries", "_graph_retrievers" }) |field| {
        const graphs = member(value, field) orelse continue;
        if (graphs.* != .object) continue;
        for (graphs.object.values()) |*graph| {
            if (member(graph, "start_set")) |start_set| try bindResultRef(a, start_set, index);
            const traverse = member(graph, "traverse") orelse continue;
            const start = member(traverse, "start") orelse continue;
            if (member(start, "result_ref")) |ref| try bindResultRef(a, ref, index);
        }
    }
}

pub const Binding = union(enum) {
    /// The request with the placeholder replaced, owned by the caller.
    body: []u8,
    none,
    /// Candidate names, owned by `scratch`.
    ambiguous: []const []const u8,
};

/// Binds a lowered request's placeholder against a table's index catalog
/// (`indexes_json`, the same object the server and Lite publish). Shared so
/// every host that runs queries infers the same index.
pub fn bindRequest(alloc: A, scratch: A, indexes_json: []const u8, body: []const u8) !Binding {
    const catalog = try std.json.parseFromSliceLeaky(V, scratch, indexes_json, .{});
    if (catalog != .object) return error.InvalidTableIndexMetadata;
    // Rebinding index names must preserve exact decimal operands elsewhere in the request.
    var query = try std.json.parseFromSliceLeaky(V, scratch, body, .{ .parse_numbers = false });
    if (query != .object) return error.InvalidQueryRequest;
    var need: Need = .{};
    if (query.object.get("semantic_search")) |text| need.text = text == .string and text.string.len > 0;
    if (query.object.get("embeddings")) |embeddings| if (embeddings == .object) {
        if (embeddings.object.get(auto_index)) |vector| if (vector == .array) {
            need.vector_len = vector.array.items.len;
        };
    };
    if (need.vector_len != null) need.text = false;
    return switch (try choose(scratch, catalog.object, need)) {
        .index => |name| blk: {
            try bindAuto(scratch, &query, name);
            break :blk .{ .body = try std.json.Stringify.valueAlloc(alloc, query, .{}) };
        },
        .none => .none,
        .ambiguous => |names| .{ .ambiguous = names },
    };
}

pub fn mentionsAuto(a: A, body: []const u8) !bool {
    if (std.mem.indexOf(u8, body, auto_index) == null) return false;
    const Header = struct { indexes: ?[]const []const u8 = null };
    const parsed = record_reader.parseFromSlice(Header, a, body, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer parsed.deinit();
    for (parsed.value.indexes orelse return false) |name|
        if (std.mem.eql(u8, name, auto_index)) return true;
    return false;
}

test "api query contract semantic index selection binds the only eligible index" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog = try std.json.parseFromSliceLeaky(V, a,
        \\{"full_text_index_v0":{"type":"full_text"},"_index_aliases":{"type":"embeddings","embedder":{}},
        \\ "_privacy":{},"_privacy_physical":{"type":"embeddings","embedder":{}},
        \\ "_body_emb":{"type":"embeddings","dimension":3,"embedder":{"provider":"antfly","model":"m"}},
        \\ "raw":{"type":"embeddings","dimension":5},
        \\ "ext":{"type":"embeddings","external":true,"dimension":2},
        \\ "splade":{"type":"embeddings","sparse":true,"embedder":{}}}
    , .{});
    // Text: the external index cannot embed it; dense beats sparse.
    try std.testing.expectEqualStrings("_body_emb", (try choose(a, catalog.object, .{ .text = true })).index);
    // Vector: matched by dimension, external allowed.
    try std.testing.expectEqualStrings("ext", (try choose(a, catalog.object, .{ .vector_len = 2 })).index);
    try std.testing.expect(try choose(a, catalog.object, .{ .vector_len = 7 }) == .none);
    // An index without an embedder takes vectors but cannot embed text.
    try std.testing.expectEqualStrings("raw", (try choose(a, catalog.object, .{ .vector_len = 5 })).index);

    const two = try std.json.parseFromSliceLeaky(V, a,
        \\{"a":{"type":"embeddings","dimension":3,"embedder":{}},"b":{"type":"embeddings","dimension":3,"embedder":{}}}
    , .{});
    const ambiguous = try choose(a, two.object, .{ .text = true });
    try std.testing.expectEqual(@as(usize, 2), ambiguous.ambiguous.len);

    var body = try std.json.parseFromSliceLeaky(V, a,
        \\{"indexes":["$auto/index"],"semantic_search":"$auto","embeddings":{"$auto/index":[1,0]},"index_distance_bounds":{"$auto/index":{"max_distance":0.3}},"graph_queries":{"g":{"traverse":{"start":{"result_ref":"$aknn_results.$auto/index"}}}}}
    , .{});
    try std.testing.expect(!try mentionsAuto(a, "{\"fields\":[\"$auto\"]}"));
    try std.testing.expect(!try mentionsAuto(a, "{\"indexes\":[\"$auto\"]}"));
    try body.object.put(a, "table", .{ .string = "logs.$auto" });
    try bindAuto(a, &body, "body_emb");
    try std.testing.expectEqualStrings("body_emb", body.object.get("indexes").?.array.items[0].string);
    try std.testing.expectEqualStrings("logs.$auto", body.object.get("table").?.string);
    // The user's words are left alone.
    try std.testing.expectEqualStrings("$auto", body.object.get("semantic_search").?.string);
    try std.testing.expect(body.object.get("embeddings").?.object.contains("body_emb"));
    try std.testing.expect(body.object.get("index_distance_bounds").?.object.contains("body_emb"));
    try std.testing.expectEqualStrings("$aknn_results.body_emb", body.object.get("graph_queries").?.object.get("g").?.object.get("traverse").?.object.get("start").?.object.get("result_ref").?.string);
}

test "binding an inferred index preserves the precision of unrelated predicates" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const binding = try bindRequest(std.testing.allocator, arena.allocator(),
        \\{"emb":{"type":"embeddings","dimension":2}}
    ,
        \\{"indexes":["$auto/index"],"embeddings":{"$auto/index":[1,0]},"query":{"field":"price","equals":1.12345678901234567890123456}}
    );
    const body = binding.body;
    defer std.testing.allocator.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "1.12345678901234567890123456") != null);
}
