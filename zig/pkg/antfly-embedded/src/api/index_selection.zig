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

const A = std.mem.Allocator;
const V = std.json.Value;

/// Lowering's index name for a semantic retriever without one. Index names
/// cannot start with `$`, so it never collides with a real index.
pub const auto_index = "$auto";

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

/// Eligible indexes, in catalog order: embeddings indexes that can embed
/// text at query time (managed, not external) for `text`; dense indexes of
/// the vector's dimension for `vector_len`. Dense indexes win over sparse
/// ones when both exist.
pub fn choose(a: A, indexes: std.json.ObjectMap, need: Need) !Choice {
    var dense = std.ArrayListUnmanaged([]const u8).empty;
    var sparse = std.ArrayListUnmanaged([]const u8).empty;
    var it = indexes.iterator();
    while (it.next()) |entry| {
        const name = entry.key_ptr.*;
        if (name.len == 0 or name[0] == '_') continue;
        const config = entry.value_ptr.*;
        if (config != .object) continue;
        const kind = config.object.get("type") orelse continue;
        if (kind != .string or !std.mem.eql(u8, kind.string, "embeddings")) continue;
        const external = flag(config.object.get("external"));
        const is_sparse = flag(config.object.get("sparse"));
        if (need.text and external) continue;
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

/// Subtrees holding user query text; a request's words are never names.
const text_keys = [_][]const u8{ "semantic_search", "query", "full_text_search", "filter_query", "exclusion_query", "_full_text_queries" };

/// Replaces the placeholder in index names, keys and result-set names
/// (`$aknn_results.$auto`) throughout a lowered request.
pub fn bindAuto(a: A, value: *V, index: []const u8) !void {
    try bindAutoDepth(a, value, index, 0);
}

fn bindAutoDepth(a: A, value: *V, index: []const u8, depth: usize) !void {
    if (depth > 64) return error.InvalidQueryRequest;
    switch (value.*) {
        .string => |text| value.* = .{ .string = try bindName(a, text, index) },
        .array => |*array| for (array.items) |*item| try bindAutoDepth(a, item, index, depth + 1),
        .object => |*object| {
            var rebuilt: std.json.ObjectMap = .empty;
            var it = object.iterator();
            while (it.next()) |entry| {
                var child = entry.value_ptr.*;
                const skip = for (text_keys) |key| {
                    if (std.mem.eql(u8, entry.key_ptr.*, key)) break true;
                } else false;
                if (!skip) try bindAutoDepth(a, &child, index, depth + 1);
                try rebuilt.put(a, try bindName(a, entry.key_ptr.*, index), child);
            }
            value.* = .{ .object = rebuilt };
        },
        else => {},
    }
}

fn bindName(a: A, text: []const u8, index: []const u8) ![]const u8 {
    if (std.mem.eql(u8, text, auto_index)) return index;
    if (std.mem.endsWith(u8, text, "." ++ auto_index)) {
        return std.fmt.allocPrint(a, "{s}{s}", .{ text[0 .. text.len - auto_index.len], index });
    }
    return text;
}

/// Whether a lowered request still asks for automatic selection.
pub fn mentionsAuto(body: []const u8) bool {
    return std.mem.indexOf(u8, body, "\"" ++ auto_index ++ "\"") != null or
        std.mem.indexOf(u8, body, "." ++ auto_index ++ "\"") != null;
}

test "api query contract semantic index selection binds the only eligible index" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalog = try std.json.parseFromSliceLeaky(V, a,
        \\{"full_text_index_v0":{"type":"full_text"},"_index_aliases":{},
        \\ "body_emb":{"type":"embeddings","dimension":3},
        \\ "ext":{"type":"embeddings","external":true,"dimension":2},
        \\ "splade":{"type":"embeddings","sparse":true}}
    , .{});
    // Text: the external index cannot embed it; dense beats sparse.
    try std.testing.expectEqualStrings("body_emb", (try choose(a, catalog.object, .{ .text = true })).index);
    // Vector: matched by dimension, external allowed.
    try std.testing.expectEqualStrings("ext", (try choose(a, catalog.object, .{ .vector_len = 2 })).index);
    try std.testing.expect(try choose(a, catalog.object, .{ .vector_len = 7 }) == .none);

    const two = try std.json.parseFromSliceLeaky(V, a,
        \\{"a":{"type":"embeddings","dimension":3},"b":{"type":"embeddings","dimension":3}}
    , .{});
    const ambiguous = try choose(a, two.object, .{ .text = true });
    try std.testing.expectEqual(@as(usize, 2), ambiguous.ambiguous.len);

    var body = try std.json.parseFromSliceLeaky(V, a,
        \\{"indexes":["$auto"],"semantic_search":"$auto","embeddings":{"$auto":[1,0]},"graph_queries":{"g":{"traverse":{"start":{"result_ref":"$aknn_results.$auto"}}}}}
    , .{});
    try bindAuto(a, &body, "body_emb");
    try std.testing.expectEqualStrings("body_emb", body.object.get("indexes").?.array.items[0].string);
    // The user's words are left alone.
    try std.testing.expectEqualStrings("$auto", body.object.get("semantic_search").?.string);
    try std.testing.expect(body.object.get("embeddings").?.object.contains("body_emb"));
    try std.testing.expectEqualStrings("$aknn_results.body_emb", body.object.get("graph_queries").?.object.get("g").?.object.get("traverse").?.object.get("start").?.object.get("result_ref").?.string);
}
