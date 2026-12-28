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

//! Coordinator resolution of `reachable` filter leaves on multi-group tables.
//!
//! A shard resolves `reachable` against its own graph index, which on a
//! multi-group table holds only the edges whose source it owns; a traversal
//! that leaves the shard would stop there. The coordinator instead runs every
//! `reachable` leaf of a request as one batch of cross-range traversals, then
//! rewrites each leaf into an exact `doc_id` leaf (or `match_none`) before the
//! request fans out, so shards only ever see resolved membership.

const std = @import("std");
const query_authorization = @import("query_authorization.zig");
const db_mod = @import("antfly_local_sources").api_local_graph.db_mod;
const graph_query_mod = @import("antfly_local_sources").graph_query;
const raft_mod = @import("../raft/mod.zig");
const table_catalog = @import("table_catalog.zig");
const distributed_graph = @import("distributed_graph.zig");

const types = db_mod.types;
const Value = std.json.Value;

/// Strings and slices the rewrite allocated. The request only borrows them,
/// and the original buffers stay with their owner.
pub const Rewrite = struct {
    new_strings: std.ArrayListUnmanaged([]const u8) = .empty,
    new_doc_filter_bindings: ?[]const types.NamedDocFilterBinding = null,
    new_list_filters: ?[]const types.ListFilter = null,

    pub fn deinit(self: *Rewrite, alloc: std.mem.Allocator) void {
        for (self.new_strings.items) |value| alloc.free(value);
        self.new_strings.deinit(alloc);
        if (self.new_doc_filter_bindings) |value| alloc.free(value);
        if (self.new_list_filters) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub fn leafPresent(json: []const u8) bool {
    // A Unicode escape can encode any letter of a JSON object key.
    return std.mem.indexOf(u8, json, "\\u") != null or std.mem.indexOf(u8, json, "\"reachable\"") != null;
}

pub fn requestHasLeaf(req: types.SearchRequest) bool {
    if (leafPresent(req.filter_query_json)) return true;
    if (leafPresent(req.exclusion_query_json)) return true;
    for (req.doc_filter_bindings) |binding| if (leafPresent(binding.filter_query_json)) return true;
    for (req.list_filters) |entry| if (leafPresent(entry.filter_query_json)) return true;
    return false;
}

const Spec = struct {
    index: []const u8,
    start: struct { keys: []const []const u8 },
    edge_types: []const []const u8 = &.{},
    direction: enum { out, in, both } = .out,
    max_depth: u8 = 1,
    include_start: bool = false,
};

/// One parsed filter string and the `reachable` leaves found in it.
const Document = struct {
    root: Value,
    leaves: std.ArrayListUnmanaged(*Value) = .empty,
};

/// Resolves every `reachable` leaf in `req` through the distributed graph
/// executor and points `req` at rewritten filter strings. Traversals for all
/// leaves run as one cross-range batch.
pub fn resolve(
    alloc: std.mem.Allocator,
    catalog: table_catalog.CatalogSource,
    worker: distributed_graph.Worker,
    table_name: []const u8,
    req: *types.SearchRequest,
    consistency: raft_mod.ReadConsistency,
) !Rewrite {
    var rewrite: Rewrite = .{};
    errdefer rewrite.deinit(alloc);
    if (!requestHasLeaf(req.*)) return rewrite;

    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Collect: filter, exclusion, each binding, each list filter.
    const slot_count = 2 + req.doc_filter_bindings.len + req.list_filters.len;
    const documents = try arena.alloc(?Document, slot_count);
    @memset(documents, null);
    var leaves = std.ArrayListUnmanaged(*Value).empty;
    for (0..slot_count) |slot| {
        const json = slotJson(req.*, slot);
        if (!leafPresent(json)) continue;
        documents[slot] = .{ .root = std.json.parseFromSliceLeaky(Value, arena, json, .{}) catch |err| {
            return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
        } };
        try collectLeaves(arena, &documents[slot].?.root, &documents[slot].?.leaves, 0);
        try leaves.appendSlice(arena, documents[slot].?.leaves.items);
    }
    if (leaves.items.len == 0) return rewrite;

    const specs = try arena.alloc(Spec, leaves.items.len);
    const graph_queries = try arena.alloc(types.NamedGraphQuery, leaves.items.len);
    for (leaves.items, specs, graph_queries, 0..) |leaf, *spec, *graph_query, i| {
        const body = leaf.object.get("reachable").?;
        spec.* = std.json.parseFromValueLeaky(Spec, arena, body, .{}) catch |err| {
            return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
        };
        if (spec.index.len == 0 or spec.start.keys.len == 0) return error.InvalidQueryRequest;
        if (spec.max_depth == 0 or spec.max_depth > 8) return error.InvalidQueryRequest;
        graph_query.* = .{
            .name = try std.fmt.allocPrint(arena, "reachable_{d}", .{i}),
            .query = .{
                .query_type = .traverse,
                .index_name = spec.index,
                .start_nodes = .{ .keys = spec.start.keys },
                .params = .{
                    .edge_types = spec.edge_types,
                    .direction = switch (spec.direction) {
                        .out => .out,
                        .in => .in,
                        .both => .both,
                    },
                    .max_depth = spec.max_depth,
                    // One past the cap: a full window means the traversal
                    // was cut short and the membership set would be wrong.
                    .max_results = graph_query_mod.graph_metric_candidate_limit + 1,
                },
            },
        };
    }

    const graph_req = traversalRequest(req.*, graph_queries);
    const empty_base: types.SearchResult = .{ .alloc = alloc, .hits = &.{}, .total_hits = 0 };
    const results = try distributed_graph.executeCrossRange(alloc, catalog, worker, table_name, graph_req, empty_base, consistency);
    defer {
        for (results) |*result| result.deinit(alloc);
        alloc.free(results);
    }
    if (results.len != leaves.items.len) return error.InvalidQueryRequest;

    for (leaves.items, specs, results) |leaf, spec, result| {
        if (result.truncated or result.nodes.len > graph_query_mod.graph_metric_candidate_limit) {
            return error.GraphWorkBudgetExceeded;
        }
        var ids = std.StringArrayHashMapUnmanaged(void).empty;
        if (spec.include_start) for (spec.start.keys) |key| try ids.put(arena, key, {});
        for (result.nodes) |node| {
            // `reachable` is a same-table predicate.
            if (node.table) |node_table| if (!std.mem.eql(u8, node_table, table_name)) continue;
            if (ids.contains(node.key)) continue;
            try ids.put(arena, try arena.dupe(u8, node.key), {});
        }
        leaf.* = try docIdLeaf(arena, ids.keys());
    }

    // Point the request at the rewritten strings.
    var bindings: ?[]types.NamedDocFilterBinding = null;
    var list_filters: ?[]types.ListFilter = null;
    for (documents, 0..) |maybe_document, slot| {
        const document = maybe_document orelse continue;
        const encoded = try std.json.Stringify.valueAlloc(alloc, document.root, .{});
        rewrite.new_strings.append(alloc, encoded) catch |err| {
            alloc.free(encoded);
            return err;
        };
        switch (slot) {
            0 => req.filter_query_json = encoded,
            1 => req.exclusion_query_json = encoded,
            else => if (slot - 2 < req.doc_filter_bindings.len) {
                if (bindings == null) {
                    const copy = try alloc.dupe(types.NamedDocFilterBinding, req.doc_filter_bindings);
                    rewrite.new_doc_filter_bindings = copy;
                    bindings = copy;
                }
                bindings.?[slot - 2].filter_query_json = encoded;
            } else {
                if (list_filters == null) {
                    const copy = try alloc.dupe(types.ListFilter, req.list_filters);
                    rewrite.new_list_filters = copy;
                    list_filters = copy;
                }
                list_filters.?[slot - 2 - req.doc_filter_bindings.len].filter_query_json = encoded;
            },
        }
    }
    if (bindings) |value| req.doc_filter_bindings = value;
    if (list_filters) |value| req.list_filters = value;
    return rewrite;
}

fn slotJson(req: types.SearchRequest, slot: usize) []const u8 {
    if (slot == 0) return req.filter_query_json;
    if (slot == 1) return req.exclusion_query_json;
    if (slot - 2 < req.doc_filter_bindings.len) return req.doc_filter_bindings[slot - 2].filter_query_json;
    return req.list_filters[slot - 2 - req.doc_filter_bindings.len].filter_query_json;
}

const max_depth: usize = 64;

fn collectLeaves(arena: std.mem.Allocator, value: *Value, out: *std.ArrayListUnmanaged(*Value), depth: usize) !void {
    if (depth > max_depth) return error.InvalidQueryRequest;
    switch (value.*) {
        .array => |*array| for (array.items) |*item| try collectLeaves(arena, item, out, depth + 1),
        .object => |*object| {
            if (object.get("reachable") != null) {
                try out.append(arena, value);
                return;
            }
            inline for (.{ "conjuncts", "disjuncts" }) |key| {
                if (object.getPtr(key)) |children| try collectLeaves(arena, children, out, depth + 1);
            }
            if (object.getPtr("bool")) |bool_query| if (bool_query.* == .object) {
                inline for (.{ "filter", "must", "should", "must_not" }) |branch| {
                    if (bool_query.object.getPtr(branch)) |children| try collectLeaves(arena, children, out, depth + 1);
                }
            };
        },
        else => {},
    }
}

fn docIdLeaf(arena: std.mem.Allocator, ids: []const []const u8) !Value {
    var object = std.json.ObjectMap.empty;
    if (ids.len == 0) {
        try object.put(arena, "match_none", .{ .object = .empty });
        return .{ .object = object };
    }
    var array = std.json.Array.init(arena);
    try array.ensureTotalCapacity(ids.len);
    for (ids) |id| array.appendAssumeCapacity(.{ .string = id });
    try object.put(arena, "doc_id", .{ .array = array });
    return .{ .object = object };
}

// The table-read consumer owns these tests. The implementation inventory
// imports this module as well when the linked suites run together.
pub const ConsumerTests = struct {
    test "distributed reachable collects nested leaves and rewrites them to doc_id" {
        const alloc = std.testing.allocator;
        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var root = try std.json.parseFromSliceLeaky(Value, arena,
            \\{"bool":{"filter":[{"term":{"path":"k","term":"v"}},{"reachable":{"index":"g","start":{"keys":["a"]}}}],"must_not":[{"conjuncts":[{"reachable":{"index":"g","start":{"keys":["b"]}}}]}]}}
        , .{});
        var leaves = std.ArrayListUnmanaged(*Value).empty;
        try collectLeaves(arena, &root, &leaves, 0);
        try std.testing.expectEqual(@as(usize, 2), leaves.items.len);
        leaves.items[0].* = try docIdLeaf(arena, &.{ "x", "y" });
        leaves.items[1].* = try docIdLeaf(arena, &.{});
        const encoded = try std.json.Stringify.valueAlloc(alloc, root, .{});
        defer alloc.free(encoded);
        try std.testing.expectEqualStrings(
            \\{"bool":{"filter":[{"term":{"path":"k","term":"v"}},{"doc_id":["x","y"]}],"must_not":[{"conjuncts":[{"match_none":{}}]}]}}
        , encoded);
    }
};

fn traversalRequest(req: types.SearchRequest, graph_queries: []const types.NamedGraphQuery) types.SearchRequest {
    return query_authorization.derive(req, .authorized_rows, .{
        .graph_queries = graph_queries,
        .graph_execution_limits = req.graph_execution_limits,
        .limit = 0,
    });
}

test "artifact graph expansion applies row constraints during reachable membership" {
    const fixture = @import("query_authorization_test.zig");
    var revoked = false;
    var parent = fixture.request(&revoked);
    parent.filter_query_json =
        \\{"reachable":{"index":"edges","start":{"keys":["visible"]}}}
    ;
    const child = traversalRequest(parent, &.{});
    try fixture.expectInherited(parent, child, &revoked, parent.authorization_filter_query_json);
    try std.testing.expect(!requestHasLeaf(child));
}
