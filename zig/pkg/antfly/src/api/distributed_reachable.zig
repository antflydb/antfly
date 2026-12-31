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
//! Traverse the graph readers retained by the ranked statement. Reserve
//! filter slots before capture, then bind exact membership once all owners
//! are pinned and the acquisition fences have been released.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const query_authorization = @import("query_authorization.zig");
const db_mod = @import("antfly_local_sources").api_local_graph.db_mod;
const graph_query_mod = @import("antfly_local_sources").graph_query;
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

/// A matching JSON string or escaped key only warrants parsing.
/// Only predicate positions can request graph readers.
pub fn hasPredicate(a: std.mem.Allocator, req: types.SearchRequest) !bool {
    if (!requestHasLeaf(req)) return false;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    return (try parse(arena.allocator(), req)).specs.len != 0;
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

const Parsed = struct {
    documents: []const ?Document,
    leaves: []const *Value,
    specs: []const Spec,
};

fn parse(arena: std.mem.Allocator, req: types.SearchRequest) !Parsed {
    // Collect: filter, exclusion, each binding, each list filter.
    const slot_count = 2 + req.doc_filter_bindings.len + req.list_filters.len;
    const documents = try arena.alloc(?Document, slot_count);
    @memset(documents, null);
    var leaves = std.ArrayListUnmanaged(*Value).empty;
    for (0..slot_count) |slot| {
        const json = slotJson(req, slot);
        if (!leafPresent(json)) continue;
        documents[slot] = .{ .root = std.json.parseFromSliceLeaky(Value, arena, json, .{}) catch |err| {
            return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
        } };
        try collectLeaves(arena, &documents[slot].?.root, &documents[slot].?.leaves, 0);
        try leaves.appendSlice(arena, documents[slot].?.leaves.items);
    }

    const specs = try arena.alloc(Spec, leaves.items.len);
    for (leaves.items, specs) |leaf, *spec| {
        const body = leaf.object.get("reachable").?;
        spec.* = record_reader.parseFromValueLeaky(Spec, arena, body, .{}) catch |err| {
            return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
        };
        if (spec.index.len == 0 or spec.start.keys.len == 0) return error.InvalidQueryRequest;
        if (spec.max_depth == 0 or spec.max_depth > 8) return error.InvalidQueryRequest;
    }
    return .{ .documents = documents, .leaves = leaves.items, .specs = specs };
}

/// Owner-side authorization must be independent of any membership still
/// being computed. A single negative traversal can be resolved first.
pub fn validatePinnedScope(alloc: std.mem.Allocator, req: types.SearchRequest) !void {
    if (req.document_authority_mode != .none or req.resolved_doc_filter != null or req.resolved_text_doc_filter != null)
        return error.UnsupportedQueryRequest;
    var temporary = std.heap.ArenaAllocator.init(alloc);
    defer temporary.deinit();
    for ([_][]const u8{ req.authorization_filter_query_json, req.exclusion_query_json }, 0..) |json, slot| {
        if (json.len == 0) continue;
        const node = std.json.parseFromSliceLeaky(Value, temporary.allocator(), json, .{}) catch |err| {
            return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
        };
        if (node != .object) return error.InvalidQueryRequest;
        try validateIndependent(node, slot == 1, 0);
    }
}

fn validateIndependent(node: Value, allow_direct: bool, depth: usize) !void {
    if (depth > max_depth) return error.InvalidQueryRequest;
    switch (node) {
        .array => |array| for (array.items) |item| try validateIndependent(item, false, depth + 1),
        .object => |object| {
            if (object.contains("ref")) return error.UnsupportedQueryRequest;
            if (object.contains("reachable") and (!allow_direct or object.count() != 1))
                return error.UnsupportedQueryRequest;
            for (object.values()) |item| try validateIndependent(item, false, depth + 1);
        },
        else => {},
    }
}

/// The names borrow the caller's arena until owner capture completes.
pub fn graphIndexes(arena: std.mem.Allocator, req: types.SearchRequest) ![]const []const u8 {
    if (!requestHasLeaf(req)) return &.{};
    const parsed = try parse(arena, req);
    var names = std.StringArrayHashMapUnmanaged(void).empty;
    for (parsed.specs) |spec| try names.put(arena, spec.index, {});
    return names.keys();
}

/// Preserve each filter's structure and scope during admission. An empty
/// membership uses match_none because the public doc_id list must be nonempty.
pub fn reserveScope(alloc: std.mem.Allocator, req: *types.SearchRequest) !Rewrite {
    if (!requestHasLeaf(req.*)) return .{};
    var temporary = std.heap.ArenaAllocator.init(alloc);
    defer temporary.deinit();
    const parsed = try parse(temporary.allocator(), req.*);
    if (parsed.leaves.len == 0) return .{};
    for (parsed.leaves) |leaf| leaf.* = try docIdLeaf(temporary.allocator(), &.{});
    return publish(alloc, req, parsed.documents);
}

fn publish(alloc: std.mem.Allocator, req: *types.SearchRequest, documents: []const ?Document) !Rewrite {
    var rewrite: Rewrite = .{};
    errdefer rewrite.deinit(alloc);
    // Commit only after every rewritten filter and binding is owned.
    var next = req.*;
    var bindings: ?[]types.NamedDocFilterBinding = null;
    var list_filters: ?[]types.ListFilter = null;
    for (documents, 0..) |maybe_document, slot| {
        const document = maybe_document orelse continue;
        if (document.leaves.items.len == 0) continue;
        const encoded = try std.json.Stringify.valueAlloc(alloc, document.root, .{});
        rewrite.new_strings.append(alloc, encoded) catch |err| {
            alloc.free(encoded);
            return err;
        };
        switch (slot) {
            0 => next.filter_query_json = encoded,
            1 => next.exclusion_query_json = encoded,
            else => if (slot - 2 < next.doc_filter_bindings.len) {
                if (bindings == null) {
                    const copy = try alloc.dupe(types.NamedDocFilterBinding, next.doc_filter_bindings);
                    rewrite.new_doc_filter_bindings = copy;
                    bindings = copy;
                }
                bindings.?[slot - 2].filter_query_json = encoded;
            } else {
                if (list_filters == null) {
                    const copy = try alloc.dupe(types.ListFilter, next.list_filters);
                    rewrite.new_list_filters = copy;
                    list_filters = copy;
                }
                list_filters.?[slot - 2 - next.doc_filter_bindings.len].filter_query_json = encoded;
            },
        }
    }
    if (bindings) |value| next.doc_filter_bindings = value;
    if (list_filters) |value| next.list_filters = value;
    next.parsed_filter = null;
    next.parsed_exclusion = null;
    next.parsed_filters = null;
    req.* = next;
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

const local = @import("antfly_local_sources");
const retained = local.storage_statement_read_fence.RetainedGraphRead;
const checkDeadline = local.api_local_query_contract.checkQueryDeadline;
const Keys = std.StringArrayHashMapUnmanaged(void);

/// The reader owns the statement proof for each group and authorizes
/// producer and vertex keys at that cut. Outgoing adjacency follows the
/// captured key route.
/// Incoming adjacency needs an independent continuation on every owner.
pub fn resolvePinned(alloc: std.mem.Allocator, graph_reader: anytype, table_name: []const u8, req: *types.SearchRequest) !Rewrite {
    if (!requestHasLeaf(req.*)) return .{};
    try query_authorization.checkCoordinator(req);
    try validatePinnedScope(alloc, req.*);
    const limits = req.graph_execution_limits;
    try limits.validate();
    var owned_work = local.graph_work_budget.WorkBudget.initWithLimits(limits);
    const work = req.graph_work_budget orelse &owned_work;
    var memory = local.graph_work_budget.RetainedAllocator{ .backing = alloc, .budget = work };
    var temporary = std.heap.ArenaAllocator.init(memory.allocator());
    defer temporary.deinit();
    var traversal = Traversal{
        .alloc = memory.allocator(),
        .arena = temporary.allocator(),
        .table = table_name,
        .req = req,
        .work = work,
        .distinct = local.graph_pattern.DistinctBudget.init(limits.max_distinct_identities, limits.max_distinct_state_bytes),
    };
    const documents = traversal.run(graph_reader) catch |err| {
        if (err == error.OutOfMemory and memory.denied) return error.GraphWorkBudgetExceeded;
        return err;
    };
    if (documents.len == 0) return .{};
    // Never install a partially authorized leaf into the caller's predicate.
    try query_authorization.checkCoordinator(req);
    return publish(alloc, req, documents);
}

const Traversal = struct {
    alloc: std.mem.Allocator,
    arena: std.mem.Allocator,
    table: []const u8,
    req: *const types.SearchRequest,
    work: *local.graph_work_budget.WorkBudget,
    distinct: local.graph_pattern.DistinctBudget,

    excluded: Keys = .empty,
    visible: std.StringArrayHashMapUnmanaged(bool) = .empty,

    fn run(self: *@This(), reader: anytype) ![]const ?Document {
        const parsed = try parse(self.arena, self.req.*);
        if (parsed.leaves.len == 0) return &.{};
        if (reader.groupCount() == 0) return error.CatalogGenerationChanged;
        defer self.excluded.deinit(self.alloc);
        defer self.visible.deinit(self.alloc);
        for (self.req.exclude_doc_ids) |key| try self.exclude(key);

        // The only permitted graph-dependent exclusion is a single root
        // leaf. Resolve it under the immutable owner scope, then prevent
        // its output from acting as seeds, producers or hops in any list.
        const negative = if (parsed.documents[1]) |document| document.leaves.items.len != 0 else false;
        const negative_index = if (parsed.documents[0]) |document| document.leaves.items.len else 0;
        if (negative) try self.walk(reader, parsed.leaves[negative_index], parsed.specs[negative_index], true);
        for (parsed.leaves, parsed.specs, 0..) |leaf, spec, index| {
            if (negative and index == negative_index) continue;
            try self.walk(reader, leaf, spec, false);
        }
        return parsed.documents;
    }

    fn exclude(self: *@This(), key: []const u8) !void {
        try checkDeadline(self.req.*);
        if (key.len == 0 or key.len > 65536) return error.InvalidQueryRequest;
        try self.excluded.put(self.alloc, key, {});
        try self.work.checkIntermediateStates(self.excluded.count(), graph_query_mod.graph_metric_candidate_limit);
    }

    fn walk(self: *@This(), reader: anytype, leaf: *Value, spec: Spec, negative: bool) !void {
        try checkDeadline(self.req.*);
        try self.work.consumeAnchors(spec.start.keys.len);
        self.visible.clearRetainingCapacity();
        // The insertion order is the breadth-first queue. Seed all
        // starts before exploring so cycles cannot rediscover a root.
        var seen: Keys = .empty;
        defer seen.deinit(self.alloc);
        for (spec.start.keys) |key| try self.stage(key);
        try self.authorize(reader, 0);
        for (spec.start.keys) |key| try self.discover(&seen, key);
        const first = if (spec.include_start) 0 else seen.count();
        var begin: usize = 0;
        for (0..spec.max_depth) |_| {
            const end = seen.count();
            if (begin == end) break;
            for (begin..end) |i| {
                // Appending neighbors may relocate the map's key array.
                const key = seen.keys()[i];
                if (spec.direction != .in) try self.scan(reader, spec, key, null, &seen);
                if (spec.direction != .out) {
                    for (0..reader.groupCount()) |group| try self.scan(reader, spec, key, group, &seen);
                }
            }
            begin = end;
        }
        const keys = seen.keys()[first..];
        leaf.* = try docIdLeaf(self.arena, keys);
        if (negative) for (keys) |key| try self.exclude(key);
    }

    // Cache both decisions per traversal. Denied vertices and producer
    // probes consume the same work and retained-memory budgets as hops.
    fn stage(self: *@This(), key: []const u8) !void {
        try checkDeadline(self.req.*);
        if (key.len == 0 or key.len > 65536) return error.InvalidQueryRequest;
        if (self.excluded.contains(key) or self.visible.contains(key)) return;
        try self.work.checkIntermediateStates(self.visible.count() + 1, graph_query_mod.graph_metric_candidate_limit);
        try self.work.consumeNode();
        try self.distinct.consume(.{ .table = self.table, .key = key });
        try self.visible.put(self.alloc, try self.arena.dupe(u8, key), false);
    }

    fn authorize(self: *@This(), reader: anytype, begin: usize) !void {
        const keys = self.visible.keys();
        var start = begin;
        while (start < keys.len) {
            try query_authorization.checkCoordinator(self.req);
            var end = start;
            var bytes: usize = 0;
            while (end < keys.len and end - start < 256 and bytes + keys[end].len <= 256 * 1024) : (end += 1)
                bytes += keys[end].len;
            const decisions = reader.authorizeGraphKeys(self.alloc, keys[start..end], self.req) catch |err|
                return query_authorization.coordinatorFailure(self.req, err);
            defer self.alloc.free(decisions);
            try query_authorization.checkCoordinator(self.req);
            if (decisions.len != end - start) return error.InvalidRemoteResponse;
            @memcpy(self.visible.values()[start..end], decisions);
            start = end;
        }
    }

    fn discover(self: *@This(), seen: *Keys, key: []const u8) !void {
        const index = self.visible.getIndex(key) orelse return;
        if (!self.visible.values()[index]) return;
        try seen.put(self.alloc, self.visible.keys()[index], {});
    }

    fn scan(self: *@This(), reader: anytype, spec: Spec, key: []const u8, incoming_group: ?usize, seen: *Keys) !void {
        var request: retained.Request = .{
            .index = spec.index,
            .key = key,
            .edge_types = spec.edge_types,
            .direction = if (incoming_group == null) .out else .in,
            .execution_deadline_ns = self.req.execution_deadline_ns,
            .cancellation = self.req.cancellation,
        };
        defer if (request.cursor) |*cursor| cursor.deinit(self.alloc);
        var proof: ?retained.Proof = null;
        while (true) {
            try checkDeadline(self.req.*);
            request.limits = .{
                .max_edges = @max(1, @min(128, self.work.edgeLimit())),
                .max_scanned_rows = @max(1, @min(4096, self.work.remaining_physical_edges)),
                .max_owned_bytes = @max(1, @min(4 << 20, self.work.edgeByteLimit())),
            };
            try query_authorization.checkCoordinator(self.req);
            try request.check();
            const pending = if (incoming_group) |group|
                reader.pageAt(self.alloc, group, request)
            else
                reader.page(self.alloc, request);
            var result = pending catch |err| return query_authorization.coordinatorFailure(self.req, err);
            defer result.deinit(self.alloc);
            try query_authorization.checkCoordinator(self.req);
            try result.proof.validate();
            if (proof) |prior| if (!std.meta.eql(prior, result.proof)) return error.CatalogGenerationChanged;
            proof = result.proof;
            const page = &result.page;
            if (page.edges.len > request.limits.max_edges or page.owned_bytes > request.limits.max_owned_bytes or
                page.scanned_rows > request.limits.max_scanned_rows) return error.InvalidRemoteResponse;
            if (page.byte_limit_hit and (page.edges.len == 0 or page.next_cursor == null)) return error.GraphWorkBudgetExceeded;
            if (page.next_cursor != null and page.scanned_rows == 0) return error.InvalidRemoteResponse;
            try self.work.consumePhysicalEdges(page.scanned_rows);
            try self.work.consumeEdges(page.edges.len);
            try self.work.consumeEdgeBytes(page.owned_bytes);
            const producers = result.owner_documents orelse return error.SqlStatementSnapshotRequired;
            if (producers.len != page.edges.len) return error.InvalidRemoteResponse;
            const begin = self.visible.count();
            const local_edges = try self.alloc.alloc(bool, page.edges.len);
            defer self.alloc.free(local_edges);
            @memset(local_edges, false);
            const outgoing = incoming_group == null;
            for (page.edges, producers, local_edges) |edge, owners, *is_local| {
                if (owners.len == 0 or edge.edge_type.len == 0) return error.InvalidRemoteResponse;
                for (owners) |owner| if (owner.len == 0) return error.InvalidRemoteResponse;
                if (!std.mem.eql(u8, key, if (outgoing) edge.source else edge.target)) return error.InvalidRemoteResponse;
                const allowed = for (spec.edge_types) |kind| {
                    if (std.mem.eql(u8, edge.edge_type, kind)) break true;
                } else spec.edge_types.len == 0;
                if (!allowed) return error.InvalidRemoteResponse;
                var scratch = local.graph_metadata_tables.Scratch.init(self.alloc, null);
                defer scratch.deinit();
                const source = try scratch.table(edge.metadata, "source_table");
                const target = try scratch.table(edge.metadata, "target_table");
                if (!local.graph_metadata_tables.inlineEndpointsAreLocal(source, target, self.table)) continue;
                is_local.* = true;
                for (owners) |owner| try self.stage(owner);
                try self.stage(if (outgoing) edge.target else edge.source);
            }
            try self.authorize(reader, begin);
            for (page.edges, producers, local_edges) |edge, owners, is_local| {
                if (!is_local) continue;
                // An edge may have several producing documents, independent
                // of either endpoint. At least one must be visible.
                for (owners) |owner| {
                    if (self.visible.get(owner) orelse false) break;
                } else continue;
                try self.discover(seen, if (outgoing) edge.target else edge.source);
            }
            const next = page.next_cursor orelse break;
            if (next.direction != request.direction) return error.InvalidRemoteResponse;
            if (request.cursor) |*cursor| {
                if (cursor.type_index == next.type_index and cursor.at_phase_start == next.at_phase_start and
                    std.mem.eql(u8, cursor.edge_type, next.edge_type) and std.mem.eql(u8, cursor.adjacent_key, next.adjacent_key) and
                    std.mem.eql(u8, cursor.edge_id, next.edge_id) and std.mem.eql(u8, cursor.owner_document, next.owner_document) and
                    std.mem.eql(u8, cursor.physical_resume_key orelse "", next.physical_resume_key orelse ""))
                    return error.InvalidRemoteResponse;
                cursor.deinit(self.alloc);
            }
            request.cursor = next;
            page.next_cursor = null;
        }
    }
};

// The table-read consumer owns these tests. The implementation inventory
// imports this module as well when the linked suites run together.
pub const ConsumerTests = struct {
    test "distributed reachable ignores ordinary values and recognizes escaped predicates" {
        const a = std.testing.allocator;
        try std.testing.expect(!try hasPredicate(a, .{ .filter_query_json =
            \\{"term":"reachable","field":"label"}
        }));
        try std.testing.expect(try hasPredicate(a, .{ .exclusion_query_json =
            \\{"\u0072eachable":{"index":"g","start":{"keys":["x"]}}}
        }));
    }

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

    test "distributed reachable pins owner pages across cycles, exclusions and incoming edges" {
        const Reader = struct {
            calls: usize = 0,
            key_reads: usize = 0,
            drift: bool = false,
            denied: []const u8 = "",
            malformed: bool = false,
            revoke: enum { never, keys, outgoing, incoming, failed_page } = .never,
            revoked: bool = false,

            fn check(ptr: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (self.revoked) return error.Forbidden;
            }

            pub fn authorizeGraphKeys(self: *@This(), a: std.mem.Allocator, keys: []const []const u8, coordinator: *const types.SearchRequest) ![]bool {
                self.key_reads += 1;
                if (self.revoke != .never) try std.testing.expect(coordinator.derived_release != null);
                if (self.revoke == .keys) self.revoked = true;
                if (self.malformed) return a.alloc(bool, 0);
                const decisions = try a.alloc(bool, keys.len);
                errdefer a.free(decisions);
                for (keys, decisions) |key, *decision| {
                    try std.testing.expect(!std.mem.eql(u8, key, "hidden"));
                    decision.* = !std.mem.eql(u8, self.denied, key);
                }
                return decisions;
            }
            pub fn groupCount(_: *@This()) usize {
                return 2;
            }
            fn one(a: std.mem.Allocator, from: []const u8, to: []const u8, metadata: []const u8) !retained.Page {
                var edges = [_]retained.graph.Edge{.{ .source = from, .target = to, .edge_type = "R", .weight = 1, .metadata = metadata, .created_at = 1, .updated_at = 1 }};
                const producer: []const u8 = if (std.mem.eql(u8, to, "c") or std.mem.eql(u8, from, "x")) "p" else from;
                var owners = [_][]u8{@constCast(producer)};
                var groups = [_][][]u8{&owners};
                const borrowed: retained.Page = .{
                    .proof = .{ .source_sequence = 5, .source_graph_sequence = 4, .applied_sequence = 4, .config_hash = 1, .graph_generation = 1, .reverse_generation = 1, .owner_generation = 1, .ownership_fingerprint = 1, .ttl_read_at_ns = 1 },
                    .page = .{ .edges = &edges, .scanned_rows = 1, .owned_bytes = 256 },
                    .owner_documents = &groups,
                };
                return borrowed.clone(a);
            }
            pub fn page(self: *@This(), a: std.mem.Allocator, request: retained.Request) !retained.Page {
                self.calls += 1;
                if (self.revoke == .outgoing or self.revoke == .failed_page) self.revoked = true;
                if (self.revoke == .failed_page) return error.CatalogGenerationChanged;
                try std.testing.expect(request.direction == .out);
                if (std.mem.eql(u8, request.key, "z")) return one(a, "z", "y", "");
                if (std.mem.eql(u8, request.key, "b")) return one(a, "b", "a", "");
                if (std.mem.eql(u8, request.key, "c")) return one(a, "c", "d", "");
                try std.testing.expectEqualStrings("a", request.key);
                if (request.cursor) |cursor| {
                    try std.testing.expectEqualStrings("b", cursor.adjacent_key);
                    var result = try one(a, "a", "c", "");
                    if (self.drift) result.proof.source_sequence += 1;
                    return result;
                }
                var result = try one(a, "a", "b", "");
                errdefer result.deinit(a);
                const kind = try a.dupe(u8, "R");
                errdefer a.free(kind);
                result.page.next_cursor = .{ .direction = .out, .type_index = 0, .edge_type = kind, .adjacent_key = try a.dupe(u8, "b") };
                return result;
            }
            pub fn pageAt(self: *@This(), a: std.mem.Allocator, group: usize, request: retained.Request) !retained.Page {
                self.calls += 1;
                if (self.revoke == .incoming) self.revoked = true;
                try std.testing.expect(request.direction == .in and request.cursor == null);
                try std.testing.expectEqualStrings("z", request.key);
                return if (group == 0) one(a, "hidden", "z", "{\"source_table\":\"other\"}") else one(a, "x", "z", "");
            }
        };
        const a = std.testing.allocator;
        const original: types.SearchRequest = .{
            .filter_query_json =
            \\{"bool":{"must":[{"reachable":{"index":"g","start":{"keys":["a"]},"max_depth":2,"edge_types":["R"]}}]}}
            ,
            .exclusion_query_json =
            \\{"reachable":{"index":"g","start":{"keys":["z"]},"direction":"in","include_start":true}}
            ,
        };
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const names = try graphIndexes(arena.allocator(), original);
        try std.testing.expectEqual(1, names.len);
        try std.testing.expectEqualStrings("g", names[0]);
        var reserved = original;
        var scope = try reserveScope(a, &reserved);
        defer scope.deinit(a);
        try std.testing.expect(!requestHasLeaf(reserved));
        try std.testing.expectEqualStrings("{\"match_none\":{}}", reserved.exclusion_query_json);
        var reader = Reader{};
        var req = original;
        var rewrite = try resolvePinned(a, &reader, "docs", &req);
        defer rewrite.deinit(a);
        try std.testing.expectEqual(6, reader.calls);
        try std.testing.expectEqualStrings(
            \\{"bool":{"must":[{"doc_id":["b","c","d"]}]}}
        , req.filter_query_json);
        try std.testing.expectEqualStrings("{\"doc_id\":[\"z\",\"x\"]}", req.exclusion_query_json);

        // Row decisions at the pinned cut cannot revive a withdrawn source
        // grant. Do not follow a cursor, query the next owner, retry a stale
        // route or install even the negative leaf after revocation.
        for ([_]Reader{
            .{ .revoked = true },
            .{ .revoke = .keys },
            .{ .revoke = .outgoing },
            .{ .revoke = .incoming },
            .{ .revoke = .failed_page },
        }) |fixture| {
            var gated = fixture;
            var pending_read = original;
            if (gated.revoke != .incoming) pending_read.exclusion_query_json = "";
            const before = pending_read;
            pending_read.derived_release = types.SearchRequest.DerivedRelease.init(&gated, Reader.check);
            try std.testing.expectError(error.Forbidden, resolvePinned(a, &gated, "docs", &pending_read));
            try std.testing.expectEqual(@as(usize, if (fixture.revoked) 0 else 1), gated.key_reads);
            try std.testing.expectEqual(@as(usize, if (fixture.revoked or gated.revoke == .keys) 0 else 1), gated.calls);
            try std.testing.expectEqualStrings(before.exclusion_query_json, pending_read.exclusion_query_json);
            try std.testing.expectEqualStrings(before.filter_query_json, pending_read.filter_query_json);
        }

        // Foreign targets are outside this traversal even when an
        // authenticated coordinator has a cross-table authorization hook.
        const Foreign = struct {
            fn authorize(_: ?*const anyopaque, _: std.mem.Allocator, _: []const u8) !types.GraphTableReadAuthorization {
                return error.TestUnexpectedResult;
            }
        };
        var same_table = original;
        same_table.graph_table_read_authorizer = .{ .ctx = null, .authorize_table = Foreign.authorize };
        var authorized = try resolvePinned(a, &reader, "docs", &same_table);
        defer authorized.deinit(a);
        try std.testing.expectEqualStrings(req.filter_query_json, same_table.filter_query_json);
        try std.testing.expectEqualStrings(req.exclusion_query_json, same_table.exclusion_query_json);

        // Seed rejection prevents any adjacency probes. A hidden hop
        // or a hidden producer prevents c from revealing descendant d.
        var scoped: types.SearchRequest = .{
            .filter_query_json = original.filter_query_json,
            .authorization_filter_query_json =
            \\{"term":{"tenant":"restricted"}}
            ,
            .exclusion_query_json =
            \\{"doc_id":["blocked"]}
            ,
        };
        var pending = scoped;
        var prepared = try reserveScope(a, &pending);
        defer prepared.deinit(a);
        try std.testing.expectEqualStrings(scoped.authorization_filter_query_json, pending.authorization_filter_query_json);
        try std.testing.expectEqualStrings(scoped.exclusion_query_json, pending.exclusion_query_json);
        for ([_][]const u8{ "a", "c", "p" }) |denied| {
            var gated = Reader{ .denied = denied };
            var probe = scoped;
            var filtered = try resolvePinned(a, &gated, "docs", &probe);
            defer filtered.deinit(a);
            if (std.mem.eql(u8, denied, "a")) {
                try std.testing.expectEqual(0, gated.calls);
                try std.testing.expectEqualStrings(
                    \\{"bool":{"must":[{"match_none":{}}]}}
                , probe.filter_query_json);
            } else {
                try std.testing.expectEqual(3, gated.calls);
                try std.testing.expectEqualStrings(
                    \\{"bool":{"must":[{"doc_id":["b"]}]}}
                , probe.filter_query_json);
            }
        }
        var incoming = original;
        var no_producer = Reader{ .denied = "p" };
        var filtered_incoming = try resolvePinned(a, &no_producer, "docs", &incoming);
        defer filtered_incoming.deinit(a);
        try std.testing.expectEqualStrings(
            \\{"doc_id":["z"]}
        , incoming.exclusion_query_json);

        var negative = scoped;
        negative.exclusion_query_json =
            \\{"reachable":{"index":"g","start":{"keys":["c"]},"include_start":true}}
        ;
        var excluded = try resolvePinned(a, &reader, "docs", &negative);
        defer excluded.deinit(a);
        try std.testing.expectEqualStrings(
            \\{"doc_id":["c","d"]}
        , negative.exclusion_query_json);
        try std.testing.expectEqualStrings(
            \\{"bool":{"must":[{"doc_id":["b"]}]}}
        , negative.filter_query_json);

        var hard = scoped;
        hard.exclude_doc_ids = &.{"p"};
        var explicit = try resolvePinned(a, &reader, "docs", &hard);
        defer explicit.deinit(a);
        try std.testing.expectEqualStrings(negative.filter_query_json, hard.filter_query_json);

        const calls = reader.calls;
        var malformed = Reader{ .malformed = true };
        try std.testing.expectError(error.InvalidRemoteResponse, resolvePinned(a, &malformed, "docs", &scoped));
        try std.testing.expectEqual(0, malformed.calls);
        for ([_][]const u8{
            \\{"ref":"pending"}
            ,
            \\{"bool":{"must_not":[{"reachable":{"index":"g","start":{"keys":["a"]}}}]}}
            ,
        }) |unsupported| {
            var probe = scoped;
            probe.exclusion_query_json = unsupported;
            try std.testing.expectError(error.UnsupportedQueryRequest, resolvePinned(a, &reader, "docs", &probe));
            probe = scoped;
            probe.authorization_filter_query_json = unsupported;
            try std.testing.expectError(error.UnsupportedQueryRequest, resolvePinned(a, &reader, "docs", &probe));
        }
        scoped.authorization_filter_query_json = original.exclusion_query_json;
        try std.testing.expectError(error.UnsupportedQueryRequest, resolvePinned(a, &reader, "docs", &scoped));
        try std.testing.expectEqual(calls, reader.calls);
        try std.testing.expectEqualStrings(original.filter_query_json, scoped.filter_query_json);

        var both: types.SearchRequest = .{
            .list_filters = &.{.{ .list = "text", .filter_query_json =
            \\{"reachable":{"index":"g","start":{"keys":["z"]},"direction":"both"}}
            }},
        };
        var list = try resolvePinned(a, &reader, "docs", &both);
        defer list.deinit(a);
        try std.testing.expectEqualStrings("{\"doc_id\":[\"y\",\"x\"]}", both.list_filters[0].filter_query_json);

        req = original;
        req.graph_execution_limits.max_explored_edges = 4;
        try std.testing.expectError(error.GraphWorkBudgetExceeded, resolvePinned(a, &reader, "docs", &req));
        try std.testing.expectEqualStrings(original.filter_query_json, req.filter_query_json);
        req = original;
        reader.drift = true;
        try std.testing.expectError(error.CatalogGenerationChanged, resolvePinned(a, &reader, "docs", &req));
        const cancelled = std.atomic.Value(bool).init(true);
        req.cancellation = types.CancellationToken.fromAtomic(&cancelled);
        try std.testing.expectError(error.Cancelled, resolvePinned(a, &reader, "docs", &req));
        req.cancellation = null;
        req.execution_deadline_ns = 0;
        try std.testing.expectError(error.Timeout, resolvePinned(a, &reader, "docs", &req));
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
