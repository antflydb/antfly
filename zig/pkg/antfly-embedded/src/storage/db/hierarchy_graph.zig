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

//! `_hierarchy`, the built-in graph of a document's derivations
//! (docs/design/query-api.md "Hierarchy" / "Graph view").
//!
//! Every edge has type `_contains` and runs from a parent to one child:
//!
//! - a source document to each extracted unit, in `_hierarchy.position` order;
//! - a source document to each member of its other artifacts (non-extraction
//!   assets, and chunks that belong to no unit);
//! - a unit to each chunk derived from it.
//!
//! Sources are named by document id and children by their public artifact id,
//! the same ids `hierarchy.children` returns. Edge metadata carries `position`
//! (the child's navigation position, or the member cursor for members),
//! `revision` (the source hierarchy revision a unit position belongs to) and
//! `artifact` (the producing artifact's name), so Cypher reads them as
//! relationship properties and `ORDER BY c.position` orders children.
//!
//! Nothing is stored: the edges are read from the navigation scans that
//! already serve `hierarchy.children`, so they follow the same visibility,
//! publication and revision rules. Each parent's child list is read once per
//! query and capped at `max_children_per_node`; a parent past the cap fails
//! the query instead of returning a partial list.

const std = @import("std");
const types = @import("types.zig");
const artifact_ids = @import("artifact_ids.zig");
const hierarchy_navigation = @import("../hierarchy_navigation.zig");
const asset_producer_mod = @import("enrichment/asset_producer.zig");
const graph_mod = @import("../../graph/graph.zig");
const edge_stream = @import("../../graph/edge_stream.zig");
const work_budget_mod = @import("../../graph/work_budget.zig");
const node_admission = @import("../../graph/node_admission.zig");

const Allocator = std.mem.Allocator;
const Edge = graph_mod.Edge;
const EdgeDirection = graph_mod.EdgeDirection;

pub const index_name = hierarchy_navigation.builtin_graph_index_name;
pub const edge_type = hierarchy_navigation.contains_edge_type;
/// Children read for one parent before the query fails closed.
pub const max_children_per_node: u32 = 10_000;

pub fn isIndex(name: []const u8) bool {
    return std.mem.eql(u8, name, index_name);
}

const Child = struct {
    target: []const u8,
    position: []const u8,
    revision: ?[]const u8,
    artifact: []const u8,
};

/// Request fields a navigation read inherits from the enclosing query.
pub const ReadContext = struct {
    execution_deadline_ns: ?u64 = null,
    cancellation: ?types.CancellationToken = null,
    identity_read_generation: ?u64 = null,
};

pub fn Source(comptime DB: type) type {
    return struct {
        const Self = @This();

        db: *DB,
        context: ReadContext,
        pinned: ?*DB.CypherPinnedSnapshot = null,
        arena: std.heap.ArenaAllocator,
        children: std.StringHashMapUnmanaged([]const Child) = .empty,

        pub fn init(db: *DB, backing: Allocator, context: ReadContext) Self {
            return .{ .db = db, .context = context, .arena = std.heap.ArenaAllocator.init(backing) };
        }

        pub fn deinit(self: *Self) void {
            self.arena.deinit();
            self.* = undefined;
        }

        fn navigationRequest(self: *Self, parent: []const u8, artifact_name: ?[]const u8) types.SearchRequest {
            const order = struct {
                const fields = [_]types.SortField{ .{ .field = "_hierarchy.position" }, .{ .field = "_id" } };
            };
            return .{
                .hierarchy_children = .{ .parent_id = parent, .parent_level = .source, .level = .unit, .artifact_name = artifact_name },
                .return_mode = .unit,
                .order_by = &order.fields,
                .limit = max_children_per_node + 1,
                .include_stored = false,
                .include_all_fields = false,
                .fields = &.{},
                .execution_deadline_ns = self.context.execution_deadline_ns,
                .cancellation = self.context.cancellation,
                .identity_read_generation = self.context.identity_read_generation,
            };
        }

        /// Appends one navigation page as children, keeping hits `keep` admits.
        fn appendNavigation(
            self: *Self,
            out: *std.ArrayListUnmanaged(Child),
            parent: []const u8,
            artifact_name: ?[]const u8,
            stream: ?DB.HierarchyChunkStream,
        ) !void {
            const arena = self.arena.allocator();
            // An absent or hidden parent reads as no children.
            const request = self.navigationRequest(parent, artifact_name);
            var result = try self.db.hierarchyGraphNavigation(self.arena.child_allocator, request, self.pinned, stream);
            defer result.deinit();
            if (result.hits.len > max_children_per_node) return error.QueryCandidateBudgetExceeded;
            for (result.hits) |hit| {
                const ref = hit.artifact_ref orelse continue;
                if (hit.sort_values.len != 2 or hit.sort_values[0] != .string or hit.sort_values[1] != .string) continue;
                const position = hit.sort_values[0].string;
                const revision: ?[]const u8 = if (hierarchy_navigation.parsePositionForArtifact(ref.name, position)) |parsed|
                    try std.fmt.allocPrint(arena, "source@{s}", .{parsed.source_revision})
                else |_|
                    null;
                try out.append(arena, .{
                    .target = try arena.dupe(u8, hit.sort_values[1].string),
                    .position = try arena.dupe(u8, position),
                    .revision = revision,
                    .artifact = try arena.dupe(u8, ref.name),
                });
                if (out.items.len > max_children_per_node) return error.QueryCandidateBudgetExceeded;
            }
        }

        /// Children of `key`, read once per query.
        pub fn childrenOf(self: *Self, key: []const u8) ![]const Child {
            if (self.children.get(key)) |cached| return cached;
            const arena = self.arena.allocator();
            var out = std.ArrayListUnmanaged(Child).empty;
            const ref = try artifact_ids.graphArtifactRef(arena, key);
            const enrichments = if (self.pinned) |cut| cut.hierarchy_enrichments else self.db.core.index_manager.enrichments.items;
            if (ref) |artifact| {
                // Units contain the chunks derived from them; other
                // artifacts are leaves.
                if (artifact.kind == .asset) if (artifact.unit_id) |unit_id| {
                    for (enrichments) |entry| {
                        if (entry.kind != .chunk or !std.mem.eql(u8, entry.source_artifact_name, artifact.name)) continue;
                        try self.appendNavigation(&out, artifact.document_id, entry.name, .{ .unit_id = unit_id });
                    }
                };
            } else {
                try self.appendNavigation(&out, key, null, null);
                for (enrichments) |entry| {
                    switch (entry.kind) {
                        .chunk => try self.appendNavigation(&out, key, entry.name, .{ .unit_id = null }),
                        .asset => {
                            var config = try asset_producer_mod.parseProducerConfig(arena, entry.producer_json);
                            defer config.deinit(arena);
                            // Extraction members are the units read above.
                            if (config.type == .document_extraction) continue;
                            try self.appendNavigation(&out, key, entry.name, null);
                        },
                        else => {},
                    }
                }
            }
            const owned_key = try arena.dupe(u8, key);
            const list = try out.toOwnedSlice(arena);
            try self.children.put(arena, owned_key, list);
            return list;
        }

        /// The parent of `key`, or null for a source document.
        pub fn parentOf(self: *Self, key: []const u8) !?[]const u8 {
            const arena = self.arena.allocator();
            const artifact = (try artifact_ids.graphArtifactRef(arena, key)) orelse return null;
            if (artifact.kind == .chunk) if (artifact.unit_id) |unit_id| {
                if (artifact.source) |source| if (source.kind == .asset) {
                    return try artifact_ids.artifactPublicIdAlloc(arena, .{
                        .document_id = artifact.document_id,
                        .name = source.name,
                        .kind = .asset,
                        .unit_id = source.unit_id orelse unit_id,
                    });
                };
                const enrichments = if (self.pinned) |cut| cut.hierarchy_enrichments else self.db.core.index_manager.enrichments.items;
                for (enrichments) |entry| {
                    if (entry.kind != .chunk or !std.mem.eql(u8, entry.name, artifact.name) or entry.source_artifact_name.len == 0) continue;
                    return try artifact_ids.artifactPublicIdAlloc(arena, .{ .document_id = artifact.document_id, .name = try arena.dupe(u8, entry.source_artifact_name), .kind = .asset, .unit_id = unit_id });
                }
                return null;
            };
            return artifact.document_id;
        }

        fn typeSelected(edge_types: []const []const u8) bool {
            if (edge_types.len == 0) return true;
            for (edge_types) |kind| if (std.mem.eql(u8, kind, edge_type)) return true;
            return false;
        }

        fn edgeAlloc(a: Allocator, source: []const u8, child: Child) !Edge {
            const metadata = blk: {
                var out: std.Io.Writer.Allocating = .init(a);
                errdefer out.deinit();
                var json: std.json.Stringify = .{ .writer = &out.writer };
                try json.beginObject();
                try json.objectField("position");
                try json.write(child.position);
                if (child.revision) |revision| {
                    try json.objectField("revision");
                    try json.write(revision);
                }
                try json.objectField("artifact");
                try json.write(child.artifact);
                try json.endObject();
                break :blk try out.toOwnedSlice();
            };
            errdefer a.free(metadata);
            const source_copy = try a.dupe(u8, source);
            errdefer a.free(source_copy);
            const target_copy = try a.dupe(u8, child.target);
            errdefer a.free(target_copy);
            // Each child has one parent, so the child id names the edge.
            const edge_id = try a.dupe(u8, child.target);
            errdefer a.free(edge_id);
            return .{
                .edge_id = edge_id,
                .source = source_copy,
                .target = target_copy,
                .edge_type = try a.dupe(u8, edge_type),
                .weight = 1,
                .created_at = 0,
                .updated_at = 0,
                .metadata = metadata,
            };
        }

        /// `_contains` edges at `key`, children in position order. Fails with
        /// the graph index's own budget errors past `max_edges`/`max_bytes`.
        pub fn edgesAlloc(
            self: *Self,
            a: Allocator,
            key: []const u8,
            edge_types: []const []const u8,
            direction: EdgeDirection,
            max_edges: usize,
            max_bytes: usize,
        ) ![]Edge {
            var out = std.ArrayListUnmanaged(Edge).empty;
            errdefer {
                for (out.items) |edge| graph_mod.GraphIndex.freeEdge(a, edge);
                out.deinit(a);
            }
            if (!typeSelected(edge_types)) return try out.toOwnedSlice(a);
            var bytes: usize = 0;
            if (direction == .in or direction == .both) {
                if (try self.parentOf(key)) |parent| {
                    for (try self.childrenOf(parent)) |child| {
                        if (!std.mem.eql(u8, child.target, key)) continue;
                        try appendBounded(a, &out, &bytes, try edgeAlloc(a, parent, child), max_edges, max_bytes);
                        break;
                    }
                }
            }
            if (direction == .out or direction == .both) {
                for (try self.childrenOf(key)) |child| {
                    try appendBounded(a, &out, &bytes, try edgeAlloc(a, key, child), max_edges, max_bytes);
                }
            }
            return try out.toOwnedSlice(a);
        }

        fn appendBounded(a: Allocator, out: *std.ArrayListUnmanaged(Edge), bytes: *usize, edge: Edge, max_edges: usize, max_bytes: usize) !void {
            errdefer graph_mod.GraphIndex.freeEdge(a, edge);
            if (out.items.len + 1 > max_edges) return error.GraphExploredEdgesBudgetExceeded;
            bytes.* +|= edge.source.len + edge.target.len + edge.edge_type.len + edge.metadata.len + edge.edge_id.len;
            if (bytes.* > max_bytes) return error.GraphExploredEdgeBytesBudgetExceeded;
            try out.append(a, edge);
        }

        /// One Cypher adjacency page. The list is read whole, so the cursor
        /// is the offset of the next edge in it.
        pub fn cypherPage(
            self: *Self,
            a: Allocator,
            key: []const u8,
            edge_types: []const []const u8,
            direction: EdgeDirection,
            cursor: ?graph_mod.CypherEdgeScanCursor,
            limits: graph_mod.EdgePageLimits,
        ) !graph_mod.CypherEdgePage {
            if (limits.max_edges == 0 or limits.max_scanned_rows == 0) return error.GraphExploredEdgesBudgetExceeded;
            if (limits.max_owned_bytes == 0) return error.GraphExploredEdgeBytesBudgetExceeded;
            const start: usize = if (cursor) |value| std.fmt.parseInt(usize, value.resume_hex, 16) catch return error.InvalidQueryRequest else 0;
            var incoming: ?Child = null;
            var parent_key: []const u8 = "";
            var outgoing: []const Child = &.{};
            if (typeSelected(edge_types)) {
                if (direction != .out) {
                    if (try self.parentOf(key)) |parent| {
                        parent_key = parent;
                        for (try self.childrenOf(parent)) |child| {
                            if (std.mem.eql(u8, child.target, key)) {
                                incoming = child;
                                break;
                            }
                        }
                    }
                }
                if (direction != .in) outgoing = try self.childrenOf(key);
            }
            const incoming_count: usize = @intFromBool(incoming != null);
            const count = incoming_count + outgoing.len;
            var out = std.ArrayListUnmanaged(Edge).empty;
            errdefer {
                for (out.items) |edge| graph_mod.GraphIndex.freeEdge(a, edge);
                out.deinit(a);
            }
            var owned_bytes: usize = 0;
            var index = @min(start, count);
            while (index < count and index - start < limits.max_scanned_rows and out.items.len < limits.max_edges) : (index += 1) {
                const inbound = index < incoming_count;
                const child = if (inbound) incoming.? else outgoing[index - incoming_count];
                const source = if (inbound) parent_key else key;
                if (limits.peer_key) |peer| {
                    if (!std.mem.eql(u8, if (inbound) source else child.target, peer)) continue;
                }
                try out.ensureUnusedCapacity(a, 1);
                const edge = try edgeAlloc(a, source, child);
                const size = edge.source.len + edge.target.len + edge.edge_type.len + edge.metadata.len + edge.edge_id.len;
                if (size > limits.max_owned_bytes - owned_bytes) {
                    graph_mod.GraphIndex.freeEdge(a, edge);
                    if (out.items.len == 0) return error.GraphExploredEdgeBytesBudgetExceeded;
                    break;
                }
                out.appendAssumeCapacity(edge);
                owned_bytes += size;
            }
            const next: ?graph_mod.CypherEdgeScanCursor = if (index < count) .{ .resume_hex = try std.fmt.allocPrint(a, "{x}", .{index}) } else null;
            errdefer if (next) |value| a.free(value.resume_hex);
            return .{ .edges = try out.toOwnedSlice(a), .next_cursor = next, .owned_bytes = owned_bytes, .scanned_rows = index - @min(start, count) };
        }

        // -- reader adapters ------------------------------------------------

        pub fn readers(self: *Self) Readers {
            return .{ .traversal = .{ .source = self }, .path = .{ .source = self }, .pattern = .{ .source = self } };
        }

        pub const Readers = struct { traversal: TraversalReader, path: PathReader, pattern: PatternReader };

        const unbounded_edges: usize = max_children_per_node + 1;
        const unbounded_bytes: usize = std.math.maxInt(usize);

        fn openStream(self: *Self, a: Allocator, key: []const u8, kinds: []const []const u8, direction: EdgeDirection) !edge_stream.Stream {
            return edge_stream.Stream.init(a, Stream{ .source = self, .key = key, .kinds = kinds, .direction = direction });
        }

        const Stream = struct {
            source: *Self,
            key: []const u8,
            kinds: []const []const u8,
            direction: EdgeDirection,
            cursor: ?graph_mod.CypherEdgeScanCursor = null,
            done: bool = false,

            pub fn nextPage(self: *@This(), a: Allocator, count: usize, bytes: usize) !?[]Edge {
                if (self.done) return null;
                const page = try self.source.cypherPage(a, self.key, self.kinds, self.direction, self.cursor, .{ .max_edges = count, .max_owned_bytes = bytes });
                if (self.cursor) |*cursor| cursor.deinit(a);
                self.cursor = page.next_cursor;
                self.done = self.cursor == null;
                return page.edges;
            }

            pub fn deinit(self: *@This(), a: Allocator) void {
                if (self.cursor) |*cursor| cursor.deinit(a);
            }
        };

        pub const TraversalReader = struct {
            source: *Self,
            pub fn openEdgeStream(self: @This(), a: Allocator, key: []const u8, kinds: []const []const u8, direction: EdgeDirection) !edge_stream.Stream {
                return self.source.openStream(a, key, kinds, direction);
            }
            pub fn getEdges(self: @This(), a: Allocator, key: []const u8, direction: EdgeDirection) ![]Edge {
                return try self.source.edgesAlloc(a, key, &.{}, direction, unbounded_edges, unbounded_bytes);
            }
            pub fn getEdgesBoundedForTraversal(self: @This(), a: Allocator, key: []const u8, edge_types: []const []const u8, direction: EdgeDirection, max_edges: usize, max_bytes: usize) ![]Edge {
                return try self.source.edgesAlloc(a, key, edge_types, direction, max_edges, max_bytes);
            }
            pub fn freeEdges(_: @This(), a: Allocator, edges: []Edge) void {
                graph_mod.GraphIndex.freeEdges(a, edges);
            }
        };

        pub const PathReader = struct {
            source: *Self,
            pub fn openEdgeStream(self: @This(), a: Allocator, key: []const u8, kinds: []const []const u8, direction: EdgeDirection) !edge_stream.Stream {
                return self.source.openStream(a, key, kinds, direction);
            }
            pub fn getEdges(self: @This(), a: Allocator, key: []const u8, direction: EdgeDirection) ![]Edge {
                return try self.source.edgesAlloc(a, key, &.{}, direction, unbounded_edges, unbounded_bytes);
            }
            pub fn getEdgesBoundedForPath(self: @This(), a: Allocator, key: []const u8, edge_types: []const []const u8, direction: EdgeDirection, max_edges: usize, max_bytes: usize) ![]Edge {
                return try self.source.edgesAlloc(a, key, edge_types, direction, max_edges, max_bytes);
            }
            pub fn freeEdges(_: @This(), a: Allocator, edges: []Edge) void {
                graph_mod.GraphIndex.freeEdges(a, edges);
            }
        };

        /// Pattern reads stay inside the query's own table.
        pub const PatternReader = struct {
            source: *Self,
            pub fn supportsTupleProbes(_: @This()) bool {
                return false;
            }
            pub fn routingIndexTable(_: @This(), _: ?[]const u8) ?[]const u8 {
                return null;
            }
            pub fn canonicalizeTable(_: @This(), table: ?[]const u8) ?[]const u8 {
                return table;
            }
            pub fn openPatternEdgeStream(self: @This(), a: Allocator, table: ?[]const u8, key: []const u8, kinds: []const []const u8, direction: EdgeDirection, _: bool) !edge_stream.Stream {
                if (table != null) return edge_stream.Stream.empty(a);
                return self.source.openStream(a, key, kinds, direction);
            }
            pub fn getEdges(self: @This(), a: Allocator, table: ?[]const u8, key: []const u8, edge_types: []const []const u8, direction: EdgeDirection) ![]Edge {
                if (table != null) return try a.alloc(Edge, 0);
                return try self.source.edgesAlloc(a, key, edge_types, direction, unbounded_edges, unbounded_bytes);
            }
            pub fn getEdgesBounded(self: @This(), a: Allocator, table: ?[]const u8, key: []const u8, edge_types: []const []const u8, direction: EdgeDirection, max_edges: usize, max_bytes: usize) ![]Edge {
                if (table != null) return try a.alloc(Edge, 0);
                return try self.source.edgesAlloc(a, key, edge_types, direction, max_edges, max_bytes);
            }
            pub fn freeEdges(_: @This(), a: Allocator, edges: []Edge) void {
                graph_mod.GraphIndex.freeEdges(a, edges);
            }
            pub fn probeEdgesBounded(_: @This(), _: Allocator, _: ?[]const u8, _: []const graph_mod.EdgeProbe, _: usize) ![]?Edge {
                return error.UnsupportedQueryRequest;
            }
            pub fn probeEdgesBoundedWithBudget(_: @This(), _: Allocator, _: ?[]const u8, _: []const graph_mod.EdgeProbe, _: usize, _: *work_budget_mod.WorkBudget) ![]?Edge {
                return error.UnsupportedQueryRequest;
            }
            pub fn freeProbedEdges(_: @This(), a: Allocator, edges: []?Edge) void {
                graph_mod.GraphIndex.freeProbedEdges(a, edges);
            }
        };
    };
}

/// Admits an artifact node exactly when its source document is admitted, so
/// row authorization and node filters on the source govern its derivations.
pub const SourceDocumentAdmission = struct {
    inner: node_admission.NodeAdmission,

    pub fn iface(self: *SourceDocumentAdmission) node_admission.NodeAdmission {
        return .{ .ctx = self, .external_targets = self.inner.external_targets, .filter_many = filterMany };
    }

    fn filterMany(ctx: ?*anyopaque, alloc: Allocator, nodes: []const node_admission.NodeRef) anyerror![]bool {
        const self: *SourceDocumentAdmission = @ptrCast(@alignCast(ctx.?));
        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const sources = try arena.alloc(node_admission.NodeRef, nodes.len);
        for (nodes, sources) |node, *source| {
            source.* = node;
            if (node.table != null) continue;
            if (try artifact_ids.graphArtifactRef(arena, node.key)) |artifact| source.key = artifact.document_id;
        }
        return try self.inner.filterAlloc(alloc, sources);
    }
};
