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

//! Data dependencies only. Catalog and ACL validation retain the full graph.
const std = @import("std");
const ast = @import("ast.zig");
const catalog = @import("catalog.zig");

/// Owned concrete adjacency names selected by a bound graph execution.
pub fn selectedIndexes(a: std.mem.Allocator, query: ast.Query, graph: catalog.Graph) ![]const []const u8 {
    if (graph.layered()) {
        const logical = try @import("layers.zig").view(a, graph);
        defer {
            a.free(logical.labels);
            a.free(logical.relationships);
        }
        return selectedIndexes(a, query, logical);
    }
    const Selection = struct {
        a: std.mem.Allocator,
        graph: catalog.Graph,
        names: std.StringHashMapUnmanaged(void) = .empty,
        full: bool = false,
        fn walk(self: *@This(), value: anytype) anyerror!void {
            const T = @TypeOf(value);
            if (T == ast.Clause) switch (value.operation) {
                .match, .project, .unwind, .subquery, .call => {},
                else => self.full = true,
            };
            if (T == ast.Edge) for (self.graph.relationships) |mapping| {
                const matches = value.types.len == 0 or for (value.types) |name| {
                    if (std.mem.eql(u8, name, mapping.name)) break true;
                } else false;
                if (matches) try self.names.put(self.a, mapping.index, {});
            };
            switch (@typeInfo(T)) {
                .pointer => |p| {
                    if (p.size == .one) try self.walk(value.*);
                    if (p.size == .slice and p.child != u8) for (value) |item| try self.walk(item);
                },
                .@"struct" => |fields| inline for (fields.field_names) |name| try self.walk(@field(value, name)),
                .@"union" => switch (value) {
                    inline else => |payload| try self.walk(payload),
                },
                .optional => if (value) |item| {
                    try self.walk(item);
                },
                else => {},
            }
        }
    };
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var selection: Selection = .{ .a = scratch.allocator(), .graph = graph };
    try selection.walk(query);
    if (selection.full) for (graph.relationships) |mapping| {
        try selection.names.put(scratch.allocator(), mapping.index, {});
    };
    const names = try a.alloc([]const u8, selection.names.count());
    var initialized: usize = 0;
    errdefer {
        for (names[0..initialized]) |name| a.free(name);
        a.free(names);
    }
    var found = selection.names.keyIterator();
    for (names) |*name| {
        name.* = try a.dupe(u8, found.next().?.*);
        initialized += 1;
    }
    std.mem.sort([]const u8, names, {}, struct {
        fn less(_: void, l: []const u8, r: []const u8) bool {
            return std.mem.lessThan(u8, l, r);
        }
    }.less);
    return names;
}

const Plan = struct {
    graph: catalog.Graph,
    tables: std.StringHashMapUnmanaged(void) = .empty,
    a: std.mem.Allocator,
    full: bool = false,
    fn table(self: *Plan, label: []const u8) !void {
        if (self.graph.label(label)) |mapped| try self.tables.put(self.a, mapped.table, {});
    }
    /// Direct deletion of a matched relationship uses the producer tables
    /// already visited by the match. An indirect expression or a node can
    /// require incoming-edge checks on any table, so keep the full cohort.
    fn deletesMatchedEdges(previous: ast.Clause, clause: ast.Clause) bool {
        if (previous.operation != .match or clause.operation != .delete) return false;
        const removal = clause.operation.delete;
        if (removal.detach or removal.expressions.len == 0) return false;
        targets: for (removal.expressions) |expression| {
            if (expression.value != .variable) return false;
            for (previous.operation.match.paths) |path| {
                for (path.edges) |edge| {
                    const name = edge.alias orelse continue;
                    if (!edge.variable_length and std.mem.eql(u8, name, expression.value.variable)) continue :targets;
                }
            }
            return false;
        }
        return true;
    }

    fn walk(self: *Plan, value: anytype) anyerror!void {
        const T = @TypeOf(value);
        if (T == []const ast.Clause) {
            for (value, 0..) |clause, i| {
                if (i != 0 and deletesMatchedEdges(value[i - 1], clause)) continue;
                try self.walk(clause);
            }
            return;
        }
        if (T == ast.Path) {
            for (value.nodes) |node| {
                // The executor may anchor a traversal at any node. An unlabeled
                // node can therefore read every catalog table before rejecting
                // an incompatible edge mapping; preserve that execution domain.
                if (node.labels.len == 0) self.full = true;
                for (node.labels) |label| try self.table(label);
                try self.walk(node.properties);
            }
            for (value.edges) |edge| {
                for (self.graph.relationships) |mapping| {
                    const matches = edge.types.len == 0 or for (edge.types) |name| {
                        if (std.mem.eql(u8, name, mapping.name)) break true;
                    } else false;
                    if (matches) {
                        try self.table(mapping.source_label);
                        try self.table(mapping.target_label);
                    }
                }
                try self.walk(edge.properties);
            }
            return;
        }
        // Preserve runtime logical/physical name resolution, including scoped
        // literal targets. Unknown or dynamic targets retain runtime diagnostics.
        if (T == ast.Procedure) {
            if (std.mem.eql(u8, value.name, "antfly.search") and value.args.len == 2) {
                if (searchTarget(value.args[0])) |target| {
                    var found = false;
                    for (self.graph.labels) |label| {
                        const logical = std.mem.eql(u8, if (label.logical_table.len == 0) label.table else label.logical_table, target.name) and
                            std.mem.eql(u8, label.database, target.database) and std.mem.eql(u8, label.namespace, target.namespace);
                        if (logical or (target.physical_alias and std.mem.eql(u8, label.table, target.name))) {
                            found = true;
                            try self.tables.put(self.a, label.table, {});
                        }
                    }
                    if (!found) self.full = true;
                } else self.full = true;
            } else self.full = true;
        }
        if (T == ast.Clause) switch (value.operation) {
            // Deletion can inspect incoming edges in any source table,
            // including DETACH cleanup and derived relationship producers.
            .delete => self.full = true,
            else => {},
        };
        switch (@typeInfo(T)) {
            .pointer => |p| {
                if (p.size == .one) try self.walk(value.*);
                if (p.size == .slice and p.child != u8) for (value) |item| try self.walk(item);
            },
            .@"struct" => |s| inline for (s.field_names) |name| try self.walk(@field(value, name)),
            .@"union" => switch (value) {
                inline else => |payload| try self.walk(payload),
            },
            .optional => if (value) |item| {
                try self.walk(item);
            },
            else => {},
        }
    }
};
const SearchTarget = struct { name: []const u8, database: []const u8 = "default", namespace: []const u8 = "public", physical_alias: bool = false };
fn searchTarget(expr: *const ast.Expr) ?SearchTarget {
    if (expr.value == .literal and expr.value.literal == .string) return .{ .name = expr.value.literal.string, .physical_alias = true };
    if (expr.value != .map) return null;
    var result: SearchTarget = .{ .name = "" };
    var seen: u8 = 0;
    for (expr.value.map) |entry| {
        const bit: u8 = if (std.mem.eql(u8, entry.name, "table")) 1 else if (std.mem.eql(u8, entry.name, "database")) 2 else if (std.mem.eql(u8, entry.name, "namespace")) 4 else continue;
        if (seen & bit != 0 or entry.value.value != .literal) return null;
        seen |= bit;
        const literal = entry.value.value.literal;
        if (literal == .null and bit != 1) continue;
        if (literal != .string) return null;
        switch (bit) {
            1 => result.name = literal.string,
            2 => result.database = literal.string,
            4 => result.namespace = literal.string,
            else => unreachable,
        }
    }
    return if (seen & 1 != 0) result else null;
}
/// Null means unknown: capture the entire cohort. Names are physical tables.
/// Restrict anonymous endpoints to the labels guaranteed by a fixed
/// relationship mapping. Apply the same path to evaluation and to dependency
/// collection so unrelated tables never acquire read guards. A zero-hop
/// match or an ambiguous orientation makes no such guarantee.
pub fn bindFixedEndpoints(a: std.mem.Allocator, query: ast.Query, graph: catalog.Graph) !ast.Query {
    var result = query;
    const clauses = try a.dupe(ast.Clause, query.clauses);
    result.clauses = clauses;
    for (clauses) |*clause| {
        if (clause.operation != .match) continue;
        const paths = try a.dupe(ast.Path, clause.operation.match.paths);
        clause.operation.match.paths = paths;
        for (paths) |*path| {
            if (path.edges.len == 0 or path.nodes.len != path.edges.len + 1) continue;
            var copied: ?[]ast.Node = null;
            for (path.edges, 0..) |edge, i| {
                if (edge.types.len != 1 or edge.variable_length or edge.min_hops != 1 or edge.max_hops != 1) continue;
                const mapping = graph.relationship(edge.types[0]) orelse continue;
                if (edge.direction == .both and !std.mem.eql(u8, mapping.source_label, mapping.target_label)) continue;
                for (0..2) |offset| {
                    const index = i + offset;
                    const node = path.nodes[index];
                    if (node.labels.len != 0 or node.alias != null) continue;
                    if (copied == null) {
                        copied = try a.dupe(ast.Node, path.nodes);
                        path.nodes = copied.?;
                    }
                    const labels = try a.alloc([]const u8, 1);
                    labels[0] = if ((offset == 0) != (edge.direction == .in)) mapping.source_label else mapping.target_label;
                    copied.?[index].labels = labels;
                }
            }
        }
    }
    return result;
}

pub fn required(a: std.mem.Allocator, query: ast.Query, graph: catalog.Graph) !?[]const []const u8 {
    if (graph.layered()) {
        // An overlay table is read wherever the table it overlays is.
        const layers = @import("layers.zig");
        const logical = try layers.view(a, graph);
        defer {
            a.free(logical.labels);
            a.free(logical.relationships);
        }
        const tables = try required(a, query, logical) orelse return null;
        defer a.free(tables);
        var all: std.ArrayList([]const u8) = .empty;
        errdefer all.deinit(a);
        try all.appendSlice(a, tables);
        for (tables) |table| {
            const overlays = try layers.overlayTables(a, graph, table);
            defer a.free(overlays);
            for (overlays) |name| try all.append(a, try a.dupe(u8, name));
        }
        return try all.toOwnedSlice(a);
    }
    var plan: Plan = .{ .a = a, .graph = graph };
    defer plan.tables.deinit(a);
    try plan.walk(query);
    if (plan.full) return null;
    const result = try a.alloc([]const u8, plan.tables.count());
    var keys = plan.tables.keyIterator();
    for (result) |*out| out.* = try a.dupe(u8, keys.next().?.*);
    return result;
}
/// True when a node scan of this statement may carry a property filter, so
/// an owner can answer it from a derived index. Unknown clauses count.
pub fn filtersNodes(query: ast.Query) bool {
    const Walk = struct {
        fn clauses(list: []const ast.Clause) bool {
            for (list) |clause| switch (clause.operation) {
                .match => |match| {
                    if (match.predicate != null) return true;
                    for (match.paths) |path| for (path.nodes) |node| if (node.properties.len != 0) return true;
                },
                .project, .unwind => {},
                else => return true,
            };
            return false;
        }
    };
    if (Walk.clauses(query.clauses)) return true;
    for (query.unions) |arm| if (Walk.clauses(arm.clauses)) return true;
    return false;
}
pub fn contains(tables: ?[]const []const u8, name: []const u8) bool {
    for (tables orelse return true) |table| if (std.mem.eql(u8, name, table)) return true;
    return false;
}

test "fixed anonymous relationship endpoints bind only their own write guards" {
    const a = std.testing.allocator;
    const graph: catalog.Graph = .{ .name = "g", .incarnation = 1, .revision = 1, .labels = &.{ .{ .name = "A", .table = "a" }, .{ .name = "B", .table = "b" }, .{ .name = "C", .table = "c" } }, .relationships = &.{.{ .name = "R", .index = "r", .source_label = "A", .target_label = "B", .stored_type = "r" }} };
    for ([_]struct { query: []const u8, left: ?[]const u8, right: ?[]const u8 }{
        .{ .query = "MATCH ()-[r:R]->() SET r.x = 1", .left = "A", .right = "B" },
        .{ .query = "MATCH ()-[r:R]->() DELETE r", .left = "A", .right = "B" },
        .{ .query = "MATCH ()<-[r:R]-() SET r.x = 1", .left = "B", .right = "A" },
        .{ .query = "MATCH ()-[r:R]-() SET r.x = 1", .left = null, .right = null },
        .{ .query = "MATCH ()-[:R*0..1]->() RETURN 1", .left = null, .right = null },
        .{ .query = "MATCH (x)-[r:R]->() SET r.x = 1", .left = null, .right = "B" },
    }) |case| {
        var diagnostic: @import("compiler.zig").Diagnostic = .{};
        var compiled = try @import("compiler.zig").compile(a, case.query, .{}, &diagnostic);
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const bound = try bindFixedEndpoints(arena.allocator(), compiled.query, graph);
        const nodes = bound.clauses[0].operation.match.paths[0].nodes;
        for ([_]?[]const u8{ case.left, case.right }, 0..) |expected, i| {
            try std.testing.expect(compiled.query.clauses[0].operation.match.paths[0].nodes[i].labels.len == 0);
            if (expected) |name| try std.testing.expectEqualStrings(name, nodes[i].labels[0]) else try std.testing.expectEqual(0, nodes[i].labels.len);
        }
        const tables = try required(arena.allocator(), bound, graph);
        try std.testing.expect(contains(tables, "a") and contains(tables, "b"));
        try std.testing.expectEqual(case.left == null or case.right == null, contains(tables, "c"));
    }
}

test "dependencies retain nested patterns, unions, procedures and write cohorts" {
    const a = std.testing.allocator;
    const graph: catalog.Graph = .{ .name = "g", .incarnation = 1, .revision = 1, .labels = &.{ .{ .name = "A", .table = "a" }, .{ .name = "B", .table = "b" }, .{ .name = "C", .table = "c" } }, .relationships = &.{.{ .name = "R", .index = "r", .source_label = "A", .target_label = "B", .stored_type = "r" }} };
    const Case = struct { query: []const u8, count: ?usize };
    for ([_]Case{
        .{ .query = "MATCH(n:A) SET n.x=1 RETURN n", .count = 1 },
        .{ .query = "MERGE(n:A {x:1}) RETURN n", .count = 1 },
        .{ .query = "MATCH(n:A) DETACH DELETE n", .count = null },
        .{ .query = "MATCH(n:A)-[r:R]->(b:B) DELETE r", .count = 2 },
        .{ .query = "MATCH(n:A)-[r:R]->(b:B) DELETE r,n", .count = null },
        .{ .query = "MATCH(n:A)-[r:R]->(b:B) WITH n AS r DELETE r", .count = null },
        .{ .query = "CALL antfly.search($table,{query:'x'}) YIELD node RETURN node", .count = null },
        .{ .query = "CALL antfly.search({table:'a',namespace:'public'},{query:'x'}) YIELD node RETURN node", .count = 1 },
        .{ .query = "CALL antfly.search({table:'a',database:null},{query:'x'}) YIELD node RETURN node", .count = 1 },
        .{ .query = "CALL antfly.search({table:$table},{query:'x'}) YIELD node RETURN node", .count = null },
        .{ .query = "CALL antfly.search('missing',{query:'x'}) YIELD node RETURN node", .count = null },
        .{ .query = "RETURN 1", .count = 0 },
        .{ .query = "MATCH(n:A) RETURN n", .count = 1 },
        .{ .query = "MATCH(n:A)-[:R]->() RETURN n", .count = null },
        .{ .query = "MATCH(n:A)-[:R]->(m:B) RETURN n", .count = 2 },
        .{ .query = "MATCH(n) RETURN n", .count = null },
        .{ .query = "MATCH(n:A) RETURN EXISTS { MATCH(m:C) RETURN m }", .count = 2 },
        .{ .query = "MATCH(n:A) RETURN n UNION MATCH(n:C) RETURN n", .count = 2 },
        .{ .query = "CREATE(n:A) RETURN n", .count = 1 },
        .{ .query = "CALL antfly.search('a',{query:'x'}) YIELD node RETURN node", .count = 1 },
    }) |case| {
        var diagnostic: @import("compiler.zig").Diagnostic = .{};
        var compiled = try @import("compiler.zig").compile(a, case.query, .{}, &diagnostic);
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const found = try required(arena.allocator(), compiled.query, graph);
        if (case.count) |count| try std.testing.expectEqual(count, found.?.len) else try std.testing.expect(found == null);
    }
}

/// Physical adjacency dependencies. Null deliberately keeps every projection
/// for writes/procedures whose storage dependencies cannot be proved here.
/// Primary rows, scalar layouts, catalog and policy fences are always retained.
pub fn indexesForTable(a: std.mem.Allocator, query: ast.Query, graph: catalog.Graph, table: []const u8) !?[]const []const u8 {
    // Every layer of a label maps the same indexes under the same names.
    if (graph.layered()) {
        const logical = try @import("layers.zig").view(a, graph);
        defer {
            a.free(logical.labels);
            a.free(logical.relationships);
        }
        return indexesForTable(a, query, logical, @import("layers.zig").baseTable(graph, table));
    }
    const Demand = struct {
        a: std.mem.Allocator,
        graph: catalog.Graph,
        table: []const u8,
        names: std.StringHashMapUnmanaged(void) = .empty,
        full: bool = false,
        fn walk(self: *@This(), value: anytype) anyerror!void {
            const T = @TypeOf(value);
            if (T == ast.Clause) switch (value.operation) {
                .match, .project, .unwind, .subquery => {},
                else => self.full = true,
            };
            if (T == ast.Edge) {
                for (self.graph.relationships) |mapping| {
                    if (!std.mem.eql(u8, self.graph.label(mapping.source_label).?.table, self.table)) continue;
                    const matches = value.types.len == 0 or for (value.types) |name| {
                        if (std.mem.eql(u8, name, mapping.name)) break true;
                    } else false;
                    if (matches) try self.names.put(self.a, mapping.index, {});
                }
            }
            switch (@typeInfo(T)) {
                .pointer => |p| {
                    if (p.size == .one) try self.walk(value.*);
                    if (p.size == .slice and p.child != u8) for (value) |item| try self.walk(item);
                },
                .@"struct" => |fields| inline for (fields.field_names) |name| try self.walk(@field(value, name)),
                .@"union" => switch (value) {
                    inline else => |payload| try self.walk(payload),
                },
                .optional => if (value) |item| {
                    try self.walk(item);
                },
                else => {},
            }
        }
    };
    var demand: Demand = .{ .a = a, .graph = graph, .table = table };
    defer demand.names.deinit(a);
    try demand.walk(query);
    if (demand.full) return null;
    const names = try a.alloc([]const u8, demand.names.count());
    var initialized: usize = 0;
    errdefer {
        for (names[0..initialized]) |name| a.free(name);
        a.free(names);
    }
    var keys = demand.names.keyIterator();
    for (names) |*name| {
        name.* = try a.dupe(u8, keys.next().?.*);
        initialized += 1;
    }
    std.mem.sort([]const u8, names, {}, struct {
        fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.less);
    return names;
}

test "physical dependencies retain nested and wildcard edges and fail broad for procedures and writes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const graph: catalog.Graph = .{ .name = "g", .incarnation = 1, .revision = 1, .labels = &.{ .{ .name = "A", .table = "a" }, .{ .name = "B", .table = "b" } }, .relationships = &.{ .{ .name = "R", .index = "r", .source_label = "A", .target_label = "B", .stored_type = "r" }, .{ .name = "S", .index = "s", .source_label = "B", .target_label = "A", .stored_type = "s" } } };
    const Case = struct { query: []const u8, a_count: ?usize, b_count: ?usize };
    for ([_]Case{
        .{ .query = "MATCH(n:A) RETURN n", .a_count = 0, .b_count = 0 },
        .{ .query = "MATCH(n:A)-[:R]->(m:B) RETURN m", .a_count = 1, .b_count = 0 },
        .{ .query = "MATCH(n:A)<-[:R]-(m:B) RETURN m", .a_count = 1, .b_count = 0 },
        .{ .query = "MATCH(n)-[]-(m) RETURN n", .a_count = 1, .b_count = 1 },
        .{ .query = "MATCH ()-[r]->() RETURN r LIMIT 0", .a_count = 1, .b_count = 1 },
        .{ .query = "MATCH(n:A) RETURN EXISTS { MATCH(m:B)-[:S]->(x:A) RETURN x }", .a_count = 0, .b_count = 1 },
        .{ .query = "MATCH(n:A)-[:R]->(m:B) RETURN n UNION MATCH(n:B)-[:S]->(m:A) RETURN n", .a_count = 1, .b_count = 1 },
        .{ .query = "CALL antfly.search($table,{query:'x'}) YIELD node RETURN node", .a_count = null, .b_count = null },
        .{ .query = "MATCH(n:A) SET n.x=1 RETURN n", .a_count = null, .b_count = null },
        .{ .query = "MATCH(n:A) DETACH DELETE n", .a_count = null, .b_count = null },
    }) |case| {
        var diagnostic: @import("compiler.zig").Diagnostic = .{};
        var compiled = try @import("compiler.zig").compile(a, case.query, .{}, &diagnostic);
        defer compiled.deinit();
        const left = try indexesForTable(a, compiled.query, graph, "a");
        const right = try indexesForTable(a, compiled.query, graph, "b");
        try std.testing.expectEqual(case.a_count, if (left) |names| names.len else null);
        try std.testing.expectEqual(case.b_count, if (right) |names| names.len else null);
    }
}

test "index alias search attribution does not invent adjacency reads" {
    const a = std.testing.allocator;
    var diagnostic: @import("compiler.zig").Diagnostic = .{};
    var compiled = try @import("compiler.zig").compile(a, "CALL antfly.search('docs',{query:'hello',indexes:['live']}) YIELD node RETURN node", .{}, &diagnostic);
    defer compiled.deinit();
    const graph: catalog.Graph = .{ .name = "g", .incarnation = 1, .revision = 1, .labels = &.{.{ .name = "Person", .table = "docs" }}, .relationships = &.{.{ .name = "KNOWS", .index = "unrelated", .source_label = "Person", .target_label = "Person", .stored_type = "knows" }} };
    const selected = try selectedIndexes(a, compiled.query, graph);
    defer {
        for (selected) |name| a.free(name);
        a.free(selected);
    }
    try std.testing.expectEqual(@as(usize, 0), selected.len);
}
