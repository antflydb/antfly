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
const root = @import("root.zig");
const b = root.backend;
const v = root.value;
const A = std.mem.Allocator;

const definition =
    \\{"labels":[
    \\  {"name":"Node","table":"base"},
    \\  {"name":"NodeBranch","table":"branch","overlay_of":"Node","tombstone":"deleted"}],
    \\ "relationships":[
    \\  {"name":"CALLS","index":"g","source_label":"Node","target_label":"Node","stored_type":"calls"},
    \\  {"name":"CALLS_BRANCH","index":"g","source_label":"NodeBranch","target_label":"Node","stored_type":"calls"}]}
;

/// Two physical tables behind one owner interface. Pages hold two items so
/// every statement crosses native page and layer boundaries.
const Fixture = struct {
    const Edge = struct { table: []const u8, source: []const u8, target: []const u8 };
    graph: root.catalog.Graph,
    nodes: []const v.Node,
    edges: []const Edge,
    filtered_scans: usize = 0,
    /// Offer pair seeks, batched expansion and owner counts as well.
    rich: bool = false,
    pair_seeks: usize = 0,
    batches: usize = 0,
    counts: usize = 0,
    vtable: b.Backend.VTable = undefined,

    fn cast(ptr: *anyopaque) *Fixture {
        return @ptrCast(@alignCast(ptr));
    }
    fn bind(ptr: *anyopaque, _: A, graph: root.catalog.Graph) !void {
        // Owners must see every layer, not the statement's view.
        if (graph.labels.len != cast(ptr).graph.labels.len) return error.CatalogGenerationChanged;
    }
    fn checkpoint(_: *anyopaque) !void {}
    fn offset(after: ?[]const u8) !usize {
        return if (after) |text| try std.fmt.parseInt(usize, text, 10) else 0;
    }
    fn page(comptime T: type, a: A, all: []const T, after: ?[]const u8) !b.Page(T) {
        const start = try offset(after);
        const end = @min(all.len, start + 2);
        return .{ .items = all[start..end], .next = if (end < all.len) try std.fmt.allocPrint(a, "{d}", .{end}) else null };
    }
    fn scan(ptr: *anyopaque, a: A, table: []const u8, after: ?[]const u8, _: usize) !b.Page(*const v.Node) {
        return scanWhere(ptr, a, table, &.{}, after, 0);
    }
    fn scanWhere(ptr: *anyopaque, a: A, table: []const u8, filters: []const b.PropertyFilter, after: ?[]const u8, _: usize) !b.Page(*const v.Node) {
        const self = cast(ptr);
        if (filters.len != 0) self.filtered_scans += 1;
        var out: std.ArrayList(*const v.Node) = .empty;
        next: for (self.nodes) |*node| {
            if (!std.mem.eql(u8, node.identity.table, table)) continue;
            for (filters) |filter| {
                const value = (v.Value{ .node = node }).property(filter.property);
                // Other filters stay candidate restrictions the runtime rechecks.
                if (filter.op != .eq or filter.value != .string) continue;
                if (value != .string or !std.mem.eql(u8, value.string, filter.value.string)) continue :next;
            }
            try out.append(a, node);
        }
        return page(*const v.Node, a, try out.toOwnedSlice(a), after);
    }
    fn get(ptr: *anyopaque, _: A, identity: v.Identity) !?*const v.Node {
        for (cast(ptr).nodes) |*node| if (node.identity.eql(identity)) return node;
        return null;
    }
    fn expand(ptr: *anyopaque, a: A, mapping: root.catalog.Relationship, identity: v.Identity, direction: root.ast.Direction, after: ?[]const u8, _: usize) !b.Page(*const v.Relationship) {
        const self = cast(ptr);
        const source_table = self.graph.label(mapping.source_label).?.table;
        const target_table = self.graph.label(mapping.target_label).?.table;
        var out: std.ArrayList(*const v.Relationship) = .empty;
        for (self.edges) |edge| {
            if (!std.mem.eql(u8, edge.table, source_table)) continue;
            const outgoing = direction != .in and std.mem.eql(u8, identity.table, source_table) and std.mem.eql(u8, identity.key, edge.source);
            const incoming = direction != .out and std.mem.eql(u8, identity.table, target_table) and std.mem.eql(u8, identity.key, edge.target);
            if (!outgoing and !incoming) continue;
            const relationship = try a.create(v.Relationship);
            relationship.* = .{ .identity = .{ .table = source_table, .key = try std.fmt.allocPrint(a, "{s}>{s}", .{ edge.source, edge.target }) }, .index = mapping.index, .type = mapping.name, .source = .{ .table = source_table, .key = edge.source }, .target = .{ .table = target_table, .key = edge.target } };
            try out.append(a, relationship);
        }
        return page(*const v.Relationship, a, try out.toOwnedSlice(a), after);
    }
    fn expandBetween(ptr: *anyopaque, a: A, mapping: root.catalog.Relationship, identity: v.Identity, peer: v.Identity, direction: root.ast.Direction, _: []const b.PropertyFilter, after: ?[]const u8, _: usize, _: usize) !b.Page(*const v.Relationship) {
        const self = cast(ptr);
        self.pair_seeks += 1;
        // The peer carries the table of the mapping's other endpoint label.
        const expected = self.graph.label(if (direction == .out) mapping.target_label else mapping.source_label).?.table;
        if (direction == .both or !std.mem.eql(u8, peer.table, expected)) return error.CypherInvalidBackendPage;
        var out: std.ArrayList(*const v.Relationship) = .empty;
        var cursor: ?[]const u8 = null;
        while (true) {
            const all = try expand(ptr, a, mapping, identity, direction, cursor, 0);
            for (all.items) |relationship| if (std.mem.eql(u8, (if (direction == .out) relationship.target else relationship.source).key, peer.key)) try out.append(a, relationship);
            cursor = all.next orelse break;
        }
        return page(*const v.Relationship, a, try out.toOwnedSlice(a), after);
    }
    fn expandMany(ptr: *anyopaque, a: A, mapping: root.catalog.Relationship, identities: []const v.Identity, direction: root.ast.Direction, _: usize, _: usize) !?b.ExpansionBatch {
        cast(ptr).batches += 1;
        const pages = try a.alloc(?b.Page(*const v.Relationship), identities.len);
        var examined: usize = 0;
        for (identities, pages) |identity, *out| {
            const one = try expand(ptr, a, mapping, identity, direction, null, 0);
            examined += one.items.len;
            out.* = one;
        }
        return .{ .pages = pages, .examined = examined };
    }
    fn countNodes(ptr: *anyopaque, a: A, table: []const u8, input: b.CountInput) !?b.CountResult {
        const self = cast(ptr);
        self.counts += 1;
        var plain = self.*;
        plain.rich = false;
        return @import("owner_count.zig").run(a, plain.backend(), self.graph, table, input, null);
    }
    fn backend(self: *Fixture) b.Backend {
        self.vtable = .{ .bind = bind, .checkpoint = checkpoint, .scan = scan, .scan_where = scanWhere, .get = get, .expand = expand };
        if (self.rich) {
            self.vtable.expand_between = expandBetween;
            self.vtable.expand_many = expandMany;
            self.vtable.count_nodes = countNodes;
        }
        return .{ .ptr = self, .vtable = &self.vtable };
    }
};

fn doc(a: A, table: []const u8, key: []const u8, name: []const u8) !v.Node {
    return .{ .identity = .{ .table = table, .key = key }, .labels = try a.dupe([]const u8, &.{if (std.mem.eql(u8, table, "base")) "Node" else "NodeBranch"}), .properties = try a.dupe(v.Entry, &.{.{ .name = "name", .value = .{ .string = name } }}) };
}

fn expectNames(fixture: *Fixture, text: []const u8, expected: []const []const u8) !void {
    var diagnostic: root.compiler.Diagnostic = .{};
    var compiled = try root.compiler.compile(std.testing.allocator, text, .{}, &diagnostic);
    defer compiled.deinit();
    // The same answers with and without the optional owner operations.
    for ([_]bool{ false, true }) |rich| {
        fixture.rich = rich;
        // Hosts pass the whole definition; execution binds its view and merges.
        var result = try root.runtime.execute(std.testing.allocator, fixture.backend(), fixture.graph, &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(expected.len, result.rows.len);
        for (expected, result.rows) |name, row| try std.testing.expectEqualStrings(name, row[0].string);
    }
}
fn expectCount(fixture: *Fixture, text: []const u8, expected: i64) !void {
    var diagnostic: root.compiler.Diagnostic = .{};
    var compiled = try root.compiler.compile(std.testing.allocator, text, .{}, &diagnostic);
    defer compiled.deinit();
    for ([_]bool{ false, true }) |rich| {
        fixture.rich = rich;
        var result = try root.runtime.execute(std.testing.allocator, fixture.backend(), fixture.graph, &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(expected, result.rows[0][0].integer);
    }
}

test "layered label reads the top version of each key and the edges of that version" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fixture: Fixture = .{
        .graph = try root.catalog.parseDefinition(a, "code", 1, 1, definition),
        .nodes = &.{
            try doc(a, "base", "a", "a"),
            try doc(a, "base", "b", "b"),
            try doc(a, "base", "c", "c"),
            try doc(a, "base", "d", "d"),
            try doc(a, "base", "f", "f"),
            // The branch renames a and drops its call to b, deletes d, adds e.
            try doc(a, "branch", "a", "a2"),
            .{ .identity = .{ .table = "branch", .key = "d" }, .labels = &.{"NodeBranch"}, .properties = &.{.{ .name = "deleted", .value = .{ .boolean = true } }} },
            try doc(a, "branch", "e", "e"),
        },
        .edges = &.{
            .{ .table = "base", .source = "a", .target = "b" },
            .{ .table = "base", .source = "a", .target = "c" },
            .{ .table = "base", .source = "c", .target = "b" },
            .{ .table = "base", .source = "d", .target = "b" },
            .{ .table = "base", .source = "f", .target = "b" },
            .{ .table = "base", .source = "f", .target = "d" },
            .{ .table = "base", .source = "b", .target = "b" },
            .{ .table = "branch", .source = "a", .target = "c" },
            .{ .table = "branch", .source = "e", .target = "b" },
        },
    };
    const view = try root.layers.view(a, fixture.graph);
    try std.testing.expectEqual(@as(usize, 1), view.labels.len);
    try std.testing.expectEqual(@as(usize, 1), view.relationships.len);
    try std.testing.expectEqualStrings("base", root.layers.baseTable(fixture.graph, "branch"));
    try std.testing.expectEqual(@as(usize, 1), (try root.layers.overlayTables(a, fixture.graph, "base")).len);

    try expectNames(&fixture, "MATCH (n:Node) RETURN n.name ORDER BY n.name", &.{ "a2", "b", "c", "e", "f" });
    // The base version of a still matches the filter; the branch replaced it.
    try expectNames(&fixture, "MATCH (n:Node {name:'a'}) RETURN n.name", &.{});
    try expectNames(&fixture, "MATCH (n:Node {name:'a2'}) RETURN n.name", &.{"a2"});
    try expectNames(&fixture, "MATCH (n:Node {name:'d'}) RETURN n.name", &.{});
    try std.testing.expect(fixture.filtered_scans != 0);
    // a's edges come from its branch version, d's are gone with d.
    try expectNames(&fixture, "MATCH (x:Node)-[:CALLS]->(y:Node {name:'b'}) RETURN x.name ORDER BY x.name", &.{ "b", "c", "e", "f" });
    try expectNames(&fixture, "MATCH (x:Node {name:'a2'})-[:CALLS]->(y:Node) RETURN y.name", &.{"c"});
    // An edge to a deleted target has no endpoint.
    try expectNames(&fixture, "MATCH (x:Node {name:'f'})-[:CALLS]->(y:Node) RETURN y.name", &.{"b"});
    try expectNames(&fixture, "MATCH (x:Node {name:'c'})-[:CALLS]-(y:Node) RETURN y.name ORDER BY y.name", &.{ "a2", "b" });
    try expectNames(&fixture, "MATCH (x:Node {name:'b'})-[:CALLS]-(y:Node) RETURN y.name ORDER BY y.name", &.{ "b", "c", "e", "f" });
    try expectNames(&fixture, "MATCH (x:Node {name:'e'})-[:CALLS*1..2]->(y:Node) RETURN DISTINCT y.name", &.{"b"});
    try expectNames(&fixture, "MATCH (x:Node)-[r:CALLS]->(y:Node {name:'c'}) RETURN type(r)", &.{"CALLS"});
    try std.testing.expectError(error.CypherMutationsUnavailable, expectNames(&fixture, "MATCH (n:Node {name:'b'}) SET n.name = 'x' RETURN n.name", &.{}));
    // Every layer of a label is a read dependency with the label's indexes.
    var diagnostic: root.compiler.Diagnostic = .{};
    var compiled = try root.compiler.compile(a, "MATCH (x:Node)-[:CALLS]->(y:Node) RETURN x.name", .{}, &diagnostic);
    defer compiled.deinit();
    const tables = (try root.dependencies.required(a, compiled.query, fixture.graph)).?;
    try std.testing.expect(root.dependencies.contains(tables, "base") and root.dependencies.contains(tables, "branch") and tables.len == 2);
    const indexes = (try root.dependencies.indexesForTable(a, compiled.query, fixture.graph, "branch")).?;
    try std.testing.expectEqual(@as(usize, 1), indexes.len);
    try std.testing.expectEqualStrings("g", indexes[0]);
    // A key read in the label's table is the same key read in its overlay.
    var keyed = try root.compiler.compile(a, "MATCH (n:Node) WHERE antfly.documentKey(n) = 'a' RETURN n.name", .{}, &diagnostic);
    defer keyed.deinit();
    const domains = try root.read_domains.plan(a, fixture.graph, keyed.query, &.{}, .{});
    try std.testing.expectEqual(@as(usize, 2), domains.domains.len);
    for ([_][]const u8{ "base", "branch" }) |table| {
        const keys = domains.table(table).?.keys.?;
        try std.testing.expectEqual(@as(usize, 1), keys.len);
        try std.testing.expectEqualStrings("a", keys[0]);
    }
    try expectNames(&fixture, "MATCH (n:Node) WHERE antfly.documentKey(n) = 'a' RETURN n.name", &.{"a2"});
    // Both endpoints bound: a pair seek in the layer that holds the source.
    fixture.pair_seeks = 0;
    try expectNames(&fixture, "MATCH (x:Node {name:'a2'}), (y:Node {name:'c'}) MATCH (x)-[:CALLS]->(y) RETURN y.name", &.{"c"});
    try expectNames(&fixture, "MATCH (x:Node {name:'a2'}), (y:Node {name:'b'}) MATCH (x)-[:CALLS]->(y) RETURN y.name", &.{});
    try expectNames(&fixture, "MATCH (x:Node {name:'b'}), (y:Node {name:'e'}) MATCH (x)<-[:CALLS]-(y) RETURN y.name", &.{"e"});
    try expectNames(&fixture, "MATCH (x:Node {name:'b'}), (y:Node {name:'b'}) MATCH (x)-[:CALLS]-(y) RETURN y.name", &.{"b"});
    try std.testing.expect(fixture.pair_seeks != 0);
    // Counts: five live documents; the base alone holds five others.
    fixture.counts = 0;
    try expectCount(&fixture, "MATCH (n:Node) RETURN count(*)", 5);
    try expectCount(&fixture, "MATCH (n:Node) WHERE n.name = 'a' RETURN count(n)", 0);
    try expectCount(&fixture, "MATCH (n:Node) WHERE n.name IN ['a2', 'd', 'e', 'f'] RETURN count(n.name)", 3);
    try std.testing.expect(fixture.counts != 0);
    try expectCount(&fixture, "MATCH (x:Node)-[:CALLS*1..3]->(y:Node {name:'b'}) RETURN count(DISTINCT x)", 5);
    // The pull cursor owns its own merge.
    var streamed = try root.compiler.compile(a, "MATCH (x:Node)-[:CALLS]->(y:Node {name:'b'}) RETURN x.name", .{}, &diagnostic);
    defer streamed.deinit();
    fixture.rich = true;
    const cursor = (try root.runtime.NodeCursor.open(std.testing.allocator, fixture.backend(), fixture.graph, streamed.query, &.{}, .{})).?;
    defer cursor.close();
    var names: std.ArrayList([]const u8) = .empty;
    while (true) {
        const rows = try cursor.next(a, 1);
        if (rows.len == 0) break;
        for (rows) |row| try names.append(a, row[0].value.string);
    }
    std.mem.sort([]const u8, names.items, {}, struct {
        fn before(_: void, left: []const u8, right: []const u8) bool {
            return std.mem.order(u8, left, right) == .lt;
        }
    }.before);
    try std.testing.expectEqual(@as(usize, 4), names.items.len);
    for ([_][]const u8{ "b", "c", "e", "f" }, names.items) |expected, name| try std.testing.expectEqualStrings(expected, name);
    // Overlay labels and mappings are not part of the statement's graph.
    try std.testing.expectError(error.UnknownGraphLabel, expectNames(&fixture, "MATCH (n:NodeBranch) RETURN n.name", &.{}));
}

test "overlay definitions must map every stored relationship of the label they overlay" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = root.catalog.parseDefinition;
    const labels = "{\"labels\":[{\"name\":\"Node\",\"table\":\"base\"},{\"name\":\"NodeBranch\",\"table\":\"branch\",\"overlay_of\":\"Node\"}";
    const base = "{\"name\":\"CALLS\",\"index\":\"g\",\"source_label\":\"Node\",\"target_label\":\"Node\",\"stored_type\":\"calls\"}";
    try std.testing.expect((try parse(a, "g", 1, 1, labels ++ "]}")).layered());
    // The overlay has no mapping for the base label's edges.
    try std.testing.expectError(error.InvalidGraphDefinition, parse(a, "g", 1, 1, labels ++ "],\"relationships\":[" ++ base ++ "]}"));
    // An overlay mapping without a base counterpart.
    try std.testing.expectError(error.InvalidGraphDefinition, parse(a, "g", 1, 1, labels ++ "],\"relationships\":[{\"name\":\"X\",\"index\":\"g\",\"source_label\":\"NodeBranch\",\"target_label\":\"Node\",\"stored_type\":\"calls\"}]}"));
    try std.testing.expectError(error.InvalidGraphDefinition, parse(a, "g", 1, 1, "{\"labels\":[{\"name\":\"Node\",\"table\":\"base\"},{\"name\":\"A\",\"table\":\"x\",\"overlay_of\":\"Missing\"}]}"));
    try std.testing.expectError(error.InvalidGraphDefinition, parse(a, "g", 1, 1, "{\"labels\":[{\"name\":\"Node\",\"table\":\"base\",\"tombstone\":\"deleted\"}]}"));
    // Overlays do not stack on overlays, and a layer's table has one label.
    try std.testing.expectError(error.InvalidGraphDefinition, parse(a, "g", 1, 1, labels ++ ",{\"name\":\"B\",\"table\":\"y\",\"overlay_of\":\"NodeBranch\"}]}"));
    try std.testing.expectError(error.InvalidGraphDefinition, parse(a, "g", 1, 1, labels ++ ",{\"name\":\"Other\",\"table\":\"base\"}]}"));
}
