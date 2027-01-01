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
    /// Versions a row policy hides from the statement's principal.
    hidden: []const v.Identity = &.{},
    presence_probes: usize = 0,
    /// Offer index-ordered scans, with or without a cursor after each item.
    ordered: bool = false,
    item_cursors: bool = false,
    ordered_scans: usize = 0,
    /// Offer text search, and each table's statistics for it.
    searchable: bool = false,
    reports: bool = true,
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
            if (!std.mem.eql(u8, node.identity.table, table) or self.conceals(node.identity)) continue;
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
    const Sort = struct {
        order: []const b.PropertyOrder,
        fn before(self: @This(), left: *const v.Node, right: *const v.Node) bool {
            for (self.order) |item| {
                const l = (v.Value{ .node = left }).property(item.property);
                const r = (v.Value{ .node = right }).property(item.property);
                // Ascending Cypher order puts NULL last.
                const comparison: std.math.Order = if (l != .string and r != .string) .eq else if (l != .string) .gt else if (r != .string) .lt else std.mem.order(u8, l.string, r.string);
                if (comparison != .eq) return if (item.descending) comparison == .gt else comparison == .lt;
            }
            return false;
        }
    };
    fn scanOrdered(ptr: *anyopaque, a: A, table: []const u8, filters: []const b.PropertyFilter, order: []const b.PropertyOrder, after: ?[]const u8, limit: usize, _: usize) !?b.Page(*const v.Node) {
        const self = cast(ptr);
        if (limit == 0) return .{ .items = &.{}, .examined = 0, .next = "0", .cursors = if (self.item_cursors) &.{} else null };
        self.ordered_scans += 1;
        var all: std.ArrayList(*const v.Node) = .empty;
        var cursor: ?[]const u8 = null;
        while (true) {
            const part = try scanWhere(ptr, a, table, filters, cursor, 0);
            try all.appendSlice(a, part.items);
            cursor = part.next orelse break;
        }
        std.mem.sort(*const v.Node, all.items, Sort{ .order = order }, Sort.before);
        const start = try offset(after);
        const end = @min(all.items.len, start + if (self.item_cursors) limit else 1);
        const cursors = try a.alloc(?[]const u8, end - start);
        for (cursors, start + 1..) |*out, next| out.* = if (next < all.items.len) try std.fmt.allocPrint(a, "{d}", .{next}) else null;
        return .{ .items = all.items[start..end], .examined = end - start, .cursors = if (self.item_cursors) cursors else null, .next = if (end < all.items.len) try std.fmt.allocPrint(a, "{d}", .{end}) else null };
    }
    fn conceals(self: *Fixture, identity: v.Identity) bool {
        for (self.hidden) |item| if (item.eql(identity)) return true;
        return false;
    }
    fn get(ptr: *anyopaque, _: A, identity: v.Identity) !?*const v.Node {
        if (cast(ptr).conceals(identity)) return null;
        for (cast(ptr).nodes) |*node| if (node.identity.eql(identity)) return node;
        return null;
    }
    fn population(self: *Fixture, table: []const u8) u32 {
        var count: u32 = 0;
        for (self.nodes) |node| count += @intFromBool(std.mem.eql(u8, node.identity.table, table));
        return count;
    }
    fn searchStats(ptr: *anyopaque, a: A, table: []const u8, input: b.SearchInput) !?[]const u8 {
        const self = cast(ptr);
        if (!self.reports) return null;
        var count = self.population(table);
        for (input.without) |key| for (self.nodes) |node| {
            if (std.mem.eql(u8, node.identity.table, table) and std.mem.eql(u8, node.identity.key, key)) count -= 1;
        };
        return try std.fmt.allocPrint(a, "[{{\"field\":\"name\",\"global_doc_count\":{d},\"global_total_field_len\":{d},\"term_doc_freqs\":[{{\"term\":\"x\",\"doc_freq\":1}}]}}]", .{ count, count });
    }
    /// Every document of the table, scored with the document count the
    /// owner ranks with: the shared one when given, else its own.
    fn search(ptr: *anyopaque, a: A, table: []const u8, input: b.SearchInput) !b.SearchPage {
        const self = cast(ptr);
        var count: f64 = @floatFromInt(self.population(table));
        if (input.statistics.len != 0) {
            const fields = try std.json.parseFromSliceLeaky([]const root.text_stats.Field, a, input.statistics, .{});
            count = @floatFromInt(fields[0].global_doc_count);
        }
        // A vector index scores each document by itself: here, by its key.
        const semantic = b.searchMode(input.parameters) == .semantic;
        var seeds: std.ArrayList(b.Seed) = .empty;
        for (self.nodes) |*node| if (std.mem.eql(u8, node.identity.table, table)) try seeds.append(a, .{ .node = node, .score = if (semantic) @floatFromInt(node.identity.key[0]) else count });
        return .{ .seeds = seeds.items, .examined = seeds.items.len };
    }
    fn rowFiltered(ptr: *anyopaque, _: A, table: []const u8) !bool {
        for (cast(ptr).hidden) |item| if (std.mem.eql(u8, item.table, table)) return true;
        return false;
    }
    fn presentMany(ptr: *anyopaque, a: A, identities: []const v.Identity) ![]const bool {
        const self = cast(ptr);
        self.presence_probes += 1;
        const out = try a.alloc(bool, identities.len);
        for (identities, out) |identity, *held| {
            held.* = for (self.nodes) |node| {
                if (node.identity.eql(identity)) break true;
            } else false;
        }
        return out;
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
            relationship.* = .{ .identity = .{ .table = source_table, .key = try std.fmt.allocPrint(a, "cypher:{s}>{s}", .{ edge.source, edge.target }) }, .index = mapping.index, .type = mapping.name, .source = .{ .table = source_table, .key = edge.source }, .target = .{ .table = target_table, .key = edge.target } };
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
        if (self.ordered) self.vtable.scan_ordered = scanOrdered;
        if (self.searchable) {
            self.vtable.search = search;
            self.vtable.search_stats = searchStats;
        }
        if (self.hidden.len != 0) {
            self.vtable.row_filtered = rowFiltered;
            self.vtable.present_many = presentMany;
        }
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

test "an overlay version hidden by row policy keeps the versions below hidden" {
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
            try doc(a, "branch", "a", "a2"),
            .{ .identity = .{ .table = "branch", .key = "d" }, .labels = &.{"NodeBranch"}, .properties = &.{.{ .name = "deleted", .value = .{ .boolean = true } }} },
            try doc(a, "branch", "e", "e"),
        },
        .edges = &.{
            .{ .table = "base", .source = "a", .target = "b" },
            .{ .table = "base", .source = "c", .target = "b" },
            .{ .table = "base", .source = "d", .target = "b" },
            .{ .table = "branch", .source = "a", .target = "c" },
            .{ .table = "branch", .source = "e", .target = "b" },
        },
        // The principal may not see the branch's a, nor its tombstone of d.
        .hidden = &.{ .{ .table = "branch", .key = "a" }, .{ .table = "branch", .key = "d" } },
    };
    // Neither the hidden versions nor the base versions they replace.
    try expectNames(&fixture, "MATCH (n:Node) RETURN n.name ORDER BY n.name", &.{ "b", "c", "e" });
    try expectNames(&fixture, "MATCH (n:Node {name:'a'}) RETURN n.name", &.{});
    try expectNames(&fixture, "MATCH (n:Node {name:'d'}) RETURN n.name", &.{});
    try expectCount(&fixture, "MATCH (n:Node) RETURN count(*)", 3);
    try expectNames(&fixture, "MATCH (x:Node)-[:CALLS]->(:Node {name:'b'}) RETURN x.name ORDER BY x.name", &.{ "c", "e" });
    try expectNames(&fixture, "MATCH (:Node {name:'c'})<-[:CALLS]-(x:Node) RETURN x.name", &.{});
    try std.testing.expect(fixture.presence_probes != 0);
    // A policy without a presence probe must refuse, never fall through.
    fixture.rich = false;
    _ = fixture.backend();
    fixture.vtable.present_many = null;
    var diagnostic: root.compiler.Diagnostic = .{};
    var compiled = try root.compiler.compile(std.testing.allocator, "MATCH (n:Node) RETURN n.name", .{}, &diagnostic);
    defer compiled.deinit();
    try std.testing.expectError(error.CypherOverlayRowPolicyUnsupported, root.runtime.execute(std.testing.allocator, .{ .ptr = &fixture, .vtable = &fixture.vtable }, fixture.graph, &compiled, &.{}, .{}));
}

test "index order is merged across layers without sorting the label" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fixture: Fixture = .{
        .graph = try root.catalog.parseDefinition(a, "code", 1, 1, definition),
        .nodes = &.{
            try doc(a, "base", "a", "m"),
            try doc(a, "base", "b", "b"),
            try doc(a, "base", "c", "x"),
            try doc(a, "base", "d", "d"),
            try doc(a, "base", "f", "f"),
            // The branch renames a to sort first, deletes d, adds e and g.
            try doc(a, "branch", "a", "a2"),
            .{ .identity = .{ .table = "branch", .key = "d" }, .labels = &.{"NodeBranch"}, .properties = &.{.{ .name = "deleted", .value = .{ .boolean = true } }} },
            try doc(a, "branch", "e", "e"),
            try doc(a, "branch", "g", "z"),
        },
        .edges = &.{},
        .ordered = true,
    };
    for ([_]bool{ false, true }) |item_cursors| {
        fixture.item_cursors = item_cursors;
        fixture.ordered_scans = 0;
        try expectNames(&fixture, "MATCH (n:Node) RETURN n.name ORDER BY n.name LIMIT 3", &.{ "a2", "b", "e" });
        try expectNames(&fixture, "MATCH (n:Node) RETURN n.name ORDER BY n.name DESC LIMIT 3", &.{ "z", "x", "f" });
        try expectNames(&fixture, "MATCH (n:Node) RETURN n.name ORDER BY n.name SKIP 2 LIMIT 3", &.{ "e", "f", "x" });
        try expectNames(&fixture, "MATCH (n:Node) RETURN n.name ORDER BY n.name", &.{ "a2", "b", "e", "f", "x", "z" });
        try std.testing.expect(fixture.ordered_scans != 0);
    }
    // The adapter itself: pages of one, resumed from each returned cursor.
    var merged: root.layers.Layers = .{ .base = fixture.backend(), .graph = fixture.graph };
    const backend = merged.backend();
    const order = [_]b.PropertyOrder{.{ .property = "name" }};
    const proof = (try backend.vtable.scan_ordered.?(backend.ptr, a, "base", &.{}, &order, null, 0, 0)).?;
    var cursor = proof.next;
    var names: std.ArrayList([]const u8) = .empty;
    while (cursor != null) {
        const page = (try backend.vtable.scan_ordered.?(backend.ptr, a, "base", &.{}, &order, cursor, 1, 100)).?;
        for (page.items) |node| {
            try std.testing.expectEqualStrings("base", node.identity.table);
            try names.append(a, (v.Value{ .node = node }).property("name").string);
        }
        if (page.items.len != 0) try std.testing.expectEqual(page.next == null, page.cursors.?[0] == null);
        cursor = page.next;
    }
    try std.testing.expectEqual(@as(usize, 6), names.items.len);
    for ([_][]const u8{ "a2", "b", "e", "f", "x", "z" }, names.items) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
}

/// A host that applies each committed statement to the fixture's tables, as
/// a storage owner applies the write plans of a statement.
const Writer = struct {
    fixture: *Fixture,
    a: A,
    overlay: *root.transaction.Overlay = undefined,
    next: usize = 100,
    touched_base: bool = false,
    fn identity(ptr: *anyopaque, a: A, table: []const u8, _: bool) !v.Identity {
        const self: *Writer = @ptrCast(@alignCast(ptr));
        defer self.next += 1;
        return .{ .table = table, .key = try std.fmt.allocPrint(a, "k{d}", .{self.next}) };
    }
    fn commit(ptr: *anyopaque, scratch: A, _: []const b.Mutation) !void {
        const self: *Writer = @ptrCast(@alignCast(ptr));
        const a = self.a;
        var nodes: std.ArrayList(v.Node) = .empty;
        try nodes.appendSlice(a, self.fixture.nodes);
        var edges: std.ArrayList(Fixture.Edge) = .empty;
        try edges.appendSlice(a, self.fixture.edges);
        for (try root.mutations.build(scratch, self.fixture.graph, self.overlay)) |plan| {
            const changed = plan.writes.items.len + plan.deletes.items.len + plan.edges.items.len + plan.removed_edges.items.len;
            if (changed != 0 and std.mem.eql(u8, plan.table, "base")) self.touched_base = true;
            for (plan.deletes.items) |key| {
                for (nodes.items, 0..) |node, index| if (node.identity.eql(.{ .table = plan.table, .key = key })) {
                    _ = nodes.orderedRemove(index);
                    break;
                };
            }
            for (plan.writes.items) |write| {
                const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, write.value, .{});
                var properties: std.ArrayList(v.Entry) = .empty;
                var fields = parsed.object.iterator();
                while (fields.next()) |field| try properties.append(a, .{ .name = field.key_ptr.*, .value = switch (field.value_ptr.*) {
                    .string => |text| .{ .string = text },
                    .bool => |flag| .{ .boolean = flag },
                    else => return error.TestUnexpectedResult,
                } });
                const node: v.Node = .{ .identity = .{ .table = try a.dupe(u8, plan.table), .key = try a.dupe(u8, write.key) }, .labels = try a.dupe([]const u8, &.{if (std.mem.eql(u8, plan.table, "base")) "Node" else "NodeBranch"}), .properties = properties.items };
                const existing = for (nodes.items, 0..) |item, index| {
                    if (item.identity.eql(node.identity)) break index;
                } else null;
                if (existing) |index| nodes.items[index] = node else try nodes.append(a, node);
            }
            for (plan.removed_edges.items) |edge| {
                for (edges.items, 0..) |item, index| if (std.mem.eql(u8, item.table, plan.table) and std.mem.eql(u8, item.source, edge.source) and std.mem.eql(u8, item.target, edge.target)) {
                    _ = edges.orderedRemove(index);
                    break;
                };
            }
            for (plan.edges.items) |edge| try edges.append(a, .{ .table = try a.dupe(u8, plan.table), .source = try a.dupe(u8, edge.source), .target = try a.dupe(u8, edge.target) });
        }
        self.fixture.nodes = nodes.items;
        self.fixture.edges = edges.items;
    }
    fn run(self: *Writer, text: []const u8) !void {
        var diagnostic: root.compiler.Diagnostic = .{};
        var compiled = try root.compiler.compile(std.testing.allocator, text, .{}, &diagnostic);
        defer compiled.deinit();
        self.fixture.rich = false;
        var overlay: root.transaction.Overlay = .{ .lazy = true, .retain_scan_preimages = true, .base = self.fixture.backend(), .host = .{ .ptr = self, .new_identity = identity, .commit = commit } };
        self.overlay = &overlay;
        var result = try root.runtime.execute(std.testing.allocator, overlay.backend(), self.fixture.graph, &compiled, &.{}, .{});
        result.deinit();
    }
};

test "writes to an overlay graph land in the top overlay and never in the table below" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fixture: Fixture = .{
        .graph = try root.catalog.parseDefinition(a, "code", 1, 1, definition),
        .nodes = &.{ try doc(a, "base", "a", "a"), try doc(a, "base", "b", "b"), try doc(a, "base", "c", "c"), try doc(a, "base", "d", "d") },
        .edges = &.{
            .{ .table = "base", .source = "a", .target = "b" },
            .{ .table = "base", .source = "a", .target = "c" },
            .{ .table = "base", .source = "c", .target = "b" },
            .{ .table = "base", .source = "d", .target = "b" },
        },
    };
    var writer: Writer = .{ .fixture = &fixture, .a = a };
    const everyone = "MATCH (n:Node) RETURN n.name ORDER BY n.name";
    const callers = "MATCH (x:Node)-[:CALLS]->(:Node {name:'b'}) RETURN x.name ORDER BY x.name";

    // An update copies the document up with the relationships it owns.
    try writer.run("MATCH (n:Node {name:'a'}) SET n.name='a2'");
    try expectNames(&fixture, everyone, &.{ "a2", "b", "c", "d" });
    try expectNames(&fixture, callers, &.{ "a2", "c", "d" });
    try expectNames(&fixture, "MATCH (:Node {name:'a2'})-[:CALLS]->(y:Node) RETURN y.name ORDER BY y.name", &.{ "b", "c" });

    try writer.run("CREATE (:Node {name:'e'})");
    try expectNames(&fixture, everyone, &.{ "a2", "b", "c", "d", "e" });

    // A document the base still holds is hidden by a tombstone.
    try writer.run("MATCH (n:Node {name:'d'}) DETACH DELETE n");
    try expectNames(&fixture, everyone, &.{ "a2", "b", "c", "e" });
    try expectNames(&fixture, callers, &.{ "a2", "c" });

    // Deleting a base relationship copies its source up without it.
    try writer.run("MATCH (:Node {name:'c'})-[r:CALLS]->(:Node {name:'b'}) DELETE r");
    try expectNames(&fixture, callers, &.{"a2"});

    try writer.run("MATCH (x:Node {name:'e'}),(y:Node {name:'b'}) CREATE (x)-[:CALLS]->(y)");
    try expectNames(&fixture, callers, &.{ "a2", "e" });

    // The deleted node's callers live in the overlay; they lose the edge.
    try writer.run("MATCH (n:Node {name:'b'}) DETACH DELETE n");
    try expectNames(&fixture, everyone, &.{ "a2", "c", "e" });
    try expectNames(&fixture, "MATCH (x:Node)-[:CALLS]->(y:Node) RETURN y.name ORDER BY y.name", &.{"c"});

    // A document only the overlay holds is simply deleted.
    try writer.run("MATCH (n:Node {name:'e'}) DELETE n");
    try expectNames(&fixture, everyone, &.{ "a2", "c" });
    try std.testing.expect(!writer.touched_base);
    var base_rows: usize = 0;
    for (fixture.nodes) |node| if (std.mem.eql(u8, node.identity.table, "base")) {
        base_rows += 1;
    };
    try std.testing.expectEqual(@as(usize, 4), base_rows);
}

test "a count with a scalar predicate needs no interpreter work per row" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const graph = try root.catalog.parseDefinition(a, "code", 1, 1, "{\"labels\":[{\"name\":\"Node\",\"table\":\"base\"}]}");
    var fixture: Fixture = .{ .graph = graph, .nodes = &.{.{ .identity = .{ .table = "base", .key = "a" }, .labels = &.{"Node"}, .properties = &.{ .{ .name = "name", .value = .{ .string = "a" } }, .{ .name = "line", .value = .{ .integer = 7 } }, .{ .name = "ratio", .value = .{ .number = 0.5 } } } }}, .edges = &.{} };
    const Case = struct { text: []const u8, expected: bool, native: bool };
    for ([_]Case{
        .{ .text = "MATCH (n:Node) WHERE n.name='a' RETURN count(n)", .expected = true, .native = true },
        .{ .text = "MATCH (n:Node {name:'a'}) WHERE 5 < n.line AND n.line <= 7 RETURN count(n)", .expected = true, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.name<>'a' RETURN count(n)", .expected = false, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.missing=1 RETURN count(n)", .expected = false, .native = true },
        // Numbers order across integers and floats.
        .{ .text = "MATCH (n:Node) WHERE n.ratio<1 RETURN count(n)", .expected = true, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.line > 6.5 AND n.line <= 7.0 AND 0.25 < n.ratio RETURN count(n)", .expected = true, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.line >= 7.5 RETURN count(n)", .expected = false, .native = true },
        // Their equality, string order and other operators stay interpreted.
        .{ .text = "MATCH (n:Node) WHERE n.line = 7.0 RETURN count(n)", .expected = true, .native = false },
        .{ .text = "MATCH (n:Node) WHERE n.name > 'Z' RETURN count(n)", .expected = true, .native = false },
        .{ .text = "MATCH (n:Node) WHERE n.name='a' OR n.line=1 RETURN count(n)", .expected = true, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.name STARTS WITH 'a' AND NOT n.name ENDS WITH 'b' RETURN count(n)", .expected = true, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.name CONTAINS 'z' OR n.missing IS NOT NULL RETURN count(n)", .expected = false, .native = true },
        // NOT of a comparison with a missing value is NULL, not TRUE.
        .{ .text = "MATCH (n:Node) WHERE NOT n.missing = 1 RETURN count(n)", .expected = false, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.missing IS NULL AND (n.line < 0 OR n.line = 7) RETURN count(n)", .expected = true, .native = true },
        // A false side decides AND even when the other side is interpreted.
        .{ .text = "MATCH (n:Node) WHERE n.line = 8 AND n.ratio = 0.5 RETURN count(n)", .expected = false, .native = true },
        .{ .text = "MATCH (n:Node) WHERE n.line = 7 AND n.name < 'b' RETURN count(n)", .expected = true, .native = false },
        .{ .text = "MATCH (n:Node) WHERE toUpper(n.name) = 'A' RETURN count(n)", .expected = true, .native = false },
    }) |case| {
        var diagnostic: root.compiler.Diagnostic = .{};
        var compiled = try root.compiler.compile(a, case.text, .{}, &diagnostic);
        defer compiled.deinit();
        const match = compiled.query.clauses[0].operation.match;
        var meter: b.Meter = .{ .a = a, .backend = fixture.backend() };
        const input: b.CountInput = .{ .node = match.paths[0].nodes[0], .predicate = match.predicate, .source = compiled.query.source };
        const evaluator = try root.runtime.OwnerCountEvaluator.create(a, std.testing.allocator, fixture.backend(), graph, input, meter.work());
        defer evaluator.deinit();
        for (0..10) |_| try std.testing.expectEqual(case.expected, try evaluator.matches(a, &fixture.nodes[0]));
        // Interpreted rows spend the credit their scan paid for; neither
        // kind is charged to the statement as intermediate state.
        try std.testing.expectEqual(case.native, evaluator.engine.credit_used == 0);
        try std.testing.expectEqual(@as(usize, 0), meter.units);
    }
}

test "search ranks every layer with the statistics of all of them" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fixture: Fixture = .{
        .graph = try root.catalog.parseDefinition(a, "code", 1, 1, definition),
        .nodes = &.{ try doc(a, "base", "a", "a"), try doc(a, "base", "b", "b"), try doc(a, "base", "c", "c"), try doc(a, "branch", "a", "a2"), try doc(a, "branch", "e", "e") },
        .edges = &.{},
        .searchable = true,
    };
    for ([_]bool{ true, false }) |reports| {
        fixture.reports = reports;
        var merged: root.layers.Layers = .{ .base = fixture.backend(), .graph = fixture.graph };
        const backend = merged.backend();
        const page = try backend.vtable.search.?(backend.ptr, a, "base", .{ .parameters = .{ .map = &.{} } });
        // The replaced version of `a` is dropped; four documents remain.
        try std.testing.expectEqual(@as(usize, 4), page.seeds.len);
        try std.testing.expectEqual(!reports, page.approximate);
        for (page.seeds) |seed| {
            try std.testing.expectEqualStrings("base", seed.node.identity.table);
            const own: f64 = if (std.mem.eql(u8, seed.node.identity.key, "b") or std.mem.eql(u8, seed.node.identity.key, "c")) 3 else 2;
            // The shared count leaves out the replaced version of `a`.
            try std.testing.expectEqual(if (reports) @as(f64, 4) else own, seed.score);
        }
        const report = try backend.vtable.search_stats.?(backend.ptr, a, "base", .{ .parameters = .{ .map = &.{} } });
        try std.testing.expectEqual(reports, report != null);
    }
}

test "rows read pay for their own evaluation and nothing else" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const graph = try root.catalog.parseDefinition(a, "code", 1, 1, "{\"labels\":[{\"name\":\"Node\",\"table\":\"base\"}]}");
    var nodes: std.ArrayList(v.Node) = .empty;
    for (0..200) |index| try nodes.append(a, try doc(a, "base", try std.fmt.allocPrint(a, "k{d:0>3}", .{index}), if (index % 2 == 0) "even" else "odd"));
    var fixture: Fixture = .{ .graph = graph, .nodes = nodes.items, .edges = &.{} };
    const Case = struct { text: []const u8, fits: bool };
    for ([_]Case{
        // Linear in the rows read: a predicate, a projection, a grouped count.
        .{ .text = "MATCH (n:Node) WHERE toUpper(n.name) = 'EVEN' RETURN count(n)", .fits = true },
        .{ .text = "MATCH (n:Node) WHERE n.name IN ['even','none'] RETURN n.name, count(n)", .fits = true },
        // Not paid for by any row: generated rows, and rows multiplied past
        // their allowance.
        .{ .text = "UNWIND range(1, 2000) AS x RETURN x", .fits = false },
        .{ .text = "MATCH (n:Node) UNWIND range(1, 100) AS x RETURN n.name, x", .fits = false },
    }) |case| {
        var diagnostic: root.compiler.Diagnostic = .{};
        var compiled = try root.compiler.compile(a, case.text, .{}, &diagnostic);
        defer compiled.deinit();
        if (root.runtime.execute(a, fixture.backend(), graph, &compiled, &.{}, .{ .intermediate_states = 100 })) |result| {
            var owned = result;
            defer owned.deinit();
            try std.testing.expect(case.fits);
            try std.testing.expect(owned.stats.intermediate_states <= 100);
        } else |err| {
            try std.testing.expectEqual(error.CypherStateBudgetExceeded, err);
            try std.testing.expect(!case.fits);
        }
    }
}

test "a fused search ranks each list over the layers before fusing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fixture: Fixture = .{
        .graph = try root.catalog.parseDefinition(a, "code", 1, 1, definition),
        .nodes = &.{ try doc(a, "base", "a", "a"), try doc(a, "base", "b", "b"), try doc(a, "base", "c", "c"), try doc(a, "branch", "a", "a2"), try doc(a, "branch", "e", "e") },
        .edges = &.{},
        .searchable = true,
    };
    var merged: root.layers.Layers = .{ .base = fixture.backend(), .graph = fixture.graph };
    const backend = merged.backend();
    const hybrid: v.Value = .{ .map = &.{ .{ .name = "mode", .value = .{ .string = "hybrid" } }, .{ .name = "indexes", .value = .{ .list = &.{.{ .string = "vectors" }} } }, .{ .name = "limit", .value = .{ .integer = 3 } } } };
    const page = try backend.vtable.search.?(backend.ptr, a, "base", .{ .parameters = hybrid });
    // Each list holds the best three visible documents: text ties rank
    // a, b, c by key, and the vector list ranks e, c, b.
    try std.testing.expect(!page.approximate);
    try std.testing.expectEqual(@as(usize, 3), page.seeds.len);
    const both = 1.0 / 62.0 + 1.0 / 63.0;
    for (page.seeds, [_][]const u8{ "b", "c", "a" }, [_]f64{ both, both, 1.0 / 61.0 }) |seed, key, score| {
        try std.testing.expectEqualStrings(key, seed.node.identity.key);
        try std.testing.expectApproxEqAbs(score, seed.score, 1e-12);
    }
    // One vector index is one list: similarities merge as they are.
    const semantic: v.Value = .{ .map = &.{ .{ .name = "mode", .value = .{ .string = "semantic" } }, .{ .name = "indexes", .value = .{ .list = &.{.{ .string = "vectors" }} } }, .{ .name = "limit", .value = .{ .integer = 2 } } } };
    const nearest = try backend.vtable.search.?(backend.ptr, a, "base", .{ .parameters = semantic });
    try std.testing.expect(!nearest.approximate);
    try std.testing.expectEqual(@as(usize, 2), nearest.seeds.len);
    try std.testing.expectEqualStrings("e", nearest.seeds[0].node.identity.key);
    try std.testing.expectEqualStrings("c", nearest.seeds[1].node.identity.key);
    // A custom fusion is not reproduced here; the result says so.
    const custom: v.Value = .{ .map = &.{ .{ .name = "mode", .value = .{ .string = "hybrid" } }, .{ .name = "indexes", .value = .{ .list = &.{.{ .string = "vectors" }} } }, .{ .name = "merge_config", .value = .{ .map = &.{} } } } };
    try std.testing.expect((try backend.vtable.search.?(backend.ptr, a, "base", .{ .parameters = custom })).approximate);
}
