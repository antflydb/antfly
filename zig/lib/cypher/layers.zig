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

//! Read-only view of a graph whose labels have overlay tables.
//!
//! A label with overlays reads as one table. For each document key the first
//! layer that holds the key wins, overlays in definition order and then the
//! label's own table; a winning overlay document whose tombstone property is
//! true hides the key. Relationships are stored on their source document, so
//! a relationship exists when the winning version of its source holds it.
//!
//! Statements bind against `view`, which names only base labels. Owners keep
//! the full definition: every layer is an ordinary table with an ordinary
//! mapping, and this adapter translates identities and mappings in between.
//! Node and relationship identities always carry the base table.

const std = @import("std");
const catalog = @import("catalog.zig");
const b = @import("backend.zig");
const v = @import("value.zig");
const ast = @import("ast.zig");
const A = std.mem.Allocator;

/// The graph a statement binds against: overlay labels and the mappings of
/// their documents removed. Shares the definition's memory.
pub fn view(a: A, graph: catalog.Graph) !catalog.Graph {
    var labels: std.ArrayList(catalog.Label) = .empty;
    for (graph.labels) |label| if (label.overlay_of.len == 0) try labels.append(a, label);
    var relationships: std.ArrayList(catalog.Relationship) = .empty;
    for (graph.relationships) |r| if (graph.label(r.source_label).?.overlay_of.len == 0) try relationships.append(a, r);
    var result = graph;
    result.labels = try labels.toOwnedSlice(a);
    result.relationships = try relationships.toOwnedSlice(a);
    return result;
}

/// Storage names of the overlay tables read with `table`, top layer first.
pub fn overlayTables(a: A, graph: catalog.Graph, table: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    for (graph.labels) |layer| {
        if (layer.overlay_of.len == 0) continue;
        if (std.mem.eql(u8, graph.label(layer.overlay_of).?.table, table)) try out.append(a, layer.table);
    }
    return out.toOwnedSlice(a);
}

/// The base table an overlay table is read with, or the table itself.
pub fn baseTable(graph: catalog.Graph, table: []const u8) []const u8 {
    for (graph.labels) |layer| {
        if (layer.overlay_of.len != 0 and std.mem.eql(u8, layer.table, table)) return graph.label(layer.overlay_of).?.table;
    }
    return table;
}

pub const Layers = struct {
    base: b.Backend,
    /// The full definition, as owners bind it.
    graph: catalog.Graph,
    work: ?b.Work = null,
    vtable: b.Backend.VTable = undefined,

    pub fn backend(self: *Layers) b.Backend {
        self.vtable = .{
            .bind = bind,
            .checkpoint = checkpoint,
            .scan = scan,
            .scan_where = scanWhere,
            .scan_ordered = if (self.base.vtable.scan_ordered != null) scanOrdered else null,
            .row_filtered = self.base.vtable.row_filtered,
            .get = get,
            .get_many = getMany,
            .expand = expand,
            .expand_between = if (self.base.vtable.expand_between != null) expandBetween else null,
            .expand_many = if (self.base.vtable.expand_many != null) expandMany else null,
            .count_nodes = if (self.base.vtable.count_nodes != null) countNodes else null,
            .prefer_count_nodes = self.base.vtable.prefer_count_nodes,
            .search = if (self.base.vtable.search != null) search else null,
            .search_stats = if (self.base.vtable.search_stats != null) searchStats else null,
            .estimate_where = if (self.base.vtable.estimate_where != null) estimateWhere else null,
            .population_upper_bound = if (self.base.vtable.population_upper_bound != null) populationUpperBound else null,
            .set_work = if (self.base.vtable.set_work != null) setWork else null,
            .startup_work = if (self.base.vtable.startup_work != null) startupWork else null,
            .begin = if (self.base.vtable.begin != null) begin else null,
            .mutate = if (self.base.vtable.mutate != null) mutate else null,
            .commit = if (self.base.vtable.commit != null) commit else null,
            .rollback = if (self.base.vtable.rollback != null) rollback else null,
            .new_identity = if (self.base.vtable.new_identity != null) newIdentity else null,
            .get_relationship = if (self.base.vtable.get_relationship != null) getRelationship else null,
            .project_node = if (self.base.vtable.project_node != null) projectNode else null,
        };
        return .{ .ptr = self, .vtable = &self.vtable, .index_attribution = self.base.index_attribution };
    }
    fn cast(ptr: *anyopaque) *Layers {
        return @ptrCast(@alignCast(ptr));
    }
    fn bind(ptr: *anyopaque, a: A, _: catalog.Graph) !void {
        const self = cast(ptr);
        return self.base.vtable.bind(self.base.ptr, a, self.graph);
    }
    fn checkpoint(ptr: *anyopaque) !void {
        const self = cast(ptr);
        return self.base.vtable.checkpoint(self.base.ptr);
    }
    fn setWork(ptr: *anyopaque, work: ?b.Work) void {
        const self = cast(ptr);
        self.work = work;
        self.base.vtable.set_work.?(self.base.ptr, work);
    }
    fn startupWork(ptr: *anyopaque) b.StartupWork {
        const self = cast(ptr);
        return self.base.vtable.startup_work.?(self.base.ptr);
    }

    /// Overlay labels read with a base table, top layer first.
    fn overlays(self: *Layers, a: A, table: []const u8) ![]const catalog.Label {
        var out: std.ArrayList(catalog.Label) = .empty;
        for (self.graph.labels) |layer| {
            if (layer.overlay_of.len == 0) continue;
            if (std.mem.eql(u8, self.graph.label(layer.overlay_of).?.table, table)) try out.append(a, layer);
        }
        return out.toOwnedSlice(a);
    }
    fn dead(node: *const v.Node, layer: catalog.Label) bool {
        if (node == &concealed) return true;
        if (layer.tombstone.len == 0) return false;
        for (node.properties) |entry| if (std.mem.eql(u8, entry.name, layer.tombstone)) return entry.value == .boolean and entry.value.boolean;
        return false;
    }
    /// An overlay document under the identity and labels of its base table.
    fn surface(self: *Layers, a: A, node: *const v.Node, table: []const u8) !*const v.Node {
        const labels = try a.alloc([]const u8, node.labels.len);
        for (node.labels, labels) |name, *out| {
            const label = self.graph.label(name);
            out.* = if (label != null and label.?.overlay_of.len != 0) label.?.overlay_of else name;
        }
        const out = try a.create(v.Node);
        out.* = .{ .identity = .{ .table = table, .key = node.identity.key }, .labels = labels, .properties = node.properties };
        return out;
    }
    /// Stands for an overlay version the statement's row policy hides. It
    /// holds its key like a tombstone: the versions below stay hidden too.
    const concealed: v.Node = .{ .identity = .{ .table = "", .key = "" }, .labels = &.{}, .properties = &.{} };
    fn policed(self: *Layers, a: A, table: []const u8) !bool {
        const ask = self.base.vtable.row_filtered orelse return false;
        return ask(self.base.ptr, a, table);
    }
    fn conceal(self: *Layers, a: A, identities: []const v.Identity, out: []?*const v.Node) !void {
        if (self.base.vtable.row_filtered == null) return;
        var missed: std.ArrayList(v.Identity) = .empty;
        var slots: std.ArrayList(usize) = .empty;
        for (identities, out, 0..) |identity, found, slot| {
            if (found != null or std.mem.eql(u8, baseTable(self.graph, identity.table), identity.table) or !try self.policed(a, identity.table)) continue;
            try missed.append(a, identity);
            try slots.append(a, slot);
        }
        if (missed.items.len == 0) return;
        const probe = self.base.vtable.present_many orelse return error.CypherOverlayRowPolicyUnsupported;
        var start: usize = 0;
        while (start < missed.items.len) : (start += 128) {
            const end = @min(missed.items.len, start + 128);
            const held = try probe(self.base.ptr, a, missed.items[start..end]);
            if (held.len != end - start) return error.CypherInvalidBackendPage;
            for (held, slots.items[start..end]) |present, slot| if (present) {
                out[slot] = &concealed;
            };
        }
    }
    fn one(self: *Layers, a: A, identity: v.Identity) !?*const v.Node {
        var out = [_]?*const v.Node{try self.base.vtable.get(self.base.ptr, a, identity)};
        try self.conceal(a, &.{identity}, &out);
        return out[0];
    }
    /// Lookups in any layer. An overlay version hidden by row policy comes
    /// back as `concealed`, which `dead` reports like a tombstone.
    fn many(self: *Layers, a: A, identities: []const v.Identity) ![]const ?*const v.Node {
        if (identities.len == 0) return &.{};
        const out = try a.alloc(?*const v.Node, identities.len);
        var start: usize = 0;
        while (start < identities.len) : (start += 128) {
            const end = @min(identities.len, start + 128);
            if (self.base.vtable.get_many) |call| {
                const page = try call(self.base.ptr, a, identities[start..end]);
                if (page.len != end - start) return error.CypherInvalidBackendPage;
                @memcpy(out[start..end], page);
            } else for (identities[start..end], out[start..end]) |identity, *slot| {
                slot.* = try self.base.vtable.get(self.base.ptr, a, identity);
            }
        }
        try self.conceal(a, identities, out);
        return out;
    }
    /// True for each key some layer in `upper` holds, tombstones included.
    fn shadowed(self: *Layers, a: A, upper: []const catalog.Label, keys: []const []const u8) ![]bool {
        const out = try a.alloc(bool, keys.len);
        @memset(out, false);
        const identities = try a.alloc(v.Identity, keys.len);
        for (upper) |layer| {
            var pending: usize = 0;
            for (keys, out) |key, hidden| if (!hidden) {
                identities[pending] = .{ .table = layer.table, .key = key };
                pending += 1;
            };
            const found = try self.many(a, identities[0..pending]);
            var next: usize = 0;
            for (out) |*hidden| if (!hidden.*) {
                hidden.* = found[next] != null;
                next += 1;
            };
        }
        return out;
    }

    fn get(ptr: *anyopaque, a: A, identity: v.Identity) !?*const v.Node {
        const self = cast(ptr);
        for (try self.overlays(a, identity.table)) |layer| {
            const node = try self.one(a, .{ .table = layer.table, .key = identity.key }) orelse continue;
            return if (dead(node, layer)) null else try self.surface(a, node, identity.table);
        }
        return self.base.vtable.get(self.base.ptr, a, identity);
    }
    fn getMany(ptr: *anyopaque, a: A, identities: []const v.Identity) ![]const ?*const v.Node {
        const self = cast(ptr);
        const out = try a.alloc(?*const v.Node, identities.len);
        const settled = try a.alloc(bool, identities.len);
        @memset(settled, false);
        const batch = try a.alloc(v.Identity, identities.len);
        for (self.graph.labels) |layer| {
            if (layer.overlay_of.len == 0) continue;
            const table = self.graph.label(layer.overlay_of).?.table;
            var pending: usize = 0;
            for (identities, settled) |identity, done| if (!done and std.mem.eql(u8, identity.table, table)) {
                batch[pending] = .{ .table = layer.table, .key = identity.key };
                pending += 1;
            };
            const found = try self.many(a, batch[0..pending]);
            var next: usize = 0;
            for (identities, settled, out) |identity, *done, *slot| if (!done.* and std.mem.eql(u8, identity.table, table)) {
                defer next += 1;
                const node = found[next] orelse continue;
                done.* = true;
                slot.* = if (dead(node, layer)) null else try self.surface(a, node, table);
            };
        }
        var pending: usize = 0;
        for (identities, settled) |identity, done| if (!done) {
            batch[pending] = identity;
            pending += 1;
        };
        const found = try self.many(a, batch[0..pending]);
        var next: usize = 0;
        for (settled, out) |done, *slot| if (!done) {
            slot.* = found[next];
            next += 1;
        };
        return out;
    }

    /// Every layer can only add candidates, so the sum bounds the merged table.
    fn estimateWhere(ptr: *anyopaque, a: A, table: []const u8, filters: []const b.PropertyFilter, limit: usize) !?usize {
        const self = cast(ptr);
        const call = self.base.vtable.estimate_where.?;
        var total = try call(self.base.ptr, a, table, filters, limit) orelse return null;
        for (try self.overlays(a, table)) |layer| total +|= try call(self.base.ptr, a, layer.table, filters, limit) orelse return null;
        return @min(total, limit);
    }
    fn populationUpperBound(ptr: *anyopaque, a: A, table: []const u8) !?u64 {
        const self = cast(ptr);
        const call = self.base.vtable.population_upper_bound.?;
        var total = try call(self.base.ptr, a, table) orelse return null;
        for (try self.overlays(a, table)) |layer| total +|= try call(self.base.ptr, a, layer.table) orelse return null;
        return total;
    }
    /// Statistics corrections read overlays whole, so a large one goes
    /// uncorrected and its searches are marked approximate.
    const max_corrected_overlay = 2048;
    /// For each layer, top first and the table below last, the keys whose
    /// documents its statistics must leave out: those a higher layer holds,
    /// and its own deleted ones. Null when the overlays are too large.
    fn uncounted(self: *Layers, a: A, stack: []const catalog.Label) !?[]const []const []const u8 {
        var marks: std.ArrayList([]const u8) = .empty;
        for (stack) |layer| if (layer.tombstone.len != 0) try marks.append(a, layer.tombstone);
        const narrow = if (marks.items.len != 0) self.base.vtable.set_read_fields else null;
        if (narrow) |call| call(self.base.ptr, marks.items);
        defer if (narrow) |call| call(self.base.ptr, null);
        const lists = try a.alloc([]const []const u8, stack.len + 1);
        var held: std.ArrayList([]const u8) = .empty;
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        var examined: usize = 0;
        for (stack, 0..) |layer, index| {
            var without: std.ArrayList([]const u8) = .empty;
            try without.appendSlice(a, held.items);
            var after: ?[]const u8 = null;
            while (true) {
                const page = try self.base.vtable.scan(self.base.ptr, a, layer.table, after, 256);
                examined += @max(page.examined orelse 0, page.items.len);
                if (examined > max_corrected_overlay) return null;
                for (page.items) |node| {
                    const entry = try seen.getOrPut(a, node.identity.key);
                    if (entry.found_existing) continue;
                    try held.append(a, node.identity.key);
                    if (dead(node, layer)) try without.append(a, node.identity.key);
                }
                after = page.next orelse break;
                try self.base.vtable.checkpoint(self.base.ptr);
            }
            lists[index] = without.items;
        }
        lists[stack.len] = held.items;
        return lists;
    }
    const Statistics = struct { report: []const u8, exact: bool };
    /// The text statistics of the documents the label shows: every layer's,
    /// without the versions a higher layer replaces or hides.
    fn statistics(self: *Layers, a: A, table: []const u8, stack: []const catalog.Label, input: b.SearchInput) !?Statistics {
        const report = self.base.vtable.search_stats orelse return null;
        const without = try self.uncounted(a, stack);
        var parts: std.ArrayList([]const u8) = .empty;
        for (0..stack.len + 1) |step| {
            var demand = input;
            demand.usage = null;
            if (without) |lists| demand.without = lists[step];
            try parts.append(a, try report(self.base.ptr, a, if (step < stack.len) stack[step].table else table, demand) orelse return null);
        }
        return .{ .report = try @import("text_stats.zig").merge(a, parts.items) orelse return null, .exact = without != null };
    }
    fn searchStats(ptr: *anyopaque, a: A, table: []const u8, input: b.SearchInput) !?[]const u8 {
        const self = cast(ptr);
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return self.base.vtable.search_stats.?(self.base.ptr, a, table, input);
        return if (try self.statistics(a, table, stack, input)) |found| found.report else null;
    }
    fn searchLimit(parameters: v.Value) !usize {
        if (parameters != .map) return error.CypherTypeMismatch;
        const requested = parameters.property("limit");
        return if (requested == .null) 10 else if (requested == .integer and requested.integer > 0 and requested.integer <= 1024) @intCast(requested.integer) else error.CypherInvalidSearchLimit;
    }
    /// The search parameters with some entries replaced; a null value drops
    /// the entry.
    fn revised(a: A, parameters: v.Value, changes: []const struct { name: []const u8, value: ?v.Value }) !v.Value {
        var entries: std.ArrayList(v.Entry) = .empty;
        outer: for (parameters.map) |entry| {
            for (changes) |change| if (std.mem.eql(u8, change.name, entry.name)) continue :outer;
            try entries.append(a, entry);
        }
        for (changes) |change| if (change.value) |value| try entries.append(a, .{ .name = change.name, .value = value });
        return .{ .map = entries.items };
    }
    fn ranked(_: void, left: b.Seed, right: b.Seed) bool {
        if (left.score != right.score) return left.score > right.score;
        return std.mem.order(u8, left.node.identity.key, right.node.identity.key) == .lt;
    }
    /// One ranked list over the label: every layer's hits without those a
    /// higher layer replaces or hides, by score. A layer that loses hits
    /// this way is asked for more, so the list holds the best `limit`
    /// visible documents. Text ranks with the statistics of the visible
    /// documents; the page is approximate when the layers' scores are not
    /// on one scale or the statistics could not be corrected.
    fn rankedList(self: *Layers, a: A, table: []const u8, stack: []const catalog.Label, input: b.SearchInput, limit: usize) !b.SearchPage {
        const call = self.base.vtable.search.?;
        var shared = input;
        shared.usage = null;
        var exact = b.searchComparable(input);
        if (input.statistics.len == 0 and b.searchMode(input.parameters) == .text) {
            if (try self.statistics(a, table, stack, input)) |found| {
                shared.statistics = found.report;
                exact = found.exact;
            }
        }
        var seeds: std.ArrayList(b.Seed) = .empty;
        var examined: usize = 0;
        var approximate = !exact;
        for (0..stack.len + 1) |step| {
            const overlay: ?catalog.Label = if (step < stack.len) stack[step] else null;
            var want = limit;
            while (true) {
                var demand = shared;
                demand.max_examined = input.max_examined -| examined;
                if (want != limit) demand.parameters = try revised(a, shared.parameters, &.{.{ .name = "limit", .value = .{ .integer = @intCast(want) } }});
                const page = try call(self.base.ptr, a, if (overlay) |layer| layer.table else table, demand);
                examined += page.examined;
                if (examined > input.max_examined) return error.CypherAnchorBudgetExceeded;
                const keys = try a.alloc([]const u8, page.seeds.len);
                for (page.seeds, keys) |seed, *key| key.* = seed.node.identity.key;
                const hidden = try self.shadowed(a, stack[0..step], keys);
                var kept: std.ArrayList(b.Seed) = .empty;
                for (page.seeds, hidden) |seed, shadow| {
                    if (shadow) continue;
                    if (overlay) |layer| {
                        if (!dead(seed.node, layer)) try kept.append(a, .{ .node = try self.surface(a, seed.node, table), .score = seed.score });
                    } else try kept.append(a, seed);
                }
                // Enough visible hits, or the layer has no more to give.
                if (kept.items.len >= limit or page.seeds.len < want or want == 1024) {
                    approximate = approximate or page.approximate or (kept.items.len < limit and page.seeds.len == want);
                    try seeds.appendSlice(a, kept.items);
                    break;
                }
                want = @min(1024, want + (page.seeds.len - kept.items.len));
                try self.base.vtable.checkpoint(self.base.ptr);
            }
        }
        std.mem.sort(b.Seed, seeds.items, {}, ranked);
        if (seeds.items.len > limit) seeds.shrinkRetainingCapacity(limit);
        return .{ .seeds = seeds.items, .examined = examined, .approximate = approximate };
    }
    /// The ranked lists a fused search combines: the text list of a hybrid
    /// search and one list for each vector index. Null when the search is
    /// one list already, or when its fusion is not the default this
    /// library reproduces.
    fn components(a: A, parameters: v.Value) !?[]const v.Value {
        const mode = b.searchMode(parameters) orelse return null;
        if (mode == .text) return null;
        for ([_][]const u8{ "merge_config", "pruner", "reranker" }) |name| if (parameters.property(name) != .null) return null;
        const indexes = parameters.property("indexes");
        if (indexes != .list or indexes.list.len == 0) return null;
        for (indexes.list) |name| if (name != .string) return null;
        if (mode == .semantic and indexes.list.len == 1) return null;
        var lists: std.ArrayList(v.Value) = .empty;
        if (mode == .hybrid) try lists.append(a, try revised(a, parameters, &.{ .{ .name = "mode", .value = .{ .string = "text" } }, .{ .name = "indexes", .value = null } }));
        for (indexes.list) |name| try lists.append(a, try revised(a, parameters, &.{ .{ .name = "mode", .value = .{ .string = "semantic" } }, .{ .name = "indexes", .value = .{ .list = try a.dupe(v.Value, &.{name}) } } }));
        return lists.items;
    }
    /// Reciprocal rank fusion's default constant, as owners fuse.
    const rank_constant: f64 = 60;
    /// A search over a layered label ranks as one table of the visible
    /// documents would. Ranks inside one layer mean nothing across layers,
    /// so a fused search (hybrid, or several vector indexes) is taken apart
    /// into its ranked lists, each merged over the layers by score, and
    /// fused here by reciprocal rank.
    fn search(ptr: *anyopaque, a: A, table: []const u8, input: b.SearchInput) !b.SearchPage {
        const self = cast(ptr);
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return self.base.vtable.search.?(self.base.ptr, a, table, input);
        const limit = try searchLimit(input.parameters);
        var examined: usize = 0;
        defer if (input.usage) |usage| {
            usage.examined = examined;
        };
        const lists = try components(a, input.parameters) orelse {
            const page = try self.rankedList(a, table, stack, input, limit);
            examined = page.examined;
            return page;
        };
        var fused: std.ArrayList(b.Seed) = .empty;
        var slots: std.StringHashMapUnmanaged(usize) = .empty;
        var approximate = false;
        for (lists) |parameters| {
            var demand = input;
            demand.parameters = parameters;
            demand.max_examined = input.max_examined -| examined;
            const page = try self.rankedList(a, table, stack, demand, limit);
            examined += page.examined;
            approximate = approximate or page.approximate;
            for (page.seeds, 1..) |seed, rank| {
                const share = 1.0 / (rank_constant + @as(f64, @floatFromInt(rank)));
                const entry = try slots.getOrPut(a, seed.node.identity.key);
                if (entry.found_existing) {
                    fused.items[entry.value_ptr.*].score += share;
                } else {
                    entry.value_ptr.* = fused.items.len;
                    try fused.append(a, .{ .node = seed.node, .score = share });
                }
            }
        }
        std.mem.sort(b.Seed, fused.items, {}, ranked);
        if (fused.items.len > limit) fused.shrinkRetainingCapacity(limit);
        return .{ .seeds = fused.items, .examined = examined, .approximate = approximate };
    }

    /// A continuation names the layer or phase and that owner's own cursor.
    const Resume = struct {
        step: usize = 0,
        native: ?[]const u8 = null,
        fn parse(encoded: ?[]const u8) !Resume {
            const text = encoded orelse return .{};
            const split = std.mem.indexOfAny(u8, text, "-+") orelse return error.CypherInvalidBackendPage;
            return .{ .step = std.fmt.parseInt(usize, text[0..split], 10) catch return error.CypherInvalidBackendPage, .native = if (text[split] == '+') text[split + 1 ..] else null };
        }
        fn encode(self: Resume, a: A) ![]const u8 {
            return if (self.native) |native| std.fmt.allocPrint(a, "{d}+{s}", .{ self.step, native }) else std.fmt.allocPrint(a, "{d}-", .{self.step});
        }
    };

    fn scan(ptr: *anyopaque, a: A, table: []const u8, after: ?[]const u8, limit: usize) !b.Page(*const v.Node) {
        return cast(ptr).scanLayers(a, table, null, after, limit);
    }
    fn scanWhere(ptr: *anyopaque, a: A, table: []const u8, filters: []const b.PropertyFilter, after: ?[]const u8, limit: usize) !b.Page(*const v.Node) {
        return cast(ptr).scanLayers(a, table, filters, after, limit);
    }
    fn scanOne(self: *Layers, a: A, table: []const u8, filters: ?[]const b.PropertyFilter, after: ?[]const u8, limit: usize) !b.Page(*const v.Node) {
        if (filters) |pushed| if (self.base.vtable.scan_where) |call| return call(self.base.ptr, a, table, pushed, after, limit);
        return self.base.vtable.scan(self.base.ptr, a, table, after, limit);
    }
    fn scanLayers(self: *Layers, a: A, table: []const u8, filters: ?[]const b.PropertyFilter, after: ?[]const u8, limit: usize) !b.Page(*const v.Node) {
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return self.scanOne(a, table, filters, after, limit);
        var position = try Resume.parse(after);
        var examined: usize = 0;
        while (true) {
            if (position.step > stack.len) return error.CypherInvalidBackendPage;
            const overlay: ?catalog.Label = if (position.step < stack.len) stack[position.step] else null;
            const page = try self.scanOne(a, if (overlay) |layer| layer.table else table, filters, position.native, limit);
            examined += page.examined orelse page.items.len;
            // A pushed filter describes one layer's version of a document.
            // Whether a lower version is visible depends only on presence.
            const keys = try a.alloc([]const u8, page.items.len);
            for (page.items, keys) |node, *key| key.* = node.identity.key;
            const hidden = try self.shadowed(a, stack[0..position.step], keys);
            var items: std.ArrayList(*const v.Node) = .empty;
            for (page.items, hidden) |node, shadow| {
                if (shadow) continue;
                if (overlay) |layer| {
                    if (!dead(node, layer)) try items.append(a, try self.surface(a, node, table));
                } else try items.append(a, node);
            }
            const next: ?Resume = if (page.next) |native| .{ .step = position.step, .native = native } else if (overlay != null) .{ .step = position.step + 1 } else null;
            if (items.items.len != 0 or next == null) return .{ .items = try items.toOwnedSlice(a), .next = if (next) |value| try value.encode(a) else null, .examined = examined };
            position = next.?;
            try self.base.vtable.checkpoint(self.base.ptr);
        }
    }

    /// One layer's place in an ordered merge. `after` is that owner's cursor
    /// past the layer's last consumed document.
    const OrderedLayer = struct { after: ?[]const u8 = null, finished: bool = false, batched: bool = false };
    const OrderedState = struct { exact: bool, layers: []const OrderedLayer };
    const OrderedSlot = struct {
        position: OrderedLayer,
        items: []const *const v.Node = &.{},
        /// False for a document a layer above replaces, and for tombstones.
        keep: []const bool = &.{},
        cursors: ?[]const ?[]const u8 = null,
        trace: ?*const b.CursorTrace = null,
        next: ?[]const u8 = null,
        offset: usize = 0,
        fn pastHead(slot: OrderedSlot, a: A) !?[]const u8 {
            if (slot.trace) |trace| return trace.materialize(a, slot.offset + 1, @as(?b.Work, null));
            if (slot.cursors) |positions| return positions[slot.offset];
            return slot.next;
        }
    };
    fn orderedCursor(a: A, exact: bool, slots: []const OrderedSlot) !?[]const u8 {
        const layers = try a.alloc(OrderedLayer, slots.len);
        var more = false;
        for (slots, layers) |slot, *out| {
            out.* = slot.position;
            more = more or !slot.position.finished;
        }
        return if (more) try std.json.Stringify.valueAlloc(a, OrderedState{ .exact = exact, .layers = layers }, .{}) else null;
    }
    fn chargeOrdered(ptr: *anyopaque, amount: usize) !void {
        if (cast(ptr).work) |work| try work.charge(work.ptr, amount);
    }
    /// Every layer's index order merged into one. Each layer keeps its own
    /// owner cursor, so a page never re-sorts and never reads a layer past
    /// the documents it returns plus one lookahead page. Equal keys follow a
    /// primary scan: overlays first, then each layer's own order.
    fn scanOrdered(ptr: *anyopaque, a: A, table: []const u8, filters: []const b.PropertyFilter, order: []const b.PropertyOrder, encoded: ?[]const u8, limit: usize, max_examined: usize) !?b.Page(*const v.Node) {
        const self = cast(ptr);
        const call = self.base.vtable.scan_ordered.?;
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return call(self.base.ptr, a, table, filters, order, encoded, limit, max_examined);
        const slots = try a.alloc(OrderedSlot, stack.len + 1);
        var exact = true;
        if (encoded) |bytes| {
            const saved = std.json.parseFromSliceLeaky(OrderedState, a, bytes, .{}) catch return error.CypherInvalidBackendCursor;
            if (saved.layers.len != slots.len) return error.CypherInvalidBackendCursor;
            exact = saved.exact;
            for (slots, saved.layers) |*slot, position| slot.* = .{ .position = position };
        } else for (slots, 0..) |*slot, index| {
            const proof = try call(self.base.ptr, a, if (index < stack.len) stack[index].table else table, filters, order, null, 0, 0) orelse return null;
            if (proof.items.len != 0 or (proof.examined orelse 0) != 0 or proof.next == null) return error.CypherInvalidBackendPage;
            // A layer that cannot order its own ties cannot order the merge's.
            if (!proof.stable_ties) return null;
            exact = exact and proof.exact_keys;
            slot.* = .{ .position = .{ .after = proof.next, .batched = proof.cursors != null or proof.cursor_trace != null } };
        }
        if (limit == 0) return .{ .items = &.{}, .cursors = &.{}, .examined = 0, .exact_keys = exact, .next = try orderedCursor(a, exact, slots) };
        var compare: @import("value_work.zig").Work = .{ .a = a, .ptr = self, .charge = chargeOrdered };
        var output: std.ArrayList(*const v.Node) = .empty;
        var cursors: std.ArrayList(?[]const u8) = .empty;
        var examined: usize = 0;
        while (output.items.len < limit) {
            var best: ?usize = null;
            for (slots, 0..) |*slot, index| {
                const overlay: ?catalog.Label = if (index < stack.len) stack[index] else null;
                while (slot.offset == slot.items.len and !slot.position.finished) {
                    if (examined >= max_examined) return error.CypherAnchorBudgetExceeded;
                    const count = if (slot.position.batched) @max(1, @min(64, limit - output.items.len)) else 1;
                    const page = try call(self.base.ptr, a, if (overlay) |layer| layer.table else table, filters, order, slot.position.after, count, max_examined - examined) orelse return error.CypherInvalidBackendPage;
                    const used = page.examined orelse page.items.len;
                    if (!page.stable_ties or (exact and !page.exact_keys) or page.items.len > count or used < page.items.len or used > max_examined - examined) return error.CypherInvalidBackendPage;
                    examined += used;
                    try self.base.vtable.checkpoint(self.base.ptr);
                    if (page.items.len == 0) {
                        const native = page.next orelse {
                            slot.position.finished = true;
                            break;
                        };
                        if (slot.position.after) |before| if (std.mem.eql(u8, before, native)) return error.CypherInvalidBackendPage;
                        slot.position.after = native;
                        continue;
                    }
                    if (page.cursors) |positions| {
                        if (page.cursor_trace != null or positions.len != page.items.len or (positions[positions.len - 1] == null and page.next != null)) return error.CypherInvalidBackendPage;
                        for (positions[0 .. positions.len - 1]) |position| if (position == null) return error.CypherInvalidBackendPage;
                    } else if (page.cursor_trace) |trace| {
                        try trace.validate(page.items.len);
                    } else if (page.items.len > 1) return error.CypherInvalidBackendPage;
                    const keys = try a.alloc([]const u8, page.items.len);
                    for (page.items, keys) |node, *key| key.* = node.identity.key;
                    const hidden = try self.shadowed(a, stack[0..@min(index, stack.len)], keys);
                    const keep = try a.alloc(bool, page.items.len);
                    for (page.items, hidden, keep) |node, shadow, *out| out.* = !shadow and (overlay == null or !dead(node, overlay.?));
                    slot.items = page.items;
                    slot.keep = keep;
                    slot.cursors = page.cursors;
                    slot.trace = page.cursor_trace;
                    slot.next = page.next;
                    slot.offset = 0;
                }
                if (slot.offset == slot.items.len) continue;
                const leader = best orelse {
                    best = index;
                    continue;
                };
                // Strictly before: an earlier layer keeps an equal key.
                const head = slot.items[slot.offset];
                const other = slots[leader].items[slots[leader].offset];
                try chargeOrdered(ptr, 1);
                for (order) |item| {
                    const comparison = try compare.order((v.Value{ .node = head }).property(item.property), (v.Value{ .node = other }).property(item.property));
                    if (comparison == .eq) continue;
                    if (if (item.descending) comparison == .gt else comparison == .lt) best = index;
                    break;
                }
            }
            const slot = &slots[best orelse break];
            const node = slot.items[slot.offset];
            const kept = slot.keep[slot.offset];
            slot.position.after = try slot.pastHead(a);
            slot.position.finished = slot.position.after == null;
            slot.offset += 1;
            if (!kept) continue;
            try output.append(a, if (best.? < stack.len) try self.surface(a, node, table) else node);
            try cursors.append(a, try orderedCursor(a, exact, slots));
        }
        return .{ .items = try output.toOwnedSlice(a), .cursors = try cursors.toOwnedSlice(a), .examined = examined, .exact_keys = exact, .next = try orderedCursor(a, exact, slots) };
    }

    /// A pair seek: only relationships whose other endpoint is `peer`.
    const Pair = struct { peer: v.Identity, filters: []const b.PropertyFilter, max_examined: usize };
    fn expand(ptr: *anyopaque, a: A, mapping: catalog.Relationship, identity: v.Identity, direction: ast.Direction, after: ?[]const u8, limit: usize) !b.Page(*const v.Relationship) {
        return cast(ptr).expandLayers(a, mapping, identity, null, direction, after, limit);
    }
    fn expandBetween(ptr: *anyopaque, a: A, mapping: catalog.Relationship, identity: v.Identity, peer: v.Identity, direction: ast.Direction, filters: []const b.PropertyFilter, after: ?[]const u8, limit: usize, max_examined: usize) !b.Page(*const v.Relationship) {
        return cast(ptr).expandLayers(a, mapping, identity, .{ .peer = peer, .filters = filters, .max_examined = max_examined }, direction, after, limit);
    }
    fn expandOne(self: *Layers, a: A, mapping: catalog.Relationship, identity: v.Identity, pair: ?Pair, direction: ast.Direction, after: ?[]const u8, limit: usize, examined: usize) !b.Page(*const v.Relationship) {
        const seek = pair orelse return self.base.vtable.expand(self.base.ptr, a, mapping, identity, direction, after, limit);
        // The peer is an outgoing edge's target and an incoming edge's source.
        const peer_label = if (direction == .out) mapping.target_label else mapping.source_label;
        return self.base.vtable.expand_between.?(self.base.ptr, a, mapping, identity, .{ .table = self.graph.label(peer_label).?.table, .key = seek.peer.key }, direction, seek.filters, after, limit, seek.max_examined -| examined);
    }
    fn expandLayers(self: *Layers, a: A, mapping: catalog.Relationship, identity: v.Identity, pair: ?Pair, direction: ast.Direction, after: ?[]const u8, limit: usize) !b.Page(*const v.Relationship) {
        const source_table = self.graph.label(mapping.source_label).?.table;
        const target_table = self.graph.label(mapping.target_label).?.table;
        const stack = try self.overlays(a, source_table);
        if (stack.len == 0) return self.expandOne(a, mapping, identity, pair, direction, after, limit, 0);
        // Step 0 reads the outgoing edges of the winning source version.
        // Step 1 + n reads incoming edges from source layer n, base last.
        var position = try Resume.parse(after);
        if (position.step == 0 and (direction == .in or !std.mem.eql(u8, identity.table, source_table))) position.step = 1;
        const incoming = direction != .out and std.mem.eql(u8, identity.table, target_table);
        var examined: usize = 0;
        while (true) {
            if (position.step > stack.len + 1) return error.CypherInvalidBackendPage;
            if (position.step != 0 and !incoming) return .{ .items = &.{}, .examined = examined };
            var items: std.ArrayList(*const v.Relationship) = .empty;
            var native_next: ?[]const u8 = null;
            if (position.step == 0) winner: {
                var layer_mapping = mapping;
                var from = identity;
                for (stack) |layer| {
                    const node = try self.one(a, .{ .table = layer.table, .key = identity.key }) orelse continue;
                    if (dead(node, layer)) break :winner;
                    layer_mapping = self.graph.layerRelationship(mapping, layer) orelse return error.InvalidGraphDefinition;
                    from = .{ .table = layer.table, .key = identity.key };
                    break;
                }
                const page = try self.expandOne(a, layer_mapping, from, pair, .out, position.native, limit, examined);
                examined += page.examined orelse page.items.len;
                native_next = page.next;
                for (page.items) |relationship| try items.append(a, try surfaceRelationship(a, relationship, mapping, source_table, target_table));
            } else {
                const index = position.step - 1;
                const layer_mapping = if (index < stack.len) self.graph.layerRelationship(mapping, stack[index]) orelse return error.InvalidGraphDefinition else mapping;
                const to: v.Identity = .{ .table = self.graph.label(layer_mapping.target_label).?.table, .key = identity.key };
                const page = try self.expandOne(a, layer_mapping, to, pair, .in, position.native, limit, examined);
                examined += page.examined orelse page.items.len;
                native_next = page.next;
                const keys = try a.alloc([]const u8, page.items.len);
                for (page.items, keys) |relationship, *key| key.* = relationship.source.key;
                const hidden = try self.shadowed(a, stack[0..@min(index, stack.len)], keys);
                for (page.items, hidden) |relationship, shadow| {
                    // The outgoing step already returned a self-loop.
                    if (shadow or (direction == .both and std.mem.eql(u8, relationship.source.key, identity.key) and std.mem.eql(u8, source_table, target_table))) continue;
                    try items.append(a, try surfaceRelationship(a, relationship, mapping, source_table, target_table));
                }
            }
            const last = if (incoming) stack.len + 1 else 0;
            const next: ?Resume = if (native_next) |native| .{ .step = position.step, .native = native } else if (position.step < last) .{ .step = position.step + 1 } else null;
            if (items.items.len != 0 or next == null) return .{ .items = try items.toOwnedSlice(a), .next = if (next) |value| try value.encode(a) else null, .examined = examined };
            position = next.?;
            try self.base.vtable.checkpoint(self.base.ptr);
        }
    }
    /// One batched call per layer. The winning layer of each source is found
    /// first, so outgoing edges are read once; incoming edges are read from
    /// every source layer and filtered as in `expand`.
    fn expandMany(ptr: *anyopaque, a: A, mapping: catalog.Relationship, identities: []const v.Identity, direction: ast.Direction, limit: usize, maximum: usize) !?b.ExpansionBatch {
        const self = cast(ptr);
        const call = self.base.vtable.expand_many.?;
        const source_table = self.graph.label(mapping.source_label).?.table;
        const target_table = self.graph.label(mapping.target_label).?.table;
        const stack = try self.overlays(a, source_table);
        if (stack.len == 0) return call(self.base.ptr, a, mapping, identities, direction, limit, maximum);
        const Merged = struct { items: std.ArrayList(*const v.Relationship) = .empty, next: ?Resume = null, closed: bool = false, declined: bool = false };
        const merged = try a.alloc(Merged, identities.len);
        @memset(merged, .{});
        var examined: usize = 0;
        const batch = try a.alloc(v.Identity, identities.len);
        const members = try a.alloc(usize, identities.len);
        // The layer that holds each source: an overlay index, or the base.
        const holder = try a.alloc(usize, identities.len);
        @memset(holder, stack.len);
        const hidden = try a.alloc(bool, identities.len);
        @memset(hidden, false);
        if (direction != .in) for (stack, 0..) |layer, index| {
            var pending: usize = 0;
            for (identities, holder) |identity, held| if (held == stack.len and std.mem.eql(u8, identity.table, source_table)) {
                batch[pending] = .{ .table = layer.table, .key = identity.key };
                members[pending] = 0;
                pending += 1;
            };
            const found = try self.many(a, batch[0..pending]);
            var next: usize = 0;
            for (identities, holder, hidden) |identity, *held, *gone| if (held.* == stack.len and std.mem.eql(u8, identity.table, source_table)) {
                defer next += 1;
                const node = found[next] orelse continue;
                held.* = index;
                gone.* = dead(node, layer);
            };
        };
        for (0..stack.len + 2) |step| {
            // Step 0 takes each source's own layer; later steps one source layer each.
            for (0..if (step == 0) stack.len + 1 else 1) |group| {
                const index = if (step == 0) group else step - 1;
                const layer_mapping = if (index < stack.len) self.graph.layerRelationship(mapping, stack[index]) orelse return error.InvalidGraphDefinition else mapping;
                var pending: usize = 0;
                for (identities, merged, holder, hidden, 0..) |identity, state, held, gone, member| {
                    if (state.closed or state.declined) continue;
                    if (step == 0) {
                        if (direction == .in or gone or held != index or !std.mem.eql(u8, identity.table, source_table)) continue;
                        batch[pending] = .{ .table = self.graph.label(layer_mapping.source_label).?.table, .key = identity.key };
                    } else {
                        if (direction == .out or !std.mem.eql(u8, identity.table, target_table)) continue;
                        batch[pending] = .{ .table = self.graph.label(layer_mapping.target_label).?.table, .key = identity.key };
                    }
                    members[pending] = member;
                    pending += 1;
                }
                if (pending == 0) continue;
                if (examined >= maximum) return null;
                const reply = try call(self.base.ptr, a, layer_mapping, batch[0..pending], if (step == 0) .out else .in, limit, maximum - examined) orelse return null;
                if (reply.pages.len != pending or reply.examined > maximum - examined) return error.CypherInvalidBackendPage;
                examined += reply.examined;
                var sources: std.ArrayList([]const u8) = .empty;
                if (step != 0) for (reply.pages) |page| if (page) |value| for (value.items) |relationship| try sources.append(a, relationship.source.key);
                const shadow = try self.shadowed(a, stack[0..@min(index, stack.len)], sources.items);
                var seen: usize = 0;
                for (reply.pages, members[0..pending]) |page, member| {
                    const state = &merged[member];
                    const value = page orelse {
                        state.declined = true;
                        continue;
                    };
                    for (value.items) |relationship| {
                        if (step != 0) {
                            defer seen += 1;
                            if (shadow[seen] or (direction == .both and std.mem.eql(u8, relationship.source.key, identities[member].key) and std.mem.eql(u8, source_table, target_table))) continue;
                        }
                        try state.items.append(a, try surfaceRelationship(a, relationship, mapping, source_table, target_table));
                    }
                    if (value.next) |native| {
                        state.next = .{ .step = step, .native = native };
                        state.closed = true;
                    }
                }
            }
        }
        const pages = try a.alloc(?b.Page(*const v.Relationship), identities.len);
        for (pages, merged) |*page, *state| page.* = if (state.declined) null else .{ .items = try state.items.toOwnedSlice(a), .next = if (state.next) |value| try value.encode(a) else null };
        return .{ .pages = pages, .examined = examined };
    }

    /// The count of the table below, corrected by the overlays: minus the
    /// documents an overlay replaces or hides, plus the overlay documents
    /// that win their key. Overlays are read whole, so a large one declines.
    const max_counted_overlay = 8192;
    fn countNodes(ptr: *anyopaque, a: A, table: []const u8, input: b.CountInput) !?b.CountResult {
        const self = cast(ptr);
        const call = self.base.vtable.count_nodes.?;
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return call(self.base.ptr, a, table, input);
        // The correction scans overlays, and a scan omits concealed versions.
        for (stack) |layer| if (try self.policed(a, layer.table)) return null;
        const logical = try view(a, self.graph);
        // The corrections need the counted fields and the tombstone flags,
        // not whole documents.
        if (self.base.vtable.set_read_fields) |narrow| if (try @import("owner_count.zig").Projection.init(a, logical, input)) |projection| {
            var fields: std.ArrayList([]const u8) = .empty;
            try fields.appendSlice(a, projection.fields);
            try fields.appendSlice(a, projection.presence);
            for (stack) |layer| if (layer.tombstone.len != 0) try fields.append(a, layer.tombstone);
            narrow(self.base.ptr, fields.items);
        };
        defer if (self.base.vtable.set_read_fields) |narrow| narrow(self.base.ptr, null);
        var added: std.ArrayList(*const v.Node) = .empty;
        var winners: std.ArrayList([]const u8) = .empty;
        var examined: usize = 0;
        for (stack, 0..) |layer, index| {
            var after: ?[]const u8 = null;
            while (true) {
                const page = try self.base.vtable.scan(self.base.ptr, a, layer.table, after, 256);
                examined += page.examined orelse page.items.len;
                if (examined > max_counted_overlay or examined > input.max_examined) return null;
                const keys = try a.alloc([]const u8, page.items.len);
                for (page.items, keys) |node, *key| key.* = node.identity.key;
                const shadow = try self.shadowed(a, stack[0..index], keys);
                for (page.items, shadow) |node, lower| {
                    if (lower) continue;
                    try winners.append(a, node.identity.key);
                    if (!dead(node, layer)) try added.append(a, try self.surface(a, node, table));
                }
                after = page.next orelse break;
                try self.base.vtable.checkpoint(self.base.ptr);
            }
        }
        var below = input;
        below.max_examined = input.max_examined - examined;
        const base_count = try call(self.base.ptr, a, table, below) orelse return null;
        if (!base_count.complete) return base_count;
        const identities = try a.alloc(v.Identity, winners.items.len);
        for (winners.items, identities) |key, *identity| identity.* = .{ .table = table, .key = key };
        var removed: std.ArrayList(*const v.Node) = .empty;
        for (try self.many(a, identities)) |found| if (found) |node| try removed.append(a, node);
        var plus: Listed = .{ .nodes = added.items };
        var minus: Listed = .{ .nodes = removed.items };
        var local = input;
        local.max_examined = @max(added.items.len, removed.items.len) + 1;
        const gain = try @import("owner_count.zig").run(a, plus.backend(), logical, table, local, null) orelse return null;
        const loss = try @import("owner_count.zig").run(a, minus.backend(), logical, table, local, null) orelse return null;
        if (loss.count > base_count.count) return error.CypherInvalidBackendPage;
        const counts = try a.alloc(usize, base_count.counts.len);
        if (gain.counts.len != counts.len or loss.counts.len != counts.len) return error.CypherInvalidBackendPage;
        for (counts, base_count.counts, gain.counts, loss.counts) |*out, lower, more, less| {
            if (less > lower) return error.CypherInvalidBackendPage;
            out.* = lower - less + more;
        }
        return .{ .count = base_count.count - loss.count + gain.count, .counts = counts, .examined = base_count.examined + examined };
    }
    /// A fixed set of documents, for counting the overlay corrections.
    const Listed = struct {
        nodes: []const *const v.Node,
        const vtable: b.Backend.VTable = .{ .bind = listedBind, .checkpoint = listedCheckpoint, .scan = listedScan, .get = listedGet, .expand = listedExpand };
        fn backend(self: *Listed) b.Backend {
            return .{ .ptr = self, .vtable = &vtable };
        }
        fn listedBind(_: *anyopaque, _: A, _: catalog.Graph) !void {}
        fn listedCheckpoint(_: *anyopaque) !void {}
        fn listedScan(ptr: *anyopaque, _: A, _: []const u8, after: ?[]const u8, _: usize) !b.Page(*const v.Node) {
            const self: *Listed = @ptrCast(@alignCast(ptr));
            return .{ .items = if (after == null) self.nodes else &.{} };
        }
        fn listedGet(_: *anyopaque, _: A, _: v.Identity) !?*const v.Node {
            return null;
        }
        fn listedExpand(_: *anyopaque, _: A, _: catalog.Relationship, _: v.Identity, _: ast.Direction, _: ?[]const u8, _: usize) !b.Page(*const v.Relationship) {
            return .{ .items = &.{} };
        }
    };

    // Writes. The base here is the host's transaction overlay, so every
    // change below is staged as an ordinary write to the top overlay table
    // and goes through that table's normalization, policy checks and
    // document-owned relationships. Nothing is ever written to a lower layer.

    fn begin(ptr: *anyopaque) !void {
        const self = cast(ptr);
        return self.base.vtable.begin.?(self.base.ptr);
    }
    fn commit(ptr: *anyopaque) !void {
        const self = cast(ptr);
        return self.base.vtable.commit.?(self.base.ptr);
    }
    fn rollback(ptr: *anyopaque) void {
        const self = cast(ptr);
        self.base.vtable.rollback.?(self.base.ptr);
    }
    fn newIdentity(ptr: *anyopaque, a: A, table: []const u8, relationship: bool) !v.Identity {
        const self = cast(ptr);
        const make = self.base.vtable.new_identity.?;
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return make(self.base.ptr, a, table, relationship);
        return .{ .table = table, .key = (try make(self.base.ptr, a, stack[0].table, relationship)).key };
    }
    const Held = struct { layer: ?catalog.Label, relationship: *const v.Relationship };
    /// The layer whose version of the source document holds a relationship.
    fn holds(self: *Layers, a: A, identity: v.RelationshipIdentity) !?Held {
        const call = self.base.vtable.get_relationship.?;
        const stack = try self.overlays(a, identity.identity.table);
        for (0..stack.len + 1) |index| {
            const layer: ?catalog.Label = if (index < stack.len) stack[index] else null;
            const relationship = try call(self.base.ptr, a, .{ .identity = .{ .table = if (layer) |value| value.table else identity.identity.table, .key = identity.identity.key }, .index = identity.index }) orelse continue;
            // A version above this layer replaced the source and its edges.
            if ((try self.shadowed(a, stack[0..index], &.{relationship.source.key}))[0]) continue;
            return .{ .layer = layer, .relationship = relationship };
        }
        return null;
    }
    /// The statement-level mapping a layer's relationship is read as.
    fn logicalRelationship(self: *Layers, a: A, layer: catalog.Label, name: []const u8) !?catalog.Relationship {
        for ((try view(a, self.graph)).relationships) |mapping| {
            const physical = self.graph.layerRelationship(mapping, layer) orelse continue;
            if (std.mem.eql(u8, physical.name, name)) return mapping;
        }
        return null;
    }
    /// Gives the top overlay its own version of a visible document, so the
    /// statement can change it: the winning version below is copied up with
    /// the relationships it owns. Returns null for a label without overlays.
    fn raise(self: *Layers, a: A, identity: v.Identity) !?catalog.Label {
        const stack = try self.overlays(a, identity.table);
        if (stack.len == 0) return null;
        const layer = stack[0];
        const held: v.Identity = .{ .table = layer.table, .key = identity.key };
        if (try self.one(a, held)) |node| return if (dead(node, layer)) error.CypherDeletedEntity else layer;
        var holder: ?catalog.Label = null;
        var winner: ?*const v.Node = null;
        for (stack[1..]) |lower| {
            const node = try self.one(a, .{ .table = lower.table, .key = identity.key }) orelse continue;
            if (dead(node, lower)) return error.CypherDeletedEntity;
            holder = lower;
            winner = node;
            break;
        }
        const below = winner orelse try self.base.vtable.get(self.base.ptr, a, identity) orelse return error.CypherDeletedEntity;
        const forward = self.base.vtable.mutate.?;
        // Read the relationships before the copy exists.
        var moved: std.ArrayList(*const v.Relationship) = .empty;
        for ((try view(a, self.graph)).relationships) |mapping| {
            if (!std.mem.eql(u8, self.graph.label(mapping.source_label).?.table, identity.table)) continue;
            const from = if (holder) |lower| self.graph.layerRelationship(mapping, lower) orelse return error.InvalidGraphDefinition else mapping;
            const to = self.graph.layerRelationship(mapping, layer) orelse return error.InvalidGraphDefinition;
            var after: ?[]const u8 = null;
            while (true) {
                const page = try self.base.vtable.expand(self.base.ptr, a, from, below.identity, .out, after, 256);
                for (page.items) |relationship| {
                    // Document-owned relationships are rebuilt from the copy.
                    if (relationship.ownership != .explicit) continue;
                    const copy = try a.create(v.Relationship);
                    copy.* = relationship.*;
                    copy.type = to.name;
                    copy.index = to.index;
                    copy.identity.table = layer.table;
                    copy.source.table = layer.table;
                    copy.target.table = self.graph.label(to.target_label).?.table;
                    if (copy.producer) |producer| if (std.mem.eql(u8, producer.table, relationship.source.table)) {
                        copy.producer = .{ .table = layer.table, .key = producer.key };
                    };
                    try moved.append(a, copy);
                }
                after = page.next orelse break;
                try self.base.vtable.checkpoint(self.base.ptr);
            }
        }
        const copy = try a.create(v.Node);
        copy.* = .{ .identity = held, .labels = try a.dupe([]const u8, &.{layer.name}), .properties = below.properties };
        try forward(self.base.ptr, a, .{ .create_node = copy });
        for (moved.items) |relationship| try forward(self.base.ptr, a, .{ .create_relationship = relationship });
        return layer;
    }
    /// A statement-level entity as the top overlay holds it, copied up first.
    fn sink(self: *Layers, a: A, target: v.EntityIdentity) !v.EntityIdentity {
        switch (target) {
            .node => |identity| {
                const layer = try self.raise(a, identity) orelse return target;
                return .{ .node = .{ .table = layer.table, .key = identity.key } };
            },
            .relationship => |identity| {
                if ((try self.overlays(a, identity.identity.table)).len == 0) return target;
                const found = try self.holds(a, identity) orelse return error.CypherDeletedEntity;
                const layer = (try self.raise(a, .{ .table = identity.identity.table, .key = found.relationship.source.key })).?;
                return .{ .relationship = .{ .identity = .{ .table = layer.table, .key = identity.identity.key }, .index = identity.index } };
            },
        }
    }
    fn mutate(ptr: *anyopaque, a: A, mutation: b.Mutation) !void {
        const self = cast(ptr);
        const forward = self.base.vtable.mutate.?;
        switch (mutation) {
            .create_node => |node| {
                const stack = try self.overlays(a, node.identity.table);
                if (stack.len == 0) return forward(self.base.ptr, a, mutation);
                const layer = stack[0];
                if (try get(ptr, a, node.identity) != null) return error.CypherDuplicateIdentity;
                for (node.labels) |name| if (!std.mem.eql(u8, name, layer.overlay_of)) return error.CypherMutationsUnavailable;
                const held: v.Identity = .{ .table = layer.table, .key = node.identity.key };
                if (try self.one(a, held)) |existing| {
                    // No layer shows the key, so this is a tombstone to lift
                    // or a version the statement may not see.
                    if (existing == &concealed or layer.tombstone.len == 0) return error.CypherDuplicateIdentity;
                    const properties = try a.alloc(v.Entry, node.properties.len + 1);
                    @memcpy(properties[0..node.properties.len], node.properties);
                    properties[node.properties.len] = .{ .name = layer.tombstone, .value = .{ .boolean = false } };
                    return forward(self.base.ptr, a, .{ .set_properties = .{ .target = .{ .node = held }, .properties = properties, .replace = true } });
                }
                const copy = try a.create(v.Node);
                copy.* = .{ .identity = held, .labels = try a.dupe([]const u8, &.{layer.name}), .properties = node.properties };
                return forward(self.base.ptr, a, .{ .create_node = copy });
            },
            .create_relationship => |relationship| {
                if (try get(ptr, a, relationship.target) == null) return error.CypherDeletedEntity;
                const layer = try self.raise(a, relationship.source) orelse return forward(self.base.ptr, a, mutation);
                const mapping = (try view(a, self.graph)).relationship(relationship.type) orelse return error.UnknownGraphRelationship;
                const to = self.graph.layerRelationship(mapping, layer) orelse return error.InvalidGraphDefinition;
                const copy = try a.create(v.Relationship);
                copy.* = relationship.*;
                copy.type = to.name;
                copy.index = to.index;
                copy.identity.table = layer.table;
                copy.source.table = layer.table;
                copy.target.table = self.graph.label(to.target_label).?.table;
                return forward(self.base.ptr, a, .{ .create_relationship = copy });
            },
            .set_properties => |update| return forward(self.base.ptr, a, .{ .set_properties = .{ .target = try self.sink(a, update.target), .properties = update.properties, .replace = update.replace } }),
            .remove_properties => |update| return forward(self.base.ptr, a, .{ .remove_properties = .{ .target = try self.sink(a, update.target), .names = update.names } }),
            .delete_relationship => |identity| return forward(self.base.ptr, a, .{ .delete_relationship = (try self.sink(a, .{ .relationship = identity })).relationship }),
            .delete_node => |deletion| {
                const stack = try self.overlays(a, deletion.identity.table);
                if (stack.len == 0) return forward(self.base.ptr, a, mutation);
                const layer = stack[0];
                const visible = try get(ptr, a, deletion.identity) orelse return error.CypherDeletedEntity;
                const logical = try view(a, self.graph);
                // Outgoing relationships go with this version. Incoming ones
                // belong to other documents, which are copied up to lose them.
                var incoming: std.ArrayList(v.RelationshipIdentity) = .empty;
                for (logical.relationships) |mapping| for ([_]ast.Direction{ .out, .in }) |direction| {
                    const endpoint = self.graph.label(if (direction == .out) mapping.source_label else mapping.target_label).?.table;
                    if (!std.mem.eql(u8, endpoint, deletion.identity.table)) continue;
                    var after: ?[]const u8 = null;
                    while (true) {
                        const page = try self.expandLayers(a, mapping, deletion.identity, null, direction, after, 256);
                        for (page.items) |relationship| {
                            if (!deletion.detach) return error.CypherNodeHasRelationships;
                            if (relationship.source.eql(deletion.identity) or relationship.ownership != .explicit) continue;
                            try incoming.append(a, .{ .identity = relationship.identity, .index = relationship.index });
                        }
                        after = page.next orelse break;
                        try self.base.vtable.checkpoint(self.base.ptr);
                    }
                };
                for (incoming.items) |identity| try mutate(ptr, a, .{ .delete_relationship = identity });
                const held: v.Identity = .{ .table = layer.table, .key = deletion.identity.key };
                const own = try self.one(a, held);
                var below = try self.base.vtable.get(self.base.ptr, a, deletion.identity) != null;
                for (stack[1..]) |lower| below = below or try self.one(a, .{ .table = lower.table, .key = deletion.identity.key }) != null;
                if (!below) return forward(self.base.ptr, a, .{ .delete_node = .{ .identity = held, .detach = true } });
                // A version below would show again: leave a tombstone instead.
                if (layer.tombstone.len == 0) return error.CypherMutationsUnavailable;
                const mark = try a.dupe(v.Entry, &.{.{ .name = layer.tombstone, .value = .{ .boolean = true } }});
                if (own == null) {
                    // The tombstone keeps the hidden version's values, so it
                    // passes the overlay table's own column rules.
                    var kept: std.ArrayList(v.Entry) = .empty;
                    for (visible.properties) |entry| if (!std.mem.eql(u8, entry.name, layer.tombstone)) try kept.append(a, entry);
                    try kept.appendSlice(a, mark);
                    const copy = try a.create(v.Node);
                    copy.* = .{ .identity = held, .labels = try a.dupe([]const u8, &.{layer.name}), .properties = kept.items };
                    return forward(self.base.ptr, a, .{ .create_node = copy });
                }
                var owned: std.ArrayList(v.RelationshipIdentity) = .empty;
                for (logical.relationships) |mapping| {
                    if (!std.mem.eql(u8, self.graph.label(mapping.source_label).?.table, deletion.identity.table)) continue;
                    const to = self.graph.layerRelationship(mapping, layer) orelse return error.InvalidGraphDefinition;
                    var after: ?[]const u8 = null;
                    while (true) {
                        const page = try self.base.vtable.expand(self.base.ptr, a, to, held, .out, after, 256);
                        for (page.items) |relationship| if (relationship.ownership == .explicit) try owned.append(a, .{ .identity = relationship.identity, .index = relationship.index });
                        after = page.next orelse break;
                    }
                }
                for (owned.items) |identity| try forward(self.base.ptr, a, .{ .delete_relationship = identity });
                return forward(self.base.ptr, a, .{ .set_properties = .{ .target = .{ .node = held }, .properties = mark, .replace = false } });
            },
        }
    }
    fn getRelationship(ptr: *anyopaque, a: A, identity: v.RelationshipIdentity) !?*const v.Relationship {
        const self = cast(ptr);
        const found = try self.holds(a, identity) orelse return null;
        const layer = found.layer orelse return found.relationship;
        const mapping = try self.logicalRelationship(a, layer, found.relationship.type) orelse return error.InvalidGraphDefinition;
        return try surfaceRelationship(a, found.relationship, mapping, identity.identity.table, self.graph.label(mapping.target_label).?.table);
    }
    /// The host projects a staged postimage under the identity it was staged
    /// with, which for a layered label is the top overlay's.
    fn projectNode(ptr: *anyopaque, a: A, node: *const v.Node) !?*const v.Node {
        const self = cast(ptr);
        const call = self.base.vtable.project_node.?;
        const stack = try self.overlays(a, node.identity.table);
        if (stack.len == 0) return call(self.base.ptr, a, node);
        const lowered = try a.create(v.Node);
        lowered.* = .{ .identity = .{ .table = stack[0].table, .key = node.identity.key }, .labels = try a.dupe([]const u8, &.{stack[0].name}), .properties = node.properties };
        const projected = try call(self.base.ptr, a, lowered) orelse return null;
        return if (projected == lowered) node else try self.surface(a, projected, node.identity.table);
    }

    fn surfaceRelationship(a: A, relationship: *const v.Relationship, mapping: catalog.Relationship, source_table: []const u8, target_table: []const u8) !*const v.Relationship {
        const out = try a.create(v.Relationship);
        out.* = relationship.*;
        out.type = mapping.name;
        out.identity.table = source_table;
        out.source.table = source_table;
        out.target.table = target_table;
        if (out.producer) |producer| if (std.mem.eql(u8, producer.table, relationship.source.table)) {
            out.producer = .{ .table = source_table, .key = producer.key };
        };
        return out;
    }
};
