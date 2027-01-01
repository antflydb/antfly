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
    vtable: b.Backend.VTable = undefined,

    pub fn backend(self: *Layers) b.Backend {
        self.vtable = .{
            .bind = bind,
            .checkpoint = checkpoint,
            .scan = scan,
            .scan_where = scanWhere,
            .get = get,
            .get_many = getMany,
            .expand = expand,
            .search = if (self.base.vtable.search != null) search else null,
            .estimate_where = if (self.base.vtable.estimate_where != null) estimateWhere else null,
            .population_upper_bound = if (self.base.vtable.population_upper_bound != null) populationUpperBound else null,
            .set_work = if (self.base.vtable.set_work != null) setWork else null,
            .startup_work = if (self.base.vtable.startup_work != null) startupWork else null,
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
            const node = try self.base.vtable.get(self.base.ptr, a, .{ .table = layer.table, .key = identity.key }) orelse continue;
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
    /// Each layer ranks with its own statistics, so the merged order is by
    /// score but not the order one table of the same documents would give.
    fn search(ptr: *anyopaque, a: A, table: []const u8, input: b.SearchInput) !b.SearchPage {
        const self = cast(ptr);
        const call = self.base.vtable.search.?;
        const stack = try self.overlays(a, table);
        if (stack.len == 0) return call(self.base.ptr, a, table, input);
        var seeds: std.ArrayList(b.Seed) = .empty;
        var examined: usize = 0;
        for (0..stack.len + 1) |step| {
            const overlay: ?catalog.Label = if (step < stack.len) stack[step] else null;
            const page = try call(self.base.ptr, a, if (overlay) |layer| layer.table else table, input);
            examined += page.examined;
            const keys = try a.alloc([]const u8, page.seeds.len);
            for (page.seeds, keys) |seed, *key| key.* = seed.node.identity.key;
            const hidden = try self.shadowed(a, stack[0..step], keys);
            for (page.seeds, hidden) |seed, shadow| {
                if (shadow) continue;
                if (overlay) |layer| {
                    if (!dead(seed.node, layer)) try seeds.append(a, .{ .node = try self.surface(a, seed.node, table), .score = seed.score });
                } else try seeds.append(a, seed);
            }
        }
        std.mem.sort(b.Seed, seeds.items, {}, struct {
            fn before(_: void, left: b.Seed, right: b.Seed) bool {
                return left.score > right.score;
            }
        }.before);
        return .{ .seeds = try seeds.toOwnedSlice(a), .examined = examined, .approximate = true };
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

    fn expand(ptr: *anyopaque, a: A, mapping: catalog.Relationship, identity: v.Identity, direction: ast.Direction, after: ?[]const u8, limit: usize) !b.Page(*const v.Relationship) {
        const self = cast(ptr);
        const source_table = self.graph.label(mapping.source_label).?.table;
        const target_table = self.graph.label(mapping.target_label).?.table;
        const stack = try self.overlays(a, source_table);
        if (stack.len == 0) return self.base.vtable.expand(self.base.ptr, a, mapping, identity, direction, after, limit);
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
                    const node = try self.base.vtable.get(self.base.ptr, a, .{ .table = layer.table, .key = identity.key }) orelse continue;
                    if (dead(node, layer)) break :winner;
                    layer_mapping = self.graph.layerRelationship(mapping, layer) orelse return error.InvalidGraphDefinition;
                    from = .{ .table = layer.table, .key = identity.key };
                    break;
                }
                const page = try self.base.vtable.expand(self.base.ptr, a, layer_mapping, from, .out, position.native, limit);
                examined += page.examined orelse page.items.len;
                native_next = page.next;
                for (page.items) |relationship| try items.append(a, try surfaceRelationship(a, relationship, mapping, source_table, target_table));
            } else {
                const index = position.step - 1;
                const layer_mapping = if (index < stack.len) self.graph.layerRelationship(mapping, stack[index]) orelse return error.InvalidGraphDefinition else mapping;
                const to: v.Identity = .{ .table = self.graph.label(layer_mapping.target_label).?.table, .key = identity.key };
                const page = try self.base.vtable.expand(self.base.ptr, a, layer_mapping, to, .in, position.native, limit);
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
