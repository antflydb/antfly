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
const values = @import("value.zig");
pub const Label = struct {
    name: []const u8,
    table: []const u8,
    /// Authoritative physical incarnation; zero is reserved for host-defined
    /// graphs whose authority provider owns identity validation.
    table_id: u64 = 0,
    logical_table: []const u8 = "",
    database: []const u8 = "default",
    namespace: []const u8 = "public",
    /// Equality predicates defining a logical label over stored fields.
    predicate: []const values.Entry = &.{},
    /// Names the label this one overlays. A document in this table replaces
    /// the document with the same key in every statement that reads the named
    /// label; the overlay label itself cannot appear in a pattern. Overlays
    /// of one label apply in definition order, first on top.
    overlay_of: []const u8 = "",
    /// Property of an overlay document. Boolean true hides the key.
    tombstone: []const u8 = "",
    pub fn sameTable(self: Label, other: Label) bool {
        return std.mem.eql(u8, self.table, other.table) and std.mem.eql(u8, self.database, other.database) and std.mem.eql(u8, self.namespace, other.namespace);
    }
};
pub const IndexIdentity = struct { incarnation: u64, config_hash: u64 };
pub const Relationship = struct {
    name: []const u8,
    index: []const u8,
    source_label: []const u8,
    target_label: []const u8,
    stored_type: []const u8,
    identity: ?IndexIdentity = null,
};
pub const Definition = struct {
    labels: []const struct { name: []const u8, table: std.json.Value, where: ?std.json.Value = null, overlay_of: []const u8 = "", tombstone: []const u8 = "" },
    relationships: []const struct { name: []const u8, index: []const u8, source_label: []const u8, target_label: []const u8, stored_type: []const u8 } = &.{},
};

/// Caller-owned normalized definition. Parsing rejects unknown wire fields;
/// identity and revision come exclusively from the authoritative catalog.
pub fn parseDefinition(a: std.mem.Allocator, name: []const u8, incarnation: u64, revision: u64, json: []const u8) !Graph {
    const wire = try std.json.parseFromSliceLeaky(Definition, a, json, .{ .allocate = .alloc_always, .parse_numbers = false });
    const labels = try a.alloc(Label, wire.labels.len);
    for (wire.labels, labels) |label_value, *out| {
        const predicate = if (label_value.where) |where| try values.Value.fromJson(a, where) else values.Value{ .map = &.{} };
        if (predicate != .map) return error.InvalidGraphDefinition;
        const Target = struct { database: []const u8 = "default", namespace: []const u8 = "public", table: []const u8 };
        const target: Target = switch (label_value.table) {
            .string => |table| .{ .table = table },
            .object => try std.json.parseFromValueLeaky(Target, a, label_value.table, .{ .allocate = .alloc_always }),
            else => return error.InvalidGraphDefinition,
        };
        out.* = .{ .name = label_value.name, .table = target.table, .logical_table = target.table, .database = target.database, .namespace = target.namespace, .predicate = predicate.map, .overlay_of = label_value.overlay_of, .tombstone = label_value.tombstone };
    }
    const relationships = try a.alloc(Relationship, wire.relationships.len);
    for (wire.relationships, relationships) |input, *out| out.* = .{ .name = input.name, .index = input.index, .source_label = input.source_label, .target_label = input.target_label, .stored_type = input.stored_type };
    const graph: Graph = .{ .name = try a.dupe(u8, name), .incarnation = incarnation, .revision = revision, .labels = labels, .relationships = relationships };
    try graph.validate();
    return graph;
}
pub const Graph = struct {
    name: []const u8,
    incarnation: u64,
    revision: u64,
    labels: []const Label,
    relationships: []const Relationship,
    /// Own catalog values directly; Value's wire JSON intentionally has a
    /// different representation from its internal tagged union.
    pub fn clone(self: Graph, a: std.mem.Allocator) !Graph {
        var result = self;
        result.name = try a.dupe(u8, self.name);
        const labels = try a.alloc(Label, self.labels.len);
        for (self.labels, labels) |label_value, *out| {
            out.* = label_value;
            inline for (.{ "name", "table", "logical_table", "database", "namespace", "overlay_of", "tombstone" }) |field| @field(out, field) = try a.dupe(u8, @field(label_value, field));
            out.predicate = (try (values.Value{ .map = label_value.predicate }).clone(a)).map;
        }
        result.labels = labels;
        const relationships = try a.alloc(Relationship, self.relationships.len);
        for (self.relationships, relationships) |relationship_value, *out| {
            out.* = relationship_value;
            inline for (.{ "name", "index", "source_label", "target_label", "stored_type" }) |field| @field(out, field) = try a.dupe(u8, @field(relationship_value, field));
        }
        result.relationships = relationships;
        return result;
    }
    pub fn label(self: Graph, name: []const u8) ?Label {
        for (self.labels) |l| if (std.mem.eql(u8, l.name, name)) return l;
        return null;
    }
    pub fn relationship(self: Graph, name: []const u8) ?Relationship {
        for (self.relationships) |r| if (std.mem.eql(u8, r.name, name)) return r;
        return null;
    }
    pub fn validate(self: Graph) !void {
        if (self.name.len == 0 or self.incarnation == 0 or self.revision == 0 or self.labels.len == 0 or self.labels.len > 64 or self.relationships.len > 64) return error.InvalidGraphDefinition;
        for (self.labels, 0..) |l, i| {
            if (l.name.len == 0 or l.table.len == 0 or l.database.len == 0 or l.namespace.len == 0) return error.InvalidGraphDefinition;
            for (self.labels[0..i]) |other| if (std.mem.eql(u8, l.name, other.name)) return error.DuplicateGraphLabel;
            if (l.overlay_of.len == 0) {
                if (l.tombstone.len != 0) return error.InvalidGraphDefinition;
                continue;
            }
            // Layers are keyed by table: one base label, plain overlays.
            const base = self.label(l.overlay_of) orelse return error.InvalidGraphDefinition;
            if (base.overlay_of.len != 0 or l.predicate.len != 0 or !std.mem.eql(u8, base.database, l.database) or !std.mem.eql(u8, base.namespace, l.namespace)) return error.InvalidGraphDefinition;
            for (self.labels) |other| {
                if (std.mem.eql(u8, other.name, l.name)) continue;
                if (other.sameTable(l) or (other.sameTable(base) and !std.mem.eql(u8, other.name, base.name))) return error.InvalidGraphDefinition;
            }
        }
        for (self.relationships, 0..) |r, i| {
            if (r.name.len == 0 or r.index.len == 0 or r.stored_type.len == 0 or self.label(r.source_label) == null or self.label(r.target_label) == null) return error.InvalidGraphDefinition;
            for (self.relationships[0..i]) |other| if (std.mem.eql(u8, r.name, other.name)) return error.DuplicateGraphRelationship;
            // A Cypher relationship has one type. Reinterpreting one physical
            // edge under overlapping mappings would duplicate untyped MATCH
            // results and give equal relationship IDs different types.
            const source = self.label(r.source_label).?;
            for (self.relationships[0..i]) |other| {
                const previous = self.label(other.source_label).?;
                if (std.mem.eql(u8, r.index, other.index) and std.mem.eql(u8, r.stored_type, other.stored_type) and
                    std.mem.eql(u8, source.table, previous.table) and std.mem.eql(u8, source.database, previous.database) and std.mem.eql(u8, source.namespace, previous.namespace)) return error.AmbiguousGraphRelationship;
            }
            if (r.identity) |identity| if (identity.incarnation == 0 or identity.config_hash == 0) return error.InvalidGraphDefinition;
            // Edges live on their source document. Every layer of a source
            // label must map the same stored edges, or documents in that
            // layer would silently lose their relationships.
            const target = self.label(r.target_label).?;
            if (source.overlay_of.len != 0) {
                var mapped = false;
                for (self.relationships) |other| {
                    if (!std.mem.eql(u8, other.source_label, source.overlay_of) or !std.mem.eql(u8, other.index, r.index) or !std.mem.eql(u8, other.stored_type, r.stored_type)) continue;
                    mapped = std.mem.eql(u8, other.target_label, r.target_label) or std.mem.eql(u8, other.target_label, target.overlay_of);
                }
                if (!mapped) return error.InvalidGraphDefinition;
            } else {
                if (target.overlay_of.len != 0) return error.InvalidGraphDefinition;
                for (self.labels) |layer| if (std.mem.eql(u8, layer.overlay_of, source.name)) {
                    if (self.layerRelationship(r, layer) == null) return error.InvalidGraphDefinition;
                };
            }
        }
    }
    /// The mapping of `relationship`'s stored edges in one overlay of its
    /// source label.
    pub fn layerRelationship(self: Graph, mapping: Relationship, layer: Label) ?Relationship {
        for (self.relationships) |r| {
            if (std.mem.eql(u8, r.source_label, layer.name) and std.mem.eql(u8, r.index, mapping.index) and std.mem.eql(u8, r.stored_type, mapping.stored_type)) return r;
        }
        return null;
    }
    pub fn layered(self: Graph) bool {
        for (self.labels) |l| if (l.overlay_of.len != 0) return true;
        return false;
    }
    pub fn admits(self: Graph, node: *const values.Node, label_name: []const u8, work: *@import("value_work.zig").Work) !bool {
        const l = self.label(label_name) orelse return false;
        if (!std.mem.eql(u8, node.identity.table, l.table)) return false;
        for (l.predicate) |entry| if (!(try work.equal(try work.property(.{ .node = node }, entry.name), entry.value) orelse false)) return false;
        return true;
    }
};

/// Durable graph records are normalized data. Persistence adapters atomically
/// compare revisions and authorize graph resources and their underlying tables.
pub const Store = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    pub const VTable = struct {
        get: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!?Graph,
        list: *const fn (*anyopaque, std.mem.Allocator) anyerror![]const Graph,
        put: *const fn (*anyopaque, Graph, ?u64) anyerror!void,
        drop: *const fn (*anyopaque, []const u8, u64) anyerror!void,
    };
    pub fn put(self: Store, graph: Graph, expected_revision: ?u64) !void {
        try graph.validate();
        try self.vtable.put(self.ptr, graph, expected_revision);
    }
};

test "catalog clone owns label predicates independently of wire serialization" {
    var retained = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer retained.deinit();
    const cloned = blk: {
        var source = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer source.deinit();
        const graph = try parseDefinition(source.allocator(), "g", 1, 1,
            \\{"labels":[{"name":"D","table":"docs","where":{"flag":true,"name":"kept","nested":{"x":[1,null]}}}],"relationships":[{"name":"R","index":"links","source_label":"D","target_label":"D","stored_type":"r"}]}
        );
        break :blk try graph.clone(retained.allocator());
    };
    try cloned.validate();
    try std.testing.expectEqualStrings("g", cloned.name);
    try std.testing.expectEqualStrings("links", cloned.relationships[0].index);
    try std.testing.expectEqualStrings("kept", cloned.labels[0].predicate[1].value.string);
    try std.testing.expectEqual(@as(i64, 1), cloned.labels[0].predicate[2].value.map[0].value.list[0].integer);
    try std.testing.expect(cloned.labels[0].predicate[2].value.map[0].value.list[1] == .null);
}
