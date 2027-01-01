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

//! Construction-time ordinal graph. Identifiers are owned once, independent
//! of degree; only integer edges survive between input documents/batches.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const wire = @import("packed.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const edge_type = @import("antfly_local_sources").graph_edge_type;
const Allocator = std.mem.Allocator;

const Dictionary = struct {
    values: std.StringArrayHashMapUnmanaged(bool) = .empty,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        for (self.values.keys()) |key| alloc.free(key);
        self.values.deinit(alloc);
    }

    fn intern(self: *@This(), alloc: Allocator, key: []const u8, local: bool) !u32 {
        if (self.values.getIndex(key)) |i| {
            self.values.values()[i] = self.values.values()[i] or local;
            return @intCast(i);
        }
        const ordinal = std.math.cast(u32, self.values.count()) orelse return error.GraphSegmentTooLarge;
        const owned = try alloc.dupe(u8, key);
        errdefer alloc.free(owned);
        try self.values.put(alloc, owned, local);
        return ordinal;
    }

    fn orderAlloc(self: *const @This(), alloc: Allocator, cancellation: CancellationToken) ![]u32 {
        const order = try alloc.alloc(u32, self.values.count());
        errdefer alloc.free(order);
        for (order, 0..) |*value, i| {
            if (i % 4096 == 0) try cancellation.check();
            value.* = @intCast(i);
        }
        try sortChecked(u32, order, self.values.keys(), struct {
            fn less(keys: []const []const u8, a: u32, b: u32) bool {
                return std.mem.order(u8, keys[a], keys[b]) == .lt;
            }
        }.less, cancellation);
        return order;
    }
};

pub const Edge = struct {
    source: u32,
    target: u32,
    kind: u32,
    table: u32,
    weight: f32,
};

pub const Builder = struct {
    alloc: Allocator,
    nodes: Dictionary = .{},
    kinds: Dictionary = .{},
    tables: Dictionary = .{},
    edges: std.ArrayListUnmanaged(Edge) = .empty,
    local_nodes: usize = 0,

    pub fn deinit(self: *@This()) void {
        self.nodes.deinit(self.alloc);
        self.kinds.deinit(self.alloc);
        self.tables.deinit(self.alloc);
        self.edges.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn nodeCount(self: *const @This()) usize {
        return self.local_nodes;
    }

    pub fn addNode(self: *@This(), node: []const u8) !void {
        _ = try self.internNode(node, true);
    }

    fn internNode(self: *@This(), node: []const u8, local: bool) !u32 {
        const was_local = self.nodes.values.get(node) orelse false;
        const id = try self.nodes.intern(self.alloc, node, local);
        if (local and !was_local) self.local_nodes += 1;
        return id;
    }

    pub fn addEdge(self: *@This(), source: []const u8, target: []const u8, kind: []const u8, weight: f32, table: ?[]const u8) !void {
        if (!std.math.isFinite(weight)) return error.InvalidGraphSegment;
        try edge_type.validateStored(kind);
        if (table) |name| if (name.len == 0) return error.InvalidGraphSegment;
        const src = try self.internNode(source, true);
        const dst = try self.internNode(target, table == null);
        const typ = try self.kinds.intern(self.alloc, kind, false);
        const tbl = if (table) |name| try self.tables.intern(self.alloc, name, false) else wire.no_table;
        try self.edges.append(self.alloc, .{ .source = src, .target = dst, .kind = typ, .table = tbl, .weight = weight });
    }

    /// Does not consume the builder. Dictionary/edge ordering is canonical,
    /// including table-qualified duplicate endpoints and input permutations.
    pub fn encodeAlloc(self: *const @This(), max_bytes: usize, cancellation: CancellationToken) ![]u8 {
        try cancellation.check();
        const node_order = try self.nodes.orderAlloc(self.alloc, cancellation);
        defer self.alloc.free(node_order);
        const type_order = try self.kinds.orderAlloc(self.alloc, cancellation);
        defer self.alloc.free(type_order);
        const table_order = try self.tables.orderAlloc(self.alloc, cancellation);
        defer self.alloc.free(table_order);
        const node_map = try invert(self.alloc, node_order, cancellation);
        defer self.alloc.free(node_map);
        const type_map = try invert(self.alloc, type_order, cancellation);
        defer self.alloc.free(type_map);
        const table_map = try invert(self.alloc, table_order, cancellation);
        defer self.alloc.free(table_map);
        var local_edges: usize = 0;
        for (self.edges.items, 0..) |edge, i| {
            if (i % 4096 == 0) try cancellation.check();
            local_edges += @intFromBool(edge.table == wire.no_table);
        }
        var size: usize = wire.header_len;
        for ([_]*const Dictionary{ &self.nodes, &self.kinds, &self.tables }) |dict| {
            for (dict.values.keys(), 0..) |key, i| {
                if (i % 4096 == 0) try cancellation.check();
                _ = std.math.cast(u32, key.len) orelse return error.GraphSegmentTooLarge;
                size = std.math.add(usize, size, std.math.add(usize, key.len, 4) catch return error.GraphSegmentTooLarge) catch return error.GraphSegmentTooLarge;
            }
        }
        const record_count = std.math.add(usize, self.edges.items.len, local_edges) catch return error.GraphSegmentTooLarge;
        size = std.math.add(usize, size, std.math.mul(usize, record_count, wire.edge_len) catch return error.GraphSegmentTooLarge) catch return error.GraphSegmentTooLarge;
        size = std.math.add(usize, size, std.math.mul(usize, self.nodeCount(), 12) catch return error.GraphSegmentTooLarge) catch return error.GraphSegmentTooLarge;
        const body_len = size;
        if (body_len > max_bytes) return error.GraphSegmentTooLarge;
        // Count and scatter directly into final adjacency storage. No mapped
        // forward/reverse Edge arrays coexist with the immutable wire payload.
        const counts = try self.alloc.alloc([2]u32, node_order.len);
        defer self.alloc.free(counts);
        @memset(counts, .{ 0, 0 });
        for (self.edges.items, 0..) |edge, i| {
            if (i % 4096 == 0) try cancellation.check();
            const src = node_map[edge.source];
            counts[src][0] = std.math.add(u32, counts[src][0], 1) catch return error.GraphSegmentTooLarge;
            if (edge.table == wire.no_table) {
                const dst = node_map[edge.target];
                counts[dst][1] = std.math.add(u32, counts[dst][1], 1) catch return error.GraphSegmentTooLarge;
            }
        }
        var routing_extra: usize = 0;
        for (counts, 0..) |count, i| {
            if (i % 4096 == 0) try cancellation.check();
            routing_extra = std.math.add(usize, routing_extra, wire.typeRunReservation(count[0], count[1], self.kinds.values.count())) catch return error.GraphSegmentTooLarge;
        }
        const layout = try wire.topologyLayout(self.kinds.values.keys(), self.nodes.values.count(), local_edges, body_len, routing_extra, cancellation);
        size = std.math.add(usize, size, layout.extension) catch return error.GraphSegmentTooLarge;
        if (size > max_bytes) return error.GraphSegmentTooLarge;
        const positions = try self.alloc.alloc([2]usize, node_order.len);
        defer self.alloc.free(positions);
        const bytes = try self.alloc.alloc(u8, size);
        errdefer self.alloc.free(bytes);
        @memcpy(bytes[0..4], wire.wire_magic);
        std.mem.writeInt(u16, bytes[4..6], wire.wire_version, .little);
        var pos: usize = 6;
        put(bytes, &pos, @intCast(table_order.len));
        put(bytes, &pos, @intCast(node_order.len));
        put(bytes, &pos, @intCast(type_order.len));
        put(bytes, &pos, @intCast(self.nodeCount()));
        inline for (.{ .{ &self.tables, table_order }, .{ &self.nodes, node_order }, .{ &self.kinds, type_order } }) |pair| {
            for (pair[1], 0..) |i, ordinal| {
                if (ordinal % 4096 == 0) try cancellation.check();
                const key = pair[0].values.keys()[i];
                put(bytes, &pos, @intCast(key.len));
                @memcpy(bytes[pos..][0..key.len], key);
                pos += key.len;
            }
        }
        for (node_order, 0..) |old_node, node| {
            if (node % 256 == 0) try cancellation.check();
            if (!self.nodes.values.values()[old_node]) continue;
            put(bytes, &pos, @intCast(node));
            put(bytes, &pos, counts[node][0]);
            put(bytes, &pos, counts[node][1]);
            for (0..2) |direction| {
                positions[node][direction] = pos;
                pos += @as(usize, counts[node][direction]) * wire.edge_len;
            }
        }
        std.debug.assert(pos == body_len);
        for (self.edges.items, 0..) |edge, i| {
            if (i % 4096 == 0) try cancellation.check();
            const src = node_map[edge.source];
            const dst = node_map[edge.target];
            writeEdge(bytes, &positions[src][0], dst, type_map[edge.kind], edge.weight, if (edge.table == wire.no_table) wire.no_table else table_map[edge.table]);
            if (edge.table == wire.no_table) writeEdge(bytes, &positions[dst][1], src, type_map[edge.kind], edge.weight, wire.no_table);
        }
        for (node_order, 0..) |old_node, node| {
            if (node % 256 == 0) try cancellation.check();
            if (!self.nodes.values.values()[old_node]) continue;
            for (0..2) |direction| {
                if (counts[node][direction] < 2) continue;
                const end = positions[node][direction];
                const start = end - @as(usize, counts[node][direction]) * wire.edge_len;
                const records = std.mem.bytesAsSlice([wire.edge_len]u8, bytes[start..end]);
                try sortChecked([wire.edge_len]u8, records, {}, wireEdgeLess, cancellation);
            }
        }
        try wire.finishEncoding(self.alloc, bytes, body_len, layout.directory, routing_extra, cancellation);
        return bytes;
    }
};

/// Partition large runs in place so a scoped export can stop between groups of
/// comparisons. Small runs use the native sorter. Heapsort bounds worst-case
/// work when repeated partitions make poor progress.
fn sortChecked(comptime T: type, values: []T, context: anytype, comptime less: fn (@TypeOf(context), T, T) bool, token: CancellationToken) !void {
    try token.check();
    if (token.ptr == null or values.len <= 256) return stable_sort.sort(T, values, context, less);
    try sortPartitions(T, values, context, less, token, 2 * @as(usize, std.math.log2_int(usize, values.len)));
    try token.check();
}

fn sortPartitions(comptime T: type, values: []T, context: anytype, comptime less: fn (@TypeOf(context), T, T) bool, token: CancellationToken, depth: usize) !void {
    try token.check();
    if (values.len <= 256) return stable_sort.sort(T, values, context, less);
    if (depth == 0) return heapSortChecked(T, values, context, less, token);
    const pivot = values[values.len / 2];
    var left: usize = 0;
    var right = values.len;
    while (left < right) {
        // The copied pivot and the values exchanged on the previous iteration
        // bound both scans. Poll on indices to include a long one-sided scan.
        while (less(context, values[left], pivot)) {
            left += 1;
            if (left % 512 == 0) try token.check();
        }
        while (less(context, pivot, values[right - 1])) {
            right -= 1;
            if (right % 512 == 0) try token.check();
        }
        if (left >= right - 1) break;
        std.mem.swap(T, &values[left], &values[right - 1]);
        left += 1;
        right -= 1;
        if (left % 512 == 0) try token.check();
    }
    // With a single extreme pivot one side can retain its full length.
    // The depth budget bounds that case as well.
    const split = if (left == 0) 1 else left;
    try sortPartitions(T, values[0..split], context, less, token, depth - 1);
    try sortPartitions(T, values[split..], context, less, token, depth - 1);
}

fn heapSortChecked(comptime T: type, values: []T, context: anytype, comptime less: fn (@TypeOf(context), T, T) bool, cancellation: CancellationToken) !void {
    var checks: usize = 0;
    var start = values.len / 2;
    while (start != 0) {
        start -= 1;
        try sift(T, values, start, context, less, cancellation, &checks);
    }
    var end = values.len;
    while (end > 1) {
        end -= 1;
        std.mem.swap(T, &values[0], &values[end]);
        try sift(T, values[0..end], 0, context, less, cancellation, &checks);
    }
    try cancellation.check();
}
fn sift(comptime T: type, values: []T, initial: usize, context: anytype, comptime less: fn (@TypeOf(context), T, T) bool, cancellation: CancellationToken, checks: *usize) !void {
    var root = initial;
    while (root < values.len / 2) {
        if (checks.* % 1024 == 0) try cancellation.check();
        checks.* +%= 1;
        var child = root * 2 + 1;
        if (child + 1 < values.len and less(context, values[child], values[child + 1])) child += 1;
        if (!less(context, values[root], values[child])) return;
        std.mem.swap(T, &values[root], &values[child]);
        root = child;
    }
}

fn writeEdge(bytes: []u8, pos: *usize, target: u32, kind: u32, weight: f32, table: u32) void {
    put(bytes, pos, target);
    put(bytes, pos, kind);
    put(bytes, pos, @bitCast(weight));
    put(bytes, pos, table);
}

fn wireEdgeLess(_: void, a: [wire.edge_len]u8, b: [wire.edge_len]u8) bool {
    const kind_a = std.mem.readInt(u32, a[4..8], .little);
    const kind_b = std.mem.readInt(u32, b[4..8], .little);
    if (kind_a != kind_b) return kind_a < kind_b;
    const target_a = std.mem.readInt(u32, a[0..4], .little);
    const target_b = std.mem.readInt(u32, b[0..4], .little);
    if (target_a != target_b) return target_a < target_b;
    const weight_a: f32 = @bitCast(std.mem.readInt(u32, a[8..12], .little));
    const weight_b: f32 = @bitCast(std.mem.readInt(u32, b[8..12], .little));
    if (weight_a != weight_b) return weight_a < weight_b;
    const table_a = std.mem.readInt(u32, a[12..16], .little);
    const table_b = std.mem.readInt(u32, b[12..16], .little);
    if (table_a != table_b) return table_a < table_b;
    // Distinct signed-zero encodings need a deterministic wire order.
    return @as(u32, @bitCast(weight_a)) < @as(u32, @bitCast(weight_b));
}

fn invert(alloc: Allocator, order: []const u32, cancellation: CancellationToken) ![]u32 {
    const result = try alloc.alloc(u32, order.len);
    errdefer alloc.free(result);
    for (order, 0..) |old, new| {
        if (new % 4096 == 0) try cancellation.check();
        result[old] = @intCast(new);
    }
    return result;
}

fn put(bytes: []u8, pos: *usize, value: u32) void {
    std.mem.writeInt(u32, bytes[pos.*..][0..4], value, .little);
    pos.* += 4;
}

test "serverless ordinal graph builder owns identifiers and canonicalizes directions and qualified endpoints" {
    const alloc = std.testing.allocator;
    var first = Builder{ .alloc = alloc };
    defer first.deinit();
    var second = Builder{ .alloc = alloc };
    defer second.deinit();
    try first.addEdge("b", "a", "link", 1, null);
    try first.addEdge("a", "remote", "link", 2, "other");
    try first.addNode("isolated");
    try second.addNode("isolated");
    try second.addEdge("a", "remote", "link", 2, "other");
    try second.addEdge("b", "a", "link", 1, null);
    const a = try first.encodeAlloc(4096, .none);
    defer alloc.free(a);
    const b = try second.encodeAlloc(4096, .none);
    defer alloc.free(b);
    try std.testing.expectEqualSlices(u8, a, b);
    var view = try wire.viewAlloc(alloc, a, .{}, .none);
    defer view.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), view.adjacencies.len);
    try std.testing.expectEqual(@as(usize, 4), view.nodes.len);
    try std.testing.expectEqual(@as(usize, wire.edge_len), view.adjacencies[0].in.len);
    try std.testing.expectError(error.GraphSegmentTooLarge, first.encodeAlloc(a.len - 1, .none));
}

test "serverless ordinal graph builder packs skewed duplicate and qualified adjacency canonically" {
    const alloc = std.testing.allocator;
    var forward = Builder{ .alloc = alloc };
    defer forward.deinit();
    var reverse = Builder{ .alloc = alloc };
    defer reverse.deinit();
    const nodes = [_][]const u8{ "hub", "a", "b", "remote" };
    const kinds = [_][]const u8{ "z", "a" };
    for (0..512) |i| {
        const j = 511 - i;
        // A high-degree hub, self-loops, repeated edges, negative weights,
        // multiple types and qualified endpoints exercise both orientations.
        try forward.addEdge("hub", nodes[i % nodes.len], kinds[i % kinds.len], @as(f32, @floatFromInt(i % 7)) - 3, if (i % 5 == 0) "other" else null);
        try reverse.addEdge("hub", nodes[j % nodes.len], kinds[j % kinds.len], @as(f32, @floatFromInt(j % 7)) - 3, if (j % 5 == 0) "other" else null);
    }
    const a = try forward.encodeAlloc(64 * 1024, .none);
    defer alloc.free(a);
    const b = try reverse.encodeAlloc(64 * 1024, .none);
    defer alloc.free(b);
    try std.testing.expectEqualSlices(u8, a, b);
    var view = try wire.viewAlloc(alloc, a, .{}, .none);
    defer view.deinit(alloc);
    var outgoing: usize = 0;
    var incoming: usize = 0;
    for (view.adjacencies) |adjacency| {
        outgoing += adjacency.out.len / wire.edge_len;
        incoming += adjacency.in.len / wire.edge_len;
    }
    try std.testing.expectEqual(@as(usize, 512), outgoing);
    try std.testing.expectEqual(@as(usize, 409), incoming);
}

test "serverless ordinal graph builder allocation failure is recoverable by destruction" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, struct {
        fn run(alloc: Allocator) !void {
            var builder = Builder{ .alloc = alloc };
            defer builder.deinit();
            try builder.addEdge("source", "target", "link", 1, null);
            try builder.addEdge("source", "remote", "link", 2, "table");
            const bytes = try builder.encodeAlloc(4096, .none);
            defer alloc.free(bytes);
        }
    }.run, .{});
}

test "serverless graph sort interrupts dictionary ordering and preserves canonical output" {
    const Probe = struct {
        count: usize = 0,
        fn check(raw: *const anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.count += 1;
            if (self.count == 3) return error.DeadlineExceeded;
        }
    };
    var values: [4096]u32 = undefined;
    for (0..4) |distribution| {
        for (&values, 0..) |*v, i| v.* = @intCast(switch (distribution) {
            0 => values.len - i,
            1 => i,
            2 => i % 3,
            else => (i * 7919) % values.len,
        });
        var expected = values;
        std.mem.sort(u32, &expected, {}, std.sort.asc(u32));
        var probe: Probe = .{};
        try std.testing.expectError(error.DeadlineExceeded, sortChecked(u32, &values, {}, std.sort.asc(u32), .{ .ptr = &probe, .check_fn = Probe.check }));
        var flag = std.atomic.Value(bool).init(false);
        try sortChecked(u32, &values, {}, std.sort.asc(u32), .fromAtomic(&flag));
        try std.testing.expectEqualSlices(u32, &expected, &values);
    }
}

test "serverless graph parallel edges have a canonical signed zero tie break" {
    var forward: Builder = .{ .alloc = std.testing.allocator };
    var reverse: Builder = .{ .alloc = std.testing.allocator };
    defer forward.deinit();
    defer reverse.deinit();
    for (0..513) |i| {
        try forward.addEdge("hub", "leaf", "link", if (i < 128) -0.0 else 0.0, null);
        try reverse.addEdge("hub", "leaf", "link", if (i >= 385) -0.0 else 0.0, null);
    }
    const expected = try forward.encodeAlloc(1024 * 1024, .none);
    defer std.testing.allocator.free(expected);
    var live = std.atomic.Value(bool).init(false);
    const actual = try reverse.encodeAlloc(1024 * 1024, .fromAtomic(&live));
    defer std.testing.allocator.free(actual);
    try std.testing.expectEqualSlices(u8, expected, actual);
}
