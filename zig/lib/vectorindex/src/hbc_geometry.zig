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

//! Explicit diagnostics on a pinned HBC tree. Never walk the tree on a
//! serving request. The caller owns the immutable reader and scratch budget.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Result = struct {
    nodes: usize = 0,
    leaves: usize = 0,
    memberships: usize = 0,
    depth_min: usize = 0,
    depth_max: usize = 0,
    occupancy_min: usize = 0,
    occupancy_p50: usize = 0,
    occupancy_p95: usize = 0,
    occupancy_max: usize = 0,
    sibling_pairs: u64 = 0,
    sibling_cosine: ?f64 = null,
    within_leaf_variance: ?f64 = null,
};

/// An optional exact-vector scan. IDs must resolve against the same version
/// as the pinned tree. Without this callback diagnostics touch nodes only.
pub const Vectors = struct {
    ctx: *anyopaque,
    read: *const fn (*anyopaque, u64, []f32) anyerror![]const f32,
};

// For unit directions, the dot product with the running sum accounts
// for every unordered sibling pair once, without a quadratic distance table.
const Directions = struct {
    sum: []f64,
    n: u64 = 0,
    products: f64 = 0,

    fn add(self: *Directions, v: []const f32) !void {
        if (v.len != self.sum.len) return error.InvalidCentroid;
        var norm: f64 = 0;
        for (v) |x| norm += @as(f64, x) * x;
        if (!std.math.isFinite(norm)) return error.InvalidCentroid;
        if (norm == 0) return;
        const scale = 1 / @sqrt(norm);
        for (v, self.sum) |x, *s| {
            const z = x * scale;
            self.products += s.* * z;
            s.* += z;
        }
        self.n += 1;
    }

    fn residual(self: Directions) f64 {
        if (self.n == 0) return 0;
        const n: f64 = @floatFromInt(self.n);
        var norm: f64 = 0;
        for (self.sum) |x| norm += x * x;
        return @max(0, n - norm / n);
    }
};

const Scan = struct {
    alloc: Allocator,
    max_nodes: usize,
    sizes: std.ArrayListUnmanaged(usize) = .empty,
    seen: std.AutoHashMapUnmanaged(u64, void) = .empty,
    scratch: []f32,
    vectors: ?Vectors,
    result: Result = .{},
    dot_sum: f64 = 0,
    residual_sum: f64 = 0,
    samples: u64 = 0,

    fn visit(self: *Scan, index: anytype, txn: anytype, id: u64, depth: usize, parent: ?*Directions) anyerror!void {
        if (depth > 64 or self.result.nodes >= self.max_nodes) return error.GeometryScanLimit;
        if ((try self.seen.getOrPut(self.alloc, id)).found_existing) return error.DuplicateTreeNode;
        var node = try index.loadNode(txn, id);
        defer node.deinit(index.alloc);
        self.result.nodes += 1;
        if (parent) |d| try d.add(node.centroid);
        const sum = try self.alloc.alloc(f64, index.config.dims);
        defer self.alloc.free(sum);
        @memset(sum, 0);
        var d = Directions{ .sum = sum };
        if (node.is_leaf) {
            try self.sizes.append(self.alloc, node.members.len);
            const r = &self.result;
            if (r.leaves == 0 or depth < r.depth_min) r.depth_min = depth;
            r.depth_max = @max(r.depth_max, depth);
            r.leaves += 1;
            r.memberships += node.members.len;
            if (self.vectors) |v| {
                for (node.members) |member| try d.add(try v.read(v.ctx, member, self.scratch));
                self.residual_sum += d.residual();
                self.samples += d.n;
            }
        } else {
            for (node.children) |child| try self.visit(index, txn, child, depth + 1, &d);
            self.result.sibling_pairs += d.n * (d.n -| 1) / 2;
            self.dot_sum += d.products;
        }
    }
};

pub fn measure(index: anytype, txn: anytype, root: u64, alloc: Allocator, max_nodes: usize, vectors: ?Vectors) !Result {
    if (root == 0) return .{};
    var scan = Scan{ .alloc = alloc, .max_nodes = max_nodes, .vectors = vectors, .scratch = try alloc.alloc(f32, if (vectors != null) index.config.dims else 0) };
    defer alloc.free(scan.scratch);
    defer scan.seen.deinit(alloc);
    defer scan.sizes.deinit(alloc);
    try scan.visit(index, txn, root, 0, null);
    var r = scan.result;
    if (r.sibling_pairs > 0) r.sibling_cosine = scan.dot_sum / @as(f64, @floatFromInt(r.sibling_pairs));
    if (scan.samples > 0) r.within_leaf_variance = scan.residual_sum / @as(f64, @floatFromInt(scan.samples));
    const sorted = scan.sizes.items;
    if (sorted.len > 0) {
        std.mem.sort(usize, sorted, {}, std.sort.asc(usize));
        r.occupancy_min = sorted[0];
        r.occupancy_max = sorted[sorted.len - 1];
        r.occupancy_p50 = sorted[(sorted.len - 1) / 2];
        r.occupancy_p95 = sorted[sorted.len - 1 - sorted.len / 20];
    }
    return r;
}

test "HBC geometry counts unit direction pairs and weighted within-leaf residual" {
    var sum = [_]f64{ 0, 0 };
    var d = Directions{ .sum = &sum };
    try d.add(&.{ 2, 0 });
    try d.add(&.{ 0, 0 });
    try d.add(&.{ 0, 3 });
    try d.add(&.{ 4, 0 });
    try std.testing.expectEqual(@as(u64, 3), d.n);
    try std.testing.expectApproxEqAbs(@as(f64, 1), d.products, 1e-12);
    try std.testing.expectApproxEqAbs(@as(f64, 4.0 / 3.0), d.residual(), 1e-12);
    try std.testing.expectError(error.InvalidCentroid, d.add(&.{1}));
}

test "HBC geometry stops on cycles, stale members and the traversal ceiling" {
    const Tree = struct {
        alloc: Allocator = std.testing.allocator,
        config: struct { dims: usize = 2 } = .{},
        cyclic: bool = false,

        const Node = struct {
            centroid: []const f32 = &.{ 1, 0 },
            is_leaf: bool,
            children: []const u64 = &.{},
            members: []const u64 = &.{},
            fn deinit(_: *@This(), _: Allocator) void {}
        };
        fn loadNode(self: *@This(), _: void, id: u64) !Node {
            return switch (id) {
                1 => .{ .is_leaf = false, .children = if (self.cyclic) &.{1} else &.{ 2, 3 } },
                2 => .{ .is_leaf = true, .members = &.{ 1, 2 } },
                3 => .{ .is_leaf = true, .centroid = &.{ 0, 1 }, .members = &.{3} },
                else => error.MissingNode,
            };
        }
        fn read(_: *anyopaque, id: u64, _: []f32) ![]const f32 {
            if (id == 3) return error.Stale;
            return &.{ 1, 0 };
        }
    };
    var tree = Tree{};
    const a = std.testing.allocator;
    const r = try measure(&tree, {}, 1, a, 3, null);
    try std.testing.expectEqual(@as(usize, 2), r.leaves);
    try std.testing.expectEqual(@as(usize, 1), r.occupancy_p50);
    try std.testing.expectEqual(@as(usize, 2), r.occupancy_p95);
    try std.testing.expectEqual(@as(f64, 0), r.sibling_cosine.?);
    try std.testing.expect(r.within_leaf_variance == null);
    try std.testing.expectError(error.GeometryScanLimit, measure(&tree, {}, 1, a, 2, null));
    try std.testing.expectError(error.Stale, measure(&tree, {}, 1, a, 3, .{ .ctx = &tree, .read = Tree.read }));
    tree.cyclic = true;
    try std.testing.expectError(error.DuplicateTreeNode, measure(&tree, {}, 1, a, 3, null));
}
