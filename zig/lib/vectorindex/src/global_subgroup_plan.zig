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

//! Query-local work plan. Every borrowed span belongs to the one immutable
//! generation identified by `generation`; the enclosing query owns its lease.
//! Capacity must be admitted before allocation. No representative copies.
const std = @import("std");
const proto = @import("antfly_vector").proto;
const grouping = @import("posting_subgroups.zig");
pub const weighted = @import("weighted_subgroup_selection.zig");
pub const Leaf = struct {
    leaf_id: u64,
    ids: []const u64,
    set: proto.RaBitQuantizedVectorSet,
    plan: grouping.View,
    first_group: usize,
};
pub const Plan = struct {
    leaves: []Leaf = &.{},
    entries: []weighted.Entry = &.{},
    selected: []bool = &.{},
    leaf_count: usize = 0,
    group_count: usize = 0,
    generation: ?*const anyopaque = null,
    active: bool = false,

    pub fn bytes(self: *const Plan) u64 {
        return self.leaves.len * @sizeOf(Leaf) + self.entries.len * @sizeOf(weighted.Entry) + self.selected.len;
    }
    pub fn projectedBytes(self: *const Plan, count: usize) !u64 {
        const groups = try std.math.mul(usize, count, grouping.max_groups);
        var size = try std.math.mul(u64, @max(count, self.leaves.len), @sizeOf(Leaf));
        size = try std.math.add(u64, size, try std.math.mul(u64, @max(groups, self.entries.len), @sizeOf(weighted.Entry)));
        return std.math.add(u64, size, @max(groups, self.selected.len));
    }
    pub fn ensureCapacity(self: *Plan, alloc: std.mem.Allocator, count: usize) !void {
        const groups = try std.math.mul(usize, count, grouping.max_groups);
        if (count > self.leaves.len) self.leaves = try alloc.realloc(self.leaves, count);
        if (groups > self.entries.len) self.entries = try alloc.realloc(self.entries, groups);
        if (groups > self.selected.len) self.selected = try alloc.realloc(self.selected, groups);
    }
    pub fn reset(self: *Plan) void {
        self.leaf_count = 0;
        self.group_count = 0;
        self.generation = null;
        self.active = false;
    }
    pub fn deinit(self: *Plan, alloc: std.mem.Allocator) void {
        alloc.free(self.leaves);
        alloc.free(self.entries);
        alloc.free(self.selected);
        self.* = .{};
    }
    pub fn append(self: *Plan, leaf_id: u64, ids: []const u64, set: proto.RaBitQuantizedVectorSet, groups: grouping.View) bool {
        if (!self.active or self.leaf_count == self.leaves.len or groups.ends.len > self.entries.len - self.group_count) return false;
        self.leaves[self.leaf_count] = .{ .leaf_id = leaf_id, .ids = ids, .set = set, .plan = groups, .first_group = self.group_count };
        self.leaf_count += 1;
        self.group_count += groups.ends.len;
        return true;
    }

    /// Each entry carries the negative of a geometric distance upper
    /// bound. The selection mask here identifies witnesses, never the
    /// groups to score. A missing proof or a short page means scan all.
    pub fn witnessUpper(self: *Plan, k: usize, total: u64, cancel: ?weighted.Cancellation) !?f64 {
        var ids: [256]u64 = undefined;
        if (k == 0 or k > ids.len or k > total) return null;
        const entries = self.entries[0..self.group_count];
        const mask = self.selected[0..self.group_count];
        _ = try weighted.select(entries, mask, k, cancel);
        var upper: f64 = 0;
        for (entries) |entry| {
            if (mask[entry.id]) upper = @max(upper, -entry.score);
        }
        if (upper >= 2) return null;
        // A vector can occur more than once. Count distinct identities,
        // falling back to a full scan if the weighted prefix was too small.
        var used: usize = 0;
        for (self.leaves[0..self.leaf_count]) |leaf| {
            if (cancel) |token| if (token.cancelled(token.ptr)) return error.Canceled;
            for (0..leaf.plan.ends.len) |group| {
                if (!mask[leaf.first_group + group]) continue;
                const r = leaf.plan.range(group);
                for (leaf.ids[r.start..r.end]) |id| {
                    if (std.mem.indexOfScalar(u64, ids[0..used], id) != null) continue;
                    ids[used] = id;
                    used += 1;
                    if (used == k) return upper;
                }
            }
        }
        return null;
    }
};

/// Representatives are ANN hints, not certificates or public exact scores.
pub fn dot(query: []const f32, center: []const f32) f32 {
    var sum: @Vector(16, f32) = @splat(0);
    var offset: usize = 0;
    while (offset + 16 <= query.len) : (offset += 16) {
        const a: @Vector(16, f32) = query[offset..][0..16].*;
        const b: @Vector(16, f32) = center[offset..][0..16].*;
        sum += a * b;
    }
    var result = @reduce(.Add, sum);
    while (offset < query.len) : (offset += 1) result += query[offset] * center[offset];
    return result;
}

fn allocationExercise(alloc: std.mem.Allocator) !void {
    var plan = Plan{};
    defer plan.deinit(alloc);
    const projected = try plan.projectedBytes(19);
    try plan.ensureCapacity(alloc, 19);
    try std.testing.expectEqual(projected, plan.bytes());
    try std.testing.expectEqual(projected, try plan.projectedBytes(1));
    var identity: u8 = 0;
    plan.generation = &identity;
    plan.active = true;
    plan.reset();
    try std.testing.expect(plan.generation == null and !plan.active);
    try std.testing.expectEqual(projected, plan.bytes());
}

test "global subgroup plan capacity accounting reset and allocation failures" {
    try allocationExercise(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, allocationExercise, .{});
    const plan = Plan{};
    try std.testing.expectError(error.Overflow, plan.projectedBytes(std.math.maxInt(usize)));
}

test "geometric cutoff requires distinct witnesses and fails open on missing proof" {
    var plan = Plan{};
    defer plan.deinit(std.testing.allocator);
    try plan.ensureCapacity(std.testing.allocator, 1);
    plan.active = true;
    var ids = [_]u64{ 10, 11, 10, 12 };
    try std.testing.expect(plan.append(5, &ids, .{}, .{ .dims = 2, .rows = &.{ 0, 1, 2, 3 }, .ends = &.{ 2, 4 }, .centers = &.{ 1, 0, 0, 1 } }));
    plan.entries[0] = .{ .score = -0.5, .id = 0, .weight = 2 };
    plan.entries[1] = .{ .score = -0.25, .id = 1, .weight = 2 };
    try std.testing.expectEqual(@as(?f64, 0.25), try plan.witnessUpper(2, 4, null));
    try std.testing.expectEqual(@as(?f64, 0.5), try plan.witnessUpper(3, 4, null));
    try std.testing.expect((try plan.witnessUpper(4, 4, null)) == null);
    ids[2] = 13;
    try std.testing.expectEqual(@as(?f64, 0.5), try plan.witnessUpper(4, 4, null));
    plan.entries[1].score = -2;
    try std.testing.expect((try plan.witnessUpper(4, 4, null)) == null);
    try std.testing.expect((try plan.witnessUpper(257, 500, null)) == null);
}
