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

pub const Group = struct {
    table_id: u64,
    group_id: u64,

    fn lessThan(_: void, left: Group, right: Group) bool {
        if (left.table_id != right.table_id) return left.table_id < right.table_id;
        return left.group_id < right.group_id;
    }
};

groups: []Group,

/// Each local group uses its first catalog range, matching findRangeByGroupId.
/// Sorting once preserves ascending group order within each table.
pub fn init(alloc: std.mem.Allocator, intents: anytype, node_id: u64, single_role_store: bool, ranges: anytype) !@This() {
    var pending: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer pending.deinit(alloc);
    for (intents) |intent| {
        if (intent.record.local_node_id == node_id) try pending.put(alloc, intent.record.group_id, {});
    }
    if (pending.count() == 0 and single_role_store) {
        for (ranges) |range| try pending.put(alloc, range.group_id, {});
    }
    if (pending.count() == 0) return .{ .groups = &.{} };
    var groups: std.ArrayList(Group) = .empty;
    errdefer groups.deinit(alloc);
    for (ranges) |range| {
        if (!pending.remove(range.group_id)) continue;
        try groups.append(alloc, .{ .group_id = range.group_id, .table_id = range.table_id });
        if (pending.count() == 0) break;
    }
    std.mem.sort(Group, groups.items, {}, Group.lessThan);
    return .{ .groups = try groups.toOwnedSlice(alloc) };
}

pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
    alloc.free(self.groups);
}

pub fn forTable(self: @This(), table_id: u64) []const Group {
    var low: usize = 0;
    var high = self.groups.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        if (self.groups[mid].table_id < table_id) low = mid + 1 else high = mid;
    }
    var end = low;
    while (end < self.groups.len and self.groups[end].table_id == table_id) end += 1;
    return self.groups[low..end];
}

test "status group index preserves local membership, order and first range" {
    const ranges = [_]Group{ .{ .table_id = 2, .group_id = 7 }, .{ .table_id = 6, .group_id = 7 }, .{ .table_id = 2, .group_id = 4 }, .{ .table_id = 3, .group_id = 9 } };
    const Intent = struct { record: struct { local_node_id: u64, group_id: u64 } };
    const intents = [_]Intent{
        .{ .record = .{ .local_node_id = 1, .group_id = 4 } },
        .{ .record = .{ .local_node_id = 1, .group_id = 7 } },
        .{ .record = .{ .local_node_id = 1, .group_id = 7 } },
        .{ .record = .{ .local_node_id = 1, .group_id = 8 } },
        .{ .record = .{ .local_node_id = 2, .group_id = 9 } },
    };
    var index = try init(std.testing.allocator, &intents, 1, true, &ranges);
    defer index.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(Group, &.{ ranges[2], ranges[0] }, index.forTable(2));
    for ([_]u64{ 1, 3, 6 }) |id| try std.testing.expectEqual(@as(usize, 0), index.forTable(id).len);
    var fallback = try init(std.testing.allocator, &intents, 3, true, &ranges);
    defer fallback.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(Group, &.{ranges[3]}, fallback.forTable(3));
    var absent = try init(std.testing.allocator, &intents, 3, false, &ranges);
    defer absent.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), absent.groups.len);
}
