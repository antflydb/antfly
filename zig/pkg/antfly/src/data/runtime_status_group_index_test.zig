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
const Index = @import("runtime_status_group_index.zig");

test "status group index preserves local membership, order and first range" {
    const ranges = [_]Index.Group{ .{ .table_id = 2, .group_id = 7 }, .{ .table_id = 6, .group_id = 7 }, .{ .table_id = 2, .group_id = 4 }, .{ .table_id = 3, .group_id = 9 } };
    const Intent = struct { record: struct { local_node_id: u64, group_id: u64 } };
    const intents = [_]Intent{
        .{ .record = .{ .local_node_id = 1, .group_id = 4 } },
        .{ .record = .{ .local_node_id = 1, .group_id = 7 } },
        .{ .record = .{ .local_node_id = 1, .group_id = 7 } },
        .{ .record = .{ .local_node_id = 1, .group_id = 8 } },
        .{ .record = .{ .local_node_id = 2, .group_id = 9 } },
    };
    var index = try Index.init(std.testing.allocator, &intents, 1, true, &ranges);
    defer index.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(Index.Group, &.{ ranges[2], ranges[0] }, index.forTable(2));
    for ([_]u64{ 1, 3, 6 }) |id| try std.testing.expectEqual(@as(usize, 0), index.forTable(id).len);
    var fallback = try Index.init(std.testing.allocator, &intents, 3, true, &ranges);
    defer fallback.deinit(std.testing.allocator);
    try std.testing.expectEqualSlices(Index.Group, &.{ranges[3]}, fallback.forTable(3));
    var absent = try Index.init(std.testing.allocator, &intents, 3, false, &ranges);
    defer absent.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), absent.groups.len);
}

test "status group index limits cold observations to local replaying replacements with a barrier" {
    const Intent = struct {
        record: struct { local_node_id: u64 = 1, group_id: u64 },
        serving_state: enum { replaying, serving } = .replaying,
        relocation_source_store_id: u64 = 2,
        relocation_target_sequence: u64 = 46,
    };
    const intents = [_]Intent{
        .{ .record = .{ .group_id = 1 } },
        .{ .record = .{ .group_id = 2 }, .serving_state = .serving },
        .{ .record = .{ .group_id = 3 }, .relocation_source_store_id = 0 },
        .{ .record = .{ .group_id = 4 }, .relocation_target_sequence = 0 },
        .{ .record = .{ .group_id = 2, .local_node_id = 3 } },
    };
    var ranges: [4]Index.Group = undefined;
    for (&ranges, 1..) |*range, id| range.* = .{ .table_id = 8, .group_id = id };
    var index = try Index.init(std.testing.allocator, &intents, 1, false, &ranges);
    defer index.deinit(std.testing.allocator);
    const local = index.forTable(8);
    try std.testing.expectEqual(@as(usize, 4), local.len);
    try std.testing.expectEqual(@as(?u64, 46), local[0].replay_target);
    for (local[1..]) |group| try std.testing.expect(group.replay_target == null);
}
