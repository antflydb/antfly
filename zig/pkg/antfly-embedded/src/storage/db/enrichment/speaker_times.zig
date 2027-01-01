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

//! Rank the speakers of overlapping transcript phrases by total duration.
//! Durations use the caller's clock. A zero-length phrase still names its speakers.
const std = @import("std");
const stable_sort = @import("../../../common/stable_sort.zig");

pub const Times = struct {
    bits: u256 = 0,
    totals: [256]u64 = undefined,

    pub fn add(self: *Times, mask: u256, duration: u64) void {
        var remaining = mask;
        while (remaining != 0) : (remaining &= remaining - 1) {
            const id: u8 = @intCast(@ctz(remaining));
            if (self.bits & (@as(u256, 1) << id) == 0) self.totals[id] = 0;
            self.totals[id] +|= duration;
        }
        self.bits |= mask;
    }

    fn longer(self: *const Times, left: u8, right: u8) bool {
        if (self.totals[left] == self.totals[right]) return left < right;
        return self.totals[left] > self.totals[right];
    }

    pub fn stamp(self: *const Times, a: std.mem.Allocator, chunk: anytype, complete: bool) !void {
        const count = @popCount(self.bits);
        if (comptime @hasField(@TypeOf(chunk.*), "speaker_order")) {
            if (count > 1 or self.bits > 255) {
                const ids = try a.alloc(u8, count);
                var mask = self.bits;
                for (ids) |*id| {
                    id.* = @intCast(@ctz(mask));
                    mask &= mask - 1;
                }
                stable_sort.sort(u8, ids, self, longer);
                a.free(chunk.speaker_order);
                chunk.speaker_order = ids;
            } else {
                a.free(chunk.speaker_order);
                chunk.speaker_order = &.{};
            }
        }
        chunk.speakers = @truncate(self.bits);
        chunk.speaker_index = if (complete and count == 1) @intCast(@ctz(self.bits)) else null;
    }
};

test "speaker times retain high IDs, overlap, ties and incomplete coverage" {
    const a = std.testing.allocator;
    var chunk: struct { speakers: u8 = 0, speaker_index: ?u8 = null, speaker_order: []const u8 = &.{} } = .{};
    defer a.free(chunk.speaker_order);
    var times: Times = .{};
    times.add(@as(u256, 1) << 254, 700);
    try times.stamp(a, &chunk, false);
    try std.testing.expect(chunk.speaker_index == null);
    try times.stamp(a, &chunk, true);
    try std.testing.expectEqual(@as(?u8, 254), chunk.speaker_index);
    times.add(5, 100);
    try times.stamp(a, &chunk, true);
    try std.testing.expect(chunk.speaker_index == null);
    try std.testing.expectEqualSlices(u8, &.{ 254, 0, 2 }, chunk.speaker_order);
}
