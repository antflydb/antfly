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

/// A position denotes the first token of a known continuation. Zero is
/// therefore a sentinel. Only the caller's committed history is ever read.
/// Ring links use absolute positions so stale bucket heads expire naturally.
pub const Index = struct {
    pub const capacity = 8192;
    const max_suffix = 8;
    heads: [4096]u32 = @splat(0),
    previous: [capacity]u32 = undefined,
    indexed: usize = 0,

    fn bucket(token: i64) usize {
        return @as(u64, @bitCast(token)) % 4096;
    }

    pub fn propose(self: *Index, history: []const i64, limit: usize, min_suffix: usize) []const i64 {
        if (history.len <= min_suffix or limit == 0 or history.len > std.math.maxInt(u32)) return &.{};
        const floor = @max(1, history.len -| capacity);
        var pos = @max(floor, self.indexed);
        while (pos < history.len) : (pos += 1) {
            const head = &self.heads[bucket(history[pos - 1])];
            self.previous[pos % capacity] = head.*;
            head.* = @intCast(pos);
        }
        self.indexed = history.len;
        pos = self.heads[bucket(history[history.len - 1])];
        var best: usize = 0;
        var continuation: []const i64 = &.{};
        // Newest first. Equal-length matches never displace an earlier hit.
        while (pos >= floor) : (pos = self.previous[pos % capacity]) {
            var n: usize = 0;
            while (n < @min(pos, max_suffix) and history[pos - n - 1] == history[history.len - n - 1]) n += 1;
            if (n >= min_suffix and n > best) {
                best = n;
                continuation = history[pos..][0..@min(limit, history.len - pos)];
                if (n == max_suffix) break;
            }
        }
        return continuation;
    }
};

/// Compare measured verification and lookup cost with the cost of producing
/// the same number of tokens through the ordinary decode loop.
pub const Probe = struct {
    ordinary_ns: u64 = 0,
    ordinary_steps: usize = 0,
    misses: usize = 0,

    pub fn slow(self: Probe, passes: usize, cost_ns: u64, accepted: usize) bool {
        return passes >= 4 and self.ordinary_steps != 0 and
            @as(u128, cost_ns) * self.ordinary_steps >= @as(u128, self.ordinary_ns) * accepted;
    }
};

test "prompt lookup short histories, overlap, no continuation and isolation" {
    var index: Index = .{};
    try std.testing.expectEqual(0, index.propose(&.{}, 4, 1).len);
    try std.testing.expectEqual(0, index.propose(&.{1}, 4, 1).len);
    try std.testing.expectEqual(0, index.propose(&.{ 1, 4097 }, 4, 1).len);
    try std.testing.expectEqualSlices(i64, &.{ 4097, 1 }, index.propose(&.{ 1, 4097, 1 }, 4, 1));
    var other: Index = .{};
    try std.testing.expectEqual(0, other.propose(&.{ 3, 1 }, 4, 1).len);
    var repeated: Index = .{};
    try std.testing.expectEqualSlices(i64, &.{5}, repeated.propose(&.{ 5, 5, 5, 5 }, 4, 1));
}

test "prompt lookup longest then most recent with output cap" {
    var index: Index = .{};
    try std.testing.expectEqualSlices(i64, &.{ 3, 4 }, index.propose(&.{ 1, 2, 3, 4, 2, 6, 1, 2 }, 2, 1));
    try std.testing.expectEqualSlices(i64, &.{7}, index.propose(&.{ 1, 2, 3, 4, 2, 6, 1, 2, 7, 1, 2 }, 1, 1));
}

test "prompt lookup stale links expire across ring wraps" {
    var history: [Index.capacity * 2 + 4]i64 = @splat(0);
    history[0] = 42;
    history[history.len - 1] = 42;
    var index: Index = .{};
    _ = index.propose(history[0..3], 4, 1);
    try std.testing.expectEqual(0, index.propose(&history, 4, 1).len);
    try std.testing.expect(@sizeOf(Index) <= 50 * 1024);
}

test "prompt lookup auto cost includes corrections and lookup time" {
    const probe: Probe = .{ .ordinary_steps = 2, .ordinary_ns = 200 };
    try std.testing.expect(!probe.slow(3, 1000, 3));
    try std.testing.expect(probe.slow(4, 420, 4));
    try std.testing.expect(!probe.slow(4, 420, 9));
}
