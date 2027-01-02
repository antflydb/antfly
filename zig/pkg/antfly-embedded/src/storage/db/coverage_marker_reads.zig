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

//! A bounded permutation for coverage probes. Only the storage lookup
//! order changes. Callers still apply transitions in first-seen order.
const std = @import("std");

pub const capacity = 512;

pub const Page = struct {
    keys: [capacity][]const u8,
    values: [capacity]?[]const u8,
    position: [capacity]u16,

    fn less(keys: []const []u8, left: u16, right: u16) bool {
        return std.mem.lessThan(u8, keys[left], keys[right]);
    }

    /// Keys are distinct and owned by the caller through its final write.
    /// Values borrow the probe and must be consumed before releaseResults.
    pub fn load(self: *Page, probe: anytype, keys: []const []u8) !void {
        std.debug.assert(keys.len > 0 and keys.len <= capacity);
        var permutation: [capacity]u16 = undefined;
        const order = permutation[0..keys.len];
        for (order, 0..) |*slot, i| slot.* = @intCast(i);
        std.mem.sort(u16, order, keys, less);
        for (order, 0..) |original, i| {
            self.keys[i] = keys[original];
            self.position[original] = @intCast(i);
        }
        try probe.getManySorted(self.keys[0..keys.len], self.values[0..keys.len]);
    }

    pub fn value(self: *const Page, index: usize) ?[]const u8 {
        return self.values[self.position[index]];
    }
};

test "coverage marker pages probe sorted keys and restore input order across reuse" {
    const Probe = struct {
        calls: usize = 0,

        fn getManySorted(self: *@This(), keys: []const []const u8, values: []?[]const u8) !void {
            self.calls += 1;
            for (keys, values, 0..) |key, *v, i| {
                if (i != 0) try std.testing.expect(std.mem.lessThan(u8, keys[i - 1], key));
                v.* = if (key[0] == 0) null else key;
            }
        }
    };
    var probe: Probe = .{};
    var page: Page = undefined;
    var raw: [capacity][2]u8 = undefined;
    var keys: [capacity][]u8 = undefined;
    for (&raw, &keys, 0..) |*key, *slot, i| {
        std.mem.writeInt(u16, key, @intCast((i * 37) % capacity), .big);
        slot.* = key;
    }
    for ([_]usize{ capacity, 3, 1, capacity - 1 }) |n| {
        try page.load(&probe, keys[0..n]);
        for (keys[0..n], 0..) |key, i| {
            if (key[0] == 0) {
                try std.testing.expect(page.value(i) == null);
            } else {
                try std.testing.expectEqualSlices(u8, key, page.value(i).?);
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 4), probe.calls);
}

test "coverage marker page propagates a failed lookup" {
    const Probe = struct {
        fn getManySorted(_: *@This(), _: []const []const u8, _: []?[]const u8) !void {
            return error.LookupFailed;
        }
    };
    var page: Page = undefined;
    var probe: Probe = .{};
    var key = [_]u8{1};
    try std.testing.expectError(error.LookupFailed, page.load(&probe, &.{&key}));
}
