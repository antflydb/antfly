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

/// Immutable, index- and generation-local locator plane. One entry per
/// consecutive member ID. Gaps and deletions use the reserved missing row.
/// Queries borrowing this plane must already own its generation.
pub const Directory = struct {
    incarnation: u64,
    generation: u64,
    first: u64,
    entries: []const Location,
    members: ?[]const u64 = null,

    pub const Location = extern struct {
        reader: u32,
        row: u32,
        pub const missing: Location = .{ .reader = std.math.maxInt(u32), .row = 0 };
    };

    /// The publisher owns the backing storage. A rejected plane leaves
    /// authoritative generation-scoped lookup available without allocation.
    pub fn init(incarnation: u64, generation: u64, first: u64, entries: []const Location, budget: usize) ?Directory {
        if (incarnation == 0 or entries.len > budget / @sizeOf(Location)) return null;
        if (entries.len != 0 and entries.len - 1 > std.math.maxInt(u64) - first) return null;
        return .{ .incarnation = incarnation, .generation = generation, .first = first, .entries = entries };
    }

    /// Non-contiguous member IDs use parallel sorted keys. Validate once at
    /// publication, keeping cold lookup independent of the corpus size on disk.
    pub fn initSorted(incarnation: u64, generation: u64, members: []const u64, entries: []const Location, budget: usize) ?Directory {
        if (incarnation == 0 or entries.len != members.len or entries.len > budget / (@sizeOf(Location) + @sizeOf(u64))) return null;
        for (members, 0..) |id, i| if (i != 0 and members[i - 1] >= id) return null;
        return .{ .incarnation = incarnation, .generation = generation, .first = 0, .members = members, .entries = entries };
    }

    pub fn lookup(self: Directory, incarnation: u64, generation: u64, member: u64) ?Location {
        if (self.incarnation != incarnation or self.generation != generation or member < self.first) return null;
        const index = if (self.members) |keys| std.sort.binarySearch(u64, keys, member, struct {
            fn order(key: u64, item: u64) std.math.Order {
                return std.math.order(key, item);
            }
        }.order) orelse return null else member - self.first;
        if (index >= self.entries.len) return null;
        const loc = self.entries[@intCast(index)];
        return if (loc.reader == Location.missing.reader) null else loc;
    }
};

test "old readers retain their locator plane while a successor moves and deletes members" {
    const old_rows = [_]Directory.Location{ .{ .reader = 0, .row = 2 }, .{ .reader = 1, .row = 9 } };
    const new_rows = [_]Directory.Location{ .{ .reader = 3, .row = 0 }, Directory.Location.missing };
    const old = Directory.init(11, 18, 40, &old_rows, 16).?;
    const new = Directory.init(11, 19, 40, &new_rows, 16).?;
    try std.testing.expectEqual(old_rows[1], old.lookup(11, 18, 41).?);
    try std.testing.expectEqual(new_rows[0], new.lookup(11, 19, 40).?);
    try std.testing.expect(new.lookup(11, 19, 41) == null);
    try std.testing.expect(old.lookup(11, 19, 40) == null);
    try std.testing.expect(old.lookup(12, 18, 40) == null);
    try std.testing.expect(old.lookup(11, 18, 39) == null);
    try std.testing.expect(old.lookup(11, 18, 42) == null);
    try std.testing.expect(Directory.init(11, 19, 40, &new_rows, 15) == null);
    try std.testing.expect(Directory.init(11, 19, std.math.maxInt(u64), &new_rows, 16) == null);
}

test "sparse hashed members and memory budget" {
    const members = [_]u64{ 7, std.math.maxInt(u64) };
    const rows = [_]Directory.Location{ .{ .reader = 1, .row = 3 }, .{ .reader = 0, .row = 8 } };
    const plane = Directory.initSorted(1, 2, &members, &rows, 32).?;
    try std.testing.expectEqual(rows[1], plane.lookup(1, 2, members[1]).?);
    try std.testing.expect(plane.lookup(1, 2, 8) == null);
    try std.testing.expect(Directory.initSorted(1, 2, &members, &rows, 31) == null);
    try std.testing.expect(Directory.initSorted(1, 2, &.{ 9, 9 }, &rows, 32) == null);
}
