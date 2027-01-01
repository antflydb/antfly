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

//! Public integer and boolean ordering for late managed column projection.
//! Each shard retains at most K identities, versions and public scores.
//! Hydration borrows the very same primary read transaction.
const std = @import("std");
const A = std.mem.Allocator;
const Order = @import("../../sql/catalog.zig").Scan.ManagedCandidates;
const max_key_bytes = 1024;

pub const Selection = struct {
    const Winner = struct {
        key: []const u8,
        score: i64,
        version: u64,
        slot: usize = 0,
    };

    column: []const u8,
    descending: bool,
    winners: []Winner,
    key_storage: []u8,
    count: usize = 0,
    sealed: bool = false,

    /// The owner reserves these buffers before capturing its read handle.
    /// Keep the charge next to the allocations so changes to the winner
    /// layout or maximum key size are reflected automatically.
    pub fn retainedBytes(order: Order) usize {
        return order.column.len +| @as(usize, order.count) *| (@sizeOf(Winner) + max_key_bytes);
    }

    pub fn init(a: A, order: Order) !Selection {
        if (!order.valid()) return error.InvalidArgument;
        const column = try a.dupe(u8, order.column);
        errdefer a.free(column);
        const winners = try a.alloc(Winner, order.count);
        errdefer a.free(winners);
        return .{
            .column = column,
            .descending = order.descending,
            .winners = winners,
            .key_storage = try a.alloc(u8, @as(usize, order.count) * max_key_bytes),
        };
    }

    pub fn deinit(self: *Selection, a: A) void {
        a.free(self.key_storage);
        a.free(self.winners);
        a.free(self.column);
        self.* = undefined;
    }

    pub fn keyAt(self: Selection, index: usize) []const u8 {
        std.debug.assert(self.sealed and index < self.count);
        return self.winners[index].key;
    }

    pub fn requireVersion(self: Selection, index: usize, version: u64) !void {
        if (!self.sealed or index >= self.count or self.winners[index].version != version)
            return error.InvalidProtectedRangeCursor;
    }

    fn better(self: Selection, left: Winner, right: Winner) bool {
        // Input ordinal is ascending primary key, including ties when SQL
        // omits an explicit secondary order.
        if (left.score == right.score) return std.mem.order(u8, left.key, right.key) == .lt;
        return if (self.descending) left.score > right.score else left.score < right.score;
    }

    /// Both embedded and replicated readers submit only the certified public
    /// score from their pinned row. The SQL owner applies final ORDER/OFFSET.
    pub fn observeRow(self: *Selection, schema: anytype, row: anytype) !void {
        const typed = row.typed orelse return error.CorruptInput;
        if (typed != .object) return error.CorruptInput;
        const value = typed.object.get(self.column) orelse return error.CorruptInput;
        const score: i64 = switch (schema.columns.get(self.column) orelse return error.CorruptInput) {
            .integer => if (value == .integer) value.integer else return error.CorruptInput,
            .boolean => if (value == .bool) @intFromBool(value.bool) else return error.CorruptInput,
            else => return error.CorruptInput,
        };
        try self.observe(row.key, row.version, score);
    }

    pub fn observe(self: *Selection, key: []const u8, version: u64, score: i64) !void {
        if (self.sealed or key.len == 0 or key.len > max_key_bytes) return error.InvalidProtectedRangeCursor;
        var item: Winner = .{ .key = key, .version = version, .score = score };
        const full = self.count == self.winners.len;
        if (full and !self.better(item, self.winners[self.count - 1])) return;
        // Fixed key slots avoid allocating for every change of winner. The
        // sorted list moves only references. A losing row takes one comparison.
        const last = if (full) self.count - 1 else self.count;
        item.slot = if (full) self.winners[last].slot else last;
        const owned = self.key_storage[item.slot * max_key_bytes ..][0..key.len];
        @memcpy(owned, key);
        item.key = owned;
        var i = last;
        while (i > 0 and self.better(item, self.winners[i - 1])) : (i -= 1) {
            self.winners[i] = self.winners[i - 1];
        }
        self.winners[i] = item;
        if (!full) self.count += 1;
    }

    pub fn seal(self: *Selection) void {
        // Keep the ordinary range protocol strictly ordered by primary key.
        std.mem.sortUnstable(Winner, self.winners[0..self.count], {}, struct {
            fn less(_: void, lhs: Winner, rhs: Winner) bool {
                return std.mem.order(u8, lhs.key, rhs.key) == .lt;
            }
        }.less);
        self.sealed = true;
    }
};

test "managed public candidate selection bounds identities and preserves ties and versions" {
    const t = std.testing;
    inline for (.{ false, true }) |descending| {
        var selected = try Selection.init(t.allocator, .{ .column = "visits", .descending = descending, .count = 2 });
        defer selected.deinit(t.allocator);
        const sign: i64 = if (descending) -1 else 1;
        try selected.observe("a", 16, 4 * sign);
        try selected.observe("b", 7, 1 * sign);
        try selected.observe("c", 33, 1 * sign);
        try selected.observe("d", 42, 1 * sign);
        try selected.observe("longer", 23, 0);
        selected.seal();
        try t.expectEqualStrings("b", selected.keyAt(0));
        try t.expectEqualStrings("longer", selected.keyAt(1));
        try selected.requireVersion(1, 23);
        try t.expectError(error.InvalidProtectedRangeCursor, selected.requireVersion(1, 42));
        try t.expectError(error.InvalidProtectedRangeCursor, selected.observe("e", 14, 11));
    }
    try t.expectError(error.InvalidArgument, Selection.init(t.allocator, .{ .column = "rank", .descending = true, .count = Order.max_rows + 1 }));
}
