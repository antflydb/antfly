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

//! The voter keeps payload identities until a WAL rewrite. Store them in
//! insertion order and index their positions. A hash-table resize then moves
//! only offsets, without allocating room for an entire payload in empty slots.
const std = @import("std");

pub fn PayloadIndex(comptime Payload: type) type {
    return struct {
        const Self = @This();
        pub const Entry = struct { value: u256, payload: Payload };
        const page_size = 128;
        pub const Position = u32;
        const load_percent = 80;
        const Positions = std.HashMapUnmanaged(Position, void, Context, load_percent);
        // The largest power-of-two table representable by the hash map.
        const max_entries = (1 << (@bitSizeOf(Positions.Size) - 1)) * load_percent / 100;

        const Lookup = struct {
            index: *const Self,

            pub fn hash(_: Lookup, value: u256) u64 {
                return std.hash_map.AutoContext(u256).hash(.{}, value);
            }

            pub fn eql(ctx: Lookup, value: u256, position: Position) bool {
                return ctx.index.at(position).value == value;
            }
        };

        const Context = struct {
            index: *const Self,

            pub fn hash(ctx: Context, position: Position) u64 {
                const lookup: Lookup = .{ .index = ctx.index };
                return lookup.hash(ctx.index.at(position).value);
            }

            pub fn eql(_: Context, a: Position, b: Position) bool {
                return a == b;
            }
        };

        positions: Positions = .empty,
        pages: std.ArrayList([]Entry) = .empty,

        pub fn deinit(self: *Self, a: std.mem.Allocator) void {
            self.positions.deinit(a);
            for (self.pages.items) |page| a.free(page);
            self.pages.deinit(a);
            self.* = undefined;
        }

        pub fn count(self: *const Self) usize {
            return self.positions.count();
        }

        pub fn at(self: *const Self, offset: usize) *const Entry {
            return &self.pages.items[offset / page_size][offset % page_size];
        }

        /// Positions stay valid until deinit, including across page growth,
        /// hash table resizes and the rehydration of a compacted payload.
        pub fn positionOf(self: *const Self, value: u256) ?Position {
            return self.positions.getKeyAdapted(value, Lookup{ .index = self });
        }

        pub fn get(self: *const Self, value: u256) ?Payload {
            const pos = self.positionOf(value) orelse return null;
            return self.at(pos).payload;
        }

        pub fn contains(self: *const Self, value: u256) bool {
            return self.positionOf(value) != null;
        }

        // The caller reserves before appending the WAL frame. Repeating the
        // reservation after a failed append must not advance the cursor.
        pub fn reserve(self: *Self, a: std.mem.Allocator) !void {
            // Fail before appending a frame rather than overflowing the map's
            // capacity calculation during growth or subsequent cold replay.
            if (self.count() >= max_entries) return error.OutOfMemory;
            try self.positions.ensureUnusedCapacityContext(a, 1, .{ .index = self });
            const offset = self.count();
            const page = offset / page_size;
            if (page == self.pages.items.len) {
                try self.pages.ensureUnusedCapacity(a, 1);
                self.pages.appendAssumeCapacity(try a.alloc(Entry, if (page == 0) 4 else page_size));
            } else if (page == 0 and offset == self.pages.items[0].len) {
                self.pages.items[0] = try a.realloc(self.pages.items[0], offset * 2);
            }
        }

        pub fn putAssumeCapacity(self: *Self, value: u256, payload: Payload) void {
            const next = self.positions.count();
            const slot = self.positions.getOrPutAssumeCapacityAdapted(value, Lookup{ .index = self });
            if (!slot.found_existing) slot.key_ptr.* = next;
            const offset = slot.key_ptr.*;
            self.pages.items[offset / page_size][offset % page_size] = .{ .value = value, .payload = payload };
        }

        pub fn put(self: *Self, a: std.mem.Allocator, value: u256, payload: Payload) !void {
            try self.reserve(a);
            self.putAssumeCapacity(value, payload);
        }
    };
}

test "payload index preserves earlier decisions on failed growth and publishes without allocation" {
    const Index = PayloadIndex(u64);
    var fault = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const a = fault.allocator();
    var index: Index = .{};
    defer index.deinit(a);

    // Cross several page and hash table boundaries, including an abandoned
    // reservation before the first write to a new page.
    const count = Index.page_size * 3 + 1;
    for (0..count) |n| {
        const value = @as(u256, n) << 192 | 7;
        if (n == 4 or n == Index.page_size) {
            fault.fail_index = fault.alloc_index;
            fault.resize_fail_index = fault.resize_index;
            try std.testing.expectError(error.OutOfMemory, index.reserve(a));
            try std.testing.expectEqual(n, index.count());
            try std.testing.expect(!index.contains(value));
            try std.testing.expectEqual(@as(?u64, n - 1), index.get(@as(u256, n - 1) << 192 | 7));
            fault.fail_index = std.math.maxInt(usize);
            fault.resize_fail_index = std.math.maxInt(usize);
        }
        try index.reserve(a);
        // A failed WAL write can leave capacity reserved. The next attempt
        // still owns the same free position.
        const before = fault.alloc_index;
        try index.reserve(a);
        index.putAssumeCapacity(value, n);
        try std.testing.expectEqual(before, fault.alloc_index);
    }
    try std.testing.expectEqual(count, index.count());
    for (0..count) |n| {
        const value = @as(u256, n) << 192 | 7;
        try std.testing.expectEqual(@as(?u64, n), index.get(value));
        try std.testing.expectEqual(n, index.positionOf(value).?);
        try std.testing.expectEqual(value, index.at(n).value);
    }

    // Rehydrating a compacted payload replaces its locator in place.
    try index.put(a, 7, 999);
    try std.testing.expectEqual(@as(?u64, 999), index.get(7));
    try std.testing.expectEqual(0, index.positionOf(7).?);
    try std.testing.expectEqual(count, index.count());
}
