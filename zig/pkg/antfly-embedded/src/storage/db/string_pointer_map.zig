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
const Allocator = std.mem.Allocator;
const Storage = std.StringHashMapUnmanaged(*anyopaque);

/// Borrow both keys and values. Only the typed boundary converts pointers,
/// so all caches share one implementation of probing, growth and allocation.
/// Iteration returns copies, never writable slots into the erased storage.
pub fn StringPointerMap(comptime T: type) type {
    return struct {
        const Self = @This();
        pub const empty: Self = .{};
        storage: Storage = .empty,

        pub fn deinit(self: *Self, alloc: Allocator) void {
            self.storage.deinit(alloc);
        }

        pub fn clearRetainingCapacity(self: *Self) void {
            self.storage.clearRetainingCapacity();
        }

        pub fn count(self: *const Self) u32 {
            return self.storage.count();
        }

        pub fn contains(self: *const Self, key: []const u8) bool {
            return self.storage.contains(key);
        }

        pub fn get(self: *const Self, key: []const u8) ?*T {
            const value = self.storage.get(key) orelse return null;
            return @ptrCast(@alignCast(value));
        }

        pub fn put(self: *Self, alloc: Allocator, key: []const u8, value: *T) !void {
            try self.storage.put(alloc, key, value);
        }

        const Iterator = struct {
            inner: Storage.Iterator,

            pub fn next(it: *Iterator) ?struct { key: []const u8, value: *T } {
                const entry = it.inner.next() orelse return null;
                return .{ .key = entry.key_ptr.*, .value = @ptrCast(@alignCast(entry.value_ptr.*)) };
            }
        };

        pub fn iterator(self: *const Self) Iterator {
            return .{ .inner = self.storage.iterator() };
        }
    };
}

test "string pointer map preserves borrowed values through growth and reuse" {
    const alloc = std.testing.allocator;
    var map: StringPointerMap(u64) = .empty;
    defer map.deinit(alloc);
    var values: [100]u64 = undefined;
    var keys: [100][2]u8 = undefined;
    for (&values, &keys, 0..) |*value, *key, i| {
        value.* = i;
        key.* = .{ 0, @intCast(i) };
        try map.put(alloc, key, value);
    }
    var it = map.iterator();
    var seen: usize = 0;
    while (it.next()) |entry| {
        try std.testing.expect(entry.value == &values[entry.key[1]]);
        seen += 1;
    }
    try std.testing.expectEqual(values.len, seen);
    try map.put(alloc, &keys[0], &values[1]);
    try std.testing.expect(map.get("\x00\x00").? == &values[1]);
    map.clearRetainingCapacity();
    try std.testing.expect(!map.contains(&keys[0]));
    try map.put(std.testing.failing_allocator, &keys[1], &values[1]);
    try std.testing.expectEqual(1, map.count());
}
