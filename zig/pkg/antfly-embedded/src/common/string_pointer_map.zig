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

/// Borrow both keys and values. Debug shares one map implementation across
/// pointer types. Optimized builds keep typed storage for LLVM specialization.
/// Iteration returns copies, never writable slots into the underlying map.
pub fn StringPointerMap(comptime T: type) type {
    const Pointer = if (@import("builtin").mode == .debug) *anyopaque else *T;
    const Storage = std.StringHashMapUnmanaged(Pointer);
    return struct {
        const Self = @This();
        pub const empty: Self = .{};
        storage: Storage = .empty,

        pub inline fn deinit(self: *Self, alloc: Allocator) void {
            self.storage.deinit(alloc);
        }

        pub inline fn ensureTotalCapacity(self: *Self, alloc: Allocator, count_hint: u32) !void {
            try self.storage.ensureTotalCapacity(alloc, count_hint);
        }

        pub inline fn clearRetainingCapacity(self: *Self) void {
            self.storage.clearRetainingCapacity();
        }

        pub inline fn count(self: *const Self) u32 {
            return self.storage.count();
        }

        pub inline fn contains(self: *const Self, key: []const u8) bool {
            return self.storage.contains(key);
        }

        pub inline fn get(self: *const Self, key: []const u8) ?*T {
            const value = self.storage.getAdapted(key, std.hash_map.StringContext{}) orelse return null;
            return @ptrCast(@alignCast(value));
        }

        pub inline fn put(self: *Self, alloc: Allocator, key: []const u8, value: *T) !void {
            return self.storage.putContext(alloc, key, value, .{});
        }

        pub inline fn remove(self: *Self, key: []const u8) bool {
            return self.storage.remove(key);
        }

        const Entry = struct { key: []const u8, value: *T };

        pub inline fn getEntry(self: *const Self, key: []const u8) ?Entry {
            const entry = self.storage.getEntryAdapted(key, std.hash_map.StringContext{}) orelse return null;
            return .{ .key = entry.key_ptr.*, .value = @ptrCast(@alignCast(entry.value_ptr.*)) };
        }

        // As with std.HashMap, initialize a new slot before reading it and
        // discard the slot before any operation that could invalidate it.
        const Slot = struct {
            key_ptr: *[]const u8,
            value_ptr: *Pointer,
            found_existing: bool,

            pub inline fn value(slot: *const Slot) *T {
                return @ptrCast(@alignCast(slot.value_ptr.*));
            }

            pub inline fn set(slot: *const Slot, ptr: *T) void {
                slot.value_ptr.* = ptr;
            }
        };

        pub inline fn getOrPut(self: *Self, alloc: Allocator, key: []const u8) !Slot {
            const slot = try self.storage.getOrPutContextAdapted(alloc, key, std.hash_map.StringContext{}, .{});
            if (!slot.found_existing) slot.key_ptr.* = key;
            return .{ .key_ptr = slot.key_ptr, .value_ptr = slot.value_ptr, .found_existing = slot.found_existing };
        }

        pub inline fn fetchRemove(self: *Self, key: []const u8) ?Entry {
            const old = self.storage.fetchRemoveAdapted(key, std.hash_map.StringContext{}) orelse return null;
            return .{ .key = old.key, .value = @ptrCast(@alignCast(old.value)) };
        }

        const Iterator = struct {
            inner: Storage.Iterator,

            pub inline fn next(it: *Iterator) ?Entry {
                const entry = it.inner.next() orelse return null;
                return .{ .key = entry.key_ptr.*, .value = @ptrCast(@alignCast(entry.value_ptr.*)) };
            }
        };

        pub inline fn iterator(self: *const Self) Iterator {
            return .{ .inner = self.storage.iterator() };
        }
    };
}

test "string pointer map preserves borrowed values through growth and reuse" {
    const alloc = std.testing.allocator;
    var map: StringPointerMap(u64) = .empty;
    defer map.deinit(alloc);
    try map.ensureTotalCapacity(alloc, 8);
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
    const removed = map.fetchRemove("\x00\x00").?;
    try std.testing.expect(removed.key.ptr == &keys[0]);
    try std.testing.expect(removed.value == &values[1]);
    try std.testing.expect(map.fetchRemove(&keys[0]) == null);
    try std.testing.expect(map.remove(&keys[1]));
    try std.testing.expect(!map.remove(&keys[1]));
    map.clearRetainingCapacity();
    try std.testing.expect(!map.contains(&keys[0]));
    try map.put(std.testing.failing_allocator, &keys[1], &values[1]);
    try std.testing.expectEqual(1, map.count());
}

test "string pointer map slots retain canonical keys and support replacing values" {
    const a = std.testing.allocator;
    const Item = struct { id: u64 };
    var items = [_]Item{ .{ .id = 1 }, .{ .id = 2 } };
    var map: StringPointerMap(Item) = .empty;
    defer map.deinit(a);
    var key = "key".*;
    try std.testing.expectError(error.OutOfMemory, map.getOrPut(std.testing.failing_allocator, "key"));
    try std.testing.expectEqual(0, map.count());
    const first = try map.getOrPut(a, "key");
    try std.testing.expect(!first.found_existing);
    try std.testing.expectEqualStrings("key", first.key_ptr.*);
    first.key_ptr.* = &key;
    first.set(&items[0]);
    const again = try map.getOrPut(a, "key");
    try std.testing.expect(again.found_existing);
    try std.testing.expect(again.value() == &items[0]);
    again.set(&items[1]);
    const entry = map.getEntry("key").?;
    try std.testing.expect(entry.key.ptr == key[0..].ptr);
    try std.testing.expect(entry.value == &items[1]);
    try std.testing.expect(map.remove("key"));
    try std.testing.expect(map.getEntry("key") == null);
}
