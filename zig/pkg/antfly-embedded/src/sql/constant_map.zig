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

/// Instruction indices and their folded constants share the program's lifetime.
/// The map owns its slots. Only the program arena owns the pointed-to values.
pub fn ConstantMap(comptime T: type) type {
    // Keep the optimizer's typed access in performance builds. Debug otherwise
    // emits the same lookup and growth paths for each constant type.
    if (@import("builtin").mode != .debug) return std.AutoHashMapUnmanaged(u32, *const T);
    const Storage = std.AutoHashMapUnmanaged(u32, *const anyopaque);
    return struct {
        const Self = @This();
        pub const empty: Self = .{};
        storage: Storage = .empty,

        pub inline fn get(self: *const Self, index: u32) ?*const T {
            const value = self.storage.getAdapted(index, std.hash_map.AutoContext(u32){}) orelse return null;
            return @ptrCast(@alignCast(value));
        }

        pub inline fn contains(self: *const Self, index: u32) bool {
            return self.storage.contains(index);
        }

        pub inline fn put(self: *Self, alloc: std.mem.Allocator, index: u32, value: *const T) !void {
            try self.storage.putContext(alloc, index, value, .{});
        }

        pub inline fn count(self: *const Self) u32 {
            return self.storage.count();
        }

        pub inline fn deinit(self: *Self, alloc: std.mem.Allocator) void {
            self.storage.deinit(alloc);
        }

        pub inline fn keyIterator(self: *const Self) Storage.KeyIterator {
            return self.storage.keyIterator();
        }
    };
}

test "instruction constants retain aligned borrowed values through growth, replacement and moves" {
    const a = std.testing.allocator;
    const Value = struct { n: u64 align(32) };
    var entries: [100]Value = undefined;
    var map: ConstantMap(Value) = .empty;
    errdefer map.deinit(a);
    try std.testing.expect(map.get(0) == null);
    for (&entries, 0..) |*entry, i| {
        entry.n = i;
        try map.put(a, @intCast(i), entry);
    }
    try map.put(a, 0, &entries[9]);
    var moved = map;
    map = .empty;
    defer moved.deinit(a);
    try std.testing.expectEqual(entries.len, moved.count());
    try std.testing.expect(moved.contains(0));
    try std.testing.expect(moved.get(0).? == &entries[9]);
    var it = moved.keyIterator();
    while (it.next()) |index| {
        const expected = if (index.* == 0) 9 else index.*;
        try std.testing.expect(moved.get(index.*).? == &entries[expected]);
    }
}
