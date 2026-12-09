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
const ApplyRwLock = @import("../apply_rw_lock.zig").ApplyRwLock;

/// Writes invalidate in-flight fills. A reader can populate from a primary
/// transaction only while the cache still represents the same mutation epoch.
pub fn Cache(comptime Key: type, comptime Value: type) type {
    return struct {
        const Self = @This();
        values: std.AutoHashMapUnmanaged(Key, Value) = .empty,
        gate: ApplyRwLock = .{},
        epoch: u64 = 0,

        pub fn count(self: *Self) u32 {
            self.gate.lockShared();
            defer self.gate.unlockShared();
            return self.values.count();
        }

        pub fn revision(self: *Self) u64 {
            self.gate.lockShared();
            defer self.gate.unlockShared();
            return self.epoch;
        }

        pub fn get(self: *Self, key: Key) ?Value {
            self.gate.lockShared();
            defer self.gate.unlockShared();
            return self.values.get(key);
        }

        pub fn contains(self: *Self, key: Key) bool {
            return self.get(key) != null;
        }

        pub fn put(self: *Self, alloc: std.mem.Allocator, key: Key, value: Value) !void {
            self.gate.lockExclusive();
            defer self.gate.unlockExclusive();
            self.epoch +%= 1;
            try self.values.put(alloc, key, value);
        }

        pub fn fill(self: *Self, alloc: std.mem.Allocator, expected: u64, key: Key, value: Value) !void {
            self.gate.lockExclusive();
            defer self.gate.unlockExclusive();
            if (self.epoch == expected) try self.values.put(alloc, key, value);
        }

        pub fn remove(self: *Self, key: Key) bool {
            self.gate.lockExclusive();
            defer self.gate.unlockExclusive();
            self.epoch +%= 1;
            return self.values.remove(key);
        }

        pub fn clearRetainingCapacity(self: *Self) void {
            self.gate.lockExclusive();
            defer self.gate.unlockExclusive();
            self.epoch +%= 1;
            self.values.clearRetainingCapacity();
        }

        pub fn deinit(self: *Self, alloc: std.mem.Allocator) void {
            self.values.deinit(alloc);
        }
    };
}

test "cold dense ordinal fills survive concurrent growth and cannot resurrect an invalidated key" {
    if (@import("builtin").single_threaded or @import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const C = Cache(u32, u64);
    var cache: C = .{};
    defer cache.deinit(std.testing.allocator);
    const Worker = struct {
        fn run(c: *C, start: u32) void {
            const epoch = c.revision();
            for (0..257) |i| {
                const key = start + @as(u32, @intCast(i));
                c.fill(std.testing.allocator, epoch, key, key) catch @panic("allocation failure");
                std.debug.assert(c.get(key).? == key);
            }
        }
    };
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    defer for (threads[0..started]) |thread| thread.join();
    for (&threads, 0..) |*thread, i| {
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{ &cache, @as(u32, @intCast(i * 257)) });
        started += 1;
    }
    for (threads) |thread| thread.join();
    started = 0;
    try std.testing.expectEqual(@as(u32, 1028), cache.count());
    const old = cache.revision();
    try std.testing.expect(cache.remove(1));
    try cache.fill(std.testing.allocator, old, 1, 2000);
    try std.testing.expectEqual(null, cache.get(1));
}
