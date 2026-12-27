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
const budget = @import("../../ordinal_map_budget.zig");
const ApplyRwLock = @import("../apply_rw_lock.zig").ApplyRwLock;

// The catalog service fence records queue timing and admission statistics.
// These short map sections only need shared/exclusive synchronization.
const builtin = @import("builtin");
const Gate = if (builtin.single_threaded or builtin.os.tag == .freestanding or builtin.os.tag == .wasi) ApplyRwLock else struct {
    lock: std.Io.RwLock = .init,

    fn io() std.Io {
        return std.Io.Threaded.global_single_threaded.io();
    }

    pub fn lockShared(self: *@This()) void {
        self.lock.lockSharedUncancelable(io());
    }

    pub fn unlockShared(self: *@This()) void {
        self.lock.unlockShared(io());
    }

    pub fn lockExclusive(self: *@This()) void {
        self.lock.lockUncancelable(io());
    }

    pub fn unlockExclusive(self: *@This()) void {
        self.lock.unlock(io());
    }
};

/// Writes invalidate in-flight fills. A reader can populate from a primary
/// transaction only while the cache still represents the same mutation epoch.
pub fn Cache(comptime Key: type, comptime Value: type) type {
    return MappingCache(Key, Value, true);
}

// Reverse lookups visit scattered vector IDs. One lightweight shared lock
// amortizes admission over the batch without taking most stripes per query.
pub fn ReverseCache(comptime Key: type, comptime Value: type) type {
    return MappingCache(Key, Value, false);
}

fn MappingCache(comptime Key: type, comptime Value: type, comptime striped: bool) type {
    return struct {
        const Self = @This();
        // Adjacent ordinals are commonly queried together. Mix page numbers so
        // regular strides also spread over the stripes, without a hash per row.
        const Stripe = struct {
            values: std.AutoHashMapUnmanaged(Key, Value) = .empty,
            gate: Gate = .{},
        };
        pub const all_stripes: u16 = if (striped) 0xffff else 1;
        shared: ?*budget.Budget = null,
        local: budget.Budget = .{},

        stripes: [if (striped) 16 else 1]Stripe = @splat(.{}),
        epoch: @import("antfly_platform").atomic.Value(u64) = .init(0),

        fn tableAllocator(self: *Self, alloc: std.mem.Allocator) budget.TableAllocator {
            return .{ .backing = alloc, .budget = self.shared orelse &self.local, .forward = striped };
        }

        pub fn enabled(self: *Self) bool {
            return (self.shared orelse &self.local).limit != 0;
        }

        // Caller owns this stripe. Always overwrite an existing mapping,
        // even when there is no room for a new key. Uncached keys are
        // resolved from the same primary snapshot as other cold misses.
        pub fn putLocked(self: *Self, alloc: std.mem.Allocator, key: Key, value: Value) !void {
            _ = try self.tryPutLocked(alloc, key, value);
        }

        // A batch holds its stripes throughout publication. After a failed
        // rehash there, only replacements can affect the existing table.
        pub fn putBatchLocked(self: *Self, alloc: std.mem.Allocator, key: Key, value: Value, refused: *u16) !void {
            if (refused.* != 0 and refused.* & stripeBit(key) != 0) {
                if (self.stripe(key).values.getPtr(key)) |ptr| ptr.* = value;
                return;
            }
            if (!try self.tryPutLocked(alloc, key, value)) refused.* |= stripeBit(key);
        }

        // Return false only for a budget refusal. Cold readers can then
        // bypass the rest of this stripe for the current request. Writers
        // still visit every key to replace already-cached values.
        pub fn tryPutLocked(self: *Self, alloc: std.mem.Allocator, key: Key, value: Value) !bool {
            const map = &self.stripe(key).values;
            if (map.available != 0) {
                map.putAssumeCapacity(key, value);
                return true;
            }
            if (map.getPtr(key)) |ptr| {
                ptr.* = value;
                return true;
            }
            var table = self.tableAllocator(alloc);
            if (table.budget.limit == 0) {
                _ = table.budget.bypasses.fetchAdd(1, .monotonic);
                return false;
            }
            map.put(table.allocator(), key, value) catch |err| {
                if (!table.refused) return err;
                return false;
            };
            return true;
        }

        pub fn page(key: Key) Key {
            return key >> 8;
        }

        fn stripeIndex(key: Key) u4 {
            if (!striped) return 0;
            return @intCast((@as(u64, page(key)) *% 0x9e3779b97f4a7c15) >> 60);
        }

        pub fn stripe(self: *Self, key: Key) *Stripe {
            return &self.stripes[stripeIndex(key)];
        }

        pub fn stripeBit(key: Key) u16 {
            return @as(u16, 1) << stripeIndex(key);
        }

        pub fn lockMask(self: *Self, mask: u16, comptime exclusive: bool) void {
            var remaining = mask;
            while (remaining != 0) : (remaining &= remaining - 1) {
                const gate = &self.stripes[@ctz(remaining)].gate;
                if (exclusive) gate.lockExclusive() else gate.lockShared();
            }
        }

        pub fn unlockMask(self: *Self, mask: u16, comptime exclusive: bool) void {
            var remaining = mask;
            while (remaining != 0) : (remaining &= remaining - 1) {
                const gate = &self.stripes[@ctz(remaining)].gate;
                if (exclusive) gate.unlockExclusive() else gate.unlockShared();
            }
        }

        // Called under the affected stripe locks before publishing a write.
        pub fn invalidate(self: *Self) void {
            _ = self.epoch.fetchAdd(1, .acq_rel);
        }

        pub fn revision(self: *Self) u64 {
            return self.epoch.load(.acquire);
        }

        pub fn count(self: *Self) u32 {
            self.lockMask(all_stripes, false);
            defer self.unlockMask(all_stripes, false);
            var total: u32 = 0;
            for (&self.stripes) |*part| total += part.values.count();
            return total;
        }

        pub fn get(self: *Self, key: Key) ?Value {
            const part = self.stripe(key);
            part.gate.lockShared();
            defer part.gate.unlockShared();
            return part.values.get(key);
        }

        pub fn contains(self: *Self, key: Key) bool {
            return self.get(key) != null;
        }

        pub fn put(self: *Self, alloc: std.mem.Allocator, key: Key, value: Value) !void {
            const part = self.stripe(key);
            part.gate.lockExclusive();
            defer part.gate.unlockExclusive();
            self.invalidate();
            try self.putLocked(alloc, key, value);
        }

        pub fn fill(self: *Self, alloc: std.mem.Allocator, expected: u64, key: Key, value: Value) !void {
            const part = self.stripe(key);
            part.gate.lockExclusive();
            defer part.gate.unlockExclusive();
            if (self.revision() == expected) try self.putLocked(alloc, key, value);
        }

        pub fn remove(self: *Self, key: Key) bool {
            const part = self.stripe(key);
            part.gate.lockExclusive();
            defer part.gate.unlockExclusive();
            self.invalidate();
            return part.values.remove(key);
        }

        pub fn clearRetainingCapacity(self: *Self) void {
            self.lockMask(all_stripes, true);
            defer self.unlockMask(all_stripes, true);
            self.invalidate();
            for (&self.stripes) |*part| part.values.clearRetainingCapacity();
        }

        pub fn deinit(self: *Self, alloc: std.mem.Allocator) void {
            var table = self.tableAllocator(alloc);
            for (&self.stripes) |*part| part.values.deinit(table.allocator());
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

test "ordinal map budget includes both directions and failed growth preserves existing entries" {
    const a = std.testing.allocator;
    var shared: budget.Budget = .{ .limit = 4096 };
    var forward: Cache(u32, u64) = .{ .shared = &shared };
    var reverse: ReverseCache(u64, u32) = .{ .shared = &shared };
    {
        defer forward.deinit(a);
        defer reverse.deinit(a);
        for (0..4096) |k| {
            try forward.put(a, @intCast(k), k);
            try reverse.put(a, k, @intCast(k));
        }
        const bytes = shared.total.load(.monotonic);
        try std.testing.expect(bytes <= shared.limit and shared.bypasses.load(.monotonic) > 0);
        try std.testing.expectEqual(bytes, shared.forward.load(.monotonic) + shared.reverse.load(.monotonic));
        try forward.put(a, 0, 555);
        try reverse.put(a, 0, 777);
        try std.testing.expectEqual(@as(?u64, 555), forward.get(0));
        try std.testing.expectEqual(@as(?u32, 777), reverse.get(0));
        try std.testing.expect(reverse.get(4095) == null);
    }
    try std.testing.expectEqual(0, shared.total.load(.monotonic));
}
