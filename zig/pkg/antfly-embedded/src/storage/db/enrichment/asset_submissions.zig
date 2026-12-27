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
const resources = @import("../../resource_manager.zig");

/// A single live producer per rendered input. Once the publication queue
/// takes ownership, a tracked attempt needs only its receipt. Retain bytes
/// here when admission was refused or a legacy sink cannot track attempts.
pub const SubmittedOutputs = struct {
    const Key = [32]u8;
    const max_entries = 256;
    const max_bytes = 16 * 1024 * 1024;
    const max_resubmits = 3;

    /// The claim owns a refused result until it is either dispatched or
    /// returned to the cache. Its budget credit travels with the bytes.
    pub const Entry = struct {
        output: []u8,
        // Unsent work has no rejection budget to spend.
        resubmits: ?u8,
        reservation: ?resources.Reservation = null,

        pub fn deinit(self: *Entry, alloc: Allocator) void {
            alloc.free(self.output);
            if (self.reservation) |*reservation| reservation.release();
        }
    };

    mutex: std.atomic.Mutex = .unlocked,
    entries: std.AutoArrayHashMapUnmanaged(Key, Entry) = .empty,
    in_flight: std.AutoHashMapUnmanaged(Key, void) = .empty,
    bytes: usize = 0,
    evict: usize = 0,
    reclaimer: ?struct {
        manager: *resources.ResourceManager,
        id: u64,
        alloc: Allocator,
    } = null,

    pub const Acquired = union(enum) {
        output: []u8,
        busy,
        // The caller owns the claim and any deferred bytes until release.
        claimed,
        deferred: Entry,
    };

    pub fn acquire(self: *SubmittedOutputs, alloc: Allocator, key: Key) !Acquired {
        self.lock();
        defer self.mutex.unlock();
        if (self.in_flight.contains(key)) return .busy;
        if (try self.reuseLocked(alloc, key)) |output| return .{ .output = output };
        // A missing claim is never permission to call the provider. Leave
        // the deferred entry and its reservation intact on allocation failure.
        try self.in_flight.put(alloc, key, {});
        if (self.takeLocked(key)) |output| return .{ .deferred = output };
        return .claimed;
    }

    /// Durable spools supply their own storage. Serialize attempts on
    /// their shared artifact prefix, without an in-memory payload entry.
    pub fn claimSpool(self: *SubmittedOutputs, alloc: Allocator, root: []const u8) !Key {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("ordered-extraction:active");
        hash.update(root);
        var key: Key = undefined;
        hash.final(&key);
        self.lock();
        defer self.mutex.unlock();
        if ((try self.in_flight.getOrPut(alloc, key)).found_existing) return error.ArtifactPublicationPending;
        return key;
    }

    pub fn release(self: *SubmittedOutputs, key: Key) void {
        self.lock();
        defer self.mutex.unlock();
        _ = self.in_flight.remove(key);
    }

    fn lock(self: *SubmittedOutputs) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }

    pub fn deinit(self: *SubmittedOutputs, alloc: Allocator) void {
        // The runtime drains producers first. Retire the borrow before
        // tearing down the cache, without holding the callback's lock.
        if (self.reclaimer) |hook| hook.manager.unregisterReclaimer(hook.id);
        for (self.entries.values()) |*entry| entry.deinit(alloc);
        self.entries.deinit(alloc);
        self.in_flight.deinit(alloc);
    }

    fn takeLocked(self: *SubmittedOutputs, key: Key) ?Entry {
        const entry = (self.entries.fetchSwapRemove(key) orelse return null).value;
        self.bytes -= entry.output.len;
        return entry;
    }

    fn evictLocked(self: *SubmittedOutputs, alloc: Allocator) u64 {
        const victim = self.entries.keys()[self.evict % self.entries.count()];
        self.evict +%= 1;
        var entry = self.takeLocked(victim).?;
        const credit = if (entry.reservation) |r| r.bytes else 0;
        entry.deinit(alloc);
        return credit;
    }

    // A cancelled replay or a replaced source might never claim its
    // result again. Yield these optional copies before denying new work.
    fn reclaim(raw: *anyopaque, target: u64) u64 {
        const self: *SubmittedOutputs = @ptrCast(@alignCast(raw));
        if (!self.mutex.tryLock()) return 0;
        defer self.mutex.unlock();
        var released: u64 = 0;
        while (released < target and self.entries.count() > 0)
            released += self.evictLocked(self.reclaimer.?.alloc);
        return released;
    }

    fn reuseLocked(self: *SubmittedOutputs, alloc: Allocator, key: Key) !?[]u8 {
        const entry = self.entries.getPtr(key) orelse return null;
        const attempts = entry.resubmits orelse return null;
        if (attempts >= max_resubmits) {
            var retired = self.takeLocked(key).?;
            retired.deinit(alloc);
            return null;
        }
        const copy = try alloc.dupe(u8, entry.output);
        entry.resubmits = attempts + 1;
        return copy;
    }

    fn getAlloc(self: *SubmittedOutputs, alloc: Allocator, key: Key) !?[]u8 {
        self.lock();
        defer self.mutex.unlock();
        return self.reuseLocked(alloc, key);
    }

    pub fn put(self: *SubmittedOutputs, alloc: Allocator, key: Key, output: []const u8, manager: ?*resources.ResourceManager) !void {
        try self.record(alloc, key, output, 0, manager, max_bytes);
    }

    pub fn deferAdmission(self: *SubmittedOutputs, alloc: Allocator, key: Key, output: []const u8, manager: ?*resources.ResourceManager) !void {
        try self.record(alloc, key, output, null, manager, max_bytes);
    }

    fn record(self: *SubmittedOutputs, alloc: Allocator, key: Key, output: []const u8, resubmits: ?u8, manager: ?*resources.ResourceManager, limit: usize) !void {
        if (output.len > limit) return;
        var reservation = if (manager) |m| m.reserveWithoutReclaim(.relational_preparation_working_set, output.len) catch |err| switch (err) {
            error.ResourceBudgetExceeded => return,
            else => return err,
        } else null;
        const owned = alloc.dupe(u8, output) catch |err| {
            if (reservation) |*held| held.release();
            return err;
        };
        var entry = Entry{ .output = owned, .resubmits = resubmits, .reservation = reservation };
        defer entry.deinit(alloc);
        try self.install(alloc, key, &entry, limit);
    }

    pub fn requeue(self: *SubmittedOutputs, alloc: Allocator, key: Key, entry: *Entry) !void {
        std.debug.assert(entry.resubmits == null);
        try self.install(alloc, key, entry, max_bytes);
    }

    fn install(self: *SubmittedOutputs, alloc: Allocator, key: Key, entry: *Entry, limit: usize) !void {
        self.lock();
        defer self.mutex.unlock();
        if (entry.reservation) |r| {
            if (self.reclaimer == null) self.reclaimer = .{
                .manager = r.manager,
                .id = try r.manager.registerReclaimer(.relational_preparation_working_set, self, reclaim),
                .alloc = alloc,
            };
        }
        if (self.entries.getPtr(key)) |old| {
            if (old.resubmits != null and entry.resubmits != null and std.mem.eql(u8, old.output, entry.output)) return;
            var replaced = self.takeLocked(key).?;
            replaced.deinit(alloc);
        }
        while (self.entries.count() >= max_entries or entry.output.len > limit - self.bytes)
            _ = self.evictLocked(alloc);
        try self.entries.put(alloc, key, entry.*);
        self.bytes += entry.output.len;
        entry.* = .{ .output = &.{}, .resubmits = null };
    }

    pub fn remove(self: *SubmittedOutputs, alloc: Allocator, key: Key) void {
        self.lock();
        defer self.mutex.unlock();
        var removed = self.takeLocked(key) orelse return;
        removed.deinit(alloc);
    }
};

test "content aware OCR direct asset claim failure leaves the deferred output for its owner" {
    const a = std.testing.allocator;
    var outputs = SubmittedOutputs{};
    defer outputs.deinit(a);
    const key: [32]u8 = @splat(1);
    try outputs.deferAdmission(a, key, "result", null);
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, outputs.acquire(failing.allocator(), key));
    try std.testing.expectEqual(0, outputs.in_flight.count());
    try std.testing.expectEqual(6, outputs.bytes);
    var entry = (try outputs.acquire(a, key)).deferred;
    defer outputs.release(key);
    defer entry.deinit(a);
    try std.testing.expectEqualStrings("result", entry.output);
    try std.testing.expect((try outputs.acquire(a, key)) == .busy);
}

test "content aware OCR direct asset queue refusal keeps the exact output past the rejection budget" {
    const a = std.testing.allocator;
    var outputs = SubmittedOutputs{};
    defer outputs.deinit(a);
    const key: [32]u8 = @splat(1);
    try std.testing.expect((try outputs.acquire(a, key)) == .claimed);
    try outputs.deferAdmission(a, key, "result", null);
    for (0..SubmittedOutputs.max_resubmits + 2) |_| {
        try std.testing.expect((try outputs.acquire(a, key)) == .busy);
        outputs.release(key);
        var cached = (try outputs.acquire(a, key)).deferred;
        defer cached.deinit(a);
        try std.testing.expectEqualStrings("result", cached.output);
        try std.testing.expectEqual(0, outputs.bytes);
        const address = cached.output.ptr;
        try outputs.requeue(a, key, &cached);
        try std.testing.expectEqual(address, outputs.entries.get(key).?.output.ptr);
        try std.testing.expectEqual(0, cached.output.len);
    }
    outputs.release(key);
    outputs.remove(a, key);
    try std.testing.expectEqual(0, outputs.bytes);
    try outputs.record(a, key, "first", null, null, 8);
    try outputs.record(a, @splat(2), "second", null, null, 8);
    try outputs.record(a, @splat(3), "oversized", null, null, 8);
    try std.testing.expectEqual(6, outputs.bytes);
    try std.testing.expectEqual(1, outputs.entries.count());
    try std.testing.expect(outputs.entries.contains(@splat(2)));
}

test "submitted ordered outputs are reused a bounded number of times until retired" {
    const alloc = std.testing.allocator;
    var outputs: SubmittedOutputs = .{};
    defer outputs.deinit(alloc);
    const key: [32]u8 = @splat(1);
    try std.testing.expect((try outputs.getAlloc(alloc, key)) == null);
    try outputs.put(alloc, key, "output", null);
    for (0..SubmittedOutputs.max_resubmits) |_| {
        const reused = (try outputs.getAlloc(alloc, key)).?;
        defer alloc.free(reused);
        try std.testing.expectEqualStrings("output", reused);
        // Resubmitting the same bytes does not reset the count.
        try outputs.put(alloc, key, reused, null);
    }
    // An output the owner kept rejecting is regenerated.
    try std.testing.expect((try outputs.getAlloc(alloc, key)) == null);
    try outputs.put(alloc, key, "fresh", null);
    outputs.remove(alloc, key);
    try std.testing.expect((try outputs.getAlloc(alloc, key)) == null);
}

test "concurrent attempts at one producer input wait for the claiming attempt's output" {
    const alloc = std.testing.allocator;
    var outputs: SubmittedOutputs = .{};
    defer outputs.deinit(alloc);
    const key: [32]u8 = @splat(2);
    try std.testing.expect((try outputs.acquire(alloc, key)) == .claimed);
    // A second attempt while the first is producing does not produce.
    try std.testing.expect((try outputs.acquire(alloc, key)) == .busy);
    try outputs.put(alloc, key, "made once", null);
    outputs.release(key);
    const reused = try outputs.acquire(alloc, key);
    try std.testing.expectEqualStrings("made once", reused.output);
    alloc.free(reused.output);
    outputs.remove(alloc, key);
    try std.testing.expect((try outputs.acquire(alloc, key)) == .claimed);
    outputs.release(key);
}

test "content aware OCR refused publication bytes yield to active work after cancellation" {
    const a = std.testing.allocator;
    const slice: resources.Slice = .relational_preparation_working_set;
    var options = resources.Options{ .identity_allocator = a };
    options.budgets[@backingInt(slice)] = .{ .hard_limit_bytes = 8 };
    var manager = resources.ResourceManager.init(options);
    defer manager.deinit(a);
    {
        var outputs = SubmittedOutputs{};
        defer outputs.deinit(a);
        const key: [32]u8 = @splat(1);
        try outputs.deferAdmission(a, key, "result", &manager);
        try std.testing.expectEqual(6, manager.sliceStats(slice).used_bytes);
        var owned = (try outputs.acquire(a, key)).deferred;
        defer owned.deinit(a);
        try std.testing.expectError(error.ResourceBudgetExceeded, manager.reserve(slice, 8));
        try std.testing.expectEqualStrings("result", owned.output);
        try outputs.requeue(a, key, &owned);
        outputs.release(key);
        // The source went away. With no matching retry, a subsequent
        // publication must be able to reclaim this optional copy.
        var active = try manager.reserve(slice, 8);
        try std.testing.expectEqual(0, outputs.bytes);
        try std.testing.expectEqual(0, outputs.entries.count());
        try outputs.deferAdmission(a, @splat(2), "declined", &manager);
        try std.testing.expectEqual(0, outputs.bytes);
        active.release();
        try outputs.deferAdmission(a, key, "result", &manager);
        try std.testing.expectEqual(6, manager.sliceStats(slice).used_bytes);
    }
    try std.testing.expectEqual(0, manager.sliceStats(slice).used_bytes);
}
