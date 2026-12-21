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
pub const flush_interval_ns: u64 = 100 * std.time.ns_per_ms;
const applied_sequence_flush_interval_ns = flush_interval_ns;

/// Volatile watermark batching; durable checkpoints and serialization stay with DB.
pub const Coalescer = struct {
    // At most one flush can be in flight. An intervening note, including
    // a same-sequence lifecycle handoff, must survive its acknowledgement.
    const Pending = struct { sequence: u64, captured: bool = false };
    pending: std.StringHashMapUnmanaged(Pending) = .empty,
    last_flush_ns: u64 = 0,

    // Serialized by the flush owner. Ordinary worker notes never modify
    // these deadlines. The durable watermark alone controls WAL truncation.
    optional_after_ns: u64 = 0,
    join_after_ns: u64 = 0,

    pub const Admission = enum { defer_flush, try_shared, wait_shared };
    const max_delay_ns = std.time.ns_per_s;

    pub fn admission(self: *const @This(), now: u64, force: bool) Admission {
        if (force or (self.join_after_ns != 0 and now >= self.join_after_ns)) return .wait_shared;
        return if (now < self.optional_after_ns) .defer_flush else .try_shared;
    }

    pub fn noteBusy(self: *@This(), now: u64) void {
        // A stream of writers cannot move the original deadline forward.
        if (self.join_after_ns == 0) self.join_after_ns = now +| max_delay_ns;
    }

    pub fn published(self: *@This(), now: u64, held_ns: u64, writer_waiting: bool) void {
        // Repay a contended lease with one lease-length of writer headroom.
        // Short leases already have the ordinary 100 ms coalescing interval.
        self.optional_after_ns = if (writer_waiting and held_ns > flush_interval_ns)
            now +| @min(held_ns, max_delay_ns)
        else
            0;
        self.join_after_ns = if (self.optional_after_ns != 0) now +| max_delay_ns else 0;
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.clearPending(alloc);
        self.pending.deinit(alloc);
        self.* = .{};
    }

    pub fn note(self: *@This(), alloc: Allocator, index_name: []const u8, sequence: u64) !void {
        const gop = try self.pending.getOrPut(alloc, index_name);
        if (gop.found_existing) {
            gop.value_ptr.* = .{ .sequence = @max(gop.value_ptr.sequence, sequence) };
            return;
        }
        errdefer _ = self.pending.remove(index_name);
        gop.key_ptr.* = try alloc.dupe(u8, index_name);
        gop.value_ptr.* = .{ .sequence = sequence };
    }

    // Called under the sequence mutex, serialized by the flush owner.
    // The caller owns the copied names. A failed allocation or a busy
    // writer leaves the entire map intact without needing a rollback.
    pub fn capture(self: *@This(), alloc: Allocator, updates: anytype) !void {
        try updates.ensureTotalCapacity(alloc, self.pending.count());
        var it = self.pending.iterator();
        while (it.next()) |entry| {
            updates.appendAssumeCapacity(.{
                .index_name = try alloc.dupe(u8, entry.key_ptr.*),
                .sequence = entry.value_ptr.sequence,
            });
            entry.value_ptr.captured = true;
        }
    }

    pub fn consumeCaptured(self: *@This(), alloc: Allocator, updates: anytype) void {
        for (updates) |update| {
            const value = self.pending.get(update.index_name) orelse continue;
            if (value.captured) self.removePending(alloc, update.index_name);
        }
    }

    pub fn shouldFlush(self: *const @This(), now_ns: u64) bool {
        if (self.pending.count() == 0) return false;
        return self.last_flush_ns == 0 or now_ns -| self.last_flush_ns >= applied_sequence_flush_interval_ns;
    }

    pub fn clearPending(self: *@This(), alloc: Allocator) void {
        var it = self.pending.iterator();
        while (it.next()) |entry| alloc.free(@constCast(entry.key_ptr.*));
        self.pending.clearRetainingCapacity();
    }

    pub fn removePending(self: *@This(), alloc: Allocator, index_name: []const u8) void {
        const removed = self.pending.fetchRemove(index_name) orelse return;
        alloc.free(@constCast(removed.key));
    }

    pub fn takePending(self: *@This(), index_name: []const u8) ?struct { owned_name: []const u8, sequence: u64 } {
        const removed = self.pending.fetchRemove(index_name) orelse return null;
        return .{
            .owned_name = @constCast(removed.key),
            .sequence = removed.value.sequence,
        };
    }
};

test "applied sequence coalescer keeps max sequence per index" {
    const alloc = std.testing.allocator;

    var coalescer = Coalescer{};
    defer coalescer.deinit(alloc);

    try coalescer.note(alloc, "dv_v1", 10);
    try coalescer.note(alloc, "dv_v1", 7);
    try coalescer.note(alloc, "ft_v1", 4);
    try coalescer.note(alloc, "dv_v1", 12);

    try std.testing.expectEqual(@as(u32, 2), coalescer.pending.count());
    try std.testing.expectEqual(@as(u64, 12), coalescer.pending.get("dv_v1").?.sequence);
    try std.testing.expectEqual(@as(u64, 4), coalescer.pending.get("ft_v1").?.sequence);
    try std.testing.expect(coalescer.shouldFlush(applied_sequence_flush_interval_ns));

    coalescer.clearPending(alloc);
    try std.testing.expectEqual(@as(u32, 0), coalescer.pending.count());
}

test "applied sequence coalescer takePending removes only requested index" {
    const alloc = std.testing.allocator;

    var coalescer = Coalescer{};
    defer coalescer.deinit(alloc);

    try coalescer.note(alloc, "dv_v1", 10);
    try coalescer.note(alloc, "ft_v1", 4);

    const removed = coalescer.takePending("dv_v1").?;
    defer alloc.free(removed.owned_name);
    try std.testing.expectEqualStrings("dv_v1", removed.owned_name);
    try std.testing.expectEqual(@as(u64, 10), removed.sequence);
    try std.testing.expectEqual(@as(u32, 1), coalescer.pending.count());
    try std.testing.expectEqual(@as(u64, 4), coalescer.pending.get("ft_v1").?.sequence);
    try std.testing.expect(coalescer.pending.get("dv_v1") == null);
}

test "applied sequence coalescer allocation failure leaves no borrowed key" {
    const F = struct {
        fn run(alloc: Allocator) !void {
            var coalescer: Coalescer = .{};
            defer coalescer.deinit(alloc);
            try coalescer.note(alloc, "index", 10);
            try coalescer.note(alloc, "index", 9);
            try std.testing.expectEqual(@as(u64, 10), coalescer.pending.get("index").?.sequence);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, F.run, .{});
}

test "applied sequence coalescer cadence tolerates backwards clock and empty batches" {
    var coalescer: Coalescer = .{};
    defer coalescer.deinit(std.testing.allocator);
    try std.testing.expect(!coalescer.shouldFlush(100));
    try coalescer.note(std.testing.allocator, "index", 1);
    coalescer.last_flush_ns = 100;
    try std.testing.expect(!coalescer.shouldFlush(99));
    try std.testing.expect(!coalescer.shouldFlush(100 + flush_interval_ns - 1));
    try std.testing.expect(coalescer.shouldFlush(100 + flush_interval_ns));
    coalescer.removePending(std.testing.allocator, "index");
    try std.testing.expect(!coalescer.shouldFlush(std.math.maxInt(u64)));
}

test "applied sequence admission bounds writer headroom and joins despite continuous traffic" {
    var c: Coalescer = .{};
    const ms = std.time.ns_per_ms;
    c.published(1000 * ms, 590 * ms, true);
    try std.testing.expectEqual(Coalescer.Admission.defer_flush, c.admission(1100 * ms, false));
    try std.testing.expectEqual(Coalescer.Admission.wait_shared, c.admission(1100 * ms, true));
    try std.testing.expectEqual(Coalescer.Admission.try_shared, c.admission(1590 * ms, false));
    c.noteBusy(1590 * ms);
    c.noteBusy(1999 * ms);
    try std.testing.expectEqual(Coalescer.Admission.wait_shared, c.admission(2000 * ms, false));
    c.published(2500 * ms, 450 * ms, false);
    try std.testing.expectEqual(Coalescer.Admission.try_shared, c.admission(2500 * ms, false));
    c.noteBusy(2500 * ms);
    c.noteBusy(3400 * ms);
    try std.testing.expectEqual(Coalescer.Admission.wait_shared, c.admission(3500 * ms, false));
    c.published(5010 * ms, 1586 * ms, true);
    try std.testing.expectEqual(Coalescer.Admission.wait_shared, c.admission(6010 * ms, false));
}
