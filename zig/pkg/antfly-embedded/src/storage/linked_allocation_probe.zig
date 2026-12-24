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
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value(usize);

/// Optional instrumentation of one linked storage context. Counts requested
/// sizes, not allocator rounding. No allocation on the observation path.
pub const Probe = struct {
    const stride = 256;
    const Slot = struct {
        page_id: Atomic = .init(0),
        refs: Atomic = .init(0),
    };
    backing: Allocator,
    live: Atomic = .init(0),
    by_size: [3]Atomic = @splat(.init(0)),
    slots: [4096]Slot = @splat(.{}),

    // Attached once at context creation. Thread-local values in an
    // independently compiled storage archive cannot be observed here
    // without asking the archive on this same worker.
    physical_origin: ?*const fn () callconv(.c) u8 = null,
    address_table: ?[]Atomic = null,
    origin_bytes: [16]Atomic = @splat(.init(0)),
    unclassified: Atomic = .init(0),

    const vtable: Allocator.VTable = .{ .alloc = alloc, .free = free, .resize = resize, .remap = remap };

    // The first non-overlapping 256 bytes uniquely identify a live
    // allocation above 32 KiB, even for unaligned backing allocators.
    // No per-allocation prefix, unbounded map or exported program counter.
    // Larger allocations can cross domains on a worker handoff, so remember
    // the original scope until the address is released or resized.
    pub const Origin = enum(u8) { other, ingestion, dense_replay, text_replay, checkpoint, query, lsm_read, source };
    pub const origins = std.meta.fieldNames(Origin);
    pub threadlocal var current: Origin = .other;

    pub threadlocal var one_pass = false;
    pub const Scope = struct {
        origin: Origin,
        background: bool,
        pub fn leave(self: Scope) void {
            current = self.origin;
            one_pass = self.background;
        }
    };
    pub fn enter(origin: Origin) Scope {
        const prev: Scope = .{ .origin = current, .background = one_pass };
        current = origin;
        one_pass = switch (origin) {
            .dense_replay, .text_replay, .checkpoint, .ingestion => true,
            .query => false,
            else => one_pass,
        };
        return prev;
    }

    const ways = 8;
    const slots_len = 128 * 1024;
    pub fn enableOrigins(self: *Probe, allocator_: Allocator) !void {
        std.debug.assert(self.address_table == null);
        const table = try allocator_.alloc(Atomic, slots_len);
        @memset(table, Atomic.init(0));
        self.address_table = table;
    }

    pub fn releaseOrigins(self: *Probe, allocator_: Allocator) void {
        if (self.address_table) |entries| allocator_.free(entries);
        self.address_table = null;
    }

    fn originBucket(self: *Probe, ptr: [*]u8) []Atomic {
        const hash = (@as(u64, @intFromPtr(ptr)) >> 8) *% 0x9e3779b97f4a7c15;
        const start: usize = @intCast((hash >> 50) * ways);
        return self.address_table.?[start..][0..ways];
    }

    fn allocationOrigin(self: *const Probe, len: usize) Origin {
        if (len > 32 * 1024 and self.address_table != null) {
            if (self.physical_origin) |read| {
                const tag = read();
                if (tag > 0 and tag < origins.len) return @fromBackingInt(tag);
            }
        }
        return current;
    }

    fn accountOrigin(self: *Probe, ptr: [*]u8, len: usize, origin: Origin) void {
        if (len <= 32 * 1024 or self.address_table == null) return;
        const tag: usize = @backingInt(origin);
        const word = (@intFromPtr(ptr) & ~@as(usize, 255)) | (tag + 1);
        for (self.originBucket(ptr)) |*cell| {
            if (cell.cmpxchgStrong(0, word, .monotonic, .monotonic) != null) continue;
            _ = self.origin_bytes[tag + @as(usize, if (len > 1024 * 1024) 8 else 0)].fetchAdd(len, .monotonic);
            return;
        }
        _ = self.unclassified.fetchAdd(len, .monotonic);
    }

    fn forgetOrigin(self: *Probe, ptr: [*]u8, len: usize) Origin {
        if (len <= 32 * 1024 or self.address_table == null) return current;
        const mask = ~@as(usize, 255);
        for (self.originBucket(ptr)) |*cell| {
            const word = cell.load(.monotonic);
            if (word == 0 or (word & mask) != (@intFromPtr(ptr) & mask)) continue;
            const tag = (word & 255) - 1;
            _ = self.origin_bytes[tag + @as(usize, if (len > 1024 * 1024) 8 else 0)].fetchSub(len, .monotonic);
            cell.store(0, .monotonic);
            return @fromBackingInt(@as(u8, @intCast(tag)));
        }
        _ = self.unclassified.fetchSub(len, .monotonic);
        return .other;
    }

    pub fn allocator(self: *Probe) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn backingOf(value: Allocator) ?Allocator {
        if (value.vtable != &vtable) return null;
        const self: *Probe = @ptrCast(@alignCast(value.ptr));
        return self.backing;
    }

    /// Count intersections with one in every 256 virtual pages. The first
    /// observed page owns its slot permanently. Collisions reduce coverage,
    /// never displace a live owner. Include large blocks reusing small pages.
    fn record(self: *Probe, ptr: [*]u8, len: usize, comptime add: bool) void {
        // Classify by request size, independent of allocator-specific rounding.
        const class = &self.by_size[if (len <= 32 * 1024) @as(usize, 0) else if (len <= 1024 * 1024) 1 else 2];
        if (add) {
            _ = class.fetchAdd(len, .monotonic);
            _ = self.live.fetchAdd(len, .monotonic);
        } else {
            _ = class.fetchSub(len, .monotonic);
            _ = self.live.fetchSub(len, .monotonic);
        }
        if (builtin.os.tag != .linux or len == 0) return;
        const page = std.heap.pageSize();
        const end = (@intFromPtr(ptr) + len - 1) / page;
        var id = std.mem.alignForward(usize, @intFromPtr(ptr) / page, stride);
        while (id <= end) : (id += stride) {
            const slot = &self.slots[(id / stride) % self.slots.len];
            if (add and slot.page_id.load(.acquire) == 0)
                _ = slot.page_id.cmpxchgStrong(0, id, .acq_rel, .acquire);
            if (slot.page_id.load(.acquire) != id) continue;
            if (add) {
                _ = slot.refs.fetchAdd(1, .release);
            } else {
                const previous = slot.refs.fetchSub(1, .release);
                std.debug.assert(previous != 0);
            }
        }
    }

    pub const Reading = struct {
        live: u64,
        by_size: [3]u64 = @splat(0),
        origins: [16]u64 = @splat(0),
        origin_missed: u64 = 0,
        sampled: u64 = 0,
        idle_resident: u64 = 0,
    };

    /// Probe from the metrics worker only. Other allocators can reuse a
    /// released address. This lower-coverage observation must never drive
    /// eviction, be extrapolated to the heap, or be exported as leak bytes.
    pub fn snapshot(self: *const Probe) Reading {
        var result = Reading{ .live = self.live.load(.monotonic) };
        for (&self.origin_bytes, &result.origins) |*n, *out| out.* = n.load(.monotonic);
        result.origin_missed = self.unclassified.load(.monotonic);
        for (&self.by_size, 0..) |*counter, index| result.by_size[index] = counter.load(.monotonic);
        if (builtin.os.tag != .linux) return result;
        const page = std.heap.pageSize();
        for (&self.slots) |*slot| {
            const id = slot.page_id.load(.acquire);
            if (id == 0) continue;
            result.sampled += page;
            if (slot.refs.load(.acquire) != 0) continue;
            var bit: u8 = 0;
            if (std.os.linux.mincore(@ptrFromInt(id * page), page, @ptrCast(&bit)) == 0 and
                bit & 1 != 0 and slot.refs.load(.acquire) == 0)
                result.idle_resident += page;
        }
        return result;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        const p = self.backing.rawAlloc(len, alignment, ra) orelse return null;
        self.accountOrigin(p, len, self.allocationOrigin(len));
        self.record(p, len, true);
        return p;
    }

    fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        _ = self.forgetOrigin(buf.ptr, buf.len);
        self.record(buf.ptr, buf.len, false);
        self.backing.rawFree(buf, alignment, ra);
    }

    fn resize(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        // A shrink below the address tag granularity can immediately
        // recycle the rest of the first 256 bytes on a different worker.
        const origin = self.forgetOrigin(buf.ptr, buf.len);
        if (!self.backing.rawResize(buf, alignment, len, ra)) {
            self.accountOrigin(buf.ptr, buf.len, origin);
            return false;
        }
        self.accountOrigin(buf.ptr, len, if (buf.len <= 32 * 1024) self.allocationOrigin(len) else origin);
        self.record(buf.ptr, len, true);
        self.record(buf.ptr, buf.len, false);
        return true;
    }

    fn remap(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        // An old address may be immediately reused by another worker.
        const origin = self.forgetOrigin(buf.ptr, buf.len);
        const next = self.backing.rawRemap(buf, alignment, len, ra) orelse {
            self.accountOrigin(buf.ptr, buf.len, origin);
            return null;
        };
        self.accountOrigin(next, len, if (buf.len <= 32 * 1024) self.allocationOrigin(len) else origin);
        self.record(next, len, true);
        self.record(buf.ptr, buf.len, false);
        return next;
    }
};

test "linked owner allocation probe includes resize and rejects failed allocation" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var probe: Probe = .{ .backing = failing.allocator() };
    const a = probe.allocator();
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 32));
    try std.testing.expectEqual(0, probe.snapshot().live);
    probe.backing = std.testing.allocator;
    var b = try a.alloc(u8, 43);
    try std.testing.expectEqual(43, probe.snapshot().live);
    b = try a.realloc(b, 33000);
    try std.testing.expectEqual([3]u64{ 0, 33000, 0 }, probe.snapshot().by_size);
    b = try a.realloc(b, 1024 * 1024 + 1);
    try std.testing.expectEqual([3]u64{ 0, 0, 1024 * 1024 + 1 }, probe.snapshot().by_size);
    b = try a.realloc(b, 5700);
    try std.testing.expectEqual([3]u64{ 5700, 0, 0 }, probe.snapshot().by_size);
    try std.testing.expectEqual(5700, probe.snapshot().live);
    b = try a.realloc(b, 26);
    try std.testing.expectEqual(26, probe.snapshot().live);
    a.free(b);
    try std.testing.expectEqual(0, probe.snapshot().live);
}

test "linked owner page sample distinguishes idle backing from overlapping live spans" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const page = std.heap.pageSize();
    const buf = try std.heap.page_allocator.alloc(u8, page * Probe.stride);
    defer std.heap.page_allocator.free(buf);
    @memset(buf, 42);
    var probe: Probe = .{ .backing = std.heap.page_allocator };
    probe.record(buf.ptr, buf.len, true);
    probe.record(buf.ptr, buf.len, true);
    probe.record(buf.ptr, buf.len, false);
    try std.testing.expectEqual(page, probe.snapshot().sampled);
    try std.testing.expectEqual(0, probe.snapshot().idle_resident);
    probe.record(buf.ptr, buf.len, false);
    try std.testing.expectEqual(page, probe.snapshot().idle_resident);
    try std.testing.expectEqual(0, probe.snapshot().live);
}

test "linked owner allocation probe keeps origin across nested lifetimes and spills" {
    var probe: Probe = .{ .backing = std.testing.allocator };
    try probe.enableOrigins(std.testing.allocator);
    defer probe.releaseOrigins(std.testing.allocator);
    const a = probe.allocator();
    const old = Probe.enter(.text_replay);
    defer old.leave();
    const block = try a.alloc(u8, 65536);
    const saved = Probe.enter(.query);
    defer saved.leave();
    const next = try a.alloc(u8, 1024 * 1024 + 1);
    const snap = probe.snapshot();
    try std.testing.expectEqual(65536, snap.origins[3]);
    try std.testing.expectEqual(1024 * 1024 + 1, snap.origins[13]);
    a.free(block);
    a.free(next);
    try std.testing.expectEqual(@as([16]u64, @splat(0)), probe.snapshot().origins);
    // Fill a single bucket without dereferencing any synthetic addresses.
    const ptr: [*]u8 = @ptrFromInt(65536);
    for (probe.originBucket(ptr)) |*cell| cell.store(1, .monotonic);
    probe.accountOrigin(ptr, 65536, .source);
    try std.testing.expectEqual(65536, probe.snapshot().origin_missed);
    _ = probe.forgetOrigin(ptr, 65536);
    try std.testing.expectEqual(0, probe.snapshot().origin_missed);
}

test "linked owner allocation probe preserves the allocating scope across failed resize" {
    var arena: [66000]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&arena);
    var probe: Probe = .{ .backing = fixed.allocator() };
    try probe.enableOrigins(std.testing.allocator);
    defer probe.releaseOrigins(std.testing.allocator);
    const a = probe.allocator();
    const block = blk: {
        const scope = Probe.enter(.checkpoint);
        defer scope.leave();
        break :blk try a.alloc(u8, 65536);
    };
    const scope = Probe.enter(.query);
    defer scope.leave();
    try std.testing.expect(!a.resize(block, 70000));
    try std.testing.expectEqual(65536, probe.snapshot().origins[4]);
    try std.testing.expect(a.resize(block, 32));
    try std.testing.expectEqual(0, probe.snapshot().origins[4]);
    a.free(block[0..32]);
    try std.testing.expectEqual(0, probe.snapshot().live);
}

test "linked owner allocation probe accounts for changes across classes and threads" {
    var probe: Probe = .{ .backing = std.heap.page_allocator };
    try probe.enableOrigins(std.testing.allocator);
    defer probe.releaseOrigins(std.testing.allocator);
    const a = probe.allocator();
    const block = blk: {
        const scope = Probe.enter(.checkpoint);
        defer scope.leave();
        break :blk try a.alloc(u8, 2 * 1024 * 1024);
    };
    const scope = Probe.enter(.query);
    defer scope.leave();
    const smaller = a.remap(block, 65536) orelse {
        a.free(block);
        return error.SkipZigTest;
    };
    try std.testing.expectEqual(65536, probe.snapshot().origins[4]);
    try std.testing.expectEqual(0, probe.snapshot().origins[12]);
    const Release = struct {
        fn run(alloc_: Allocator, bytes: []u8) void {
            alloc_.free(bytes);
        }
    };
    if (builtin.single_threaded) {
        Release.run(a, smaller);
    } else {
        const thread = std.Thread.spawn(.{}, Release.run, .{ a, smaller }) catch |err| {
            a.free(smaller);
            return err;
        };
        thread.join();
    }
    try std.testing.expectEqual(0, probe.snapshot().live);
    try std.testing.expectEqual(0, probe.snapshot().origin_missed);
    try std.testing.expectEqual(@as([16]u64, @splat(0)), probe.snapshot().origins);
}

test "linked owner allocation probe uses the physical worker origin through an allocator bridge" {
    const Worker = struct {
        threadlocal var tag: u8 = 0;
        fn read() callconv(.c) u8 {
            return tag;
        }
    };
    var probe: Probe = .{ .backing = std.testing.allocator, .physical_origin = Worker.read };
    try probe.enableOrigins(std.testing.allocator);
    defer probe.releaseOrigins(std.testing.allocator);
    const scope = Probe.enter(.query);
    defer scope.leave();
    const a = probe.allocator();
    const local = try a.alloc(u8, 65536);
    defer Worker.tag = 0;
    Worker.tag = @backingInt(Probe.Origin.dense_replay);
    const physical = try a.alloc(u8, 65536);
    Worker.tag = @backingInt(Probe.Origin.lsm_read);
    const nested = try a.alloc(u8, 65536);
    const totals = probe.snapshot().origins;
    for ([_]Probe.Origin{ .query, .dense_replay, .lsm_read }) |kind| {
        try std.testing.expectEqual(65536, totals[@backingInt(kind)]);
    }
    a.free(local);
    a.free(nested);
    a.free(physical);
    try std.testing.expectEqual(0, probe.snapshot().live);
    try std.testing.expectEqual(@as([16]u64, @splat(0)), probe.snapshot().origins);
}
