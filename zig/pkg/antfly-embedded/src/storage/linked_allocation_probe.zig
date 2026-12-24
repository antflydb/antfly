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

    const vtable: Allocator.VTable = .{ .alloc = alloc, .free = free, .resize = resize, .remap = remap };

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
        sampled: u64 = 0,
        idle_resident: u64 = 0,
    };

    /// Probe from the metrics worker only. Other allocators can reuse a
    /// released address. This lower-coverage observation must never drive
    /// eviction, be extrapolated to the heap, or be exported as leak bytes.
    pub fn snapshot(self: *const Probe) Reading {
        var result = Reading{ .live = self.live.load(.monotonic) };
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
        self.record(p, len, true);
        return p;
    }

    fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        self.record(buf.ptr, buf.len, false);
        self.backing.rawFree(buf, alignment, ra);
    }

    fn resize(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        if (!self.backing.rawResize(buf, alignment, len, ra)) return false;
        self.record(buf.ptr, len, true);
        self.record(buf.ptr, buf.len, false);
        return true;
    }

    fn remap(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        const next = self.backing.rawRemap(buf, alignment, len, ra) orelse return null;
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
