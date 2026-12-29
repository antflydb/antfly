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

// A bounded address range lets free and remap identify the original
// allocator without consulting mutable worker state or reading a prefix
// before an arbitrary pointer. Only a claimed slab touches physical pages.
// The allocation policy is per owner. Pool exhaustion is a cache miss.
const std = @import("std");
const builtin = @import("builtin");
const Probe = @import("linked_allocation_probe.zig").Probe;
const Self = @This();
const Allocator = std.mem.Allocator;
const unit = 32 * 1024;
const large = 4 * unit;
pub const capacity = 512 * 1024 * 1024;
// The storage experiment includes long-lived LSM blocks as well as
// transient builders. Reserve address space only. Memory is committed as
// slabs are populated and discarded when workers release the last object.
pub const storage_capacity = if (@sizeOf(usize) >= 8) 4 * capacity else capacity;
const Word = std.atomic.Value(u64);

region: []u8,
used: [storage_capacity / unit / 64]Word = @splat(.init(0)),
include_storage: bool = false,
physical_origin: ?*const fn () callconv(.c) u8,
misses: std.atomic.Value(usize) = .init(0),

pub fn init(bytes: usize, physical: ?*const fn () callconv(.c) u8) !Self {
    if (bytes == 0 or bytes > storage_capacity or bytes % large != 0) return error.InvalidPoolSize;
    const raw = std.heap.page_allocator.rawAlloc(bytes, .fromByteUnits(large), @returnAddress()) orelse return error.OutOfMemory;
    return .{ .region = raw[0..bytes], .physical_origin = physical };
}

pub fn deinit(self: *Self) void {
    for (&self.used) |*word| std.debug.assert(word.load(.monotonic) == 0);
    std.heap.page_allocator.rawFree(self.region, .fromByteUnits(large), @returnAddress());
    self.* = undefined;
}

pub fn owns(self: *const Self, ptr: [*]const u8) bool {
    return @intFromPtr(ptr) -% @intFromPtr(self.region.ptr) < self.region.len;
}

fn storageScope(tag: u8) bool {
    return tag == @backingInt(Probe.Origin.lsm_read) or tag == @backingInt(Probe.Origin.source);
}

pub fn eligible(self: *const Self) bool {
    // The linked physical engine has its own thread-local scope. A local
    // query overrides an enclosing background task, including nested reads.
    if (Probe.current == .query) return false;
    if (self.physical_origin) |scope| {
        const tag = scope();
        if (tag == @backingInt(Probe.Origin.query)) return false;
        if (self.include_storage and storageScope(tag)) return true;
        if (tag == @backingInt(Probe.Origin.dense_replay) or
            tag == @backingInt(Probe.Origin.text_replay) or
            tag == @backingInt(Probe.Origin.checkpoint) or
            tag == @backingInt(Probe.Origin.ingestion)) return true;
    }
    return Probe.one_pass or (self.include_storage and storageScope(@backingInt(Probe.current)));
}

pub fn allocator(self: *Self) Allocator {
    return .{ .ptr = self, .vtable = &.{ .alloc = allocate, .free = free, .resize = Allocator.noResize, .remap = Allocator.noRemap } };
}

fn allocate(ctx: *anyopaque, bytes: usize, alignment: std.mem.Alignment, _: usize) ?[*]u8 {
    const self: *Self = @ptrCast(@alignCast(ctx));
    std.debug.assert((bytes == unit or bytes == large) and alignment.toByteUnits() == bytes);
    for (self.used[0 .. std.math.divCeil(usize, self.region.len, unit * 64) catch unreachable], 0..) |*word, i| {
        var live = word.load(.monotonic);
        while (true) {
            var available = ~live;
            if (bytes == large) available &= (available >> 1) & (available >> 2) & (available >> 3) & 0x1111111111111111;
            if (available == 0) break;
            const bit: u6 = @intCast(@ctz(available));
            const offset = (i * 64 + bit) * unit;
            if (offset + bytes > self.region.len) break;
            const mask = @as(u64, if (bytes == large) 15 else 1) << bit;
            live = word.cmpxchgWeak(live, live | mask, .acquire, .monotonic) orelse return self.region.ptr + offset;
        }
    }
    _ = self.misses.fetchAdd(1, .monotonic);
    return null;
}

fn free(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, _: usize) void {
    const self: *Self = @ptrCast(@alignCast(ctx));
    std.debug.assert(self.owns(buf.ptr) and alignment.toByteUnits() == buf.len);
    const index = (@intFromPtr(buf.ptr) - @intFromPtr(self.region.ptr)) / unit;
    const mask = @as(u64, if (buf.len == large) 15 else 1) << @intCast(index % 64);
    // Keep ownership until discard completes. On a platform with larger
    // pages never discard a neighbouring live slab.
    if (builtin.os.tag == .linux and std.heap.pageSize() <= unit)
        std.posix.madvise(@alignCast(buf.ptr), buf.len, std.posix.MADV.DONTNEED) catch {};
    const before = self.used[index / 64].fetchAnd(~mask, .release);
    std.debug.assert(before & mask == mask);
}
