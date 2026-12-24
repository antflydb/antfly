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

//! The planned activation arena, applied (ggml's `ggml_gallocr`).
//!
//! `Arena.allocator()` is the allocator a host-memory backend (native CPU,
//! WASM) is built on. Outside a forward it forwards to its parent. Inside
//! one, a `layout.Planner` records the forward's allocations and later
//! serves them from planned offsets in one buffer, so the forward's
//! activations and scratch reuse one arena of the planned size instead of
//! going to the heap. Allocations the planner does not place go to the
//! parent.

const std = @import("std");
const platform = @import("antfly_platform");
const layout = @import("layout.zig");

const Alignment = std.mem.Alignment;

/// Planned offsets keep vector alignment for every tensor.
const slot_alignment: usize = 64;

pub const Stats = layout.Stats;

pub const Arena = struct {
    parent: std.mem.Allocator,
    lock: std.atomic.Mutex = .unlocked,
    planner: layout.Planner,
    buffer: []align(slot_alignment) u8 = &.{},

    pub fn init(parent: std.mem.Allocator) Arena {
        return .{ .parent = parent, .planner = .init(parent, slot_alignment) };
    }

    /// An arena at a stable address, for a backend that keeps its allocator.
    pub fn create(parent: std.mem.Allocator) !*Arena {
        const self = try parent.create(Arena);
        self.* = init(parent);
        return self;
    }

    pub fn destroy(self: *Arena) void {
        const parent = self.parent;
        self.deinit();
        parent.destroy(self);
    }

    /// Every allocation made through `allocator()` must be released first.
    pub fn deinit(self: *Arena) void {
        self.planner.deinit();
        if (self.buffer.len != 0) self.parent.free(self.buffer);
        self.* = undefined;
    }

    pub fn allocator(self: *Arena) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn stats(self: *const Arena) Stats {
        return self.planner.stats;
    }

    /// Start a forward. Its allocations are recorded, or served from the
    /// layout recorded under `key`.
    pub fn begin(self: *Arena, key: u64) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.planner.begin(key, self);
    }

    /// Finish a forward. `keep` is false when the forward failed: its
    /// recording is dropped.
    pub fn end(self: *Arena, keep: bool) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.planner.end(keep);
    }

    /// Forget the layout of `key`.
    pub fn forget(self: *Arena, key: u64) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.planner.forget(key);
    }

    /// Replace the buffer with one of `bytes` (the planner's `grow`).
    pub fn grow(self: *Arena, bytes: usize) ?u64 {
        const grown = self.parent.alignedAlloc(u8, .fromByteUnits(slot_alignment), bytes) catch return null;
        if (self.buffer.len != 0) self.parent.free(self.buffer);
        self.buffer = grown;
        return @intFromPtr(grown.ptr);
    }

    fn owns(self: *const Arena, address: usize) bool {
        return self.planner.owns(address);
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        if (self.planner.idle()) return self.parent.rawAlloc(len, alignment, ret_addr);
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        if (self.planner.place(len, alignment.toByteUnits())) |address| return @ptrFromInt(address);
        const pointer = self.parent.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.planner.record(@intFromPtr(pointer), len, alignment.toByteUnits());
        return pointer;
    }

    // An arena block never grows in place: its neighbor is planned too.
    fn resize(ctx: *anyopaque, block: []u8, alignment: Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        if (self.owns(@intFromPtr(block.ptr)) or self.planner.recording()) return false;
        return self.parent.rawResize(block, alignment, new_len, ret_addr);
    }

    fn remap(ctx: *anyopaque, block: []u8, alignment: Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        if (self.owns(@intFromPtr(block.ptr)) or self.planner.recording()) return null;
        return self.parent.rawRemap(block, alignment, new_len, ret_addr);
    }

    fn free(ctx: *anyopaque, block: []u8, alignment: Alignment, ret_addr: usize) void {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        const address = @intFromPtr(block.ptr);
        if (self.owns(address) or self.planner.recording()) {
            platform.sync.lockYielding(&self.lock);
            defer self.lock.unlock();
            if (self.planner.release(address)) return;
        }
        self.parent.rawFree(block, alignment, ret_addr);
    }

    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };
};

/// A forward shaped like a model's: activations that hand over to the next
/// layer, scratch freed at once, and one result that outlives it.
fn testForward(a: std.mem.Allocator, widths: []const usize, seed: u8) ![]align(64) u8 {
    var current = try a.alignedAlloc(u8, .@"64", widths[0]);
    @memset(current, seed);
    for (widths[1..]) |width| {
        const scratch = try a.alloc(f32, width / 2 + 1);
        defer a.free(scratch);
        @memset(scratch, 1);
        const next = try a.alignedAlloc(u8, .@"64", width);
        for (next, 0..) |*value, i| value.* = current[i % current.len] +% @as(u8, @intFromFloat(scratch[0]));
        a.free(current);
        current = next;
    }
    return current;
}

test "arena placement serves a replayed forward from one buffer" {
    const parent = std.testing.allocator;
    var arena = Arena.init(parent);
    defer arena.deinit();
    const a = arena.allocator();
    const widths = [_]usize{ 4096, 8192, 8192, 2048, 16384, 1024 };

    arena.begin(1);
    const first = try testForward(a, &widths, 3);
    arena.end(true);
    try std.testing.expectEqual(@as(u64, 0), arena.stats().hits);
    // The result escaped the forward, so it is not planned.
    try std.testing.expect(!arena.owns(@intFromPtr(first.ptr)));

    arena.begin(1);
    const second = try testForward(a, &widths, 3);
    arena.end(true);
    try std.testing.expectEqualSlices(u8, first, second);
    try std.testing.expect(!arena.owns(@intFromPtr(second.ptr)));
    try std.testing.expectEqual(@as(u64, 0), arena.stats().misses - 1);
    try std.testing.expect(arena.stats().hits >= 8);
    // Lifetimes overlap pairwise, so the arena is far smaller than the sum.
    try std.testing.expect(arena.stats().buffer_bytes < arena.stats().planned_bytes / 2);
    try std.testing.expectEqual(@as(usize, 0), arena.planner.live.items.len);
    a.free(first);
    a.free(second);
}

test "arena placement never hands out a place that is still live" {
    const parent = std.testing.allocator;
    var arena = Arena.init(parent);
    defer arena.deinit();
    const a = arena.allocator();

    // Recorded: two blocks of one size, the first freed before the second.
    arena.begin(7);
    const x = try a.alloc(u8, 512);
    a.free(x);
    const y = try a.alloc(u8, 512);
    a.free(y);
    arena.end(true);

    // Replayed with the first block kept: the second planned place is the
    // same bytes, so it must come from the parent instead.
    arena.begin(7);
    const kept = try a.alloc(u8, 512);
    @memset(kept, 0xaa);
    const other = try a.alloc(u8, 512);
    @memset(other, 0x55);
    try std.testing.expect(arena.owns(@intFromPtr(kept.ptr)));
    try std.testing.expect(!arena.owns(@intFromPtr(other.ptr)));
    for (kept) |value| try std.testing.expectEqual(@as(u8, 0xaa), value);
    a.free(other);
    arena.end(true);

    // Still live across forwards: the next forward leaves it alone too.
    arena.begin(7);
    const third = try a.alloc(u8, 512);
    try std.testing.expect(!arena.owns(@intFromPtr(third.ptr)));
    a.free(third);
    arena.end(true);
    for (kept) |value| try std.testing.expectEqual(@as(u8, 0xaa), value);
    a.free(kept);

    // A different allocation pattern is refused, then recorded afresh.
    arena.begin(7);
    const odd = try a.alloc(u8, 100);
    try std.testing.expect(!arena.owns(@intFromPtr(odd.ptr)));
    a.free(odd);
    arena.end(true);
    try std.testing.expect(!arena.planner.hasLayout(7));
}
