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
//! WASM) is built on. Outside a forward it forwards to its parent. The first
//! forward under a key records every allocation and release; `memory.place`
//! turns their lifetimes into offsets in one buffer. Later forwards under
//! that key serve the n-th allocation from its planned offset, so the
//! forward's activations and scratch reuse one arena of the planned size
//! instead of going to the heap.
//!
//! Replay never trusts the recording. An allocation takes its planned place
//! only if its size and alignment match and the place overlaps nothing that
//! is still live; otherwise it goes to the parent. A forward that allocates
//! in a different order, keeps a tensor past its end, or runs on several
//! threads is therefore still correct, only less well packed. Allocations
//! the recording never released are not planned at all.

const std = @import("std");
const platform = @import("antfly_platform");
const memory = @import("memory.zig");

const Alignment = std.mem.Alignment;

/// Planned offsets keep vector alignment for every tensor.
const slot_alignment: usize = 64;
const unplaced = std.math.maxInt(u64);

const Slot = struct { bytes: usize, alignment: Alignment, offset: u64 = unplaced, planned: bool = true };

const Layout = struct {
    slots: []Slot,
    bytes: usize,

    fn deinit(self: Layout, allocator: std.mem.Allocator) void {
        allocator.free(self.slots);
    }
};

const Live = struct { offset: usize, bytes: usize };

pub const Stats = struct {
    /// Forwards whose allocations were recorded, and replayed.
    recorded: u64 = 0,
    replayed: u64 = 0,
    /// Allocations served from the arena, and their bytes.
    hits: u64 = 0,
    hit_bytes: u64 = 0,
    /// Allocations in a replayed forward that went to the parent.
    misses: u64 = 0,
    /// Size of the arena buffer.
    buffer_bytes: u64 = 0,
    /// Bytes the last recorded forward allocated in planned slots.
    planned_bytes: u64 = 0,
};

pub const Arena = struct {
    parent: std.mem.Allocator,
    lock: std.atomic.Mutex = .unlocked,
    stats: Stats = .{},

    layouts: std.AutoHashMapUnmanaged(u64, Layout) = .empty,
    buffer: []align(slot_alignment) u8 = &.{},
    live: std.ArrayList(Live) = .empty,

    mode: enum { idle, recording, replaying } = .idle,
    key: u64 = 0,
    // Recording.
    recorded: std.ArrayList(Slot) = .empty,
    events: std.ArrayList(memory.Event) = .empty,
    open: std.AutoHashMapUnmanaged(usize, u32) = .empty,
    // Replaying.
    slots: []const Slot = &.{},
    cursor: usize = 0,
    mismatches: usize = 0,

    pub fn init(parent: std.mem.Allocator) Arena {
        return .{ .parent = parent };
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
        var it = self.layouts.valueIterator();
        while (it.next()) |layout| layout.deinit(self.parent);
        self.layouts.deinit(self.parent);
        self.live.deinit(self.parent);
        self.recorded.deinit(self.parent);
        self.events.deinit(self.parent);
        self.open.deinit(self.parent);
        if (self.buffer.len != 0) self.parent.free(self.buffer);
        self.* = undefined;
    }

    pub fn allocator(self: *Arena) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// Start a forward. Its allocations are recorded, or served from the
    /// layout recorded under `key`.
    pub fn begin(self: *Arena, key: u64) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.key = key;
        self.mode = .idle;
        if (self.layouts.get(key)) |layout| {
            if (!self.fit(layout.bytes)) return;
            self.slots = layout.slots;
            self.cursor = 0;
            self.mismatches = 0;
            self.mode = .replaying;
            self.stats.replayed += 1;
            return;
        }
        self.recorded.clearRetainingCapacity();
        self.events.clearRetainingCapacity();
        self.open.clearRetainingCapacity();
        self.mode = .recording;
        self.stats.recorded += 1;
    }

    /// Finish a forward. `keep` is false when the forward failed: its
    /// recording is dropped.
    pub fn end(self: *Arena, keep: bool) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const mode = self.mode;
        self.mode = .idle;
        switch (mode) {
            .idle => {},
            .recording => if (keep) self.plan() catch {},
            // A forward that no longer allocates like its recording gets a
            // fresh one next time.
            .replaying => if (self.mismatches * 4 > self.slots.len) {
                if (self.layouts.fetchRemove(self.key)) |entry| entry.value.deinit(self.parent);
            },
        }
        self.slots = &.{};
    }

    /// Forget the layout of `key`.
    pub fn forget(self: *Arena, key: u64) void {
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        if (self.mode == .replaying and self.key == key) {
            self.mode = .idle;
            self.slots = &.{};
        }
        if (self.layouts.fetchRemove(key)) |entry| entry.value.deinit(self.parent);
    }

    /// Make the buffer at least `bytes`. It can only move while empty.
    fn fit(self: *Arena, bytes: usize) bool {
        if (self.buffer.len >= bytes) return true;
        if (self.live.items.len != 0) return false;
        const grown = self.parent.alignedAlloc(u8, .fromByteUnits(slot_alignment), bytes) catch return false;
        if (self.buffer.len != 0) self.parent.free(self.buffer);
        self.buffer = grown;
        self.stats.buffer_bytes = bytes;
        return true;
    }

    /// Turn the recording into a layout.
    fn plan(self: *Arena) !void {
        // Whatever is still allocated outlives the forward: leave it to the
        // parent on replay.
        var escaped = self.open.valueIterator();
        while (escaped.next()) |index| self.recorded.items[index.*].planned = false;
        var kept: std.ArrayList(memory.Event) = .empty;
        defer kept.deinit(self.parent);
        for (self.events.items) |event| {
            if (self.recorded.items[@intCast(event.id)].planned) try kept.append(self.parent, event);
        }
        var placements: std.ArrayList(memory.Placement) = .empty;
        defer placements.deinit(self.parent);
        const placed = try memory.place(self.parent, kept.items, &placements);
        const slots = try self.parent.dupe(Slot, self.recorded.items);
        errdefer self.parent.free(slots);
        for (placements.items) |placement| slots[@intCast(placement.id)].offset = placement.offset;
        const entry = try self.layouts.getOrPut(self.parent, self.key);
        if (entry.found_existing) entry.value_ptr.deinit(self.parent);
        entry.value_ptr.* = .{ .slots = slots, .bytes = std.math.cast(usize, placed.arena_bytes) orelse return error.OutOfMemory };
        self.stats.planned_bytes = placed.total_bytes;
    }

    fn padded(bytes: usize) usize {
        return std.mem.alignForward(usize, bytes, slot_alignment);
    }

    fn owns(self: *const Arena, address: usize) bool {
        const base = @intFromPtr(self.buffer.ptr);
        return self.buffer.len != 0 and address >= base and address < base + self.buffer.len;
    }

    fn place(self: *Arena, len: usize, alignment: Alignment) ?[*]u8 {
        const index = self.cursor;
        self.cursor += 1;
        if (index >= self.slots.len) {
            self.mismatches += 1;
            return null;
        }
        const slot = self.slots[index];
        if (slot.bytes != len or slot.alignment != alignment) {
            self.mismatches += 1;
            return null;
        }
        if (!slot.planned or slot.offset == unplaced or alignment.toByteUnits() > slot_alignment) return null;
        const offset: usize = @intCast(slot.offset);
        const bytes = padded(len);
        if (offset + bytes > self.buffer.len) return null;
        for (self.live.items) |live| {
            if (offset < live.offset + live.bytes and live.offset < offset + bytes) return null;
        }
        self.live.append(self.parent, .{ .offset = offset, .bytes = bytes }) catch return null;
        self.stats.hits += 1;
        self.stats.hit_bytes += len;
        return self.buffer.ptr + offset;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        if (self.mode == .idle) return self.parent.rawAlloc(len, alignment, ret_addr);
        platform.sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        switch (self.mode) {
            .idle => {},
            .replaying => {
                if (self.place(len, alignment)) |pointer| return pointer;
                self.stats.misses += 1;
            },
            .recording => {
                const pointer = self.parent.rawAlloc(len, alignment, ret_addr) orelse return null;
                self.record(pointer, len, alignment) catch {
                    // An incomplete recording must not become a layout.
                    self.mode = .idle;
                };
                return pointer;
            },
        }
        return self.parent.rawAlloc(len, alignment, ret_addr);
    }

    fn record(self: *Arena, pointer: [*]u8, len: usize, alignment: Alignment) !void {
        const index: u32 = @intCast(self.recorded.items.len);
        try self.recorded.append(self.parent, .{ .bytes = len, .alignment = alignment });
        try self.events.append(self.parent, .{ .id = index, .bytes = padded(len), .produced = true });
        try self.open.put(self.parent, @intFromPtr(pointer), index);
    }

    // An arena block never grows in place: its neighbor is planned too.
    fn resize(ctx: *anyopaque, block: []u8, alignment: Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        if (self.owns(@intFromPtr(block.ptr)) or self.mode == .recording) return false;
        return self.parent.rawResize(block, alignment, new_len, ret_addr);
    }

    fn remap(ctx: *anyopaque, block: []u8, alignment: Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        if (self.owns(@intFromPtr(block.ptr)) or self.mode == .recording) return null;
        return self.parent.rawRemap(block, alignment, new_len, ret_addr);
    }

    fn free(ctx: *anyopaque, block: []u8, alignment: Alignment, ret_addr: usize) void {
        const self: *Arena = @ptrCast(@alignCast(ctx));
        const address = @intFromPtr(block.ptr);
        if (self.owns(address)) {
            platform.sync.lockYielding(&self.lock);
            defer self.lock.unlock();
            const offset = address - @intFromPtr(self.buffer.ptr);
            for (self.live.items, 0..) |live, i| {
                if (live.offset == offset) {
                    _ = self.live.swapRemove(i);
                    break;
                }
            }
            return;
        }
        if (self.mode == .recording) {
            platform.sync.lockYielding(&self.lock);
            defer self.lock.unlock();
            if (self.open.fetchRemove(address)) |entry| {
                self.events.append(self.parent, .{ .id = entry.value, .bytes = 0, .produced = false }) catch {
                    self.mode = .idle;
                };
            }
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
    try std.testing.expectEqual(@as(u64, 0), arena.stats.hits);
    // The result escaped the forward, so it is not planned.
    try std.testing.expect(!arena.owns(@intFromPtr(first.ptr)));

    arena.begin(1);
    const second = try testForward(a, &widths, 3);
    arena.end(true);
    try std.testing.expectEqualSlices(u8, first, second);
    try std.testing.expect(!arena.owns(@intFromPtr(second.ptr)));
    try std.testing.expectEqual(@as(u64, 0), arena.stats.misses - 1);
    try std.testing.expect(arena.stats.hits >= 8);
    // Lifetimes overlap pairwise, so the arena is far smaller than the sum.
    try std.testing.expect(arena.stats.buffer_bytes < arena.stats.planned_bytes / 2);
    try std.testing.expectEqual(@as(usize, 0), arena.live.items.len);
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
    try std.testing.expect(!arena.layouts.contains(7));
}
