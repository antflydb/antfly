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

//! Recorded allocation layouts, shared by the host arena (`arena.zig`) and
//! device arenas (the CUDA backend's).
//!
//! A `Planner` only does bookkeeping over addresses; its owner allocates
//! the buffer it places into. The first forward under a key records every
//! allocation and release; `memory.place` turns their lifetimes into
//! offsets. Later forwards under that key serve the n-th allocation from its
//! planned offset.
//!
//! Replay never trusts the recording. An allocation takes its planned place
//! only if its size and alignment match and the place overlaps nothing that
//! is still live; otherwise the owner allocates it as usual. A forward that
//! allocates in a different order, keeps a tensor past its end, or runs on
//! several threads is therefore still correct, only less well packed.
//! Allocations the recording never released are not planned at all.
//!
//! A planner is not synchronized: its owner serializes calls.

const std = @import("std");
const memory = @import("memory.zig");

const unplaced = std.math.maxInt(u64);

const Slot = struct {
    bytes: usize,
    alignment: usize,
    offset: u64 = unplaced,
    planned: bool = true,
    /// What made the allocation while recording (`Planner.next_tag`).
    tag: []const u8 = "",
};

const Layout = struct {
    slots: []Slot,
    bytes: usize,
    /// The planner's clock when it was last recorded or replayed.
    used: u64 = 0,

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
    /// Allocations in a replayed forward that the owner made instead.
    misses: u64 = 0,
    /// Size of the arena buffer.
    buffer_bytes: u64 = 0,
    /// Bytes the last recorded forward allocated in planned slots.
    planned_bytes: u64 = 0,
};

pub const Planner = struct {
    allocator: std.mem.Allocator,
    /// Every planned offset is a multiple of this.
    slot_alignment: usize,
    stats: Stats = .{},

    layouts: std.AutoHashMapUnmanaged(u64, Layout) = .empty,
    /// The owner's buffer.
    base: u64 = 0,
    capacity: usize = 0,
    live: std.ArrayList(Live) = .empty,

    mode: enum { idle, recording, replaying } = .idle,
    key: u64 = 0,
    // Recording.
    recorded: std.ArrayList(Slot) = .empty,
    events: std.ArrayList(memory.Event) = .empty,
    open: std.AutoHashMapUnmanaged(u64, u32) = .empty,
    // Replaying.
    slots: []const Slot = &.{},
    cursor: usize = 0,
    mismatches: usize = 0,
    /// Record a forward again after a replay that missed any place. A
    /// backend that relaunches recordings needs every place to hit: one
    /// that missed (a split attention's scratch after its KV grew) leaves
    /// each later replay of the layout unrelaunchable.
    relayout_on_miss: bool = false,
    /// Layouts kept at once; recording one more drops the least recently
    /// used. Keys that carry a request's sizes (`PlanCompute.setArenaScope`)
    /// would otherwise accumulate one layout per request.
    max_layouts: usize = 64,
    clock: u64 = 0,
    /// Why the last `place` returned null, for diagnostics.
    last_miss: Miss = .none,
    /// The sizes the replay asked for most recently, by cursor modulo 8.
    requested: [8]usize = @splat(0),

    /// What the owner is allocating for, kept with each recorded slot so a
    /// divergence names the call that recorded it. Static strings only.
    next_tag: []const u8 = "",
    /// The first allocation of this forward that did not take its recorded
    /// place, or null while every one did (`divergence`).
    first_divergence: ?Divergence = null,

    pub const Miss = enum { none, not_replaying, past_recording, other_size, unplanned, overlaps_live, fewer_allocations };

    /// Where a replay first parted from its recording.
    pub const Divergence = struct {
        /// The allocation's index in the forward.
        index: usize,
        why: Miss,
        /// What the replay asked for (0 when it asked for nothing more) and
        /// what the recording made there (0 past its end).
        requested: usize,
        recorded: usize,
        /// The recording's `next_tag` for that allocation, and the replay's.
        recorded_tag: []const u8,
        replay_tag: []const u8,
    };

    fn diverge(self: *Planner, index: usize, why: Miss, requested: usize) void {
        self.last_miss = why;
        if (self.first_divergence != null) return;
        const slot: ?Slot = if (index < self.slots.len) self.slots[index] else null;
        self.first_divergence = .{
            .index = index,
            .why = why,
            .requested = requested,
            .recorded = if (slot) |known| known.bytes else 0,
            .recorded_tag = if (slot) |known| known.tag else "",
            .replay_tag = if (why == .fewer_allocations) "" else self.next_tag,
        };
    }

    pub fn init(allocator: std.mem.Allocator, slot_alignment: usize) Planner {
        std.debug.assert(std.math.isPowerOfTwo(slot_alignment));
        return .{ .allocator = allocator, .slot_alignment = slot_alignment };
    }

    /// The owner frees its buffer itself.
    pub fn deinit(self: *Planner) void {
        var it = self.layouts.valueIterator();
        while (it.next()) |layout| layout.deinit(self.allocator);
        self.layouts.deinit(self.allocator);
        self.live.deinit(self.allocator);
        self.recorded.deinit(self.allocator);
        self.events.deinit(self.allocator);
        self.open.deinit(self.allocator);
        self.* = undefined;
    }

    /// Everything `place` and `release` answer from: the forward, the
    /// buffer, the next allocation and what is live. Two equal states give
    /// the same answers to the same calls.
    pub fn state(self: *const Planner) u64 {
        var hasher = std.hash.Wyhash.init(@backingInt(self.mode));
        hasher.update(std.mem.asBytes(&self.key));
        hasher.update(std.mem.asBytes(&self.base));
        hasher.update(std.mem.asBytes(&self.capacity));
        hasher.update(std.mem.asBytes(&self.cursor));
        hasher.update(std.mem.asBytes(&self.slots.ptr));
        // The live list's order depends on its removal history; its set
        // does not.
        var live: u64 = 0;
        for (self.live.items) |item| live +%= std.hash.Wyhash.hash(0x6c697665, std.mem.asBytes(&item));
        hasher.update(std.mem.asBytes(&live));
        return hasher.final();
    }

    /// A replaying planner's position: what `place` and `release` change.
    pub const Checkpoint = struct {
        cursor: usize,
        mismatches: usize,
        stats: Stats,
        live: []Live,
        first_divergence: ?Divergence,
    };

    pub fn checkpoint(self: *const Planner) !Checkpoint {
        return .{
            .cursor = self.cursor,
            .mismatches = self.mismatches,
            .stats = self.stats,
            .live = try self.allocator.dupe(Live, self.live.items),
            .first_divergence = self.first_divergence,
        };
    }

    /// Go back to `saved`, taken from this planner in the same forward.
    pub fn restore(self: *Planner, saved: Checkpoint) void {
        self.cursor = saved.cursor;
        self.mismatches = saved.mismatches;
        self.stats = saved.stats;
        self.first_divergence = saved.first_divergence;
        // The list held `saved.live` then, so it has room for it now.
        self.live.clearRetainingCapacity();
        self.live.appendSliceAssumeCapacity(saved.live);
        self.drop(saved);
    }

    pub fn drop(self: *Planner, saved: Checkpoint) void {
        self.allocator.free(saved.live);
    }

    pub fn idle(self: *const Planner) bool {
        return self.mode == .idle;
    }

    pub fn recording(self: *const Planner) bool {
        return self.mode == .recording;
    }

    /// Start a forward. Its allocations are recorded, or served from the
    /// layout recorded under `key`. Replay needs a buffer of the layout's
    /// size: `owner.grow(bytes) ?u64` replaces the buffer with one at least
    /// that large and returns its base, or returns null to keep the old one.
    /// It is asked only while nothing in the buffer is live.
    pub fn begin(self: *Planner, key: u64, owner: anytype) void {
        self.key = key;
        self.mode = .idle;
        self.clock += 1;
        self.first_divergence = null;
        if (self.layouts.getPtr(key)) |layout| {
            if (!self.fit(layout.bytes, owner)) return;
            layout.used = self.clock;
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
    pub fn end(self: *Planner, keep: bool) void {
        const mode = self.mode;
        // A finished replay that asked for less than its recording made.
        if (mode == .replaying and keep and self.cursor < self.slots.len) self.diverge(self.cursor, .fewer_allocations, 0);
        self.mode = .idle;
        switch (mode) {
            .idle => {},
            .recording => if (keep) self.plan() catch {},
            // A forward that no longer allocates like its recording gets a
            // fresh one next time; with `relayout_on_miss`, after one miss.
            .replaying => if (self.mismatches != 0 and (self.relayout_on_miss or self.mismatches * 4 > self.slots.len)) {
                if (self.layouts.fetchRemove(self.key)) |entry| entry.value.deinit(self.allocator);
            },
        }
        self.slots = &.{};
    }

    /// For diagnostics: the replay's last eight requests and the recording's
    /// eight slots up to the cursor, oldest first.
    pub fn recentSizes(self: *const Planner, requested: *[8]usize, recorded: *[8]usize) void {
        for (0..8) |back| {
            const position = self.cursor -| (8 - back);
            requested[back] = if (position + 8 >= self.cursor and position < self.cursor) self.requested[position % 8] else 0;
            recorded[back] = if (position < self.slots.len and position < self.cursor) self.slots[position].bytes else 0;
        }
    }

    /// Forget the layout of `key`.
    pub fn forget(self: *Planner, key: u64) void {
        if (self.mode == .replaying and self.key == key) {
            self.mode = .idle;
            self.slots = &.{};
        }
        if (self.layouts.fetchRemove(key)) |entry| entry.value.deinit(self.allocator);
    }

    pub fn hasLayout(self: *const Planner, key: u64) bool {
        return self.layouts.contains(key);
    }

    /// Whether `address` is in the buffer.
    pub fn owns(self: *const Planner, address: u64) bool {
        return self.capacity != 0 and address >= self.base and address - self.base < self.capacity;
    }

    /// Whether the buffer holds live allocations.
    pub fn busy(self: *const Planner) bool {
        return self.live.items.len != 0;
    }

    fn fit(self: *Planner, bytes: usize, owner: anytype) bool {
        if (self.capacity >= bytes) return true;
        if (self.live.items.len != 0) return false;
        self.base = owner.grow(bytes) orelse return false;
        self.capacity = bytes;
        self.stats.buffer_bytes = bytes;
        return true;
    }

    /// The buffer was released by its owner.
    pub fn dropBuffer(self: *Planner) void {
        std.debug.assert(self.live.items.len == 0);
        self.base = 0;
        self.capacity = 0;
        self.stats.buffer_bytes = 0;
    }

    fn padded(self: *const Planner, bytes: usize) !usize {
        return @import("ml").graph.passes.memory.alignedBytes(bytes, self.slot_alignment);
    }

    /// Whether a replayed forward's next allocation is one its recording
    /// kept past the forward's end (`Slot.planned` false: a result the
    /// caller holds into the next forward), at this size. The owner may
    /// then serve it from storage of its own and take the slot with
    /// `skipEscaped`, instead of `place`.
    pub fn nextEscaped(self: *const Planner, len: usize, alignment: usize) ?usize {
        if (self.mode != .replaying or self.cursor >= self.slots.len) return null;
        const slot = self.slots[self.cursor];
        if (slot.planned or slot.bytes != len or slot.alignment != alignment) return null;
        return self.cursor;
    }

    pub fn skipEscaped(self: *Planner) void {
        std.debug.assert(self.mode == .replaying and !self.slots[self.cursor].planned);
        self.requested[self.cursor % 8] = self.slots[self.cursor].bytes;
        self.cursor += 1;
    }

    /// The escaped slots of the layout recorded under `key`: index and
    /// size, for an owner that keeps storage for them.
    pub fn escapedSlots(self: *const Planner, key: u64, out: []EscapedSlot) usize {
        const layout = self.layouts.get(key) orelse return 0;
        var count: usize = 0;
        for (layout.slots, 0..) |slot, index| {
            if (slot.planned) continue;
            if (count == out.len) break;
            out[count] = .{ .index = index, .bytes = slot.bytes };
            count += 1;
        }
        return count;
    }

    pub const EscapedSlot = struct { index: usize, bytes: usize };

    /// Where a replayed forward's next allocation goes, or null for the
    /// owner to allocate it.
    pub fn place(self: *Planner, len: usize, alignment: usize) ?u64 {
        if (self.mode != .replaying) {
            self.last_miss = .not_replaying;
            return null;
        }
        const index = self.cursor;
        self.cursor += 1;
        self.requested[index % 8] = len;
        const slot = if (index < self.slots.len) self.slots[index] else {
            self.mismatches += 1;
            self.stats.misses += 1;
            self.diverge(index, .past_recording, len);
            return null;
        };
        if (slot.bytes != len or slot.alignment != alignment) {
            self.mismatches += 1;
            self.stats.misses += 1;
            self.diverge(index, .other_size, len);
            return null;
        }
        if (self.placeSlot(slot)) |address| return address;
        self.stats.misses += 1;
        self.diverge(index, if (!slot.planned or slot.offset == unplaced or slot.alignment > self.slot_alignment) .unplanned else .overlaps_live, len);
        return null;
    }

    fn placeSlot(self: *Planner, slot: Slot) ?u64 {
        if (!slot.planned or slot.offset == unplaced or slot.alignment > self.slot_alignment) return null;
        const offset: usize = @intCast(slot.offset);
        const bytes = self.padded(slot.bytes) catch return null;
        if (offset + bytes > self.capacity) return null;
        for (self.live.items) |live| {
            if (offset < live.offset + live.bytes and live.offset < offset + bytes) return null;
        }
        self.live.append(self.allocator, .{ .offset = offset, .bytes = bytes }) catch return null;
        self.stats.hits += 1;
        self.stats.hit_bytes += slot.bytes;
        return self.base + offset;
    }

    /// The owner allocated `address` while recording.
    pub fn record(self: *Planner, address: u64, len: usize, alignment: usize) void {
        if (self.mode != .recording) return;
        self.recordOrFail(address, len, alignment) catch {
            // An incomplete recording must not become a layout.
            self.mode = .idle;
        };
    }

    fn recordOrFail(self: *Planner, address: u64, len: usize, alignment: usize) !void {
        const index: u32 = @intCast(self.recorded.items.len);
        try self.recorded.append(self.allocator, .{ .bytes = len, .alignment = alignment, .tag = self.next_tag });
        try self.events.append(self.allocator, .{ .id = index, .bytes = try self.padded(len), .produced = true });
        try self.open.put(self.allocator, address, index);
    }

    /// `address` is being freed. True when it is in the buffer: the place is
    /// free again and the owner must not free it. Otherwise the owner frees
    /// it, and a recording notes the release.
    pub fn release(self: *Planner, address: u64) bool {
        if (self.owns(address)) {
            const offset: usize = @intCast(address - self.base);
            for (self.live.items, 0..) |live, i| {
                if (live.offset == offset) {
                    _ = self.live.swapRemove(i);
                    break;
                }
            }
            return true;
        }
        if (self.mode == .recording) {
            if (self.open.fetchRemove(address)) |entry| {
                self.events.append(self.allocator, .{ .id = entry.value, .bytes = 0, .produced = false }) catch {
                    self.mode = .idle;
                };
            }
        }
        return false;
    }

    /// Turn the recording into a layout.
    fn evictOldest(self: *Planner) void {
        var oldest: ?u64 = null;
        var oldest_used: u64 = std.math.maxInt(u64);
        var it = self.layouts.iterator();
        while (it.next()) |entry| if (entry.value_ptr.used < oldest_used) {
            oldest_used = entry.value_ptr.used;
            oldest = entry.key_ptr.*;
        };
        if (oldest) |key| if (self.layouts.fetchRemove(key)) |entry| entry.value.deinit(self.allocator);
    }

    fn plan(self: *Planner) !void {
        // Whatever is still allocated outlives the forward: leave it to the
        // owner on replay.
        var escaped = self.open.valueIterator();
        while (escaped.next()) |index| self.recorded.items[index.*].planned = false;
        var kept: std.ArrayList(memory.Event) = .empty;
        defer kept.deinit(self.allocator);
        for (self.events.items) |event| {
            if (self.recorded.items[@intCast(event.id)].planned) try kept.append(self.allocator, event);
        }
        var placements: std.ArrayList(memory.Placement) = .empty;
        defer placements.deinit(self.allocator);
        const placed = try memory.place(self.allocator, kept.items, &placements);
        const slots = try self.allocator.dupe(Slot, self.recorded.items);
        errdefer self.allocator.free(slots);
        for (placements.items) |placement| slots[@intCast(placement.id)].offset = placement.offset;
        const bytes = std.math.cast(usize, placed.arena_bytes) orelse return error.OutOfMemory;
        if (!self.layouts.contains(self.key) and self.layouts.count() >= @max(self.max_layouts, 1)) self.evictOldest();
        const entry = try self.layouts.getOrPut(self.allocator, self.key);
        if (entry.found_existing) entry.value_ptr.deinit(self.allocator);
        entry.value_ptr.* = .{ .slots = slots, .bytes = bytes, .used = self.clock };
        self.stats.planned_bytes = placed.total_bytes;
    }
};

const TestOwner = struct {
    base: u64,
    grown: usize = 0,

    fn grow(self: *TestOwner, bytes: usize) ?u64 {
        self.grown = bytes;
        return self.base;
    }
};

test "layout planner places addresses it does not own" {
    var planner = Planner.init(std.testing.allocator, 256);
    defer planner.deinit();
    var owner: TestOwner = .{ .base = 1 << 40 };

    // Recorded with addresses from elsewhere: a chain of activations, each
    // freed once the next exists, and a result that escapes.
    planner.begin(3, &owner);
    const sizes = [_]usize{ 1000, 4096, 4096, 300 };
    var previous: ?u64 = null;
    for (sizes, 0..) |size, i| {
        const address: u64 = 0x1000_0000 + i * 0x10_0000;
        planner.record(address, size, 256);
        if (previous) |p| try std.testing.expect(!planner.release(p));
        previous = address;
    }
    planner.end(true);
    try std.testing.expectEqual(@as(usize, 0), owner.grown);

    planner.begin(3, &owner);
    try std.testing.expect(owner.grown != 0);
    try std.testing.expect(owner.grown < 1024 + 4096 * 3);
    var placed: [sizes.len]?u64 = undefined;
    for (sizes, 0..) |size, i| {
        placed[i] = planner.place(size, 256);
        if (i != 0) if (placed[i - 1]) |p| try std.testing.expect(planner.release(p));
    }
    planner.end(true);
    for (placed[0 .. sizes.len - 1]) |address| {
        try std.testing.expect(address != null);
        try std.testing.expect(planner.owns(address.?));
        try std.testing.expectEqual(@as(u64, 0), (address.? - owner.base) % 256);
    }
    // The result escaped the recording, so the owner allocates it.
    try std.testing.expectEqual(@as(?u64, null), placed[sizes.len - 1]);
    try std.testing.expectEqual(@as(u64, 3), planner.stats.hits);
    try std.testing.expect(!planner.busy());
}

test "layout planner restores a checkpoint taken mid forward" {
    var planner = Planner.init(std.testing.allocator, 256);
    defer planner.deinit();
    var owner: TestOwner = .{ .base = 1 << 40 };

    planner.begin(5, &owner);
    const sizes = [_]usize{ 512, 2048, 2048, 512 };
    var previous: ?u64 = null;
    for (sizes, 0..) |size, i| {
        const address: u64 = 0x2000_0000 + i * 0x10_0000;
        planner.record(address, size, 256);
        if (previous) |p| try std.testing.expect(!planner.release(p));
        previous = address;
    }
    try std.testing.expect(!planner.release(previous.?));
    planner.end(true);

    planner.begin(5, &owner);
    const first = planner.place(sizes[0], 256).?;
    const before = planner.state();
    const saved = try planner.checkpoint();
    const second = planner.place(sizes[1], 256).?;
    try std.testing.expect(planner.release(first));
    try std.testing.expect(planner.state() != before);
    planner.restore(saved);
    try std.testing.expectEqual(before, planner.state());
    // The same calls get the same answers again.
    try std.testing.expectEqual(second, planner.place(sizes[1], 256).?);
    try std.testing.expect(planner.release(first));
    const kept = try planner.checkpoint();
    planner.drop(kept);
    try std.testing.expect(planner.release(second));
    planner.end(true);
    try std.testing.expect(!planner.busy());
}

test "layout planner records a forward again after one missed place when asked to" {
    for ([_]bool{ false, true }) |strict| {
        var planner = Planner.init(std.testing.allocator, 256);
        defer planner.deinit();
        planner.relayout_on_miss = strict;
        var owner: TestOwner = .{ .base = 1 << 40 };
        const sizes = [_]usize{ 1024, 2048, 4096, 1024, 512 };
        planner.begin(5, &owner);
        for (sizes, 0..) |size, i| {
            const address: u64 = 0x2000_0000 + i * 0x10_0000;
            planner.record(address, size, 256);
            try std.testing.expect(!planner.release(address));
        }
        planner.end(true);
        try std.testing.expect(planner.hasLayout(5));
        // One allocation grew (a scratch sized by a longer KV): one miss
        // among five places.
        planner.begin(5, &owner);
        for (sizes, 0..) |size, i| {
            const placed = planner.place(if (i == 2) size * 2 else size, 256);
            if (placed) |address| try std.testing.expect(planner.release(address));
        }
        planner.end(true);
        try std.testing.expectEqual(!strict, planner.hasLayout(5));
    }
}

test "layout planner names the first allocation where a replay parts from its recording" {
    var planner = Planner.init(std.testing.allocator, 256);
    defer planner.deinit();
    var owner: TestOwner = .{ .base = 1 << 40 };
    const sizes = [_]usize{ 1024, 2048, 512, 256, 768 };
    const tags = [_][]const u8{ "matmul", "attention", "norm", "rope", "add" };
    planner.begin(9, &owner);
    for (sizes, tags, 0..) |size, tag, i| {
        planner.next_tag = tag;
        const address: u64 = 0x3000_0000 + i * 0x10_0000;
        planner.record(address, size, 256);
        try std.testing.expect(!planner.release(address));
    }
    planner.end(true);

    // The same allocations: no divergence.
    planner.begin(9, &owner);
    for (sizes) |size| if (planner.place(size, 256)) |address| try std.testing.expect(planner.release(address));
    planner.end(true);
    try std.testing.expectEqual(@as(?Planner.Divergence, null), planner.first_divergence);

    // Attention's scratch sized by a longer live length.
    planner.begin(9, &owner);
    for (sizes, tags, 0..) |size, tag, i| {
        planner.next_tag = tag;
        if (planner.place(if (i == 1) size * 2 else size, 256)) |address| try std.testing.expect(planner.release(address));
    }
    planner.end(true);
    const parted = planner.first_divergence.?;
    try std.testing.expectEqual(@as(usize, 1), parted.index);
    try std.testing.expectEqual(Planner.Miss.other_size, parted.why);
    try std.testing.expectEqual(@as(usize, 4096), parted.requested);
    try std.testing.expectEqual(@as(usize, 2048), parted.recorded);
    try std.testing.expectEqualStrings("attention", parted.recorded_tag);
    try std.testing.expectEqualStrings("attention", parted.replay_tag);
    // relayout_on_miss is off here: one miss in five keeps the layout.
    try std.testing.expect(planner.hasLayout(9));

    // A replay that skips the last allocation (another route without it).
    planner.begin(9, &owner);
    for (sizes[0..4]) |size| if (planner.place(size, 256)) |address| try std.testing.expect(planner.release(address));
    planner.end(true);
    try std.testing.expectEqual(Planner.Miss.fewer_allocations, planner.first_divergence.?.why);
    try std.testing.expectEqual(@as(usize, 4), planner.first_divergence.?.index);
    try std.testing.expectEqualStrings("add", planner.first_divergence.?.recorded_tag);
}
