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

//! Small allocations for one linked Linux storage owner. The context outlives
//! every handle and worker using this allocator. An intrusive free list lets a
//! different worker return an object without waiting for all allocations from
//! an ingestion batch to die. No free list spans slabs. Large and over-aligned
//! requests use the owner's existing allocator, including after remapping.
//! Return a slab as soon as its last object is freed. Retain one empty spare
//! per size class to amortize map/unmap on short temporary requests.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const Self = @This();
pub const ConstructionPool = @import("construction_slab_pool.zig");

// Eight initial sizes at 8-byte intervals, then four evenly spaced
// sizes per power of two. There are at most 24 small and 20 larger
// spare slabs (3.25 MiB per owner). Never reserve a slab until first use.
const class_count = 44;
const small_classes = 24;
const max_size = 32 * 1024;
fn slabSize(index: usize) usize {
    return if (index < small_classes) 32 * 1024 else 128 * 1024;
}
const Class = struct {
    index: usize,
    stride: usize,

    fn of(len: usize, alignment: Alignment) ?Class {
        const a = alignment.toByteUnits();
        if (len > max_size or a > max_size) return null;
        const n = @max(8, std.mem.alignForward(usize, len, a));
        const high = std.math.log2_int_ceil(usize, n);
        const step = @max(8, @as(usize, 1) << @intCast(high - 3));
        const stride = std.mem.alignForward(usize, n, step);
        const idx = if (high <= 6) stride / 8 - 1 else 8 + (high - 7) * 4 + stride / step - 5;
        return .{ .index = idx, .stride = stride };
    }

    fn bytes(self: Class) usize {
        return slabSize(self.index);
    }
};

const Slab = struct {
    prev: ?*Slab = null,
    next: ?*Slab = null,
    free_head: ?*Node = null,
    cursor: usize,
    used: usize = 0,

    const Node = struct { next: ?*Node };
    fn space(s: *Slab, c: Class) bool {
        return s.free_head != null or s.cursor + c.stride <= c.bytes();
    }
};

const Bin = struct {
    mutex: std.atomic.Mutex = .unlocked,
    head: ?*Slab = null,
    spare: ?*Slab = null,

    fn lock(bin: *Bin) void {
        while (!bin.mutex.tryLock()) std.atomic.spinLoopHint();
    }
    fn push(bin: *Bin, slab: *Slab) void {
        slab.prev = null;
        slab.next = bin.head;
        if (bin.head) |first| first.prev = slab;
        bin.head = slab;
    }
    fn unlink(bin: *Bin, slab: *Slab) void {
        if (slab.next) |n| n.prev = slab.prev;
        if (slab.prev) |p| p.next = slab.next else bin.head = slab.next;
        slab.prev = null;
        slab.next = null;
    }
};

pages: Allocator,
fallback: Allocator,
construction: ?*ConstructionPool = null,
// A startup pool admits allocations through the initial synchronization
// barrier only. Its region outlives every worker that may free a survivor.
startup: bool = false,
sealed: std.atomic.Value(bool) = .init(false),
bins: [class_count]Bin = @splat(.{}),
// Count page backing only. It overlaps requested bytes in the linked probe.
committed: std.atomic.Value(usize) = .init(0),
construction_peak: std.atomic.Value(usize) = .init(0),

const vtable: Allocator.VTable = .{ .alloc = alloc, .free = free, .remap = remap, .resize = resize };

pub fn backingOf(a: Allocator) ?Allocator {
    if (a.vtable != &vtable) return null;
    const self: *Self = @ptrCast(@alignCast(a.ptr));
    return self.fallback;
}

pub fn allocator(self: *Self) Allocator {
    return .{ .ptr = self, .vtable = &vtable };
}

/// The automatic construction pool is optional. A tight virtual memory
/// limit must not prevent opening the DB. Explicit allocator modes still
/// propagate configuration and reservation failures to their callers.
pub fn defaultConstruction(physical: ?*const fn () callconv(.c) u8) ?*Self {
    if (!@import("dense_perf_experiments.zig").linuxStorageDefaults()) return null;
    const pages = std.heap.page_allocator;
    const owner = pages.create(Self) catch return null;
    owner.* = .{ .pages = pages, .fallback = std.heap.c_allocator };
    owner.useConstructionPool(ConstructionPool.capacity, physical) catch {
        pages.destroy(owner);
        return null;
    };
    return owner;
}

/// Enable only before the first allocation. An unavailable reservation
/// leaves the caller free to use its ordinary allocator.
pub fn useConstructionPool(self: *Self, bytes: usize, physical: ?*const fn () callconv(.c) u8) !void {
    if (bytes > ConstructionPool.capacity) return error.InvalidPoolSize;
    return self.useScopedPool(bytes, physical, false);
}

pub fn useStoragePool(self: *Self, physical: ?*const fn () callconv(.c) u8) !void {
    return self.useScopedPool(ConstructionPool.storage_capacity, physical, true);
}

/// Configure before publishing the allocator, once per owner. Startup and
/// construction scopes are mutually exclusive.
pub fn useStartupPool(self: *Self, bytes: usize) !void {
    try self.useConstructionPool(bytes, null);
    self.startup = true;
}

/// Stop admitting new allocations without changing the allocator seen by
/// existing objects. A free on another thread still routes by address.
pub fn finishStartup(self: *Self) void {
    std.debug.assert(self.startup);
    self.sealed.store(true, .release);
    self.drainSpares(true);
}

fn useScopedPool(self: *Self, bytes: usize, physical: ?*const fn () callconv(.c) u8, include_storage: bool) !void {
    std.debug.assert(self.construction == null and self.committed.load(.monotonic) == 0);
    const pool = try std.heap.page_allocator.create(ConstructionPool);
    errdefer std.heap.page_allocator.destroy(pool);
    pool.* = try ConstructionPool.init(bytes, physical);
    pool.include_storage = include_storage;
    self.construction = pool;
    self.pages = pool.allocator();
}

fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ra: usize) ?[*]u8 {
    const self: *Self = @ptrCast(@alignCast(ctx));
    if (self.construction) |pool| {
        if (len > max_size or (if (self.startup) self.sealed.load(.acquire) else !pool.eligible()))
            return self.fallback.rawAlloc(len, alignment, ra);
    }
    const c = Class.of(len, alignment) orelse return self.fallback.rawAlloc(len, alignment, ra);
    const bin = &self.bins[c.index];
    bin.lock();
    defer bin.mutex.unlock();
    // Do not refill a class that was drained while this request waited.
    if (self.startup and self.sealed.load(.acquire)) return self.fallback.rawAlloc(len, alignment, ra);
    const slab = bin.head orelse blk: {
        const s = bin.spare orelse create: {
            const raw = self.pages.rawAlloc(c.bytes(), .fromByteUnits(c.bytes()), ra) orelse {
                if (self.construction != null) return self.fallback.rawAlloc(len, alignment, ra);
                return null;
            };
            const prev = self.committed.fetchAdd(c.bytes(), .monotonic);
            if (self.construction != null) _ = self.construction_peak.fetchMax(prev + c.bytes(), .monotonic);
            break :create @as(*Slab, @ptrCast(@alignCast(raw)));
        };
        bin.spare = null;
        // All alignments accepted by this class divide stride.
        s.* = .{ .cursor = std.mem.alignForward(usize, @sizeOf(Slab), @as(usize, 1) << @intCast(@ctz(c.stride))) };
        bin.push(s);
        break :blk s;
    };
    slab.used += 1;
    const p = if (slab.free_head) |node| blk: {
        slab.free_head = node.next;
        break :blk @as([*]u8, @ptrCast(node));
    } else blk: {
        const raw: [*]u8 = @ptrCast(slab);
        const addr = raw + slab.cursor;
        slab.cursor += c.stride;
        break :blk addr;
    };
    if (!slab.space(c)) bin.unlink(slab);
    return p;
}
fn changeSize(ctx: *anyopaque, buf: []u8, alignment: Alignment, n: usize, ra: usize, comptime may_move: bool) ?[*]u8 {
    const self: *Self = @ptrCast(@alignCast(ctx));
    if (self.construction) |pool| {
        if (!pool.owns(buf.ptr)) {
            if (may_move) return self.fallback.rawRemap(buf, alignment, n, ra);
            return if (self.fallback.rawResize(buf, alignment, n, ra)) buf.ptr else null;
        }
    }
    const to = Class.of(n, alignment);
    const old = Class.of(buf.len, alignment) orelse {
        // Free routes by size, so a change of owner needs a fresh allocation.
        if (to != null) return null;
        if (may_move) return self.fallback.rawRemap(buf, alignment, n, ra);
        return if (self.fallback.rawResize(buf, alignment, n, ra)) buf.ptr else null;
    };
    return if (to != null and to.?.index == old.index) buf.ptr else null;
}
fn resize(ctx: *anyopaque, buf: []u8, alignment: Alignment, n: usize, ra: usize) bool {
    return changeSize(ctx, buf, alignment, n, ra, false) != null;
}
fn remap(ctx: *anyopaque, buf: []u8, alignment: Alignment, n: usize, ra: usize) ?[*]u8 {
    return changeSize(ctx, buf, alignment, n, ra, true);
}
fn free(ctx: *anyopaque, buf: []u8, alignment: Alignment, ra: usize) void {
    const self: *Self = @ptrCast(@alignCast(ctx));
    if (self.construction) |pool| {
        if (!pool.owns(buf.ptr)) return self.fallback.rawFree(buf, alignment, ra);
    }
    const c = Class.of(buf.len, alignment) orelse return self.fallback.rawFree(buf, alignment, ra);
    const bin = &self.bins[c.index];
    const slab: *Slab = @ptrFromInt(std.mem.alignBackward(usize, @intFromPtr(buf.ptr), c.bytes()));
    bin.lock();
    const full = !slab.space(c);
    slab.used -= 1;
    if (slab.used == 0) {
        if (!full) bin.unlink(slab);
        if (bin.spare == null and !(self.startup and self.sealed.load(.acquire))) {
            bin.spare = slab;
            bin.mutex.unlock();
        } else {
            bin.mutex.unlock();
            const ptr: [*]u8 = @ptrCast(slab);
            // Another bin may claim these pages as soon as rawFree publishes them.
            _ = self.committed.fetchSub(c.bytes(), .monotonic);
            self.pages.rawFree(ptr[0..c.bytes()], .fromByteUnits(c.bytes()), ra);
        }
    } else {
        if (full) bin.push(slab);
        const node: *Slab.Node = @ptrCast(@alignCast(buf.ptr));
        node.* = .{ .next = slab.free_head };
        slab.free_head = node;
        bin.mutex.unlock();
    }
}

/// Avoid blocking an active size class during an optional pressure pass.
/// A spare has no owners and cannot reenter a bin once detached.
pub fn releaseSpares(self: *Self) void {
    self.drainSpares(false);
}

fn drainSpares(self: *Self, comptime wait: bool) void {
    for (&self.bins, 0..) |*bin, i| {
        if (wait) bin.lock() else if (!bin.mutex.tryLock()) continue;
        const unused = bin.spare;
        bin.spare = null;
        bin.mutex.unlock();
        if (unused) |spare| {
            const size = slabSize(i);
            const ptr: [*]u8 = @ptrCast(spare);
            _ = self.committed.fetchSub(size, .monotonic);
            self.pages.rawFree(ptr[0..size], .fromByteUnits(size), @returnAddress());
        }
    }
}

pub fn deinit(self: *Self) void {
    // Join every owner worker before calling this.
    self.releaseSpares();
    if (self.construction) |pool| {
        if (self.committed.load(.acquire) != 0) @panic("construction slabs still in use at owner shutdown");
        pool.deinit();
        std.heap.page_allocator.destroy(pool);
    }
    std.debug.assert(self.committed.load(.monotonic) == 0);
}

test "lifetime scratch default construction pool returns all pages to its owner" {
    if (comptime !@import("builtin").link_libc) return error.SkipZigTest;
    const pool = defaultConstruction(null);
    if (!@import("dense_perf_experiments.zig").linuxStorageDefaults()) {
        return std.testing.expect(pool == null);
    }
    const owner = pool orelse return error.SkipZigTest; // Optional address reservation.
    defer std.heap.page_allocator.destroy(owner);
    defer owner.deinit();
    try std.testing.expect(!owner.construction.?.include_storage);
    try std.testing.expect(!owner.startup);
    const scope = @import("linked_allocation_probe.zig").Probe.enter(.checkpoint);
    defer scope.leave();
    const bytes = try owner.allocator().alloc(u8, 256);
    defer owner.allocator().free(bytes);
    try std.testing.expect(owner.construction.?.owns(bytes.ptr));
}

test "lifetime scratch startup pool drains spares and preserves live ownership after sealing" {
    var owner: Self = .{ .pages = std.heap.page_allocator, .fallback = std.testing.allocator };
    defer owner.deinit();
    try owner.useStartupPool(128 * 1024);
    const a = owner.allocator();
    const pool = owner.construction.?;
    const held = try a.alloc(u8, 64);
    held[0] = 81;
    try std.testing.expect(pool.owns(held.ptr));
    // A 128 KiB slab cannot fit alongside the live 32 KiB slab.
    const spill = try a.alloc(u8, max_size);
    try std.testing.expect(!pool.owns(spill.ptr));
    a.free(try a.alloc(u8, 128));
    try std.testing.expectEqual(64 * 1024, owner.committed.load(.acquire));
    owner.finishStartup();
    try std.testing.expectEqual(32 * 1024, owner.committed.load(.acquire));
    const fresh = try a.alloc(u8, 64);
    defer a.free(fresh);
    try std.testing.expect(!pool.owns(fresh.ptr));
    try std.testing.expectEqual(81, held[0]);
    a.free(spill);
    a.free(held);
    try std.testing.expectEqual(0, owner.committed.load(.acquire));
}

test "lifetime scratch owner slabs respect size, alignment and release" {
    var sizes: [class_count]usize = @splat(0);
    for (1..32769) |n| {
        for (0..16) |b| {
            const a: usize = @as(usize, 1) << @intCast(b);
            const c = Class.of(n, .fromByteUnits(a)).?;
            try std.testing.expect(c.stride % a == 0 and c.stride >= n);
            try std.testing.expect(sizes[c.index] == 0 or c.stride == sizes[c.index]);
            sizes[c.index] = c.stride;
            try std.testing.expectEqual(@as(usize, if (c.index < 24) 32768 else 131072), c.bytes());
        }
    }
    var self: Self = .{ .pages = std.testing.allocator, .fallback = std.testing.allocator };
    defer self.deinit();
    const a = self.allocator();
    var bufs: [501][]u8 = undefined;
    for (&bufs, 0..) |*buf, i| {
        buf.* = try a.alloc(u8, 1 + (i * 629) % 32880);
        @memset(buf.*, @truncate(i));
    }
    for (0..bufs.len) |n| {
        const i = (n * 31) % bufs.len;
        const b = bufs[i];
        try std.testing.expectEqual(@as(u8, @truncate(i)), b[b.len - 1]);
        a.free(b);
    }
}

test "lifetime scratch owner slabs release on cross-thread free and class changes" {
    var self: Self = .{ .pages = std.testing.allocator, .fallback = std.testing.allocator };
    defer self.deinit();
    const a = self.allocator();
    var blocks: [64][]u8 = undefined;
    for (&blocks, 0..) |*block, i| {
        block.* = try a.alloc(u8, if (i % 2 == 0) 4096 else 32768);
        block.*[0] = @intCast(i);
    }
    const Worker = struct {
        fn release(allocator_: Allocator, items: []const []u8) void {
            for (items, 0..) |block, i| {
                std.debug.assert(block[0] == i);
                allocator_.free(block);
            }
        }
    };
    if (!@import("builtin").single_threaded) {
        const thread = std.Thread.spawn(.{}, Worker.release, .{ a, &blocks }) catch |err| {
            Worker.release(a, &blocks);
            return err;
        };
        thread.join();
    } else Worker.release(a, &blocks);
    try std.testing.expect(self.committed.load(.monotonic) > 0);
    self.releaseSpares();
    try std.testing.expectEqual(0, self.committed.load(.monotonic));
    var p = try a.alloc(u8, 129);
    defer a.free(p);
    p[0] = 11;
    self.releaseSpares();
    try std.testing.expect(self.committed.load(.monotonic) > 0);
    p = try a.realloc(p, 150);
    p = try a.realloc(p, 32769);
    p = try a.realloc(p, 31);
    try std.testing.expectEqual(11, p[0]);
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var limited: Self = .{ .pages = failing.allocator(), .fallback = std.testing.allocator };
    defer limited.deinit();
    try std.testing.expectError(error.OutOfMemory, limited.allocator().alloc(u8, 128));
    const outside = try limited.allocator().alloc(u8, max_size + 1);
    limited.allocator().free(outside);
}

test "lifetime scratch owner slabs preserve large remaps without a second allocation" {
    // This fallback can remap but cannot resize. There is room for the
    // grown allocation alone, so allocating and copying would fail.
    const storage = try std.testing.allocator.alloc(u8, max_size * 2);
    defer std.testing.allocator.free(storage);
    var fixed = std.heap.FixedBufferAllocator.init(storage);
    var fallback = fixed.allocator();
    var ops = fallback.vtable.*;
    ops.resize = Allocator.noResize;
    fallback.vtable = &ops;
    var owner: Self = .{ .pages = std.testing.allocator, .fallback = fallback };
    defer owner.deinit();
    const a = owner.allocator();
    var bytes = try a.alloc(u8, max_size + 1);
    defer a.free(bytes);
    bytes[max_size] = 37;
    bytes = try a.realloc(bytes, storage.len);
    try std.testing.expectEqual(37, bytes[max_size]);
    try std.testing.expect(a.remap(bytes, max_size) == null);
    try std.testing.expectEqual(0, owner.committed.load(.monotonic));
}

test "lifetime scratch owner slabs race optional trimming with workers" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    var owner: Self = .{ .pages = std.heap.page_allocator, .fallback = std.testing.allocator };
    defer owner.deinit();
    const Worker = struct {
        fn run(s: *Self, parity: usize) void {
            const a = s.allocator();
            for (0..2000) |i| {
                const bytes = a.alloc(u8, if (i % 3 == 0) 120 else 512) catch @panic("test allocation failed");
                @memset(bytes, @intCast(parity));
                if (i % 31 == 0) s.releaseSpares();
                for (bytes) |byte| if (byte != parity) @panic("lost live allocation");
                a.free(bytes);
            }
        }
    };
    const worker = try std.Thread.spawn(.{}, Worker.run, .{ &owner, 1 });
    Worker.run(&owner, 2);
    worker.join();
    owner.releaseSpares();
    try std.testing.expectEqual(0, owner.committed.load(.monotonic));
}

test "lifetime scratch storage slabs track source and LSM allocations without capturing ordinary query scratch" {
    const Probe = @import("linked_allocation_probe.zig").Probe;
    const Physical = struct {
        var tag: Probe.Origin = .other;
        fn scope() callconv(.c) u8 {
            return @backingInt(tag);
        }
    };
    var owner: Self = .{ .pages = std.heap.page_allocator, .fallback = std.testing.allocator };
    try owner.useScopedPool(128 * 1024, &Physical.scope, true);
    defer owner.deinit();
    const a = owner.allocator();
    const pool = owner.construction.?;
    const ordinary = try a.alloc(u8, 64);
    defer a.free(ordinary);
    try std.testing.expect(!pool.owns(ordinary.ptr));
    for ([_]Probe.Origin{ .source, .lsm_read, .text_replay, .checkpoint, .dense_replay, .ingestion }) |tag| {
        const block = blk: {
            const saved = Probe.enter(tag);
            defer saved.leave();
            break :blk try a.alloc(u8, 64);
        };
        defer a.free(block);
        try std.testing.expect(pool.owns(block.ptr));
    }
    Physical.tag = .lsm_read;
    defer Physical.tag = .other;
    const transferred = try a.alloc(u8, 128);
    try std.testing.expect(pool.owns(transferred.ptr));
    const query = Probe.enter(.query);
    defer query.leave();
    a.free(transferred);
    const scratch = try a.alloc(u8, 128);
    defer a.free(scratch);
    try std.testing.expect(!pool.owns(scratch.ptr));
    owner.releaseSpares();
    try std.testing.expectEqual(0, owner.committed.load(.monotonic));
}

test "construction buffers stay with their original allocator across workers and scopes" {
    const Probe = @import("linked_allocation_probe.zig").Probe;
    var owner: Self = .{ .pages = std.heap.page_allocator, .fallback = std.testing.allocator };
    try owner.useConstructionPool(128 * 1024, null);
    defer owner.deinit();
    const pool = owner.construction.?;
    const a = owner.allocator();
    const scope = Probe.enter(.dense_replay);
    defer scope.leave();
    const built = try a.alloc(u8, 128);
    try std.testing.expect(pool.owns(built.ptr));
    built[0] = 98;
    const scratch = blk: {
        const query = Probe.enter(.query);
        defer query.leave();
        break :blk try a.alloc(u8, 128);
    };
    try std.testing.expect(!pool.owns(scratch.ptr));
    a.free(scratch);
    const Worker = struct {
        fn run(alloc_: Allocator, old: []u8) void {
            const query = Probe.enter(.query);
            defer query.leave();
            const bytes = alloc_.realloc(old, 511) catch @panic("query realloc");
            defer alloc_.free(bytes);
            if (bytes[0] != 98) @panic("lost constructed data");
        }
    };
    if (!@import("builtin").single_threaded) {
        const worker = try std.Thread.spawn(.{}, Worker.run, .{ a, built });
        worker.join();
    } else Worker.run(a, built);
    owner.releaseSpares();
    try std.testing.expectEqual(0, owner.committed.load(.monotonic));
}

test "construction pool respects capacity, alignment and fallback ownership" {
    const Probe = @import("linked_allocation_probe.zig").Probe;
    const Physical = struct {
        fn origin() callconv(.c) u8 {
            return @backingInt(Probe.Origin.checkpoint);
        }
    };
    var owner: Self = .{ .pages = std.heap.page_allocator, .fallback = std.testing.allocator };
    try std.testing.expectError(error.InvalidPoolSize, owner.useConstructionPool(12, null));
    try owner.useConstructionPool(128 * 1024, &Physical.origin);
    defer owner.deinit();
    const a = owner.allocator();
    const pool = owner.construction.?;
    var blocks: [4][]u8 = undefined;
    for (&blocks, 0..) |*block, i| {
        block.* = try a.alignedAlloc(u8, .fromByteUnits(4096), 32768);
        @memset(block.*, @intCast(i));
        try std.testing.expectEqual(i < 3, pool.owns(block.*.ptr));
        try std.testing.expectEqual(0, @intFromPtr(block.*.ptr) % 4096);
    }
    try std.testing.expectEqual(1, pool.misses.load(.monotonic));
    for (blocks[0..3], 0..) |block, i| {
        try std.testing.expectEqual(@as(u8, @intCast(i)), block[0]);
        a.free(@as([]align(4096) u8, @alignCast(block)));
    }
    owner.releaseSpares();
    const reused = try a.alloc(u8, 16);
    defer a.free(reused);
    try std.testing.expect(pool.owns(reused.ptr));
    const fallback = try a.realloc(@as([]align(4096) u8, @alignCast(blocks[3])), 8192);
    defer a.free(fallback);
    try std.testing.expectEqual(@as(u8, 3), fallback[0]);
}

test "construction workers recycle mixed slab sizes without retaining their pages" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    var owner: Self = .{ .pages = std.heap.page_allocator, .fallback = std.heap.page_allocator };
    try owner.useConstructionPool(4 * 1024 * 1024, null);
    defer owner.deinit();
    const Worker = struct {
        fn run(a: Allocator, tag: u8) void {
            const scope = @import("linked_allocation_probe.zig").Probe.enter(.checkpoint);
            defer scope.leave();
            for (0..256) |i| {
                const small = a.alloc(u8, 128 + i % 4 * 32) catch @panic("small allocation");
                defer a.free(small);
                @memset(small, tag);
                const large = a.alloc(u8, 32 * 1024) catch @panic("large allocation");
                defer a.free(large);
                @memset(large, tag);
                if (!std.mem.allEqual(u8, small, tag) or !std.mem.allEqual(u8, large, tag))
                    @panic("overlapping construction buffers");
            }
        }
    };
    {
        var workers: [6]std.Thread = undefined;
        var started: usize = 0;
        defer for (workers[0..started]) |worker| worker.join();
        for (&workers, 1..) |*worker, tag| {
            worker.* = try std.Thread.spawn(.{}, Worker.run, .{ owner.allocator(), @as(u8, @intCast(tag)) });
            started += 1;
        }
    }
    owner.releaseSpares();
    try std.testing.expectEqual(0, owner.committed.load(.monotonic));
    try std.testing.expect(owner.construction_peak.load(.monotonic) >= 128 * 1024);
    try std.testing.expectEqual(0, owner.construction.?.misses.load(.monotonic));
}
