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
const rm = @import("resource_manager.zig");
const perf = @import("dense_perf_experiments.zig");
const Atomic = std.atomic.Value(u64);
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const KiB = 1024;
const MiB = KiB * KiB;

pub const Domain = enum(u8) {
    construction,
    checkpoint,
    query,

    fn slice(self: Domain) rm.Slice {
        return switch (self) {
            .construction => .dense_apply_working_set,
            .checkpoint => .lsm_compaction_work,
            .query => .dense_search_working_set,
        };
    }
};

const Usage = struct {
    current: Atomic = .init(0),
    peak: Atomic = .init(0),
    acquired: Atomic = .init(0),
    declined: Atomic = .init(0),
    spills: Atomic = .init(0),
};

pub const Snapshot = extern struct {
    current: [3]u64 = @splat(0),
    peak: [3]u64 = @splat(0),
    acquired: [3]u64 = @splat(0),
    declined: [3]u64 = @splat(0),
    spills: [3]u64 = @splat(0),
    pressured: u64 = 0,
    faults: u64 = 0,
    refaults: u64 = 0,
};

pub const Ledger = struct {
    enabled: [3]bool = @splat(false),
    limit: u64 = 0,
    current: Atomic = .init(0),
    usage: [3]Usage = @splat(.{}),
    pressured: std.atomic.Value(bool) = .init(false),
    faults: Atomic = .init(0),
    refaults: Atomic = .init(0),

    pub fn init(hard: u64) Ledger {
        if (builtin.os.tag != .linux) return .{};
        const all = perf.enabled("ANTFLY_EXPERIMENT_PHASE_SCRATCH");
        return .{
            .enabled = .{
                perf.enabledOverride("ANTFLY_EXPERIMENT_CONSTRUCTION_SCRATCH") orelse all,
                perf.enabledOverride("ANTFLY_EXPERIMENT_CHECKPOINT_SCRATCH") orelse all,
                perf.enabledOverride("ANTFLY_EXPERIMENT_QUERY_SCRATCH") orelse all,
            },
            .limit = if (hard == 0) 64 * MiB else @min(128 * MiB, hard / 32),
        };
    }

    pub fn snapshot(self: *const Ledger) Snapshot {
        var out: Snapshot = .{
            .pressured = @intFromBool(self.pressured.load(.monotonic)),
            .faults = self.faults.load(.monotonic),
            .refaults = self.refaults.load(.monotonic),
        };
        for (&self.usage, 0..) |*usage, index| {
            out.current[index] = usage.current.load(.monotonic);
            out.peak[index] = usage.peak.load(.monotonic);
            out.acquired[index] = usage.acquired.load(.monotonic);
            out.declined[index] = usage.declined.load(.monotonic);
            out.spills[index] = usage.spills.load(.monotonic);
        }
        return out;
    }

    fn claim(self: *Ledger, domain: Domain, bytes: usize) bool {
        const high = self.pressured.load(.monotonic);
        // Builders can borrow spare capacity, while a quarter stays available
        // for interactive requests. Under pressure stop growing builder scratch.
        const limit = if (domain == .query) self.limit else if (high) self.limit / 4 else self.limit - self.limit / 4;
        var used = self.current.load(.monotonic);
        while (bytes <= limit -| used) {
            used = self.current.cmpxchgWeak(used, used + bytes, .monotonic, .monotonic) orelse return true;
        }
        return false;
    }
};

/// Caller-specific allocators may enforce quotas or fault injection. Do not
/// route around those layers. Plain arenas can wrap another such layer.
pub fn canRedirect(allocator: Allocator) bool {
    var probe = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    var current = allocator;
    for (0..8) |_| {
        if (builtin.link_libc and current.vtable == std.heap.c_allocator.vtable) return true;
        if (current.vtable == std.heap.page_allocator.vtable) return true;
        if (rm.LinkedAllocationProbe.backingOf(current)) |next| {
            current = next;
            continue;
        }
        if (current.vtable != probe.allocator().vtable) return false;
        const arena: *std.heap.ArenaAllocator = @ptrCast(@alignCast(current.ptr));
        current = arena.child_allocator;
    }
    return false;
}

/// A short-lived non-escaping buffer. Requests and replay partitions get one
/// per scope. Checkpoint serialization can reuse it after each leaf. Any
/// overflow retains the caller's original allocator and admission semantics.
/// Never use this for data installed into a generation or returned to a caller.
pub const Region = struct {
    buffer: std.heap.FixedBufferAllocator = .init(&.{}),
    fallback: Allocator,
    reservation: ?rm.Reservation = null,
    usage: ?*Usage = null,

    pub fn forFilter(manager: ?*rm.ResourceManager, parent: Allocator, req: anytype, resolved: anytype) Region {
        const ordinary: Region = .{ .fallback = parent };
        const m = manager orelse return ordinary;
        const ix = @backingInt(Domain.query);
        if (!m.lifetimes.enabled[ix]) return ordinary;
        if (req.resolved_doc_filter == null and req.filter_query_json.len == 0 and
            req.exclusion_query_json.len == 0 and req.native_key_predicate == null and
            req.filter_doc_ids.len == 0 and req.exclude_doc_ids.len == 0) return ordinary;
        if (!canRedirect(parent)) {
            _ = m.lifetimes.usage[ix].declined.fetchAdd(1, .monotonic);
            return ordinary;
        }
        // An already lowered filter holds an ordinal column and a u64 ID
        // column during translation. Keep the ordinary batch window for
        // range keys. Estimate only from the statement's own selection.
        var rows: usize = 0;
        if (resolved) |filter| {
            rows = (filter.include.estimatedCardinality() orelse 0) +|
                (filter.exclude.estimatedCardinality() orelse 0);
        }
        const bytes = @min(8 * MiB, 512 * KiB +| rows *| (@sizeOf(u32) + @sizeOf(u64)));
        return init(m, .query, parent, bytes);
    }

    pub fn init(manager: ?*rm.ResourceManager, domain: Domain, parent: Allocator, requested: usize) Region {
        const ordinary: Region = .{ .fallback = parent };
        const m = manager orelse return ordinary;
        const ledger = &m.lifetimes;
        const i = @backingInt(domain);
        if (!ledger.enabled[i] or requested == 0) return ordinary;
        const usage = &ledger.usage[i];
        var accepted = false;
        defer if (!accepted) {
            _ = usage.declined.fetchAdd(1, .monotonic);
        };
        const page = std.heap.pageSize();
        // appendReplaySubtree accounts for all four arrays if admission
        // fails. Never grant a partial matrix and undercharge the rest.
        const max: usize = switch (domain) {
            .construction => 40 * MiB,
            .query => 8 * MiB,
            .checkpoint => 2 * MiB,
        };
        if (domain == .construction and requested > max) return ordinary;
        const size = std.mem.alignForward(usize, @min(requested, max), page);
        if (!ledger.claim(domain, size)) return ordinary;
        defer if (!accepted) {
            _ = ledger.current.fetchSub(size, .monotonic);
        };
        var reservation = m.tryReserveOptional(domain.slice(), size) orelse return ordinary;
        const pages = std.heap.page_allocator.alloc(u8, size) catch {
            reservation.release();
            return ordinary;
        };
        accepted = true;
        const current = usage.current.fetchAdd(size, .monotonic) + size;
        _ = usage.peak.fetchMax(current, .monotonic);
        _ = usage.acquired.fetchAdd(1, .monotonic);
        return .{ .buffer = .init(pages), .fallback = parent, .reservation = reservation, .usage = usage };
    }

    pub fn reset(self: *Region) void {
        self.buffer.reset();
    }

    pub fn deinit(self: *Region) void {
        if (self.reservation) |*reservation| {
            const size = self.buffer.buffer.len;
            std.heap.page_allocator.free(self.buffer.buffer);
            _ = self.usage.?.current.fetchSub(size, .monotonic);
            _ = reservation.manager.lifetimes.current.fetchSub(size, .monotonic);
            reservation.release();
        }
        self.* = undefined;
    }

    pub fn allocator(self: *Region) Allocator {
        if (self.usage == null) return self.fallback;
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, n: usize, alignment: Alignment, ra: usize) ?[*]u8 {
        const self: *Region = @ptrCast(@alignCast(ctx));
        if (self.buffer.threadSafeAllocator().rawAlloc(n, alignment, ra)) |p| return p;
        _ = self.usage.?.spills.fetchAdd(1, .monotonic);
        return self.fallback.rawAlloc(n, alignment, ra);
    }

    fn resize(ctx: *anyopaque, buf: []u8, alignment: Alignment, n: usize, ra: usize) bool {
        const self: *Region = @ptrCast(@alignCast(ctx));
        if (self.buffer.ownsPtr(buf.ptr)) return self.buffer.threadSafeAllocator().rawResize(buf, alignment, n, ra);
        return self.fallback.rawResize(buf, alignment, n, ra);
    }

    fn remap(ctx: *anyopaque, buf: []u8, alignment: Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *Region = @ptrCast(@alignCast(ctx));
        if (self.buffer.ownsPtr(buf.ptr)) return self.buffer.threadSafeAllocator().rawRemap(buf, alignment, n, ra);
        return self.fallback.rawRemap(buf, alignment, n, ra);
    }

    fn free(ctx: *anyopaque, buf: []u8, alignment: Alignment, ra: usize) void {
        const self: *Region = @ptrCast(@alignCast(ctx));
        // The ordinal reader releases its keys in reverse order after
        // every batch. Give the top of the buffer back to the next batch.
        if (self.buffer.ownsPtr(buf.ptr)) return self.buffer.threadSafeAllocator().rawFree(buf, alignment, ra);
        self.fallback.rawFree(buf, alignment, ra);
    }
};

test "lifetime scratch reuses ordinal batch buffers while preserving the selection" {
    var manager = rm.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.lifetimes = .{ .enabled = @splat(true), .limit = 4 * MiB };
    var region = Region.init(&manager, .query, std.testing.allocator, 512 * KiB);
    defer region.deinit();
    try std.testing.expect(region.usage != null);
    const a = region.allocator();
    const selection = try a.alloc(u64, 32 * 1024);
    defer a.free(selection);
    @memset(selection, 71);
    // Model repeated readDenseOrdinalMappings calls nested in one filter.
    for (0..128) |batch| {
        const keys = try a.alloc([]const u8, 512);
        defer a.free(keys);
        var prefix = try a.alloc(u8, 16);
        defer a.free(prefix);
        prefix = try a.realloc(prefix, 32);
        const encoded = try a.alloc(u8, 32 * keys.len);
        defer a.free(encoded);
        @memset(encoded, @intCast(batch));
        for (keys, 0..) |*k, idx| k.* = encoded[idx * 32 ..][0..32];
        try std.testing.expectEqual(@as(u8, @intCast(batch)), keys[3][8]);
    }
    for (selection) |value| try std.testing.expectEqual(71, value);
    try std.testing.expectEqual(0, manager.lifetimes.snapshot().spills[2]);
}

test "lifetime scratch admits a full replay matrix and metadata under the shared budget" {
    var manager = rm.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.lifetimes = .{ .enabled = @splat(true), .limit = 64 * MiB };
    var region = Region.init(&manager, .construction, std.testing.allocator, 34 * MiB);
    defer region.deinit();
    const a = region.allocator();
    const matrix = try a.alloc(f32, 8 * 1024 * 1024);
    defer a.free(matrix);
    const descriptors = try a.alloc(u64, 128 * 1024);
    defer a.free(descriptors);
    try std.testing.expectEqual(0, manager.lifetimes.snapshot().spills[0]);
    try std.testing.expectEqual(34 * MiB, manager.lifetimes.current.load(.monotonic));
    var oversized = Region.init(&manager, .construction, std.testing.allocator, 41 * MiB);
    defer oversized.deinit();
    try std.testing.expect(oversized.usage == null);
    try std.testing.expectEqual(1, manager.lifetimes.snapshot().declined[0]);
}

test "lifetime scratch caps concurrent builders, preserves query headroom and returns pages" {
    var manager = rm.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.lifetimes = .{ .enabled = @splat(true), .limit = 4 * std.heap.pageSize() };
    const page = std.heap.pageSize();
    {
        var build = Region.init(&manager, .construction, std.testing.allocator, 3 * page);
        defer build.deinit();
        try std.testing.expect(build.usage != null);
        var denied = Region.init(&manager, .checkpoint, std.testing.allocator, page);
        defer denied.deinit();
        try std.testing.expect(denied.usage == null);
        var query = Region.init(&manager, .query, std.testing.allocator, page);
        defer query.deinit();
        const a = query.allocator();
        const first = try a.alloc(u64, 2);
        const address = @intFromPtr(first.ptr);
        first[0] = 39;
        const spill = try a.realloc(first, page);
        try std.testing.expectEqual(39, spill[0]);
        a.free(spill);
        query.reset();
        const second = try a.alloc(u64, 2);
        try std.testing.expectEqual(address, @intFromPtr(second.ptr));
        a.free(second);
        try std.testing.expectEqual(4 * page, manager.lifetimes.current.load(.monotonic));
    }
    try std.testing.expectEqual(0, manager.lifetimes.current.load(.monotonic));
    const snap = manager.lifetimes.snapshot();
    try std.testing.expectEqual(1, snap.declined[1]);
    try std.testing.expectEqual(1, snap.spills[2]);
    try std.testing.expectEqual(0, manager.snapshot().memory.used_bytes);
}

test "lifetime scratch failure and pressure preserve original allocator" {
    var manager = rm.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.lifetimes = .{ .enabled = @splat(true), .limit = 4 * std.heap.pageSize() };
    manager.lifetimes.pressured.store(true, .monotonic);
    var denied = Region.init(&manager, .construction, std.testing.failing_allocator, 2 * std.heap.pageSize());
    defer denied.deinit();
    try std.testing.expectError(error.OutOfMemory, denied.allocator().alloc(u8, 8));
    try std.testing.expectEqual(0, manager.lifetimes.current.load(.monotonic));
    var query = Region.init(&manager, .query, std.testing.failing_allocator, std.heap.pageSize());
    defer query.deinit();
    try std.testing.expect(query.usage != null);
    try std.testing.expectError(error.OutOfMemory, query.allocator().alloc(u8, 2 * std.heap.pageSize()));
}

const platform = @import("antfly_platform");
const Pressure = platform.process_memory.FileCachePressure;

/// Under an inherited VM cap combine the process's own anonymous usage
/// with its managed budget. Never use unrelated host-wide cache counters.
pub fn withBudget(signal: Pressure, anonymous: u64, soft: u64) ?Pressure {
    if (signal.limit != 0) return signal;
    if (anonymous == 0 or soft == 0) return null;
    var out = signal;
    out.current = anonymous;
    out.limit = soft;
    return out;
}

test "lifetime pressure accepts an inherited limit only with a process budget" {
    var sample: Pressure = .{ .current = 2000, .limit = 0, .major = 1, .refault = 10, .stalled_us = 123 };
    try std.testing.expect(withBudget(sample, 0, 100) == null);
    try std.testing.expect(withBudget(sample, 2048, 0) == null);
    try std.testing.expectEqual(99, withBudget(sample, 99, 100).?.current);
    sample.limit = 2048;
    try std.testing.expectEqual(sample, withBudget(sample, 99, 100).?);
}

/// One maintenance sampler per manager. Ignore long gaps and resets.
/// Requiring both refill activity and time stalled keeps a sequential first
/// read or high occupancy alone from forcing eviction.
pub const Monitor = struct {
    previous: ?Pressure = null,
    at: u64 = 0,
    high: u8 = 0,
    low: u8 = 0,

    pub fn observe(self: *Monitor, ledger: *Ledger, now: u64, value: ?Pressure) void {
        const prev = self.previous;
        const elapsed = now -| self.at;
        self.at = now;
        self.previous = value;
        const sample = value orelse {
            self.clear(ledger);
            return;
        };
        if (prev == null or prev.?.limit != sample.limit or elapsed < std.time.ns_per_s or
            elapsed > 10 * std.time.ns_per_s or sample.major < prev.?.major or
            sample.refault < prev.?.refault or sample.stalled_us < prev.?.stalled_us)
        {
            self.clear(ledger);
            return;
        }
        const major = (sample.major - prev.?.major) *| std.time.ns_per_s / elapsed;
        const refault = (sample.refault - prev.?.refault) *| std.time.ns_per_s / elapsed;
        ledger.faults.store(major, .monotonic);
        ledger.refaults.store(refault, .monotonic);
        const stalled = sample.stalled_us - prev.?.stalled_us;
        if (sample.current >= sample.limit - sample.limit / 10 and
            stalled >= elapsed / std.time.ns_per_us / 100 and (major >= 16 or refault >= 256))
        {
            self.low = 0;
            self.high +|= 1;
            if (self.high >= 2) ledger.pressured.store(true, .monotonic);
        } else {
            self.high = 0;
            self.low +|= 1;
            if (self.low >= 3) ledger.pressured.store(false, .monotonic);
        }
    }

    fn clear(self: *Monitor, ledger: *Ledger) void {
        self.high = 0;
        self.low = 0;
        ledger.pressured.store(false, .monotonic);
        ledger.faults.store(0, .monotonic);
        ledger.refaults.store(0, .monotonic);
    }
};

test "lifetime pressure requires paired sustained signals and tolerates reset" {
    var ledger = Ledger{};
    var monitor = Monitor{};
    const sec = std.time.ns_per_s;
    var sample: Pressure = .{ .current = 970, .limit = 1000, .major = 0, .refault = 5, .stalled_us = 0 };
    monitor.observe(&ledger, sec, sample);
    sample.refault += 500;
    monitor.observe(&ledger, 2 * sec, sample);
    try std.testing.expect(!ledger.pressured.load(.monotonic));
    for (3..5) |i| {
        sample.stalled_us += 20000;
        sample.refault += 500;
        monitor.observe(&ledger, i * sec, sample);
        try std.testing.expectEqual(i == 4, ledger.pressured.load(.monotonic));
    }
    for (5..8) |i| {
        monitor.observe(&ledger, i * sec, sample);
        try std.testing.expectEqual(i < 7, ledger.pressured.load(.monotonic));
    }
    sample.refault = 0;
    monitor.observe(&ledger, 8 * sec, sample);
    try std.testing.expectEqual(0, ledger.snapshot().refaults);
    monitor.observe(&ledger, 9 * sec, null);
    try std.testing.expect(!ledger.pressured.load(.monotonic));
}

test "lifetime scratch unwraps measurement layers without bypassing a custom quota" {
    var count: rm.LinkedAllocationProbe = .{ .backing = std.heap.page_allocator };
    var arena = std.heap.ArenaAllocator.init(count.allocator());
    defer arena.deinit();
    try std.testing.expect(canRedirect(arena.allocator()));
    count.backing = std.testing.failing_allocator;
    try std.testing.expect(!canRedirect(arena.allocator()));
}

test "lifetime scratch captures a previously lowered snapshot filter without bypassing caller admission" {
    var manager = rm.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.lifetimes = .{ .enabled = @splat(true), .limit = 4 * MiB };
    var request: struct {
        resolved_doc_filter: ?bool = null,
        filter_query_json: []const u8 = "",
        exclusion_query_json: []const u8 = "",
        native_key_predicate: ?bool = null,
        filter_doc_ids: []const []const u8 = &.{},
        exclude_doc_ids: []const []const u8 = &.{},
    } = .{};
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    var filter = @import("db/doc_set.zig").ResolvedDocFilter{};
    const scope: ?*const @TypeOf(filter) = &filter;
    var unfiltered = Region.forFilter(&manager, arena.allocator(), &request, scope);
    defer unfiltered.deinit();
    try std.testing.expect(unfiltered.usage == null);
    request.resolved_doc_filter = true;
    var guarded = Region.forFilter(&manager, std.testing.failing_allocator, &request, scope);
    defer guarded.deinit();
    try std.testing.expect(guarded.usage == null);
    var resolved = Region.forFilter(&manager, arena.allocator(), &request, scope);
    defer resolved.deinit();
    try std.testing.expect(resolved.usage != null);
    const ordinals = try std.testing.allocator.alloc(u32, 65536);
    defer std.testing.allocator.free(ordinals);
    filter.include = .{ .ordinals = ordinals };
    var broad = Region.forFilter(&manager, arena.allocator(), &request, scope);
    defer broad.deinit();
    try std.testing.expectEqual(512 * KiB + ordinals.len * 12, broad.buffer.buffer.len);
    const stats = manager.lifetimes.snapshot();
    try std.testing.expectEqual(2, stats.acquired[2]);
    try std.testing.expectEqual(1, stats.declined[2]);
}
