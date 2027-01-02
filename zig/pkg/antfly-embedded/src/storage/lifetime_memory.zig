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
const Atomic = @import("antfly_platform").atomic.Value(u64);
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

pub const Event = enum {
    high_memory,
    high_io,
    low_occupancy,
    no_stall,
    low_faults,
    unavailable,
    transient_scan,
    transient_first,
    reuse,
    ramp_admit,
    trim_busy,
    trim_recent_write,
    trim_replay,
    trim_io,
    trim_paced,
    trim_below,
    trim_budget,
    trim_miss,
    trim_released,
    smaller_window,
};
pub const event_names = std.meta.fieldNames(Event);
pub const events_len = event_names.len;

pub const Snapshot = extern struct {
    events: [events_len]u64 = @splat(0),
    admission_level: u64 = 0,
    current: [3]u64 = @splat(0),
    peak: [3]u64 = @splat(0),
    acquired: [3]u64 = @splat(0),
    declined: [3]u64 = @splat(0),
    spills: [3]u64 = @splat(0),
    pressured: u64 = 0,
    faults: u64 = 0,
    refaults: u64 = 0,
};

// Owned by each heap-allocated cache shard. Avoid multiplying the sketch
// across by-value resource managers on the restore and mutation stacks.
// A collision can affect retention only. Reads always check the full key.
pub const RecentBlocks = struct {
    tags: [64]std.atomic.Value(u32) = @splat(.init(0)),
};

/// Limit how quickly streaming writers can leave clean pages behind. This
/// is an advisory rate, never a reservation of memory. The kernel can evict
/// the pages immediately. Use one counter per output class across all DBs.
/// The counter represents the time at which the charged bytes have drained.
pub const output_burst = 16 * MiB;
const OutputBudget = struct {
    const burst = output_burst;
    const refill = 2 * MiB; // bytes per second
    until_ns: Atomic = .init(0),

    fn take(self: *@This(), now: u64, bytes: usize) bool {
        return self.claim(now, bytes, null) != 0;
    }

    // Optional partial grants use only whole pages of residual credit.
    fn claim(self: *@This(), now: u64, bytes: usize, page: ?usize) usize {
        return self.claimLeaving(now, bytes, page, 0);
    }

    // Both directories draw from one process-wide token bucket. Restrict
    // the earlier writer inside the CAS loop so concurrent checkpoints
    // cannot all spend the same residual allowance.
    fn claimLeaving(self: *@This(), now: u64, bytes: usize, page: ?usize, reserve: usize) usize {
        if (bytes == 0 or bytes > burst) return 0;
        const limit = now +| (@as(u64, burst -| reserve) * std.time.ns_per_s / refill);
        var seen = self.until_ns.load(.monotonic);
        while (true) {
            const start = @max(now, seen);
            const room = limit -| start;
            const grant = if (page) |unit|
                std.mem.alignBackward(usize, @min(bytes, room * refill / std.time.ns_per_s), unit)
            else
                bytes;
            if (grant == 0) return 0;
            const cost = (@as(u64, grant) * std.time.ns_per_s + refill - 1) / refill;
            if (room < cost) return 0;
            seen = self.until_ns.cmpxchgWeak(seen, start + cost, .monotonic, .monotonic) orelse return grant;
        }
    }
};

pub const Output = enum {
    postings,
    tables,
    leveled_tables,
    vector_directory,

    fn budget(self: Output) *OutputBudget {
        return switch (self) {
            .postings, .vector_directory => &output_budgets[0],
            .tables => &output_budgets[1],
            .leveled_tables => &output_budgets[2],
        };
    }
};
var output_budgets: [3]OutputBudget = @splat(.{});

// Flushes can exhaust the general budget just before compaction replaces
// their runs. Only leveled output can draw on the separate reserve. Spend
// any available shared credit first, without charging the same pages twice.
fn claimLeveled(shared: ?*OutputBudget, reserve: *OutputBudget, now: u64, bytes: usize, page: usize) usize {
    if (bytes > output_burst) return 0;
    const common = if (shared) |b| b.claim(now, bytes, page) else 0;
    return common + reserve.claim(now, bytes - common, page);
}

test "lifetime pressure leveled output has bounded credit independent of flushes" {
    try std.testing.expect(Output.leveled_tables.budget() != Output.tables.budget());
    try std.testing.expect(Output.leveled_tables.budget() != Output.postings.budget());
    var shared: OutputBudget = .{};
    var reserve: OutputBudget = .{};
    const t = std.time.ns_per_s;
    try std.testing.expect(shared.take(t, 15 * MiB));
    try std.testing.expectEqual(4 * MiB, claimLeveled(&shared, &reserve, t, 4 * MiB, 4096));
    try std.testing.expect(!shared.take(t, 4096));
    try std.testing.expectEqual(13 * MiB, claimLeveled(&shared, &reserve, t, output_burst, 4096));
    try std.testing.expectEqual(0, claimLeveled(&shared, &reserve, t, 4096, 4096));
    try std.testing.expectEqual(2 * MiB, claimLeveled(null, &reserve, 2 * t, 3 * MiB, 4096));
    try std.testing.expect(shared.take(2 * t, 2 * MiB));
    try std.testing.expectEqual(0, claimLeveled(null, &reserve, 3 * t, output_burst + 4096, 4096));
    try std.testing.expectEqual(0, claimLeveled(null, &reserve, 3 * t, 4095, 4096));
    try std.testing.expectEqual(4096, claimLeveled(null, &reserve, 3 * t, 4097, 4096));
}

test "lifetime pressure posting reserve leaves credit for following vector directories" {
    var budget: OutputBudget = .{};
    const t = std.time.ns_per_s;
    const reserve = output_burst / 2;
    try std.testing.expectEqual(reserve, budget.claimLeaving(t, output_burst, 4096, reserve));
    try std.testing.expectEqual(0, budget.claimLeaving(t, 4096, 4096, reserve));
    try std.testing.expectEqual(6 * MiB, budget.claim(t, 6 * MiB, 4096));
    try std.testing.expectEqual(0, budget.claimLeaving(t, 4096, 4096, reserve));
    try std.testing.expectEqual(2 * MiB, budget.claim(t, reserve, 4096));
    try std.testing.expectEqual(0, budget.claim(t, 4096, 4096));
    try std.testing.expectEqual(0, budget.claimLeaving(t + 4 * t, 4096, 4096, reserve));
    try std.testing.expectEqual(4096, budget.claimLeaving(t + 4 * t + 2 * std.time.ns_per_ms, 8192, 4096, reserve));
}

test "lifetime pressure directory retention uses residual posting credit in whole pages" {
    try std.testing.expect(Output.postings.budget() == Output.vector_directory.budget());
    try std.testing.expect(Output.tables.budget() != Output.vector_directory.budget());
    var budget: OutputBudget = .{};
    const now = std.time.ns_per_s;
    try std.testing.expect(budget.take(now, 15 * MiB));
    try std.testing.expectEqual(MiB, budget.claim(now, 4 * MiB, 4096));
    try std.testing.expectEqual(0, budget.claim(now, 4096, 4096));
    try std.testing.expectEqual(0, budget.claim(now + std.time.ns_per_ms, 4096, 4096));
    try std.testing.expectEqual(4096, budget.claim(now + 2 * std.time.ns_per_ms, 8192, 4096));
    var ledger = Ledger{};
    try std.testing.expectEqual(0, ledger.claimOutput(.vector_directory, 4096));
    ledger.retain_vector_directory = true;
    ledger.pressured.store(true, .release);
    try std.testing.expectEqual(0, ledger.claimOutput(.vector_directory, 4096));
}

test "lifetime pressure output admission declines both writers under pressure" {
    var ledger = Ledger{};
    try std.testing.expectEqual(0, ledger.claimOutput(.tables, 4096));
    try std.testing.expectEqual(0, ledger.claimOutput(.postings, 4096));
    try std.testing.expectEqual(0, ledger.claimOutput(.leveled_tables, 4096));
    ledger.retain_postings = true;
    ledger.retain_tables = true;
    ledger.retain_leveled_tables = true;
    ledger.pressured.store(true, .release);
    try std.testing.expectEqual(0, ledger.claimOutput(.leveled_tables, 4096));
    try std.testing.expectEqual(0, ledger.claimOutput(.tables, 4096));
    try std.testing.expectEqual(0, ledger.claimOutput(.postings, 4096));
}

test "lifetime pressure output admission limits bursts and recovers without timers" {
    var budget: OutputBudget = .{};
    const now = std.time.ns_per_s;
    try std.testing.expect(!budget.take(now, 0));
    try std.testing.expect(!budget.take(now, OutputBudget.burst + 1));
    try std.testing.expect(budget.take(now, 12 * MiB));
    try std.testing.expect(!budget.take(now, 5 * MiB));
    try std.testing.expect(budget.take(now, 4 * MiB));
    try std.testing.expect(!budget.take(now, 1));
    try std.testing.expect(budget.take(2 * now, 2 * MiB));
    try std.testing.expect(!budget.take(now, 1));
    try std.testing.expect(budget.take(60 * now, OutputBudget.burst));
}

pub const Ledger = struct {
    events: [events_len]Atomic = @splat(.init(0)),
    // Only the sampler writes this timestamp. Expiry never mutates a
    // newer decision and never performs I/O on the block lookup path.
    sampled_ns: Atomic = .init(0),
    admission_level: Atomic = .init(0),
    adaptive_blocks: bool = false,
    ingest_cache_guard: bool = false,
    merge_scratch: bool = false,
    retain_postings: bool = false,
    retain_vector_directory: bool = false,
    reserve_vector_directory: bool = false,
    retain_tables: bool = false,
    retain_leveled_tables: bool = false,
    // Only the synthetic observer can opt its counting wrapper into the
    // separate page ledger. Never bypass a quota or failing allocator.
    test_merge_parent: if (builtin.is_test) ?Allocator else void = if (builtin.is_test) null else {},
    flex_windows: bool = false,
    io_signal: bool = false,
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
            .io_signal = perf.enabled("ANTFLY_EXPERIMENT_IO_PRESSURE"),
            .adaptive_blocks = perf.enabled("ANTFLY_EXPERIMENT_TRANSIENT_ADMISSION"),
            .ingest_cache_guard = perf.enabled("ANTFLY_EXPERIMENT_INGEST_CACHE_GUARD"),
            .merge_scratch = perf.enabled("ANTFLY_EXPERIMENT_LSM_MERGE_SCRATCH"),
            .retain_postings = perf.enabled("ANTFLY_EXPERIMENT_RETAIN_POSTING_PAGES"),
            .retain_vector_directory = perf.enabled("ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY"),
            .reserve_vector_directory = perf.enabled("ANTFLY_EXPERIMENT_RESERVE_VECTOR_DIRECTORY"),
            .retain_tables = perf.enabled("ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES"),
            .retain_leveled_tables = perf.enabled("ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES"),
            .flex_windows = perf.enabled("ANTFLY_EXPERIMENT_FLEX_REPLAY"),
            .enabled = .{
                perf.enabledOverride("ANTFLY_EXPERIMENT_CONSTRUCTION_SCRATCH") orelse all,
                perf.enabledOverride("ANTFLY_EXPERIMENT_CHECKPOINT_SCRATCH") orelse all,
                perf.enabledOverride("ANTFLY_EXPERIMENT_QUERY_SCRATCH") orelse all,
            },
            .limit = if (hard == 0) 64 * MiB else @min(128 * MiB, hard / 32),
        };
    }

    const max_gap = 10 * std.time.ns_per_s;

    fn freshAt(self: *const Ledger, now: u64) bool {
        const sample = self.sampled_ns.load(.acquire);
        // An unsampled ledger is neutral. The synthetic pressure fixture
        // can also pin a decision without installing a kernel sampler.
        return sample == 0 or (now >= sample and now - sample <= max_gap);
    }

    pub fn underPressure(self: *const Ledger) bool {
        return self.pressured.load(.monotonic) and self.freshAt(@import("antfly_platform").time.monotonicNs());
    }

    pub fn claimOutput(self: *const Ledger, kind: Output, bytes: usize) usize {
        if (builtin.os.tag != .linux or self.underPressure()) return 0;
        if (!(switch (kind) {
            .postings => self.retain_postings,
            .tables => self.retain_tables,
            .leveled_tables => self.retain_leveled_tables,
            .vector_directory => self.retain_vector_directory,
        })) return 0;
        const now = @import("antfly_platform").time.monotonicNs();
        if (kind == .leveled_tables)
            return claimLeveled(if (self.retain_tables) Output.tables.budget() else null, kind.budget(), now, bytes, std.heap.pageSize());
        // Quantized postings finish first and can otherwise exhaust the
        // burst just before the exact-vector directory is published.
        if (kind == .postings and self.retain_vector_directory and self.reserve_vector_directory)
            return kind.budget().claimLeaving(now, bytes, std.heap.pageSize(), output_burst / 2);
        const unit = if (kind == .vector_directory) std.heap.pageSize() else null;
        return kind.budget().claim(now, bytes, unit);
    }

    pub fn blockAdmissionLevel(self: *const Ledger) u64 {
        const level = self.admission_level.load(.monotonic);
        if (level == 0) return 0;
        return if (self.freshAt(@import("antfly_platform").time.monotonicNs())) level else 0;
    }

    pub fn snapshot(self: *const Ledger) Snapshot {
        return self.snapshotAt(@import("antfly_platform").time.monotonicNs());
    }

    fn snapshotAt(self: *const Ledger, now: u64) Snapshot {
        var out: Snapshot = .{
            .pressured = @intFromBool(self.pressured.load(.monotonic)),
            .faults = self.faults.load(.monotonic),
            .refaults = self.refaults.load(.monotonic),
        };
        for (&self.events, &out.events) |*count, *v| v.* = count.load(.monotonic);
        out.admission_level = self.admission_level.load(.monotonic);
        if (!self.freshAt(now)) {
            out.pressured = 0;
            out.admission_level = 0;
            out.faults = 0;
            out.refaults = 0;
        }
        for (&self.usage, 0..) |*usage, index| {
            out.current[index] = usage.current.load(.monotonic);
            out.peak[index] = usage.peak.load(.monotonic);
            out.acquired[index] = usage.acquired.load(.monotonic);
            out.declined[index] = usage.declined.load(.monotonic);
            out.spills[index] = usage.spills.load(.monotonic);
        }
        return out;
    }

    pub fn observeEvent(self: *Ledger, event: Event) void {
        _ = self.events[@backingInt(event)].fetchAdd(1, .monotonic);
    }

    pub fn skip(self: *Ledger, event: Event) u64 {
        self.observeEvent(event);
        return 0;
    }

    pub fn bypassBlock(self: *Ledger, recent: *RecentBlocks, level: u64, hash: u64, one_pass: bool) bool {
        if (level == 0) return false;
        if (hash >> 62 >= level) {
            self.observeEvent(.ramp_admit);
            return false;
        }
        if (one_pass) {
            self.observeEvent(.transient_scan);
            return true;
        }
        return self.bypassFirstUse(recent, hash);
    }

    pub fn bypassFirstUse(self: *Ledger, recent: *RecentBlocks, hash: u64) bool {
        const tag: u32 = @truncate((hash >> 10) | 1);
        const slot = &recent.tags[@intCast((hash >> 4) % recent.tags.len)];
        if (slot.swap(tag, .monotonic) == tag) {
            self.observeEvent(.reuse);
            return false;
        }
        self.observeEvent(.transient_first);
        return true;
    }

    pub fn builderHeadroom(self: *const Ledger) u64 {
        const limit = if (self.underPressure()) self.limit / 4 else self.limit - self.limit / 4;
        return limit -| self.current.load(.monotonic);
    }

    pub fn replayCapacity(self: *Ledger, maximum: usize, leaf: usize, fixed: usize, row_bytes: usize) usize {
        if (!self.flex_windows or !self.enabled[0] or !self.underPressure() or leaf == 0 or row_bytes == 0) return maximum;
        const available = @min(40 * MiB, self.builderHeadroom());
        const page = std.heap.pageSize();
        const usable = (available - available % page) -| fixed;
        const n: usize = @intCast(@min(maximum, usable / row_bytes));
        if (n == maximum or n / leaf < 2) return maximum;
        self.observeEvent(.smaller_window);
        return n - n % leaf;
    }

    fn claim(self: *Ledger, domain: Domain, bytes: usize) bool {
        const high = self.underPressure();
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
        if (rm.OwnerSlabs.backingOf(current)) |next| {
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
        if (manager == null or !manager.?.lifetimes.enabled[@backingInt(domain)]) return .{ .fallback = parent };
        return acquire(manager.?, domain, parent, requested);
    }

    /// One reservation per merge. Each input keeps a decoded block alive while
    /// the heap advances its peers, so a single shared bump pointer is unsafe.
    pub fn forMerge(manager: ?*rm.ResourceManager, parent: Allocator, streams: usize) Region {
        const ordinary: Region = .{ .fallback = parent };
        const m = manager orelse return ordinary;
        if (!m.lifetimes.merge_scratch or streams == 0) return ordinary;
        if (!canRedirect(parent)) {
            if (!builtin.is_test) return ordinary;
            const observer = m.lifetimes.test_merge_parent orelse return ordinary;
            if (observer.vtable != parent.vtable or observer.ptr != parent.ptr) return ordinary;
        }
        return acquire(m, .checkpoint, parent, streams *| (128 * KiB));
    }

    /// A view borrows the parent's pages and spill counters. It owns no
    /// reservation. The parent must outlive all views and cannot allocate
    /// from or reset the buffer while the views are in use.
    pub fn mergeStream(self: *const Region, index: usize, streams: usize) ?Region {
        if (self.usage == null) return null;
        std.debug.assert(index < streams);
        const stride = self.buffer.buffer.len / streams;
        return .{
            .fallback = self.fallback,
            .buffer = .init(self.buffer.buffer[index * stride ..][0..stride]),
            .usage = self.usage,
        };
    }

    fn acquire(m: *rm.ResourceManager, domain: Domain, parent: Allocator, requested: usize) Region {
        const ordinary: Region = .{ .fallback = parent };
        const ledger = &m.lifetimes;
        const i = @backingInt(domain);
        if (requested == 0) return ordinary;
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
        defer ledger.sampled_ns.store(now, .release);
        const sample = value orelse {
            self.clear(ledger);
            return;
        };
        if (prev == null or prev.?.limit != sample.limit or elapsed < std.time.ns_per_s or
            elapsed > Ledger.max_gap or sample.major < prev.?.major or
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
        const occupied = sample.current >= sample.limit - sample.limit / 10;
        const faults = major >= 16 or refault >= 256;
        const memory = occupied and faults and stalled >= elapsed / std.time.ns_per_us / 100;
        // With a VM-inherited limit, current is only anonymous memory.
        // Require sustained file refaults as well as I/O wait. Initial cold
        // reads and CPU scheduling alone are not cache pressure.
        const io_us = if (prev.?.io_us) |prior| (sample.io_us orelse prior) -| prior else 0;
        const io_wait = ledger.io_signal and io_us >= elapsed / std.time.ns_per_us / 10;
        const busy = sample.current >= sample.limit - sample.limit / 4;
        const io = io_wait and busy and refault >= 256;
        ledger.observeEvent(if (memory) .high_memory else if (io) .high_io else if (!busy) .low_occupancy else if (!faults) .low_faults else .no_stall);
        if (memory or io) {
            self.low = 0;
            self.high +|= 1;
            if (self.high >= 2) {
                ledger.pressured.store(true, .monotonic);
                ledger.admission_level.store(4, .monotonic);
            }
        } else {
            self.high = 0;
            self.low +|= 1;
            if (self.low >= 3) {
                ledger.pressured.store(false, .monotonic);
                // Restore a quarter of ordinary admissions per healthy tick.
                ledger.admission_level.store(ledger.admission_level.load(.monotonic) -| 1, .monotonic);
            }
        }
    }

    fn clear(self: *Monitor, ledger: *Ledger) void {
        self.high = 0;
        self.low = 0;
        ledger.pressured.store(false, .monotonic);
        ledger.admission_level.store(0, .monotonic);
        ledger.observeEvent(.unavailable);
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

test "lifetime pressure counts the first busy interval from zero IO stalls" {
    var ledger = Ledger{ .io_signal = true };
    var monitor = Monitor{};
    var sample: Pressure = .{ .current = 811, .limit = 1000, .major = 0, .refault = 0, .stalled_us = 0 };
    // Neither a missing counter nor a reset can start a high interval.
    for ([_]?u64{ null, 250000, 375000, null, 500000, 0, 125000, 250000 }, 1..) |total, tick| {
        sample.io_us = total;
        sample.refault += 500;
        monitor.observe(&ledger, tick * std.time.ns_per_s, sample);
        try std.testing.expectEqual(tick == 8, ledger.pressured.load(.monotonic));
    }
    try std.testing.expectEqual(3, ledger.events[@backingInt(Event.high_io)].load(.monotonic));
}

test "lifetime pressure requires refaults alongside IO stalls and ramps admission back" {
    const sec = std.time.ns_per_s;
    var ledger = Ledger{};
    var monitor = Monitor{};
    var sample: Pressure = .{ .current = 811, .limit = 1000, .major = 0, .refault = 0, .stalled_us = 0, .io_us = 1 };
    monitor.observe(&ledger, sec, sample);
    for (2..9) |i| {
        sample.io_us.? += 125000;
        if (i != 5) sample.refault += 500;
        if (i == 4) ledger.io_signal = true;
        sample.current = if (i == 6) 600 else 811;
        monitor.observe(&ledger, i * sec, sample);
        try std.testing.expectEqual(i == 8, ledger.pressured.load(.monotonic));
    }
    // Count the isolated spike at tick 4, but activate only on 7 and 8.
    try std.testing.expectEqual(3, ledger.events[@backingInt(Event.high_io)].load(.monotonic));
    for (9..15) |i| {
        monitor.observe(&ledger, i * sec, sample);
        try std.testing.expectEqual(@min(4, 14 - i), ledger.admission_level.load(.monotonic));
    }
    var recent: RecentBlocks = .{};
    try std.testing.expect(!ledger.bypassBlock(&recent, 2, 3 << 62, true));
    try std.testing.expect(ledger.bypassBlock(&recent, 2, 1 << 62, true));
    monitor.observe(&ledger, 15 * sec, null);
    try std.testing.expectEqual(0, ledger.admission_level.load(.monotonic));
}

test "lifetime scratch pressured replay accounts for the full region and keeps complete leaves" {
    var manager = rm.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const ledger = &manager.lifetimes;
    ledger.* = .{ .enabled = @splat(true), .limit = 128 * MiB, .flex_windows = true };
    const maximum = 10752;
    const fixed = 25000 * @sizeOf(usize) + 64;
    const stride = 768 * 4 + 144;
    try std.testing.expectEqual(maximum, ledger.replayCapacity(maximum, 256, fixed, stride));
    ledger.pressured.store(true, .monotonic);
    const n = ledger.replayCapacity(maximum, 256, fixed, stride);
    try std.testing.expect(n >= 512 and n < maximum and n % 256 == 0);
    try std.testing.expect(fixed + n * stride <= ledger.builderHeadroom());
    try std.testing.expect(fixed + (n + 256) * stride > ledger.builderHeadroom());
    var region = Region.init(&manager, .construction, std.testing.allocator, fixed + n * stride);
    defer region.deinit();
    try std.testing.expect(region.usage != null);
    try std.testing.expectEqual(maximum, ledger.replayCapacity(maximum, 256, fixed, stride));
    ledger.flex_windows = false;
    try std.testing.expectEqual(maximum, ledger.replayCapacity(maximum, 256, fixed, stride));
    try std.testing.expectEqual(1, ledger.events[@backingInt(Event.smaller_window)].load(.monotonic));
}

test "lifetime pressure expires without waiting for maintenance to run again" {
    var ledger = Ledger{ .limit = 128 * MiB, .io_signal = true, .adaptive_blocks = true };
    var monitor = Monitor{};
    var sample: Pressure = .{ .current = 950, .limit = 1000, .major = 0, .refault = 0, .stalled_us = 0, .io_us = 1 };
    const sec = std.time.ns_per_s;
    for (1..4) |tick| {
        sample.refault += 512;
        sample.io_us.? += 150000;
        monitor.observe(&ledger, tick * sec, sample);
    }
    const active = ledger.snapshotAt(3 * sec);
    try std.testing.expectEqual(4, active.admission_level);
    try std.testing.expectEqual(1, active.pressured);
    try std.testing.expectEqual(512, active.refaults);
    const later = 3 * sec + Ledger.max_gap + 1;
    const stale = ledger.snapshotAt(later);
    try std.testing.expectEqual(0, stale.admission_level);
    try std.testing.expectEqual(0, stale.pressured);
    try std.testing.expectEqual(0, stale.refaults);
    try std.testing.expectEqual(0, ledger.snapshotAt(2 * sec).admission_level);
    // Exercise the actual cold admission and scratch paths. A timestamp
    // from another monotonic epoch must also fail open.
    ledger.sampled_ns.store(std.math.maxInt(u64), .release);
    try std.testing.expectEqual(0, ledger.blockAdmissionLevel());
    try std.testing.expectEqual(96 * MiB, ledger.builderHeadroom());
    // Re-arm only after two new complete observations.
    for (0..3) |tick| {
        sample.refault += 512;
        sample.io_us.? += 150000;
        const now = later + tick * sec;
        monitor.observe(&ledger, now, sample);
        try std.testing.expectEqual(tick == 2, ledger.snapshotAt(now).pressured != 0);
    }
}
