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

//! Run in its own process. These are overlapping views of memory:
//! requested DB bytes, manager charges, libc arenas and process residency.
//! Never sum them. Fixture serialization does not use the DB allocator.
const std = @import("std");
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const Manager = @import("../resource_manager.zig").ResourceManager;
const Cache = @import("../lsm_backend/mod.zig").Cache;
const Probe = @import("../vector_payload_store.zig").Store.ViewProbe;
const Catalog = @import("../vector_block_store.zig").Opened.CatalogProbe;
const types = @import("types.zig");
const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value(usize);
// Optional diagnostic only. Keep the address ledger outside the measured
// allocator so the ordinary cases retain their original allocation shapes.
// Resizing and moving an allocation preserve its original requesting site.
const Census = struct {
    const Owner = ManagerProbe.Origin;
    const ManagerProbe = @import("../resource_manager.zig").LinkedAllocationProbe;
    const Block = struct { site: usize, len: usize, owner: Owner };
    const PageMask = struct { seen: u64 = 0, live: u64 = 0 };
    const Totals = struct { bytes: usize = 0, count: usize = 0 };
    const allocator = std.heap.page_allocator;
    mutex: std.atomic.Mutex = .unlocked,
    items: std.AutoHashMapUnmanaged(usize, Block) = .empty,

    // Diagnostic only. Remember pages intersecting requests up to 32 KiB.
    // After teardown these addresses are only hints about historical use.
    // Never dereference an old pointer or assume the page is still ours.
    history: std.AutoHashMapUnmanaged(usize, PageMask) = .empty,
    const window = 64 * 1024;

    fn observe(self: *Census, address: usize, len: usize) void {
        if (comptime builtin.os.tag != .linux) return;
        if (len == 0 or len > 32 * 1024) return;
        const page = std.heap.pageSize();
        if (page > window or window / page > 64) return;
        self.mark(address, len, page, false);
    }

    // Record all current live spans, including large allocations that may
    // have reused pages touched by a previously freed small allocation.
    fn mark(self: *Census, address: usize, len: usize, page: usize, comptime current: bool) void {
        const last = address + len;
        var cur = address;
        while (cur < last) {
            const start = std.mem.alignBackward(usize, cur, window);
            const end = @min(start + window, last);
            const mask: ?*PageMask = if (current) self.history.getPtr(start) else blk: {
                const slot = self.history.getOrPut(allocator, start) catch @panic("cannot track small pages");
                if (!slot.found_existing) slot.value_ptr.* = .{};
                break :blk slot.value_ptr;
            };
            if (mask) |m| {
                const target = if (current) &m.live else &m.seen;
                for ((cur - start) / page..((end - 1 - start) / page + 1)) |i| {
                    target.* |= @as(u64, 1) << @as(u6, @intCast(i));
                }
            }
            cur = end;
        }
    }

    fn residency(self: *Census, sample: *Sample) void {
        if (comptime builtin.os.tag != .linux) return;
        const page = std.heap.pageSize();
        if (page > window or window / page > 64) return;
        self.lock();
        defer self.mutex.unlock();
        var masks = self.history.valueIterator();
        while (masks.next()) |mask| mask.live = 0;
        var blocks = self.items.iterator();
        while (blocks.next()) |block| self.mark(block.key_ptr.*, block.value_ptr.len, page, true);
        var without_live: usize = 0;
        var seen: usize = 0;
        var resident: usize = 0;
        var unmapped: usize = 0;
        var it = self.history.iterator();
        while (it.next()) |entry| {
            var bits: [64]u8 = undefined;
            const base = entry.key_ptr.*;
            const whole = std.os.linux.mincore(@ptrFromInt(base), window, &bits) == 0;
            for (0..window / page) |i| {
                const bit = @as(u64, 1) << @as(u6, @intCast(i));
                if ((entry.value_ptr.seen & bit) == 0) continue;
                seen += page;
                if (!whole) {
                    const result = std.os.linux.mincore(@ptrFromInt(base + i * page), page, @ptrCast(&bits[i]));
                    if (result != 0) {
                        if (std.os.linux.errno(result) != .NOMEM) return;
                        unmapped += page;
                        continue;
                    }
                }
                if (bits[i] & 1 != 0) {
                    resident += page;
                    if ((entry.value_ptr.live & bit) == 0) without_live += page;
                }
            }
        }
        sample.small_resident_without_live_bytes = without_live;
        sample.small_seen_bytes = seen;
        sample.small_resident_bytes = resident;
        sample.small_unmapped_bytes = unmapped;
    }

    fn lock(self: *Census) void {
        while (!self.mutex.tryLock()) platform.time.yieldNow();
    }

    fn record(self: *Census, ptr: [*]u8, len: usize, site: usize, owner: Owner) void {
        self.observe(@intFromPtr(ptr), len);
        self.items.putNoClobber(allocator, @intFromPtr(ptr), .{ .site = site, .len = len, .owner = owner }) catch
            @panic("out of memory recording benchmark allocations");
    }

    fn remove(self: *Census, address: usize, len: usize) Block {
        const entry = self.items.fetchRemove(address) orelse @panic("untracked benchmark allocation");
        if (entry.value.len != len) @panic("incorrect benchmark allocation size");
        return entry.value;
    }

    // Requested bytes by the scope at first allocation. Resizes and handoff
    // across workers keep that attribution. The ledger itself uses separate
    // pages and belongs only in diagnostic runs, never in timed comparisons.
    fn owners(self: *Census, counter: *Counter, phase: []const u8, cycle: usize) !void {
        var bytes: [ManagerProbe.origins.len]usize = @splat(0);
        var count: [ManagerProbe.origins.len]usize = @splat(0);
        var sizes: [3]usize = @splat(0);
        var by_owner: [ManagerProbe.origins.len][3]usize = @splat(@splat(0));
        {
            self.lock();
            defer self.mutex.unlock();
            var entries = self.items.valueIterator();
            var total: usize = 0;
            while (entries.next()) |b| {
                bytes[@backingInt(b.owner)] += b.len;
                count[@backingInt(b.owner)] += 1;
                const bin: usize = if (b.len <= 32768) 0 else if (b.len <= 1048576) 1 else 2;
                sizes[bin] += b.len;
                by_owner[@backingInt(b.owner)][bin] += b.len;
                total += b.len;
            }
            try std.testing.expectEqual(counter.live.load(.monotonic), total);
            try std.testing.expectEqual(counter.blocks.load(.monotonic), self.items.count());
        }
        std.debug.print("memory_origins {f}\n", .{std.json.fmt(.{
            .cycle = cycle,
            .phase = phase,
            .names = ManagerProbe.origins,
            .bytes = bytes,
            .blocks = count,
            .sizes = sizes,
            .sizes_by_owner = by_owner,
        }, .{})});
    }

    fn report(self: *Census, cycle: usize, counter: *Counter) !void {
        var sites: std.AutoHashMapUnmanaged(usize, Totals) = .empty;
        defer sites.deinit(allocator);
        {
            self.lock();
            defer self.mutex.unlock();
            var blocks = self.items.valueIterator();
            var total: usize = 0;
            while (blocks.next()) |block| {
                const slot = try sites.getOrPut(allocator, block.site);
                if (!slot.found_existing) slot.value_ptr.* = .{};
                slot.value_ptr.bytes += block.len;
                slot.value_ptr.count += 1;
                total += block.len;
            }
            try std.testing.expectEqual(counter.live.load(.monotonic), total);
            try std.testing.expectEqual(counter.blocks.load(.monotonic), self.items.count());
        }
        var it = sites.iterator();
        while (it.next()) |site| {
            std.debug.print("memory_site {{\"cycle\":{d},\"return_address\":{d},\"bytes\":{d},\"count\":{d}}}\n", .{
                cycle, site.key_ptr.*, site.value_ptr.bytes, site.value_ptr.count,
            });
        }
    }
};

// At close there are no live requests left. Sample previously touched
// virtual pages without reading or pinning them. A tag indicates historical
// use, not current ownership. An unmapped address can have been reused.
const PageHistory = struct {
    const Owner = @import("../resource_manager.zig").LinkedAllocationProbe;
    const bins = [_]usize{ 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768 };
    const ways = 4;
    const slots = 32 * 1024;
    const Site = struct {
        lock: std.atomic.Mutex = .unlocked,
        size: usize = 0,
        ra: usize = 0,
        tag: usize = 0,
    };
    words: []Site,
    lost: Atomic = .init(0),

    fn init() !PageHistory {
        if (builtin.os.tag != .linux or @bitSizeOf(usize) < 64) return error.UnsupportedPlatform;
        const words = try std.heap.page_allocator.alloc(Site, slots);
        @memset(words, .{});
        return .{ .words = words };
    }

    fn record(self: *PageHistory, ptr: [*]u8, n: usize, ra: usize) void {
        if (n == 0 or n > 32768) return;
        const page_size = std.heap.pageSize();
        const end = (@intFromPtr(ptr) + n - 1) / page_size;
        for (@intFromPtr(ptr) / page_size..end + 1) |page| {
            // Sample one page in 64. Keep all tags for a sampled page in
            // the same small bucket even if its requesting thread changes.
            const hash = @as(u64, page) *% 0x9e3779b97f4a7c15;
            if (hash >> 58 != 0) continue;
            const bucket: usize = @intCast((hash >> 45) * ways);
            var bin: usize = 0;
            while (n > bins[bin]) bin += 1;
            const tag = page * page_size + @as(usize, @backingInt(Owner.current)) * bins.len + bin;
            for (self.words[bucket..][0..ways]) |*slot| {
                while (!slot.lock.tryLock()) std.atomic.spinLoopHint();
                defer slot.lock.unlock();
                if (slot.tag != 0 and slot.tag / page_size != page) continue;
                slot.tag = tag;
                slot.ra = ra;
                slot.size = n;
                break;
            } else _ = self.lost.fetchAdd(1, .monotonic);
        }
    }

    fn report(self: *PageHistory) void {
        if (comptime builtin.os.tag != .linux) return;
        const page_size = std.heap.pageSize();
        var seen: usize = 0;
        var resident: [Owner.origins.len][bins.len]usize = @splat(@splat(0));
        var sites: std.AutoHashMapUnmanaged([3]usize, usize) = .empty;
        const allocator = std.heap.page_allocator;
        defer sites.deinit(allocator);
        for (self.words) |*slot| {
            const tag = slot.tag;
            if (tag == 0) continue;
            seen += 1;
            const label = tag % page_size;
            var bit: u8 = 0;
            if (std.os.linux.mincore(@ptrFromInt(tag - label), page_size, @ptrCast(&bit)) == 0 and bit & 1 != 0) {
                resident[label / bins.len][label % bins.len] += 1;
                const value = sites.getOrPut(allocator, .{ label / bins.len, slot.size, slot.ra }) catch @panic("out of memory");
                if (!value.found_existing) value.value_ptr.* = 0;
                value.value_ptr.* += 1;
            }
        }
        var it = sites.iterator();
        while (it.next()) |item| if (item.value_ptr.* >= 3) {
            const origin, const size, const address = item.key_ptr.*;
            std.debug.print("memory_history_site {s} {d} {x} {d}\n", .{ Owner.origins[origin], size, address, item.value_ptr.* });
        };
        std.debug.print("memory_history {f}\n", .{std.json.fmt(.{
            .sampled_pages = seen,
            .missed_tags = self.lost.load(.monotonic),
            .bounds = bins,
            .origins = Owner.origins,
            .resident_pages = resident,
        }, .{})});
    }
};

// Fixture-only routing. Preserve the production allocator for the other
// two size classes, including on workers that free a transferred buffer.
const SizeClass = enum {
    small,
    medium,
    large,

    fn of(len: usize) SizeClass {
        if (len <= 32 * 1024) return .small;
        if (len <= 1024 * 1024) return .medium;
        return .large;
    }
};

const Counter = struct {
    history: ?*PageHistory = null,
    census: ?*Census = null,
    backing: Allocator,
    selected: ?SizeClass = null,
    exact_small_bytes: usize = 0,
    selected_allocator: ?Allocator = null,

    pages: ?*Counter = null,
    live: Atomic = .init(0),
    blocks: Atomic = .init(0),
    peak: Atomic = .init(0),

    fn matchesClass(self: *Counter, len: usize) bool {
        if (self.exact_small_bytes != 0) return len == self.exact_small_bytes;
        return self.selected == SizeClass.of(len);
    }

    fn backend(self: *Counter, len: usize) Allocator {
        return if (self.matchesClass(len)) self.selected_allocator.? else self.backing;
    }

    fn crossesClass(self: *Counter, old: usize, new: usize) bool {
        return self.matchesClass(old) != self.matchesClass(new);
    }

    fn allocator(self: *Counter) Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn change(self: *Counter, old: usize, new: usize) void {
        if (new <= old) {
            _ = self.live.fetchSub(old - new, .monotonic);
            return;
        }
        const delta = new - old;
        const used = self.live.fetchAdd(delta, .monotonic) + delta;
        _ = self.peak.fetchMax(used, .monotonic);
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const result = self.backend(len).rawAlloc(len, alignment, ra) orelse return null;
        if (self.census) |ledger| ledger.lock();
        defer if (self.census) |ledger| ledger.mutex.unlock();
        if (self.history) |history| history.record(result, len, ra);
        if (self.census) |ledger| ledger.record(result, len, ra, Census.ManagerProbe.current);
        _ = self.blocks.fetchAdd(1, .monotonic);
        self.change(0, len);
        return result;
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const old = memory.len;
        if (self.census) |ledger| ledger.lock();
        defer if (self.census) |ledger| ledger.mutex.unlock();
        // Force a copy at a backing transition. Length alone must keep
        // identifying the owner on every successful resize or remap.
        if (self.crossesClass(old, len)) return false;
        if (!self.backend(old).rawResize(memory, alignment, len, ra)) return false;
        if (self.history) |history| history.record(memory.ptr, len, ra);
        if (self.census) |ledger| {
            ledger.observe(@intFromPtr(memory.ptr), len);
            ledger.items.getPtr(@intFromPtr(memory.ptr)).?.len = len;
        }
        self.change(old, len);
        return true;
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const old = memory.len;
        if (self.census) |ledger| ledger.lock();
        defer if (self.census) |ledger| ledger.mutex.unlock();
        const address = @intFromPtr(memory.ptr);
        if (self.crossesClass(old, len)) return null;
        const result = self.backend(old).rawRemap(memory, alignment, len, ra) orelse return null;
        if (self.history) |history| history.record(result, len, ra);
        if (self.census) |ledger| {
            const prior = ledger.remove(address, old);
            ledger.record(result, len, prior.site, prior.owner);
        }
        self.change(old, len);
        return result;
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const old = memory.len;
        if (self.census) |ledger| ledger.lock();
        defer if (self.census) |ledger| ledger.mutex.unlock();
        if (self.census) |ledger| _ = ledger.remove(@intFromPtr(memory.ptr), old);
        self.backend(old).rawFree(memory, alignment, ra);
        self.change(old, 0);
        _ = self.blocks.fetchSub(1, .monotonic);
    }
};

const dims = 128;
fn vector(id: usize, cycle: usize) [dims]f32 {
    return normalizedVector(dims, id, cycle);
}

pub fn normalizedVector(comptime width: usize, id: usize, cycle: usize) [width]f32 {
    var prng = std.Random.DefaultPrng.init((@as(u64, cycle) << 32) | id);
    var values: [width]f32 = undefined;
    var norm: f64 = 0;
    for (&values) |*v| {
        v.* = 2 * prng.random().float(f32) - 1;
        norm += @as(f64, v.*) * v.*;
    }
    for (&values) |*v| v.* *= @as(f32, @floatCast(1 / @sqrt(norm)));
    return values;
}

// Four predicates select one of three local positions, two select one of
// two. Each has 10% density overall. The remaining rows are distractors.
const predicates = [_][]const u8{ "cohortalpha", "cohortbravo", "cohortcharlie", "cohortdelta", "cohortecho", "cohortfoxtrot" };
const period = 5120;

// Optional matched-query fixture. A source contributes either two tenant
// views and one distractor, or one tenant view and one distractor. Only
// coordinates are shared. Keys, filter membership and projections differ.
const Layout = enum {
    original,
    matched,
    replicated,

    fn payload(self: Layout, id: usize) usize {
        if (self != .replicated) return id;
        const local = id % period;
        return id - local % (if (local < 3072) @as(usize, 3) else 2);
    }

    fn query(self: Layout, rows: usize, q: usize) usize {
        return rows + if (self == .original) q else q / predicates.len;
    }
};

fn cohort(id: usize) ?usize {
    const local = id % period;
    if (local < 3072) {
        const i = local % 3;
        return if (i == 2) null else 2 * (local / 1536) + i;
    }
    return if (local % 2 == 0) 4 + (local - 3072) / 1024 else null;
}

// Independent exhaustive reference. The query norm is constant. Visit
// rows in ID order and keep earlier rows on equal scores.
const ExactProbe = struct {
    query: [dims]f32,
    scores: [10]f64 = @splat(-std.math.inf(f64)),
    ids: [10]usize = @splat(0),

    fn offer(self: *ExactProbe, id: usize, row: *const [dims]f32, norm: f64) void {
        var dot: f64 = 0;
        for (row, self.query) |x, y| dot += @as(f64, x) * y;
        const score = dot / norm;
        var pos = self.ids.len - 1;
        if (score <= self.scores[pos]) return;
        while (pos > 0 and self.scores[pos - 1] < score) : (pos -= 1) {
            self.scores[pos] = self.scores[pos - 1];
            self.ids[pos] = self.ids[pos - 1];
        }
        self.scores[pos] = score;
        self.ids[pos] = id;
    }
};

// Generate each row once, regardless of the number of held-out queries.
// Only query vectors and ten candidates per query survive the iteration.
fn exhaustive(probes: []ExactProbe, rows: usize, cycle: usize, mixed: bool, layout: Layout) void {
    const stride: usize = if (mixed) predicates.len else 1;
    for (0..rows) |id| {
        var q = if (mixed) cohort(id) orelse continue else @as(usize, 0);
        const row = vector(layout.payload(id), cycle);
        var squared: f64 = 0;
        for (row) |x| squared += @as(f64, x) * x;
        const norm = @sqrt(squared);
        while (q < probes.len) : (q += stride) probes[q].offer(id, &row, norm);
    }
}

fn exactTopTen(rows: usize, cycle: usize, query_id: usize) [10]usize {
    var probes = [_]ExactProbe{.{ .query = vector(query_id, cycle) }};
    exhaustive(&probes, rows, cycle, false, .original);
    return probes[0].ids;
}

test "ordinal transition recall agrees with individual searches for every cohort" {
    var probes: [2 * predicates.len]ExactProbe = undefined;
    for ([_]bool{ false, true }) |mixed| {
        for (&probes, 0..) |*p, q| p.* = .{ .query = vector(period + q, 7) };
        exhaustive(&probes, period, 7, mixed, .original);
        for (&probes, 0..) |*p, q| {
            var single = ExactProbe{ .query = p.query };
            for (0..period) |id| {
                if (mixed and cohort(id) != q % predicates.len) continue;
                const row = vector(id, 7);
                var squared: f64 = 0;
                for (row) |x| squared += @as(f64, x) * x;
                single.offer(id, &row, @sqrt(squared));
            }
            try std.testing.expectEqualSlices(usize, &single.ids, &p.ids);
        }
    }
}

// Only bind mallinfo2 where the target libc exports it. Its arena
// reservation includes the free list. Large mmaps are a separate total.
const have_mallinfo = builtin.os.tag == .linux and builtin.link_libc and builtin.abi.isGnu() and std.c.versionCheck(.{ .major = 2, .minor = 33, .patch = 0 });
const Glibc = if (have_mallinfo) struct {
    const Info = extern struct {
        arena: usize,
        ordblks: usize,
        smblks: usize,
        hblks: usize,
        hblkhd: usize,
        usmblks: usize,
        fsmblks: usize,
        uordblks: usize,
        fordblks: usize,
        keepcost: usize,
    };
    extern "c" fn mallinfo2() Info;
} else struct {};

const WalNode = @import("../vector_wal_view.zig").Node;

fn countNodes(root: ?*const WalNode) usize {
    const node = root orelse return 0;
    return 1 + countNodes(node.left) + countNodes(node.right);
}

const Sample = struct {
    phase: []const u8,
    cycle: usize,
    live: usize = 0,
    blocks: usize = 0,
    peak: usize = 0,
    resident: u64 = 0,
    anon: ?u64 = null,
    footprint: ?u64 = null,
    class_peak_bytes: ?usize = null,
    backing_bytes: ?usize = null,
    small_seen_bytes: ?usize = null,
    small_resident_without_live_bytes: ?usize = null,
    small_resident_bytes: ?usize = null,
    small_unmapped_bytes: ?usize = null,
    ordinal_forward: u64 = 0,
    ordinal_reverse: u64 = 0,
    ordinal_bypasses: u64 = 0,
    capture_blocks: [3]u64 = @splat(0),
    hot_posting: u64 = 0,
    idle_workspace: u64 = 0,
    cached_data_blocks: u64 = 0,
    scratch_current: [3]u64 = @splat(0),
    scratch_peak: [3]u64 = @splat(0),
    scratch_admitted: [3]u64 = @splat(0),
    scratch_denied: [3]u64 = @splat(0),
    scratch_overflow: [3]u64 = @splat(0),
    requested_by_budget: u64 = 0,
    superseded: u64 = 0,
    serving_wal_chunks: u64 = 0,
    serving_wal_nodes: u64 = 0,
    serving_wal_replay: u64 = 0,
    serving_wal_pool: u64 = 0,
    serving_wal_pooled_nodes: u64 = 0,
    serving_wal_retained: u64 = 0,
    malloc_used: ?u64 = null,
    malloc_reserved: ?u64 = null,
    views: usize = 0,
    references: usize = 0,
    catalogs: usize = 0,
    catalog_refs: usize = 0,
    retired: usize = 0,
    charged: u64 = 0,
    cache: u64 = 0,
    hbc: u64 = 0,
    ann_wal_nodes: ?usize = null,
    ann_wal_node_bytes: ?usize = null,
    ann_wal_bytes: ?u64 = null,
    ann_checkpoint_through: ?u64 = null,
    source_heap: ?u64 = null,
    source_wal: ?u64 = null,
    payloads: ?u64 = null,
    source_sessions: ?u64 = null,
    collection_deferrals: ?u64 = null,
    collection_mark_rows: ?u64 = null,
    collection_bytes_written: ?u64 = null,
    collections: ?u64 = null,
    obsolete: ?u64 = null,
    lsm_memory: u64 = 0,
    lsm_wal: u64 = 0,
    text_heap: u64 = 0,
    text_mapped: u64 = 0,
    text_segments: u64 = 0,
    reclaimed: u64 = 0,
    read_trim_bytes: u64 = 0,
    replay_trim_armed: bool = false,
    cache_soft: u64 = 0,
    smaller_windows: u64 = 0,
    transient_scan: u64 = 0,
    transient_first: u64 = 0,
    admitted_second: u64 = 0,
    trim_pending: bool = false,
    search_us: ?u64 = null,
    search_route: ?[]const u8 = null,
    self_rank: ?usize = null,
    ordered_rows: ?[10]?usize = null,

    fn emit(self: *Sample, c: *Counter) !void {
        if (c.pages) |pages| {
            self.backing_bytes = pages.live.load(.monotonic);
            if (c.selected != null) self.class_peak_bytes = pages.peak.load(.monotonic);
        }
        self.superseded = @import("../hbc_adapter.zig").postingMemory()[3];
        self.capture_blocks = @import("../hbc_adapter.zig").captureBlockStatsForTest();
        self.hot_posting = @import("../hbc_adapter.zig").hotPostingBytes();
        self.idle_workspace = @import("../hbc_adapter.zig").retainedWorkspaceBytes();
        self.live = c.live.load(.monotonic);
        self.blocks = c.blocks.load(.monotonic);
        self.peak = c.peak.load(.monotonic);
        self.catalogs = Catalog.catalogs.load(.monotonic);
        self.catalog_refs = Catalog.references.load(.monotonic);
        self.views = Probe.views.load(.monotonic);
        self.references = Probe.references.load(.monotonic);
        self.retired = Probe.retired.load(.monotonic);
        const proc = platform.process_memory.snapshot();
        self.resident = proc.resident_bytes;
        if (proc.available and builtin.os.tag == .linux) self.anon = proc.anonymous_bytes;
        if (proc.available and builtin.os.tag == .macos) self.footprint = proc.footprint_bytes;
        if (proc.malloc_available) {
            self.malloc_used = proc.malloc_allocated_bytes;
            self.malloc_reserved = proc.malloc_zone_bytes;
        }
        if (comptime have_mallinfo) {
            const info = Glibc.mallinfo2();
            self.malloc_used = info.uordblks + info.hblkhd;
            self.malloc_reserved = info.arena + info.hblkhd;
        }
        if (c.census) |ledger| {
            if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_ORIGINS")) try ledger.owners(c, self.phase, self.cycle);
            if (std.mem.eql(u8, self.phase, "closed") or std.mem.eql(u8, self.phase, "idle") or std.mem.startsWith(u8, self.phase, "fixed_")) ledger.residency(self);
        }
        var buf: [6144]u8 = undefined;
        std.debug.print("memory_cycle {s}\n", .{try std.fmt.bufPrint(&buf, "{f}", .{std.json.fmt(self.*, .{})})});
    }
};

const OrdinalWork = struct {
    positions: u64 = 0,
    hits: u64 = 0,
    windows: u64 = 0,
    ranges: u64 = 0,
    resolution_ns: u64 = 0,
    hbc_ns: u64 = 0,
    leaf_lookup_ns: u64 = 0,
    leaf_score_ns: u64 = 0,
    leaves: u64 = 0,
    reranked: u64 = 0,
    rerank_ns: u64 = 0,
    artifact_ns: u64 = 0,
    // Nested profile counters. Compare phases independently, never sum
    // constraints and their ordinal or filtered-document subphases.
    constraint_ns: u64 = 0,
    constraint_docs_ns: u64 = 0,
    constraint_keys_ns: u64 = 0,
    result_keys_ns: u64 = 0,
    projection_ns: u64 = 0,
    request_ns: u64 = 0,
    admission_ns: u64 = 0,
    prepare_ns: u64 = 0,
    search_ns: u64 = 0,
    hydration_ordinals_ns: u64 = 0,
    postprocess_ns: u64 = 0,
    finalize_ns: u64 = 0,
    request_arena_bytes: u64 = 0,
};

const Search = struct {
    work: OrdinalWork = .{},
    us: u64,
    route: []const u8,
    scores: [10]?f32 = @splat(null),
    rank: usize = 0,
    rows: [10]?usize = @splat(null),
};

// Compare a real allocator release with a placebo at exactly the same
// point in a fixed sequence of reads. This is a benchmark-only operation.
const Transition = struct {
    reference: []Search,
    mixed: bool,
    layout: Layout = .original,

    // Device counters cover the entire container. Process counters include
    // the storage workers. Neither attributes a read to one query or thread.
    const Device = @import("../benchmark_device_io.zig").Device;
    const Interval = struct {
        started: u64,
        start_unix_ns: u64,
        disk: ?platform.process_memory.DiskBytes,
        device: ?Device,

        fn start() !Interval {
            const device = if (builtin.os.tag == .linux and builtin.link_libc)
                if (platform.env.getenv("ANTFLY_BENCH_DENSE_IO_DEVICE")) |dev|
                    try Device.baselineFile(std.testing.io, "/sys/fs/cgroup/io.stat", dev)
                else
                    null
            else
                null;
            return .{
                .started = platform.time.monotonicNs(),
                .start_unix_ns = platform.time.realtimeNs(),
                .disk = platform.process_memory.processDiskBytes(),
                .device = device,
            };
        }

        fn finish(self: Interval, name: []const u8) !void {
            try self.report("memory_interval", name);
        }

        fn report(self: Interval, comptime marker: []const u8, name: []const u8) !void {
            const elapsed = platform.time.monotonicNs() - self.started;
            const end_unix_ns = platform.time.realtimeNs();
            const disk = platform.process_memory.processDiskBytes();
            const measured = self.disk != null and disk != null;
            if (measured and (disk.?.read < self.disk.?.read or disk.?.written < self.disk.?.written))
                return error.ProcessDiskCountersReset;
            const device = if (self.device) |prior| blk: {
                const current = try Device.sample() orelse return error.MissingBenchmarkDevice;
                break :blk try current.difference(prior);
            } else null;
            std.debug.print(marker ++ " {f}\n", .{std.json.fmt(.{
                .phase = name,
                .start_unix_ns = self.start_unix_ns,
                .end_unix_ns = end_unix_ns,
                .duration_ns = elapsed,
                .process_read_bytes = if (measured) disk.?.read - self.disk.?.read else null,
                .process_written_bytes = if (measured) disk.?.written - self.disk.?.written else null,
                .device = device,
            }, .{})});
        }
    };

    fn begin(self: Transition) !?Interval {
        return if (self.reference.len > 0) try Interval.start() else null;
    }

    fn quality(self: Transition, rows: usize, seed: usize) !void {
        if (self.reference.len == 0) return;
        const probes = try std.heap.page_allocator.alloc(ExactProbe, self.reference.len);
        defer std.heap.page_allocator.free(probes);
        for (probes, 0..) |*p, q| p.* = .{ .query = vector(self.layout.query(rows, q), seed) };
        exhaustive(probes, rows, seed, self.mixed, self.layout);
        var matches: usize = 0;
        for (self.reference, probes) |result, *probe| {
            for (result.rows, 0..) |maybe_id, rank| {
                const id = maybe_id orelse return error.IncompleteDenseFixtureHits;
                if (id >= rows or std.mem.indexOfScalar(?usize, result.rows[0..rank], id) != null)
                    return error.InvalidDenseFixtureHit;
                if (std.mem.indexOfScalar(usize, &probe.ids, id) != null) matches += 1;
            }
        }
        std.debug.print("memory_transition_truth {f}\n", .{std.json.fmt(.{
            .queries = self.reference.len,
            .matches = matches,
            .total = self.reference.len * 10,
        }, .{})});
    }

    fn pass(self: Transition, fixture: Fixture, db: anytype, cycle: usize, phase: enum { indexed, idle, intervention, reopened, warm }) !void {
        if (self.reference.len == 0) return;
        // A fresh manager on reopen must keep the same experimental policy.
        try std.testing.expectEqual(platform.env.getenvBool("ANTFLY_BENCH_MEMORY_WAL_POOL"), fixture.manager.serving_wal.pool_enabled);
        if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_PRESSURED")) {
            try std.testing.expectEqual(8 * 1024 * 1024, fixture.manager.lifetimes.limit);
        }
        // Do not print between timed searches. Keep the expected results
        // in canonical query order even when reversing each six-filter wave.
        const details = if (self.layout != .original) try std.heap.page_allocator.alloc(OrdinalWork, self.reference.len) else null;
        defer if (details) |slice| std.heap.page_allocator.free(slice);
        const start = platform.process_memory.snapshot();
        const io = platform.process_memory.processDiskBytes();
        const faults = if (builtin.os.tag == .linux) std.posix.getrusage(std.posix.rusage.SELF) else {};
        var times: [512]u64 = undefined;
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        var work: OrdinalWork = .{};
        const primary = if (self.mixed) db.core.primary_store_owner.lsmBackend() else null;
        const before = if (primary) |lsm| lsm.snapshotReadStats() else null;
        const window = try Interval.start();
        for (0..self.reference.len) |turn| {
            const q = if (fixture.reverse)
                turn / predicates.len * predicates.len + (predicates.len - 1 - turn % predicates.len)
            else
                turn;
            const ref = &self.reference[q];
            const result = try fixture.runQuery(db, cycle, fixture.rows + q, 0.50) orelse return error.NoDenseFixtureHits;
            if (phase == .indexed) {
                ref.* = result;
            } else {
                try std.testing.expectEqualDeep(ref.rows, result.rows);
                try std.testing.expectEqualDeep(ref.scores, result.scores);
            }
            if (details) |slice| slice[q] = result.work;
            times[q] = result.us;
            if (self.mixed) {
                try std.testing.expectEqual(fixture.rows / 10, result.work.positions);
                try std.testing.expect(result.work.hits + result.work.ranges <= result.work.positions);
                inline for (@typeInfo(OrdinalWork).@"struct".field_names) |field|
                    @field(work, field) += @field(result.work, field);
            }
        }
        // Each rank and score must match before producing a digest in
        // canonical order, independent of the measured execution order.
        for (self.reference) |ref| {
            for (ref.rows) |row| {
                var buf: [8]u8 = undefined;
                std.mem.writeInt(u64, &buf, row orelse return error.IncompleteDenseFixtureHits, .little);
                digest.update(&buf);
            }
        }
        try window.finish(@tagName(phase));
        const n = self.reference.len;
        const first = times[if (fixture.reverse) predicates.len - 1 else 0];
        const end_faults = if (builtin.os.tag == .linux) std.posix.getrusage(std.posix.rusage.SELF) else {};
        const end_io = platform.process_memory.processDiskBytes();
        const end = platform.process_memory.snapshot();
        if (details) |slice| {
            for (slice, 0..) |item, q| {
                std.debug.print("memory_layout {f}\n", .{std.json.fmt(.{
                    .phase = @tagName(phase),
                    .layout = @tagName(self.layout),
                    .cursor = fixture.manager.ordinal_interleaved,
                    .reverse = fixture.reverse,
                    .query = q,
                    .us = times[q],
                    .work = item,
                }, .{})});
            }
        }
        std.mem.sort(u64, times[0..n], {}, std.sort.asc(u64));
        const ordered = std.fmt.bytesToHex(digest.finalResult(), .lower);
        if (self.mixed) std.debug.print("memory_filtered {f}\n", .{std.json.fmt(.{
            .phase = @tagName(phase),
            .work = work,
            // Whole backend totals over the interval, including concurrent work.
            .primary = if (primary) |lsm| blk: {
                const after = lsm.snapshotReadStats();
                break :blk .{
                    .loads = after.table_block_loads -| before.?.table_block_loads,
                    .bytes = after.table_block_bytes -| before.?.table_block_bytes,
                    .decodes = after.table_index_decodes -| before.?.table_index_decodes,
                    .hits = after.shared_block_cache_hits -| before.?.shared_block_cache_hits,
                    .misses = after.shared_block_cache_misses -| before.?.shared_block_cache_misses,
                };
            } else null,
        }, .{})});
        std.debug.print("memory_transition {f}\n", .{std.json.fmt(.{
            .phase = @tagName(phase),
            .queries = n,
            .ordered = @as([]const u8, &ordered),
            .first_us = first,
            .p50_us = times[(n - 1) / 2],
            .p95_us = times[(95 * n - 1) / 100],
            .p99_us = times[(99 * n - 1) / 100],
            .anon_before = if (start.available and builtin.os.tag == .linux) start.anonymous_bytes else null,
            .anon_after = if (end.available and builtin.os.tag == .linux) end.anonymous_bytes else null,
            .read_bytes = if (io != null and end_io != null) end_io.?.read -| io.?.read else null,
            .major_faults = if (builtin.os.tag == .linux) end_faults.majflt - faults.majflt else null,
            .minor_faults = if (builtin.os.tag == .linux) end_faults.minflt - faults.minflt else null,
        }, .{})});
    }
};

const Fixture = struct {
    const SearchMode = enum { unfiltered, filtered, filtered_hbc };

    counter: *Counter,
    manager: *Manager,
    cache: *Cache,
    rows: usize,
    seed_offset: usize,
    dense: bool,
    text: bool,
    search_mode: SearchMode,
    mixed: bool,
    layout: Layout = .original,
    reverse: bool = false,

    fn sample(self: Fixture, db: anytype, cycle: usize, phase: []const u8, search: ?Search) !void {
        const text_stats = db.snapshotTextMemoryAttributionStats();
        const source = db.sourceVectorStats() catch null;
        const Event = @import("../resource_manager.zig").Lifetime.Event;
        const stats = self.manager.snapshot();
        var point: Sample = .{
            .scratch_current = stats.lifetime.current,
            .scratch_peak = stats.lifetime.peak,
            .scratch_admitted = stats.lifetime.acquired,
            .scratch_denied = stats.lifetime.declined,
            .scratch_overflow = stats.lifetime.spills,
            .ordinal_forward = stats.ordinal_forward,
            .ordinal_reverse = stats.ordinal_reverse,
            .ordinal_bypasses = stats.ordinal_bypasses,
            .serving_wal_chunks = stats.serving_wal.chunks,
            .serving_wal_nodes = stats.serving_wal.nodes,
            .serving_wal_replay = stats.serving_wal.replay,
            .serving_wal_pool = stats.serving_wal.pool,
            .serving_wal_pooled_nodes = stats.serving_wal.pooled_nodes,
            .serving_wal_retained = stats.serving_wal.retained(),
            .cycle = cycle,
            .phase = phase,
            .charged = stats.memory.used_bytes,
            .cache = self.cache.currentBytes(),
            .cached_data_blocks = self.cache.snapshotStats().data_block_used_bytes,
            .hbc = self.manager.sliceStats(.hbc_node_metadata_cache).used_bytes,
            .source_heap = if (source) |src| src.heap_bytes else null,
            .source_wal = if (source) |src| src.active_wal_bytes else null,
            .payloads = if (source) |src| src.retained_payloads else null,
            .source_sessions = if (source) |src| src.active_sessions else null,
            .collection_deferrals = if (source) |src| src.collection_deferrals else null,
            .collection_mark_rows = if (source) |src| src.collection_mark_rows else null,
            .collection_bytes_written = if (source) |src| src.collection_bytes_written else null,
            .collections = if (source) |src| src.collections else null,
            .obsolete = if (source) |src| src.obsolete_payload_debt_bytes else null,
            .lsm_memory = self.manager.sliceStats(.lsm_in_memory_state).used_bytes,
            .lsm_wal = self.manager.sliceStats(.lsm_wal_retention).used_bytes,
            .text_heap = text_stats.text_heap_segment_bytes,
            .text_mapped = text_stats.text_mmap_segment_bytes,
            .text_segments = text_stats.text_segments,
            .reclaimed = stats.reclaimed_bytes,
            .read_trim_bytes = stats.read_trim_bytes,
            .replay_trim_armed = self.manager.replay_trim_epoch.load(.acquire) != 0,
            .cache_soft = self.manager.sliceStats(.lsm_block_table_cache).soft_limit_bytes,
            .smaller_windows = stats.lifetime.events[@backingInt(Event.smaller_window)],
            .transient_scan = stats.lifetime.events[@backingInt(Event.transient_scan)],
            .transient_first = stats.lifetime.events[@backingInt(Event.transient_first)],
            .admitted_second = stats.lifetime.events[@backingInt(Event.reuse)],
            .trim_pending = self.manager.nextTrimDelayNs() != null,
            .search_us = if (search) |s| s.us else null,
            .search_route = if (search) |s| s.route else null,
            .self_rank = if (search) |s| s.rank else null,
            .ordered_rows = if (search) |s| s.rows else null,
        };
        // Measure the serving generation separately from source payloads.
        // Never walk the tree on a timed search or while holding admission.
        if (self.dense and std.mem.eql(u8, phase, "idle")) {
            if (db.core.index_manager.testVectorBlockSnapshot()) |generation| {
                defer generation.release();
                const opened = &generation.opened;
                point.ann_wal_bytes = opened.store.wal_committed_bytes;
                point.ann_checkpoint_through = opened.store.checkpointedThrough();
                if (opened.wal_tree_initialized) {
                    const nodes = countNodes(opened.wal_tree);
                    point.ann_wal_nodes = nodes;
                    point.ann_wal_node_bytes = nodes * @sizeOf(WalNode);
                }
            }
        }
        for (stats.slices) |slice| point.requested_by_budget += slice.requested_bytes;
        try point.emit(self.counter);
    }

    fn update(self: Fixture, db: anytype, cycle: usize) !void {
        var writes: [64]types.BatchWrite = undefined;
        var first: usize = 0;
        // Pin the initial tree and outstanding sequence range for geometry
        // comparisons. Otherwise worker scheduling can change the tree even
        // between two runs of the same binary with the same input.
        const controlled = self.dense and platform.env.getenvBool("ANTFLY_BENCH_MEMORY_TRUTH");
        var held = false;
        defer if (held) db.abortDenseAutoBulkIngestSession();
        while (first < self.rows) : (first += writes.len) {
            var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
            defer arena.deinit();
            const a = arena.allocator();
            if (controlled and first == (if (cycle == 0) writes.len else @as(usize, 0))) {
                try db.waitForCurrentSyncLevel(.full_index);
                try db.beginDenseAutoBulkIngestSession();
                held = true;
            }
            const batch = writes[0..@min(self.rows - first, writes.len)];
            for (batch, first..) |*w, id| {
                const key = try std.fmt.allocPrint(a, "row-{d}", .{id});
                const base = try std.fmt.allocPrint(a, "synthetic passage {d} variant {d}", .{ id, cycle % 2 });
                const body = if (self.mixed)
                    try std.fmt.allocPrint(a, "{s} {s}", .{ base, if (cohort(id)) |g| predicates[g] else "unselected" })
                else
                    base;
                const values = vector(self.layout.payload(id), self.seed_offset + cycle);
                const embeddings = if (self.dense) .{ .vec = &values } else null;
                w.* = .{ .key = key, .value = try std.json.Stringify.valueAlloc(a, .{
                    .body = body,
                    .page = key,
                    .revision = cycle,
                    ._embeddings = embeddings,
                }, .{ .emit_null_optional_fields = false }) };
            }
            try db.batch(.{ .writes = batch, .sync_level = .write });
        }
        if (held) {
            // Only the isolated process fixture takes this branch. Preserve
            // the acknowledged WAL and SSTs *before* releasing the dense
            // worker. Clean close would drain it and erase the experiment.
            if (cycle == 0 and platform.env.getenvBool("ANTFLY_BENCH_MEMORY_FREEZE")) {
                std.debug.print("memory_frozen {f}\n", .{std.json.fmt(.{ .rows = self.rows, .initial = writes.len }, .{})});
                std.process.exit(86);
            }
            held = false;
            try db.finishDenseAutoBulkIngestSessionWithOptions(.{ .compact = false });
        }
    }

    fn checkCoverage(self: Fixture, db: anytype, phase: []const u8, expected: usize) !void {
        const a = self.counter.allocator();
        const stats = try db.stats(a);
        defer types.freeDBStats(a, stats);
        for (stats.indexes) |index| {
            if (!std.mem.eql(u8, index.name, "vec")) continue;
            std.debug.print("memory_coverage {f}\n", .{std.json.fmt(.{
                .phase = phase,
                .documents = index.doc_count,
                .produced = index.coverage_produced_count,
                .skipped = index.coverage_skipped_count,
                .failed = index.coverage_terminal_failed_count,
            }, .{})});
            try std.testing.expectEqual(expected, try db.primaryDocCount(a));
            try std.testing.expectEqual(expected, index.doc_count);
            try std.testing.expectEqual(expected, index.coverage_produced_count);
            try std.testing.expectEqual(0, index.coverage_skipped_count);
            try std.testing.expectEqual(0, index.coverage_terminal_failed_count);
            return;
        }
        return error.MissingDenseIndex;
    }

    fn checkRevision(self: Fixture, db: anytype, revision: usize) !void {
        const a = self.counter.allocator();
        const query = vector(0, self.seed_offset + revision);
        var result = try db.search(a, .{
            .index_name = "vec",
            .filter_doc_ids = &.{"row-0"},
            .limit = 1,
            .dense = .{ .vector = &query, .k = 1 },
            .fields = &.{"revision"},
            .include_all_fields = false,
        });
        defer result.deinit();
        try std.testing.expectEqual(1, result.hits.len);
        const hit = result.hits[0];
        try std.testing.expectEqualStrings("row-0", hit.id);
        try std.testing.expectApproxEqAbs(@as(f32, 1), hit.score orelse return error.MissingVectorScore, 0.00001);
        const projected = try std.json.parseFromSlice(struct { revision: usize }, a, hit.stored_data orelse return error.MissingUpdatedProjection, .{ .ignore_unknown_fields = true });
        defer projected.deinit();
        try std.testing.expectEqual(revision, projected.value.revision);
    }

    // These checks deliberately change the data. Run them only after all
    // five measured passes, including reopening the recovered database.
    fn exerciseCoverage(self: Fixture, db: anytype) !void {
        var prefix = self;
        prefix.rows = 513;
        try prefix.update(db, 1);
        try db.waitForCurrentSyncLevel(.full_index);
        try self.checkCoverage(db, "updated", self.rows);
        try self.checkRevision(db, 1);
        const keys = [_][]const u8{ "row-0", "row-255", "row-256", "row-512" };
        try db.batch(.{ .deletes = &keys, .sync_level = .write });
        try db.waitForCurrentSyncLevel(.full_index);
        try self.checkCoverage(db, "deleted", self.rows - keys.len);
        const a = self.counter.allocator();
        for (keys) |key| {
            if (try db.getDocument(a, key, .{})) |value| {
                var stale = value;
                defer stale.deinit(a);
                return error.DeletedDocumentVisible;
            }
        }
        const query = vector(0, self.seed_offset + 1);
        var deleted = try db.search(a, .{
            .index_name = "vec",
            .filter_doc_ids = &keys,
            .limit = keys.len,
            .dense = .{ .vector = &query, .k = keys.len },
        });
        defer deleted.deinit();
        try std.testing.expectEqual(0, deleted.hits.len);
        try prefix.update(db, 2);
        try db.waitForCurrentSyncLevel(.full_index);
        try self.checkCoverage(db, "reinserted", self.rows);
        try self.checkRevision(db, 2);
    }

    fn lexical(self: Fixture, db: anytype, scratch: bool) ![10]?usize {
        // Vary the request allocator alone. Index, cache and worker allocations
        // keep the original database allocator and all results die in scope.
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        const a = if (scratch) arena.allocator() else self.counter.allocator();
        var result = try db.search(a, .{
            .index_name = "text",
            .full_text = .{ .match = .{ .field = "body", .text = "synthetic" } },
            .limit = 10,
            .fields = &.{"page"},
            .include_all_fields = false,
        });
        defer result.deinit();
        var order: [10]?usize = @splat(null);
        try std.testing.expect(result.hits.len > 0 and result.hits.len <= order.len);
        for (result.hits, 0..) |hit, rank| {
            if (!std.mem.startsWith(u8, hit.id, "row-")) return error.InvalidFixture;
            order[rank] = try std.fmt.parseInt(usize, hit.id[4..], 10);
            try std.testing.expect(order[rank].? < self.rows);
        }
        return order;
    }

    // No writes between these samples. Keep the lexical and dense calls
    // separate, matching the two requests used by the passage client.
    fn fixedReads(self: Fixture, db: anytype, cycle: usize, repeat: usize) !void {
        const scratch = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_LEXICAL_ARENA");
        const isolate = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_ISOLATE_LEXICAL");
        const order = try self.lexical(db, scratch);
        const ref = (try self.verify(db, cycle)).?;
        try self.sample(db, cycle, "fixed_start", ref);
        for ([_]bool{ false, true }) |paired| {
            if (paired and isolate) {
                for (0..repeat) |_| try std.testing.expectEqualDeep(order, try self.lexical(db, scratch));
                // Do not run a dense verification before this memory sample.
                try self.sample(db, cycle, "fixed_lexical", null);
            }
            var last = ref;
            for (0..repeat) |_| {
                if (paired) try std.testing.expectEqualDeep(order, try self.lexical(db, scratch));
                last = (try self.verify(db, cycle)).?;
                try std.testing.expectEqualDeep(ref.rows, last.rows);
            }
            try self.sample(db, cycle, if (paired) "fixed_paired" else "fixed_dense", last);
        }

        // Compare the exact same serving tree after dropping both directions.
        // Independent asynchronous builds can have different ANN top tens.
        // Do this after the last memory boundary to isolate read-only growth.
        const entry = db.core.index_manager.denseIndex("vec") orelse return error.IndexNotFound;
        entry.ordinal_vector_ids.clearRetainingCapacity();
        entry.vector_ordinals.clearRetainingCapacity();
        try std.testing.expectEqualDeep(order, try self.lexical(db, scratch));
        try std.testing.expectEqualDeep(ref.rows, (try self.verify(db, cycle)).?.rows);
    }

    // Independent asynchronous builds can differ even at identical settings.
    // Alternate cache policy on the same immutable view after each load.
    fn compareAdmission(self: Fixture, db: anytype, cycle: usize) !void {
        const ledger = &self.manager.lifetimes;
        const Event = @import("../resource_manager.zig").Lifetime.Event;
        const level = ledger.admission_level.load(.monotonic);
        defer ledger.admission_level.store(level, .monotonic);
        const before = ledger.snapshot();
        var matches: usize = 0;
        var reclaimed: u64 = 0;
        for (0..8) |index| {
            const id = index * self.rows / 8;
            const top = exactTopTen(self.rows, self.seed_offset + cycle, id);
            var first: ?Search = null;
            for (0..2) |pass| {
                const adaptive = (pass + index + cycle) % 2 != 0;
                ledger.admission_level.store(if (adaptive) 4 else 0, .monotonic);
                reclaimed += self.cache.reclaimUnpinnedForTest();
                const result = (try self.checkQuery(db, cycle, id)).?;
                if (first) |prior| {
                    try std.testing.expectEqualDeep(prior.rows, result.rows);
                    try std.testing.expectEqualDeep(prior.scores, result.scores);
                } else {
                    first = result;
                    for (result.rows) |maybe_id| {
                        const hit = maybe_id orelse return error.ShortDenseResult;
                        if (std.mem.indexOfScalar(usize, &top, hit) != null) matches += 1;
                    }
                }
            }
        }
        const key = @backingInt(Event.transient_first);
        const bypassed = ledger.snapshot().events[key] - before.events[key];
        std.debug.print("memory_paired {f}\n", .{std.json.fmt(.{ .cycle = cycle, .queries = 8, .matches = matches, .reclaimed = reclaimed, .bypassed = bypassed }, .{})});
    }

    fn verify(self: Fixture, db: anytype, cycle: usize) !?Search {
        return self.checkQuery(db, cycle, 0);
    }

    fn effortSweep(self: Fixture, db: anytype, cycle: usize, count: usize) !void {
        // IDs outside the fixture are independent queries, never self hits.
        // Rotate which effort sees each new query first to balance cache reuse.
        const levels = [_]u16{ 30, 35, 40, 45, 50 };
        for (0..count) |q| {
            const id = self.rows + q;
            const truth = exactTopTen(self.rows, self.seed_offset + cycle, id);
            var ordered: [levels.len][10]usize = undefined;
            var matched: [levels.len]usize = @splat(0);
            var latency_us: [levels.len]u64 = undefined;
            for (0..levels.len) |turn| {
                const i = (turn + q) % levels.len;
                const effort = @as(f32, @floatFromInt(levels[i])) / 100;
                const hits = try self.runQuery(db, cycle, id, effort) orelse return error.NoDenseFixtureHits;
                latency_us[i] = hits.us;
                for (hits.rows, 0..) |row, rank| {
                    const r = row orelse return error.IncompleteDenseFixtureHits;
                    if (r >= self.rows or std.mem.indexOfScalar(usize, ordered[i][0..rank], r) != null)
                        return error.InvalidDenseFixtureHit;
                    ordered[i][rank] = r;
                    if (std.mem.indexOfScalar(usize, &truth, r) != null) matched[i] += 1;
                }
            }
            std.debug.print("memory_effort {f}\n", .{std.json.fmt(.{ .query = q, .levels = levels, .matches = matched, .us = latency_us, .ordered = ordered }, .{})});
        }
    }

    fn checkQuery(self: Fixture, db: anytype, cycle: usize, query_id: usize) !?Search {
        return self.runQuery(db, cycle, query_id, null);
    }

    fn runQuery(self: Fixture, db: anytype, cycle: usize, query_id: usize, effort: ?f32) !?Search {
        const a = self.counter.allocator();
        const Expected = struct { revision: usize, page: []const u8 };
        const opts: std.json.ParseOptions = .{ .ignore_unknown_fields = true };
        var key_buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "row-{d}", .{query_id});
        const held_out = query_id >= self.rows;
        if (!held_out) {
            try std.testing.expectEqual(self.rows, try db.primaryDocCount(a));
            var doc = (try db.getDocument(a, key, .{})) orelse return error.MissingUpdatedDocument;
            defer doc.deinit(a);
            const stored = try std.json.parseFromSlice(Expected, a, doc.json, opts);
            defer stored.deinit();
            try std.testing.expectEqual(cycle, stored.value.revision);
        }
        if (!self.dense) return null;
        const query = vector(if (held_out) self.layout.query(self.rows, query_id - self.rows) else self.layout.payload(query_id), self.seed_offset + cycle);
        // Same request arena and predicate in the control and each treatment.
        // The synthetic allocation counter remains the owner of database state.
        const filtered = self.search_mode != .unfiltered;
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        const execution = @import("query/search_exec.zig");
        const previous_route = execution.passage_route;
        const previous_selected = execution.passage_selected;
        defer execution.passage_route = previous_route;
        defer execution.passage_selected = previous_selected;
        execution.passage_route = if (self.search_mode == .filtered_hbc) "hbc" else "auto";
        execution.passage_selected = null;
        const group = if (self.mixed and held_out) (query_id - self.rows) % predicates.len else null;
        const filter = if (group) |g|
            try std.json.Stringify.valueAlloc(arena.allocator(), .{ .match = .{ .field = "body", .text = predicates[g] } }, .{})
        else if (filtered) "{\"match\":{\"field\":\"body\",\"text\":\"synthetic\"}}" else "";
        const req: types.SearchRequest = .{
            .index_name = "vec",
            .filter_query_json = filter,
            .primary_text_index_name = if (self.text) "text" else null,
            .limit = 10,
            .dense = .{ .vector = &query, .k = 10 },
            .search_effort = effort,
            .fields = &.{ "page", "revision" },
            .include_all_fields = false,
        };
        var work: OrdinalWork = .{};
        const start = platform.time.monotonicNs();
        var result = if (group != null) blk: {
            var profiled = try db.searchWithDenseProfile(arena.allocator(), req);
            errdefer profiled.result.deinit();
            const p = profiled.dense_profile orelse return error.MissingDenseProfile;
            work = .{
                .positions = p.ordinal_lookups,
                .hits = p.ordinal_cache_hits,
                .windows = p.ordinal_window_lookups,
                .ranges = p.ordinal_range_lookups,
                .resolution_ns = p.constraint_ordinals_ns,
                .hbc_ns = p.hbc_search_ns,
                .leaf_lookup_ns = p.hbc_native_leaf_lookup_ns,
                .leaf_score_ns = p.hbc_leaf_score_ns,
                .leaves = p.hbc_leaves_explored,
                .reranked = p.hbc_rerank_candidate_count,
                .rerank_ns = p.hbc_rerank_ns,
                .artifact_ns = p.hbc_rerank_artifact_read_ns,
                .constraint_ns = p.constraint_ns,
                .constraint_docs_ns = p.constraint_docs_ns,
                .constraint_keys_ns = p.constraint_keys_ns,
                .result_keys_ns = p.doc_key_resolve_ns,
                .projection_ns = p.load_projected_document_ns,
                .request_ns = p.db_request_ns,
                .admission_ns = p.db_access_wait_ns,
                .prepare_ns = p.request_prepare_ns,
                .search_ns = p.total_ns,
                .hydration_ordinals_ns = p.doc_ordinal_lookup_ns,
                .postprocess_ns = p.postprocess_ns,
                .finalize_ns = p.result_finalize_ns,
            };
            break :blk profiled.result;
        } else try db.search(if (filtered) arena.allocator() else a, req);
        defer result.deinit();
        const us = (platform.time.monotonicNs() - start) / std.time.ns_per_us;
        if (group != null) work.request_arena_bytes = arena.queryCapacity();
        const route = execution.passage_selected orelse return error.MissingRouteDecision;
        if (self.search_mode == .filtered_hbc) try std.testing.expectEqualStrings("hbc", route);
        if (result.hits.len == 0) return error.NoDenseFixtureHits;
        try std.testing.expect(result.hits.len <= 10);
        var search: Search = .{ .us = us, .route = route, .work = work };
        for (result.hits, 1..) |hit, rank| {
            if (std.mem.eql(u8, hit.id, key)) search.rank = rank;
            const projected = try std.json.parseFromSlice(Expected, a, hit.stored_data orelse return error.MissingUpdatedProjection, opts);
            defer projected.deinit();
            try std.testing.expectEqual(cycle, projected.value.revision);
            try std.testing.expectEqualStrings(hit.id, projected.value.page);
            try std.testing.expect(std.mem.startsWith(u8, hit.id, "row-"));
            const id = try std.fmt.parseInt(usize, hit.id[4..], 10);
            try std.testing.expect(id < self.rows);
            if (group != null) try std.testing.expectEqual(group, cohort(id));
            for (search.rows[0 .. rank - 1]) |previous| try std.testing.expect(previous.? != id);
            search.rows[rank - 1] = id;
            search.scores[rank - 1] = hit.score orelse return error.MissingVectorScore;
        }
        if (held_out) return search;
        // Record an ANN miss without confusing it with a stale vector.
        // Independently require the current vector at cosine one with an
        // exact ID constraint. Keep this outside the measured search.
        if (search.rank != 1) {
            // Keep a forced HBC route on the measured query only. Verify
            // the stored vector independently of approximate retrieval.
            execution.passage_route = "exact";
            execution.passage_selected = null;
            var exact = try db.search(a, .{
                .index_name = "vec",
                .primary_text_index_name = if (self.text) "text" else null,
                .filter_doc_ids = &.{key},
                .limit = 1,
                .dense = .{ .vector = &query, .k = 1 },
                .search_effort = 1,
            });
            defer exact.deinit();
            try std.testing.expectEqualStrings("exact_native_filter", execution.passage_selected orelse return error.MissingRouteDecision);
            try std.testing.expectEqual(1, exact.hits.len);
            try std.testing.expectEqualStrings(key, exact.hits[0].id);
            try std.testing.expectApproxEqAbs(@as(f32, 1), exact.hits[0].score orelse return error.MissingVectorScore, 0.00001);
        } else {
            try std.testing.expectApproxEqAbs(@as(f32, 1), result.hits[0].score orelse return error.MissingVectorScore, 0.00001);
        }
        return search;
    }
};

fn finishCollection(db: anytype, rows: usize, cycle: usize) !void {
    // Sync can start a bounded mark. An admitted cleanup reader can still
    // be finishing, even with no new writes. Join only this DB's cleanup
    // queue outside the apply lock, never revoke a live snapshot.
    db.backend_runtime.durable_jobs.drainOwner(db.repair_cleanup_owner_id);
    const start = platform.time.monotonicNs();
    var last: ?[4]u64 = null;
    var stalled: usize = 0;
    var busy: usize = 0;
    var turns: usize = 0;
    while (true) {
        const stats = (db.sourceVectorStats() catch |err| switch (err) {
            error.StorageBusy => {
                busy += 1;
                if (platform.time.monotonicNs() -| start >= 30 * std.time.ns_per_s) {
                    std.debug.print("memory_collection_busy cycle={} snapshots={} calls={}\n", .{ cycle, busy, turns });
                    return error.StorageBusy;
                }
                platform.time.yieldBriefly();
                continue;
            },
        }) orelse return error.MissingSourceStore;
        if (stats.retained_payloads <= rows) return;
        const point = [4]u64{ stats.retained_payloads, stats.collection_mark_rows, stats.collection_bytes_written, stats.collections };
        if (last != null and std.meta.eql(last.?, point)) {
            stalled += 1;
        } else {
            stalled = 0;
            last = point;
        }
        if (stalled >= 1024 or platform.time.monotonicNs() -| start >= 30 * std.time.ns_per_s) {
            std.debug.print("memory_collection_stalled cycle={} calls={} stalled={} busy={} readers={} deferrals={} marked={} written={} retained={} obsolete={}\n", .{
                cycle,                      turns,                          stalled,                 busy,                              stats.active_sessions, stats.collection_deferrals,
                stats.collection_mark_rows, stats.collection_bytes_written, stats.retained_payloads, stats.obsolete_payload_debt_bytes,
            });
            return error.CollectionDidNotFinish;
        }
        turns += 1;
        // A completed cut may predate the final batch. Require the next
        // sample to prove the live-only bound, even after a successful call.
        if (!try db.collectSourceVectorGarbage() and stalled != 0) {
            if (stats.active_sessions != 0) db.backend_runtime.durable_jobs.drainOwner(db.repair_cleanup_owner_id);
            platform.time.yieldBriefly();
        }
    }
}

// Both opens use the same treatment. Recreate the counters and cache
// on reopen, keeping the fixture overrides independent of server defaults.
fn initCycleManager(observer: Allocator, handoff_budget: ?usize) Manager {
    const resources = @import("../resource_manager.zig");
    var options: resources.Options = .{};
    // The standalone cache may be far smaller than the ordinary manager
    // budget. Use the actual capacity for the handoff experiment in every
    // arm, including the control and reopen.
    if (handoff_budget) |bytes| {
        const budget = &options.budgets[@backingInt(resources.Slice.lsm_block_table_cache)];
        budget.soft_limit_bytes = bytes;
        budget.hard_limit_bytes = @max(bytes, budget.hard_limit_bytes);
    }
    var manager = Manager.init(options);
    if (builtin.is_test) manager.lifetimes.test_merge_parent = observer;
    if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_PRESSURED")) {
        manager.lifetimes.limit = 8 * 1024 * 1024;
        manager.lifetimes.pressured.store(true, .monotonic);
        manager.lifetimes.admission_level.store(4, .monotonic);
    }
    manager.serving_wal.pool_enabled = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_WAL_POOL");
    return manager;
}

// This fixture bypasses the CLI. Only emulate its allocator setup when
// explicitly requested, once in a fresh benchmark process per policy.
fn configureFixtureAllocator() !void {
    const policy = platform.env.getenv("ANTFLY_BENCH_MEMORY_GLIBC_POLICY") orelse return;
    if (comptime builtin.os.tag != .linux or !builtin.link_libc or !builtin.abi.isGnu())
        return error.GlibcFixtureRequired;
    const off = std.mem.eql(u8, policy, "off");
    if (!off and !std.mem.eql(u8, policy, "startup")) return error.InvalidFixture;
    var env = try std.testing.environ.createMap(std.heap.page_allocator);
    defer env.deinit();
    // A process launched with threshold overrides cannot serve as the
    // adaptive control, even if the variables are later removed.
    try env.put("ANTFLY_GLIBC_MALLOC_TUNING", "1");
    if (!platform.allocator.shouldTuneGlibc(&env)) return error.GlibcThresholdOverride;
    if (off) try env.put("ANTFLY_GLIBC_MALLOC_TUNING", "off");
    try platform.allocator.configureProcessAllocator(&env);
    std.debug.print("memory_glibc_policy {s}\n", .{policy});
}

pub fn run(comptime DB: type, temporary_path: []const u8) !void {
    try configureFixtureAllocator();
    if (platform.env.getenv("ANTFLY_BENCH_PASSAGE_SCHEDULE")) |schedule|
        return @import("passage_pressure.zig").run(DB, temporary_path, schedule);
    const cache_mib = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_CACHE_MIB") orelse 16;
    if (cache_mib == 0 or cache_mib > 2048) return error.InvalidFixture;
    const release = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_RELEASE_BLOCKS");
    const transient = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_TRANSIENT_BUILD");
    const owners = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_ORIGINS");
    if (owners and !platform.env.getenvBool("ANTFLY_BENCH_MEMORY_SITES")) return error.InvalidFixture;
    const rows = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_ROWS") orelse 128;
    const cycles = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_CYCLES") orelse 3;
    const repeats = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_READ_REPEATS") orelse 0;
    if (repeats > 100000) return error.InvalidFixture;
    const wait = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_IDLE_MS") orelse 0;
    const seed_offset = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_SEED_OFFSET") orelse 0;
    if (rows < 10 or rows > 1_000_000 or cycles == 0 or cycles > 1000 or wait > 300_000 or
        seed_offset > std.math.maxInt(u32) - (cycles - 1)) return error.InvalidFixture;
    // Keep allocation policy changes in this fixture. Count backing page
    // requests separately from the database's individual allocations.
    const buckets = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_BUCKETS");
    const selected: ?SizeClass = switch (platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_PAGE_CLASS") orelse 0) {
        0 => null,
        1 => .small,
        2 => .medium,
        3 => .large,
        else => return error.InvalidFixture,
    };
    const exact = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_EXACT_SMALL") orelse 0;
    if (exact > 32768 or (exact != 0 and selected != .small)) return error.InvalidFixture;
    if (buckets and selected != null) return error.InvalidFixture;
    var pages: Counter = .{ .backing = std.heap.page_allocator };
    var heap: std.heap.DebugAllocator(.{ .stack_trace_frames = 0, .safety = false }) = .{ .backing_allocator = pages.allocator() };
    // Run the same small-request path as the optional linked owner,
    // preserving the page accounting used by the size-class controls.
    var slabs = @import("../owner_slabs.zig"){ .pages = pages.allocator(), .fallback = platform.allocator.processAllocator(std.heap.page_allocator) };
    const recycle = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_RECYCLE");
    if (recycle and (selected != .small or exact != 0)) return error.InvalidFixture;
    const construction_only = platform.env.getenvBool("ANTFLY_EXPERIMENT_CONSTRUCTION_SLABS");
    const storage_slabs = platform.env.getenvBool("ANTFLY_EXPERIMENT_STORAGE_SLABS");
    if (construction_only or storage_slabs) {
        if (!recycle or (construction_only and storage_slabs)) return error.InvalidFixture;
        if (storage_slabs) try slabs.useStoragePool(null) else try slabs.useConstructionPool(@TypeOf(slabs).ConstructionPool.capacity, null);
        // Charge claimed slabs, never the untouched virtual reservation.
        pages.backing = slabs.pages;
        slabs.pages = pages.allocator();
    }
    var heap_live = true;
    defer if (heap_live) {
        slabs.deinit();
        _ = heap.deinit();
    };
    var census: Census = .{};
    defer census.items.deinit(Census.allocator);
    defer census.history.deinit(Census.allocator);
    var history: ?PageHistory = if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_HISTORY")) try PageHistory.init() else null;
    defer if (history) |sampled| std.heap.page_allocator.free(sampled.words);
    var counter: Counter = .{
        .history = if (history) |*sampled| sampled else null,
        .census = if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_SITES")) &census else null,
        .backing = if (buckets) heap.allocator() else platform.allocator.processAllocator(std.heap.page_allocator),
        .exact_small_bytes = exact,
        .selected = selected,
        .selected_allocator = if (recycle) slabs.allocator() else if (selected == .small) heap.allocator() else pages.allocator(),
        .pages = if (buckets or selected != null) &pages else null,
    };
    if (selected != null) {
        // Exercise both boundaries outside the measurement. With only
        // one class selected, crossing its boundary requires a copy.
        var trial: Counter = .{ .backing = counter.backing, .selected = selected, .selected_allocator = std.heap.page_allocator };
        const alloc = trial.allocator();
        var block = try alloc.alloc(u8, 32 * 1024);
        defer alloc.free(block);
        block[0] = 42;
        for ([_]usize{ 32 * 1024 + 1, 1024 * 1024 + 1, 1024 * 1024, 32 * 1024 }) |len| {
            if (trial.crossesClass(block.len, len)) {
                try std.testing.expect(!alloc.resize(block, len));
                try std.testing.expect(alloc.remap(block, len) == null);
            }
            block = try alloc.realloc(block, len);
            try std.testing.expectEqual(42, block[0]);
        }
    }
    const a = counter.allocator();
    const dense = !platform.env.getenvBool("ANTFLY_BENCH_MEMORY_NO_VECTOR");
    const text = !platform.env.getenvBool("ANTFLY_BENCH_MEMORY_NO_TEXT");
    const filtered = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_FILTERED");
    const paired = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_PAIRED");
    const truth = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_TRUTH");
    const effort_queries = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_EFFORT_QUERIES") orelse 0;
    const transition_count = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_TRANSITION_QUERIES") orelse 0;
    const lexical_count = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_HANDOFF_QUERIES") orelse 0;
    if (lexical_count > 512 or (lexical_count != 0 and transition_count == 0)) return error.InvalidFixture;
    const handoff_budget: ?usize = if (lexical_count == 0) null else cache_mib * 1024 * 1024;
    const sweep = transition_count != 0 or effort_queries != 0;
    if ((sweep or paired) and (!dense or !text or !filtered)) return error.InvalidFixture;
    if (transition_count > 512 or effort_queries > 512) return error.InvalidFixture;
    if (transition_count != 0 and (cycles != 1 or effort_queries != 0 or repeats != 0 or paired)) return error.InvalidFixture;
    // A small filter can switch between exact and approximate scoring as
    // costs warm up. Compare like searches, including the per-cycle self
    // match and fixed reads, while leaving ordinary runs on the planner.
    const search_mode: Fixture.SearchMode = if (!filtered)
        .unfiltered
    else if (sweep or paired or truth or repeats != 0 or platform.env.getenvBool("ANTFLY_BENCH_MEMORY_CHECK_ORDER"))
        .filtered_hbc
    else
        .filtered;
    const mixed = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_INTERLEAVED");
    const freeze = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_FREEZE");
    const replay = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_REPLAY");
    const layout = std.meta.stringToEnum(Layout, platform.env.getenv("ANTFLY_BENCH_MEMORY_LAYOUT") orelse "original") orelse return error.InvalidFixture;
    if (layout != .original and (!mixed or !truth or freeze or replay or release or transient)) return error.InvalidFixture;
    if (freeze or replay) {
        if ((freeze and replay) or !truth or !mixed or transition_count == 0 or
            seed_offset != 0 or rows < 513 or transient or release) return error.InvalidFixture;
    }
    const path = if (freeze or replay) "replay-db" else temporary_path;
    if ((release or transient) and (transition_count == 0 or paired)) return error.InvalidFixture;
    if (mixed and (transition_count == 0 or transition_count % predicates.len != 0 or rows % period != 0)) return error.InvalidFixture;
    const mapping_slots = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_MAPPING_SLOTS") orelse 0;
    if (mapping_slots != 0 and (!mixed or mapping_slots < 2 or mapping_slots > 2048 or !std.math.isPowerOfTwo(mapping_slots))) return error.InvalidFixture;
    const transition: Transition = .{ .reference = try std.heap.page_allocator.alloc(Search, transition_count), .mixed = mixed, .layout = layout };
    defer std.heap.page_allocator.free(transition.reference);
    std.debug.print("memory_config rows={} cycles={} dims={} dense={} text={} wait_ms={}\n", .{ rows, cycles, dims, dense, text, wait });
    var initial: Sample = .{ .phase = "baseline", .cycle = 0 };
    try initial.emit(&counter);
    {
        var manager = initCycleManager(a, handoff_budget);
        defer manager.deinit(a);
        if (mapping_slots != 0) {
            const mappings = manager.snapshotOrdinalCache() orelse return error.MissingOrdinalCache;
            mappings.test_mapping_slots = mapping_slots;
        }
        if (transient) manager.lifetimes.adaptive_blocks = true;
        if (paired) {
            // This field is immutable once workers start. Only change the
            // atomic admission level between the two reads of each query.
            manager.lifetimes.adaptive_blocks = true;
            manager.lifetimes.admission_level.store(0, .monotonic);
        }
        var cache = Cache.init(a, cache_mib * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const f: Fixture = .{ .counter = &counter, .manager = &manager, .cache = &cache, .rows = rows, .seed_offset = seed_offset, .dense = dense, .text = text, .search_mode = search_mode, .mixed = mixed, .layout = layout };
        if (freeze) try std.Io.Dir.cwd().createDir(std.testing.io, path, .default_dir);
        if (replay) try std.Io.Dir.cwd().access(std.testing.io, path, .{});
        const recovery = if (replay) try transition.begin() else null;
        var db = try DB.open(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        var open = true;
        defer if (open) db.close();
        const opened = platform.time.monotonicNs();
        if (!replay) try db.setSchemaJson(a,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        if (text and !replay) try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
        if (dense and !replay) try db.addIndex(.{ .name = "vec", .kind = .dense_vector, .config_json =
            \\{"field":"embedding","dims":128,"metric":"cosine","external":true,"quantization_bits":4}
        });
        const trace_progress = !replay and transition_count != 0 and platform.env.getenvBool("ANTFLY_BENCH_CATCHUP_IO");
        for (0..cycles) |cycle| {
            const level = manager.lifetimes.admission_level.load(.acquire);
            if (transient) manager.lifetimes.admission_level.store(4, .release);
            const update_span = if (trace_progress) try transition.begin() else null;
            const started = platform.time.monotonicNs();
            if (!replay) try f.update(&db, cycle);
            const acknowledged = platform.time.monotonicNs();
            if (update_span) |span| try span.report("memory_progress_io", "update");
            const sample_span = if (trace_progress) try transition.begin() else null;
            if (!replay) try f.sample(&db, cycle, "ack", null);
            if (sample_span) |span| try span.report("memory_progress_io", "ack_sample");
            const wait_span = if (trace_progress) try transition.begin() else null;
            try db.waitForCurrentSyncLevel(.full_index);
            const searchable = platform.time.monotonicNs();
            if (wait_span) |span| try span.report("memory_progress_io", "full_index");
            if (transient) manager.lifetimes.admission_level.store(level, .release);
            if (recovery) |span| {
                try span.report("memory_replay_io", "recovery");
                std.debug.print("memory_progress {f}\n", .{std.json.fmt(.{
                    .rows = rows,
                    .open_us = (opened -| span.started) / std.time.ns_per_us,
                    .replay_us = (searchable -| span.started) / std.time.ns_per_us,
                }, .{})});
            } else std.debug.print("memory_progress {f}\n", .{std.json.fmt(.{
                .cycle = cycle,
                .seed = seed_offset + cycle,
                .ack_us = (acknowledged -| started) / std.time.ns_per_us,
                .searchable_us = (searchable -| started) / std.time.ns_per_us,
            }, .{})});
            // Keep the first dense pass in the ingesting process. Match
            // lexical-before-dense traffic without prewarming vector data
            // or inventing a replay fence. Include maintenance in wall time.
            if (lexical_count != 0) {
                try f.sample(&db, cycle, "caught_up", null);
                const begin = platform.time.monotonicNs();
                const scratch = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_LEXICAL_ARENA");
                var reference: [10]?usize = undefined;
                var released: u64 = 0;
                for (0..lexical_count) |i| {
                    const result = try f.lexical(&db, scratch);
                    if (i == 0) reference = result else try std.testing.expectEqualDeep(reference, result);
                    released +|= manager.trimDuringQueries();
                    released +|= manager.trimAfterIngest();
                }
                std.debug.print("memory_handoff {f}\n", .{std.json.fmt(.{
                    .queries = lexical_count,
                    .elapsed_ns = platform.time.monotonicNs() -| begin,
                    .released = released,
                }, .{})});
            }
            if (owners or lexical_count != 0) try f.sample(&db, cycle, "before_indexed_search", null);
            try transition.pass(f, &db, cycle, .indexed);
            if (replay) try f.checkCoverage(&db, "recovered", rows);
            try f.sample(&db, cycle, "indexed", try f.verify(&db, cycle));
            const maintenance = try transition.begin();
            if (text) try db.forceCompactTextIndexes();
            try db.runUntilIdle();
            if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_SYNC")) {
                const collect = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_COLLECT");
                try db.sync(collect);
                if (collect and dense) try finishCollection(&db, rows, cycle);
            }
            if (maintenance) |window| try window.finish("consolidation");
            try f.sample(&db, cycle, "consolidated", null);
            if (release) {
                const start_ns = platform.time.monotonicNs();
                const released = cache.reclaimUnpinnedForTest();
                std.debug.print("memory_block_release {f}\n", .{std.json.fmt(.{
                    .bytes = released,
                    .elapsed_ns = platform.time.monotonicNs() -| start_ns,
                }, .{})});
                try f.sample(&db, cycle, "released", null);
            }
            // Exercise the manager's ordinary deadlines. A bounded final
            // sample exposes any trim debt left at the idle deadline.
            const quiet = try transition.begin();
            const start = platform.time.monotonicNs();
            const duration = wait * std.time.ns_per_ms;
            while (true) {
                _ = manager.trimAfterIngest();
                const elapsed = platform.time.monotonicNs() - start;
                if (elapsed >= duration) break;
                platform.time.sleepNs(@min(duration - elapsed, 100 * std.time.ns_per_ms));
            }
            if (quiet) |window| try window.finish("quiet");
            try f.sample(&db, cycle, "idle", null);
            try transition.pass(f, &db, cycle, .idle);
            if (counter.census) |ledger| {
                if (cycle == 0 or cycle + 1 == cycles / 2 or cycle + 1 == cycles)
                    try ledger.report(cycle, &counter);
            }
            // Explicit experiment only. Keep the ordinary idle sample separate.
            if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_PURGE")) {
                const prior = slabs.committed.load(.monotonic);
                if (recycle and transition_count != 0) slabs.releaseSpares();
                const released_pages = platform.allocator.reclaimUnusedProcessMemory();
                if (transition_count != 0) std.debug.print("memory_purge {f}\n", .{std.json.fmt(.{
                    .spare_bytes_decrease = prior -| slabs.committed.load(.monotonic),
                    .libc_supported = builtin.os.tag == .linux and builtin.link_libc and builtin.abi.isGnu(),
                    .libc_released = released_pages,
                }, .{})});
                try f.sample(&db, cycle, "purged", null);
            }
            try transition.pass(f, &db, cycle, .intervention);
            try f.sample(&db, cycle, "resumed", try f.verify(&db, cycle));
            if (paired) try f.compareAdmission(&db, cycle);
        }
        if (repeats != 0) {
            if (!dense or !text) return error.InvalidFixture;
            try f.fixedReads(&db, cycles - 1, repeats);
        }
        if (effort_queries != 0) try f.effortSweep(&db, cycles - 1, effort_queries);
        db.close();
        open = false;
        try std.testing.expectEqual(0, manager.ordinal_maps.total.load(.monotonic));
        try std.testing.expectEqual(0, manager.lifetimes.current.load(.monotonic));
        const lifetime = manager.lifetimes.snapshot();
        if (dense and text and manager.lifetimes.enabled[2] and filtered and lifetime.acquired[2] == 0)
            return error.QueryScratchNotExercised;
        try std.testing.expectEqual([3]u64{ 0, 0, 0 }, lifetime.current);
        const remaining = manager.serving_wal.snapshot();
        try std.testing.expectEqual(0, remaining.retained());
        try std.testing.expectEqual(0, remaining.pooled_nodes);
        var released: Sample = .{
            .phase = "db_closed",
            .scratch_current = lifetime.current,
            .scratch_peak = lifetime.peak,
            .scratch_admitted = lifetime.acquired,
            .scratch_denied = lifetime.declined,
            .scratch_overflow = lifetime.spills,
            .cycle = cycles,
            .charged = manager.snapshot().memory.used_bytes,
            .cache = cache.currentBytes(),
        };
        try released.emit(&counter);
    }
    const opens: usize = if (transition_count == 0) 0 else if (layout == .original) 1 else 4;
    for (0..opens) |arm| {
        // Drop every DB handle and the cache and manager, preserving the
        // process allocator and kernel cache. This is an embedded reopen.
        var manager = initCycleManager(a, handoff_budget);
        defer manager.deinit(a);
        // ABBA on the same database. Both policies see each order once.
        if (layout != .original and (arm == 1 or arm == 2))
            manager.ordinal_interleaved = !manager.ordinal_interleaved;
        if (mapping_slots != 0) {
            const mappings = manager.snapshotOrdinalCache() orelse return error.MissingOrdinalCache;
            mappings.test_mapping_slots = mapping_slots;
        }
        var cache = Cache.init(a, cache_mib * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const f: Fixture = .{ .counter = &counter, .manager = &manager, .cache = &cache, .rows = rows, .seed_offset = seed_offset, .dense = dense, .text = text, .search_mode = search_mode, .mixed = mixed, .layout = layout, .reverse = arm >= 2 };
        var db = try DB.open(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        defer db.close();
        try db.waitForCurrentSyncLevel(.full_index);
        try transition.pass(f, &db, 0, .reopened);
        try transition.pass(f, &db, 0, .warm);
        if (replay) {
            try f.checkCoverage(&db, "reopened", rows);
            try f.exerciseCoverage(&db);
        }
        if (owners) try f.sample(&db, 0, "reopened_warm", null);
    }
    if (slabs.construction) |pool| {
        std.debug.print("memory_construction_slabs {f}\n", .{std.json.fmt(.{
            .peak = slabs.construction_peak.load(.monotonic),
            .fallbacks = pool.misses.load(.monotonic),
        }, .{})});
    }
    slabs.deinit();
    heap_live = false;
    try std.testing.expectEqual(std.heap.Check.ok, heap.deinit());
    try std.testing.expectEqual(0, pages.live.load(.monotonic));
    try std.testing.expectEqual(0, pages.blocks.load(.monotonic));
    var final: Sample = .{ .phase = "closed", .cycle = cycles };
    try final.emit(&counter);
    try std.testing.expectEqual(initial.capture_blocks[2], final.capture_blocks[2]);
    try std.testing.expectEqual(0, final.live);
    if (history) |*sampled| sampled.report();
    try std.testing.expectEqual(0, final.blocks);
    try std.testing.expectEqual(0, census.items.count());
    try std.testing.expectEqual(initial.catalogs, final.catalogs);
    try std.testing.expectEqual(initial.catalog_refs, final.catalog_refs);
    try std.testing.expectEqual(initial.views, final.views);
    try std.testing.expectEqual(initial.references, final.references);
    try std.testing.expectEqual(initial.retired, final.retired);
    // Keep exhaustive reference computation out of every measured phase.
    try transition.quality(rows, seed_offset);
    if (dense and truth) {
        for (0..cycles) |cycle| {
            std.debug.print("memory_truth {f}\n", .{std.json.fmt(exactTopTen(rows, seed_offset + cycle, 0), .{})});
        }
    }
}
