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
const Counter = struct {
    backing: Allocator,
    pages: ?*Counter = null,
    live: Atomic = .init(0),
    blocks: Atomic = .init(0),
    peak: Atomic = .init(0),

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
        const result = self.backing.rawAlloc(len, alignment, ra) orelse return null;
        _ = self.blocks.fetchAdd(1, .monotonic);
        self.change(0, len);
        return result;
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const old = memory.len;
        if (!self.backing.rawResize(memory, alignment, len, ra)) return false;
        self.change(old, len);
        return true;
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const old = memory.len;
        const result = self.backing.rawRemap(memory, alignment, len, ra) orelse return null;
        self.change(old, len);
        return result;
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Counter = @ptrCast(@alignCast(ctx));
        const old = memory.len;
        self.backing.rawFree(memory, alignment, ra);
        self.change(old, 0);
        _ = self.blocks.fetchSub(1, .monotonic);
    }
};

const dims = 128;
fn vector(id: usize, cycle: usize) [dims]f32 {
    var prng = std.Random.DefaultPrng.init((@as(u64, cycle) << 32) | id);
    var values: [dims]f32 = undefined;
    var norm: f64 = 0;
    for (&values) |*v| {
        v.* = 2 * prng.random().float(f32) - 1;
        norm += @as(f64, v.*) * v.*;
    }
    for (&values) |*v| v.* *= @as(f32, @floatCast(1 / @sqrt(norm)));
    return values;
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

const Sample = struct {
    phase: []const u8,
    cycle: usize,
    live: usize = 0,
    blocks: usize = 0,
    peak: usize = 0,
    resident: u64 = 0,
    anon: ?u64 = null,
    footprint: ?u64 = null,
    backing_bytes: ?usize = null,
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
    source_heap: ?u64 = null,
    source_wal: ?u64 = null,
    payloads: ?u64 = null,
    collections: ?u64 = null,
    obsolete: ?u64 = null,
    lsm_memory: u64 = 0,
    lsm_wal: u64 = 0,
    text_heap: u64 = 0,
    text_mapped: u64 = 0,
    text_segments: u64 = 0,
    reclaimed: u64 = 0,
    trim_pending: bool = false,
    search_us: ?u64 = null,
    self_rank: ?usize = null,

    fn emit(self: *Sample, c: *Counter) !void {
        if (c.pages) |pages| self.backing_bytes = pages.live.load(.monotonic);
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
        var buf: [2048]u8 = undefined;
        std.debug.print("memory_cycle {s}\n", .{try std.fmt.bufPrint(&buf, "{f}", .{std.json.fmt(self.*, .{})})});
    }
};

const Search = struct { us: u64, rank: usize = 0 };

const Fixture = struct {
    counter: *Counter,
    manager: *Manager,
    cache: *Cache,
    rows: usize,
    dense: bool,
    text: bool,

    fn sample(self: Fixture, db: anytype, cycle: usize, phase: []const u8, search: ?Search) !void {
        const text_stats = db.snapshotTextMemoryAttributionStats();
        const source = db.sourceVectorStats() catch null;
        const stats = self.manager.snapshot();
        var point: Sample = .{
            .cycle = cycle,
            .phase = phase,
            .charged = stats.memory.used_bytes,
            .cache = self.cache.currentBytes(),
            .hbc = self.manager.sliceStats(.hbc_node_metadata_cache).used_bytes,
            .source_heap = if (source) |src| src.heap_bytes else null,
            .source_wal = if (source) |src| src.active_wal_bytes else null,
            .payloads = if (source) |src| src.retained_payloads else null,
            .collections = if (source) |src| src.collections else null,
            .obsolete = if (source) |src| src.obsolete_payload_debt_bytes else null,
            .lsm_memory = self.manager.sliceStats(.lsm_in_memory_state).used_bytes,
            .lsm_wal = self.manager.sliceStats(.lsm_wal_retention).used_bytes,
            .text_heap = text_stats.text_heap_segment_bytes,
            .text_mapped = text_stats.text_mmap_segment_bytes,
            .text_segments = text_stats.text_segments,
            .reclaimed = stats.reclaimed_bytes,
            .trim_pending = self.manager.nextTrimDelayNs() != null,
            .search_us = if (search) |s| s.us else null,
            .self_rank = if (search) |s| s.rank else null,
        };
        try point.emit(self.counter);
    }

    fn update(self: Fixture, db: anytype, cycle: usize) !void {
        var writes: [64]types.BatchWrite = undefined;
        var first: usize = 0;
        while (first < self.rows) : (first += writes.len) {
            var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const batch = writes[0..@min(self.rows - first, writes.len)];
            for (batch, first..) |*w, id| {
                const key = try std.fmt.allocPrint(a, "row-{d}", .{id});
                const body = try std.fmt.allocPrint(a, "synthetic passage {d} variant {d}", .{ id, cycle % 2 });
                const values = vector(id, cycle);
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
    }

    fn verify(self: Fixture, db: anytype, cycle: usize) !?Search {
        const a = self.counter.allocator();
        try std.testing.expectEqual(self.rows, try db.primaryDocCount(a));
        const Expected = struct { revision: usize };
        const opts: std.json.ParseOptions = .{ .ignore_unknown_fields = true };
        var doc = (try db.getDocument(a, "row-0", .{})) orelse return error.MissingUpdatedDocument;
        defer doc.deinit(a);
        const stored = try std.json.parseFromSlice(Expected, a, doc.json, opts);
        defer stored.deinit();
        try std.testing.expectEqual(cycle, stored.value.revision);
        if (!self.dense) return null;
        const query = vector(0, cycle);
        const start = platform.time.monotonicNs();
        var result = try db.search(a, .{
            .index_name = "vec",
            .primary_text_index_name = if (self.text) "text" else null,
            .limit = 10,
            .dense = .{ .vector = &query, .k = 10 },
            .fields = &.{ "page", "revision" },
            .include_all_fields = false,
        });
        defer result.deinit();
        const us = (platform.time.monotonicNs() - start) / std.time.ns_per_us;
        try std.testing.expect(result.hits.len != 0);
        var search: Search = .{ .us = us };
        for (result.hits, 1..) |hit, rank| {
            if (std.mem.eql(u8, hit.id, "row-0")) search.rank = rank;
            const projected = try std.json.parseFromSlice(Expected, a, hit.stored_data orelse return error.MissingUpdatedProjection, opts);
            defer projected.deinit();
            try std.testing.expectEqual(cycle, projected.value.revision);
        }
        // Record an ANN miss without confusing it with a stale vector.
        // Independently require the current vector at cosine one with an
        // exact ID constraint. Keep this outside the measured search.
        if (search.rank != 1) {
            var exact = try db.search(a, .{
                .index_name = "vec",
                .primary_text_index_name = if (self.text) "text" else null,
                .filter_doc_ids = &.{"row-0"},
                .limit = 1,
                .dense = .{ .vector = &query, .k = 1 },
                .search_effort = 1,
            });
            defer exact.deinit();
            try std.testing.expectEqual(1, exact.hits.len);
            try std.testing.expectEqualStrings("row-0", exact.hits[0].id);
            try std.testing.expectApproxEqAbs(@as(f32, 1), exact.hits[0].score orelse return error.MissingVectorScore, 0.00001);
        } else {
            try std.testing.expectApproxEqAbs(@as(f32, 1), result.hits[0].score orelse return error.MissingVectorScore, 0.00001);
        }
        return search;
    }
};

pub fn run(comptime DB: type, path: []const u8) !void {
    const rows = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_ROWS") orelse 128;
    const cycles = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_CYCLES") orelse 3;
    const wait = platform.env.getenvUsize("ANTFLY_BENCH_MEMORY_IDLE_MS") orelse 0;
    if (rows < 10 or rows > 1_000_000 or cycles < 2 or cycles > 1000 or wait > 60_000) return error.InvalidFixture;
    // Keep allocation policy changes in this fixture. Count backing page
    // requests separately from the database's individual allocations.
    const buckets = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_BUCKETS");
    var pages: Counter = .{ .backing = std.heap.page_allocator };
    var heap: std.heap.DebugAllocator(.{ .stack_trace_frames = 0, .safety = false }) = .{ .backing_allocator = pages.allocator() };
    var heap_live = true;
    defer if (heap_live) {
        _ = heap.deinit();
    };
    var counter: Counter = .{
        .backing = if (buckets) heap.allocator() else platform.allocator.processAllocator(std.heap.page_allocator),
        .pages = if (buckets) &pages else null,
    };
    const a = counter.allocator();
    const dense = !platform.env.getenvBool("ANTFLY_BENCH_MEMORY_NO_VECTOR");
    const text = !platform.env.getenvBool("ANTFLY_BENCH_MEMORY_NO_TEXT");
    std.debug.print("memory_config rows={} cycles={} dims={} dense={} text={} wait_ms={}\n", .{ rows, cycles, dims, dense, text, wait });
    var initial: Sample = .{ .phase = "baseline", .cycle = 0 };
    try initial.emit(&counter);
    {
        var manager = Manager.init(.{});
        defer manager.deinit(a);
        var cache = Cache.init(a, 16 * 1024 * 1024);
        cache.attachResourceManager(&manager);
        defer cache.deinit();
        const f: Fixture = .{ .counter = &counter, .manager = &manager, .cache = &cache, .rows = rows, .dense = dense, .text = text };
        var db = try DB.open(a, path, .{
            .resource_manager = &manager,
            .lsm_cache = &cache,
            .ttl_cleanup = .{ .enabled = false },
            .table_storage = .{ .dense_embeddings = .vector_store },
        });
        var open = true;
        defer if (open) db.close();
        try db.setSchemaJson(a,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        if (text) try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
        if (dense) try db.addIndex(.{ .name = "vec", .kind = .dense_vector, .config_json =
            \\{"field":"embedding","dims":128,"metric":"cosine","external":true,"quantization_bits":4}
        });
        for (0..cycles) |cycle| {
            try f.update(&db, cycle);
            try f.sample(&db, cycle, "ack", null);
            try db.waitForCurrentSyncLevel(.full_index);
            try f.sample(&db, cycle, "indexed", try f.verify(&db, cycle));
            if (text) try db.forceCompactTextIndexes();
            try db.runUntilIdle();
            if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_SYNC")) {
                const collect = platform.env.getenvBool("ANTFLY_BENCH_MEMORY_COLLECT");
                try db.sync(collect);
                if (collect and dense) {
                    // A full sync may initiate an incremental mark. Finish it
                    // before measuring the retained, live-only population.
                    for (0..1024) |_| {
                        const stats = (try db.sourceVectorStats()) orelse return error.MissingSourceStore;
                        if (stats.retained_payloads <= rows) break;
                        if (try db.collectSourceVectorGarbage()) break;
                        platform.time.yieldBriefly();
                    } else return error.CollectionDidNotFinish;
                }
            }
            try f.sample(&db, cycle, "consolidated", null);
            // Exercise the manager's ordinary deadlines. A bounded final
            // sample exposes any trim debt left at the idle deadline.
            const start = platform.time.monotonicNs();
            const duration = wait * std.time.ns_per_ms;
            while (true) {
                _ = manager.trimAfterIngest();
                const elapsed = platform.time.monotonicNs() - start;
                if (elapsed >= duration) break;
                platform.time.sleepNs(@min(duration - elapsed, 100 * std.time.ns_per_ms));
            }
            try f.sample(&db, cycle, "idle", null);
            // Explicit experiment only. Keep the ordinary idle sample separate.
            if (platform.env.getenvBool("ANTFLY_BENCH_MEMORY_PURGE")) {
                _ = platform.allocator.reclaimUnusedProcessMemory();
                try f.sample(&db, cycle, "purged", null);
            }
            try f.sample(&db, cycle, "resumed", try f.verify(&db, cycle));
        }
        db.close();
        open = false;
        var released: Sample = .{
            .phase = "db_closed",
            .cycle = cycles,
            .charged = manager.snapshot().memory.used_bytes,
            .cache = cache.currentBytes(),
        };
        try released.emit(&counter);
    }
    heap_live = false;
    try std.testing.expectEqual(std.heap.Check.ok, heap.deinit());
    try std.testing.expectEqual(0, pages.live.load(.monotonic));
    try std.testing.expectEqual(0, pages.blocks.load(.monotonic));
    var final: Sample = .{ .phase = "closed", .cycle = cycles };
    try final.emit(&counter);
    try std.testing.expectEqual(0, final.live);
    try std.testing.expectEqual(0, final.blocks);
    try std.testing.expectEqual(initial.catalogs, final.catalogs);
    try std.testing.expectEqual(initial.catalog_refs, final.catalog_refs);
    try std.testing.expectEqual(initial.views, final.views);
    try std.testing.expectEqual(initial.references, final.references);
    try std.testing.expectEqual(initial.retired, final.retired);
}
