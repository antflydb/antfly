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

//! Private, read-only DB probe. The observer owns the process and the
//! disposable volume. Never print request fields, paths, IDs or projections.
const std = @import("std");
const platform = @import("antfly_platform");
const types = @import("types.zig");
const Device = @import("../benchmark_device_io.zig").Device;
const SearchIo = @import("../benchmark_device_io.zig").SearchIo;
const now = platform.time.monotonicNs;
const Allocator = std.mem.Allocator;
const Probe = @import("../linked_allocation_probe.zig").Probe;
const Cache = @import("../lsm_backend/mod.zig").Cache;
const Manager = @import("../resource_manager.zig").ResourceManager;
const Event = @import("../lifetime_memory.zig").Event;
const hbc = @import("../hbc_adapter.zig");
const Slabs = @import("../owner_slabs.zig");

// Counters cover only the calling thread while the probe holds its read.
// All hooks in the query path are compiled out of normal binaries.
pub const Preparation = struct {
    identity_ns: u64 = 0,
    pin_ns: u64 = 0,
    predicate_ns: u64 = 0,
    capability_ns: u64 = 0,
    bitmap_ns: u64 = 0,
    text_execute_ns: u64 = 0,
    text_project_ns: u64 = 0,
    snapshot_cache: u64 = 0,
    predicate_lookups: u64 = 0,
    predicate_hits: u64 = 0,
};
pub threadlocal var preparation: ?*Preparation = null;

// The database, shared cache and request allocator can retain different
// allocations. Keep backing ownership stable until the final DB lease,
// result and cache entry have all been released.
const Domain = enum { control, owner, cache, request, request_pages };
const Boundary = enum { opened, searched, db_closed, cache_closed, closed };

fn sampleBacking(domain: Domain, slabs: *Slabs, ledger: ?*Probe, boundary: Boundary, completed: usize) void {
    const mem = platform.process_memory.snapshot();
    const stats = if (ledger) |l| l.snapshot() else null;
    std.debug.print("retained_backing {f}\n", .{std.json.fmt(.{
        .domain = @tagName(domain),
        .phase = @tagName(boundary),
        .completed = completed,
        .anon = if (mem.available and @import("builtin").os.tag == .linux) mem.anonymous_bytes else null,
        .slab_bytes = slabs.committed.load(.monotonic),
        .live = if (stats) |s| s.live else null,
        .directory = @import("../vector_block_store.zig").retainedMetadataBytes(),
    }, .{})});
}

// Keep the allocator ledger out of the default timing arm. Sample only
// after request teardown. These domains overlap and must not be summed.
fn observe(db: anytype, ledger: ?*Probe, completed: usize) void {
    const index = db.core.index_manager;
    const manager = index.resource_manager;
    const stats = if (ledger) |active| active.snapshot() else null;
    if (index.lsm_cache) |cache| {
        const counters = manager.?.lifetimes.snapshot();
        const blocks = cache.snapshotStats();
        const logical = blocks.run_table_block;
        const physical = blocks.run_table_physical_block;
        const tables = blocks.run_table_index;
        std.debug.print("retained_admission {f}\n", .{std.json.fmt(.{
            .completed = completed,
            .high_io = counters.events[@backingInt(Event.high_io)],
            .high_memory = counters.events[@backingInt(Event.high_memory)],
            .first = counters.events[@backingInt(Event.transient_first)],
            .reuse = counters.events[@backingInt(Event.reuse)],
            .scan = counters.events[@backingInt(Event.transient_scan)],
            .hits = logical.hits + physical.hits,
            .misses = logical.misses + physical.misses,
            .transient = logical.transient_serves + physical.transient_serves,
            // Cold data misses and repeated reconstruction of SST indexes
            // have different costs. A block can miss while its index is hot.
            .table = .{
                .hits = tables.hits,
                .misses = tables.misses,
                .loads = tables.inserts + tables.transient_serves,
                .evictions = tables.evictions,
                .bytes = tables.used_bytes,
                .data_bytes = blocks.data_block_used_bytes,
            },
        }, .{})});
    }
    std.debug.print("retained_memory {f}\n", .{std.json.fmt(.{
        .completed = completed,
        .live = if (stats) |s| s.live else null,
        .small = if (stats) |s| s.by_size[0] else null,
        .medium = if (stats) |s| s.by_size[1] else null,
        .large = if (stats) |s| s.by_size[2] else null,
        .origins = if (stats) |s| s.origins else null,
        .unclassified = if (stats) |s| s.origin_missed else null,
        .charged = if (manager) |m| m.snapshot().memory.used_bytes else null,
        .lsm = if (index.lsm_cache) |c| c.currentBytes() else null,
        .maps = if (manager) |m| m.ordinal_maps.total.load(.monotonic) else null,
        .hbc = if (manager) |m| m.sliceStats(.hbc_node_metadata_cache).used_bytes else null,
        .workspace = hbc.retainedWorkspaceBytes(),
        .postings = hbc.hotPostingBytes(),
        .directory = @import("../vector_block_store.zig").retainedMetadataBytes(),
    }, .{})});
}

const Query = struct {
    vector: [768]f32,
    filter: []const u8,
    eligible: []const []const u8,
    expected: []const []const u8,
};

const Pages = struct {
    seen: std.StringHashMapUnmanaged(void) = .empty,
    matched: bool = true,

    fn observe(self: *Pages, a: Allocator, page: []const u8, eligible: []const []const u8, expected: []const []const u8) !void {
        const split = std.mem.lastIndexOf(u8, page, "#page=") orelse return error.InvalidPage;
        for (eligible) |allowed| {
            if (std.mem.eql(u8, allowed, page[0..split])) break;
        } else return error.IneligiblePage;
        // The paper adapter deduplicates page projections in hit order.
        if (self.seen.count() == expected.len) return;
        const i = self.seen.count();
        if (!(try self.seen.getOrPut(a, page)).found_existing and !std.mem.eql(u8, expected[i], page))
            self.matched = false;
    }
};

pub fn checkPages() !void {
    try SearchIo.checkAccounting();
    const a = std.testing.allocator;
    var pages: Pages = .{};
    defer pages.seen.deinit(a);
    const allowed = &.{"a"};
    const expected = &.{ "a#page=3", "a#page=2" };
    try pages.observe(a, "a#page=3", allowed, expected);
    try pages.observe(a, "a#page=3", allowed, expected);
    try pages.observe(a, "a#page=2", allowed, expected);
    try std.testing.expect(pages.matched and pages.seen.count() == 2);
    try std.testing.expectError(error.IneligiblePage, pages.observe(a, "ab#page=4", allowed, expected));
    pages.seen.clearRetainingCapacity();
    try pages.observe(a, "a#page=2", allowed, expected);
    try std.testing.expect(!pages.matched);
}

// The observer reads mincore only while the worker is at a boundary, so
// observer work is outside request latency. A closed pipe cancels the run.
fn fence() !void {
    if (comptime @import("builtin").os.tag != .linux) return error.LinuxOnly;
    var b: [1]u8 = undefined;
    if (std.os.linux.read(0, &b, 1) != 1 or b[0] != '+') return error.ObserverGone;
}

fn probe(db: anytype, text: []const u8, q: Query, request_alloc: Allocator) !bool {
    var arena = std.heap.ArenaAllocator.init(request_alloc);
    defer arena.deinit();
    const a = arena.allocator();
    if (q.expected.len != 20 or q.eligible.len == 0 or q.filter.len == 0) return error.InvalidQuery;
    const request: types.SearchRequest = .{
        .index_name = "vec",
        .primary_text_index_name = text,
        .limit = 100,
        .dense = .{ .vector = &q.vector, .k = 100 },
        .filter_query_json = q.filter,
        .fields = &.{"page"},
        .search_effort = 0.50,
        .include_all_fields = false,
        .profile = true,
    };
    const before = try Device.baseline() orelse return error.MissingBenchmarkDevice;
    var meter: SearchIo = .{ .last = before, .measure_lookups = platform.env.getenvBool("ANTFLY_BENCH_LEAF_LOOKUPS") };
    const trace = platform.env.getenvBool("ANTFLY_BENCH_RETAINED_STAGE_IO");
    if (meter.measure_lookups and !trace) return error.MissingStageMeter;
    if (trace) try meter.attach();
    defer if (trace) meter.detach();
    const warm = platform.env.getenvBool("ANTFLY_BENCH_RETAINED_WARM_PROFILE");
    var phases: Preparation = .{};
    if (warm) preparation = &phases;
    defer preparation = null;
    const cpu_before = if (warm) platform.time.threadCpuNs() orelse return error.MissingThreadClock else 0;
    const start = now();
    var result = try db.searchWithDenseProfile(request_alloc, request);
    const duration = now() -| start;
    defer result.result.deinit();
    const cpu_after = if (warm) platform.time.threadCpuNs() orelse return error.MissingThreadClock else 0;
    const after = try Device.sample() orelse return error.MissingBenchmarkDevice;
    const profile = result.dense_profile orelse return error.MissingProfile;
    const hits = result.result.hits;
    if (hits.len == 0 or hits.len > 100) return error.InvalidHitCount;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    var pages: Pages = .{};
    var ids: std.StringHashMapUnmanaged(void) = .empty;
    for (hits) |hit| {
        if ((try ids.getOrPut(a, hit.id)).found_existing) return error.DuplicateResult;
        const doc = try std.json.parseFromSliceLeaky(std.json.Value, a, hit.stored_data orelse return error.MissingProjection, .{});
        if (doc != .object or doc.object.count() != 1) return error.InvalidProjection;
        const value = doc.object.get("page") orelse return error.MissingPage;
        if (value != .string) return error.BadPage;
        try pages.observe(a, value.string, q.eligible, q.expected);
        const score = hit.score orelse return error.MissingScore;
        for ([_][]const u8{ hit.id, value.string, std.mem.asBytes(&score) }) |part| {
            const len: u64 = part.len;
            digest.update(std.mem.asBytes(&len));
            digest.update(part);
        }
    }
    const matched = pages.matched and pages.seen.count() == q.expected.len;
    // Digests remain in the private observer and are compared across passes.
    std.debug.print("retained_query {f}\n", .{std.json.fmt(.{
        .digest = std.fmt.bytesToHex(digest.finalResult(), .lower),
        .matched = matched,
        .elapsed_ns = duration,
        // These timers are nested. Keep the request's own CPU separate
        // from both elapsed time and work done on helper threads.
        .warm = if (warm) .{
            .thread_cpu_ns = cpu_after -| cpu_before,
            .identity_ns = phases.identity_ns,
            .pin_ns = phases.pin_ns,
            .predicate_ns = phases.predicate_ns,
            .capability_ns = phases.capability_ns,
            .bitmap_ns = phases.bitmap_ns,
            .text_execute_ns = phases.text_execute_ns,
            .text_project_ns = phases.text_project_ns,
            .snapshot_cache = phases.snapshot_cache,
            .predicate_lookups = phases.predicate_lookups,
            .predicate_hits = phases.predicate_hits,
            .db_ns = profile.db_request_ns,
            .access_ns = profile.db_access_wait_ns,
            .prepare_ns = profile.request_prepare_ns,
            .filter_ns = profile.constraint_ns,
            .filter_docs_ns = profile.constraint_docs_ns,
            .filter_keys_ns = profile.constraint_keys_ns,
            .filter_intersect_ns = profile.constraint_intersect_ns,
            .search_ns = profile.total_ns,
            .hbc_index_ns = profile.hbc_index_search_ns,
            .hbc_setup_ns = profile.hbc_setup_ns,
            .hbc_root_ns = profile.hbc_root_load_ns,
            .hbc_expand_ns = profile.hbc_child_expand_ns,
            .hbc_admission_ns = profile.hbc_admission_wait_ns,
            .hbc_filter_candidates = profile.hbc_filter_candidates,
            .hbc_filter_rejected = profile.hbc_filter_rejected,
            .hbc_scored = profile.hbc_approx_vectors_scored,
            .doc_ordinal_ns = profile.doc_ordinal_lookup_ns,
            .doc_key_ns = profile.doc_key_resolve_ns,
            .postprocess_ns = profile.postprocess_ns,
            .finalize_ns = profile.result_finalize_ns,
        } else null,
        .io = try after.difference(before),
        .stage_io = if (trace) try meter.finish(after) else null,
        .lookup_stats = if (meter.measure_lookups) meter.lookup_stats else null,
        .acquisition = if (meter.measure_lookups) meter.acquisition else null,
        .routing = if (meter.measure_lookups) meter.routing else null,
        .leaves = profile.hbc_leaves_explored,
        .ordinal = .{
            .positions = profile.ordinal_lookups,
            .hits = profile.ordinal_cache_hits,
            .ranges = profile.ordinal_range_lookups,
            .windows = profile.ordinal_window_lookups,
            .resolution_ns = profile.constraint_ordinals_ns,
            .hbc_ns = profile.hbc_search_ns,
            .leaf_lookup_ns = profile.hbc_native_leaf_lookup_ns,
            .rerank_ns = profile.hbc_rerank_ns,
        },
        .reranked = profile.hbc_rerank_candidate_count,
        .leaf_ns = profile.hbc_leaf_score_ns,
        .metadata_ns = profile.hbc_rerank_metadata_lookup_ns,
        .artifact_ns = profile.hbc_rerank_artifact_read_ns,
        .projection_ns = profile.load_projected_document_ns,
    }, .{})});
    return matched;
}

/// Only the read-only benchmark uses this extra owner. Open the sibling
/// vector snapshot once, with the foreground manager borrowed until join.
/// Cgroup I/O now includes both owners, never attribute it just to the query.
const PeerOpen = struct {
    path: []const u8,
    manager: *Manager,
    progress: std.atomic.Value(usize) = .init(0),
    stop: std.atomic.Value(bool) = .init(false),
    done: std.atomic.Value(bool) = .init(false),
    failure: ?anyerror = null,
    elapsed: u64 = 0,
    shards: usize = 0,

    fn run(self: *PeerOpen) void {
        defer self.done.store(true, .release);
        self.check() catch |err| {
            self.failure = err;
        };
    }

    fn check(self: *PeerOpen) !void {
        const native = @import("../vector_block_store.zig");
        const a = platform.allocator.processAllocator(std.heap.page_allocator);
        var disk = try @import("../lsm_backend/mod.zig").NativeStorage.init(a, .threaded);
        defer disk.deinit();
        var control = native.OpenControl.recovery(self.manager, .fromAtomic(&self.stop));
        control.progress = &self.progress;
        const start = now();
        var opened = try native.Store.openForAdmission(a, disk.storage(), self.path, .{}, true, null, control);
        defer opened.deinit();
        self.elapsed = now() -| start;
        self.shards = opened.store.manifest_segments.len;
        if (self.shards == 0 or self.progress.load(.acquire) != self.shards) return error.IncompletePeerValidation;
    }
};

pub fn run(comptime DB: type, path: []const u8) !void {
    const a = platform.allocator.processAllocator(std.heap.page_allocator);
    var inputs = std.heap.ArenaAllocator.init(a);
    defer inputs.deinit();
    const mem = inputs.allocator();
    const manifest = platform.env.getenv("ANTFLY_BENCH_RETAINED_PLAN") orelse return error.MissingPlan;
    const raw = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, manifest, mem, .limited(64 * 1024 * 1024));
    const all = try std.json.parseFromSliceLeaky([]const Query, mem, raw, .{});
    const count = platform.env.getenvUsize("ANTFLY_BENCH_RETAINED_QUERIES") orelse all.len;
    const passes = platform.env.getenvUsize("ANTFLY_BENCH_RETAINED_PASSES") orelse 2;
    if (count == 0 or count > all.len or all.len > 4096 or passes == 0 or passes > 8) return error.InvalidSample;
    const start = now();
    const stride = platform.env.getenvUsize("ANTFLY_BENCH_RETAINED_MEMORY_STRIDE") orelse 0;
    const tracking = platform.env.getenvBool("ANTFLY_BENCH_RETAINED_ALLOCATIONS");
    if (stride > count or (tracking and stride == 0)) return error.InvalidSample;
    const requested = platform.env.getenv("ANTFLY_BENCH_RETAINED_DOMAIN");
    const domain = std.meta.stringToEnum(Domain, requested orelse "control") orelse return error.InvalidMemoryDomain;
    if (requested != null and stride == 0) return error.InvalidMemoryDomain;
    // Keeping the observer above a single allocator is required to count
    // all requests with their original sizes in the allocation comparison.
    if (tracking and domain != .owner and domain != .control) return error.InvalidMemoryDomain;
    var slabs: Slabs = .{ .pages = std.heap.page_allocator, .fallback = if (domain == .request_pages) std.heap.page_allocator else a };
    var probe_alloc = Probe{ .backing = if (domain == .owner) slabs.allocator() else a };
    const ledger = if (tracking) &probe_alloc else null;
    var completed: usize = 0;
    defer {
        slabs.deinit();
        if (requested != null) sampleBacking(domain, &slabs, ledger, .closed, completed);
    }
    if (ledger) |l| try l.enableOrigins(a);
    defer if (ledger) |l| l.releaseOrigins(a);
    const storage_alloc = if (ledger) |l| l.allocator() else probe_alloc.backing;
    // The read-only fixture normally has no shared cache or maintenance
    // worker. Bind both sides of a cache comparison to the same envelope.
    const mib = platform.env.getenvUsize("ANTFLY_BENCH_RETAINED_CACHE_MIB") orelse 0;
    if (mib > 1024 or (mib != 0 and stride == 0)) return error.InvalidCacheProfile;
    const manager = if (mib == 0) null else try a.create(Manager);
    defer if (manager) |m| a.destroy(m);
    if (manager) |m| m.* = Manager.init(@import("db.zig").standaloneResourceManagerOptions(storage_alloc));
    defer if (manager) |m| m.deinit(storage_alloc);
    if (mib == 0 and domain == .cache) return error.InvalidCacheProfile;
    const cache_alloc = if (domain == .cache) slabs.allocator() else storage_alloc;
    var cache = if (mib == 0) null else try Cache.initFallible(cache_alloc, mib * 1024 * 1024);
    defer if (requested != null) sampleBacking(domain, &slabs, ledger, .cache_closed, completed);
    defer if (cache) |*c| c.deinit();
    if (cache) |*c| c.attachResourceManager(manager.?);
    if (cache) |*c| {
        const active = c.navigationEnabled();
        const compact = @import("../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SST_COMPACT_PREFIXES");
        if (active != @import("../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SST_NAVIGATION") or (compact and !active))
            return error.UnavailableNavigationBudget;
        std.debug.print("retained_navigation {f}\n", .{std.json.fmt(.{
            .enabled = active,
            .compact = compact,
            .ceiling = c.combinedLimit(),
        }, .{})});
    }
    const db = try DB.openOwned(storage_alloc, path, .{
        .lsm_cache = if (cache) |*c| c else null,
        .resource_manager = manager,
        .open_mode = .query_readonly,
        .start_optional_runtimes = false,
        .start_index_workers = false,
        .prefer_existing_identity_namespace = true,
        .ttl_cleanup = .{ .enabled = false },
    });
    defer if (requested != null) sampleBacking(domain, &slabs, ledger, .db_closed, completed);
    defer db.closeOwned();
    const request_alloc = if (domain == .request or domain == .request_pages) slabs.allocator() else db.alloc;
    const configs = try db.listIndexes(a);
    defer types.freeIndexConfigs(a, configs);
    var text: ?[]const u8 = null;
    for (configs) |cfg| {
        if (cfg.kind != .full_text) continue;
        if (text != null) return error.AmbiguousTextIndex;
        text = cfg.name;
    }
    const text_name = text orelse return error.MissingTextIndex;
    const open_ns = now() -| start;
    if (stride != 0) observe(db, ledger, 0);
    if (requested != null) sampleBacking(domain, &slabs, ledger, .opened, 0);
    std.debug.print("retained_open {d}\n", .{open_ns});
    try fence();
    var peer: PeerOpen = undefined;
    var initial: usize = 0;
    var worker: ?std.Thread = null;
    defer if (worker) |thread| {
        peer.stop.store(true, .release);
        thread.join();
    };
    if (platform.env.getenv("ANTFLY_BENCH_RETAINED_PEER_OPEN")) |dir| {
        if (dir.len == 0 or manager == null or requested != null or tracking) return error.InvalidPeerOpen;
        peer = .{ .path = dir, .manager = manager.? };
        worker = try std.Thread.spawn(.{}, PeerOpen.run, .{&peer});
        while (peer.progress.load(.acquire) == 0 and !peer.done.load(.acquire))
            platform.time.sleepNs(std.time.ns_per_ms);
        initial = peer.progress.load(.acquire);
    }
    var changed: usize = 0;
    for (0..passes) |pass| {
        for (0..count) |i| {
            // Drive the production pressure sampler between requests, never
            // within timed scoring. It rate-limits its own cgroup reads.
            if (manager) |m| _ = m.trimDuringQueries();
            const scope = if (tracking) Probe.enter(.query) else null;
            defer if (scope) |s| s.leave();
            if (!try probe(db, text_name, all[i * all.len / count], request_alloc)) changed += 1;
            completed += 1;
            if (requested != null and i + 1 == count) sampleBacking(domain, &slabs, ledger, .searched, completed);
            if (stride != 0 and ((i + 1) % stride == 0 or i + 1 == count))
                observe(db, ledger, pass * count + i + 1);
            try fence();
        }
        if (worker) |thread| {
            const concurrent = peer.progress.load(.acquire);
            thread.join();
            worker = null;
            if (peer.failure) |err| return err;
            std.debug.print("retained_peer {f}\n", .{std.json.fmt(.{
                .validated_before_pass = initial,
                .validated_during_pass = concurrent - initial,
                .shards = peer.shards,
                .open_ns = peer.elapsed,
            }, .{})});
        }
    }
    if (changed != 0) return error.ArchivedOrderingMismatch;
}
