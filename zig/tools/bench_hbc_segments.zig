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

//! Four-bit cosine HBC with one append-only ID range per sealed segment.
//! Usage: train.f32 queries.f32 truth.u64 dims replay|coalesced|attached|lloyd|global|tiered|geometric|stable rows_per_unit output_dir [width_per_tree [consolidated_width]]
//! A unit is a mutation batch for replay, or a sealed partition for Lloyd.
//! Use rows_per_unit >= corpus size for the consolidated Lloyd reference.
const std = @import("std");
const root = @import("antfly_hbc_isolate_root");
const hbc = root.hbc;
const fixture = @import("bench_build_quality.zig");
const now = root.platform_time.monotonicNs;
const alloc = std.heap.smp_allocator;
const k = 100;
const Top = [k]u64;
// global is an ANN experiment: merging estimates from differently trained
// partitions can change the shortlist. Its oracle is exhaustive cosine recall.
const Mode = enum { replay, coalesced, attached, lloyd, global, tiered, geometric, stable };
const global_limit = 2 * k;

// Only the explicit Linux benchmark mode invalidates the private training
// fixture. Leave database files and the rest of the page cache untouched.
const ColdInput = struct {
    file: std.Io.File,
    io: std.Io,
    bytes: usize,
    device: []const u8,
    const bio = root.benchmark_device_io;

    fn sample(self: ColdInput) !bio.Device {
        return bio.Device.sampleFile(self.io, "/sys/fs/cgroup/io.stat", self.device);
    }

    fn begin(optional: ?ColdInput) !?bio.Device {
        const self = optional orelse return null;
        if (comptime @import("builtin").os.tag != .linux) return error.RequiresLinux;
        try self.file.sync(self.io);
        const map = try std.posix.mmap(null, self.bytes, .{ .READ = true }, .{ .TYPE = .SHARED }, self.file.handle, 0);
        defer std.posix.munmap(map);
        const pages = try bio.evictSyncedFixtureIo(alloc, self.io, self.file, map);
        std.debug.print("cold_input pages={} resident=0\n", .{pages});
        return try bio.Device.baselineFile(self.io, "/sys/fs/cgroup/io.stat", self.device);
    }

    fn finish(optional: ?ColdInput, initial: ?bio.Device, name: []const u8, elapsed: u64) !void {
        const self = optional orelse return;
        const delta = try (try self.sample()).difference(initial.?);
        if (delta.reads == 0 or delta.bytes < self.bytes) return error.ColdReadAccountingIncomplete;
        std.debug.print("device stage={s} ns={} reads={} read_bytes={} writes={} write_bytes={}\n", .{ name, elapsed, delta.reads, delta.bytes, delta.writes.?, delta.written.? });
    }
};

// Counters are collected on the measured caller only. In particular, a
// concurrent monitor must never add its query work to the foreground wave.
const Work = struct {
    trees: u64 = 0,
    leaves: u64 = 0,
    scored: u64 = 0,
    scan_bytes: u64 = 0,
    reranked: u64 = 0,
    timings: struct {
        setup_ns: u64 = 0,
        child_expand_ns: u64 = 0,
        leaf_score_ns: u64 = 0,
        native_leaf_lookup_ns: u64 = 0,
        rerank_ns: u64 = 0,
        rerank_vector_load_ns: u64 = 0,
        admission_wait_ns: u64 = 0,
        total_ns: u64 = 0,
    } = .{},
    exact_scored: u64 = 0,
};
threadlocal var observed: ?Work = null;

const Diagnostics = struct {
    enabled: bool,
    device: ?[]const u8,
    io: std.Io,
    io_stat: []const u8 = "/sys/fs/cgroup/io.stat",

    // Only the explicit synthetic cold-exact mode drops the caller's
    // synced training file. Ordinary geometry diagnostics never evict.
    cold_exact: ?ColdInput = null,

    fn buildBaseline(self: Diagnostics) !?ColdInput.bio.Device {
        // io.max may expose a device-only row until the first charged I/O.
        // All samples after the opening boundary require real counters.
        const dev = self.device orelse return null;
        return try ColdInput.bio.Device.baselineFile(self.io, self.io_stat, dev);
    }

    fn sample(self: Diagnostics) !?ColdInput.bio.Device {
        const dev = self.device orelse return null;
        return try ColdInput.bio.Device.sampleFile(self.io, self.io_stat, dev);
    }

    fn ioReport(self: Diagnostics, name: []const u8, before: ?ColdInput.bio.Device) !void {
        const start = before orelse return;
        const change = try (try self.sample()).?.difference(start);
        std.debug.print("cgroup stage={s} reads={} read_bytes={} writes={} write_bytes={}\n", .{ name, change.reads, change.bytes, change.writes.?, change.written.? });
    }

    fn begin(self: Diagnostics, quiet: bool) !?ColdInput.bio.Device {
        if (quiet) _ = try ColdInput.begin(self.cold_exact);
        if (self.enabled) observed = .{};
        return self.sample();
    }

    fn finish(self: Diagnostics, stage: []const u8, start: ?ColdInput.bio.Device, truth: []const Top, ranked: []const Top) !void {
        try self.ioReport(stage, start);
        const w = observed orelse return;
        observed = null;
        var hits10: usize = 0;
        for (truth, ranked) |expected, actual| {
            for (actual[0..10]) |id| hits10 += @intFromBool(std.mem.indexOfScalar(u64, expected[0..10], id) != null);
        }
        std.debug.print("stages stage={s} {f}\n", .{ stage, std.json.fmt(w.timings, .{}) });
        std.debug.print("work stage={s} queries={} hits10={} trees={} leaves={} scored={} scan_bytes={} reranked={} exact_scored={}\n", .{ stage, ranked.len, hits10, w.trees, w.leaves, w.scored, w.scan_bytes, w.reranked, w.exact_scored });
    }

    fn read(ctx: *anyopaque, id: u64, buffer: []f32) ![]const f32 {
        return fixture.Source.loadInto(ctx, id, "", buffer);
    }

    // Run after timed queries and recovery checks. The scan itself fetches
    // every exact vector, so putting this before those stages warms the test.
    fn geometry(self: Diagnostics, stage: []const u8, seg: *Segment) !void {
        if (!self.enabled) return;
        const idx = seg.idx.?;
        var txn = try idx.beginReadTxn();
        defer txn.abort();
        var source = seg.source;
        source.loads = null;
        const info = try idx.inspectGeometry(&txn, idx.metadata.root_node, idx.alloc, source.count *| 2 +| 1, .{ .ctx = &source, .read = read });
        if (info.memberships != seg.source.count) return error.InvalidGeometry;
        std.debug.print("geometry stage={s} {f}\n", .{ stage, std.json.fmt(info, .{}) });
    }
};

test "HBC geometry accepts a fresh cgroup only at build start" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/io.stat", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const diag = Diagnostics{ .enabled = true, .io = io, .device = "253:16", .io_stat = path };
    try tmp.dir.writeFile(io, .{ .sub_path = "io.stat", .data = "253:16\n" });
    const initial = (try diag.buildBaseline()).?;
    try std.testing.expectError(error.UnaccountedBenchmarkDevice, diag.sample());
    try tmp.dir.writeFile(io, .{ .sub_path = "io.stat", .data = "253:16 rios=3 rbytes=4096 wios=1 wbytes=512\n" });
    const current = (try diag.sample()).?;
    try std.testing.expectEqual(current, try current.difference(initial));
    try std.testing.expectEqual(current, (try diag.buildBaseline()).?);
}

// Sample outside the query timer. Cgroup charges can be delayed or include
// concurrent work, so report distributions as observations, never per-file
// attribution. The wave totals remain authoritative.
const QueryIo = struct {
    prior: ?ColdInput.bio.Device,
    reads: []u64,
    bytes: []u64,
    count: usize = 0,

    fn init(arena: std.mem.Allocator, first: ?ColdInput.bio.Device, count: usize) !QueryIo {
        const n = if (first == null) 0 else count;
        return .{ .prior = first, .reads = try arena.alloc(u64, n), .bytes = try arena.alloc(u64, n) };
    }
    fn observe(self: *QueryIo, diag: Diagnostics) !void {
        const previous = self.prior orelse return;
        const current = (try diag.sample()).?;
        const delta = try current.difference(previous);
        self.prior = current;
        self.reads[self.count] = delta.reads;
        self.bytes[self.count] = delta.bytes;
        self.count += 1;
    }
    fn report(self: QueryIo, stage: []const u8) !void {
        if (self.count != self.reads.len) return error.MissingQuery;
        if (self.count == 0) return;
        std.mem.sort(u64, self.reads, {}, std.sort.asc(u64));
        std.mem.sort(u64, self.bytes, {}, std.sort.asc(u64));
        const p95 = (self.count * 95 - 1) / 100;
        std.debug.print("query_io stage={s} queries={} reads_p50={} reads_p95={} bytes_p50={} bytes_p95={}\n", .{ stage, self.count, self.reads[(self.count - 1) / 2], self.reads[p95], self.bytes[(self.count - 1) / 2], self.bytes[p95] });
    }
};

fn orderDigest(rows: []const Top) [64]u8 {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(rows), &hash, .{});
    return std.fmt.bytesToHex(hash, .lower);
}

const Segment = struct {
    source: fixture.Source,
    path: [:0]const u8,
    idx: ?*hbc.HBCIndex = null,
    max_cached_nodes: usize = 32,
    shared_width: bool = false,
    global: bool,

    fn open(self: *Segment, budget: *root.memory_budget) !void {
        const a = budget.allocator();
        const idx = try a.create(hbc.HBCIndex);
        errdefer a.destroy(idx);
        idx.* = try hbc.HBCIndex.open(a, self.path.ptr, .{
            .dims = @intCast(self.source.dims),
            .metric = .cosine,
            .leaf_size = 128,
            .branching_factor = 16,
            .quantization_bits = 4,
            .use_random_ortho_trans = true,
            .storage_backend = .lsm,
            .max_cached_vectors = 0,
            .max_cached_metadata = 0,
            .max_cached_nodes = self.max_cached_nodes,
            .pinned_tree_depth = 0,
            .bulk_build_algo = .recursive,
            .rerank_policy = if (self.global) .never else .boundary,
            .quantizer_seed = 42,
            .kmeans_backend = .cpu,
        });
        errdefer idx.close();
        if ((idx.config.rerank_policy == .never) != self.global) return error.InvalidRerankPolicy;
        if (idx.config.metric != .cosine or idx.config.quantization_bits != 4 or !idx.config.use_random_ortho_trans) return error.InvalidStoredConfig;
        idx.setIo(self.source.io);
        idx.setExternalVectorLoader(&self.source, fixture.Source.load);
        idx.setExternalVectorScratchLoader(&self.source, fixture.Source.loadInto);
        idx.setExternalVectorBatchTransformedMatrixLoader(&self.source, fixture.Source.loadMatrix);
        idx.setBypassExternalVectorCache(true);
        self.idx = idx;
    }

    fn close(self: *Segment, budget: *root.memory_budget) void {
        const idx = self.idx orelse return;
        idx.close();
        budget.allocator().destroy(idx);
        self.idx = null;
    }

    fn replay(self: *Segment, batch_size: usize, coalesced: bool, attached: bool, arrival: usize, stop: ?*std.atomic.Value(bool)) !void {
        const idx = self.idx.?;
        const a = idx.alloc;
        const dims = self.source.dims;
        const values = try a.alloc(f32, batch_size * dims);
        defer a.free(values);
        const batch = try a.alloc(hbc.BatchInsertItem, batch_size);
        defer a.free(batch);
        const keys = try a.alloc([24]u8, batch_size);
        defer a.free(keys);
        const count = self.source.count;
        if (coalesced) try idx.beginBulkIngestSession();
        errdefer if (coalesced) idx.abortBulkIngestSession();
        var offset: usize = 0;
        var available: usize = 0;
        while (offset < count) {
            if (stop) |cancel| if (cancel.load(.acquire)) return error.Cancelled;
            if (available == offset) available = @min(count, available +| arrival);
            const end = (try runs.recordEnd(offset, available, count, batch_size)) orelse {
                available = @min(count, available +| arrival);
                continue;
            };
            const n: usize = @intCast(end - offset);
            const bytes = std.mem.sliceAsBytes(values[0 .. n * dims]);
            if (try self.source.file.?.readPositionalAll(self.source.io, bytes, (self.source.start + offset) * dims * 4) != bytes.len) return error.InvalidFixture;
            self.source.count = offset + n;
            for (batch[0..n], 0..) |*item, i| item.* = .{
                .vector_id = self.source.start + offset + i + 1,
                .vector = values[i * dims ..][0..dims],
                .metadata = try std.fmt.bufPrint(&keys[i], "doc:{d:0>10}", .{self.source.start + offset + i}),
            };
            if (offset == 0 and (!coalesced or n >= 1024)) {
                try idx.bulkBuildWithMetadataOptions(batch[0..n], .{ .skip_vector_store = true });
            } else {
                try idx.batchApplyOptions(batch[0..n], &.{}, .{
                    .skip_vector_store = true,
                    .assume_absent_ids = true,
                    .append_replay_subtree = attached and runs.Policy.attachRecord(available, end, n, idx.config.leaf_size),
                    .centroid_only_routing = coalesced,
                    .allow_quantized_routing = coalesced,
                    .coalesce_leaf_writes = coalesced,
                    .defer_quantized_rebuild = coalesced,
                    .bulk_ingest = coalesced,
                    .defer_leaf_splits_to_batch_finish = coalesced,
                });
            }
            offset += n;
        }
        if (coalesced) try idx.finishBulkIngestSessionWithOptions(.{ .compact = false });
    }

    fn reopen(self: *Segment, budget: *root.memory_budget) !void {
        self.close(budget);
        try self.open(budget);
        const idx = self.idx.?;
        try idx.activateExperimentalPostingReads(self.source.start + self.source.count);
        if (idx.stats().active_count != self.source.count or !(try idx.verifyTreeLinks()).consistent()) return error.InvalidSegment;
    }
};

const Hit = struct {
    id: u64,
    distance: f32,
    fn less(_: void, a: Hit, b: Hit) bool {
        return a.distance < b.distance or (a.distance == b.distance and a.id < b.id);
    }
};

// Never divide k across segments. One range can own the entire global top k.
// The global variant retains 2k estimates instead and reranks only once.
fn rank(segments: []Segment, query: []const f32, width: u32, scratch: []f32) !Top {
    var pointers: [64]*Segment = undefined;
    for (segments, 0..) |*segment, i| pointers[i] = segment;
    return rankPointers(pointers[0..segments.len], query, width, scratch);
}
fn rankPointers(segments: []const *Segment, query: []const f32, width: u32, scratch: []f32) !Top {
    if (segments[0].shared_width and width < segments.len) return error.InvalidWidth;
    const global = segments[0].global;
    const limit = if (global) @as(usize, global_limit) else k;
    var candidates: [2 * global_limit]Hit = undefined;
    var n: usize = 0;
    for (segments, 0..) |seg, ordinal| {
        const len = @min(limit, seg.source.count);
        const req = hbc.SearchRequest{
            .query = query,
            .k = len,
            .search_effort = 0.5,
            // A fragmented tree gets the same total leaf budget as the
            // single tree. Always retain k candidates from every run.
            .search_width = if (seg.shared_width) @intCast(width / segments.len + @as(usize, @intFromBool(ordinal < width % segments.len))) else width,
            .epsilon = 7,
            .rerank_factor = 4,
            .exact_result_scores = !global,
            .load_metadata = false,
        };
        var result = if (observed) |*w| measured: {
            const profiled = try seg.idx.?.searchProfiledRequest(req);
            inline for (@typeInfo(@TypeOf(w.timings)).@"struct".field_names) |field| {
                @field(w.timings, field) += @field(profiled.profile, field);
            }
            w.trees += 1;
            w.leaves += profiled.profile.leaves_explored;
            w.scored += profiled.profile.approx_vectors_scored;
            w.scan_bytes += profiled.profile.leaf_scan_bytes;
            w.reranked += profiled.profile.rerank_candidate_count;
            w.exact_scored += profiled.profile.exact_vectors_scored;
            break :measured profiled.results;
        } else try seg.idx.?.searchWithRequest(req);
        defer result.deinit();
        if (result.getHits().len != len) return error.ShortRanking;
        for (result.getHits(), 0..) |hit, i| {
            const id = hit.vector_id;
            if (id <= seg.source.start or id - seg.source.start > seg.source.count or !std.math.isFinite(hit.distance)) return error.InvalidSegmentHit;
            for (candidates[n..][0..i]) |prior| if (prior.id == id) return error.DuplicateHit;
            candidates[n + i] = .{ .id = id, .distance = hit.distance };
        }
        std.mem.sort(Hit, candidates[0 .. n + len], {}, Hit.less);
        n = @min(limit, n + len);
    }
    if (n < k) return error.ShortRanking;
    if (global) {
        for (candidates[0..n]) |*hit| {
            // Dense one-based synthetic IDs map to contiguous sequence windows.
            // Only this candidate's owning reader may supply the exact bytes.
            const slot = (hit.id - 1) / segments[0].source.count;
            const vector = try fixture.Source.loadInto(&segments[slot].source, hit.id, "", scratch);
            hit.distance = root.vector.distance(query, vector, .cosine);
            if (!std.math.isFinite(hit.distance)) return error.NonFiniteDistance;
        }
        std.mem.sort(Hit, candidates[0..n], {}, Hit.less);
    }
    var ids: Top = undefined;
    for (&ids, candidates[0..k]) |*id, hit| id.* = hit.id;
    return ids;
}

// A sealed append-only run covers exactly its contiguous synthetic ID range.
// Read the actual persisted identities in ascending order with bounded scratch.
// A hole, stale identity or overlapping range invalidates the whole successor.
const Members = struct {
    parts: []Segment = &.{},
    runs: []const *Host.Run = &.{},
    current: usize = 0,
    next_id: u64 = 1,
    txn: ?root.vectorindex.store.NamespaceReadTxn = null,
    keys: [256]?[]const u8 = undefined,
    cursor: usize = 0,
    n: usize = 0,

    fn release(self: *Members) void {
        if (self.txn) |*txn| txn.abort();
        self.txn = null;
    }

    pub fn next(self: *Members, id: u64, expected: []const u8) ![]const u8 {
        if (id != self.next_id or self.current >= self.parts.len + self.runs.len) return error.MissingMember;
        const part = if (self.runs.len > 0) &self.runs[self.current].segment else &self.parts[self.current];
        const end = part.source.start + part.source.count;
        if (self.cursor == self.n) {
            self.release();
            if (id <= part.source.start or id > end) return error.InvalidRange;
            const idx = part.idx.?;
            self.txn = try idx.beginRuntimeReadTxn();
            var ids: [256]u64 = undefined;
            self.cursor = 0;
            self.n = @min(ids.len, end - id + 1);
            for (ids[0..self.n], 0..) |*key, i| key.* = id + i;
            try idx.getMetadataManySortedInTxnUncached(&self.txn.?, ids[0..self.n], self.keys[0..self.n]);
        }
        const key = self.keys[self.cursor] orelse return error.MissingMember;
        if (!std.mem.eql(u8, key, expected)) return error.StaleMember;
        self.cursor += 1;
        self.next_id += 1;
        if (id == end) self.current += 1;
        return key;
    }
};

fn verifyConsolidation(cold: ?ColdInput, arena: std.mem.Allocator, budget: *root.memory_budget, parts: []Segment, path: []const u8, source: fixture.Source, queries: []const f32, truth: []const Top, prior: []const Top, prior_width: u32, width: u32, scratch: []f32) !void {
    const merged_ids = try arena.alloc(Top, truth.len);
    const times = try arena.alloc(u64, truth.len);
    for ([_]bool{ true, false }) |merging| {
        const name = if (merging) "merged" else "fresh";
        var result: [1]Segment = .{.{ .source = source, .global = false, .path = try std.fmt.allocPrintSentinel(arena, "{s}/{s}", .{ path, name }, 0) }};
        const before_io = try ColdInput.begin(cold);
        const started = now();
        const receiver = &result[0];
        try receiver.open(budget);
        defer receiver.close(budget);
        const idx = receiver.idx.?;
        if (merging) {
            var members = Members{ .parts = parts };
            defer members.release();
            try fixture.spoolWithMembers(idx, source, receiver.path, .{ .algorithm = .lloyd }, &members);
            if (members.current != parts.len or members.next_id != source.count + 1) return error.IncompleteMerge;
        } else try fixture.spooledBuild(idx, source, receiver.path, .{ .algorithm = .lloyd });
        idx.setExperimentalPostingAuthorityTransitionPermitted(true);
        try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(source.count, .{ .flatten = true, .make_authoritative = true });
        try receiver.reopen(budget);
        const built = now() - started;
        try ColdInput.finish(cold, before_io, name, built);
        if (merging) {
            // Verify the original readers before retiring them. Publication
            // here is local to the fixture and is deliberately synchronous.
            const old = try rank(parts, queries[0..source.dims], prior_width, scratch);
            if (!std.mem.eql(u64, &old, &prior[0])) return error.PredecessorChanged;
            for (parts) |*seg| seg.close(budget);
        }
        var hits: usize = 0;
        for (truth, 0..) |ids, i| {
            const start = now();
            const actual = try rank(&result, queries[i * source.dims ..][0..source.dims], width, scratch);
            times[i] = now() - start;
            if (merging) merged_ids[i] = actual else if (!std.mem.eql(u64, &merged_ids[i], &actual)) return error.FreshRankingDiffers;
            for (actual) |id| hits += @intFromBool(std.mem.indexOfScalar(u64, &ids, id) != null);
        }
        std.mem.sort(u64, times, {}, std.sort.asc(u64));
        try receiver.reopen(budget);
        for (merged_ids, 0..) |ids, i| {
            const actual = try rank(&result, queries[i * source.dims ..][0..source.dims], width, scratch);
            if (!std.mem.eql(u64, &ids, &actual)) return error.ReopenRankingChanged;
        }
        std.debug.print("ranking stage={s} digest={s}\n", .{ name, orderDigest(merged_ids) });
        std.debug.print("consolidation stage={s} count={} build_reopen_ns={} width={} hits={} total={} p50_ns={} p95_ns={} ordered=true\n", .{ name, source.count, built, width, hits, k * truth.len, times[(times.len - 1) / 2], times[(times.len * 95 - 1) / 100] });
    }
}

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    if (args.len < 8 or args.len > 10) return error.ExpectedTrainQueriesTruthDimsModeUnitOutput;
    const width = if (args.len >= 9) try std.fmt.parseInt(u32, args[8], 10) else 64;
    const merged_width = if (args.len == 10) try std.fmt.parseInt(u32, args[9], 10) else 0;
    if (args.len == 10 and merged_width == 0) return error.InvalidWidth;
    const dims = try std.fmt.parseInt(u32, args[4], 10);
    const mode = std.meta.stringToEnum(Mode, args[5]) orelse return error.InvalidMode;
    const unit = try std.fmt.parseInt(usize, args[6], 10);
    const background = mode == .tiered or mode == .geometric;
    const stream = mode == .lloyd or mode == .global or background;
    const arrival = if (init.environ_map.get("ANTFLY_BENCH_ARRIVAL_ROWS")) |val| try std.fmt.parseInt(usize, val, 10) else unit;
    if (arrival == 0) return error.InvalidShape;
    const record = if (init.environ_map.get("ANTFLY_BENCH_RECORD_ROWS")) |val| try std.fmt.parseInt(usize, val, 10) else @min(1024, unit);
    if (mode == .geometric and (record == 0 or record > 8192 or record > unit)) return error.InvalidShape;
    if (dims < 2 or dims > 16384 or unit == 0 or width == 0 or (!stream and unit > 8192)) return error.InvalidShape;
    const dir = std.Io.Dir.cwd();
    const io = init.io;
    var diag = Diagnostics{
        .enabled = init.environ_map.get("ANTFLY_BENCH_GEOMETRY") != null,
        .device = init.environ_map.get("ANTFLY_BENCH_GEOMETRY_DEVICE"),
        .io = io,
    };
    if (@import("builtin").os.tag != .linux and diag.device != null) return error.RequiresLinux;
    const file = try dir.openFile(io, args[1], .{});
    defer file.close(io);
    const size = try file.length(io);
    const count: usize = @intCast(size / (dims * 4));
    if (count < k or size % (dims * 4) != 0) return error.InvalidFixture;
    const queries = try fixture.read(f32, init, args[2], 64 * 1024 * 1024);
    defer alloc.free(queries);
    const truth = try fixture.read(Top, init, args[3], 8 * 1024 * 1024);
    defer alloc.free(truth);
    if (truth.len == 0 or queries.len != dims * truth.len) return error.InvalidFixture;
    for (truth) |ids| for (ids, 0..) |id, i| {
        if (id == 0 or id > count or std.mem.indexOfScalar(u64, ids[0..i], id) != null) return error.BadOracle;
    };
    const span = if (stream) @min(unit, count) else count;
    const parts = try std.math.divCeil(usize, count, span);
    if (parts > 64 and !background) return error.TooManySegments;
    const resume_index = init.environ_map.get("ANTFLY_BENCH_RESUME") != null;
    const interrupt = if (init.environ_map.get("ANTFLY_BENCH_INTERRUPT_AFTER")) |v| try std.fmt.parseInt(u64, v, 10) else 0;
    if ((resume_index or interrupt != 0) and !background) return error.InvalidMode;
    const memory_mib = if (init.environ_map.get("ANTFLY_BENCH_MEMORY_MIB")) |v| try std.fmt.parseInt(usize, v, 10) else 512;
    if (memory_mib == 0 or memory_mib > 4096) return error.InvalidBudget;
    if (!resume_index) try dir.createDir(io, args[7], .fromMode(0o700));
    var budget: root.memory_budget = .{ .backing = alloc, .limit = memory_mib * 1024 * 1024 };
    const segments = try arena.alloc(Segment, if (background) 0 else parts);
    var loads = std.atomic.Value(u64).init(0);
    var opened: usize = 0;
    defer for (segments[0..opened]) |*seg| seg.close(&budget);
    const cold: ?ColdInput = if (init.environ_map.get("ANTFLY_BENCH_COLD_INPUT_DEVICE")) |dev| .{ .io = io, .file = file, .bytes = @intCast(size), .device = dev } else null;
    if (init.environ_map.get("ANTFLY_BENCH_COLD_EXACT") != null) {
        const dev = diag.device orelse return error.MissingBenchmarkDevice;
        diag.cold_exact = .{ .io = io, .file = file, .bytes = @intCast(size), .device = dev };
    }
    if (background) {
        if (merged_width != 0) return error.InvalidWidth;
        return tiered(arena, .{ .values = &.{}, .dims = dims, .count = count, .file = file, .io = io, .loads = &loads }, queries, truth, unit, width, args[7], &budget, cold, resume_index, interrupt, diag, if (mode == .geometric) record else 0, arrival);
    }
    const initial = try ColdInput.begin(cold);
    const io_start = try diag.buildBaseline();
    const start = now();
    for (segments, 0..) |*seg, i| {
        const first = i * span;
        seg.* = .{
            .global = mode == .global,
            .path = try std.fmt.allocPrintSentinel(arena, "{s}/part-{d}", .{ args[7], i }, 0),
            .source = .{ .values = &.{}, .dims = dims, .file = file, .io = io, .start = first, .loads = &loads, .count = @min(count - first, span) },
        };
        try seg.open(&budget);
        opened += 1;
        const idx = seg.idx.?;
        const before = now();
        switch (mode) {
            .tiered, .geometric => unreachable,
            .lloyd, .global => try fixture.spooledBuild(idx, seg.source, seg.path, .{ .algorithm = .lloyd }),
            .replay, .coalesced, .attached, .stable => try seg.replay(unit, mode != .replay, mode == .attached or mode == .stable, if (mode == .stable) arrival else unit, null),
        }
        const built = now();
        const profile = idx.getWriteProfile();
        if (mode == .attached or mode == .stable) {
            std.debug.print("attached runs={} rows={}\n", .{ profile.appended_run_count, profile.appended_run_rows });
            if (profile.appended_run_count == 0) return error.NoReplaySubtrees;
        }
        idx.setExperimentalPostingAuthorityTransitionPermitted(true);
        const end = first + seg.source.count;
        try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(end, .{ .flatten = true, .make_authoritative = true });
        const published = now();
        try seg.reopen(&budget);
        if (i == 0) std.debug.print("first_segment through={} ready_ns={}\n", .{ end, now() - start });
        std.debug.print("segment through={} build_ns={} publish_ns={} reopen_verify_ns={} split_load_ns={} spool_read={} spool_written={}\n", .{ end, built - before, published - built, now() - published, profile.split_leaf_vector_load_ns, profile.bulk_spool_partition_read_bytes, profile.bulk_spool_partition_bytes });
    }
    const duration = now() - start;
    try ColdInput.finish(cold, initial, "build", duration);
    try diag.ioReport("build", io_start);
    const build_loads = loads.swap(0, .monotonic);
    const scratch = try arena.alloc(f32, dims);
    const expected = try arena.alloc(Top, truth.len);
    const latencies = try arena.alloc(u64, truth.len);
    const measured = try diag.begin(true);
    var samples_io = try QueryIo.init(arena, measured, truth.len);
    var matches: usize = 0;
    for (truth, 0..) |ids, i| {
        const began = now();
        expected[i] = try rank(segments, queries[i * dims ..][0..dims], width, scratch);
        latencies[i] = now() - began;
        try samples_io.observe(diag);
        for (expected[i]) |id| matches += @intFromBool(std.mem.indexOfScalar(u64, &ids, id) != null);
    }
    try diag.finish("search", measured, truth, expected);
    try samples_io.report("search");
    std.mem.sort(u64, latencies, {}, std.sort.asc(u64));
    std.debug.print("external_reads build={} search={} width_per_tree={}\n", .{ build_loads, loads.load(.monotonic), width });
    if (diag.enabled) {
        const warm_samples = try arena.alloc(u64, truth.len);
        const warmed = try diag.begin(false);
        for (expected, 0..) |ids, i| {
            const began = now();
            const actual = try rank(segments, queries[i * dims ..][0..dims], width, scratch);
            warm_samples[i] = now() - began;
            if (!std.mem.eql(u64, &ids, &actual)) return error.WarmRankingChanged;
        }
        try diag.finish("warm", warmed, truth, expected);
        std.mem.sort(u64, warm_samples, {}, std.sort.asc(u64));
        std.debug.print("warm p50_ns={} p95_ns={} ordered=true\n", .{ warm_samples[(truth.len - 1) / 2], warm_samples[(truth.len * 95 - 1) / 100] });
    }
    const restart = now();
    for (segments) |*seg| seg.close(&budget);
    for (segments) |*seg| try seg.reopen(&budget);
    const reopened = now();
    for (expected, 0..) |ids, i| {
        const actual = try rank(segments, queries[i * dims ..][0..dims], width, scratch);
        if (!std.mem.eql(u64, &ids, &actual)) return error.ReopenRankingChanged;
    }
    std.debug.print("trial mode={s} dims={} count={} unit={} parts={} build_reopen_ns={} peak_admitted={} queries={} hits={} total={} p50_ns={} p95_ns={} restart_verify_ns={} ordered=true\n", .{ @tagName(mode), dims, count, unit, parts, duration, budget.peak, truth.len, matches, k * truth.len, latencies[(truth.len - 1) / 2], latencies[(truth.len * 95 - 1) / 100], reopened - restart });
    std.debug.print("ranking stage=build digest={s}\n", .{orderDigest(expected)});
    if (init.environ_map.get("ANTFLY_BENCH_REOPEN_CACHES") != null) {
        if (segments.len != 1 or merged_width != 0) return error.InvalidCacheControl;
        const seg = &segments[0];
        const samples = try arena.alloc(u64, expected.len);
        for ([_]usize{ 0, 32, 512 }) |capacity| {
            seg.max_cached_nodes = capacity;
            try seg.reopen(&budget);
            if (seg.idx.?.config.max_cached_nodes != capacity) return error.CacheConfigurationMismatch;
            _ = loads.swap(0, .monotonic);
            const before_reads = try diag.sample();
            for (expected, 0..) |ids, i| {
                const begin = now();
                const actual = try rank(segments, queries[i * dims ..][0..dims], width, scratch);
                samples[i] = now() - begin;
                if (!std.mem.eql(u64, &ids, &actual)) return error.CacheRankingChanged;
            }
            var stage_buf: [32]u8 = undefined;
            const stage = try std.fmt.bufPrint(&stage_buf, "nodes_{}", .{capacity});
            try diag.ioReport(stage, before_reads);
            std.mem.sort(u64, samples, {}, std.sort.asc(u64));
            std.debug.print("cache stage={s} capacity={} queries={} search_loads={} p95_ns={} peak={} ordered=true\n", .{ stage, capacity, samples.len, loads.load(.monotonic), samples[(samples.len * 95 - 1) / 100], budget.peak });
        }
    }
    if (merged_width == 0) for (segments) |*segment| try diag.geometry("build", segment);
    if (merged_width != 0) try verifyConsolidation(cold, arena, &budget, segments, args[7], .{ .values = &.{}, .count = count, .dims = dims, .io = io, .file = file }, queries, truth, expected, width, merged_width, scratch);
}
const runs = root.vectorindex.hbc_segments;
const Service = runs.Controller(Host);

const Host = struct {
    dir: std.Io.Dir,
    output: []const u8,
    source: fixture.Source,
    budget: *root.memory_budget,
    indeterminate: std.atomic.Value(bool) = .init(false),
    cleanup_failed: std.atomic.Value(bool) = .init(false),
    completed_ns: u64 = 0,
    resumed: bool,
    single: bool,
    record: usize,
    arrival: usize,
    interrupt_after: u64,
    merging: std.atomic.Value(bool) = .init(false),
    paced: std.atomic.Value(bool) = .init(false),
    pauses: usize = 0,
    merged_rows: u64 = 0,
    merged_ns: u64 = 0,

    pub const Run = struct {
        segment: Segment,
        refs: std.atomic.Value(usize) = .init(1),
        retired: std.atomic.Value(bool) = .init(false),
    };
    pub fn retain(_: *Host, run: *Run) void {
        _ = run.refs.fetchAdd(1, .monotonic);
    }
    pub fn retire(_: *Host, run: *Run) void {
        run.retired.store(true, .release);
    }
    pub fn release(self: *Host, run: *Run) void {
        if (run.refs.fetchSub(1, .acq_rel) != 1) return;
        run.segment.close(self.budget);
        if (run.retired.load(.acquire)) std.Io.Dir.cwd().deleteTree(self.source.io, run.segment.path) catch {
            self.cleanup_failed.store(true, .release);
        };
        alloc.free(run.segment.path);
        alloc.destroy(run);
    }
    pub fn persist(self: *Host, layout: *const runs.Layout) !void {
        if (self.indeterminate.load(.acquire)) return error.ReopenRequired;
        const io = self.source.io;
        var bytes: [runs.Layout.max_bytes]u8 = undefined;
        const data = try layout.encode(&bytes);
        var file = try self.dir.createFileAtomic(io, "CURRENT", .{ .replace = true });
        defer file.deinit(io);
        try file.file.writeStreamingAll(io, data);
        try file.file.sync(io);
        // Test abrupt termination between syncing a successor and publication.
        if (self.interrupt_after != 0 and layout.generation == self.interrupt_after +| 1) std.process.exit(86);
        try file.replace(io);
        errdefer self.indeterminate.store(true, .release);
        const directory = std.Io.File{ .handle = self.dir.handle, .flags = .{ .nonblocking = false } };
        try directory.sync(io);
        if (layout.through() == self.source.count and layout.len == 1) self.completed_ns = now();
    }
    fn makeRun(self: *Host, span: runs.Span, reclustered: bool) !*Run {
        if (span.start >= span.end or span.end > self.source.count) return error.InvalidRange;
        const run = try alloc.create(Run);
        errdefer alloc.destroy(run);
        var src = self.source;
        src.start = @intCast(span.start);
        src.count = @intCast(span.end - span.start);
        run.* = .{ .segment = .{ .source = src, .shared_width = self.record != 0, .global = false, .path = try std.fmt.allocPrintSentinel(alloc, "{s}/{s}-{d}-{d}", .{ self.output, if (reclustered) "reclustered" else "tree", span.start, span.end }, 0) } };
        return run;
    }
    const Pacing = struct {
        host: *Host,
        stop: *std.atomic.Value(bool),
        merge: bool,
        last: u64,
    };
    fn check(ptr: *anyopaque) anyerror!void {
        const ctx: *Pacing = @ptrCast(@alignCast(ptr));
        if (ctx.stop.load(.acquire)) return error.Cancelled;
        if (!ctx.merge or !ctx.host.paced.load(.acquire)) return;
        // Always make progress, including when a full run list is
        // backpressuring the publisher. No admission lock is held here.
        if (now() -| ctx.last >= 8 * std.time.ns_per_ms) {
            try ctx.host.source.io.sleep(.fromNanoseconds(2 * std.time.ns_per_ms), .awake);
            ctx.last = now();
            ctx.host.pauses += 1;
            if (ctx.stop.load(.acquire)) return error.Cancelled;
        }
    }
    pub fn build(self: *Host, span: runs.Span, inputs: []const *Run, stop: *std.atomic.Value(bool)) !*Run {
        const start = now();
        if (inputs.len > 0) self.merging.store(true, .release);
        defer if (inputs.len > 0) self.merging.store(false, .release);
        const run = try self.makeRun(span, inputs.len == 1);
        errdefer self.release(run);
        const seg = &run.segment;
        // With an exclusive writer lease and a validated CURRENT, an
        // unpublished build for this same absent range can only be an orphan.
        // Quarantine it rather than opening a partial index as a new run.
        std.Io.Dir.cwd().createDir(self.source.io, seg.path, .fromMode(0o700)) catch |err| {
            if (!self.resumed or err != error.PathAlreadyExists) return err;
            const orphan = try std.fmt.allocPrint(alloc, "{s}/orphan-{d}-{d}-{d}", .{ self.output, span.start, span.end, now() });
            defer alloc.free(orphan);
            try std.Io.Dir.cwd().rename(seg.path, .cwd(), orphan, self.source.io);
            try std.Io.Dir.cwd().createDir(self.source.io, seg.path, .fromMode(0o700));
        };
        errdefer self.retire(run);
        try seg.open(self.budget);
        const idx = seg.idx.?;
        var pacing = Pacing{ .host = self, .stop = stop, .merge = inputs.len != 0, .last = start };
        const options = hbc.HBCIndex.SpoolBuildOptions{ .algorithm = .lloyd, .context = &pacing, .check = check };
        if (inputs.len > 0) {
            var members = Members{ .runs = inputs, .next_id = span.start + 1 };
            defer members.release();
            try fixture.spoolWithMembers(idx, seg.source, seg.path, options, &members);
            if (members.current != inputs.len or members.next_id != span.end + 1) return error.IncompleteMerge;
        } else if (self.record != 0) {
            try seg.replay(@min(self.record, seg.source.count), true, true, self.arrival, stop);
        } else try fixture.spooledBuild(idx, seg.source, seg.path, options);
        try check(&pacing);
        idx.setExperimentalPostingAuthorityTransitionPermitted(true);
        try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(span.end, .{ .flatten = true, .make_authoritative = true });
        try seg.reopen(self.budget);
        if (inputs.len > 0) {
            self.merged_ns += now() - start;
            self.merged_rows += span.size();
        }
        std.debug.print("run start={} end={} inputs={} build_ns={}\n", .{ span.start, span.end, inputs.len, now() - start });
        return run;
    }
    fn recover(self: *Host, epoch: u64) !Service.View {
        const data = try self.dir.readFileAlloc(self.source.io, "CURRENT", alloc, .limited(runs.Layout.max_bytes));
        defer alloc.free(data);
        var view = Service.View{ .layout = try runs.Layout.decode(data, epoch) };
        var count: usize = 0;
        errdefer for (view.runs[0..count]) |run| self.release(run);
        for (view.layout.runs[0..view.layout.len], 0..) |span, i| {
            const run = try self.makeRun(span, self.single and span.generation > 1);
            view.runs[i] = run;
            count += 1;
            try run.segment.open(self.budget);
            try run.segment.reopen(self.budget);
        }
        return view;
    }
};

fn rankView(view: *const Service.View, query: []const f32, width: u32, scratch: []f32) !Top {
    var pointers: [runs.limit]*Segment = undefined;
    for (view.items(), 0..) |run, i| pointers[i] = &run.segment;
    return rankPointers(pointers[0..view.layout.len], query, width, scratch);
}

const Monitor = struct {
    service: *Service,
    queries: []const f32,
    width: u32,
    stop: std.atomic.Value(bool) = .init(false),
    failure: ?anyerror = null,
    samples: [8192]u64 = undefined,
    count: usize = 0,
    during_merge: usize = 0,
    missed: usize = 0,
    fn run(self: *Monitor) void {
        self.observe() catch |err| {
            self.failure = err;
            self.service.stop();
        };
    }
    fn observe(self: *Monitor) !void {
        const dims = self.service.host.source.dims;
        const scratch = try alloc.alloc(f32, dims);
        defer alloc.free(scratch);
        var pressure = runs.SearchPressure{};
        var due = now();
        const period = 500 * std.time.ns_per_ms;
        while (!self.stop.load(.acquire)) {
            {
                const started = now();
                var v = self.service.pin();
                defer v.release(self.service.host);
                if (v.layout.through() >= k) {
                    const q = (self.count % (self.queries.len / dims)) * dims;
                    const merging = self.service.host.merging.load(.acquire);
                    _ = try rankView(&v, self.queries[q..][0..dims], self.width, scratch);
                    const elapsed = now() - started;
                    self.samples[self.count % self.samples.len] = elapsed;
                    self.service.host.paced.store(pressure.sample(elapsed, 50 * std.time.ns_per_ms), .release);
                    self.count += 1;
                    self.during_merge += @intFromBool(merging);
                }
            }
            due += period;
            const done = now();
            if (done > due) {
                const skipped = (done - due + period - 1) / period;
                self.missed += skipped;
                due += skipped * period;
            }
            while (!self.stop.load(.acquire)) {
                const delay = due -| now();
                if (delay == 0) break;
                try self.service.io.sleep(.fromNanoseconds(@intCast(@min(delay, 10 * std.time.ns_per_ms))), .awake);
            }
        }
    }
};

fn sourceEpoch(source: fixture.Source) !u64 {
    // Recovery can only reuse this append-only workload with the identical
    // bytes and dimensionality. Keep this scan outside the construction timer.
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(std.mem.asBytes(&source.dims));
    const buffer = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(buffer);
    var offset: u64 = 0;
    const size = source.count * source.dims * @sizeOf(f32);
    while (offset < size) {
        const part = buffer[0..@min(size - offset, buffer.len)];
        if (try source.file.?.readPositionalAll(source.io, part, offset) != part.len) return error.InvalidFixture;
        hash.update(part);
        offset += part.len;
    }
    const digest = hash.finalResult();
    return std.mem.readInt(u64, digest[0..8], .little);
}

fn tiered(arena: std.mem.Allocator, source: fixture.Source, queries: []const f32, truth: []const Top, unit: usize, width: u32, output: []const u8, budget: *root.memory_budget, cold: ?ColdInput, resume_index: bool, interrupt: u64, diag: Diagnostics, record: usize, arrival: usize) !void {
    const single = record != 0 and unit == source.count;
    if (!single and (unit < k or unit >= source.count or source.count - unit < unit)) return error.RequiresBacklog;
    const io = source.io;
    const dir = try std.Io.Dir.cwd().openDir(io, output, .{ .iterate = true });
    defer dir.close(io);
    const lock = try dir.createFile(io, "OWNER", .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true });
    defer lock.close(io);
    var host = Host{ .dir = dir, .output = output, .source = source, .budget = budget, .resumed = resume_index, .interrupt_after = interrupt, .single = single, .record = record, .arrival = arrival };
    // A recovered run must use the same logical segmentation scheme.
    const epoch = if (record == 0) try sourceEpoch(source) else blk: {
        var hash = std.hash.Wyhash.init(try sourceEpoch(source));
        hash.update("geometry-v1");
        hash.update(std.mem.asBytes(&record));
        hash.update(std.mem.asBytes(&unit));
        break :blk hash.final();
    };
    var service = Service{ .io = io, .host = &host, .live = if (resume_index) try host.recover(epoch) else .{ .layout = .{ .epoch = epoch } } };
    if (single) service.recluster_generation = 1;
    var live = true;
    defer if (live) service.live.release(&host);
    service.high_water = service.live.layout.len;
    const recovered_rows = service.live.layout.through();
    if (resume_index) {
        if (cold != null) return error.InvalidColdResume;
        if (recovered_rows == 0) return error.InvalidRange;
        std.debug.print("resume through={} parts={}\n", .{ recovered_rows, service.live.layout.len });
    }
    var monitor = Monitor{ .service = &service, .queries = queries, .width = width };
    const initial = try ColdInput.begin(cold);
    const io_start = try diag.buildBaseline();
    const start = now();
    if (recovered_rows == source.count and service.live.layout.len == 1) host.completed_ns = start;
    const merger = try std.Thread.spawn(.{}, Service.run, .{&service});
    var joined = false;
    defer if (!joined) {
        service.stop();
        merger.join();
    };
    const reader = try std.Thread.spawn(.{}, Monitor.run, .{&monitor});
    var reader_joined = false;
    defer if (!reader_joined) {
        monitor.stop.store(true, .release);
        reader.join();
    };
    var policy = runs.Policy{ .target = unit, .streaming = resume_index or single };
    var appends: usize = 0;
    var through = recovered_rows;
    var captured: ?Service.View = null;
    defer if (captured) |*view| view.release(&host);
    while (through < source.count) {
        const state = try service.waitForSlot();
        const from = state.through;
        const decision = try policy.decide(source.count, from, state.runs);
        if (decision == .idle) break;
        if (decision != .seal) return error.InvalidDecision;
        const span = runs.Span{ .start = from, .end = @min(from + unit, source.count), .generation = 0 };
        const value = try host.build(span, &.{}, &service.stopping);
        errdefer host.release(value);
        if (record != 0 and span.end == source.count) {
            captured = try service.appendAndPin(value, span, epoch);
        } else try service.publish(value, span, epoch, null);
        if (appends == 0) std.debug.print("first_segment through={} ready_ns={}\n", .{ span.end, now() - start });
        through = span.end;
        appends += 1;
    }
    const all_ready = now() - start;
    std.debug.print("all_searchable through={} ns={}\n", .{ through, all_ready });
    if (captured == null) captured = service.pin();
    const previous = &captured.?;
    const parts = previous.layout.len;
    service.drain();
    try ColdInput.finish(cold, initial, "build", all_ready);
    const scratch = try arena.alloc(f32, source.dims);
    const before_ids = try arena.alloc(Top, truth.len);
    const times = try arena.alloc(u64, truth.len);
    try diag.ioReport("build_with_background", io_start);
    const mixed = try diag.begin(false);
    var before_hits: usize = 0;
    for (truth, 0..) |ids, i| {
        const began = now();
        before_ids[i] = try rankView(previous, queries[i * source.dims ..][0..source.dims], width, scratch);
        times[i] = now() - began;
        for (before_ids[i]) |id| before_hits += @intFromBool(std.mem.indexOfScalar(u64, &ids, id) != null);
    }
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    try diag.finish("pinned_with_background", mixed, truth, before_ids);
    const before_p95 = times[(times.len * 95 - 1) / 100];
    merger.join();
    joined = true;
    if (service.failure) |err| return err;
    monitor.stop.store(true, .release);
    reader.join();
    reader_joined = true;
    if (monitor.failure) |err| return err;
    std.debug.print("pacing pauses={}\n", .{host.pauses});
    const samples = monitor.samples[0..@min(monitor.count, monitor.samples.len)];
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    std.debug.print("traffic probes={} during_merge={} missed={} p95_ns={} max_ns={}\n", .{ monitor.count, monitor.during_merge, monitor.missed, if (samples.len == 0) 0 else samples[(samples.len * 95 - 1) / 100], if (samples.len == 0) 0 else samples[samples.len - 1] });
    if (service.live.layout.len != 1 or service.live.layout.through() != source.count) return error.IncompleteMerge;
    const check_count = if (record != 0) before_ids.len else 1;
    for (before_ids[0..check_count], 0..) |ids, i| {
        const old = try rankView(previous, queries[i * source.dims ..][0..source.dims], width, scratch);
        if (!std.mem.eql(u64, &old, &ids)) return error.PredecessorChanged;
    }
    previous.release(&host);
    captured = null;
    if (host.cleanup_failed.load(.acquire)) return error.RetirementFailed;
    std.debug.print("tiered appends={} max_parts={} merges={} live_merges={} merged_rows={} merge_ns={} consolidated_ns={} retire_ns={}\n", .{ appends, service.high_water, service.merges, service.concurrent_merges, host.merged_rows, host.merged_ns, host.completed_ns - start, now() - start });
    if (cold) |c| try ColdInput.finish(c, initial, "through_merge", now() - start);
    var hits: usize = 0;
    const settled = try diag.begin(true);
    var samples_io = try QueryIo.init(arena, settled, truth.len);
    const exact_start = source.loads.?.load(.monotonic);
    const expected = try arena.alloc(Top, truth.len);
    for (truth, 0..) |ids, i| {
        const began = now();
        expected[i] = try rankView(&service.live, queries[i * source.dims ..][0..source.dims], width, scratch);
        times[i] = now() - began;
        try samples_io.observe(diag);
        for (expected[i]) |id| hits += @intFromBool(std.mem.indexOfScalar(u64, &ids, id) != null);
    }
    try diag.finish("merged", settled, truth, expected);
    try samples_io.report("merged");
    std.debug.print("merged_external_reads search={}\n", .{source.loads.?.load(.monotonic) - exact_start});
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    service.live.release(&host);
    live = false;
    const restart = now();
    var recovered = try host.recover(epoch);
    defer recovered.release(&host);
    const restart_ns = now() - restart;
    if (recovered.layout.len != 1 or recovered.layout.through() != source.count) return error.RecoveryFailed;
    for (expected, 0..) |ids, i| {
        const actual = try rankView(&recovered, queries[i * source.dims ..][0..source.dims], width, scratch);
        if (!std.mem.eql(u64, &ids, &actual)) return error.ReopenRankingChanged;
    }
    try diag.geometry("merged", &recovered.items()[0].segment);
    std.debug.print("trial mode={s} dims={} count={} unit={} parts={} build_reopen_ns={} peak_admitted={} queries={} hits={} total={} p95_ns={} ordered=true\n", .{ if (record == 0) "tiered" else "geometric", source.dims, source.count, unit, parts, all_ready, budget.peak, truth.len, before_hits, truth.len * k, before_p95 });
    std.debug.print("ranking stage=build digest={s}\n", .{orderDigest(before_ids)});
    std.debug.print("consolidation stage=merged count={} width={} hits={} total={} p95_ns={} restart_verify_ns={} ordered=true\n", .{ source.count, width, hits, truth.len * k, times[(times.len * 95 - 1) / 100], restart_ns });
    std.debug.print("ranking stage=merged digest={s}\n", .{orderDigest(expected)});
}
