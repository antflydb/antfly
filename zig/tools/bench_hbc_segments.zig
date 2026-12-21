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
//! Usage: train.f32 queries.f32 truth.u64 dims replay|coalesced|lloyd|global rows_per_unit output_dir [width_per_tree [consolidated_width]]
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
const Mode = enum { replay, coalesced, lloyd, global };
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
        return try self.sample();
    }

    fn finish(optional: ?ColdInput, initial: ?bio.Device, name: []const u8, elapsed: u64) !void {
        const self = optional orelse return;
        const delta = try (try self.sample()).difference(initial.?);
        if (delta.reads == 0 or delta.bytes < self.bytes) return error.ColdReadAccountingIncomplete;
        std.debug.print("device stage={s} ns={} reads={} read_bytes={} writes={} write_bytes={}\n", .{ name, elapsed, delta.reads, delta.bytes, delta.writes.?, delta.written.? });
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
            .max_cached_nodes = 32,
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

    fn replay(self: *Segment, batch_size: usize, coalesced: bool) !void {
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
        while (offset < count) {
            const n = @min(count - offset, batch_size);
            const bytes = std.mem.sliceAsBytes(values[0 .. n * dims]);
            if (try self.source.file.?.readPositionalAll(self.source.io, bytes, offset * dims * 4) != bytes.len) return error.InvalidFixture;
            self.source.count = offset + n;
            for (batch[0..n], 0..) |*item, i| item.* = .{
                .vector_id = offset + i + 1,
                .vector = values[i * dims ..][0..dims],
                .metadata = try std.fmt.bufPrint(&keys[i], "doc:{d:0>10}", .{offset + i}),
            };
            if (offset == 0 and (!coalesced or n >= 1024)) {
                try idx.bulkBuildWithMetadataOptions(batch[0..n], .{ .skip_vector_store = true });
            } else {
                try idx.batchApplyOptions(batch[0..n], &.{}, .{
                    .skip_vector_store = true,
                    .assume_absent_ids = true,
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
    const global = segments[0].global;
    const limit = if (global) @as(usize, global_limit) else k;
    var candidates: [2 * global_limit]Hit = undefined;
    var n: usize = 0;
    for (segments) |*seg| {
        const len = @min(limit, seg.source.count);
        var result = try seg.idx.?.searchWithRequest(.{
            .query = query,
            .k = len,
            .search_effort = 0.5,
            .search_width = width,
            .epsilon = 7,
            .rerank_factor = 4,
            .exact_result_scores = !global,
            .load_metadata = false,
        });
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
    parts: []Segment,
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
        if (id != self.next_id or self.current >= self.parts.len) return error.MissingMember;
        const part = &self.parts[self.current];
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
    const stream = mode == .lloyd or mode == .global;
    if (dims < 2 or dims > 16384 or unit == 0 or width == 0 or (!stream and unit > 8192)) return error.InvalidShape;
    const dir = std.Io.Dir.cwd();
    const io = init.io;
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
    if (parts > 64) return error.TooManySegments;
    try dir.createDir(io, args[7], .fromMode(0o700));
    var budget: root.memory_budget = .{ .backing = alloc, .limit = 512 * 1024 * 1024 };
    const segments = try arena.alloc(Segment, parts);
    var loads = std.atomic.Value(u64).init(0);
    var opened: usize = 0;
    defer for (segments[0..opened]) |*seg| seg.close(&budget);
    const cold: ?ColdInput = if (init.environ_map.get("ANTFLY_BENCH_COLD_INPUT_DEVICE")) |dev| .{ .io = io, .file = file, .bytes = @intCast(size), .device = dev } else null;
    const initial = try ColdInput.begin(cold);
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
            .lloyd, .global => try fixture.spooledBuild(idx, seg.source, seg.path, .{ .algorithm = .lloyd }),
            .replay, .coalesced => try seg.replay(unit, mode == .coalesced),
        }
        const built = now();
        const profile = idx.getWriteProfile();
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
    const build_loads = loads.swap(0, .monotonic);
    const scratch = try arena.alloc(f32, dims);
    const expected = try arena.alloc(Top, truth.len);
    const latencies = try arena.alloc(u64, truth.len);
    var matches: usize = 0;
    for (truth, 0..) |ids, i| {
        const began = now();
        expected[i] = try rank(segments, queries[i * dims ..][0..dims], width, scratch);
        latencies[i] = now() - began;
        for (expected[i]) |id| matches += @intFromBool(std.mem.indexOfScalar(u64, &ids, id) != null);
    }
    std.mem.sort(u64, latencies, {}, std.sort.asc(u64));
    std.debug.print("external_reads build={} search={} width_per_tree={}\n", .{ build_loads, loads.load(.monotonic), width });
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
    if (merged_width != 0) try verifyConsolidation(cold, arena, &budget, segments, args[7], .{ .values = &.{}, .count = count, .dims = dims, .io = io, .file = file }, queries, truth, expected, width, merged_width, scratch);
}
