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

//! Test-only append-only HBC layout experiment. No production routing changes.
const std = @import("std");
const hbc = @import("hbc_adapter.zig");
const platform = @import("antfly_platform");
const Directory = @import("../common/test_directory.zig").TestDirectory;
const now = platform.time.monotonicNs;
const io = std.testing.io;
const k = 100;
const Top = [k]u64;
const Mode = enum { incremental, replay, bulk, segmented };

/// Inject external payload faults independently of posting and metadata
/// residency. The insertion input remains in memory. Only source lookups
/// after the usual ID, metadata and visibility checks use this private file.
const PayloadFile = struct {
    file: std.Io.File,
    mapping: []align(std.heap.page_size_min) u8,

    fn init(directory: std.Io.Dir, train: []const f32) !PayloadFile {
        if (comptime @import("builtin").os.tag != .linux) return error.RequiresLinux;
        const file = try directory.createFile(io, "exact-payloads", .{ .read = true, .exclusive = true });
        errdefer file.close(io);
        const bytes = std.mem.sliceAsBytes(train);
        try file.writeStreamingAll(io, bytes);
        try file.sync(io);
        const mapping = try std.posix.mmap(null, bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        errdefer std.posix.munmap(mapping);
        try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.RANDOM);
        return .{ .file = file, .mapping = mapping };
    }

    fn deinit(self: *@This()) void {
        if (comptime @import("builtin").os.tag != .linux) unreachable;
        std.posix.munmap(self.mapping);
        self.file.close(io);
    }

    fn evict(self: *@This(), alloc: std.mem.Allocator) !usize {
        return @import("benchmark_device_io.zig").evictMappedFile(alloc, self.file, self.mapping);
    }

    fn measure(self: *@This(), alloc: std.mem.Allocator, probe: *ServingProbe, idx: *hbc.HBCIndex, arm: []const u8, window: usize, phase: []const u8) !void {
        const pages = try self.evict(alloc);
        const saved = probe.cursor;
        defer probe.cursor = saved;
        for ([_]bool{ true, false }) |cold| {
            probe.cursor = 0;
            const initial = (try IoStart.Device.sample()) orelse return error.MissingBenchmarkDevice;
            const start = now();
            var faults: u64 = 0;
            var load_ns: u64 = 0;
            var worst: u64 = 0;
            for (0..probe.expected.len) |_| {
                const sample = try probe.run(idx);
                const work = sample.work orelse return error.NoThreadCounters;
                faults += work.major;
                load_ns += sample.vector_load;
                worst = @max(worst, sample.end - sample.start);
            }
            const duration = now() - start;
            const last = (try IoStart.Device.sample()) orelse return error.MissingBenchmarkDevice;
            const device = try last.difference(initial);
            std.debug.print("checkpoint_payload arm={s} window={} phase={s} cold={} pages={} probes={} ns={} max_ns={} load_ns={} major={} reads={} bytes={}\n", .{
                arm, window, phase, cold, pages, probe.expected.len, duration, worst, load_ns, faults, device.reads, device.bytes,
            });
            if (cold and (device.reads == 0 or device.bytes == 0 or faults == 0)) return error.NoColdPayloadReads;
        }
    }
};

// Each segment may resolve only the prefix supplied to it so far.
const Source = struct {
    // Foreground search and apply share the source. Record calls on their
    // own threads and keep any checkpoint/parallel calls in the remainder.
    threadlocal var local_fetches: u64 = 0;
    items: []const hbc.BatchInsertItem,
    first_id: u64,
    mapped: ?[]const f32 = null,
    payload_advice: bool = false,
    visible: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    lookups: std.atomic.Value(u64) = .init(0),

    fn load(ctx: *anyopaque, alloc: std.mem.Allocator, id: u64, metadata: []const u8) ![]f32 {
        const self: *Source = @ptrCast(@alignCast(ctx));
        return alloc.dupe(f32, try self.resolve(id, metadata));
    }

    // Exercise the sorted metadata path used by the DB's batch loader.
    // Keep the vector copy and the same reference checks in both variants.
    fn batch(ctx: *anyopaque, ids: []const u64, metadata: []const ?[]const u8, views: [][]const f32, scratch: []f32, dims: usize) !void {
        const self: *Source = @ptrCast(@alignCast(ctx));
        if (dims == 0 or ids.len > scratch.len / dims or views.len != ids.len or metadata.len != ids.len) return error.InvalidBatch;
        if (self.payload_advice) {
            const store = @import("vector_block_store.zig");
            const mapped = self.mapped orelse return error.MissingPayload;
            for (ids, metadata, views) |id, bytes, *view| {
                view.* = try self.resolve(id, bytes orelse return error.MissingVectorReference);
                if (view.len != dims) return error.InvalidVectorDimensions;
            }
            var window: store.MappedPayloadWindow = .{};
            var start: usize = 0;
            while (start < ids.len) {
                const plan = window.plan(ids.len - start, now());
                const end = start + plan.count;
                if (plan.advise) {
                    var advice: store.ExactPayloadAdvice = .init();
                    for (views[start..end]) |v| {
                        advice.add(std.mem.sliceAsBytes(mapped), @intFromPtr(v.ptr) - @intFromPtr(mapped.ptr), dims * @sizeOf(f32));
                    }
                    advice.flush();
                }
                for (views[start..end], start..) |*v, i| {
                    const target = scratch[i * dims ..][0..dims];
                    @memcpy(target, v.*);
                    v.* = target;
                }
                start = end;
            }
            return;
        }
        for (ids, metadata, views, 0..) |id, bytes, *view, i| {
            const vector = try self.resolve(id, bytes orelse return error.MissingVectorReference);
            if (vector.len != dims) return error.InvalidVectorDimensions;
            const target = scratch[i * dims ..][0..dims];
            @memcpy(target, vector);
            view.* = target;
        }
    }

    // Exercise the database's exact distance callback boundary, including
    // transaction-owned metadata. Keep payloads in memory as in batch().
    fn score(ctx: *anyopaque, ids: []const u64, metadata: []const ?[]const u8, query: []const f32, query_measure: f32, metric: @import("antfly_vector").vector.DistanceMetric, distances: []f32, scratch: []f32, dims: usize, workspace: hbc.HBCIndex.ExternalVectorBatchDistanceScratch, _: ?*hbc.SearchProfile) !void {
        if (query.len != dims or distances.len != ids.len or workspace.vector_views.len < ids.len) return error.InvalidBatch;
        const views = workspace.vector_views[0..ids.len];
        try batch(ctx, ids, metadata, views, scratch, dims);
        for (views, distances) |view, *distance|
            distance.* = @import("antfly_vector").vector.distanceToQuery(query, query_measure, view, metric);
    }

    fn resolve(self: *Source, id: u64, metadata: []const u8) ![]const f32 {
        if (id < self.first_id or id - self.first_id >= @min(self.items.len, self.visible.load(.acquire))) return error.OutOfSegmentReference;
        if (!std.mem.eql(u8, metadata, std.mem.asBytes(&id))) return error.MismatchedVectorReference;
        local_fetches +%= 1;
        _ = self.lookups.fetchAdd(1, .monotonic);
        const offset: usize = @intCast(id - self.first_id);
        const input = self.items[offset].vector;
        if (self.mapped) |values| return values[offset * input.len ..][0..input.len];
        return input;
    }
};

const Hit = struct {
    id: u64,
    distance: f32,
    fn less(_: void, a: Hit, b: Hit) bool {
        return a.distance < b.distance or (a.distance == b.distance and a.id < b.id);
    }
};

const Data = struct {
    rows: usize,
    dims: usize,
    train: []f32,
    queries: []f32,
    truth: []Top,
    synthetic_query_offset: ?usize = null,
    signal_foreground: bool = false,

    fn init(alloc: std.mem.Allocator, rows: usize, dims: usize, count: usize) !Data {
        if (rows < 4 * k or rows > 5_000_000 or dims < 2 or dims > 1536 or count == 0 or count > 1000) return error.BadShape;
        const train = try alloc.alloc(f32, rows * dims);
        errdefer alloc.free(train);
        const queries = try alloc.alloc(f32, count * dims);
        errdefer alloc.free(queries);
        return .{ .rows = rows, .dims = dims, .train = train, .queries = queries, .truth = try alloc.alloc(Top, count) };
    }
    fn deinit(self: Data, alloc: std.mem.Allocator) void {
        alloc.free(self.truth);
        alloc.free(self.queries);
        alloc.free(self.train);
    }
    fn synthetic(alloc: std.mem.Allocator) !Data {
        const rows = if (platform.env.getenv("ANTFLY_BENCH_SYNTHETIC_ROWS")) |value| try std.fmt.parseInt(usize, value, 10) else 1024;
        const offset = if (platform.env.getenv("ANTFLY_BENCH_SYNTHETIC_QUERY_OFFSET")) |value| try std.fmt.parseInt(usize, value, 10) else rows;
        if (offset < rows or offset > 5_000_000) return error.BadShape;
        const dims = if (platform.env.getenv("ANTFLY_BENCH_SYNTHETIC_DIMS")) |value| try std.fmt.parseInt(usize, value, 10) else 64;
        var data = try init(alloc, rows, dims, 16);
        errdefer data.deinit(alloc);
        data.synthetic_query_offset = offset;
        // A short reproducer must use the same queries as the longer run.
        // Advance through the omitted suffix without allocating it. Ground
        // truth below still covers only the rows inserted in this run.
        var rand = std.Random.DefaultPrng.init(42);
        for (data.train) |*v| v.* = rand.random().float(f32) * 2 - 1;
        for (0..(offset - rows) * data.dims) |_| _ = rand.random().float(f32);
        for (data.queries) |*v| v.* = rand.random().float(f32) * 2 - 1;
        const hits = try alloc.alloc(Hit, data.rows);
        defer alloc.free(hits);
        for (data.truth, 0..) |*truth, q| {
            const query = data.queries[q * data.dims ..][0..data.dims];
            for (hits, 0..) |*hit, i| {
                const vector = data.train[i * data.dims ..][0..data.dims];
                var dot: f64 = 0;
                var norm: f64 = 0;
                for (query, vector) |x, y| {
                    dot += @as(f64, x) * y;
                    norm += @as(f64, y) * y;
                }
                // The query norm is constant within this ranking.
                hit.* = .{ .id = i + 1, .distance = @floatCast(-dot / @sqrt(norm)) };
            }
            std.mem.sort(Hit, hits, {}, Hit.less);
            for (truth, hits[0..k]) |*id, hit| id.* = hit.id;
        }
        return data;
    }
    fn load(alloc: std.mem.Allocator, path: []const u8) !Data {
        if (@import("builtin").cpu.arch.endian() != .little) return error.UnsupportedEndian;
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        var header: [4]u32 = undefined;
        if (try file.readPositionalAll(io, std.mem.asBytes(&header), 0) != 16 or header[0] != 0x31434248) return error.InvalidHeader;
        const size = 16 +| (@as(u64, header[1]) + header[3]) *| header[2] *| 4 +| @as(u64, header[3]) * @sizeOf(Top);
        if ((try file.stat(io)).size != size) return error.BadSize;
        const data = try init(alloc, header[1], header[2], header[3]);
        errdefer data.deinit(alloc);
        var pos: u64 = 16;
        for ([_][]u8{ std.mem.sliceAsBytes(data.train), std.mem.sliceAsBytes(data.queries), std.mem.sliceAsBytes(data.truth) }) |bytes| {
            if (try file.readPositionalAll(io, bytes, pos) != bytes.len) return error.ShortRead;
            pos += bytes.len;
        }
        for (data.truth) |truth| for (truth, 0..) |id, i| {
            if (id == 0 or id > data.rows or std.mem.indexOfScalar(u64, truth[0..i], id) != null) return error.BadOracle;
        };
        return data;
    }
};

// The oracle may contain more than a local quota in one segment. Even
// exhaustive search cannot recover those IDs after a fixed-width merge.
fn reachable(truth: Top, rows: usize, count: usize, quota: usize) usize {
    var per_tree: [4]usize = @splat(0);
    for (truth) |id| {
        const tree: usize = @intCast((id * count - 1) / rows);
        per_tree[tree] += 1;
    }
    var total: usize = 0;
    for (per_tree) |hits| total += @min(hits, quota);
    return total;
}

// Low-level HBC only uses normalized effort to request complete coverage.
// Exercise the DB resolver explicitly. Keep raw width available for historical
// storage controls. stats() uses the bound read view during concurrent writes.
fn request(idx: *hbc.HBCIndex, query: []const f32, effort: f32, quota: usize) hbc.SearchRequest {
    var req = hbc.SearchRequest{ .query = query, .k = quota, .search_effort = effort };
    if (platform.env.getenvBool("ANTFLY_BENCH_DB_POLICY")) {
        const policy = @import("db/query/search_exec.zig");
        req.search_width = policy.resolveSearchWidth(@intCast(quota), effort, idx.stats());
        req.epsilon = policy.resolveSearchEpsilon(effort);
        req.rerank_factor = policy.resolveRerankFactor(effort);
        req.exact_result_scores = true;
    }
    return req;
}

fn rank(indexes: []hbc.HBCIndex, query: []const f32, rows: usize, effort: f32, quota: usize) !Top {
    var candidates: [4 * k]Hit = undefined;
    for (indexes, 0..) |*idx, i| {
        var result = try idx.searchWithRequest(request(idx, query, effort, quota));
        defer result.deinit();
        if (result.getHits().len != quota) {
            std.debug.print("segment short ranking tree={} count={} required={}\n", .{ i, result.getHits().len, quota });
            return error.ShortRanking;
        }
        for (result.getHits(), 0..) |hit, j| {
            const id = hit.vector_id;
            if (id <= i * rows / indexes.len or id > (i + 1) * rows / indexes.len or !std.math.isFinite(hit.distance)) return error.InvalidSegmentHit;
            for (candidates[i * quota ..][0..j]) |prior| if (prior.id == id) return error.DuplicateHit;
            candidates[i * quota + j] = .{ .id = id, .distance = hit.distance };
        }
    }
    std.mem.sort(Hit, candidates[0 .. indexes.len * quota], {}, Hit.less);
    var ids: Top = undefined;
    for (&ids, candidates[0..k]) |*id, hit| id.* = hit.id;
    return ids;
}

fn measure(alloc: std.mem.Allocator, data: Data, mode: Mode) !void {
    const count: usize = if (mode == .segmented) 4 else 1;
    const quota = if (mode == .segmented) blk: {
        const raw = platform.env.getenv("ANTFLY_SEGMENT_QUOTA") orelse break :blk k;
        const value = try std.fmt.parseInt(usize, raw, 10);
        if (value < k / 4 or value > k) return error.InvalidSegmentQuota;
        break :blk value;
    } else k;
    const dirs = try alloc.alloc(Directory, count);
    defer alloc.free(dirs);
    var created: usize = 0;
    defer for (dirs[0..created]) |*dir| dir.cleanup();
    const external = platform.env.getenvBool("ANTFLY_SEGMENT_EXTERNAL");
    const bypass = external and !platform.env.getenvBool("ANTFLY_SEGMENT_CACHE");
    const effort = if (platform.env.getenv("ANTFLY_SEGMENT_EFFORT")) |arg| try std.fmt.parseFloat(f32, arg) else 0.5;
    if (!std.math.isFinite(effort) or effort < 0 or effort > 1) return error.InvalidEffort;
    const batch_size = if (platform.env.getenv("ANTFLY_SEGMENT_BATCH")) |arg| try std.fmt.parseInt(usize, arg, 10) else 128;
    if (batch_size == 0 or batch_size > data.rows) return error.BadBatchSize;
    const bootstrap = if (mode == .replay) blk: {
        const arg = platform.env.getenv("ANTFLY_SEGMENT_BOOTSTRAP") orelse break :blk batch_size;
        const size = try std.fmt.parseInt(usize, arg, 10);
        if (size == 0 or size > data.rows) return error.BadBootstrapSize;
        break :blk size;
    } else 0;
    const sources = try alloc.alloc(Source, count);
    defer alloc.free(sources);
    const items = try alloc.alloc(hbc.BatchInsertItem, data.rows);
    defer alloc.free(items);
    const indexes = try alloc.alloc(hbc.HBCIndex, count);
    defer alloc.free(indexes);
    var opened: usize = 0;
    defer for (indexes[0..opened]) |*idx| idx.close();
    for (items, 0..) |*item, i| item.* = .{ .vector_id = i + 1, .vector = data.train[i * data.dims ..][0..data.dims] };
    // Empty metadata means no external reference. Each immutable item's ID
    // is stable for the lifetime of the index, including the reopen probe.
    if (external) for (items) |*item| {
        item.metadata = std.mem.asBytes(&item.vector_id);
    };
    const config: hbc.HBCConfig = .{ .dims = @intCast(data.dims), .metric = .cosine, .leaf_size = 128, .branching_factor = 128, .quantization_bits = 4, .use_random_ortho_trans = true, .storage_backend = .lsm };
    const expected = try alloc.alloc(Top, data.truth.len);
    defer alloc.free(expected);
    const times = try alloc.alloc(u64, data.truth.len);
    defer alloc.free(times);
    const start = now();
    var first: u64 = 0;
    for (indexes, dirs, 0..) |*idx, *dir, i| {
        dir.* = try Directory.init("segmented-hbc");
        created += 1;
        idx.* = try hbc.HBCIndex.open(alloc, dir.path().ptr, config);
        opened += 1;
        const part = items[i * items.len / count .. (i + 1) * items.len / count];
        const source = &sources[i];
        source.* = .{ .items = part, .first_id = part[0].vector_id };
        if (external) {
            idx.setExternalVectorLoader(source, Source.load);
            idx.setBypassExternalVectorCache(bypass);
        }
        const step = if (mode == .incremental or mode == .replay) batch_size else part.len;
        var offset: usize = 0;
        while (offset < part.len) {
            const window = if (mode == .replay and offset == 0) bootstrap else step;
            const end = @min(offset + window, part.len);
            source.items = part[0..end];
            const batch = part[offset..end];
            if (mode == .incremental) {
                try idx.batchInsertWithMetadataOptions(batch, .{ .skip_vector_store = external });
            } else if (offset == 0) {
                try idx.bulkBuildWithMetadataOptions(batch, .{ .skip_vector_store = external });
            } else {
                // Match the empty-index bootstrap and subsequent known-new
                // ID path in IndexManager for ordinary append-only batches.
                try idx.batchApplyOptions(batch, &.{}, .{ .skip_vector_store = external, .assume_absent_ids = true });
            }
            if (i == 0 and offset == 0) first = now() - start;
            offset = end;
        }
        if (idx.stats().active_count != part.len) return error.IncompleteSegment;
    }
    const built = now() - start;
    var build_lookups: u64 = 0;
    for (sources) |*source| build_lookups += source.lookups.swap(0, .monotonic);
    var ceiling: usize = 0;
    var correct: usize = 0;
    for (data.truth, 0..) |truth, q| {
        const begin = now();
        expected[q] = try rank(indexes, data.queries[q * data.dims ..][0..data.dims], data.rows, effort, quota);
        times[q] = now() - begin;
        ceiling += reachable(truth, data.rows, count, quota);
        for (expected[q]) |id| correct += @intFromBool(std.mem.indexOfScalar(u64, &truth, id) != null);
    }
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    var query_lookups: u64 = 0;
    for (sources) |*source| query_lookups += source.lookups.swap(0, .monotonic);
    const closing = now();
    for (indexes) |*idx| idx.close();
    opened = 0;
    const opening = now();
    for (indexes, dirs, sources) |*idx, *dir, *source| {
        idx.* = try hbc.HBCIndex.open(alloc, dir.path().ptr, config);
        opened += 1;
        if (external) {
            idx.setExternalVectorLoader(source, Source.load);
            idx.setBypassExternalVectorCache(bypass);
        }
        if (idx.stats().active_count != source.items.len) return error.IncompleteReopen;
    }
    const reopened = now();
    for (expected, 0..) |ids, q| {
        const actual = try rank(indexes, data.queries[q * data.dims ..][0..data.dims], data.rows, effort, quota);
        try std.testing.expectEqualSlices(u64, &ids, &actual);
    }
    var after_reopen_lookups: u64 = 0;
    for (sources) |*source| after_reopen_lookups += source.lookups.load(.monotonic);
    if (correct == 0) return error.NoOracleMatches;
    if (bypass and (query_lookups == 0 or after_reopen_lookups == 0)) return error.ExternalLoaderNotExercised;
    if (correct > ceiling) return error.InvalidRecall;
    std.debug.print("segment_trial mode={s} rows={} dims={} queries={} segments={} first_batch_ns={} build_ns={} p50_ns={} p95_ns={} close_ns={} reopen_ns={} recall_hits={} recall_total={} restart_changes=0 external={} batch={} bootstrap={} build_lookups={} query_lookups={} reopen_lookups={} bypass={} effort={d} merge_candidates={} reachable_hits={}\n", .{ @tagName(mode), data.rows, data.dims, data.truth.len, count, first, built, times[(times.len - 1) / 2], times[(times.len * 95 - 1) / 100], opening - closing, reopened - opening, correct, data.truth.len * k, external, batch_size, bootstrap, build_lookups, query_lookups, after_reopen_lookups, bypass, effort, count * quota, ceiling });
}

pub fn run() !void {
    var state: @import("test_allocator.zig").TestAllocator = .{};
    defer state.deinit();
    const alloc = state.allocator();
    const data = if (platform.env.getenv("ANTFLY_SEGMENT_FIXTURE")) |path| try Data.load(alloc, path) else try Data.synthetic(alloc);
    defer data.deinit(alloc);
    const only = platform.env.getenv("ANTFLY_SEGMENT_MODE");
    if (only) |value| return measure(alloc, data, std.meta.stringToEnum(Mode, value) orelse return error.InvalidMode);
    for ([_]Mode{ .incremental, .replay, .bulk, .segmented }) |mode| try measure(alloc, data, mode);
}

// Keep samples in dispatch order until the builder publishes its timestamps.
// Only the intersection with actual worker execution counts as overlap.
// The fixture is the only publisher. A worker may finish while ingestion
// or the pre-drain ranking probes are in progress, before drain sees it.
pub const BuildPeriods = struct {
    spans: [64][2]u64 = undefined,
    n: usize = 0,
    overflow: bool = false,

    pub fn record(self: *@This(), start: u64, end: u64) void {
        if (self.n == self.spans.len) {
            self.overflow = true;
            return;
        }
        self.spans[self.n] = .{ start, end };
        self.n += 1;
    }

    pub fn collect(self: *const @This(), samples: []const ServingProbe.Sample, pooled: *ServingProbe.Summary) !void {
        if (self.overflow) return error.IncompletePhaseSampling;
        for (samples) |sample| {
            var overlap: u64 = 0;
            var cursor = sample.start;
            for (self.spans[0..self.n]) |span| {
                overlap += @min(sample.end, span[1]) -| @max(cursor, span[0]);
                cursor = @max(cursor, span[1]);
            }
            if (overlap == 0) continue;
            if (pooled.remaining().len == 0) return error.IncompletePhaseSampling;
            pooled.add(sample);
            pooled.overlap_ns += overlap;
        }
    }
};

pub const ServingProbe = struct {
    data: *const Data,
    expected: []const Top,
    pin_request: bool = false,
    cursor: usize = 0,
    last_p95_ns: ?u64 = null,

    // Linux charges file I/O to the submitting thread, in 512-byte
    // units. These counters include read-ahead, exclude helper threads
    // and do not count physical requests. Keep device samples separate.
    pub const Work = struct {
        cpu_ns: u64,
        major: usize,
        read_bytes: u64,
        write_bytes: u64,
        voluntary: usize,
        involuntary: usize,

        pub fn capture() ?@This() {
            if (comptime @import("builtin").os.tag != .linux) return null;
            const usage = std.posix.getrusage(std.os.linux.rusage.THREAD);
            return .{
                .cpu_ns = platform.time.threadCpuNs() orelse return null,
                .major = @intCast(usage.majflt),
                .read_bytes = @as(u64, @intCast(usage.inblock)) * 512,
                .write_bytes = @as(u64, @intCast(usage.oublock)) * 512,
                .voluntary = @intCast(usage.nvcsw),
                .involuntary = @intCast(usage.nivcsw),
            };
        }

        pub fn report(before: ?@This(), after: ?@This(), arm: []const u8, through: u64, phase: []const u8) void {
            const w = delta(before, after) orelse return;
            std.debug.print("checkpoint_thread arm={s} through={} phase={s} read_bytes={} write_bytes={} major={} cpu_ns={}\n", .{ arm, through, phase, w.read_bytes, w.write_bytes, w.major, w.cpu_ns });
        }

        fn delta(before: ?@This(), after: ?@This()) ?@This() {
            const a = before orelse return null;
            const b = after orelse return null;
            if (b.read_bytes < a.read_bytes or b.write_bytes < a.write_bytes or b.major < a.major or b.cpu_ns < a.cpu_ns) return null;
            return .{
                .read_bytes = b.read_bytes - a.read_bytes,
                .write_bytes = b.write_bytes - a.write_bytes,
                .cpu_ns = b.cpu_ns - a.cpu_ns,
                .major = b.major - a.major,
                .voluntary = b.voluntary -| a.voluntary,
                .involuntary = b.involuntary -| a.involuntary,
            };
        }
    };

    pub const Sample = struct {
        work: ?Work = null,
        start: u64,
        end: u64,
        lookup: u64,
        score: u64,
        rerank: u64,
        candidates: u64,
        metadata: u64,
        vector_load: u64,
        scans: u64,
    };

    pub fn run(self: *@This(), idx: *hbc.HBCIndex) !Sample {
        const q = self.cursor % self.expected.len;
        self.cursor += 1;
        const before = Work.capture();
        const start = now();
        // Direct HBC calls bypass the DB foreground session. Exercise the
        // real quiet period and cooperative worker pacing in both arms,
        // including the reader holding the previous ingestion snapshot.
        const manager = if (self.data.signal_foreground) idx.resource_manager orelse return error.MissingResourceManager else null;
        if (manager) |m| m.beginForegroundQuery();
        defer if (manager) |m| m.finishForegroundQuery();
        // The ingestion reader already holds its previous-prefix view.
        // All other phases can measure acquisition per request, including
        // the cost of releasing the reader before returning to the caller.
        var snapshot: ?hbc.HBCIndex.QuerySnapshot = if (self.pin_request)
            idx.captureQuerySnapshot() orelse return error.NoGeneration
        else
            null;
        var answer = blk: {
            if (snapshot) |*pin| pin.activate();
            defer if (snapshot) |*pin| {
                pin.deactivate();
                pin.deinit();
            };
            break :blk try idx.searchProfiledRequest(request(idx, self.data.queries[q * self.data.dims ..][0..self.data.dims], 0.50, k));
        };
        defer answer.results.deinit();
        const end = now();
        const work = Work.delta(before, Work.capture());
        const hits = answer.results.getHits();
        if (hits.len != k) return error.ShortRanking;
        if (idx.external_vector_batch_distance_loader != null and answer.profile.rerank_metadata_vectors_loaded == 0) return error.DistanceLoaderNotExercised;
        for (hits, self.expected[q]) |hit, id| {
            if (hit.vector_id != id or !std.math.isFinite(hit.distance)) return error.ChangedRanking;
        }
        return .{ .work = work, .start = start, .end = end, .lookup = answer.profile.native_leaf_lookup_ns, .score = answer.profile.leaf_score_ns, .rerank = answer.profile.rerank_ns, .candidates = answer.profile.rerank_candidate_count, .metadata = answer.profile.rerank_metadata_lookup_ns, .vector_load = answer.profile.rerank_vector_load_ns, .scans = answer.profile.native_row_scans };
    }

    // Preallocate outside the measured interval. A full buffer invalidates
    // the run rather than silently stopping load partway through a phase.
    pub const limit = 65536;
    pub const Summary = struct {
        extended: ?[]u64 = null,

        times: [256]u64 = undefined,
        n: usize = 0,
        lookup: u64 = 0,
        score: u64 = 0,
        rerank: u64 = 0,
        candidates: u64 = 0,
        metadata: u64 = 0,
        vector_load: u64 = 0,
        scans: u64 = 0,
        overlap_ns: u64 = 0,
        slowest: ?Sample = null,
        accounted: usize = 0,
        read_bytes: u64 = 0,
        write_bytes: u64 = 0,
        major: u64 = 0,

        fn storage(self: *@This()) []u64 {
            return self.extended orelse &self.times;
        }

        pub fn remaining(self: *@This()) []u64 {
            return self.storage()[self.n..];
        }

        pub fn recordOverlap(self: *@This(), sample: Sample, start: u64, end: u64) !void {
            if (@min(sample.end, end) <= @max(sample.start, start)) return;
            if (self.remaining().len == 0) return error.IncompletePhaseSampling;
            self.intersect(sample, start, end);
        }

        pub fn add(self: *@This(), sample: Sample) void {
            if (self.slowest == null or sample.end - sample.start > self.slowest.?.end - self.slowest.?.start)
                self.slowest = sample;
            self.storage()[self.n] = sample.end - sample.start;
            self.n += 1;
            self.lookup += sample.lookup;
            self.score += sample.score;
            self.rerank += sample.rerank;
            self.candidates += sample.candidates;
            self.metadata += sample.metadata;
            self.vector_load += sample.vector_load;
            self.scans += sample.scans;
            if (sample.work) |w| {
                self.accounted += 1;
                self.read_bytes += w.read_bytes;
                self.write_bytes += w.write_bytes;
                self.major += w.major;
            }
        }

        pub fn intersect(self: *@This(), sample: Sample, start: u64, end: u64) void {
            const overlap = @min(sample.end, end) -| @max(sample.start, start);
            if (overlap == 0) return;
            self.overlap_ns += overlap;
            self.add(sample);
        }

        pub fn report(self: *@This(), arm: []const u8, phase: []const u8) void {
            const values = self.storage()[0..self.n];
            std.mem.sort(u64, values, {}, std.sort.asc(u64));
            const p95 = if (self.n >= 20) values[(values.len * 95 - 1) / 100] else null;
            const max = if (self.n > 0) values[values.len - 1] else null;
            // Count complete probes intersecting the phase. Overlapping
            // phase summaries are deliberately not additive.
            if (self.n > 0 and self.accounted == self.n)
                std.debug.print("checkpoint_probe_io arm={s} phase={s} probes={} read_bytes={} write_bytes={} major={}\n", .{ arm, phase, self.n, self.read_bytes, self.write_bytes, self.major });
            if (self.slowest) |s| {
                if (s.work) |work| std.debug.print("checkpoint_slowest arm={s} phase={s} ns={} cpu_ns={} major={} voluntary={} involuntary={} lookup_ns={} score_ns={} vector_load_ns={}\n", .{ arm, phase, s.end - s.start, work.cpu_ns, work.major, work.voluntary, work.involuntary, s.lookup, s.score, s.vector_load });
            }
            std.debug.print("checkpoint_search arm={s} phase={s} probes={} p95_ns={?} max_ns={?} lookup_ns={} score_ns={} rerank_ns={} row_scans={} overlap_ns={} candidates={} metadata_ns={} vector_load_ns={}\n", .{ arm, phase, self.n, p95, max, self.lookup, self.score, self.rerank, self.scans, self.overlap_ns, self.candidates, self.metadata, self.vector_load });
        }
    };

    // Inspect the original issue order only after the timed wave. Retain
    // all equal-duration ranks in the tie count and report the earliest.
    fn reportTail(comptime phase: []const u8, arm: []const u8, window: usize, width: usize, samples: []const Sample, p95: u64) !void {
        var quarters: [4]u64 = @splat(0);
        var first: ?usize = null;
        var ties: usize = 0;
        for (samples, 0..) |s, i| {
            const ns = s.end - s.start;
            quarters[i * 4 / samples.len] += ns;
            if (ns != p95) continue;
            if (first == null) first = i;
            ties += 1;
        }
        const pos = first orelse return error.UnmatchedPercentile;
        const s = samples[pos];
        const w = s.work;
        // Compare the percentile probe with repetitions of the same query
        // on the same published generation, outside the timed search loop.
        if (width == 0 or samples.len % width != 0 or samples.len <= width) return error.InvalidProbeWidth;
        var other_ns: u64 = 0;
        var other_score: u64 = 0;
        var changed: usize = 0;
        var i = pos % width;
        while (i < samples.len) : (i += width) {
            if (i == pos) continue;
            const peer = samples[i];
            other_ns += peer.end - peer.start;
            other_score += peer.score;
            if (peer.candidates != s.candidates or peer.scans != s.scans) changed += 1;
        }
        std.debug.print("checkpoint_" ++ phase ++ "_tail arm={s} window={} pos={} ties={} probes={} ns={} cpu_ns={?} major={?} voluntary={?} involuntary={?} lookup_ns={} score_ns={} rerank_ns={} metadata_ns={} vector_load_ns={} q0_ns={} q1_ns={} q2_ns={} q3_ns={} width={} peers_ns={} peers_score_ns={} changed_work={} candidates={} row_scans={}\n", .{
            arm,      window,      pos,      ties,         samples.len,   p95,         if (w) |v| v.cpu_ns else null, if (w) |v| v.major else null, if (w) |v| v.voluntary else null, if (w) |v| v.involuntary else null,
            s.lookup, s.score,     s.rerank, s.metadata,   s.vector_load, quarters[0], quarters[1],                   quarters[2],                  quarters[3],                      width,
            other_ns, other_score, changed,  s.candidates, s.scans,
        });
    }

    fn wave(self: *@This(), idx: *hbc.HBCIndex, arm: []const u8, phase: []const u8, repeats: usize, out: ?[]Sample) !void {
        self.cursor = 0;
        var stats = Summary{};
        for (0..self.expected.len * repeats) |i| {
            const sample = try self.run(idx);
            stats.add(sample);
            if (out) |buffer| buffer[i] = sample;
        }
        stats.report(arm, phase);
        // report() sorts the complete observed sample.
        self.last_p95_ns = if (stats.n >= 20) stats.times[(stats.n * 95 - 1) / 100] else null;
    }
};

// One pinned query stream per insert round. Its oracle is the previous
// complete prefix. New queries after publication must see the new prefix.
const IngestReader = struct {
    snapshot: hbc.HBCIndex.QuerySnapshot,
    probe: ServingProbe,
    stop: std.atomic.Value(bool) = .init(false),
    started: std.atomic.Value(bool) = .init(false),
    samples: []ServingProbe.Sample,
    n: usize = 0,

    fetches: u64 = 0,

    fn read(self: *@This()) anyerror!void {
        const before = Source.local_fetches;
        defer self.fetches = Source.local_fetches -% before;
        self.snapshot.activate();
        defer self.snapshot.deactivate();
        self.started.store(true, .release);
        while (!self.stop.load(.acquire)) {
            if (self.n == self.samples.len) return error.IncompletePhaseSampling;
            self.samples[self.n] = try self.probe.run(self.snapshot.index);
            self.n += 1;
        }
    }
};

pub const IoStart = struct {
    const Device = @import("benchmark_device_io.zig").Device;
    process: ?platform.process_memory.DiskBytes = null,
    device: ?Device = null,

    pub fn capture() !@This() {
        // The base has already been written. Require an accounted device
        // at both boundaries when device measurement is requested.
        return .{ .device = try Device.sample(), .process = platform.process_memory.processDiskBytes() };
    }
};

pub fn reportIo(arm: []const u8, phase: []const u8, start: IoStart) !void {
    const end = platform.process_memory.processDiskBytes();
    if (start.device) |initial| {
        const last = (try IoStart.Device.sample()) orelse return error.MissingBenchmarkDevice;
        const counters = try last.difference(initial);
        std.debug.print("checkpoint_device arm={s} phase={s} reads={} writes={} read_bytes={} write_bytes={}\n", .{ arm, phase, counters.reads, counters.writes.?, counters.bytes, counters.written.? });
    }
    const before = start.process;
    if (before == null or end == null or end.?.read < before.?.read or end.?.written < before.?.written) {
        std.debug.print("checkpoint_io arm={s} phase={s} unavailable=true\n", .{ arm, phase });
        return;
    }
    std.debug.print("checkpoint_io arm={s} phase={s} read_bytes={} write_bytes={}\n", .{ arm, phase, end.?.read - before.?.read, end.?.written - before.?.written });
}

pub const CheckpointCost = struct {
    wal: u64 = 0,
    segment: u64 = 0,
    build_ns: u64 = 0,
    publish_ns: u64 = 0,
};

fn steadyPass(control: u64, candidate: u64) bool {
    return control > 0 and candidate > 0 and @as(u128, candidate) * 100 < @as(u128, control) * 105;
}

pub fn checkLifecycleGate() !void {
    try @import("benchmark_device_io.zig").checkLifecycleCounters();
    try std.testing.expect(steadyPass(100, 104));
    try std.testing.expect(!steadyPass(100, 105));
    try std.testing.expect(!steadyPass(100, 0));
    var stats = ServingProbe.Summary{};
    const sample: ServingProbe.Sample = .{ .start = 10, .end = 20, .lookup = 0, .score = 0, .rerank = 0, .scans = 0, .metadata = 0, .candidates = 0, .vector_load = 0 };
    var periods = BuildPeriods{};
    periods.record(0, 13);
    periods.record(16, 18);
    var multi = ServingProbe.Summary{};
    try periods.collect(&.{sample}, &multi);
    try std.testing.expectEqual(1, multi.n);
    try std.testing.expectEqual(5, multi.overlap_ns);
    stats.intersect(sample, 0, 10);
    stats.intersect(sample, 20, 30);
    stats.intersect(sample, 15, 25);
    try std.testing.expectEqual(1, stats.n);
    try std.testing.expectEqual(5, stats.overlap_ns);
    try std.testing.expectEqual(10, stats.times[0]);
    var buf: [512]ServingProbe.Sample = undefined;
    var durations: [512]u64 = undefined;
    var long = ServingProbe.Summary{ .extended = &durations };
    for (&buf, 0..) |*slot, i| {
        slot.* = sample;
        if (i >= 400) slot.end = 100;
        try long.recordOverlap(slot.*, 0, 200);
    }
    try std.testing.expectEqual(512, long.n);
    try std.testing.expectEqual(90, durations[511]);
    try long.recordOverlap(sample, 20, 30);
    try std.testing.expectError(error.IncompletePhaseSampling, long.recordOverlap(sample, 10, 20));
}

const CheckpointArm = struct {
    dir: ?Directory = null,
    source: Source = undefined,
    payload: ?PayloadFile = null,
    resources: @import("resource_manager.zig").ResourceManager = undefined,
    index: hbc.HBCIndex = undefined,
    opened: bool = false,

    fn open(self: *@This(), alloc: std.mem.Allocator, config: hbc.HBCConfig, runtime_io: std.Io, batch: bool) !*hbc.HBCIndex {
        self.index = try hbc.HBCIndex.open(alloc, self.dir.?.path().ptr, config);
        self.opened = true;
        self.index.setIo(runtime_io);
        self.index.attachResourceManager(&self.resources);
        self.index.setExternalVectorLoader(&self.source, Source.load);
        if (batch) {
            self.index.setExternalVectorBatchScratchLoader(&self.source, Source.batch);
            if (platform.env.getenvBool("ANTFLY_BENCH_DISTANCE_RERANK"))
                self.index.setExternalVectorBatchDistanceLoader(&self.source, Source.score);
        }
        self.index.setBypassExternalVectorCache(true);
        return &self.index;
    }

    fn close(self: *@This(), alloc: std.mem.Allocator) void {
        if (self.dir) |*dir| {
            if (self.opened) self.index.close();
            self.opened = false;
            self.resources.deinit(alloc);
            if (self.payload) |*payload| payload.deinit();
            dir.cleanup();
            self.dir = null;
        }
    }
};

// Run only on the reopened, quiescent candidate after the lifecycle gates.
// Both orders see the same generation, query, heap policy and expected IDs.
fn compareRefinement(slot: *CheckpointArm, data: *const Data, expected: []const Top, pin: bool) !void {
    const original = slot.resources.dense_refine_mask;
    defer slot.resources.dense_refine_mask = original;
    var samples = [_]ServingProbe.Summary{ .{}, .{} };
    var streams: [2]ServingProbe = @splat(.{ .data = data, .expected = expected, .pin_request = pin });
    for (0..34) |wave| {
        for (0..expected.len) |q| {
            const first = (wave + q) % 2;
            for ([_]usize{ first, 1 - first }) |which| {
                slot.resources.dense_refine_mask = which == 1;
                if (slot.index.nativeRefineMask() != (which == 1)) return error.MissingRefinementControl;
                const sample = try streams[which].run(&slot.index);
                if (wave >= 2) samples[which].add(sample);
            }
        }
    }
    for (&samples, 0..) |*stats, which| {
        if (stats.n != 32 * expected.len or stats.n < 20 or stats.score == 0) return error.InsufficientSteadySamples;
        stats.report("rows", if (which == 0) "scalar_probe" else "mask_probe");
    }
}

fn pairedSearch(slots: []CheckpointArm, data: *const Data, expected: []const Top, phase: []const u8, calibration: bool) !bool {
    var samples = [_]ServingProbe.Summary{ .{}, .{} };
    var streams: [2]ServingProbe = @splat(.{ .data = data, .expected = expected, .pin_request = platform.env.getenvBool("ANTFLY_BENCH_PIN_REQUEST") });
    const start_io = try IoStart.capture();
    for (0..34) |wave| {
        for (0..expected.len) |q| {
            const first = (wave + q) % 2;
            for ([_]usize{ first, 1 - first }) |which| {
                const sample = try streams[which].run(&slots[which].index);
                if (wave >= 2) samples[which].add(sample);
            }
        }
    }
    try reportIo("both", phase, start_io);
    var paired: [2]u64 = undefined;
    for (&samples, 0..) |*stats, which| {
        stats.report(if (which == 0) "defaults" else if (calibration) "defaults_repeat" else "rows", phase);
        if (stats.n < 20) return error.InsufficientSteadySamples;
        paired[which] = stats.times[(stats.n * 95 - 1) / 100];
    }
    const ok = steadyPass(paired[0], paired[1]);
    std.debug.print("checkpoint_{s} defaults_ns={} candidate_ns={} paired_ok={}\n", .{ phase, paired[0], paired[1], ok });
    return ok;
}

// Compare layouts at identical boundaries. The database normally decides
// when to checkpoint. This experiment forces the same prefix in each arm.
// Isolate loss of the file-backed serving set from scan admission and
// background work. Only the synthetic fixture owns the files being evicted.
fn probePostingResidency(comptime Driver: type, idx: *hbc.HBCIndex, data: *const Data, through: usize, expected: []const Top) !void {
    if (expected.len != 8) return error.IncompleteServingSet;
    const digest = std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(expected));
    for ([_][]const u8{ "expose", "promote", "warm", "evicted", "rewarm" }, 0..) |phase, n| {
        const initial = if (n == 3) try Driver.coldBase(idx, through, true) else try IoStart.Device.sample() orelse return error.MissingBenchmarkDevice;
        const start = now();
        var reuses: u64 = 0;
        var scans: u64 = 0;
        var score_ns: u64 = 0;
        for (expected, 0..) |order, i| {
            var answer = try idx.searchProfiledRequest(request(idx, data.queries[i * data.dims ..][0..data.dims], 0.50, k));
            defer answer.results.deinit();
            const hits = answer.results.getHits();
            if (hits.len != k) return error.ShortRanking;
            for (hits, order) |hit, id| if (hit.vector_id != id or !std.math.isFinite(hit.distance)) return error.ChangedRanking;
            reuses += answer.profile.native_directory_reuses;
            scans += answer.profile.native_leaf_scan_hits;
            score_ns += answer.profile.leaf_score_ns;
        }
        const ns = now() - start;
        const end = try IoStart.Device.sample() orelse return error.MissingBenchmarkDevice;
        const delta = try end.difference(initial);
        std.debug.print("posting_residency phase={s} through={} order={x} hits={} reused={} reads={} bytes={} ns={} score_ns={}\n", .{ phase, through, digest, scans, reuses, delta.reads, delta.bytes, ns, score_ns });
        if (scans == 0 or reuses > scans) return error.InvalidServingScan;
        if (n == 3) {
            if (platform.env.getenv("ANTFLY_EXPERIMENT_HOT_POSTING_MIB") != null) {
                if (reuses == 0) return error.NoDirectoryReuse;
            } else if (reuses != 0 or delta.reads == 0) return error.MissingColdControl;
        }
    }
}

// Preserve the native result order, including ties. The independent
// segment benchmark merges sorted candidates and would hide tie changes.
fn scheduleRank(idx: *hbc.HBCIndex, query: []const f32, rows: usize) !Top {
    var result = try idx.searchWithRequest(request(idx, query, 0.5, k));
    defer result.deinit();
    if (result.getHits().len != k) return error.ShortRanking;
    var ids: Top = undefined;
    for (result.getHits(), 0..) |hit, i| {
        if (hit.vector_id == 0 or hit.vector_id > rows or !std.math.isFinite(hit.distance)) return error.InvalidSegmentHit;
        if (std.mem.indexOfScalar(u64, ids[0..i], hit.vector_id) != null) return error.DuplicateHit;
        ids[i] = hit.vector_id;
    }
    return ids;
}

// Alternate the scan path on the same pinned physical layout. Only this
// single-threaded test changes the index flag, between complete queries.
fn measureLogicalScans(idx: *hbc.HBCIndex, data: *const Data, expected: []const Top, cut: usize) !void {
    defer idx.hot_logical_test = true;
    for (0..6) |round| {
        for (0..2) |lane| {
            const hot = (round + lane) % 2 == 1;
            idx.hot_logical_test = hot;
            var hits: u64 = 0;
            var misses: u64 = 0;
            var score: u64 = 0;
            var lookup: u64 = 0;
            var elapsed: u64 = 0;
            for (expected, 0..) |order, i| {
                const start = now();
                var answer = try idx.searchProfiledRequest(request(idx, data.queries[i * data.dims ..][0..data.dims], 0.50, k));
                defer answer.results.deinit();
                elapsed += now() - start;
                const results = answer.results.getHits();
                if (results.len != k) return error.ShortRanking;
                for (results, order) |hit, id| if (hit.vector_id != id or !std.math.isFinite(hit.distance)) return error.ChangedRanking;
                hits += answer.profile.native_leaf_scan_hits;
                misses += answer.profile.native_leaf_misses.get(.delta);
                score += answer.profile.leaf_score_ns;
                lookup += answer.profile.native_leaf_lookup_ns;
            }
            std.debug.print("checkpoint_logical_scan cut={} round={} hot={} queries={} hits={} misses={} score_ns={} lookup_ns={} elapsed_ns={}\n", .{ cut, round, hot, expected.len, hits, misses, score, lookup, elapsed });
        }
    }
}

// Compare the same fully searchable rows before and after flattening. Keep
// these reads outside both the replay and checkpoint timers. Only the
// synthetic focused screen opts in, since probes also warm the input files.
fn focusedWave(alloc: std.mem.Allocator, idx: *hbc.HBCIndex, data: *const Data, reference: []const Top, phase: []const u8) !void {
    const view = idx.postingFrontier() orelse return error.NoFrontier;
    if (view.searchable != data.rows or view.segments != (if (std.mem.eql(u8, phase, "fragmented")) @as(usize, 4) else 1)) return error.UnexpectedRecordLayout;
    const times = try alloc.alloc(u64, reference.len);
    defer alloc.free(times);
    for (0..2) |pass| {
        var hits10: usize = 0;
        var hits100: usize = 0;
        for (reference, data.truth, 0..) |expected_ids, truth, q| {
            const start = now();
            const ids = try scheduleRank(idx, data.queries[q * data.dims ..][0..data.dims], data.rows);
            times[q] = now() - start;
            if (!std.mem.eql(u64, &ids, &expected_ids)) return error.ChangedRanking;
            for (ids, 0..) |id, i| {
                hits100 += @intFromBool(std.mem.indexOfScalar(u64, &truth, id) != null);
                if (i < 10) hits10 += @intFromBool(std.mem.indexOfScalar(u64, truth[0..10], id) != null);
            }
        }
        std.mem.sort(u64, times, {}, std.sort.asc(u64));
        std.debug.print("checkpoint_focused_wave phase={s} pass={} rows={} segments={} queries={} hits10={} hits100={} p50_ns={} p95_ns={}\n", .{
            phase, pass, data.rows, view.segments, reference.len, hits10, hits100, times[(times.len - 1) / 2], times[(times.len * 95 - 1) / 100],
        });
    }
}

// Vary the consolidation schedule independently of capture boundaries.
// A checkpoint cannot change placement, even for later insertions.
fn checkSchedules(comptime Layout: type, comptime Driver: type, alloc: std.mem.Allocator, runtime_io: std.Io, config: hbc.HBCConfig, data: *const Data, items: []hbc.BatchInsertItem, base: usize) !void {
    const count = data.truth.len;
    const step = (items.len - base) / 4;
    const expected = try alloc.alloc(Top, 5 * count);
    defer alloc.free(expected);
    var placement: [5][32]u8 = undefined;
    const streaming = platform.env.getenvBool("ANTFLY_BENCH_SCHEDULE_REPLAY");
    const options: hbc.BatchInsertOptions = if (streaming)
        @import("db/catalog/index_manager.zig").IndexManager.externalReplayOptionsForTest()
    else
        .{ .skip_vector_store = true, .assume_absent_ids = true };
    std.debug.print("checkpoint_schedule_options streaming={} bulk={} coalesce={} deferred_splits={} deferred_codes={}\n", .{
        streaming, options.bulk_ingest, options.coalesce_leaf_writes, options.defer_leaf_splits_to_batch_finish, options.defer_quantized_rebuild,
    });
    const Schedule = enum { every, final_only, deltas, alternate, regroup, records };
    const regroup = if (platform.env.getenv("ANTFLY_BENCH_SCHEDULE_BATCH")) |raw| try std.fmt.parseInt(usize, raw, 10) else 0;
    if (regroup > 8192 or regroup == 128) return error.BadScheduleBatch;
    const journal = streaming and regroup > 128 and regroup % 128 == 0;
    const cap = if (platform.env.getenv("ANTFLY_BENCH_RECORDS_PER_CAPTURE")) |raw| blk: {
        const value = try std.fmt.parseInt(usize, raw, 10);
        if (!journal or value == 0) return error.BadCaptureLimit;
        break :blk value;
    } else 0;
    const record_deltas = platform.env.getenvBool("ANTFLY_BENCH_RECORD_DELTAS");
    if (record_deltas and cap == 0) return error.MissingCaptureLimit;
    // For physical I/O iteration retain the reference, the adverse grouping
    // control and the journal treatment. The default suite still exercises
    // all six schedules. The comparison tool requires explicit opt-in too.
    const focused = platform.env.getenvBool("ANTFLY_BENCH_FOCUSED_REPLAY");
    if (focused and (!record_deltas or cap != 1)) return error.MissingReplayContrast;
    if (focused) std.debug.print("checkpoint_focused schedules=3\n", .{});
    const worker = @import("db/derived/derived_worker.zig");
    const records = (step + 127) / 128;
    const joined = if (journal) try worker.replayCutsForTest(alloc, records, regroup / 128, false) else &.{};
    defer alloc.free(joined);
    const separated = if (journal) try worker.replayCutsForTest(alloc, records, regroup / 128, true) else &.{};
    defer alloc.free(separated);
    if (journal) {
        if (separated.len != records or joined.len >= records) return error.MissingReplayContrast;
        std.debug.print("checkpoint_record_cuts records={} joined={} separated={}\n", .{ records, joined.len, separated.len });
    }
    for ([_]Schedule{ .every, .final_only, .deltas, .alternate, .regroup, .records }) |schedule| {
        if (focused and schedule != .every and schedule != .regroup and schedule != .records) continue;
        if (schedule == .regroup and regroup == 0) continue;
        if (schedule == .records and !journal) continue;
        const final = try alloc.alloc(Top, count);
        defer alloc.free(final);
        var slot = CheckpointArm{
            .dir = try Directory.init("schedule"),
            .resources = @import("resource_manager.zig").ResourceManager.init(.{}),
            .source = .{ .items = items, .first_id = 1, .visible = .init(0) },
        };
        defer slot.close(alloc);
        const idx = try slot.open(alloc, config, runtime_io, false);
        idx.hot_logical_test = record_deltas and schedule == .records and platform.env.getenvBool("ANTFLY_BENCH_HOT_LOGICAL_LEAVES");
        idx.manual_checkpoint_test = true;
        idx.setExperimentalPostingAuthorityTransitionPermitted(true);
        try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(0, .{ .flatten = false, .make_authoritative = true });
        var offset: usize = 0;
        for (0..5) |cut| {
            const through = base + step * cut;
            const cuts: []const u64 = if (journal and cut != 0 and schedule == .regroup)
                joined
            else if (cut != 0 and schedule == .records)
                separated
            else
                &.{};
            const start = offset;
            var batch: usize = 0;
            const limit = if (schedule == .records and cut != 0) cap else 0;
            var captures: usize = 0;
            var route_ns: u64 = 0;
            var finish_ns: u64 = 0;
            var persist_ns: u64 = 0;
            const before = now();
            while (offset < through) {
                try idx.beginExperimentalPostingMutationCapture();
                var session_open = false;
                defer if (session_open) idx.abortStreamingReplaySession();
                if (streaming) {
                    try idx.beginStreamingReplaySession();
                    session_open = true;
                }
                const first = batch;
                const route_start = now();
                while (offset < through and (limit == 0 or batch - first < limit)) : (batch += 1) {
                    const width = if (schedule == .regroup and cut != 0) regroup else 128;
                    if (cuts.len != 0 and batch >= cuts.len) return error.InvalidReplayCut;
                    const end = @min(through, if (cuts.len == 0) offset + width else start + @as(usize, @intCast(cuts[batch])) * 128);
                    if (end <= offset) return error.InvalidReplayCut;
                    slot.source.visible.store(end, .release);
                    try idx.batchApplyOptions(items[offset..end], &.{}, options);
                    offset = end;
                }
                const routed = now();
                if (session_open) {
                    try idx.finishStreamingReplaySessionWithOptions(.{ .compact = false });
                    session_open = false;
                }
                const finished = now();
                try idx.persistExperimentalPostingSidecarAtAppliedSequence(offset, .{});
                const persisted = now();
                route_ns += routed - route_start;
                finish_ns += finished - routed;
                persist_ns += persisted - finished;
                captures += 1;
                const frontier = idx.postingFrontier() orelse return error.NoFrontier;
                if (frontier.durable < offset or frontier.applied != offset or frontier.searchable != offset) return error.UnsearchableSuffix;
            }
            if (cuts.len != 0 and cuts.len != batch) return error.InvalidReplayCut;
            const searchable_ns = now() - before;
            const layout: ?Layout = if (cut == 0 or cut == 4) .full else switch (schedule) {
                .every, .regroup => .full,
                .records => if (record_deltas) .delta else .full,
                .final_only => null,
                .deltas => .delta,
                .alternate => if (cut == 2) .full else .delta,
            };
            if (focused and schedule == .records and cut == 4)
                try focusedWave(alloc, idx, data, expected[4 * count ..], "fragmented");
            const cost = if (layout) |kind| try Driver.publish(idx, kind, through, false) else CheckpointCost{};
            if (focused and schedule == .records and cut == 4)
                try focusedWave(alloc, idx, data, expected[4 * count ..], "consolidated");
            if (journal and cut != 0 and (schedule == .regroup or schedule == .records or schedule == .every)) {
                std.debug.print("checkpoint_record_cost schedule={s} cut={} inserted={} cap={} captures={} batches={} apply_ns={} finish_ns={} persist_ns={} searchable_ns={} wal={} segment={} build_ns={} publish_ns={}\n", .{
                    @tagName(schedule), cut, through - start, limit, captures, batch, route_ns, finish_ns, persist_ns, searchable_ns, cost.wal, cost.segment, cost.build_ns, cost.publish_ns,
                });
            }
            var digest = std.crypto.hash.sha2.Sha256.init(.{});
            {
                var txn = try idx.beginRuntimeReadTxn();
                defer txn.abort();
                for (items[0..through]) |item| {
                    var bytes: [8]u8 = undefined;
                    std.mem.writeInt(u64, &bytes, try idx.getVecLeaf(&txn, item.vector_id), .little);
                    digest.update(&bytes);
                }
            }
            const leaves = digest.finalResult();
            if (schedule == .every) placement[cut] = leaves;
            const same = std.mem.eql(u8, &placement[cut], &leaves);
            var changed: usize = 0;
            var order = std.crypto.hash.sha2.Sha256.init(.{});
            const query_start = now();
            for (expected[cut * count ..][0..count], 0..) |*reference, q| {
                const hits = try scheduleRank(idx, data.queries[q * data.dims ..][0..data.dims], through);
                if (cut == 4) final[q] = hits;
                if (record_deltas and schedule == .records) order.update(std.mem.asBytes(&hits));
                if (schedule == .every) reference.* = hits;
                changed += @intFromBool(!std.mem.eql(u64, reference, &hits));
            }
            std.debug.print("checkpoint_schedule schedule={s} cut={} through={} placement={} queries={} changed={}\n", .{ @tagName(schedule), cut, through, same, count, changed });
            if (record_deltas and schedule == .records) {
                const query_ns = now() - query_start;
                const view = idx.postingFrontier() orelse return error.NoFrontier;
                if (view.segments != (if (cut == 4) @as(usize, 1) else cut + 1) or
                    view.consolidated != through or view.searchable != through) return error.UnexpectedRecordLayout;
                std.debug.print("checkpoint_record_view cut={} through={} segments={} query_ns={} placement_hash={s} order_hash={s}\n", .{
                    cut, through, view.segments, query_ns, std.fmt.bytesToHex(leaves, .lower), std.fmt.bytesToHex(order.finalResult(), .lower),
                });
                if (cut != 0 and idx.hot_logical_test and platform.env.getenvBool("ANTFLY_BENCH_LOGICAL_DELTAS"))
                    try measureLogicalScans(idx, data, expected[cut * count ..][0..count], cut);
            }
            // Different replay grouping is a separate diagnostic. Compare its
            // reopened results with its own live order, even when it diverges.
            if ((schedule != .regroup or cut == 0) and (!same or changed != 0)) return error.CheckpointScheduleDivergence;
        }
        idx.close();
        slot.opened = false;
        const reopened = try slot.open(alloc, config, runtime_io, false);
        try reopened.activateExperimentalPostingReads(items.len);
        if (focused and schedule == .records)
            try focusedWave(alloc, reopened, data, final, "reopened");
        for (final, 0..) |*reference, q| {
            const hits = try scheduleRank(reopened, data.queries[q * data.dims ..][0..data.dims], items.len);
            try std.testing.expectEqualSlices(u64, reference, &hits);
        }
    }
}

pub fn checkpoints(comptime Layout: type, comptime Driver: type) !void {
    var state: @import("test_allocator.zig").TestAllocator = .{};
    defer state.deinit();
    const smp = platform.env.getenvBool("ANTFLY_BENCH_SMP_ALLOCATOR");
    const alloc = if (smp) std.heap.smp_allocator else state.allocator();
    var data = if (platform.env.getenv("ANTFLY_SEGMENT_FIXTURE")) |path| try Data.load(alloc, path) else try Data.synthetic(alloc);
    defer data.deinit(alloc);
    const rows = data.rows;
    const query_hash = std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(data.queries));
    std.debug.print("checkpoint_fixture rows={} dims={} smp_allocator={} db_policy={} query_offset={?} query_hash={x}\n", .{ rows, data.dims, smp, platform.env.getenvBool("ANTFLY_BENCH_DB_POLICY"), data.synthetic_query_offset, query_hash });
    // The default keeps historical runs comparable. A larger common
    // prefix models a small suffix against a mature index.
    const base = if (platform.env.getenv("ANTFLY_CHECKPOINT_PREFIX")) |value| try std.fmt.parseInt(usize, value, 10) else rows / 2;
    if (base < k or base >= rows or (rows - base) % 4 != 0) return error.UnequalCheckpoints;
    const windows = if (platform.env.getenv("ANTFLY_BENCH_WINDOWS")) |value| try std.fmt.parseInt(usize, value, 10) else 1;
    if (windows == 0 or windows > 32 or (rows - base) % (4 * windows) != 0) return error.UnequalCheckpoints;
    const tier = platform.env.getenvBool("ANTFLY_BENCH_TIER_BOUNDARY");
    const rounds = if (tier) @as(usize, 9) else 4 * windows;
    if (tier and (windows != 1 or (rows - base) % rounds != 0)) return error.UnequalCheckpoints;
    const step = (rows - base) / rounds;
    const items = try alloc.alloc(hbc.BatchInsertItem, rows);
    defer alloc.free(items);
    for (items, 0..) |*item, i| {
        item.* = .{ .vector_id = i + 1, .vector = data.train[i * data.dims ..][0..data.dims] };
        item.metadata = std.mem.asBytes(&item.vector_id);
    }
    var config: hbc.HBCConfig = .{ .dims = @intCast(data.dims), .metric = .cosine, .leaf_size = 128, .branching_factor = 128, .quantization_bits = 4, .use_random_ortho_trans = true, .storage_backend = .lsm };
    if (platform.env.getenvBool("ANTFLY_BENCH_EVICT_SERVING_POSTINGS") and platform.env.getenvBool("ANTFLY_BENCH_EVICT_FLAT")) config.centroid_directory_mode = .flat_exact;
    var runtime = std.Io.Threaded.init(alloc, .{});
    defer runtime.deinit();
    const count: usize = @min(8, data.truth.len);
    if (platform.env.getenvBool("ANTFLY_BENCH_CHECKPOINT_SCHEDULES"))
        return checkSchedules(Layout, Driver, alloc, runtime.io(), config, &data, items, base);
    // Separate migrating an established tree from maintaining one that
    // has used native blocks since the first capture.
    const native_base = platform.env.getenvBool("ANTFLY_BENCH_ROW_BASE");
    const lifecycle = platform.env.getenvBool("ANTFLY_BENCH_SEARCH_LIFECYCLE");
    const calibration = lifecycle and platform.env.getenvBool("ANTFLY_BENCH_DEFAULTS_PAIR");
    const reverse = lifecycle and platform.env.getenvBool("ANTFLY_BENCH_ROWS_FIRST");
    const paired_windows = lifecycle and platform.env.getenvBool("ANTFLY_BENCH_PAIR_WINDOWS");
    const compact_sort = lifecycle and !calibration and platform.env.getenvBool("ANTFLY_EXPERIMENT_COMPACT_RERANK_SORT");
    const skip_overflow = lifecycle and !calibration and platform.env.getenvBool("ANTFLY_EXPERIMENT_SKIP_STABLE_OVERFLOW");
    const count_bounds = lifecycle and !calibration and platform.env.getenvBool("ANTFLY_EXPERIMENT_COUNT_RERANK_BOUNDS");
    const mask = lifecycle and !calibration and platform.env.getenvBool("ANTFLY_EXPERIMENT_REFINE_MASK");
    const fused = lifecycle and !calibration and platform.env.getenvBool("ANTFLY_EXPERIMENT_FUSED_NO_COPY");
    if (reverse and calibration) return error.InvalidBenchmarkOrder;
    const pin_request = lifecycle and platform.env.getenvBool("ANTFLY_BENCH_PIN_REQUEST");
    data.signal_foreground = lifecycle and platform.env.getenvBool("ANTFLY_BENCH_FOREGROUND_QUERY");
    if (lifecycle) std.debug.print("checkpoint_request pinned={} foreground={}\n", .{ pin_request, data.signal_foreground });
    const distance = platform.env.getenvBool("ANTFLY_BENCH_DISTANCE_RERANK");
    const batch = lifecycle and platform.env.getenvBool("ANTFLY_BENCH_BATCH_RERANK");
    if (distance and !batch) return error.DistanceRequiresLifecycleBatch;
    if (lifecycle and platform.env.getenvBool("ANTFLY_BENCH_FINE_IDLE_POLL"))
        std.debug.print("checkpoint_idle_poll ms=50\n", .{});
    const disk_payload = platform.env.getenvBool("ANTFLY_BENCH_COLD_PAYLOAD");
    const payload_advice = platform.env.getenvBool("ANTFLY_BENCH_PAYLOAD_ADVICE");
    if (payload_advice and !disk_payload) return error.MissingPayload;
    if (disk_payload and (!distance or paired_windows or calibration)) return error.ColdPayloadRequiresDistanceLifecycle;
    if (mask) std.debug.print("checkpoint_refine_mask enabled=true\n", .{});
    if (lifecycle) std.debug.print("checkpoint_loader mode={s}\n", .{if (distance) "distance" else if (batch) "batch" else "scalar"});
    if (lifecycle) std.debug.print("checkpoint_lifecycle batch_rerank={} native_base={} calibration={} rows_first={} paired_windows={} fused={} count_bounds={} skip_overflow={} compact_sort={} disk_payload={} payload_advice={}\n", .{ batch, native_base, calibration, reverse, paired_windows, fused, count_bounds, skip_overflow, compact_sort, disk_payload, payload_advice });
    const measure_idle = lifecycle or platform.env.getenvBool("ANTFLY_BENCH_DRAIN_ROWS");
    const samples = try alloc.alloc(ServingProbe.Sample, if (lifecycle) ServingProbe.limit else 0);
    defer alloc.free(samples);
    const times = try alloc.alloc(u64, samples.len);
    defer alloc.free(times);
    const worker_times = try alloc.alloc(u64, samples.len * (if (paired_windows) @as(usize, 2) else 1));
    defer alloc.free(worker_times);
    if (!lifecycle and windows != 1) return error.LifecycleRequired;
    const reference = try alloc.alloc([8]Top, rounds + 1);
    defer alloc.free(reference);
    var window_p95: [2][32]u64 = undefined;
    var steady: [2]u64 = .{ 0, 0 };
    // Loader and manager pointers must stay stable across both live arms.
    const slots = try alloc.alloc(CheckpointArm, if (lifecycle) 2 else 1);
    defer alloc.free(slots);
    for (slots) |*slot| slot.* = .{};
    defer for (slots) |*slot| slot.close(alloc);
    var live_ok = true;
    var ingest_ns: [2]u64 = .{ 0, 0 };
    const flatten_chain = platform.env.getenvBool("ANTFLY_BENCH_FLATTEN_CHAIN");
    const cold_suffix = platform.env.getenvBool("ANTFLY_BENCH_COLD_SUFFIX");
    const logical_only = platform.env.getenvBool("ANTFLY_BENCH_LOGICAL_DELTAS");
    const evict_suffix = platform.env.getenvBool("ANTFLY_BENCH_EVICT_SUFFIX");
    const reopen_suffix = platform.env.getenvBool("ANTFLY_BENCH_REOPEN_SUFFIX");
    if (platform.env.getenv("ANTFLY_BENCH_FLATTEN_INTERRUPT")) |fault| {
        if (!cold_suffix or !reopen_suffix or !evict_suffix or logical_only or
            (!std.mem.eql(u8, fault, "drop") and !std.mem.eql(u8, fault, "resume")))
            return error.InvalidInterruptionProfile;
    }
    const prime_suffix = platform.env.getenv("ANTFLY_BENCH_PRIME_SUFFIX");
    const cold_restart = platform.env.getenvBool("ANTFLY_BENCH_COLD_RESTART_SUFFIX");
    if (cold_restart and !(reopen_suffix and evict_suffix)) return error.InvalidColdRestartProfile;
    if (prime_suffix != null and !(reopen_suffix and evict_suffix)) return error.InvalidPrimeProfile;
    if (reopen_suffix and !cold_suffix) return error.InvalidLogicalDeltaProfile;
    if ((logical_only or evict_suffix) and !cold_suffix) return error.InvalidLogicalDeltaProfile;
    if (cold_suffix and (!flatten_chain or !platform.env.getenvBool("ANTFLY_BENCH_COLD_FLATTEN"))) return error.InvalidColdSuffixProfile;
    if (platform.env.getenvBool("ANTFLY_BENCH_COLD_FLATTEN") and !flatten_chain) return error.InvalidFlattenProfile;
    const cold_rows = platform.env.getenvBool("ANTFLY_BENCH_COLD_ROW_CHAIN");
    const transition = platform.env.getenvBool("ANTFLY_BENCH_ROW_TRANSITION");
    const cold_chain = platform.env.getenvBool("ANTFLY_BENCH_COLD_PATCH_CHAIN");
    if (tier and (!flatten_chain or prime_suffix != null or logical_only)) return error.InvalidFlattenProfile;
    if (flatten_chain and (lifecycle or cold_rows or cold_chain or transition or native_base or measure_idle or (!tier and rounds != 4) or platform.env.getenvBool("ANTFLY_BENCH_COLD_PATCH_BASE") or platform.env.getenvBool("ANTFLY_BENCH_EVICT_SERVING_POSTINGS"))) return error.InvalidFlattenProfile;
    if (transition and (lifecycle or cold_chain or cold_rows or native_base or measure_idle or rounds != 4 or platform.env.getenvBool("ANTFLY_BENCH_COLD_PATCH_BASE"))) return error.InvalidTransitionProfile;
    if (cold_chain and (lifecycle or cold_rows or native_base or measure_idle or windows != 1 or
        platform.env.getenvBool("ANTFLY_BENCH_COLD_PATCH_BASE"))) return error.InvalidColdChainProfile;
    if (cold_rows and (lifecycle or !native_base or measure_idle or platform.env.getenvBool("ANTFLY_BENCH_COLD_PATCH_BASE"))) return error.InvalidColdRowProfile;
    // Retain an independent full publication for every boundary. A warm
    // ordinary delta arm would add no reference coverage for this profile.
    const layouts: []const Layout = if (lifecycle) &.{ .defaults, .rows } else if (flatten_chain) &.{ .full, .delta } else if (cold_rows) &.{ .full, .rows } else &.{ .full, .delta, .rows };
    // In diagnostic mode only, advance the two live indexes in lockstep.
    // Each arm keeps its own worker distribution and cumulative accounting.
    var totals = [_]struct { bytes: u64 = 0, apply: u64 = 0, pooled: ServingProbe.Summary = .{} }{ .{}, .{} };
    const passes = if (paired_windows) windows else 1;
    for (0..layouts.len * passes) |turn| {
        const position = turn % layouts.len;
        const pass = turn / layouts.len;
        const arm = if (reverse) 1 - position else position;
        const layout = layouts[arm];
        const label = if (calibration and arm == 1) "defaults_repeat" else @tagName(layout);
        const row_arm = !calibration and layout == .rows;
        const slot = &slots[if (lifecycle) arm else 0];
        defer if (!lifecycle) slot.close(alloc);
        const resources = &slot.resources;
        const source = &slot.source;
        const counters = &totals[if (lifecycle) arm else 0];
        if (pass == 0) {
            slot.dir = try Directory.init("checkpoint-layout");
            slot.resources = @import("resource_manager.zig").ResourceManager.init(.{});
            if (lifecycle) resources.dense_count_rerank_bounds = row_arm and count_bounds;
            if (lifecycle) resources.dense_compact_rerank_sort = row_arm and compact_sort;
            if (lifecycle) resources.dense_skip_stable_overflow = row_arm and skip_overflow;
            if (lifecycle) resources.dense_refine_mask = row_arm and mask;
            if (lifecycle) resources.dense_fused_no_copy = row_arm and fused;
            // Isolate process-wide experimental options from the PR control,
            // including the second defaults arm in calibration runs.
            if (lifecycle and !row_arm) {
                resources.dense_inherit_delta_scans = false;
                resources.dense_cache_wal_nodes = false;
                resources.dense_node_patch_budget = false;
                resources.dense_patch_window = false;
                resources.dense_scan_edges = false;
                resources.dense_lease_batch_metadata = false;
                resources.dense_repack_cache = false;
                resources.dense_directory_cache = false;
            }
            resources.dense_batch_row_repack = row_arm and resources.dense_batch_row_repack;
            resources.dense_defer_age_repack = row_arm and resources.dense_defer_age_repack;
            resources.dense_adaptive_row_idle = row_arm and resources.dense_adaptive_row_idle;
            resources.dense_batch_scalar_metadata = row_arm and platform.env.getenvBool("ANTFLY_EXPERIMENT_BATCH_SCALAR_METADATA");
            resources.dense_stage_hot_rows = row_arm and platform.env.getenvBool("ANTFLY_EXPERIMENT_STAGE_HOT_ROWS");
            resources.dense_delta_metadata_ranges = row_arm and platform.env.getenvBool("ANTFLY_EXPERIMENT_DELTA_METADATA_RANGES");
            if (lifecycle and row_arm) {
                std.debug.print("checkpoint_policy row_lookup={} adaptive_idle={} inherit_scans={} cached_nodes={} window={} nodes={} edges={} repack_cache={} directory_cache={} batch_repack={} defer_age={} packed_wal={} ingest_repack={}\n", .{
                    platform.env.getenvBool("ANTFLY_BENCH_CHECKPOINT_ROW_LOOKUP"), resources.dense_adaptive_row_idle,                              resources.dense_inherit_delta_scans, resources.dense_cache_wal_nodes, resources.dense_patch_window, resources.dense_node_patch_budget, resources.dense_scan_edges, resources.dense_repack_cache, resources.dense_directory_cache, resources.dense_batch_row_repack, resources.dense_defer_age_repack,
                    platform.env.getenvBool("ANTFLY_EXPERIMENT_PACK_ROW_WAL"),     platform.env.getenvBool("ANTFLY_EXPERIMENT_INGEST_ROW_REPACK"),
                });
            }
            resources.dense_posting_row_deltas = false;
            resources.dense_trim_row_delta = false;
            resources.dense_trim_row_wal = false;
            resources.dense_pack_row_wal = row_arm and platform.env.getenvBool("ANTFLY_EXPERIMENT_PACK_ROW_WAL");
            resources.dense_ingest_row_repack = row_arm and platform.env.getenvBool("ANTFLY_EXPERIMENT_INGEST_ROW_REPACK");
            slot.source = .{ .items = items, .first_id = 1, .visible = .init(0) };
            if (disk_payload) {
                source.payload_advice = payload_advice;
                slot.payload = try PayloadFile.init(slot.dir.?.tmp.dir, data.train);
                source.mapped = std.mem.bytesAsSlice(f32, slot.payload.?.mapping);
            }
            const begin = if (paired_windows) arm * samples.len else 0;
            counters.pooled = .{ .extended = worker_times[begin..][0..samples.len] };
        }
        const pooled = &counters.pooled;
        var ingest = ServingProbe.Summary{ .extended = times };
        var suffix: CheckpointCost = .{};
        var apply_ns: u64 = 0;
        var probe_ns: [9 * 8]u64 = undefined;
        {
            const idx = if (pass == 0) try slot.open(alloc, config, runtime.io(), batch) else &slot.index;
            if (pass == 0) {
                idx.manual_checkpoint_test = true;
                if (lifecycle) idx.bench_arm = label;
                idx.setExperimentalPostingAuthorityTransitionPermitted(true);
                try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(0, .{ .flatten = false, .make_authoritative = true });
            }
            var offset: usize = if (pass == 0) 0 else base + pass * 4 * step;
            const end_window = if (paired_windows) pass + 1 else windows;
            for (pass..end_window) |window| {
                const last = if (tier) rounds else (window + 1) * 4;
                const boundary = base + last * step;
                if (lifecycle) std.debug.print("checkpoint_window arm={s} window={} through={}\n", .{ label, window + 1, boundary });
                if (window != 0) {
                    try Driver.beginSuffix(idx);
                    ingest = .{ .extended = times };
                    apply_ns = 0;
                }
                var periods = BuildPeriods{};
                defer idx.lifecycle_test.periods = null;
                var probe = ServingProbe{ .data = &data, .expected = reference[last][0..count], .pin_request = pin_request };
                for ((if (window == 0) @as(usize, 0) else window * 4 + 1)..last + 1) |round| {
                    if (row_arm and round == @as(usize, if (transition) rounds else if (native_base) 0 else 1)) {
                        if (platform.env.getenv("ANTFLY_BENCH_ROW_PROMOTIONS")) |value|
                            idx.test_row_promotion_limit = try std.fmt.parseInt(usize, value, 10);
                        std.debug.print("checkpoint_rows native_base={} promotion_limit={?}\n", .{ native_base, idx.test_row_promotion_limit });
                        resources.dense_posting_row_deltas = true;
                        resources.dense_trim_row_delta = true;
                        resources.dense_trim_row_wal = platform.env.getenvBool("ANTFLY_EXPERIMENT_TRIM_ROW_WAL");
                    }
                    const concurrent = lifecycle and round > 0;
                    if (concurrent) {
                        if (round == window * 4 + 1) {
                            if (slot.payload) |*payload| _ = try payload.evict(alloc);
                        }
                        idx.manual_checkpoint_test = false;
                        idx.lifecycle_test.periods = &periods;
                    }
                    const before = source.lookups.load(.monotonic);
                    var reader: IngestReader = undefined;
                    var task: ?std.Io.Future(anyerror!void) = null;
                    if (concurrent) {
                        reader = .{
                            .samples = samples,
                            .snapshot = idx.captureQuerySnapshot() orelse return error.NoGeneration,
                            .probe = .{ .data = &data, .expected = reference[round - 1][0..count] },
                        };
                    }
                    defer if (concurrent) reader.snapshot.deinit();
                    if (concurrent) {
                        if (reader.snapshot.sourceSequence() != offset) return error.WrongReadBoundary;
                        task = try runtime.io().concurrent(IngestReader.read, .{&reader});
                        while (!reader.started.load(.acquire)) platform.time.yieldBriefly();
                    }
                    defer if (task) |*pending| {
                        reader.stop.store(true, .release);
                        pending.await(runtime.io()) catch {};
                    };
                    const prior = offset;
                    const through = base + round * step;
                    const Work = ServingProbe.Work;
                    const capture_start = Work.capture();
                    const local_before = Source.local_fetches;
                    const start = now();
                    try idx.beginExperimentalPostingMutationCapture();
                    const captured = now();
                    const mutation_start = Work.capture();
                    while (offset < through) {
                        const end = @min(through, offset + 768);
                        source.visible.store(end, .release);
                        try idx.batchApplyOptions(items[offset..end], &.{}, .{ .skip_vector_store = true, .assume_absent_ids = true });
                        offset = end;
                    }
                    const applied = now();
                    const persist_start = Work.capture();
                    try idx.persistExperimentalPostingSidecarAtAppliedSequence(through, .{});
                    const end_apply = now();
                    const persist_end = Work.capture();
                    const caller_fetches = Source.local_fetches -% local_before;
                    const elapsed = end_apply - start;
                    if (task) |*pending| {
                        reader.stop.store(true, .release);
                        const outcome = pending.await(runtime.io());
                        task = null;
                        try outcome;
                        try Driver.collect(idx, reader.samples[0..reader.n], pooled);
                        const previous = ingest.n;
                        for (reader.samples[0..reader.n]) |sample| try ingest.recordOverlap(sample, start, end_apply);
                        if (ingest.n == previous) return error.NoIngestionOverlap;
                    }
                    const lookups = source.lookups.load(.monotonic) - before;
                    Work.report(capture_start, mutation_start, label, through, "capture");
                    Work.report(mutation_start, persist_start, label, through, "mutation");
                    Work.report(persist_start, persist_end, label, through, "persist");
                    const reader_fetches = if (concurrent) reader.fetches else 0;
                    if (caller_fetches + reader_fetches > lookups) return error.InconsistentSourceAccounting;
                    std.debug.print("checkpoint_apply_stage arm={s} through={} capture_ns={} mutate_ns={} persist_ns={} caller_fetches={} reader_fetches={} other_fetches={} reader_queries={}\n", .{
                        label, through, captured - start, applied - captured, end_apply - applied, caller_fetches, reader_fetches, lookups - caller_fetches - reader_fetches, if (concurrent) reader.n else 0,
                    });
                    const frontier = idx.postingFrontier() orelse return error.NoFrontier;
                    if (frontier.durable < through or frontier.applied != through or frontier.searchable != through) return error.UnsearchableSuffix;
                    if (!lifecycle and round > 0 and frontier.consolidated != prior) return error.UnexpectedConsolidation;
                    std.debug.print("checkpoint_apply arm={s} through={} ns={} inserted={} external_fetches={} searchable={?} consolidated={?} promotions={}\n", .{ label, through, elapsed, through - prior, lookups, frontier.searchable, frontier.consolidated, idx.test_row_promotions });
                    if (idx.stats().active_count != through) return error.IncompleteSegment;
                    for (0..count) |q| {
                        const probe_start = now();
                        const hits = try rank(@as(*[1]hbc.HBCIndex, @ptrCast(idx)), data.queries[q * data.dims ..][0..data.dims], through, 0.5, k);
                        if (!lifecycle and round > 0) probe_ns[(round - 1) * count + q] = now() - probe_start;
                        if (position == 0) reference[round][q] = hits else try std.testing.expectEqualSlices(u64, &reference[round][q], &hits);
                    }
                    const collapse = flatten_chain and layout == .delta and round == rounds;
                    const cost = if (concurrent) CheckpointCost{} else try Driver.publish(idx, if (round == 0 or collapse) .full else layout, through, collapse);
                    if (round == 0 and platform.env.getenvBool("ANTFLY_BENCH_EVICT_SERVING_POSTINGS")) {
                        if (lifecycle or cold_rows or measure_idle or native_base or platform.env.getenv("ANTFLY_SEGMENT_FIXTURE") != null) return error.InvalidServingProfile;
                        return probePostingResidency(Driver, idx, &data, through, reference[round][0..count]);
                    }
                    if (lifecycle and round == 0) try Driver.beginSuffix(idx);
                    if (round > 0) {
                        apply_ns += elapsed;
                        suffix.wal += cost.wal;
                        suffix.segment += cost.segment;
                        suffix.build_ns += cost.build_ns;
                        suffix.publish_ns += cost.publish_ns;
                    }
                    if (concurrent and round < last) continue;
                    if (measure_idle and round == last) {
                        if (lifecycle) {
                            ingest.report(label, "ingest");
                            try Driver.endSuffix(idx, label, step * 4, apply_ns);
                        }
                        const before_probes = try IoStart.capture();
                        try probe.wave(idx, label, "published_first", 1, if (lifecycle) samples else null);
                        if (lifecycle) try Driver.collect(idx, samples[0 .. count * 1], pooled);
                        try probe.wave(idx, label, "published_warm", 4, if (lifecycle) samples else null);
                        if (lifecycle) try Driver.collect(idx, samples[0 .. count * 4], pooled);
                        try reportIo(label, "published", before_probes);
                        if (lifecycle) {
                            if (probe.last_p95_ns) |p95|
                                try ServingProbe.reportTail("published", label, window + 1, count, samples[0 .. count * 4], p95);
                        }
                        if (slot.payload) |*payload| try payload.measure(alloc, &probe, idx, label, window + 1, "published");
                        continue;
                    }
                    const track_suffix = cold_suffix and layout == .delta and round != 0;
                    // Charge all I/O from eviction through the first wave. Closing
                    // can touch the old mapping, so include it in this profile.
                    const restart_cut = cold_restart and track_suffix and round + 1 == rounds;
                    const cold_device = if (restart_cut) try Driver.evictFiles(idx, through, true, "search_evicted") else null;
                    const cold_start = if (restart_cut) now() else 0;
                    // Reopen the full reference at the same boundary. Subsequent
                    // splits must have the same lifetime of in-memory state.
                    if (reopen_suffix and round + 1 == rounds) {
                        // Reopen before consolidation can hide a missing or stale
                        // delta. The last batch must also append to this view.
                        slot.index.close();
                        slot.opened = false;
                        const reopen_start = now();
                        const restored = try slot.open(alloc, config, runtime.io(), batch);
                        restored.manual_checkpoint_test = true;
                        restored.setExperimentalPostingAuthorityTransitionPermitted(true);
                        try restored.activateExperimentalPostingReads(through);
                        if (restored != idx or restored.stats().active_count != through) return error.IncompleteReopen;
                        const reopen_duration = now() - reopen_start;
                        const pending_scans = restored.nativePostingAccelerationPending();
                        if (track_suffix and logical_only and !pending_scans) return error.MissingScanDebt;
                        if (track_suffix) std.debug.print("checkpoint_suffix_restart through={} ns={} pending={}\n", .{ through, reopen_duration, pending_scans });
                    }
                    if (track_suffix and evict_suffix and !restart_cut) _ = try Driver.evictFiles(idx, through, true, "search_evicted");
                    const first_io = if (track_suffix) try IoStart.capture() else null;
                    const search_start = if (track_suffix) now() else 0;
                    if (cold_device) |initial| {
                        const open_io = try (first_io.?.device orelse return error.MissingBenchmarkDevice).difference(initial);
                        std.debug.print("checkpoint_cold_restart through={} ns={} reads={} read_bytes={} writes={} write_bytes={}\n", .{ through, search_start - cold_start, open_io.reads, open_io.bytes, open_io.writes.?, open_io.written.? });
                    }
                    if (track_suffix and round + 1 == rounds) {
                        if (prime_suffix) |mode| try Driver.primeSuffix(idx, through, mode);
                    }
                    for (0..count) |q| {
                        const hits = try rank(@as(*[1]hbc.HBCIndex, @ptrCast(idx)), data.queries[q * data.dims ..][0..data.dims], through, 0.5, k);
                        try std.testing.expectEqualSlices(u64, &reference[round][q], &hits);
                    }
                    if (first_io) |search_io| {
                        const search_ns = now() - search_start;
                        if (round + 1 == rounds and prime_suffix != null and std.mem.eql(u8, prime_suffix.?, "inputs"))
                            try Driver.finishInputs(idx, through);
                        const device_start = search_io.device orelse return error.MissingBenchmarkDevice;
                        const search_cost = try ((try IoStart.Device.sample()) orelse return error.MissingBenchmarkDevice).difference(device_start);
                        std.debug.print("checkpoint_after_publish through={} logical_only={} collapsed={} queries={} ns={} reads={} read_bytes={}\n", .{ through, logical_only and !collapse, collapse, count, search_ns, search_cost.reads, search_cost.bytes });
                        if (evict_suffix) {
                            var warm_probe = ServingProbe{ .data = &data, .expected = reference[round][0..count], .pin_request = pin_request };
                            const warm_io = try IoStart.capture();
                            try warm_probe.wave(idx, label, "suffix_warm", 4, null);
                            try reportIo(label, "suffix_warm", warm_io);
                            std.debug.print("checkpoint_suffix_warm through={} queries={} p95_ns={}\n", .{ through, count * 4, warm_probe.last_p95_ns orelse return error.InsufficientWorkerSamples });
                        }
                    }
                }
                if (measure_idle and (row_arm or lifecycle)) {
                    idx.lifecycle_test.periods = null;
                    const before_drain = try IoStart.capture();
                    try Driver.drain(idx, boundary, &probe, label, if (lifecycle) pooled else null);
                    try reportIo(label, "drain", before_drain);
                    const before_search = try IoStart.capture();
                    try probe.wave(idx, label, "drained_first", 1, null);
                    try probe.wave(idx, label, "drained_warm", 8, if (lifecycle) samples else null);
                    try reportIo(label, "steady", before_search);
                    if (slot.payload) |*payload| try payload.measure(alloc, &probe, idx, label, window + 1, "drained");
                    if (lifecycle) {
                        steady[arm] = probe.last_p95_ns orelse return error.InsufficientSteadySamples;
                        window_p95[arm][window] = steady[arm];
                        try ServingProbe.reportTail("steady", label, window + 1, count, samples[0 .. count * 8], steady[arm]);
                        counters.apply += apply_ns;
                        ingest_ns[arm] = counters.apply;
                        counters.bytes += idx.lifecycle_test.wal + idx.lifecycle_test.segments;
                        std.debug.print("checkpoint_cumulative arm={s} window={} inserts={} logical_bytes={} apply_ns={}\n", .{ label, window + 1, boundary - base, counters.bytes, counters.apply });
                        if (ingest.overlap_ns == 0) return error.NoIngestOverlap;
                        if (apply_ns == 0) return error.NoApplyTime;
                    }
                }
            }
        }
        if (paired_windows and pass + 1 < passes) {
            if (position == 1) {
                const paired_pass = try pairedSearch(slots, &data, reference[(pass + 1) * 4][0..count], "window_pair", calibration);
                live_ok = live_ok and paired_pass;
            }
            continue;
        }
        if (lifecycle) {
            pooled.report(label, "building_all");
            if (platform.env.getenvBool("ANTFLY_BENCH_REQUIRE_POOLED_P95") and pooled.n < 20)
                return error.InsufficientWorkerSamples;
        }
        if (lifecycle and position == 0) continue;
        if (lifecycle) {
            live_ok = try pairedSearch(slots, &data, reference[rounds][0..count], "live_pair", calibration) and live_ok;
        }
        for (slots, 0..) |*completed, which| {
            const close_start = now();
            completed.index.close();
            completed.opened = false;
            if (platform.env.getenvBool("ANTFLY_BENCH_OPEN_TIMING"))
                std.debug.print("checkpoint_open arm={s}\n", .{if (lifecycle) @tagName(layouts[which]) else label});
            const recovery_arm = if (lifecycle) (if (calibration and which == 1) "defaults_repeat" else @tagName(layouts[which])) else label;
            const track_reopen = lifecycle or (cold_chain and std.mem.eql(u8, label, "delta")) or ((cold_rows or platform.env.getenvBool("ANTFLY_BENCH_COLD_PATCH_BASE")) and std.mem.eql(u8, label, "rows"));
            const reopen_io = if (track_reopen) try IoStart.capture() else null;
            const open_start = now();
            const reopened = try completed.open(alloc, config, runtime.io(), batch);
            try reopened.activateExperimentalPostingReads(rows);
            const opened = now();
            if (reopen_io) |start| try reportIo(recovery_arm, "reopen", start);
            if (reopened.stats().active_count != rows) return error.IncompleteReopen;
            const probe_io = if (track_reopen) try IoStart.capture() else null;
            const probe_start = if (track_reopen) now() else 0;
            var correct: usize = 0;
            for (0..count) |q| {
                const hits = try rank(@as(*[1]hbc.HBCIndex, @ptrCast(reopened)), data.queries[q * data.dims ..][0..data.dims], rows, 0.5, k);
                try std.testing.expectEqualSlices(u64, &reference[rounds][q], &hits);
                for (hits) |id| correct += @intFromBool(std.mem.indexOfScalar(u64, &data.truth[q], id) != null);
            }
            if (probe_io) |start| {
                const ns = now() - probe_start;
                try reportIo(recovery_arm, "reopened_search", start);
                std.debug.print("checkpoint_reopened_search arm={s} probes={} ns={} staged={}\n", .{ recovery_arm, count, ns, platform.env.getenvBool("ANTFLY_EXPERIMENT_CLASSIC_DEBT_PROOF") });
            }
            if (lifecycle) {
                std.debug.print("checkpoint_recovery arm={s} inserted={} close_ns={} reopen_ns={} recall_hits={} recall_total={} ordered=true\n", .{ recovery_arm, rows - base, open_start - close_start, opened - open_start, correct, count * k });
                continue;
            }
            const probes = probe_ns[0 .. count * rounds];
            std.mem.sort(u64, probes, {}, std.sort.asc(u64));
            std.debug.print("checkpoint_suffix arm={s} inserted={} apply_ns={} build_ns={} publish_ns={} wal={} written={} bytes_per_row={} probes={} probe_p95_ns={} close_ns={} reopen_ns={} recall_hits={} recall_total={}\n", .{
                label, rows - base, apply_ns, suffix.build_ns, suffix.publish_ns, suffix.wal, suffix.segment, (suffix.wal + suffix.segment) / (rows - base), probes.len, probes[(probes.len * 95 - 1) / 100], open_start - close_start, opened - open_start, correct, count * k,
            });
        }
    }
    {
        // All layouts already compare every ordered hit against this trace.
        // Hash only initialized query slots, outside the measured loops, so
        // independently executed load profiles can also verify their order.
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        for (reference) |*boundary| digest.update(std.mem.sliceAsBytes(boundary[0..count]));
        std.debug.print("checkpoint_order queries={} boundaries={} sha256={s}\n", .{ count, rounds + 1, std.fmt.bytesToHex(digest.finalResult(), .lower) });
    }
    if (lifecycle) {
        var search_ok = true;
        for (0..windows) |w| {
            const pass = steadyPass(window_p95[0][w], window_p95[1][w]);
            if (!pass) search_ok = false;
            std.debug.print("checkpoint_window_gate window={} defaults_ns={} candidate_ns={} steady_ok={}\n", .{ w + 1, window_p95[0][w], window_p95[1][w], pass });
        }
        const ingest_ok = ingest_ns[0] > 0 and ingest_ns[1] > 0 and @as(u128, ingest_ns[0]) * 100 > @as(u128, ingest_ns[1]) * 95;
        std.debug.print("checkpoint_{s} ordered=true defaults_ns={} candidate_ns={} steady_ok={} throughput_ok={}\n", .{ if (calibration) "calibration" else "gate", steady[0], steady[1], search_ok, ingest_ok });
        const paired_ok = try pairedSearch(slots, &data, reference[rounds][0..count], "interleaved", calibration);
        if (!calibration and platform.env.getenvBool("ANTFLY_BENCH_MASK_PAIRS"))
            try compareRefinement(&slots[1], &data, reference[rounds][0..count], pin_request);
        if (!search_ok or !live_ok or !paired_ok) return error.SteadySearchRegression;
        if (!ingest_ok) return error.IngestThroughputRegression;
        // Run only after all timing gates so exhaustive probes cannot warm
        // either arm or affect consolidation. Compare IDs at equal effort.
        if (platform.env.getenvBool("ANTFLY_BENCH_RECALL_SWEEP")) {
            for ([_]f32{ 0.50, 0.55, 0.75, 1.0 }) |effort| {
                const config_req = request(&slots[0].index, data.queries[0..data.dims], effort, k);
                std.debug.print("checkpoint_policy db={} width={} epsilon={?} rerank={?}\n", .{ config_req.exact_result_scores, config_req.search_width orelse config.search_width, config_req.epsilon, config_req.rerank_factor });
                var correct: usize = 0;
                var calls: [2]u64 = @splat(0);
                for (0..count) |q| {
                    var expected: Top = undefined;
                    for (slots, 0..) |*slot, which| {
                        const start = now();
                        const hits = try rank(@as(*[1]hbc.HBCIndex, @ptrCast(&slot.index)), data.queries[q * data.dims ..][0..data.dims], rows, effort, k);
                        calls[which] += now() - start;
                        if (which == 0) {
                            expected = hits;
                            for (hits) |id| correct += @intFromBool(std.mem.indexOfScalar(u64, &data.truth[q], id) != null);
                        } else try std.testing.expectEqualSlices(u64, &expected, &hits);
                    }
                }
                std.debug.print("checkpoint_effort effort={d} hits={} total={} defaults_ns={} candidate_ns={} ordered=true\n", .{ effort, correct, count * k, calls[0], calls[1] });
            }
        }
    }
}
