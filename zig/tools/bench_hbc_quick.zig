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
const isolate = @import("antfly_hbc_isolate_root");
const hbc = isolate.hbc;
const now = isolate.platform_time.monotonicNs;
const Index = hbc.HBCIndex;
const dims = hbc.quick_dims;
const default_prefix = 4096;
const k = 10;
const queries = 8;
const Order = [queries][k]u64;

const Source = struct {
    threadlocal var caller_loads: u64 = 0;
    threadlocal var tracing = false;
    threadlocal var matrix_rows: u64 = 0;

    // Match the server's transformed batch callback, keeping the external
    // payload fixture identical to the point-loader control.
    fn loadMatrix(raw: *anyopaque, ids: []const u64, metadata: []const ?[]const u8, positions: []const usize, matrix: []f32, _: []f32, width: usize, index: *Index, transform: Index.ExternalVectorTransformFn) !void {
        const self: *Source = @ptrCast(@alignCast(raw));
        if (width != dims or metadata.len != ids.len or positions.len != ids.len) return error.InvalidMatrix;
        const bytes = self.mapping orelse return error.MissingSource;
        const rows: [*]const [dims]f32 = @ptrCast(bytes.ptr);
        for (ids, metadata, positions) |id, value, pos| {
            if (id == 0 or id > self.items.len or pos >= matrix.len / dims) return error.InvalidVector;
            if (!std.mem.eql(u8, value orelse return error.MissingMetadata, std.mem.asBytes(&id))) return error.WrongMetadata;
            _ = transform(index, &rows[id - 1], matrix[pos * dims ..][0..dims]);
        }
        _ = self.loads.fetchAdd(ids.len, .monotonic);
        if (tracing) {
            caller_loads +%= ids.len;
            matrix_rows +%= ids.len;
        }
    }

    items: []hbc.BatchInsertItem,
    io: std.Io,
    file: ?std.Io.File = null,
    mapping: ?[]align(std.heap.page_size_min) u8 = null,
    cold: bool,
    loads: std.atomic.Value(u64) = .init(0),

    fn attach(self: *Source, path: []const u8, data: []const [dims]f32) !void {
        const file = try std.Io.Dir.createFileAbsolute(self.io, path, .{ .read = true, .exclusive = true });
        errdefer file.close(self.io);
        const bytes = std.mem.sliceAsBytes(data);
        try file.writeStreamingAll(self.io, bytes);
        try file.sync(self.io);
        const mapping = try std.posix.mmap(null, bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        errdefer std.posix.munmap(mapping);
        if (self.cold) try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.RANDOM);
        self.file = file;
        self.mapping = mapping;
    }
    fn deinit(self: *Source) void {
        if (self.mapping) |mapping| std.posix.munmap(mapping);
        if (self.file) |file| file.close(self.io);
    }

    fn drop(self: *Source) !void {
        if (self.cold) _ = try hbc.QuickDeviceIo.evictMappedFile(std.heap.smp_allocator, self.file.?, self.mapping.?);
    }

    const Device = hbc.QuickDeviceIo.Device;
    fn sample(self: *Source) !?Device {
        if (comptime @import("builtin").os.tag != .linux) return null;
        return Device.sampleWithIo(self.io);
    }

    fn report(self: *Source, phase: []const u8, start: ?Device, elapsed: u64, prior: u64, require_read: bool) !void {
        const count = self.loads.load(.monotonic) - prior;
        const counters = if (start) |initial| try ((try self.sample()) orelse return error.MissingDevice).difference(initial) else null;
        std.debug.print("quick_io stage={s} elapsed_ns={} loads={} reads={?} read_bytes={?} writes={?} written_bytes={?}\n", .{ phase, elapsed, count, if (counters) |c| c.reads else null, if (counters) |c| c.bytes else null, if (counters) |c| c.writes else null, if (counters) |c| c.written else null });
        if (require_read and self.cold and (count == 0 or counters == null or counters.?.reads == 0 or counters.?.bytes == 0)) return error.NoPhysicalReads;
    }

    fn probe(self: *Source, idx: *Index, expected: Order, phase: []const u8) !void {
        if (self.mapping == null) return;
        try self.drop();
        for (0..2) |pass| {
            const tag = try std.fmt.allocPrint(std.heap.smp_allocator, "{s}_{s}", .{ phase, if (pass == 0) "first" else "repeat" });
            defer std.heap.smp_allocator.free(tag);
            const before = try self.sample();
            const prior = self.loads.load(.monotonic);
            const t = now();
            const actual = try ranking(idx);
            const elapsed = now() - t;
            if (!std.meta.eql(actual, expected)) return error.ChangedOrder;
            try self.report(tag, before, elapsed, prior, pass == 0);
        }
    }

    fn load(raw: *anyopaque, a: std.mem.Allocator, id: u64, _: []const u8) ![]f32 {
        const self: *Source = @ptrCast(@alignCast(raw));
        if (id == 0 or id > self.items.len) return error.InvalidVector;
        if (tracing) caller_loads +%= 1;
        if (self.mapping) |bytes| {
            _ = self.loads.fetchAdd(1, .monotonic);
            const rows: [*]const [dims]f32 = @ptrCast(bytes.ptr);
            return a.dupe(f32, &rows[id - 1]);
        }
        return a.dupe(f32, self.items[id - 1].vector);
    }
};

// Initialized before launching any reader. The fixture contains the
// training prefix followed by exactly oracle_count held-out query rows.
var external_queries: ?[]const [dims]f32 = null;
fn queryVector(i: usize) [dims]f32 {
    if (external_queries) |q| return q[i];
    return vector(1000000 + i);
}

fn vector(id: u64) [dims]f32 {
    var result: [dims]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(id + 100);
    for (&result) |*v| v.* = prng.random().float(f32) - 0.5;
    return result;
}
fn search(idx: *Index, i: usize) ![k]u64 {
    var result = try idx.searchWithRequest(.{ .query = &queryVector(i), .k = k, .search_effort = 0.5, .exact_result_scores = true });
    defer result.deinit();
    if (result.getHits().len != k) return error.ShortResult;
    var order: [k]u64 = undefined;
    for (result.getHits(), 0..) |hit, j| {
        if (!std.math.isFinite(hit.distance) or std.mem.indexOfScalar(u64, order[0..j], hit.vector_id) != null) return error.InvalidHit;
        order[j] = hit.vector_id;
    }
    return order;
}
// Score the deterministic synthetic corpus independently of HBC after all
// timings. Compare cosine similarities at the exact cutoff to allow ties.
const oracle_count = 256;
const Orders = [oracle_count][k]u64;

fn collect(idx: *Index, through: usize) !Orders {
    if (comptime !@hasDecl(Index, "postingFrontier")) return error.MissingFrontierSupport;
    const frontier = idx.postingFrontier() orelse return error.NoFrontier;
    if (frontier.durable < through or frontier.applied != through or frontier.searchable != through or idx.stats().active_count != through) return error.WrongSequence;
    var ids: Orders = undefined;
    for (&ids, 0..) |*row, i| row.* = try search(idx, i);
    return ids;
}

fn reportRecall(phase: []const u8, data: []const [dims]f32, ids: []const [k]u64, alloc: std.mem.Allocator, legacy: bool) !void {
    if (ids.len == 0) return error.NoOverlap;
    const scores = try alloc.alloc(f64, data.len);
    defer alloc.free(scores);
    var total: usize = 0;
    for (ids, 0..) |row_ids, i| {
        const q = queryVector(i);
        var top: [k]f64 = @splat(-std.math.inf(f64));
        for (data, scores) |*row, *score| {
            // Query norm is constant within one ranking.
            var dot: f64 = 0;
            var norm: f64 = 0;
            for (row.*, q) |v, u| {
                dot += @as(f64, v) * u;
                norm += @as(f64, v) * v;
            }
            score.* = dot / @sqrt(norm);
            if (!std.math.isFinite(score.*)) return error.InvalidCosine;
            if (score.* <= top[k - 1]) continue;
            var j: usize = k - 1;
            while (j > 0 and score.* > top[j - 1]) : (j -= 1) top[j] = top[j - 1];
            top[j] = score.*;
        }

        var hits: usize = 0;
        for (row_ids) |id| {
            if (id == 0 or id > data.len) return error.InvalidHit;
            if (scores[id - 1] >= top[k - 1]) hits += 1;
        }
        total += hits;
        if (legacy) std.debug.print("quick_oracle query={} hits={}\n", .{ i, hits }) else std.debug.print("life_query phase={s} query={} hits={}\n", .{ phase, i, hits });
    }
    if (legacy) {
        std.debug.print("quick_recall k={} queries={} hits={} possible={}\n", .{ k, ids.len, total, ids.len * k });
    } else {
        std.debug.print("life_recall phase={s} rows={} queries={} hits={} possible={} ordered_hash={x}\n", .{ phase, data.len, ids.len, total, ids.len * k, std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(ids)) });
    }
}

const PinnedProbe = struct {
    snapshot: Index.QuerySnapshot,
    orders: Orders = undefined,
    count: usize = 0,
    started: std.atomic.Value(bool) = .init(false),
    stop: std.atomic.Value(bool) = .init(false),

    fn run(self: *@This()) anyerror!void {
        self.snapshot.activate();
        defer self.snapshot.deactivate();
        self.started.store(true, .release);
        while (!self.stop.load(.acquire) and self.count < oracle_count) {
            const row = try search(self.snapshot.index, self.count);
            if (self.stop.load(.acquire)) break;
            self.orders[self.count] = row;
            self.count += 1;
        }
    }
};

fn settle(idx: *Index, through: usize) !void {
    if (comptime !@hasDecl(Index, "postingFrontier")) return error.MissingFrontierSupport;
    for (0..16) |pass| {
        if (idx.generationRepairPending() or idx.treeLinkRepairPending()) return error.StructuralRepairPending;
        const backlog = try idx.postingBacklogStats();
        // The numeric scan includes retired node IDs after leaf splits.
        // Check reachable links and reverse memberships at the final cut.
        std.debug.print("life_sweep pass={} retired_or_missing={} scanned={} dirty={}\n", .{ pass, backlog.skipped_missing, backlog.scanned_nodes, backlog.dirty_postings });
        if (backlog.hasMaintenanceDebt()) {
            const result = try idx.repairDirtyPostings();
            if (result.repaired_postings == 0) return error.NoRepairProgress;
            continue;
        }
        if (try idx.requestExperimentalPostingFullCheckpointForReadiness()) {
            if (!try idx.finishExperimentalPostingCheckpointForReadiness()) return error.NotPublished;
            continue;
        }
        if (idx.nativePostingAccelerationPending()) {
            if (!try idx.requestNativePostingAcceleration()) return error.PendingAcceleration;
            _ = try idx.finishExperimentalPostingCheckpointForReadiness();
            continue;
        }
        if (try idx.requestExperimentalPostingCheckpointForIdle() or idx.experimentalPostingCheckpointBuildPresent()) {
            _ = try idx.finishExperimentalPostingCheckpointForReadiness();
            continue;
        }
        const tree = try idx.verifyTreeLinks();
        if (!tree.consistent() or tree.nodes_visited == 0 or tree.nodes_visited != backlog.scanned_nodes) return error.InvalidPostingTree;
        const f = idx.postingFrontier() orelse return error.NoFrontier;
        std.debug.print("life_debt pass={} durable={} applied={} searchable={?} consolidated={?} segments={} overlays={} debt_leaves={} dirty={}\n", .{ pass, f.durable, f.applied, f.searchable, f.consolidated, f.segments, f.overlay_depth, f.debt.leaves, backlog.dirty_postings });
        if (f.durable != through or f.applied != through or f.searchable != through or f.consolidated != through or f.segments != 1 or f.overlay_depth != 0 or f.debt.leaves != 0 or idx.experimentalPostingCheckpointBuildPresent()) return error.Unsettled;
        return;
    }
    return error.Unsettled;
}

// Separate quality run. No latency samples from this path enter the timed series.
fn lifecycle(idx: *Index, prefix: usize, io: std.Io, items: []const hbc.BatchInsertItem, data: []const [dims]f32, alloc: std.mem.Allocator) !Orders {
    if (items.len < prefix + 256) return error.ShortSuffix;
    const mid = prefix + (items.len - prefix) / 256 * 128;
    var probe = PinnedProbe{ .snapshot = idx.captureQuerySnapshot() orelse return error.MissingSnapshot };
    {
        defer probe.snapshot.deinit();
        if (probe.snapshot.sourceSequence() != prefix) return error.InvalidBoundary;
        var task = try io.concurrent(PinnedProbe.run, .{&probe});
        var joined = false;
        defer if (!joined) {
            probe.stop.store(true, .release);
            task.await(io) catch {};
        };
        while (!probe.started.load(.acquire)) std.atomic.spinLoopHint();
        var off: usize = prefix;
        while (off < mid) : (off += 128) try apply(idx, items[off..][0..128], off + 128, null);
        probe.stop.store(true, .release);
        joined = true;
        try task.await(io);
    }
    try reportRecall("ingest_pinned", data[0..prefix], probe.orders[0..probe.count], alloc, false);
    const midway = try collect(idx, mid);
    try reportRecall("ingest_tip", data[0..mid], &midway, alloc, false);
    var off = mid;
    while (off < items.len) : (off += 128) try apply(idx, items[off..][0..128], off + 128, null);
    const fragmented = try collect(idx, items.len);
    try reportRecall("fragmented", data, &fragmented, alloc, false);
    try hbc.quickStart(idx, false);
    var overlap: Orders = undefined;
    var n: usize = 0;
    while (n < oracle_count and !idx.experimentalPostingCheckpointBuildCompleted()) {
        const row = try search(idx, n);
        if (idx.experimentalPostingCheckpointBuildCompleted()) break;
        overlap[n] = row;
        n += 1;
    }
    _ = try hbc.quickWait(idx);
    if (!try idx.publishReadyExperimentalPostingCheckpointForRecovery()) return error.NotPublished;
    try reportRecall("consolidating", data, overlap[0..n], alloc, false);
    if (!std.mem.eql(u8, std.mem.sliceAsBytes(overlap[0..n]), std.mem.sliceAsBytes(fragmented[0..n]))) return error.BuildOrderChanged;
    const published = try collect(idx, items.len);
    try reportRecall("published", data, &published, alloc, false);
    try settle(idx, items.len);
    const settled = try collect(idx, items.len);
    try reportRecall("settled", data, &settled, alloc, false);
    if (!std.meta.eql(published, fragmented) or !std.meta.eql(settled, published)) return error.ChangedOrder;
    return settled;
}
fn ranking(idx: *Index) !Order {
    var out: Order = undefined;
    for (&out, 0..) |*v, i| v.* = try search(idx, i);
    return out;
}
fn stats(phase: []const u8, times: []u64) void {
    if (times.len == 0) return;
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    std.debug.print("quick phase={s} queries={} p95_us={} max_us={} p50_us={} p99_us={}\n", .{ phase, times.len, times[(times.len * 95 - 1) / 100] / 1000, times[times.len - 1] / 1000, times[(times.len - 1) / 2] / 1000, times[(times.len * 99 - 1) / 100] / 1000 });
}
fn memory(io: std.Io, phase: []const u8) !void {
    if (@import("builtin").os.tag != .linux or std.c.getenv("ANTFLY_BENCH_WAVE_RSS") == null) return;
    const counts = try hbc.QuickDeviceIo.processMemoryKiB(io);
    std.debug.print("quick_memory phase={s} rss_kib={} anon_kib={} file_kib={} peak_kib={}\n", .{ phase, counts[0], counts[1], counts[2], counts[3] });
}

fn steady(idx: *Index, expected: Order, phase: []const u8, times: []u64) !void {
    const cpu = isolate.platform_time.threadCpuNs();
    for (times, 0..) |*ns, i| {
        const start = now();
        const ids = try search(idx, i % queries);
        ns.* = now() - start;
        if (!std.meta.eql(ids, expected[i % queries])) return error.ChangedOrder;
    }
    if (cpu) |initial| if (isolate.platform_time.threadCpuNs()) |end| {
        std.debug.print("quick_cpu phase={s} queries={} cpu_ns={}\n", .{ phase, times.len, end -| initial });
    };
    stats(phase, times);
}
// A fast reader can outlive any fixed sample array during I/O stalls.
// Reuse the steady-state scratch space and count every completed request.
const Latency = struct {
    bins: []u64,
    n: usize = 0,
    max_us: u64 = 0,
    const fine = 200000;
    fn init(bins: []u64) Latency {
        std.debug.assert(bins.len > fine);
        @memset(bins, 0);
        return .{ .bins = bins };
    }
    fn add(self: *Latency, ns: u64) void {
        const us = ns / 1000;
        self.max_us = @max(self.max_us, us);
        const slot = if (us < fine) us else fine + (us - fine) / 1000;
        self.bins[@min(slot, self.bins.len - 1)] += 1;
        self.n += 1;
    }
    fn percentile(self: Latency, percent: usize) u64 {
        var rank = (self.n * percent + 99) / 100;
        for (self.bins, 0..) |count, i| {
            if (count >= rank) {
                if (i < fine) return i;
                if (i == self.bins.len - 1) return self.max_us;
                return @min(self.max_us, fine + (i - fine) * 1000 + 999);
            }
            rank -= count;
        }
        unreachable;
    }
    fn report(self: Latency, phase: []const u8) void {
        if (self.n == 0) return;
        std.debug.print("quick phase={s} queries={} p95_us={} max_us={} p50_us={} p99_us={}\n", .{ phase, self.n, self.percentile(95), self.max_us, self.percentile(50), self.percentile(99) });
    }
};
const Reader = struct {
    snapshot: Index.QuerySnapshot,
    expected: Order,
    stop: std.atomic.Value(bool) = .init(false),
    started: std.atomic.Value(bool) = .init(false),
    latency: Latency,
    fn run(self: *Reader) anyerror!void {
        self.snapshot.activate();
        defer self.snapshot.deactivate();
        self.started.store(true, .release);
        while (!self.stop.load(.acquire)) {
            const i = self.latency.n % queries;
            const start = now();
            const ids = try search(self.snapshot.index, i);
            self.latency.add(now() - start);
            if (!std.meta.eql(ids, self.expected[i])) return error.PinnedOrderChanged;
        }
    }
};
// Capture on the writer only. Other threads (including the pinned reader)
// contribute to the stage-wide counters, never to these deltas.
const BatchTrace = struct {
    wall_ns: u64 = 0,
    mutation_ns: u64 = 0,
    persist_ns: u64 = 0,
    writer_loads: u64 = 0,
    writer_faults: u64 = 0,
    leaf_splits: u64 = 0,

    capture_ns: u64 = 0,
    capture_faults: u64 = 0,
    apply_faults: u64 = 0,
    persist_faults: u64 = 0,
    routing_ns: u64 = 0,
    mutate_leaf_ns: u64 = 0,
    split_ns: u64 = 0,
    refresh_ns: u64 = 0,
    split_load_ns: u64 = 0,
    split_partition_ns: u64 = 0,
    split_finalize_ns: u64 = 0,
    matrix_rows: u64 = 0,
    matrix_metadata_ns: u64 = 0,
    matrix_external_ns: u64 = 0,

    fn faults() u64 {
        if (comptime @import("builtin").os.tag != .linux) return 0;
        return @intCast(std.posix.getrusage(std.os.linux.rusage.THREAD).majflt);
    }

    fn report(self: BatchTrace, batch: usize) void {
        std.debug.print("quick_batch batch={} ns={} mutation_ns={} persist_ns={} writer_loads={} writer_faults={} leaf_splits={}\n", .{ batch, self.wall_ns, self.mutation_ns, self.persist_ns, self.writer_loads, self.writer_faults, self.leaf_splits });
        std.debug.print("quick_matrix batch={} rows={} metadata_ns={} external_ns={}\n", .{ batch, self.matrix_rows, self.matrix_metadata_ns, self.matrix_external_ns });
        // Profile counters can nest inside mutate_leaf_ns. Report them independently.
        std.debug.print("quick_batch_phases batch={} capture_ns={} capture_faults={} apply_faults={} persist_faults={} routing_ns={} mutate_leaf_ns={} split_ns={} refresh_ns={} split_load_ns={} split_partition_ns={} split_finalize_ns={}\n", .{ batch, self.capture_ns, self.capture_faults, self.apply_faults, self.persist_faults, self.routing_ns, self.mutate_leaf_ns, self.split_ns, self.refresh_ns, self.split_load_ns, self.split_partition_ns, self.split_finalize_ns });
    }
};
fn apply(idx: *Index, items: []const hbc.BatchInsertItem, through: usize, trace: ?*BatchTrace) !void {
    Source.tracing = trace != null;
    defer Source.tracing = false;
    const initial = if (trace != null) BatchTrace.faults() else 0;
    const loads = Source.caller_loads;
    const matrix_rows = Source.matrix_rows;
    const before = if (trace != null) idx.getWriteProfile() else undefined;
    const started = if (trace != null) now() else 0;
    try idx.beginExperimentalPostingMutationCapture();
    errdefer idx.cancelExperimentalPostingMutationCapture();
    const captured = if (trace != null) now() else 0;
    const captured_faults = if (trace != null) BatchTrace.faults() else 0;
    try idx.batchApplyOptions(items, &.{}, .{ .skip_vector_store = true, .assume_absent_ids = true });
    const mutated = if (trace != null) now() else 0;
    const mutated_faults = if (trace != null) BatchTrace.faults() else 0;
    try idx.persistExperimentalPostingSidecarAtAppliedSequence(through, .{});
    if (trace) |t| {
        const done = now();
        const final_faults = BatchTrace.faults();
        const after = idx.getWriteProfile();
        t.* = .{
            .wall_ns = done - started,
            .mutation_ns = mutated - started,
            .persist_ns = done - mutated,
            .writer_loads = Source.caller_loads -% loads,
            .matrix_rows = Source.matrix_rows -% matrix_rows,
            .matrix_metadata_ns = after.matrix_metadata_lookup_ns -| before.matrix_metadata_lookup_ns,
            .matrix_external_ns = after.matrix_external_load_ns -| before.matrix_external_load_ns,
            .writer_faults = final_faults - initial,
            .leaf_splits = after.split_leaf_calls -| before.split_leaf_calls,
            .capture_ns = captured - started,
            .capture_faults = captured_faults - initial,
            .apply_faults = mutated_faults - captured_faults,
            .persist_faults = final_faults - mutated_faults,
            .routing_ns = after.insert_find_leaf_ns -| before.insert_find_leaf_ns,
            .mutate_leaf_ns = after.insert_mutate_leaf_ns -| before.insert_mutate_leaf_ns,
            .split_ns = after.split_leaf_ns -| before.split_leaf_ns,
            .refresh_ns = after.refresh_quantized_ns -| before.refresh_quantized_ns,
            .split_load_ns = after.split_leaf_vector_load_ns -| before.split_leaf_vector_load_ns,
            .split_partition_ns = after.split_leaf_partition_ns -| before.split_leaf_partition_ns,
            .split_finalize_ns = after.split_leaf_finalize_ns -| before.split_leaf_finalize_ns,
        };
    }
}
fn checkpoint(io: std.Io, idx: *Index, full: bool, expected: ?Order, times: []u64) !void {
    // The publisher must never wait for a cold search before installing a
    // prepared generation. Hold the old view until its last search returns,
    // even when the entire build fits inside that one query.
    var reader: Reader = undefined;
    if (expected) |ref| reader = .{
        .snapshot = idx.captureQuerySnapshot() orelse return error.MissingSnapshot,
        .expected = ref,
        .latency = Latency.init(times),
    };
    defer if (expected != null) reader.snapshot.deinit();
    const parked = expected != null and std.c.getenv("ANTFLY_BENCH_PARK_CHECKPOINT_READER") != null;
    var task = if (expected != null and !parked) try io.concurrent(Reader.run, .{&reader}) else null;
    defer if (task) |*f| {
        reader.stop.store(true, .release);
        f.await(io) catch {};
    };
    if (task != null) while (!reader.started.load(.acquire)) {
        std.atomic.spinLoopHint();
    };
    const t = now();
    try hbc.quickStart(idx, full);
    const dispatched = now();
    const job = try hbc.quickWait(idx);
    const prepared = now();
    if (!try idx.publishReadyExperimentalPostingCheckpointForRecovery()) return error.NotPublished;
    const installed = now();
    if (parked) std.debug.print("quick_parked pinned=true installed_ns={} sequence={}\n", .{ installed - t, reader.snapshot.sourceSequence() });
    if (task) |*f| {
        reader.stop.store(true, .release);
        const result = f.await(io);
        task = null;
        try result;
        const joined = now();
        if (reader.latency.n == 0) return error.NoOverlap;
        reader.latency.report("consolidating");
        std.debug.print("quick_publication pinned=true installed_ns={} drain_ns={} queries={}\n", .{ installed - t, joined - installed, reader.latency.n });
    }
    // Only the three queue-boundary intervals add up to build_us.
    // The synchronous call can overlap a running or inline worker.
    std.debug.print("quick_boundaries full={} prequeue_ns={} queued_to_done_ns={} postcompletion_ns={} start_call_ns={}\n", .{ full, job.queued_ns -| t, job.completed_ns -| job.queued_ns, prepared -| job.completed_ns, dispatched -| t });
    std.debug.print("quick_checkpoint full={} build_us={} publish_us={}\n", .{ full, (prepared - t) / 1000, (installed - prepared) / 1000 });
}
// Track requested live bytes independently of allocator page retention.
// Diagnostic only. Counters can perturb timing and are never used for gates.
const LiveBytes = struct {
    child: std.mem.Allocator,
    live: std.atomic.Value(usize) = .init(0),

    fn allocator(self: *@This()) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(n, a, ra) orelse return null;
        _ = self.live.fetchAdd(n, .monotonic);
        return p;
    }
    fn resize(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, n: usize, ra: usize) bool {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(buf, a, n, ra)) return false;
        _ = self.live.fetchAdd(n -% buf.len, .monotonic);
        return true;
    }
    fn remap(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(buf, a, n, ra) orelse return null;
        _ = self.live.fetchAdd(n -% buf.len, .monotonic);
        return p;
    }
    fn free(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        self.child.rawFree(buf, a, ra);
        _ = self.live.fetchSub(buf.len, .monotonic);
    }
    fn sample(self: *@This(), phase: []const u8) void {
        std.debug.print("quick_live phase={s} bytes={}\n", .{ phase, self.live.load(.monotonic) });
    }
};

pub fn main(init: std.process.Init) !void {
    // Retain the historical SMP control. The server chooses the process
    // allocator, which can release freed pages differently under pressure.
    const use_process = if (std.c.getenv("ANTFLY_BENCH_HBC_PROCESS_ALLOCATOR")) |v| std.mem.eql(u8, std.mem.span(v), "1") else false;
    const track = if (std.c.getenv("ANTFLY_BENCH_WAVE_RSS")) |v| std.mem.eql(u8, std.mem.span(v), "2") else false;
    var meter = LiveBytes{ .child = if (use_process) hbc.quickProcessAllocator() else std.heap.smp_allocator };
    const alloc = if (track) meter.allocator() else meter.child;
    defer if (track) meter.sample("closed");
    std.debug.print("quick_allocator process={}\n", .{use_process});
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 6 and args.len != 7) return error.ExpectedSourceMode;
    const samples = if (args.len == 7) try std.fmt.parseInt(usize, args[6], 10) else 64;
    if (samples < 64 or samples > 262144 or samples % queries != 0) return error.InvalidSamples;
    const cold = std.mem.eql(u8, args[5], "cold");
    const mapped = cold or std.mem.eql(u8, args[5], "mapped");
    if (!mapped and !std.mem.eql(u8, args[5], "memory")) return error.InvalidSource;
    const bypass = std.mem.eql(u8, args[4], "bypass");
    if (!bypass and !std.mem.eql(u8, args[4], "local")) return error.InvalidCacheMode;
    const path = try init.arena.allocator().dupeSentinel(u8, args[1], 0);
    const suffix = try std.fmt.parseInt(usize, args[2], 10);
    if (suffix == 0 or suffix > 65536 or suffix % 128 != 0) return error.InvalidSuffix;
    const mixed = std.mem.eql(u8, args[3], "mixed");
    const only_search = std.mem.eql(u8, args[3], "search");
    if (!mixed and !only_search and !std.mem.eql(u8, args[3], "ingest")) return error.InvalidMode;
    const small_delta = std.c.getenv("ANTFLY_BENCH_HBC_SMALL_DELTA");
    if (small_delta) |value| {
        if (!std.mem.eql(u8, std.mem.span(value), "1") or suffix != 3072 or dims != 1536)
            return error.InvalidSmallDelta;
    }
    const prefix: usize = if (small_delta != null) 25600 else default_prefix;
    const items = try alloc.alloc(hbc.BatchInsertItem, prefix + suffix);
    defer alloc.free(items);
    const file = std.c.getenv("ANTFLY_BENCH_HBC_F32");
    if (dims == 1536 and file == null) return error.MissingInput;
    const storage = try alloc.alloc([dims]f32, items.len + if (file != null) @as(usize, oracle_count) else 0);
    defer alloc.free(storage);
    defer external_queries = null;
    const data = storage[0..items.len];
    if (file) |path_z| {
        if (@import("builtin").cpu.arch.endian() != .little) return error.UnsupportedEndian;
        const bytes = std.mem.sliceAsBytes(storage);
        const input = try std.Io.Dir.cwd().openFile(init.io, std.mem.span(path_z), .{});
        defer input.close(init.io);
        if (try input.length(init.io) != bytes.len) return error.WrongFixtureSize;
        if (try input.readPositionalAll(init.io, bytes, 0) != bytes.len) return error.ShortInput;
        for (storage) |*row| {
            var nonzero = false;
            for (row.*) |v| {
                if (!std.math.isFinite(v)) return error.InvalidInput;
                nonzero = nonzero or v != 0;
            }
            if (!nonzero) return error.InvalidInput;
        }
        external_queries = storage[items.len..];
        std.debug.print("quick_input rows={} dims={} queries={} hash={x}\n", .{ items.len, dims, oracle_count, std.hash.Wyhash.hash(0, bytes) });
    }
    for (items, data, 1..) |*item, *v, id| {
        if (file == null) v.* = vector(id);
        item.* = .{ .vector_id = id, .vector = v };
        item.metadata = std.mem.asBytes(&item.vector_id);
    }
    if (cold and !bypass) return error.ColdRequiresBypass;
    var src = Source{ .items = items, .io = init.io, .cold = cold };
    defer src.deinit();
    if (mapped) try src.attach(try std.fmt.allocPrint(init.arena.allocator(), "{s}.vectors", .{path}), data);
    var resources = hbc.QuickResources.init(.{});
    defer resources.deinit(alloc);
    var config = hbc.HBCConfig{ .dims = dims, .metric = .cosine, .leaf_size = 64, .branching_factor = 32, .quantization_bits = 4, .use_random_ortho_trans = true, .storage_backend = .lsm };
    if (small_delta != null) {
        config.leaf_size = 168;
        config.branching_factor = 168;
        config.rerank_policy = .boundary;
        config.search_width = 1008;
        config.epsilon = 7;
        std.debug.print("quick_tree prefix={} leaf={} branch={} rerank={s} width={} epsilon={d}\n", .{
            prefix, config.leaf_size, config.branching_factor, @tagName(config.rerank_policy), config.search_width, config.epsilon,
        });
    }
    const times = try alloc.alloc(u64, 262144);
    defer alloc.free(times);
    const quality = if (std.c.getenv("ANTFLY_BENCH_HBC_LIFECYCLE")) |v| std.mem.eql(u8, std.mem.span(v), "1") else false;
    if (quality and !mixed) return error.ExpectedMixed;
    // Isolate the initial full checkpoint from the measured delta. Change
    // the manager only before attaching it or after joining the full job.
    const cycles = if (std.c.getenv("ANTFLY_BENCH_HBC_CYCLES")) |raw|
        try std.fmt.parseInt(usize, std.mem.span(raw), 10)
    else
        1;
    if (cycles == 0 or cycles > suffix / 128 or suffix % (128 * cycles) != 0) return error.InvalidCycles;
    if (small_delta != null and cycles != 3) return error.InvalidSmallDelta;
    const full_cycles = if (std.c.getenv("ANTFLY_BENCH_HBC_FULL_CYCLES")) |v| blk: {
        if (small_delta == null or !mixed or
            !(std.mem.eql(u8, std.mem.span(v), "0") or std.mem.eql(u8, std.mem.span(v), "1")))
            return error.InvalidLayout;
        const full = v[0] == '1';
        std.debug.print("quick_layout full={}\n", .{full});
        break :blk full;
    } else false;
    if (cycles > 1 and only_search) return error.ExpectedCheckpointComparison;
    if (std.c.getenv("ANTFLY_BENCH_WORKER_IO") != null) {
        if (!full_cycles or quality or !mapped or !mixed) return error.InvalidLayout;
        hbc.quick_worker_io = init.io;
    } else if (std.c.getenv("ANTFLY_BENCH_PARK_CHECKPOINT_READER") != null) return error.InvalidLayout;
    const cycle_rows = suffix / cycles;
    var lifecycle_io: ?Source.Device = null;
    var lifecycle_start: u64 = 0;
    var lifecycle_loads: u64 = 0;
    const normal_edges = resources.dense_scan_edges;
    const seed_override = std.c.getenv("ANTFLY_BENCH_HBC_SEED_EDGES");
    if (seed_override) |raw| {
        if (quality or only_search) return error.ExpectedCheckpointComparison;
        const value = std.mem.span(raw);
        if (!std.mem.eql(u8, value, "0") and !std.mem.eql(u8, value, "1"))
            return error.InvalidSeedEdges;
        resources.dense_scan_edges = value[0] == '1';
        std.debug.print("quick_edges seed={} delta={}\n", .{ resources.dense_scan_edges, normal_edges });
    }
    const matrix_loader = if (std.c.getenv("ANTFLY_BENCH_HBC_MATRIX")) |v| std.mem.eql(u8, std.mem.span(v), "1") else false;
    if (matrix_loader and !mapped) return error.MissingSource;
    const recovery = std.c.getenv("ANTFLY_BENCH_HBC_WAL_RECOVERY") != null;
    if (recovery and (quality or !mapped or full_cycles or cycles != 3 or only_search)) return error.InvalidRecovery;
    var settled: Orders = undefined;
    var final: Order = undefined;
    {
        var idx = try Index.open(alloc, path, config);
        var interrupt = false;
        defer if (interrupt) idx.abandonAfterCrash() else idx.close();
        idx.setIo(init.io);
        idx.attachResourceManager(&resources);
        idx.setExternalVectorLoader(&src, Source.load);
        if (matrix_loader) idx.setExternalVectorBatchTransformedMatrixLoader(&src, Source.loadMatrix);
        idx.setBypassExternalVectorCache(bypass);
        idx.setExperimentalPostingAuthorityTransitionPermitted(true);
        try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(0, .{ .flatten = false, .make_authoritative = true });
        try apply(&idx, items[0..prefix], prefix, null);
        try checkpoint(init.io, &idx, true, null, times);
        if (seed_override != null) resources.dense_scan_edges = normal_edges;
        if (recovery) {
            // Seal two deltas, then leave the final committed batch series
            // only in the WAL. Drop fixture pages after collecting the oracle.
            for (0..cycles) |cycle| {
                var offset = prefix + cycle * cycle_rows;
                const through = offset + cycle_rows;
                while (offset < through) : (offset += 128)
                    try apply(&idx, items[offset..][0..128], offset + 128, null);
                if (cycle + 1 < cycles) try checkpoint(init.io, &idx, false, null, times);
            }
            settled = try collect(&idx, items.len);
            try hbc.quickEvictCheckpoint(&idx, init.io, cycles);
            interrupt = true;
        } else if (quality and cycles > 1) {
            // Keep the exhaustive oracle and forced consolidation outside timed trials.
            for (0..cycles) |cycle| {
                const boundary = prefix + cycle * cycle_rows;
                const through = boundary + cycle_rows;
                var offset = boundary;
                while (offset < through) : (offset += 128)
                    try apply(&idx, items[offset..][0..128], offset + 128, null);
                const fragmented = try collect(&idx, through);
                const evict = std.c.getenv("ANTFLY_BENCH_HBC_EVICT_BASES");
                if (evict) |raw| {
                    if (!std.mem.eql(u8, std.mem.span(raw), "1") or !mapped or full_cycles) return error.InvalidEviction;
                    try hbc.quickEvictCheckpoint(&idx, init.io, cycle + 1);
                }
                try checkpoint(init.io, &idx, full_cycles, null, times);
                // Prime verification first. A newly opened reader can only
                // exercise verified-page refill after its first search.
                if (evict != null) {
                    const warm = try collect(&idx, through);
                    if (!std.meta.eql(fragmented, warm)) return error.ChangedOrder;
                    try hbc.quickEvictCheckpoint(&idx, init.io, cycle + 2);
                }
                const published = try collect(&idx, through);
                if (!std.meta.eql(fragmented, published)) return error.ChangedOrder;
                std.debug.print("quick_quality through={} ordered_hash={x}\n", .{ through, std.hash.Wyhash.hash(0, std.mem.asBytes(&published)) });
                if (through == items.len) {
                    try reportRecall("published", data, &published, alloc, false);
                    try settle(&idx, through);
                    settled = try collect(&idx, through);
                    if (!std.meta.eql(published, settled)) return error.ChangedOrder;
                    try reportRecall("settled", data, &settled, alloc, false);
                }
            }
        } else if (quality) {
            settled = try lifecycle(&idx, prefix, init.io, items, data, alloc);
        } else {
            var base = try ranking(&idx);
            try src.probe(&idx, base, "before");
            if (track) meter.sample("ready");
            try steady(&idx, base, "before", times[0..samples]);
            if (track) meter.sample("searched");
            try memory(init.io, "before");
            if (only_search) return;
            // Continuous device scope includes inter-stage probes and close.
            if (mapped and cycles > 1) {
                lifecycle_io = try src.sample();
                lifecycle_loads = src.loads.load(.monotonic);
                lifecycle_start = now();
            }
            const trace_enabled = if (@import("builtin").os.tag == .linux)
                if (std.c.getenv("ANTFLY_BENCH_HBC_BATCH_TRACE")) |v| std.mem.eql(u8, std.mem.span(v), "1") else false
            else
                false;
            for (0..cycles) |cycle| {
                const boundary = prefix + cycle * cycle_rows;
                if (cycles > 1) std.debug.print("quick_cycle start={} rows={}\n", .{ boundary, cycle_rows });
                const traces = try alloc.alloc(BatchTrace, if (trace_enabled) cycle_rows / 128 else 0);
                defer alloc.free(traces);
                try src.drop();
                const incoming = try src.sample();
                const loads = src.loads.load(.monotonic);
                const capture_start = now();
                {
                    var reader: Reader = undefined;
                    if (mixed) reader = .{ .snapshot = idx.captureQuerySnapshot() orelse return error.MissingSnapshot, .expected = base, .latency = Latency.init(times) };
                    defer if (mixed) reader.snapshot.deinit();
                    if (mixed and reader.snapshot.sourceSequence() != boundary) return error.InvalidBoundary;
                    var task = if (mixed) try init.io.concurrent(Reader.run, .{&reader}) else null;
                    defer if (task) |*f| {
                        reader.stop.store(true, .release);
                        f.await(init.io) catch {};
                    };
                    if (mixed) while (!reader.started.load(.acquire)) {
                        std.atomic.spinLoopHint();
                    };
                    var batches: [65536 / 128]u64 = undefined;
                    const started = now();
                    var offset: usize = boundary;
                    while (offset < boundary + cycle_rows) : (offset += 128) {
                        const batch_start = now();
                        try apply(&idx, items[offset..][0..128], offset + 128, if (trace_enabled) &traces[(offset - boundary) / 128] else null);
                        batches[(offset - boundary) / 128] = now() - batch_start;
                    }
                    const end = now();
                    if (task) |*f| {
                        reader.stop.store(true, .release);
                        const result = f.await(init.io);
                        task = null;
                        try result;
                        if (reader.latency.n == 0) return error.NoOverlap;
                        reader.latency.report("ingest");
                    }
                    stats("write_batch", batches[0 .. cycle_rows / 128]);
                    std.debug.print("quick_ingest rows={} ns={} rows_s={}\n", .{ cycle_rows, end - started, cycle_rows * std.time.ns_per_s / @max(1, end - started) });
                }
                if (mapped) try src.report("capture", incoming, now() - capture_start, loads, false);
                for (traces, 0..) |trace, i| trace.report(i);
                if (track) meter.sample("inserted");
                try memory(init.io, "inserted");
                final = try ranking(&idx);
                try src.probe(&idx, final, "fragmented");
                try steady(&idx, final, "fragmented", times[0..samples]);
                if (track) meter.sample("fragmented");
                try memory(init.io, "fragmented");
                if (std.c.getenv("ANTFLY_BENCH_HBC_EVICT_BASES")) |raw| {
                    if (!std.mem.eql(u8, std.mem.span(raw), "1") or !mapped) return error.InvalidEviction;
                    try hbc.quickEvictCheckpoint(&idx, init.io, if (full_cycles) 1 else cycle + 1);
                }
                const consolidation = try src.sample();
                const prior_loads = src.loads.load(.monotonic);
                const begin = now();
                if (std.c.getenv("ANTFLY_BENCH_HBC_WRITE_PRESSURE")) |raw| {
                    // Exercise pacing without changing the checkpoint input or
                    // admitting another mutation into the measured generation.
                    if (!std.mem.eql(u8, std.mem.span(raw), "1")) return error.InvalidWritePressure;
                    var lease = resources.beginForegroundWrite();
                    defer lease.release();
                    try checkpoint(init.io, &idx, full_cycles, if (mixed) final else null, times);
                } else {
                    try checkpoint(init.io, &idx, full_cycles, if (mixed) final else null, times);
                }
                if (mapped) try src.report("checkpoint", consolidation, now() - begin, prior_loads, false);
                try src.probe(&idx, final, "published");
                try steady(&idx, final, "published", times[0..samples]);
                if (track) meter.sample("published");
                try memory(init.io, "published");
                if (cycles > 1) {
                    const seq = boundary + cycle_rows;
                    if (idx.experimentalPostingDurableAppliedSequence() != seq or idx.stats().active_count != seq) return error.WrongSequence;
                    std.debug.print("quick_cycle end={} ordered_hash={x}\n", .{ seq, std.hash.Wyhash.hash(0, std.mem.asBytes(&final)) });
                    if (cycle + 1 == cycles and std.c.getenv("ANTFLY_BENCH_HBC_SCAN_CHARGES") != null) {
                        if (!mapped or full_cycles) return error.InvalidEviction;
                        try hbc.quickScanCharges(&idx, init.io, cycle + 2);
                    }
                    base = final;
                }
            }
        }
    }
    const restart_sample = if (recovery or (mapped and !quality)) try src.sample() else null;
    const restart_loads = src.loads.load(.monotonic);
    const restart = now();
    var idx = try Index.open(alloc, path, config);
    defer idx.close();
    idx.setIo(init.io);
    idx.attachResourceManager(&resources);
    idx.setExternalVectorLoader(&src, Source.load);
    if (matrix_loader) idx.setExternalVectorBatchTransformedMatrixLoader(&src, Source.loadMatrix);
    idx.setBypassExternalVectorCache(bypass);
    try idx.activateExperimentalPostingReads(items.len);
    if (idx.experimentalPostingDurableAppliedSequence() != items.len) return error.WrongSequence;
    if (idx.stats().active_count != items.len) return error.LostWrites;
    if (recovery) {
        try src.report("wal_reopen", restart_sample, now() - restart, restart_loads, false);
        const reopened = try collect(&idx, items.len);
        if (!std.meta.eql(reopened, settled)) return error.ChangedOrder;
        std.debug.print("quick_recovery rows={} queries={} ordered_hash={x}\n", .{ items.len, reopened.len, std.hash.Wyhash.hash(0, std.mem.asBytes(&reopened)) });
        try memory(init.io, "recovered");
        return;
    }
    if (quality) {
        const reopened = try collect(&idx, items.len);
        try reportRecall("reopened", data, &reopened, alloc, false);
        if (!std.meta.eql(reopened, settled)) return error.ChangedOrder;
        return;
    }
    const open_ns = now() - restart;
    try steady(&idx, final, "reopened", times[0..64]);
    try memory(init.io, "reopened");
    const reopen_ns = now() - restart;
    std.debug.print("quick_reopen_and_search_us={} ordered_hash={x}\n", .{ reopen_ns / 1000, std.hash.Wyhash.hash(0, std.mem.asBytes(&final)) });
    if (restart_sample != null) {
        try src.report("reopen_and_search", restart_sample, reopen_ns, restart_loads, false);
        if (lifecycle_io != null)
            try src.report("insert_through_reopen", lifecycle_io, now() - lifecycle_start, lifecycle_loads, false);
        std.debug.print("quick_reopen open_ns={} probes_ns={}\n", .{ open_ns, reopen_ns - open_ns });
    }
    if (std.c.getenv("ANTFLY_BENCH_HBC_RECALL")) |v| {
        if (std.mem.eql(u8, std.mem.span(v), "1")) {
            var ids: Orders = undefined;
            for (&ids, 0..) |*row, i| row.* = try search(&idx, i);
            try reportRecall("reopened", data, &ids, alloc, true);
        }
    }
}

test "latency sample count can exceed storage and retain long stalls" {
    const bins = try std.testing.allocator.alloc(u64, 262144);
    defer std.testing.allocator.free(bins);
    var l = Latency.init(bins);
    for (0..300000) |_| l.add(41999);
    for (0..20000) |_| l.add(200002000);
    for (0..4000) |_| l.add(79000000000);
    try std.testing.expectEqual(@as(usize, 324000), l.n);
    try std.testing.expectEqual(@as(u64, 41), l.percentile(50));
    try std.testing.expectEqual(@as(u64, 200999), l.percentile(95));
    try std.testing.expectEqual(@as(u64, 79000000), l.percentile(99));
    l = Latency.init(bins);
    l.add(123000);
    try std.testing.expectEqual(@as(u64, 123), l.percentile(95));
}
