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
const dims = 128;
const prefix = 4096;
const k = 10;
const queries = 8;
const Order = [queries][k]u64;

const Source = struct {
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
        if (self.mapping) |bytes| {
            _ = self.loads.fetchAdd(1, .monotonic);
            const rows: [*]const [dims]f32 = @ptrCast(bytes.ptr);
            return a.dupe(f32, &rows[id - 1]);
        }
        return a.dupe(f32, self.items[id - 1].vector);
    }
};

fn vector(id: u64) [dims]f32 {
    var result: [dims]f32 = undefined;
    var prng = std.Random.DefaultPrng.init(id + 100);
    for (&result) |*v| v.* = prng.random().float(f32) - 0.5;
    return result;
}
fn search(idx: *Index, i: usize) ![k]u64 {
    var result = try idx.searchWithRequest(.{ .query = &vector(1000000 + i), .k = k, .search_effort = 0.5, .exact_result_scores = true });
    defer result.deinit();
    if (result.getHits().len != k) return error.ShortResult;
    var order: [k]u64 = undefined;
    for (result.getHits(), 0..) |hit, j| {
        if (!std.math.isFinite(hit.distance) or std.mem.indexOfScalar(u64, order[0..j], hit.vector_id) != null) return error.InvalidHit;
        order[j] = hit.vector_id;
    }
    return order;
}
fn ranking(idx: *Index) !Order {
    var out: Order = undefined;
    for (&out, 0..) |*v, i| v.* = try search(idx, i);
    return out;
}
fn stats(phase: []const u8, times: []u64) void {
    if (times.len == 0) return;
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    std.debug.print("quick phase={s} queries={} p95_us={} max_us={}\n", .{ phase, times.len, times[(times.len * 95 - 1) / 100] / 1000, times[times.len - 1] / 1000 });
}
fn steady(idx: *Index, expected: Order, phase: []const u8) !void {
    var times: [64]u64 = undefined;
    for (&times, 0..) |*ns, i| {
        const start = now();
        const ids = try search(idx, i % queries);
        ns.* = now() - start;
        if (!std.meta.eql(ids, expected[i % queries])) return error.ChangedOrder;
    }
    stats(phase, &times);
}
const Reader = struct {
    snapshot: Index.QuerySnapshot,
    expected: Order,
    stop: std.atomic.Value(bool) = .init(false),
    started: std.atomic.Value(bool) = .init(false),
    times: []u64,
    n: usize = 0,
    fn run(self: *Reader) anyerror!void {
        self.snapshot.activate();
        defer self.snapshot.deactivate();
        self.started.store(true, .release);
        while (!self.stop.load(.acquire)) {
            if (self.n == self.times.len) return error.TooManySamples;
            const i = self.n % queries;
            const start = now();
            const ids = try search(self.snapshot.index, i);
            self.times[self.n] = now() - start;
            self.n += 1;
            if (!std.meta.eql(ids, self.expected[i])) return error.PinnedOrderChanged;
        }
    }
};
fn apply(idx: *Index, items: []const hbc.BatchInsertItem, through: usize) !void {
    try idx.beginExperimentalPostingMutationCapture();
    errdefer idx.cancelExperimentalPostingMutationCapture();
    try idx.batchApplyOptions(items, &.{}, .{ .skip_vector_store = true, .assume_absent_ids = true });
    try idx.persistExperimentalPostingSidecarAtAppliedSequence(through, .{});
}
fn checkpoint(idx: *Index, full: bool, expected: ?Order, times: []u64) !void {
    const t = now();
    try hbc.quickStart(idx, full);
    var n: usize = 0;
    if (expected) |ref| {
        while (!idx.experimentalPostingCheckpointBuildCompleted()) {
            if (n == times.len) return error.TooManySamples;
            const i = n % queries;
            const start = now();
            const hits = try search(idx, i);
            const end = now();
            if (!std.meta.eql(hits, ref[i])) return error.BuildOrderChanged;
            if (idx.experimentalPostingCheckpointBuildCompleted()) break;
            times[n] = end - start;
            n += 1;
        }
    }
    try hbc.quickWait(idx);
    const prepared = now();
    if (!try idx.publishReadyExperimentalPostingCheckpointForRecovery()) return error.NotPublished;
    const installed = now();
    if (expected != null) stats("consolidating", times[0..n]);
    std.debug.print("quick_checkpoint full={} build_us={} publish_us={}\n", .{ full, (prepared - t) / 1000, (installed - prepared) / 1000 });
}
pub fn main(init: std.process.Init) !void {
    const alloc = std.heap.smp_allocator;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 6) return error.ExpectedSourceMode;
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
    const items = try alloc.alloc(hbc.BatchInsertItem, prefix + suffix);
    defer alloc.free(items);
    const data = try alloc.alloc([dims]f32, items.len);
    defer alloc.free(data);
    for (items, data, 1..) |*item, *v, id| {
        v.* = vector(id);
        item.* = .{ .vector_id = id, .vector = v };
        item.metadata = std.mem.asBytes(&item.vector_id);
    }
    if (cold and !bypass) return error.ColdRequiresBypass;
    var src = Source{ .items = items, .io = init.io, .cold = cold };
    defer src.deinit();
    if (mapped) try src.attach(try std.fmt.allocPrint(init.arena.allocator(), "{s}.vectors", .{path}), data);
    var resources = hbc.QuickResources.init(.{});
    defer resources.deinit(alloc);
    const config = hbc.HBCConfig{ .dims = dims, .metric = .cosine, .leaf_size = 64, .branching_factor = 32, .quantization_bits = 4, .use_random_ortho_trans = true, .storage_backend = .lsm };
    const times = try alloc.alloc(u64, 262144);
    defer alloc.free(times);
    var final: Order = undefined;
    {
        var idx = try Index.open(alloc, path, config);
        defer idx.close();
        idx.setIo(init.io);
        idx.attachResourceManager(&resources);
        idx.setExternalVectorLoader(&src, Source.load);
        idx.setBypassExternalVectorCache(bypass);
        idx.setExperimentalPostingAuthorityTransitionPermitted(true);
        try idx.finalizeExperimentalPostingGenerationAtAppliedSequence(0, .{ .flatten = false, .make_authoritative = true });
        try apply(&idx, items[0..prefix], prefix);
        try checkpoint(&idx, true, null, times);
        const base = try ranking(&idx);
        try src.probe(&idx, base, "before");
        try steady(&idx, base, "before");
        if (only_search) return;
        try src.drop();
        const incoming = try src.sample();
        const loads = src.loads.load(.monotonic);
        const capture_start = now();
        {
            var reader: Reader = undefined;
            if (mixed) reader = .{ .snapshot = idx.captureQuerySnapshot() orelse return error.MissingSnapshot, .expected = base, .times = times };
            defer if (mixed) reader.snapshot.deinit();
            if (mixed and reader.snapshot.sourceSequence() != prefix) return error.InvalidBoundary;
            var task = if (mixed) try init.io.concurrent(Reader.run, .{&reader}) else null;
            defer if (task) |*f| {
                reader.stop.store(true, .release);
                f.await(init.io) catch {};
            };
            if (mixed) while (!reader.started.load(.acquire)) {
                std.atomic.spinLoopHint();
            };
            const started = now();
            var offset: usize = prefix;
            while (offset < items.len) : (offset += 128) try apply(&idx, items[offset..][0..128], offset + 128);
            const end = now();
            if (task) |*f| {
                reader.stop.store(true, .release);
                const result = f.await(init.io);
                task = null;
                try result;
                if (reader.n == 0) return error.NoOverlap;
                stats("ingest", reader.times[0..reader.n]);
            }
            std.debug.print("quick_ingest rows={} ns={} rows_s={}\n", .{ suffix, end - started, suffix * std.time.ns_per_s / @max(1, end - started) });
        }
        if (mapped) try src.report("capture", incoming, now() - capture_start, loads, false);
        final = try ranking(&idx);
        try src.probe(&idx, final, "fragmented");
        try steady(&idx, final, "fragmented");
        const consolidation = try src.sample();
        const prior_loads = src.loads.load(.monotonic);
        const begin = now();
        try checkpoint(&idx, false, if (mixed) final else null, times);
        if (mapped) try src.report("checkpoint", consolidation, now() - begin, prior_loads, false);
        try src.probe(&idx, final, "published");
        try steady(&idx, final, "published");
    }
    const restart = now();
    var idx = try Index.open(alloc, path, config);
    defer idx.close();
    idx.setIo(init.io);
    idx.attachResourceManager(&resources);
    idx.setExternalVectorLoader(&src, Source.load);
    idx.setBypassExternalVectorCache(bypass);
    try idx.activateExperimentalPostingReads(items.len);
    if (idx.experimentalPostingDurableAppliedSequence() != items.len) return error.WrongSequence;
    if (idx.stats().active_count != items.len) return error.LostWrites;
    try steady(&idx, final, "reopened");
    std.debug.print("quick_reopen_and_search_us={} ordered_hash={x}\n", .{ (now() - restart) / 1000, std.hash.Wyhash.hash(0, std.mem.asBytes(&final)) });
}
