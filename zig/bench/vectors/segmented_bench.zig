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

//! Private synthetic fixture reader for the opt-in embedded segment tests.
//! The same one-based IDs and exhaustive cosine oracle feed both arms.
const std = @import("std");
const antfly = @import("antfly-zig");
const seg = antfly.db.DB.SegmentedDense;
const time = antfly.platform_time.monotonicNs;

const A = std.heap.c_allocator;
const K = 100;
const Top = [K]u64;

// Optional Linux cgroup counters. Missing, reset or unaccounted device
// samples must never be reported as a zero-cost interval.
const Traffic = struct {
    previous: ?seg.Device,
    fn mark(self: *Traffic, io: std.Io, label: []const u8) !void {
        const earlier = self.previous orelse return;
        const current = try seg.Device.sampleWithIo(io) orelse return error.MissingDeviceCounter;
        const delta = try current.difference(earlier);
        self.previous = current;
        std.debug.print("segment device stage={s} reads={} writes={} bytes_read={} bytes_written={}\n", .{ label, delta.reads, delta.writes.?, delta.bytes, delta.written.? });
    }
};
fn report(label: []const u8, samples: []u64) void {
    if (samples.len == 0) return;
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    std.debug.print("segment latency stage={s} n={} median={} p95={} p99={} max={}\n", .{ label, samples.len, samples[(samples.len - 1) / 2], samples[(samples.len * 95 - 1) / 100], samples[(samples.len * 99 - 1) / 100], samples[samples.len - 1] });
}
fn topK(s: *seg.Store, q: []const f32) !Top {
    var buf: [K]seg.Hit = undefined;
    const hits = try s.search(1, q, &buf, 0.5);
    if (hits.len != K) return error.ShortRanking;
    var result: Top = undefined;
    for (hits, 0..) |hit, i| {
        if (hit.id == 0 or hit.id > s.end.load(.acquire) or std.mem.indexOfScalar(u64, result[0..i], hit.id) != null) return error.InvalidHit;
        result[i] = hit.id;
    }
    return result;
}
const Fixture = struct {
    dims: usize,
    truth: []const Top,
    queries: []const f32,
    fn at(f: Fixture, i: usize) []const f32 {
        return f.queries[(i % f.truth.len) * f.dims ..][0..f.dims];
    }
    fn measure(f: Fixture, s: *seg.Store, label: []const u8, expected: []Top, verify: bool) !void {
        const delays = try A.alloc(u64, f.truth.len);
        defer A.free(delays);
        var hits: usize = 0;
        for (f.truth, 0..) |oracle, i| {
            const t = time();
            const ids = try topK(s, f.at(i));
            delays[i] = time() - t;
            if (verify and !std.mem.eql(u64, &expected[i], &ids)) return error.RankingChangedOnReopen;
            expected[i] = ids;
            for (ids) |id| hits += @intFromBool(std.mem.indexOfScalar(u64, &oracle, id) != null);
        }
        report(label, delays);
        std.debug.print("segment scoring stage={s} hits={} total={} verified={}\n", .{ label, hits, f.truth.len * K, verify });
    }
};
const Monitor = struct {
    s: *seg.Store,
    f: Fixture,
    stop: std.atomic.Value(bool) = .init(false),
    label: []const u8,
    errors: usize = 0,
    fn run(m: *Monitor) void {
        const period = std.time.ns_per_s / 2;
        var t = time();
        var slot: usize = 0;
        var ok: usize = 0;
        var skipped: usize = 0;
        var failures: usize = 0;
        var recall: usize = 0;
        var lat: [16384]u64 = undefined;
        while (!m.stop.load(.acquire)) {
            const now = time();
            if (now < t) {
                m.s.io.sleep(.fromNanoseconds(@intCast(@min(t - now, 10 * std.time.ns_per_ms))), .awake) catch {
                    failures += 1;
                    break;
                };
                continue;
            }
            if (topK(m.s, m.f.at(slot))) |ids| {
                lat[ok % lat.len] = time() - now;
                ok += 1;
                if (std.mem.eql(u8, m.label, "merging")) {
                    const oracle = &m.f.truth[slot % m.f.truth.len];
                    for (ids) |id| recall += @intFromBool(std.mem.indexOfScalar(u64, oracle, id) != null);
                }
            } else |err| {
                if (failures == 0) std.debug.print("probe failed {s}\n", .{@errorName(err)});
                failures += 1;
            }
            slot += 1;
            t += period;
            const late = time() -| t;
            const lost = (late + period - 1) / period;
            slot += lost;
            skipped += lost;
            t += lost * period;
        }
        report(m.label, lat[0..@min(ok, lat.len)]);
        m.errors = failures;
        std.debug.print("segment traffic stage={s} ok={} failed={} skipped={} merge_hits={}\n", .{ m.label, ok, failures, skipped, recall });
    }
    fn join(m: *Monitor, worker: std.Thread) void {
        m.stop.store(true, .release);
        worker.join();
    }
};

pub fn run(io: std.Io, source: std.Io.File, output: []const u8, rows: usize, dims: usize, n: usize, target: usize, held: bool, queries: []const f32, truth: []const Top) !void {
    if (target < 128 or target > 100_000 or n > target) return error.BadShape;
    const f = Fixture{ .dims = dims, .truth = truth, .queries = queries };
    if (held and (rows + target - 1) / target > 16) return error.TooManySegments;
    try std.Io.Dir.cwd().createDir(io, output, .fromMode(0o700));
    const cfg = seg.Store.Options{ .dims = dims, .max_versions = rows, .target = target, .hold_merges = held };
    const expected = try A.alloc(Top, truth.len);
    defer A.free(expected);
    const lat = try A.alloc(u64, (rows + n - 1) / n);
    defer A.free(lat);
    const changes = try A.alloc(seg.Mutation, n);
    defer A.free(changes);
    const vals = try A.alloc(f32, n * dims);
    defer A.free(vals);
    {
        const s = try seg.Store.open(A, io, output, cfg);
        defer s.close();
        var traffic = Traffic{ .previous = try seg.Device.sampleWithIo(io) };
        var m = Monitor{ .s = s, .f = f, .label = "ingestion" };
        var worker: ?std.Thread = null;
        defer if (worker) |t| m.join(t);
        const begin = time();
        var cursor: usize = 0;
        while (cursor < rows) {
            const count = @min(n, rows - cursor);
            const b = std.mem.sliceAsBytes(vals[0 .. count * dims]);
            if (try source.readPositionalAll(io, b, cursor * 4 * dims) != b.len) return error.BadFixture;
            for (changes[0..count], 0..) |*v, i| v.* = .{ .tenant = 1, .id = cursor + i + 1, .vector = vals[i * dims ..][0..dims] };
            const t = time();
            try s.append(changes[0..count]);
            lat[cursor / n] = time() - t;
            cursor += count;
            if (cursor % 8192 == 0 or cursor == rows) std.debug.print("ack rows={} elapsed_ns={} sealed={}\n", .{ cursor, time() - begin, s.seal_rows.load(.acquire) });
            if (worker == null) worker = try std.Thread.spawn(.{}, Monitor.run, .{&m});
        }
        const ack = time();
        const at_ack = s.publishedMerges();
        if (s.end.load(.acquire) != rows) return error.MissingVersion;
        _ = try topK(s, f.at(0));
        const visible = time();
        try s.finishWrites();
        const sealed = time();
        m.join(worker.?);
        worker = null;
        if (m.errors != 0) return error.ProbeFailures;
        try traffic.mark(io, "ingestion");
        var view = s.service.pin();
        const count = view.layout.len;
        view.release(s);
        report("write", lat);
        std.debug.print("segment merges_at_ack={} merges_at_seal={}\n", .{ at_ack, s.publishedMerges() });
        std.debug.print("segment rows={} ack_ns={} searchable_probe_ns={} sealed_ns={} runs={} seal_rows={} seal_ns={}\n", .{ rows, ack - begin, visible - begin, sealed - begin, count, s.seal_rows.load(.acquire), s.seal_ns.load(.acquire) });
        try f.measure(s, "sealed", expected, false);
        try traffic.mark(io, "sealed");
        var merging = Monitor{ .s = s, .f = f, .label = "merging" };
        const merge_start = time();
        const monitor = try std.Thread.spawn(.{}, Monitor.run, .{&merging});
        {
            defer merging.join(monitor);
            try s.consolidate();
        }
        if (merging.errors != 0) return error.ProbeFailures;
        try traffic.mark(io, "merging");
        std.debug.print("segment merged_ns={} merges={} live={} rewritten={} checkpoint_bytes={} merge_work_ns={} peak_runs={}\n", .{ time() - merge_start, s.service.merges, s.service.concurrent_merges, s.merge_rows.load(.acquire), s.checkpoint_bytes.load(.acquire), s.merge_ns.load(.acquire), s.service.high_water });
        try f.measure(s, "consolidated", expected, false);
        try traffic.mark(io, "consolidated");
    }
    const restart = time();
    const reopened = try seg.Store.open(A, io, output, cfg);
    defer reopened.close();
    std.debug.print("segment recovered_ns={}\n", .{time() - restart});
    try f.measure(reopened, "reopened", expected, true);
}
