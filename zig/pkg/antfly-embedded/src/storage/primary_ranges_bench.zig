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
const device = @import("benchmark_device_io.zig").Device;
const clock = @import("antfly_platform").time;
const io = std.testing.io;
const page = 4096;
const limit = 1024 * 1024;
const Row = [5]u64; // extent, relative offset, length, elapsed ns, anonymized issuing thread
const Range = struct {
    bucket: u64,
    extent: u64,
    start: usize,
    end: usize,

    fn before(_: void, a: Range, b: Range) bool {
        if (a.bucket != b.bucket) return a.bucket < b.bucket;
        if (a.extent != b.extent) return a.extent < b.extent;
        return a.start < b.start;
    }
};

const Policy = enum { original, thread, ms1, ms10, ms100, wave, adaptive, burst };

fn bucket(mode: Policy, row: Row, i: usize) u64 {
    return switch (mode) {
        .original, .adaptive, .burst => i,
        .thread => row[4],
        .ms1 => row[3] / std.time.ns_per_ms,
        .ms10 => row[3] / (10 * std.time.ns_per_ms),
        .ms100 => row[3] / (100 * std.time.ns_per_ms),
        .wave => 0,
    };
}

// The windowed models see all requests in a bucket. Adaptive only sees
// previously requested bytes in the same extent, and uses no lookahead.
fn plan(rows: []const Row, out: []Range, mode: Policy, gap: usize) ![]Range {
    if (rows.len == 0 or rows.len > out.len or gap > limit) return error.InvalidPlan;
    var extra: usize = 0;
    var credits: [64]usize = @splat(0);
    var bursts: [64]struct {
        extent: u64 = 0,
        region: usize = 0,
        since: u64 = 0,
        hits: usize = 0,
        covered_until: usize = 0,
    } = @splat(.{});
    if (mode == .burst and (gap == 0 or !std.math.isPowerOfTwo(gap))) return error.InvalidSpan;
    for (rows, 0..) |r, i| {
        if (r[2] == 0 or r[2] > limit or r[1] > 512 * limit or r[1] % page != 0 or r[2] % page != 0 or
            (i != 0 and r[3] < rows[i - 1][3])) return error.InvalidRange;
        const start: usize = @intCast(r[1]);
        var end: usize = @intCast(r[1] + r[2]);
        if (mode == .burst) {
            // Three nearby misses in one second unlock bounded read-ahead.
            // Charge speculative bytes to the same extent. Do not pay twice
            // for a part of the interval already covered by this policy.
            if (r[0] >= credits.len) return error.InvalidExtent;
            const region = start / gap;
            const recent = &bursts[(region ^ (r[0] * 17)) % bursts.len];
            if (recent.extent != r[0] or recent.region != region or r[3] - recent.since > std.time.ns_per_s) {
                recent.* = .{ .extent = r[0], .region = region, .since = r[3] };
            }
            const credit = &credits[r[0]];
            credit.* = @min(4 * limit, credit.* + 3 * (end - start));
            recent.hits += 1;
            if (recent.hits >= 3 and start >= recent.covered_until) {
                const added = @min(credit.*, (region + 1) * gap -| end);
                end += added;
                credit.* -= added;
                recent.covered_until = end;
            }
        }
        if (mode == .adaptive) {
            // Allow one speculative byte per demanded byte. Require recent
            // nearby demand before extending forward across a gap.
            extra += @intCast(r[2]);
            var j = i;
            var nearby: usize = 0;
            while (j > 0 and i - j < 64) {
                j -= 1;
                const prior = rows[j];
                if (r[3] - prior[3] > 100 * std.time.ns_per_ms) break;
                if (r[0] != prior[0] or prior[1] >= r[1] or r[1] - prior[1] > 256 * 1024) continue;
                nearby += 1;
                if (nearby == 2) {
                    const added = @min(extra, gap, limit - (end - start));
                    end += added;
                    extra -= added;
                    break;
                }
            }
        }
        out[i] = .{ .bucket = bucket(mode, r, i), .extent = r[0], .start = start, .end = end };
    }
    const ranges = out[0..rows.len];
    if (mode == .original or mode == .adaptive or mode == .burst) return ranges;
    std.mem.sort(Range, ranges, {}, Range.before);
    var n: usize = 0;
    for (ranges) |next| {
        if (n > 0) {
            const prev = &ranges[n - 1];
            if (prev.bucket == next.bucket and prev.extent == next.extent and
                next.start -| prev.end <= gap and next.end - prev.start <= limit)
            {
                prev.end = @max(prev.end, next.end);
                continue;
            }
        }
        ranges[n] = next;
        n += 1;
    }
    return ranges[0..n];
}

test "primary grouping never bridges an extent, time boundary or oversized run" {
    var out: [5]Range = undefined;
    const rows = [_]Row{
        .{ 0, page * 2, page, 0, 0 },         .{ 0, 0, page, 0, 1 },             .{ 1, 0, page, 0, 1 },
        .{ 0, page * 3, page, 1_000_000, 0 }, .{ 0, limit, page, 1_000_001, 0 },
    };
    const p = try plan(&rows, &out, .ms1, page);
    try std.testing.expectEqual(@as(usize, 4), p.len);
    try std.testing.expectEqual(@as(usize, 0), p[0].start);
    try std.testing.expectEqual(@as(usize, 3 * page), p[0].end);
    try std.testing.expectEqual(@as(usize, 3), (try plan(&rows, &out, .wave, limit)).len);
    try std.testing.expectEqual(@as(usize, 5), (try plan(&rows, &out, .original, 0)).len);
    try std.testing.expectError(error.InvalidRange, plan(&.{.{ 0, 1, page, 0, 0 }}, &out, .wave, 0));
}

test "primary adaptive reads need local evidence and respect cumulative byte budget" {
    var out: [4]Range = undefined;
    const rows = [_]Row{ .{ 0, 0, page, 0, 1 }, .{ 0, page, page, 2, 1 }, .{ 0, 2 * page, page, 3, 3 }, .{ 0, 3 * page, page, 200_000_000, 3 } };
    const p = try plan(&rows, &out, .adaptive, limit);
    try std.testing.expectEqual(@as(usize, 4 * page), p[2].end - p[2].start);
    for ([_]usize{ 0, 1, 3 }) |i| try std.testing.expectEqual(@as(usize, page), p[i].end - p[i].start);
}

test "primary burst reads preserve sparse demand and never spend another extent budget" {
    var out: [6]Range = undefined;
    const rows = [_]Row{ .{ 1, 0, limit, 0, 0 }, .{ 0, 0, page, 1, 0 }, .{ 0, page, page, 2, 0 }, .{ 0, 2 * page, page, 3, 0 }, .{ 0, 3 * page, page, 4, 0 }, .{ 0, 30 * page, page, 2_000_000_000, 0 } };
    const p = try plan(&rows, &out, .burst, limit);
    try std.testing.expectEqual(@as(usize, 10 * page), p[3].end - p[3].start);
    for ([_]usize{ 1, 2, 4, 5 }) |i| try std.testing.expectEqual(@as(usize, page), p[i].end - p[i].start);
}

// Demand reads use the page cache as the sole cache. Validate the source
// offset of every returned page and require full coverage on both passes.
test "primary trace cold device replay" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const path = std.c.getenv("ANTFLY_BENCH_PRIMARY_TRACE") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, std.mem.span(path), a, .limited(8 * limit));
    defer a.free(raw);
    const parsed = try std.json.parseFromSlice([]Row, a, raw, .{});
    defer parsed.deinit();
    const rows = parsed.value;
    if (rows.len == 0 or rows.len > 65536) return error.InvalidPlan;
    const out = try a.alloc(Range, rows.len);
    defer a.free(out);
    const baseline = try plan(rows, out, .original, 0);
    var bounds: [64]usize = @splat(0);
    var primary_bytes: usize = 0;
    for (baseline) |r| {
        if (r.extent >= bounds.len) return error.InvalidExtent;
        bounds[r.extent] = @max(bounds[r.extent], r.end);
        primary_bytes += r.end - r.start;
    }
    var bases: [64]usize = undefined;
    var len: usize = 0;
    for (&bases, bounds) |*base, bound| {
        base.* = len;
        len += bound;
        if (len > 512 * limit) return error.InvalidPlan;
    }
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(raw, &digest, .{});
    std.debug.print("\nPRIMARY_PLAN sha256={s} events={d} requested={d}\n", .{ std.fmt.bytesToHex(digest, .lower), rows.len, primary_bytes });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "ranges", .{ .read = true });
    defer file.close(io);
    const buf = try a.alloc(u8, limit);
    defer a.free(buf);
    @memset(buf, 0xa5);
    var cursor: usize = 0;
    while (cursor < len) {
        const n = @min(len - cursor, limit);
        for (0..n / page) |i| std.mem.writeInt(u64, buf[i * page ..][0..8], cursor + i * page, .little);
        try file.writeStreamingAll(io, buf[0..n]);
        cursor += n;
    }
    try file.sync(io);
    if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.RANDOM) != 0) return error.NoAdvice;
    const data = try std.posix.mmap(null, len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(data);
    var seen = try std.DynamicBitSetUnmanaged.initEmpty(a, len / page);
    defer seen.deinit(a);
    const Arm = struct { mode: Policy, gap: usize };
    const arms = [_]Arm{
        .{ .mode = .original, .gap = 0 }, .{ .mode = .ms1, .gap = 0 },     .{ .mode = .ms1, .gap = 64 },
        .{ .mode = .ms10, .gap = 64 },    .{ .mode = .ms100, .gap = 64 },  .{ .mode = .adaptive, .gap = 64 },
        .{ .mode = .thread, .gap = 64 },  .{ .mode = .wave, .gap = 16 },   .{ .mode = .wave, .gap = 64 },
        .{ .mode = .wave, .gap = 128 },   .{ .mode = .burst, .gap = 256 }, .{ .mode = .burst, .gap = 512 },
        .{ .mode = .burst, .gap = 1024 },
    };
    const sparse = std.c.getenv("ANTFLY_BENCH_PRIMARY_SPARSE") != null;
    const reverse = std.c.getenv("ANTFLY_BENCH_PRIMARY_REVERSE") != null;
    if (sparse) {
        var n: usize = 0;
        for (rows, 0..) |r, i| if (i % 32 == 0) {
            rows[n] = r;
            n += 1;
        };
    }
    const sample = if (sparse) rows[0 .. (rows.len + 31) / 32] else rows;
    for (0..arms.len) |index| {
        const arm = arms[if (reverse) arms.len - 1 - index else index];
        const planned = try plan(sample, out, arm.mode, arm.gap * 1024);
        _ = try @import("benchmark_device_io.zig").evictMappedFile(a, file, data);
        for ([_]bool{ false, true }) |warm| {
            seen.unsetAll();
            const before = (try device.baseline()) orelse return error.MissingDevice;
            const start = clock.monotonicNs();
            for (planned) |r| {
                const off = bases[r.extent] + r.start;
                const n = @min(bounds[r.extent], r.end) - r.start;
                if (try file.readPositionalAll(io, buf[0..n], off) != n) return error.ShortRead;
                for (0..n / page) |i| {
                    if (std.mem.readInt(u64, buf[i * page ..][0..8], .little) != off + i * page) return error.BadPage;
                    seen.set(off / page + i);
                }
            }
            const elapsed = clock.monotonicNs() - start;
            const after = (try device.sample()).?;
            for (sample) |r| {
                const first = (bases[r[0]] + r[1]) / page;
                for (first..first + r[2] / page) |i| if (!seen.isSet(i)) return error.Incomplete;
            }
            const reads = after.reads - before.reads;
            const bytes = after.bytes - before.bytes;
            if (warm and (reads != 0 or bytes != 0)) return error.ColdLeakage;
            if (!warm and (reads == 0 or bytes != seen.count() * page)) return error.UnexpectedReadVolume;
            std.debug.print("PRIMARY mode={s} gap={d} sparse={} warm={} events={d} calls={d} reads={d} bytes={d} elapsed_ns={d}\n", .{ @tagName(arm.mode), arm.gap, sparse, warm, sample.len, planned.len, reads, bytes, elapsed });
        }
    }
}
