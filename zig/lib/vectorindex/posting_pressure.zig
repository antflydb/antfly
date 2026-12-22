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

//! Linux only. Exercise the actual cache admission and extended scoring paths
//! with a fixed subset of synthetic leaves. No server or corpus is needed.
const std = @import("std");
const vi = @import("vectorindex");
const quant = @import("antfly_vector").quantizer;
const storage = @import("device");
const Reader = vi.quantized_directory.VerifiedReader;
const alloc = std.heap.page_allocator;
const dims = 1536;
const rows = 76;
const leaves = 12;
const budget = 1024 * 1024;
const Hit = struct {
    id: u64,
    score: f32,

    fn less(_: void, a: Hit, b: Hit) bool {
        return if (a.score == b.score) a.id < b.id else a.score < b.score;
    }
};
const Result = struct {
    hits: [leaves * rows]Hit = undefined,
    resident: usize = 0,
    costs: [leaves]vi.quantized_directory.ScanBytes = undefined,

    fn digest(self: *const Result) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        for (&self.costs) |*cost| {
            hash.update(std.mem.asBytes(&cost.filtered));
            hash.update(std.mem.asBytes(&cost.unfiltered));
        }
        for (&self.hits) |*hit| {
            hash.update(std.mem.asBytes(&hit.id));
            hash.update(std.mem.asBytes(&hit.score));
        }
        return hash.finalResult();
    }
};

fn fixture(random: std.Random) ![]u8 {
    var writer = try vi.quantized_directory.Writer.init(alloc, dims, 2);
    defer writer.deinit();
    var q = try quant.RaBitQuantizer.init(alloc, dims, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    for (0..leaves + 2) |leaf| {
        const n = if (leaf == leaves + 1) rows * leaves else @as(usize, rows);
        const vectors = try alloc.alloc(f32, n * dims);
        defer alloc.free(vectors);
        for (vectors) |*v| v.* = random.floatNorm(f32);
        var centroid: [dims]f32 = undefined;
        for (&centroid) |*v| v.* = random.floatNorm(f32) * 0.1;
        var set = try q.quantize(&centroid, vectors, n);
        defer set.deinit(alloc);
        const ids = try alloc.alloc(u64, n);
        defer alloc.free(ids);
        for (ids, 0..) |*id, i| id.* = leaf * rows + i + 1;
        try writer.appendWithMemberBytes(leaf + 1, &set, std.mem.sliceAsBytes(ids));
    }
    return writer.build();
}

fn query(reader: *Reader, vector: []const f32) !Result {
    var result = Result{};
    // Resolve the entire selected frontier before loading any payload,
    // as in finalizeFlatSearchAdmission. Include both charges in the proof.
    var handles: [leaves]usize = undefined;
    for (&handles, 0..) |*handle, leaf| {
        handle.* = reader.resolveIndex(leaf + 1) orelse return error.MissingLeaf;
        result.costs[leaf] = .{
            .filtered = reader.scanBytesAt(handle.*, true),
            .unfiltered = reader.scanBytesAt(handle.*, false),
        };
    }
    for (handles, 0..) |index, leaf| {
        var lease: vi.hbc_runtime.NativeLeafLease = .{};
        defer lease.release();
        const view = try reader.borrowResident(index, leaf + 1, &lease) orelse
            try reader.getSearchAt(index, leaf + 1, &lease);
        if (view.member_ids.len != rows or view.ex_bits != 4) return error.InvalidFixture;
        if (reader.hotSearchReady(index)) result.resident += 1;
        const set = view.asProto();
        var scorer = try quant.ExEstimator.init(alloc, &set, vector);
        defer scorer.deinit(alloc);
        for (view.member_ids, 0..) |id, i| {
            const d = scorer.estimate(&set, i).distance;
            if (!std.math.isFinite(d)) return error.InvalidScore;
            result.hits[leaf * rows + i] = .{ .id = id, .score = d };
        }
    }
    std.mem.sort(Hit, &result.hits, {}, Hit.less);
    return result;
}

fn now() u64 {
    var ts: std.os.linux.timespec = undefined;
    if (std.os.linux.clock_gettime(.MONOTONIC, &ts) != 0) @panic("clock");
    return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
}

fn sample(io: std.Io) !storage.Device {
    return (try storage.Device.sampleWithIo(io)) orelse error.MissingDevice;
}

const Mode = enum { mapped, refill, retained, competing, oversized, successor };

fn refillSelected(reader: *Reader, file: std.Io.File, io: std.Io) !Reader.ReadStats {
    const Source = struct {
        file: std.Io.File,
        io: std.Io,
        pub fn check(_: @This()) !void {}
        pub fn read(s: @This(), offset: usize, buf: []u8) !void {
            if (try s.file.readPositionalAll(s.io, buf, offset) != buf.len) return error.ShortRead;
        }
    };
    var selected = try std.DynamicBitSetUnmanaged.initEmpty(alloc, reader.reader.posting_count);
    defer selected.deinit(alloc);
    for (0..leaves) |i| {
        const slot = reader.resolveIndex(i + 1) orelse return error.MissingLeaf;
        if (reader.needsVerificationAt(slot)) return error.UnverifiedFixture;
        if (reader.wantsOrderedRead(slot)) selected.set(slot);
    }
    return reader.readOrderedBounded(alloc, io, &selected, Source{ .file = file, .io = io }, 1024 * 1024);
}

// This directory spans multiple metadata pages. A first sparse lookup
// should not pull the entire index into the page cache for admission.
fn sparse(io: std.Io, random: std.Random) !void {
    const n = 1024;
    var writer = try vi.quantized_directory.Writer.init(alloc, 64, 2);
    defer writer.deinit();
    var q = try quant.RaBitQuantizer.init(alloc, 64, 42, .cosine);
    defer q.deinit();
    q.ex_bits = 4;
    var vector: [64]f32 = undefined;
    for (&vector) |*v| v.* = random.floatNorm(f32);
    var set = try q.quantize(&@as([64]f32, @splat(0.1)), &vector, 1);
    defer set.deinit(alloc);
    for (1..n + 1) |id| {
        const member: u64 = id;
        try writer.appendWithMemberBytes(id, &set, std.mem.asBytes(&member));
    }
    const data = try writer.build();
    defer alloc.free(data);
    const dir = std.Io.Dir.cwd();
    const file = try dir.createFile(io, "sparse.bin", .{ .read = true, .exclusive = true });
    defer file.close(io);
    try dir.deleteFile(io, "sparse.bin");
    try file.writeStreamingAll(io, data);
    try file.sync(io);
    const map = try std.posix.mmap(null, data.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(map);
    try std.posix.madvise(map.ptr, map.len, std.posix.MADV.RANDOM);
    if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.RANDOM) != 0) return error.AdviceFailed;
    for ([_]bool{ false, true, true, false }) |cache| {
        var reader = try Reader.init(alloc, map);
        defer reader.deinit();
        reader.mapped_checksum_reads = true;
        if (cache) reader.enableHotLeaves(budget);
        const pages = try storage.evictSyncedFixtureIo(alloc, io, file, map);
        const before = try sample(io);
        const id = n - 7;
        const index = reader.resolveIndex(id) orelse return error.MissingLeaf;
        if (index != id - 1) return error.BadIndex;
        const cost = reader.scanBytesAt(index, true);
        var lease: vi.hbc_runtime.NativeLeafLease = .{};
        defer lease.release();
        const view = try reader.getSearchAt(index, id, &lease);
        if (view.member_ids.len != 1 or view.member_ids[0] != id) return error.InvalidFixture;
        const delta = try (try sample(io)).difference(before);
        if (delta.reads == 0 or delta.bytes == 0) return error.UnaccountedRead;
        std.debug.print("sparse cache={} pages={} charge={} reads={} bytes={}\n", .{ cache, pages, cost, delta.reads, delta.bytes });
    }
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    var prng = std.Random.DefaultPrng.init(17);
    if (std.c.getenv("ANTFLY_BENCH_SPARSE_ADMISSION") != null) return sparse(io, prng.random());
    const data = try fixture(prng.random());
    defer alloc.free(data);
    var reference = try Reader.init(alloc, data);
    defer reference.deinit();
    var vector: [dims]f32 = undefined;
    for (&vector) |*v| v.* = prng.random().floatNorm(f32);
    const proof = (try query(&reference, &vector)).digest();
    const dir = std.Io.Dir.cwd();
    const file = try dir.createFile(io, "postings.bin", .{ .read = true, .exclusive = true });
    defer file.close(io);
    try dir.deleteFile(io, "postings.bin");
    try file.writeStreamingAll(io, data);
    try file.sync(io);
    const map = try std.posix.mmap(null, data.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(map);
    // Model random mapped access without kernel read-ahead fetching the
    // entire fixture from the first access to the directory index.
    if (std.c.getenv("ANTFLY_BENCH_NORMAL_READAHEAD") == null) {
        try std.posix.madvise(map.ptr, map.len, std.posix.MADV.RANDOM);
        if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.RANDOM) != 0) return error.AdviceFailed;
    }
    std.debug.print("fixture admission=1 budget={} bytes={} hits={} sha256={s}\n", .{ budget, data.len, leaves * rows, std.fmt.bytesToHex(proof, .lower) });
    // Each process exercises only one policy so the process-wide
    // admission cooldown cannot carry over from another treatment.
    const name = std.c.getenv("ANTFLY_BENCH_PRESSURE_MODE") orelse return error.MissingMode;
    const mode = std.meta.stringToEnum(Mode, std.mem.span(name)) orelse return error.InvalidMode;
    {
        var reader = try Reader.init(alloc, map);
        defer reader.deinit();
        reader.mapped_checksum_reads = true;
        const retain = mode != .mapped and mode != .refill;
        reader.refill_evicted = mode == .refill;
        if (reader.refill_evicted) try reader.enableOrderedReads();
        if (retain) reader.enableHotLeaves(budget);
        for (0..3) |_| {
            const warm = try query(&reader, &vector);
            if (!std.mem.eql(u8, &proof, &warm.digest())) return error.WarmMismatch;
        }
        for (0..leaves) |i| if (reader.hotSearchReady(i) != retain) return error.InvalidWarmSet;
        if (mode == .competing or mode == .oversized) {
            const i = if (mode == .competing) @as(usize, leaves) else leaves + 1;
            for (0..2) |_| {
                var lease: vi.hbc_runtime.NativeLeafLease = .{};
                defer lease.release();
                _ = try reader.getSearchAt(i, i + 1, &lease);
            }
        }
        // A checkpoint can retain the exact mapping while replacing its
        // verification state. Exercise adjacent-read selection before any
        // scoring lease is acquired, as the flat search planner does.
        var successor: Reader = undefined;
        if (mode == .successor) {
            successor = try Reader.init(alloc, map);
            errdefer successor.deinit();
            successor.mapped_checksum_reads = true;
            successor.enableHotLeaves(budget);
            if (!successor.inheritHotLeaves(&reader)) return error.InheritanceFailed;
        }
        defer if (mode == .successor) successor.deinit();
        const active = if (mode == .successor) &successor else &reader;
        var kept: usize = 0;
        for (0..leaves) |i| kept += @intFromBool(active.hotSearchReady(i));
        for (0..3) |round| {
            const pages = try storage.evictSyncedFixtureIo(alloc, io, file, map);
            const before = try sample(io);
            const start = now();
            if (mode == .successor) {
                var selected = try std.DynamicBitSetUnmanaged.initEmpty(alloc, active.reader.posting_count);
                defer selected.deinit(alloc);
                for (0..leaves) |i| {
                    const slot = active.resolveIndex(i + 1) orelse return error.MissingLeaf;
                    if (active.canGroupColdEntry(slot)) selected.set(slot);
                }
                for (0..leaves) |i| _ = active.planAdjacentSpan(&selected, i);
            }
            const planned = if (mode == .refill) try refillSelected(active, file, io) else Reader.ReadStats{};
            const result = try query(active, &vector);
            const elapsed = now() - start;
            const cost = try (try sample(io)).difference(before);
            if (!std.mem.eql(u8, &proof, &result.digest())) return error.OrderMismatch;
            std.debug.print("wave mode={s} kept={} round={} pages={} reads={} bytes={} ns={} resident={} planned_calls={} planned_bytes={}\n", .{ @tagName(mode), kept, round, pages, cost.reads, cost.bytes, elapsed, result.resident, planned.calls, planned.bytes });
        }
    }
}
