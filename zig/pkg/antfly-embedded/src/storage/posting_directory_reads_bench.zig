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
const vi = @import("antfly_vectorindex");
const clock = @import("antfly_platform").time;
const leaves = 2624;
const rows = 112;
const dims = 768;
const a = std.heap.smp_allocator;

const Plane = enum { original, posting, centroid, together };

fn buildSegment(include_centroids: bool) ![]u8 {
    var c = try vi.centroid_directory.Writer.init(a, dims, 1, 64);
    defer c.deinit();
    var q = try vi.quantized_directory.Writer.init(a, dims, 2);
    defer q.deinit();
    var v = try vi.hbc_vector_directory.Writer.init(a);
    defer v.deinit();
    var centroid: [dims]f32 = @splat(1);
    var codes: [rows * (dims / 64)]u64 = @splat(0x5555555555555555);
    var counts: [rows]u32 = @splat(dims / 2);
    var values: [rows]f32 = @splat(1);
    for (1..leaves + 1) |id| {
        if (include_centroids) {
            centroid[0] = @floatFromInt(id);
            try c.append(id, 1, &centroid, 1);
        }
        codes[0] = id;
        try q.append(id, &.{ .metric = .cosine, .centroid = &centroid, .codes = .{ .count = rows, .width = dims / 64, .data = &codes }, .code_counts = &counts, .centroid_distances = &values, .quantized_dot_products = &values, .centroid_dot_products = &values, .centroid_norm = 1 });
        for (0..rows) |r| {
            const member = (id - 1) * rows + r + 1;
            var metadata: [52]u8 = @splat('x');
            std.mem.writeInt(u64, metadata[0..8], member, .little);
            try v.appendRow(member, "leaf-001", &metadata);
        }
    }
    var segment = vi.posting_segment.Writer.init(a);
    defer segment.deinit();
    const qb = try q.build();
    defer a.free(qb);
    const vb = try v.build();
    defer a.free(vb);
    try segment.appendValueBorrowedAt(0, .quantized_directory, 1, qb);
    try segment.appendValueBorrowedAt(0, .vector_directory, 1, vb);
    if (include_centroids) {
        const cb = try c.build();
        defer a.free(cb);
        try segment.appendValueBorrowedAt(0, .centroid_directory, 1, cb);
        return segment.build();
    }
    return segment.build();
}

const Caller = struct {
    id: usize,
    elapsed: u64 = 0,
    failure: ?anyerror = null,
    sparse: bool,
    metadata_only: bool,
    plane: Plane,
    segment: *vi.posting_segment.VerifiedReader,
    deltas: []vi.posting_segment.VerifiedReader,

    fn read(self: *Caller, q: *vi.quantized_directory.VerifiedReader, v: *vi.hbc_vector_directory.Reader) !void {
        var rand = std.Random.DefaultPrng.init(4001 + self.id);
        const random = rand.random();
        if (self.plane == .centroid or self.plane == .together) {
            const encoded = (try self.segment.getValue(0, .centroid_directory)) orelse return error.MissingCentroids;
            const centroids = try vi.centroid_directory.Reader.init(encoded);
            var blocks = centroids.blocks();
            // Unit query along coordinate zero. Every candidate has a unique score.
            var best: u64 = 0;
            var score: f32 = 0;
            while (try blocks.next()) |block| {
                for (block.posting_ids, 0..) |id, i| {
                    const value = block.vectors[i * dims];
                    if (value != @as(f32, @floatFromInt(id))) return error.WrongCentroid;
                    if (value > score) {
                        best = id;
                        score = value;
                    }
                }
            }
            if (best != leaves) return error.WrongRanking;
            if (self.plane == .centroid) return;
        }
        if (self.metadata_only) {
            var remaining: usize = 521;
            while (remaining != 0) {
                var storage: [256]u64 = undefined;
                const ids = storage[0..@min(storage.len, remaining)];
                for (ids) |*id| id.* = 1 + random.uintLessThan(usize, rows * leaves);
                std.mem.sort(u64, ids, {}, std.sort.asc(u64));
                var values: [256]?[]const u8 = undefined;
                var resolved: [256]bool = @splat(false);
                try vi.posting_segment.resolveMetadataDeltas(self.deltas, ids, values[0..ids.len], resolved[0..ids.len]);
                var missing: [256]u64 = undefined;
                var base: [256]?[]const u8 = undefined;
                var count: usize = 0;
                for (ids, resolved[0..ids.len]) |id, found| {
                    if (found) continue;
                    missing[count] = id;
                    count += 1;
                }
                try v.getManySorted(.metadata, missing[0..count], base[0..count]);
                var next: usize = 0;
                for (resolved[0..ids.len], 0..) |found, i| {
                    if (found) continue;
                    values[i] = base[next];
                    next += 1;
                }
                for (ids, values[0..ids.len]) |id, maybe_value| {
                    if (id % 8 == 0 and self.deltas.len != 0) {
                        if ((id / 8 + self.deltas.len) % 2 == 0) {
                            if (maybe_value != null) return error.ResurrectedMetadata;
                        } else if (!std.mem.eql(u8, maybe_value orelse return error.MissingMetadata, &.{@intCast(self.deltas.len)})) return error.WrongDelta;
                        continue;
                    }
                    const value = maybe_value orelse return error.MissingMetadata;
                    var expected: [52]u8 = @splat('x');
                    std.mem.writeInt(u64, expected[0..8], id, .little);
                    if (!std.mem.eql(u8, &expected, value)) return error.WrongMetadata;
                }
                remaining -= ids.len;
            }
            return;
        }
        for (0..if (self.sparse) @as(usize, 1) else 64) |_| {
            const leaf = 1 + random.uintLessThan(usize, leaves);
            const view = (try q.get(leaf)) orelse return error.MissingPosting;
            if (view.count != rows or view.codes[0] != leaf) return error.WrongPosting;
        }
        if (self.plane == .posting) return;
        for (0..if (self.sparse) @as(usize, 1) else 701) |_| {
            const id = 1 + random.uintLessThan(usize, rows * leaves);
            const value = (try v.get(.metadata, id)) orelse return error.MissingMetadata;
            if (std.mem.readInt(u64, value[0..8], .little) != id) return error.WrongMetadata;
        }
    }
    fn run(self: *Caller, q: *vi.quantized_directory.VerifiedReader, v: *vi.hbc_vector_directory.Reader, gate: *std.Io.Event, ready: *std.atomic.Value(usize)) void {
        _ = ready.fetchAdd(1, .release);
        gate.waitUncancelable(std.testing.io);
        const start = clock.monotonicNs();
        self.read(q, v) catch |err| {
            self.failure = err;
        };
        self.elapsed = clock.monotonicNs() - start;
    }
};

test "cold posting directory traversal benchmark" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    if (std.c.getenv("ANTFLY_BENCH_POSTING_READS") == null) return error.SkipZigTest;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "posting.afps", .{ .read = true });
    defer file.close(io);
    const plane: Plane = if (std.c.getenv("ANTFLY_BENCH_POSTING_PLANE")) |raw|
        std.meta.stringToEnum(Plane, std.mem.span(raw)) orelse return error.UnknownPlane
    else
        .original;
    const size = blk: {
        const segment = try buildSegment(plane != .original);
        defer a.free(segment);
        try file.writeStreamingAll(io, segment);
        try file.sync(io);
        break :blk segment.len;
    };
    const Mode = enum { random, normal, checksum, directory };
    const sparse = std.c.getenv("ANTFLY_BENCH_POSTING_SPARSE") != null;
    const mixed = std.c.getenv("ANTFLY_BENCH_POSTING_MIXED") != null;
    const metadata_only = std.c.getenv("ANTFLY_BENCH_POSTING_METADATA_ONLY") != null;
    if (metadata_only and (mixed or sparse)) return error.ConflictingBenchShapes;
    if (mixed and sparse) return error.ConflictingBenchShapes;
    const depth = if (std.c.getenv("ANTFLY_BENCH_POSTING_DELTAS")) |raw| try std.fmt.parseInt(usize, std.mem.span(raw), 10) else 0;
    if (depth > 4 or (depth != 0 and !metadata_only)) return error.InvalidDeltaDepth;
    var files: [4]std.Io.File = undefined;
    var sizes: [4]usize = undefined;
    var opened: usize = 0;
    defer for (files[0..opened]) |f| f.close(io);
    for (0..depth) |i| {
        var writer = vi.posting_segment.Writer.init(a);
        defer writer.deinit();
        const value = [1]u8{@intCast(i + 1)};
        for (1..rows * leaves / 8 + 1) |k| {
            const deleted = (k + i + 1) % 2 == 0;
            try writer.appendValueBorrowedAt(8 * k, if (deleted) .vector_metadata_tombstone else .vector_metadata, i + 1, &value);
        }
        const bytes = try writer.build();
        defer a.free(bytes);
        const name = [1]u8{@as(u8, 'a') + @as(u8, @intCast(i))};
        files[i] = try tmp.dir.createFile(io, &name, .{ .read = true });
        opened += 1;
        sizes[i] = bytes.len;
        try files[i].writeStreamingAll(io, bytes);
        try files[i].sync(io);
    }
    for ([_]Mode{ .random, .checksum, .directory, .normal, .normal, .directory, .checksum, .random }) |mode| {
        if (std.c.getenv("ANTFLY_BENCH_POSTING_DELTAS") != null and mode != .checksum) continue;
        if (plane != .original and mode != .checksum) continue;
        if (mode == .directory and !metadata_only) continue;
        try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
        const Device = @import("benchmark_device_io.zig").Device;
        const open_device = if (metadata_only) try Device.sample() else null;
        const open_start = clock.monotonicNs();
        const mapped = mode == .checksum and std.c.getenv("ANTFLY_BENCH_POSTING_DEMAND_CRC") == null;
        var mappings: [4][]align(std.heap.page_size_min) u8 = undefined;
        var readers: [4]vi.posting_segment.VerifiedReader = undefined;
        var initialized: usize = 0;
        defer for (0..initialized) |i| {
            readers[i].deinit();
            std.posix.munmap(mappings[i]);
        };
        for (0..depth) |i| {
            try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(files[i].handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
            const mapping = try std.posix.mmap(null, sizes[i], .{ .READ = true }, .{ .TYPE = .SHARED }, files[i].handle, 0);
            errdefer std.posix.munmap(mapping);
            try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.RANDOM);
            readers[i] = try vi.posting_segment.VerifiedReader.initFromReader(a, try vi.posting_segment.Reader.initWithMappedChecksums(mapping, mapped));
            mappings[i] = mapping;
            initialized += 1;
        }
        const map = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        defer std.posix.munmap(map);
        try std.posix.madvise(map.ptr, map.len, if (mode == .normal) std.posix.MADV.NORMAL else std.posix.MADV.RANDOM);
        var segment = try vi.posting_segment.VerifiedReader.initFromReader(a, try vi.posting_segment.Reader.initWithMappedChecksums(map, mapped));
        defer segment.deinit();
        var q = try vi.quantized_directory.VerifiedReader.init(a, (try segment.getNestedContainer(0, .quantized_directory)).?);
        defer q.deinit();
        var v = try vi.hbc_vector_directory.Reader.init(a, (try segment.getNestedContainer(0, .vector_directory)).?);
        defer v.deinit();
        v.mapped_checksum_reads = mode == .checksum;
        q.mapped_checksum_reads = mode == .checksum;
        if (mode == .directory) {
            // Start all three readers with random advice. Isolate changing
            // the nested metadata mapping after opening and validating roots.
            const page = std.heap.pageSize();
            const start = std.mem.alignBackward(usize, @intFromPtr(v.data.ptr), page);
            try std.posix.madvise(@ptrFromInt(start), @intFromPtr(v.data.ptr) - start + v.data.len, std.posix.MADV.NORMAL);
        }
        if (open_device) |begin| {
            const end = (try Device.sample()).?;
            std.debug.print("POSTING_OPEN mode={s} ns={d} reads={d} bytes={d}\n", .{ @tagName(mode), clock.monotonicNs() - open_start, end.reads - begin.reads, end.bytes - begin.bytes });
        }
        for ([_]bool{ false, true }) |warm| {
            var gate: std.Io.Event = .unset;
            var ready = std.atomic.Value(usize).init(0);
            var callers: [8]Caller = undefined;
            var threads: [8]std.Thread = undefined;
            var started: usize = 0;
            var start_ns: u64 = 0;
            const device_start = try Device.sample();
            var before: std.c.rusage = undefined;
            try std.testing.expectEqual(@as(c_int, 0), std.c.getrusage(std.c.rusage.SELF, &before));
            {
                defer {
                    gate.set(io);
                    for (threads[0..started]) |thread| thread.join();
                }
                for (&callers, 0..) |*caller, id| {
                    caller.* = .{ .id = id, .plane = plane, .segment = &segment, .deltas = readers[0..depth], .metadata_only = metadata_only, .sparse = sparse or (mixed and id % 2 == 1) };
                    threads[id] = try std.Thread.spawn(.{}, Caller.run, .{ caller, &q, &v, &gate, &ready });
                    started += 1;
                }
                while (ready.load(.acquire) != started) std.atomic.spinLoopHint();
                start_ns = clock.monotonicNs();
            }
            const wave_ns = clock.monotonicNs() - start_ns;
            var after: std.c.rusage = undefined;
            try std.testing.expectEqual(@as(c_int, 0), std.c.getrusage(std.c.rusage.SELF, &after));
            var slowest: u64 = 0;
            var slowest_sparse: u64 = 0;
            var slowest_broad: u64 = 0;
            for (callers) |c| {
                if (c.failure) |err| return err;
                slowest = @max(slowest, c.elapsed);
                if (c.sparse) slowest_sparse = @max(slowest_sparse, c.elapsed) else slowest_broad = @max(slowest_broad, c.elapsed);
            }
            std.debug.print("POSTING_WAVE plane={s} advice={s} warm={} elapsed_ns={d} slowest_ns={d}\n", .{ @tagName(plane), @tagName(mode), warm, wave_ns, slowest });
            if (metadata_only) std.debug.print("POSTING_METADATA advice={s} warm={} callers=8 ids_per_caller=521 deltas={d} slowest_ns={d}\n", .{ @tagName(mode), warm, depth, slowest });
            if (mixed) std.debug.print("POSTING_MIXED advice={s} warm={} broad_clients=4 sparse_clients=4 broad_max_ns={d} sparse_max_ns={d}\n", .{ @tagName(mode), warm, slowest_broad, slowest_sparse });
            if (device_start) |begin| {
                const end = (try Device.sample()).?;
                std.debug.print("POSTING_IO mode={s} sparse={} warm={} reads={d} bytes={d}\n", .{ @tagName(mode), sparse, warm, end.reads - begin.reads, end.bytes - begin.bytes });
            }
            std.debug.print("POSTING_DIRECTORY bytes={d} clients=8 advice={s} warm={} slowest_ns={d} input_blocks={d} major_faults={d}\n", .{ size, @tagName(mode), warm, slowest, after.inblock - before.inblock, after.majflt - before.majflt });
        }
    }
}
