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

fn buildSegment() ![]u8 {
    var q = try vi.quantized_directory.Writer.init(a, dims, 2);
    defer q.deinit();
    var v = try vi.hbc_vector_directory.Writer.init(a);
    defer v.deinit();
    var centroid: [dims]f32 = @splat(1);
    var codes: [rows * (dims / 64)]u64 = @splat(0x5555555555555555);
    var counts: [rows]u32 = @splat(dims / 2);
    var values: [rows]f32 = @splat(1);
    for (1..leaves + 1) |id| {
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
    return segment.build();
}

const Caller = struct {
    id: usize,
    elapsed: u64 = 0,
    failure: ?anyerror = null,
    sparse: bool,
    metadata_only: bool,

    fn read(self: *Caller, q: *vi.quantized_directory.VerifiedReader, v: *vi.hbc_vector_directory.Reader) !void {
        var rand = std.Random.DefaultPrng.init(4001 + self.id);
        const random = rand.random();
        if (self.metadata_only) {
            var remaining: usize = 521;
            while (remaining != 0) {
                var storage: [256]u64 = undefined;
                const ids = storage[0..@min(storage.len, remaining)];
                for (ids) |*id| id.* = 1 + random.uintLessThan(usize, rows * leaves);
                std.mem.sort(u64, ids, {}, std.sort.asc(u64));
                var values: [256]?[]const u8 = undefined;
                try v.getManySorted(.metadata, ids, values[0..ids.len]);
                for (ids, values[0..ids.len]) |id, maybe_value| {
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
    const size = blk: {
        const segment = try buildSegment();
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
    for ([_]Mode{ .random, .checksum, .directory, .normal, .normal, .directory, .checksum, .random }) |mode| {
        if (mode == .directory and !metadata_only) continue;
        try std.testing.expectEqual(@as(usize, 0), std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED));
        const Device = @import("benchmark_device_io.zig").Device;
        const open_device = if (metadata_only) try Device.sample() else null;
        const open_start = clock.monotonicNs();
        const map = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        defer std.posix.munmap(map);
        try std.posix.madvise(map.ptr, map.len, if (mode == .normal) std.posix.MADV.NORMAL else std.posix.MADV.RANDOM);
        var segment = try vi.posting_segment.VerifiedReader.init(a, map);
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
            const device_start = try Device.sample();
            var before: std.c.rusage = undefined;
            try std.testing.expectEqual(@as(c_int, 0), std.c.getrusage(std.c.rusage.SELF, &before));
            {
                defer {
                    gate.set(io);
                    for (threads[0..started]) |thread| thread.join();
                }
                for (&callers, 0..) |*caller, id| {
                    caller.* = .{ .id = id, .metadata_only = metadata_only, .sparse = sparse or (mixed and id % 2 == 1) };
                    threads[id] = try std.Thread.spawn(.{}, Caller.run, .{ caller, &q, &v, &gate, &ready });
                    started += 1;
                }
                while (ready.load(.acquire) != started) std.atomic.spinLoopHint();
            }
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
            if (metadata_only) std.debug.print("POSTING_METADATA advice={s} warm={} callers=8 ids_per_caller=521 slowest_ns={d}\n", .{ @tagName(mode), warm, slowest });
            if (mixed) std.debug.print("POSTING_MIXED advice={s} warm={} broad_clients=4 sparse_clients=4 broad_max_ns={d} sparse_max_ns={d}\n", .{ @tagName(mode), warm, slowest_broad, slowest_sparse });
            if (device_start) |begin| {
                const end = (try Device.sample()).?;
                std.debug.print("POSTING_IO mode={s} sparse={} warm={} reads={d} bytes={d}\n", .{ @tagName(mode), sparse, warm, end.reads - begin.reads, end.bytes - begin.bytes });
            }
            std.debug.print("POSTING_DIRECTORY bytes={d} clients=8 advice={s} warm={} slowest_ns={d} input_blocks={d} major_faults={d}\n", .{ size, @tagName(mode), warm, slowest, after.inblock - before.inblock, after.majflt - before.majflt });
        }
    }
}
