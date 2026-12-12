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
const vi = @import("vi");
const now = @import("antfly_platform").time.monotonicNs;
const Device = @import("bench_io").Device;
const Directory = vi.hbc_vector_directory.Reader;
const Candidate = struct {
    id: u64,
    expected: []const u8,
    fn less(_: void, a: Candidate, b: Candidate) bool {
        return a.id < b.id;
    }
};

const Worker = struct {
    candidates: []const Candidate,
    directory: *const Directory,
    query_order: bool,
    elapsed: u64 = 0,
    failure: ?anyerror = null,

    fn lookup(self: *Worker) !void {
        // Keep every storage call bounded at 128 IDs in both trials. In the
        // query-order trial charge copying and sorting to the caller's clock.
        const ordered = if (self.query_order) try std.heap.page_allocator.dupe(Candidate, self.candidates) else null;
        defer if (ordered) |rows| std.heap.page_allocator.free(rows);
        if (ordered) |rows| std.mem.sort(Candidate, rows, {}, Candidate.less);
        const candidates = ordered orelse self.candidates;
        var offset: usize = 0;
        while (offset < candidates.len) {
            const n = @min(candidates.len - offset, 128);
            var batch: [128]Candidate = undefined;
            @memcpy(batch[0..n], candidates[offset..][0..n]);
            if (!self.query_order) std.mem.sort(Candidate, batch[0..n], {}, Candidate.less);
            var ids: [128]u64 = undefined;
            for (batch[0..n], ids[0..n]) |row, *id| id.* = row.id;
            var values: [128]?[]const u8 = undefined;
            try self.directory.getManySorted(.metadata, ids[0..n], values[0..n]);
            for (batch[0..n], values[0..n]) |row, value| {
                if (!std.mem.eql(u8, row.expected, value orelse return error.MissingCandidate)) return error.WrongMetadata;
            }
            offset += n;
        }
    }

    fn run(self: *Worker, io: std.Io, gate: *std.Io.Event, ready: *std.atomic.Value(usize)) void {
        _ = ready.fetchAdd(1, .release);
        gate.waitUncancelable(io);
        const start = now();
        self.lookup() catch |err| {
            self.failure = err;
        };
        self.elapsed = now() - start;
    }
};

// A public fixture with the retained shard's approximate row width, block
// count and query sizes. Neighboring blocks in a wave are interspersed with
// scattered accesses. The private capture remains the performance control.
fn generate(io: std.Io, alloc: std.mem.Allocator, segment_path: []const u8, manifest_path: []const u8) !void {
    const row_count: u64 = 290936;
    var directory = try vi.hbc_vector_directory.Writer.init(alloc);
    defer directory.deinit();
    const counts = [_]usize{ 521, 376, 899, 871, 737, 854, 612, 896 };
    var queries: [counts.len][]Candidate = undefined;
    var prng = std.Random.DefaultPrng.init(521);
    const random = prng.random();
    for (counts, &queries) |n, *query| {
        query.* = try alloc.alloc(Candidate, n);
        var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer seen.deinit(alloc);
        var block: u64 = 0;
        for (query.*, 0..) |*row, i| {
            block = if (i % 3 == 0) random.uintLessThan(u64, row_count / 256) else (block + 1) % (row_count / 256);
            while (true) {
                const id = 1 + block * 256 + random.uintLessThan(u64, 256);
                if ((try seen.getOrPut(alloc, id)).found_existing) continue;
                const expected = try alloc.create([64]u8);
                expected.* = syntheticValue(id);
                row.* = .{ .id = id, .expected = expected };
                break;
            }
        }
    }
    for (1..row_count + 1) |id| try directory.appendRow(id, "leaf-001", &syntheticValue(id));
    const raw = try directory.build();
    defer alloc.free(raw);
    var segment = vi.posting_segment.Writer.init(alloc);
    defer segment.deinit();
    try segment.appendValueBorrowedAt(0, .vector_directory, 1, raw);
    const bytes = try segment.build();
    defer alloc.free(bytes);
    const manifest = try std.json.Stringify.valueAlloc(alloc, queries, .{});
    const cwd = std.Io.Dir.cwd();
    const file = try cwd.createFile(io, segment_path, .{ .exclusive = true });
    defer file.close(io);
    errdefer cwd.deleteFile(io, segment_path) catch {};
    const plan = try cwd.createFile(io, manifest_path, .{ .exclusive = true });
    defer plan.close(io);
    errdefer cwd.deleteFile(io, manifest_path) catch {};
    try file.writeStreamingAll(io, bytes);
    try file.sync(io);
    try plan.writeStreamingAll(io, manifest);
}

fn syntheticValue(id: u64) [64]u8 {
    var bytes: [32]u8 = @splat(0);
    std.mem.writeInt(u64, bytes[0..8], id, .little);
    return std.fmt.bytesToHex(bytes, .lower);
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const alloc = init.arena.allocator();
    const args = try init.minimal.args.toSlice(alloc);
    if (args.len != 4) return error.ExpectedSegmentManifestCallerCount;
    if (std.mem.eql(u8, args[1], "--generate")) return generate(io, alloc, args[2], args[3]);
    const count = try std.fmt.parseInt(usize, args[3], 10);
    const manifest = try std.Io.Dir.cwd().readFileAlloc(io, args[2], alloc, .limited(16 * 1024 * 1024));
    const queries = try std.json.parseFromSliceLeaky([][]Candidate, alloc, manifest, .{});
    if (count == 0 or count > 8 or count > queries.len) return error.InvalidCallerCount;
    for (queries[0..count]) |rows| if (rows.len == 0) return error.EmptyQuery;
    const file = try std.Io.Dir.cwd().openFile(io, args[1], .{});
    defer file.close(io);
    const map = try std.posix.mmap(null, @intCast(try file.length(io)), .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(map);
    const pages = try @import("bench_io").evictMappedFile(alloc, file, map);
    const query_order = @import("antfly_platform").env.getenvBool("ANTFLY_BENCH_METADATA_QUERY_ORDER");
    std.debug.print("metadata_order query_wide={} nonresident_pages={d}\n", .{ query_order, pages });
    try std.posix.madvise(map.ptr, map.len, std.posix.MADV.RANDOM);
    const start = now();
    var segment = try vi.posting_segment.VerifiedReader.initFromReader(alloc, try vi.posting_segment.Reader.initWithMappedChecksums(map, true));
    defer segment.deinit();
    var dir = try Directory.init(alloc, (try segment.getNestedContainer(0, .vector_directory)) orelse return error.MissingDirectory);
    defer dir.deinit();
    dir.mapped_checksum_reads = true;
    std.debug.print("open_ns={d}\n", .{now() - start});
    for ([_]bool{ false, true }) |warm| {
        var workers: [8]Worker = undefined;
        var threads: [8]std.Thread = undefined;
        var ready = std.atomic.Value(usize).init(0);
        var gate: std.Io.Event = .unset;
        var started: usize = 0;
        errdefer {
            gate.set(io);
            for (threads[0..started]) |t| t.join();
        }
        for (queries[0..count], 0..) |rows, i| {
            workers[i] = .{ .candidates = rows, .directory = &dir, .query_order = query_order };
            threads[i] = try std.Thread.spawn(.{}, Worker.run, .{ &workers[i], io, &gate, &ready });
            started += 1;
        }
        while (ready.load(.acquire) < count) std.atomic.spinLoopHint();
        const before = try Device.sampleWithIo(io);
        const begin = now();
        gate.set(io);
        for (threads[0..started]) |t| t.join();
        started = 0;
        const elapsed = now() - begin;
        if (before) |previous| {
            const current = (try Device.sampleWithIo(io)).?;
            std.debug.print("warm={} reads={d} bytes={d}\n", .{ warm, current.reads - previous.reads, current.bytes - previous.bytes });
        }
        var slowest: u64 = 0;
        for (workers[0..count]) |w| {
            if (w.failure) |err| return err;
            slowest = @max(slowest, w.elapsed);
        }
        std.debug.print("callers={d} warm={} wave_ns={d} slowest_ns={d}\n", .{ count, warm, elapsed, slowest });
    }
}
