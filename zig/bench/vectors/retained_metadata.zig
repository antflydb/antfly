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
    elapsed: u64 = 0,
    failure: ?anyerror = null,

    fn lookup(self: *Worker) !void {
        var offset: usize = 0;
        while (offset < self.candidates.len) {
            const n = @min(self.candidates.len - offset, 128);
            var batch: [128]Candidate = undefined;
            @memcpy(batch[0..n], self.candidates[offset..][0..n]);
            std.mem.sort(Candidate, batch[0..n], {}, Candidate.less);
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

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const alloc = init.arena.allocator();
    const args = try init.minimal.args.toSlice(alloc);
    if (args.len != 4) return error.ExpectedSegmentManifestCallerCount;
    const count = try std.fmt.parseInt(usize, args[3], 10);
    const manifest = try std.Io.Dir.cwd().readFileAlloc(io, args[2], alloc, .limited(16 * 1024 * 1024));
    const queries = try std.json.parseFromSliceLeaky([][]Candidate, alloc, manifest, .{});
    if (count == 0 or count > 8 or count > queries.len) return error.InvalidCallerCount;
    for (queries[0..count]) |rows| if (rows.len == 0) return error.EmptyQuery;
    const file = try std.Io.Dir.cwd().openFile(io, args[1], .{});
    defer file.close(io);
    if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED) != 0) return error.EvictionFailed;
    const map = try std.posix.mmap(null, @intCast(try file.length(io)), .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(map);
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
            workers[i] = .{ .candidates = rows, .directory = &dir };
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
