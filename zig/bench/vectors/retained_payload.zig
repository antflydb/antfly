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
// Linux storage probe for exact cosine reranking. The manifest assigns two
// physical locations to each candidate with identical little-endian float32
// coordinates. Slot zero is the packed file; native slots start at one.
const dimensions = 768;
const vector_bytes = dimensions * @sizeOf(f32);
const Row = struct { id: u64, file: usize, offset: u64, packed_offset: u64 };
const Query = struct { ordinal: usize, vector: []const f32, rows: []const Row };
// Relative dispatch times from the first eight public qualification requests.
const opening_offsets_ns = [_]u64{ 0, 507116079, 1077898026, 1632941008, 2248468876, 2866024971, 3379991055, 4010811806 };
const Plan = struct { paths: []const []const u8, queries: []const Query };
const Read = struct {
    file: usize,
    offset: u64,
    id: u64,
    fn less(_: void, a: Read, b: Read) bool {
        return a.file < b.file or (a.file == b.file and a.offset < b.offset);
    }
};
const Score = struct {
    id: u64,
    distance: f64,
    fn less(_: void, a: Score, b: Score) bool {
        return a.distance < b.distance or (a.distance == b.distance and a.id < b.id);
    }
};
fn now(io: std.Io) u64 {
    return @intCast(std.Io.Clock.awake.now(io).nanoseconds);
}
const Worker = struct {
    query: Query,
    files: []const std.Io.File,
    packed_layout: bool,
    io: std.Io,
    gate: *std.Io.Event,
    ready: *std.atomic.Value(u32),
    release_ns: *const u64,
    offset_ns: u64 = 0,
    dispatched_ns: u64 = 0,
    digest: [32]u8 = undefined,
    elapsed: u64 = 0,
    ops: usize = 0,
    bytes: usize = 0,
    failure: ?anyerror = null,
    fn run(self: *@This()) void {
        _ = self.ready.fetchAdd(1, .release);
        self.gate.waitUncancelable(self.io);
        const deadline = self.release_ns.* + self.offset_ns;
        while (true) {
            const current = now(self.io);
            if (current >= deadline) {
                self.dispatched_ns = current;
                break;
            }
            self.io.sleep(.fromNanoseconds(deadline - current), .awake) catch |err| {
                self.failure = err;
                return;
            };
        }
        self.read() catch |err| {
            self.failure = err;
        };
        self.elapsed = now(self.io) - self.dispatched_ns;
    }
    fn read(self: *@This()) !void {
        const alloc = std.heap.smp_allocator;
        const scores = try alloc.alloc(Score, self.query.rows.len);
        defer alloc.free(scores);
        if (self.query.vector.len != dimensions) return error.WrongDimensions;
        var qnorm: f64 = 0;
        for (self.query.vector) |q| qnorm += @as(f64, q) * q;
        var wave_offset: usize = 0;
        while (wave_offset < scores.len) {
            var reads: [16]Read = undefined;
            const size = @min(reads.len, scores.len - wave_offset);
            for (reads[0..size], self.query.rows[wave_offset..][0..size]) |*r, input| {
                r.* = .{ .id = input.id, .file = if (self.packed_layout) 0 else input.file, .offset = if (self.packed_layout) input.packed_offset else input.offset };
            }
            std.mem.sort(Read, reads[0..size], {}, Read.less);
            var i: usize = 0;
            while (i < size) {
                const first = reads[i];
                var end = first.offset + vector_bytes;
                var j = i + 1;
                while (j < size and reads[j].file == first.file and reads[j].offset <= std.mem.alignForward(u64, end, 4096) and reads[j].offset + vector_bytes - first.offset <= 65536) : (j += 1) end = @max(end, reads[j].offset + vector_bytes);
                var buf: [65536]u8 = undefined;
                const data = buf[0..@intCast(end - first.offset)];
                if (try self.files[first.file].readPositionalAll(self.io, data, first.offset) != data.len) return error.ShortRead;
                self.ops += 1;
                self.bytes += data.len;
                for (reads[i..j], wave_offset + i..) |r, k| {
                    var dot: f64 = 0;
                    var norm: f64 = 0;
                    const v = data[@intCast(r.offset - first.offset)..][0..vector_bytes];
                    for (self.query.vector, 0..) |q, h| {
                        const x: f32 = @bitCast(std.mem.readInt(u32, v[h * 4 ..][0..4], .little));
                        dot += @as(f64, x) * q;
                        norm += @as(f64, x) * x;
                    }
                    const d = 1 - dot / @sqrt(norm * qnorm);
                    if (!std.math.isFinite(d)) return error.InvalidVector;
                    scores[k] = .{ .id = r.id, .distance = d };
                }
                i = j;
            }
            wave_offset += size;
        }
        std.mem.sort(Score, scores, {}, Score.less);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        for (scores) |s| {
            hash.update(std.mem.asBytes(&s.id));
            hash.update(std.mem.asBytes(&s.distance));
        }
        hash.final(&self.digest);
    }
};
pub fn readPseudoFile(io: std.Io, alloc: std.mem.Allocator, path: []const u8) ![]u8 {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var buf: [4096]u8 = undefined;
    var reader = file.readerStreaming(io, &buf);
    return reader.interface.allocRemaining(alloc, .limited(65536));
}
fn peakRssBytes(status: []const u8) !u64 {
    var lines = std.mem.tokenizeScalar(u8, status, '\n');
    while (lines.next()) |line| {
        const value = std.mem.cutPrefix(u8, line, "VmHWM:") orelse continue;
        var fields = std.mem.tokenizeAny(u8, value, " \t");
        const kib = try std.fmt.parseUnsigned(u64, fields.next() orelse return error.InvalidProcStatus, 10);
        if (!std.mem.eql(u8, fields.next() orelse return error.InvalidProcStatus, "kB") or fields.next() != null)
            return error.InvalidProcStatus;
        return try std.math.mul(u64, kib, 1024);
    }
    return error.MissingPeakRss;
}

test "peak resident bytes use the process high water mark" {
    try std.testing.expectEqual(12 * 1024, try peakRssBytes("VmRSS:\t6 kB\nVmHWM:\t12 kB\n"));
    try std.testing.expectError(error.MissingPeakRss, peakRssBytes("VmRSS:\t6 kB\n"));
    try std.testing.expectError(error.InvalidProcStatus, peakRssBytes("VmHWM: 12 MB"));
}
pub fn main(init: std.process.Init) !void {
    const alloc = init.arena.allocator();
    const io = init.io;
    const args = try init.minimal.args.toSlice(alloc);
    if (args.len != 3 and args.len != 4) return error.Usage;
    const packed_layout = std.mem.eql(u8, args[2], "posting");
    if (!packed_layout and !std.mem.eql(u8, args[2], "native")) return error.BadLayout;
    const data = try std.Io.Dir.cwd().readFileAlloc(io, args[1], alloc, .limited(16 * 1024 * 1024));
    const plan = try std.json.parseFromSliceLeaky(Plan, alloc, data, .{ .ignore_unknown_fields = true });
    if (plan.queries.len != 8) return error.BadPlan;
    const files = try alloc.alloc(std.Io.File, plan.paths.len);
    if (plan.paths.len == 0) return error.BadPlan;
    var opened: usize = 0;
    defer for (files[0..opened]) |f| f.close(io);
    for (plan.paths, 0..) |p, i| {
        files[i] = try std.Io.Dir.cwd().openFile(io, p, .{});
        opened += 1;
        if ((i == 0) == packed_layout) {
            if (std.os.linux.fadvise(files[i].handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED) != 0) return error.Evict;
            if (std.os.linux.fadvise(files[i].handle, 0, 0, std.os.linux.POSIX_FADV.RANDOM) != 0) return error.Advice;
        }
    }
    for (plan.queries) |q| {
        if (q.rows.len == 0 or q.vector.len != dimensions) return error.BadPlan;
        for (q.rows) |row| {
            if (row.file >= files.len or (!packed_layout and row.file == 0)) return error.BadPlan;
            const offset = if (packed_layout) row.packed_offset else row.offset;
            // Leave room for a complete vector and the rounded page boundary.
            if (offset > std.math.maxInt(u64) - vector_bytes - 4096) return error.BadPlan;
        }
    }
    // Select by frozen ordinal so the one-caller control uses the exact
    // query and candidate set submitted in the corresponding eight-caller wave.
    const scheduled = args.len == 4 and std.mem.eql(u8, args[3], "--opening-arrivals");
    if (scheduled) {
        for (plan.queries, 0..) |q, ordinal| {
            if (q.ordinal != ordinal) return error.InvalidOpeningOrdinals;
        }
    }
    const selected = if (args.len == 4 and !scheduled) selected: {
        const ordinal = try std.fmt.parseUnsigned(usize, args[3], 10);
        var found: ?usize = null;
        for (plan.queries, 0..) |query, i| {
            if (query.ordinal != ordinal) continue;
            if (found != null) return error.DuplicateOrdinal;
            found = i;
        }
        const i = found orelse return error.UnknownOrdinal;
        break :selected plan.queries[i..][0..1];
    } else plan.queries;
    for ([_]bool{ false, true }) |warm| {
        var gate: std.Io.Event = .unset;
        var ready = std.atomic.Value(u32).init(0);
        var release_ns: u64 = 0;
        var workers: [8]Worker = undefined;
        var threads: [8]std.Thread = undefined;
        var started: usize = 0;
        errdefer {
            gate.set(io);
            for (threads[0..started]) |t| t.join();
        }
        for (workers[0..selected.len], threads[0..selected.len], selected) |*w, *thread, q| {
            w.* = .{ .query = q, .files = files, .packed_layout = packed_layout, .io = io, .ready = &ready, .gate = &gate, .release_ns = &release_ns, .offset_ns = if (scheduled) opening_offsets_ns[q.ordinal] else 0 };
            thread.* = try std.Thread.spawn(.{}, Worker.run, .{w});
            started += 1;
        }
        while (ready.load(.acquire) != selected.len) std.atomic.spinLoopHint();
        const before = try readPseudoFile(io, alloc, "/sys/fs/cgroup/io.stat");
        release_ns = now(io);
        gate.set(io);
        for (threads[0..started]) |t| t.join();
        started = 0;
        const wave = now(io) - release_ns;
        const after = try readPseudoFile(io, alloc, "/sys/fs/cgroup/io.stat");
        std.debug.print("WAVE warm={} ns={d}\nBEFORE\n{s}AFTER\n{s}", .{ warm, wave, before, after });
        const status = try readPseudoFile(io, alloc, "/proc/self/status");
        std.debug.print("MEMORY peak_rss_bytes={d}\n", .{try peakRssBytes(status)});
        for (workers[0..selected.len]) |w| {
            if (w.failure) |err| return err;
            std.debug.print("ARRIVAL ordinal={d} planned_ns={d} actual_ns={d} response_ns={d}\n", .{ w.query.ordinal, w.offset_ns, w.dispatched_ns - release_ns, w.dispatched_ns - release_ns - w.offset_ns + w.elapsed });
            std.debug.print("QUERY ordinal={d} n={d} ns={d} ops={d} bytes={d} sha={x}\n", .{ w.query.ordinal, w.query.rows.len, w.elapsed, w.ops, w.bytes, w.digest });
        }
    }
}

test "candidate offsets preserve exact ranking across files, ties and read waves" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var files: [3]std.Io.File = undefined;
    var opened: usize = 0;
    defer for (files[0..opened]) |f| f.close(io);
    for ([_][]const u8{ "packed", "first", "second" }, &files) |path, *file| {
        file.* = try tmp.dir.createFile(io, path, .{ .read = true });
        opened += 1;
    }
    var query = @as([dimensions]f32, @splat(0));
    query[0] = 1;
    var rows: [21]Row = undefined;
    for (&rows, 0..) |*row, id| {
        var bytes = @as([vector_bytes]u8, @splat(0));
        // Three analytically known cosine distances. Reverse both slots and
        // native offsets so neither input order nor physical order breaks ties.
        const coord: f32 = if (id % 3 == 2) -1 else 1;
        const axis: usize = if (id % 3 == 1) 4 else 0;
        std.mem.writeInt(u32, bytes[axis..][0..4], @bitCast(coord), .little);
        row.* = .{ .id = id, .file = 1 + id % 2, .offset = (20 - id) * vector_bytes, .packed_offset = id * vector_bytes };
        try files[row.file].writePositionalAll(io, &bytes, row.offset);
        try files[0].writePositionalAll(io, &bytes, row.packed_offset);
    }
    std.mem.reverse(Row, &rows);
    var expected = std.crypto.hash.sha2.Sha256.init(.{});
    for (0..3) |dist| {
        var member: u64 = dist;
        const value: f64 = @floatFromInt(dist);
        while (member < rows.len) : (member += 3) {
            expected.update(std.mem.asBytes(&member));
            expected.update(std.mem.asBytes(&value));
        }
    }
    var digest: [32]u8 = undefined;
    expected.final(&digest);
    var gate: std.Io.Event = .unset;
    var ready = std.atomic.Value(u32).init(0);
    var release_ns: u64 = 0;
    var worker: Worker = .{ .query = .{ .ordinal = 0, .rows = &rows, .vector = &query }, .files = &files, .packed_layout = false, .io = io, .gate = &gate, .ready = &ready, .release_ns = &release_ns };
    for ([_]bool{ false, true }) |packed_layout| {
        worker.packed_layout = packed_layout;
        try worker.read();
        try std.testing.expectEqual(digest, worker.digest);
    }
    var copies = @as([8]Worker, @splat(worker));
    var threads: [copies.len]std.Thread = undefined;
    var started: usize = 0;
    defer {
        gate.set(io);
        for (threads[0..started]) |thread| thread.join();
    }
    for (&copies, &threads, 0..) |*copy, *thread, i| {
        copy.packed_layout = i % 2 == 0;
        copy.offset_ns = i * std.time.ns_per_ms;
        thread.* = try std.Thread.spawn(.{}, Worker.run, .{copy});
        started += 1;
    }
    while (ready.load(.acquire) != copies.len) std.atomic.spinLoopHint();
    release_ns = now(io);
    gate.set(io);
    for (threads) |thread| thread.join();
    started = 0;
    for (copies) |copy| {
        if (copy.failure) |err| return err;
        try std.testing.expect(copy.dispatched_ns >= release_ns + copy.offset_ns);
        try std.testing.expectEqual(digest, copy.digest);
    }
    // IDs three slots apart have identical payloads at different native
    // addresses. They must remain separate results even when they share bytes.
    try std.testing.expect(rows[0].file != rows[3].file);
    rows[0].file = rows[3].file;
    rows[0].offset = rows[3].offset;
    worker.packed_layout = false;
    try worker.read();
    try std.testing.expectEqual(digest, worker.digest);
    // Redirect just that member to another valid payload. Its identity,
    // packed reference and every other member must remain unchanged.
    rows[0].file = rows[1].file;
    rows[0].offset = rows[1].offset;
    try worker.read();
    try std.testing.expect(!std.mem.eql(u8, &digest, &worker.digest));
    worker.packed_layout = true;
    try worker.read();
    try std.testing.expectEqual(digest, worker.digest);
    // A single valid but incorrectly located vector must invalidate the receipt.
    rows[0].packed_offset = rows[1].packed_offset;
    try worker.read();
    try std.testing.expect(!std.mem.eql(u8, &digest, &worker.digest));
}
