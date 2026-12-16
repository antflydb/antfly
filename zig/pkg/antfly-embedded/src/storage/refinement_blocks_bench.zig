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
const io = std.testing.io;
const a = std.heap.smp_allocator;
const clock = @import("antfly_platform").time;
const Crc = @import("antfly_hash").Crc32;
const device = @import("benchmark_device_io.zig");
const hints = @import("antfly_vectorindex").mapped_checksum_read;

// Synthetic records pack the existing extended 768-d code and two factors
// together. This is a proposed layout, not the on-disk posting format.
const Column = enum { refinement, sign, directory, combined_codes };
const refinement_bytes = 384 + 8;
const Query = struct { spans: []const [2]usize, selected: []const usize, eligible: ?[]const usize = null, extents: ?[]const [4]u64 = null, intervals: ?[]const [2]usize = null, arrival_ns: u64 = 0 };
const Plan = struct { rows: usize, queries: [8]Query };
const Mode = enum { eager, selective, sparse };

const Block = struct {
    crc: u32,
    lock: std.Io.Mutex = .init,
    checked: bool = false,

    fn verify(self: *Block, bytes: []const u8) !bool {
        self.lock.lockUncancelable(io);
        defer self.lock.unlock(io);
        if (self.checked) return false;
        if (Crc.hash(bytes) != self.crc) return error.CorruptRefinementBlock;
        self.checked = true;
        return true;
    }
};

fn include(bits: *std.DynamicBitSetUnmanaged, size: usize, row_bytes: usize, rows: usize, first: usize, n: usize) !void {
    if (n == 0 or first >= rows or n > rows - first) return error.InvalidRange;
    bits.setRangeValue(.{ .start = first * row_bytes / size, .end = ((first + n) * row_bytes - 1) / size + 1 }, true);
}

fn stamp(row: usize) u64 {
    return @as(u64, row) *% 0x9e3779b97f4a7c15;
}

// An optimistic shared plan for simultaneously released callers. Only
// the selection for this wave participates. Never bridge a cold gap.
const SharedPlan = struct {
    const workers = 4;
    file: std.Io.File,
    needed: std.DynamicBitSetUnmanaged,
    cursor: usize = 0,
    mutex: std.Io.Mutex = .init,
    pending: std.atomic.Value(usize) = .init(0),
    done: std.Io.Event = .unset,
    failed: std.atomic.Value(bool) = .init(false),

    fn next(self: *SharedPlan, size: usize) ?[2]usize {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        while (self.cursor < self.needed.bit_length and !self.needed.isSet(self.cursor)) self.cursor += 1;
        if (self.cursor == self.needed.bit_length) return null;
        const first = self.cursor;
        while (self.cursor < self.needed.bit_length and self.cursor - first < hints.max_advice_bytes / size and self.needed.isSet(self.cursor)) self.cursor += 1;
        return .{ first, self.cursor };
    }

    fn load(self: *SharedPlan, c: *Caller) !void {
        const scratch = try a.alloc(u8, hints.max_advice_bytes);
        defer a.free(scratch);
        while (self.next(c.size)) |range| {
            const start = range[0] * c.size;
            const end = @min(range[1] * c.size, c.data.len);
            const dst = scratch[0 .. end - start];
            if (try self.file.readPositionalAll(io, dst, start) != dst.len) return error.ShortRead;
            // Score from the pinned immutable mapping. Authenticate that
            // mapping itself even when positional I/O populated its pages.
            for (range[0]..range[1]) |i| {
                const bytes = c.data[i * c.size .. @min((i + 1) * c.size, end)];
                const begin = clock.monotonicNs();
                if (!try c.blocks[i].verify(bytes)) return error.RepeatedBlock;
                c.checked += bytes.len;
                c.hash_ns += clock.monotonicNs() - begin;
            }
        }
    }
};

const Caller = struct {
    shared: ?*SharedPlan = null,
    worker: bool = false,
    data: []const u8,
    blocks: []Block,
    selected: []const usize,
    stride: usize,
    required: std.DynamicBitSetUnmanaged,
    size: usize,
    arrival_ns: u64 = 0,
    file: ?std.Io.File = null,
    elapsed: u64 = 0,
    checked: usize = 0,
    hash_ns: u64 = 0,
    failure: ?anyerror = null,

    fn read(self: *Caller) !void {
        // Planned intervals issue explicit cold reads. Warm callers verify and
        // consume the same pinned mapping without copying it a second time.
        const scratch = if (self.file != null) try a.alloc(u8, 1024 * 1024) else null;
        defer if (scratch) |buf| a.free(buf);
        // Optimistic lower bound on calls: the private trace provides the
        // entire query selection up front. Never bridge an unselected block.
        var i: usize = 0;
        while (i < self.blocks.len) {
            if (!self.required.isSet(i)) {
                i += 1;
                continue;
            }
            const first = i;
            while (i < self.blocks.len and i - first < (if (scratch) |buf| buf.len else hints.max_advice_bytes) / self.size and self.required.isSet(i)) i += 1;
            const region = self.data[first * self.size .. @min(i * self.size, self.data.len)];
            if (self.file) |file| {
                if (try file.readPositionalAll(io, scratch.?[0..region.len], first * self.size) != region.len) return error.ShortRead;
            }
            var hint = hints.advise(if (self.file != null) region[0..0] else region);
            defer hint.release();
            for (first..i) |b| {
                const bytes = self.data[b * self.size .. @min((b + 1) * self.size, self.data.len)];
                const start = clock.monotonicNs();
                if (try self.blocks[b].verify(bytes)) {
                    self.checked += bytes.len;
                    self.hash_ns += clock.monotonicNs() - start;
                }
            }
        }
        try self.consume();
    }

    fn consume(self: *Caller) !void {
        // Revisit rows in scorer order, including records straddling blocks.
        for (self.selected) |row| {
            const off = row * self.stride;
            if (std.mem.readInt(u64, self.data[off..][0..8], .little) != stamp(row) or
                std.mem.readInt(u32, self.data[off + self.stride - 4 ..][0..4], .little) != @as(u32, @intCast(row)))
                return error.WrongRefinementRow;
        }
    }

    fn run(self: *Caller, ready: *std.atomic.Value(usize), gate: *std.Io.Event) void {
        _ = ready.fetchAdd(1, .release);
        gate.waitUncancelable(io);
        if (self.arrival_ns > 0) io.sleep(.fromNanoseconds(self.arrival_ns), .awake) catch |err| {
            self.failure = err;
            return;
        };
        const start = clock.monotonicNs();
        if (self.shared) |plan| {
            if (self.worker) {
                plan.load(self) catch |err| {
                    self.failure = err;
                    plan.failed.store(true, .release);
                };
                if (plan.pending.fetchSub(1, .acq_rel) == 1) plan.done.set(io);
            }
            plan.done.waitUncancelable(io);
            if (!plan.failed.load(.acquire)) self.consume() catch |err| {
                self.failure = err;
            };
        } else self.read() catch |err| {
            self.failure = err;
        };
        self.elapsed = clock.monotonicNs() - start;
    }
};

fn wave(callers: []Caller, mode: Mode, warm: bool, expected: usize) !void {
    var threads: [8]std.Thread = undefined;
    var ready = std.atomic.Value(usize).init(0);
    var gate: std.Io.Event = .unset;
    var started: usize = 0;
    var start: u64 = undefined;
    const before = (try device.Device.baseline()) orelse return error.MissingDevice;
    {
        defer {
            gate.set(io);
            for (threads[0..started]) |t| t.join();
        }
        for (callers, 0..) |*c, i| {
            c.checked = 0;
            c.hash_ns = 0;
            threads[i] = try std.Thread.spawn(.{}, Caller.run, .{ c, &ready, &gate });
            // Set the count only after successful spawn, before opening the
            // gate. A partial spawn failure must still release every waiter.
            if (c.shared) |plan| {
                c.worker = i < SharedPlan.workers;
                if (c.worker) _ = plan.pending.fetchAdd(1, .monotonic);
            }
            started += 1;
        }
        while (ready.load(.acquire) != started) std.atomic.spinLoopHint();
        start = clock.monotonicNs();
    }
    const elapsed = clock.monotonicNs() - start;
    const after = (try device.Device.sample()).?;
    var slow: u64 = 0;
    var checked: usize = 0;
    var verify_ns: u64 = 0;
    for (callers) |c| {
        if (c.failure) |err| return err;
        checked += c.checked;
        verify_ns += c.hash_ns;
        slow = @max(slow, c.elapsed);
    }
    try std.testing.expectEqual(expected, checked);
    var usage: std.c.rusage = undefined;
    if (std.c.getrusage(std.c.rusage.SELF, &usage) != 0) return error.InvalidUsage;
    std.debug.print("REFINE mode={s} kib={d} callers={d} warm={} checked={d} reads={d} bytes={d} wave_ns={d} max_ns={d} verify_wall_sum_ns={d} rss_kib={d}\n", .{ @tagName(mode), callers[0].size / 1024, callers.len, warm, checked, after.reads - before.reads, after.bytes - before.bytes, elapsed, slow, verify_ns, usage.maxrss });
}

test "independent refinement block trace replay" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const path = std.c.getenv("ANTFLY_BENCH_REFINEMENT_PLAN") orelse return error.SkipZigTest;
    const mode = std.meta.stringToEnum(Mode, std.mem.span(std.c.getenv("ANTFLY_BENCH_REFINEMENT_MODE") orelse return error.MissingMode)) orelse return error.BadMode;
    const kib = try std.fmt.parseInt(usize, std.mem.span(std.c.getenv("ANTFLY_BENCH_REFINEMENT_KIB") orelse return error.MissingBlockSize), 10);
    const size = switch (kib) {
        4, 16, 64, 256 => kib * 1024,
        else => return error.InvalidBlockSize,
    };
    const width: usize = if (std.c.getenv("ANTFLY_BENCH_ONE") != null) 1 else 8;
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, std.mem.span(path), a, .limited(64 * 1024 * 1024));
    defer a.free(raw);
    const parsed = try std.json.parseFromSlice(Plan, a, raw, .{});
    defer parsed.deinit();
    const rows = parsed.value.rows;
    if (rows == 0 or rows > 1_000_000) return error.BadRowCount;
    const column = if (std.c.getenv("ANTFLY_BENCH_COLUMN")) |v| std.meta.stringToEnum(Column, std.mem.span(v)) orelse return error.InvalidColumn else Column.refinement;
    var plan_digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(raw, &plan_digest, .{});
    std.debug.print("\nREFINE_PLAN sha256={s} column={s}\n", .{ std.fmt.bytesToHex(plan_digest, .lower), @tagName(column) });
    const row_bytes: usize = switch (column) {
        .directory => 12,
        .combined_codes => 504,
        .sign => 96,
        .refinement => refinement_bytes,
    };
    const pin = std.c.getenv("ANTFLY_BENCH_PIN_COLUMN") != null;
    const len = rows * row_bytes;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "plane", .{ .read = true });
    defer file.close(io);
    const blocks = try a.alloc(Block, try std.math.divCeil(usize, len, size));
    defer a.free(blocks);
    {
        const buf = try a.alloc(u8, len);
        defer a.free(buf);
        @memset(buf, 0x5a);
        for (0..rows) |r| {
            std.mem.writeInt(u64, buf[r * row_bytes ..][0..8], stamp(r), .little);
            std.mem.writeInt(u32, buf[(r + 1) * row_bytes - 4 ..][0..4], @intCast(r), .little);
        }
        for (blocks, 0..) |*b, i| b.* = .{ .crc = Crc.hash(buf[i * size .. @min(len, (i + 1) * size)]) };
        try file.writeStreamingAll(io, buf);
        try file.sync(io);
    }
    const data = try std.posix.mmap(null, len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(data);
    try std.posix.madvise(data.ptr, data.len, std.posix.MADV.RANDOM);
    var callers: [8]Caller = undefined;
    var initialized: usize = 0;
    defer for (callers[0..initialized]) |*c| c.required.deinit(a);
    var combined = try std.DynamicBitSetUnmanaged.initEmpty(a, blocks.len);
    defer combined.deinit(a);
    for (callers[0..width], parsed.value.queries[0..width]) |*c, q| {
        const positions = if (column == .refinement) q.selected else q.eligible orelse return error.MissingFilter;
        if (positions.len == 0 and mode == .sparse) return error.EmptySparseQuery;
        const selected = if (mode == .sparse) positions[0..1] else positions;
        c.* = .{ .data = data, .blocks = blocks, .size = size, .stride = row_bytes, .selected = selected, .required = try std.DynamicBitSetUnmanaged.initEmpty(a, blocks.len) };
        initialized += 1;
        if (column == .combined_codes) {
            if (size != 4096 or mode != .selective or pin or q.arrival_ns > 60 * std.time.ns_per_s or std.c.getenv("ANTFLY_BENCH_REFINEMENT_SHARED") != null) return error.InvalidLayoutMode;
            c.arrival_ns = q.arrival_ns;
            c.file = file;
            var last: usize = 0;
            for (q.intervals orelse return error.MissingIntervals) |span| {
                if (span[0] < last or span[0] >= span[1] or span[1] > blocks.len or span[1] - span[0] > 256) return error.InvalidInterval;
                c.required.setRangeValue(.{ .start = span[0], .end = span[1] }, true);
                last = span[1];
            }
            for (selected) |row| {
                if (row >= rows or !c.required.isSet(row * row_bytes / size) or !c.required.isSet(((row + 1) * row_bytes - 1) / size)) return error.UncoveredSelection;
            }
        }
        if (mode == .eager) for (q.spans) |span| try include(&c.required, size, row_bytes, rows, span[0], span[1]);
        for (selected) |row| try include(&c.required, size, row_bytes, rows, row, 1);
        combined.setUnion(c.required);
    }
    var expected: usize = 0;
    for (blocks, 0..) |_, i| if (combined.isSet(i)) {
        expected += @min(size, len - i * size);
    };
    _ = try device.evictMappedFile(a, file, data);
    var shared = SharedPlan{ .file = file, .needed = combined };
    if (std.c.getenv("ANTFLY_BENCH_REFINEMENT_SHARED") != null) {
        if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.RANDOM) != 0) return error.AdviceFailed;
        for (callers[0..width]) |*c| c.shared = &shared;
        std.debug.print("REFINE_SHARED workers={d} max_bytes={d}\n", .{ @min(width, SharedPlan.workers), hints.max_advice_bytes });
    }
    if (pin) {
        if (len > 64 * 1024 * 1024) return error.ColumnOverBudget;
        const before = (try device.Device.baseline()).?;
        const begin = clock.monotonicNs();
        // Charge the complete column, including unselected groups. Report
        // the first load separately rather than hiding it in preparation.
        var off: usize = 0;
        while (off < len) {
            const end = @min(len, off + hints.max_advice_bytes);
            var hint = hints.advise(data[off..end]);
            defer hint.release();
            if (std.os.linux.mlock(data.ptr + off, end - off) != 0) return error.PinFailed;
            off = end;
        }
        for (blocks, 0..) |*block, i| _ = try block.verify(data[i * size .. @min(len, (i + 1) * size)]);
        const duration = clock.monotonicNs() - begin;
        const after = (try device.Device.sample()).?;
        std.debug.print("COLUMN_PIN column={s} bytes={d} ns={d} reads={d} physical={d}\n", .{ @tagName(column), std.mem.alignForward(usize, len, std.heap.pageSize()), duration, after.reads - before.reads, after.bytes - before.bytes });
        for (callers[0..width]) |*c| {
            c.shared = null;
            c.file = null;
        }
    }
    try wave(callers[0..width], mode, false, if (pin) 0 else expected);
    for (callers[0..width]) |*c| {
        c.shared = null;
        c.file = null;
    }
    try wave(callers[0..width], mode, true, 0);
    if (pin) {
        if (std.os.linux.munlock(data.ptr, len) != 0) return error.UnlockFailed;
        _ = try device.evictMappedFile(a, file, data);
        for (blocks) |*block| block.checked = false;
        if (std.c.getenv("ANTFLY_BENCH_REFINEMENT_SHARED") != null) for (callers[0..width]) |*c| {
            c.shared = &shared;
        };
        std.debug.print("COLUMN_EVICT column={s}\n", .{@tagName(column)});
        try wave(callers[0..width], mode, false, expected);
    }
    // Repeat CRC on resident data separately from demand faults and locks.
    const begin = clock.monotonicNs();
    for (blocks, 0..) |b, i| if (combined.isSet(i)) {
        if (Crc.hash(data[i * size .. @min(len, (i + 1) * size)]) != b.crc) return error.CorruptRefinementBlock;
    };
    std.debug.print("REFINE_HASH blocks={d} bytes={d} ns={d} state_bytes={d}\n", .{ combined.count(), expected, clock.monotonicNs() - begin, blocks.len * @sizeOf(Block) });
}

test "refinement blocks verify partial rows and reject corruption" {
    const alloc = std.testing.allocator;
    var bits = try std.DynamicBitSetUnmanaged.initEmpty(alloc, 2);
    defer bits.deinit(alloc);
    try include(&bits, 4096, refinement_bytes, 11, 10, 1);
    try std.testing.expectEqual(@as(usize, 2), bits.count());
    try std.testing.expectError(error.InvalidRange, include(&bits, 4096, refinement_bytes, 11, 11, 1));
    var b = Block{ .crc = Crc.hash("good") };
    try std.testing.expectError(error.CorruptRefinementBlock, b.verify("bad"));
    try std.testing.expect(try b.verify("good"));
    try std.testing.expect(!try b.verify("good"));
}

test "shared refinement plan preserves holes and caps contiguous spans" {
    var bits = try std.DynamicBitSetUnmanaged.initFull(std.testing.allocator, 8);
    defer bits.deinit(std.testing.allocator);
    bits.unset(1);
    bits.unset(7);
    var planner = SharedPlan{ .file = undefined, .needed = bits };
    try std.testing.expectEqual([2]usize{ 0, 1 }, planner.next(65536).?);
    try std.testing.expectEqual([2]usize{ 2, 6 }, planner.next(65536).?);
    try std.testing.expectEqual([2]usize{ 6, 7 }, planner.next(65536).?);
    try std.testing.expect(planner.next(65536) == null);
}
