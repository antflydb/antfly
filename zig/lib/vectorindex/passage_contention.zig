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

//! Linux standalone I/O reproduction, independent of server and customer data.
//! Uses fixed-size synthetic posting pages, not the ANN scoring implementation.
const std = @import("std");
const linux = std.os.linux;
const mb = 1 << 20;
const leaf = 128 * 1024;
const leaves = 1536;
const bytes = leaf * leaves;
const rounds = 8;
const Mode = enum { alone, write, release, replay, evict, posting64, posting16, vector64, vector_drop };
extern "c" fn mkstemp(name: [*:0]u8) c_int;
extern "c" fn unlink(name: [*:0]const u8) c_int;
extern "c" fn close(fd: c_int) c_int;
extern "c" fn pwrite(fd: c_int, buf: [*]const u8, len: usize, offset: i64) isize;
extern "c" fn pread(fd: c_int, buf: [*]u8, len: usize, offset: i64) isize;
extern "c" fn fsync(fd: c_int) c_int;
extern "c" fn fdatasync(fd: c_int) c_int;
extern "c" fn posix_fadvise(fd: c_int, start: i64, len: i64, advice: c_int) c_int;
extern "c" fn usleep(usec: c_uint) c_int;
fn now() u64 {
    var ts: linux.timespec = undefined;
    if (linux.clock_gettime(.MONOTONIC, &ts) != 0) @panic("clock");
    return @as(u64, @intCast(ts.sec)) * 1_000_000_000 + @as(u64, @intCast(ts.nsec));
}
fn file() !c_int {
    var path = "passage-XXXXXX".*;
    const fd = mkstemp(&path);
    if (fd < 0) return error.OpenFailed;
    if (unlink(&path) != 0) {
        _ = close(fd);
        return error.UnlinkFailed;
    }
    return fd;
}
fn write(fd: c_int, data: []const u8, offset: usize) !void {
    if (pwrite(fd, data.ptr, data.len, @intCast(offset)) != data.len) return error.ShortWrite;
}
fn sync(fd: c_int, offset: usize, size: usize, drop: bool) !void {
    if (fdatasync(fd) != 0) return error.SyncFailed;
    if (drop and posix_fadvise(fd, @intCast(offset), @intCast(size), 4) != 0) return error.AdviceFailed;
}
const Event = std.Io.Event;
const Writer = struct {
    fd: c_int,
    mode: Mode,
    buf: []u8,
    begin: Event = .unset,
    io: std.Io,
    // Keep the next 96 MiB of traffic from running ahead of a slow wave.
    finished: std.atomic.Value(usize) = .init(0),
    active_ns: u64 = 0,
    verified_bytes: usize = 0,
    fail: ?anyerror = null,
    ns: u64 = 0,
    progress: std.atomic.Value(usize) = .init(0),
    fn run(w: *Writer) void {
        w.begin.waitUncancelable(w.io);
        const t = now();
        w.work() catch |err| {
            w.fail = err;
            w.progress.store(std.math.maxInt(usize), .release);
        };
        w.ns = now() - t;
    }
    fn work(w: *Writer) !void {
        const readback = w.mode == .vector64 or w.mode == .vector_drop;
        const chunk: usize = if (w.mode == .posting16) 16 else 64;
        var expected = std.hash.XxHash64.init(0);
        var active = now();
        for (0..768) |i| {
            if (i != 0 and i % 96 == 0) {
                w.active_ns += now() - active;
                while (w.finished.load(.acquire) < i / 96) _ = usleep(100);
                active = now();
            }
            const off = i * mb;
            if (w.mode == .replay) {
                if (pread(w.fd, w.buf.ptr, mb, @intCast((i * 193 % 768) * mb)) != mb) return error.ShortRead;
            } else {
                w.buf[0] = @truncate(i);
                try write(w.fd, w.buf, off);
                if (w.mode == .write or w.mode == .release) {
                    if (i % 16 == 15) try sync(w.fd, off + mb - 16 * mb, 16 * mb, w.mode == .release);
                } else {
                    if (readback) expected.update(w.buf);
                    if ((i + 1) % chunk == 0) {
                        if (fsync(w.fd) != 0) return error.SyncFailed;
                        const end = off + mb;
                        if (readback) {
                            const start = end - chunk * mb;
                            try w.verify(start, chunk * mb, expected.final());
                            expected = std.hash.XxHash64.init(0);
                            if (w.mode == .vector_drop and posix_fadvise(w.fd, @intCast(start), @intCast(chunk * mb), 4) != 0)
                                return error.AdviceFailed;
                        } else if (posix_fadvise(w.fd, 0, @intCast(end), 4) != 0) return error.AdviceFailed;
                    }
                }
            }
            w.progress.store(i + 1, .release);
        }
        w.active_ns += now() - active;
    }

    fn verify(w: *Writer, start: usize, len: usize, expected: u64) !void {
        const data = try std.posix.mmap(null, len, .{ .READ = true }, .{ .TYPE = .PRIVATE }, w.fd, @intCast(start));
        defer std.posix.munmap(data);
        var hash = std.hash.XxHash64.init(0);
        const window = 256 * 1024;
        for (0..len / window) |index| {
            const slice = data[index * window ..][0..window];
            hash.update(slice);
            if ((index + 1) * window < len)
                try std.posix.madvise(@alignCast(slice.ptr), window, std.posix.MADV.DONTNEED);
        }
        if (hash.final() != expected) return error.ReadbackMismatch;
        w.verified_bytes += len;
    }
};
const View = struct {
    data: []const u8,
    hot: []const u8,
    fn score(v: View, q: usize) u64 {
        var result: u64 = 0;
        for (0..192) |n| {
            const index = (n * 769 + q * 193) % leaves;
            const off = index * leaf;
            const source = if (off < v.hot.len) v.hot else v.data;
            result = std.hash.XxHash64.hash(result, source[off..][0..leaf]);
        }
        return result;
    }
};
const Reader = struct {
    view: View,
    q: usize,
    expected: u64,
    begin: *Event,
    io: std.Io,
    ns: u64 = 0,
    faults: usize = 0,
    sectors: usize = 0,
    ok: bool = false,
    fn run(r: *Reader) void {
        r.begin.waitUncancelable(r.io);
        var a: linux.rusage = undefined;
        var b: linux.rusage = undefined;
        if (linux.getrusage(1, &a) != 0) return;
        const t = now();
        const got = r.view.score(r.q);
        r.ns = now() - t;
        if (linux.getrusage(1, &b) != 0) return;
        r.faults = @intCast(b.majflt - a.majflt);
        r.sectors = @intCast(b.inblock - a.inblock);
        r.ok = got == r.expected;
    }
};
pub fn main(init: std.process.Init) !void {
    const a = std.heap.page_allocator;
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    const mode = std.meta.stringToEnum(Mode, args.next() orelse return error.Mode) orelse return error.Mode;
    const cap = try std.fmt.parseInt(usize, args.next() orelse return error.Budget, 10);
    const width = try std.fmt.parseInt(usize, args.next() orelse return error.Width, 10);
    if (cap > 256 or (width != 1 and width != 8) or args.next() != null) return error.Options;
    const fd = try file();
    defer _ = close(fd);
    const out = try file();
    defer _ = close(out);
    const buf = try a.alloc(u8, mb);
    defer a.free(buf);
    var rng = std.Random.DefaultPrng.init(94757);
    for (0..bytes / mb) |i| {
        rng.random().bytes(buf);
        try write(fd, buf, i * mb);
    }
    try sync(fd, 0, bytes, false);
    if (mode == .replay) {
        for (0..768) |i| try write(out, buf, i * mb);
        try sync(out, 0, 768 * mb, true);
    }
    const mapped = try std.posix.mmap(null, bytes, .{ .READ = true }, .{ .TYPE = .PRIVATE }, fd, 0);
    defer std.posix.munmap(mapped);
    const reference = View{ .data = mapped, .hot = &.{} };
    var expected: [8]u64 = undefined;
    for (&expected, 0..) |*item, i| item.* = reference.score(i);
    const start = now();
    const hot = try a.dupe(u8, mapped[0..@min(cap * mb, bytes)]);
    defer a.free(hot);
    const copy_ns = now() - start;
    const view = View{ .data = mapped, .hot = hot };
    for (expected, 0..) |digest, i| if (view.score(i) != digest) return error.Mismatch;
    var w = Writer{ .io = init.io, .fd = out, .mode = mode, .buf = buf };
    var worker: ?std.Thread = null;
    if (mode != .alone and mode != .evict) worker = try std.Thread.spawn(.{}, Writer.run, .{&w});
    defer if (worker) |t| {
        w.finished.store(rounds, .release);
        t.join();
    };
    w.begin.set(init.io);
    var peak: u64 = 0;
    var wave_peak: u64 = 0;
    var total_faults: usize = 0;
    var sectors: usize = 0;
    for (0..rounds) |turn| {
        if (worker != null) while (w.progress.load(.acquire) < 96 * (turn + 1) - 16) {
            if (w.progress.load(.acquire) == std.math.maxInt(usize)) return error.WriterFailed;
            _ = usleep(1000);
        };
        if (mode == .evict) {
            try std.posix.madvise(mapped.ptr, mapped.len, std.posix.MADV.DONTNEED);
            if (posix_fadvise(fd, 0, bytes, 4) != 0) return error.AdviceFailed;
        }
        var threads: [8]std.Thread = undefined;
        var readers: [8]Reader = undefined;
        var begin: Event = .unset;
        var started: usize = 0;
        var wave_start: u64 = 0;
        {
            defer {
                begin.set(init.io);
                for (threads[0..started]) |t| t.join();
            }
            for (0..width) |i| {
                const q = if (width == 1) turn else i;
                readers[i] = .{ .view = view, .q = q, .expected = expected[q], .begin = &begin, .io = init.io };
                threads[i] = try std.Thread.spawn(.{}, Reader.run, .{&readers[i]});
                started += 1;
            }
            wave_start = now();
        }
        w.finished.store(turn + 1, .release);
        wave_peak = @max(wave_peak, now() - wave_start);
        for (readers[0..width]) |r| {
            if (!r.ok) return error.Mismatch;
            peak = @max(peak, r.ns);
            total_faults += r.faults;
            sectors += r.sectors;
        }
    }
    if (worker) |t| {
        t.join();
        worker = null;
    }
    if (w.fail) |err| return err;
    std.debug.print("mode={s} width={} resident={} copy_ns={} slowest_ns={} wave_max_ns={} faults={} reader_input_bytes={} writer_ns={} active_ns={} readback_bytes={} progress_mib={} verified={}\n", .{ @tagName(mode), width, hot.len, copy_ns, peak, wave_peak, total_faults, sectors * 512, w.ns, w.active_ns, w.verified_bytes, w.progress.load(.acquire), width * rounds });
}
