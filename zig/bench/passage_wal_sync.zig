// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Run in an empty Linux scratch directory on the target WAL filesystem.
//! Groups model four already-queued batches. No batching delay is modeled.
//! Each batch is one 128-row, 768-dimensional float32 payload.
const std = @import("std");
const linux = std.os.linux;
const name = "passage-wal-sync.tmp";
const count = 64;
const size = 128 * 768 * 4;
const Mode = enum { reopen, retained, reserved, windowed, grouped };
var block: [size]u8 = undefined;
var check: [size]u8 = undefined;

fn now() u64 {
    var t: linux.timespec = undefined;
    if (linux.clock_gettime(.MONOTONIC, &t) != 0) unreachable;
    return @as(u64, @intCast(t.sec)) * std.time.ns_per_s + @as(u64, @intCast(t.nsec));
}

fn open(exclusive: bool) !i32 {
    const fd = linux.openat(linux.AT.FDCWD, name, .{ .ACCMODE = .RDWR, .CREAT = exclusive, .EXCL = exclusive, .NOFOLLOW = true }, 0o600);
    if (linux.errno(fd) != .SUCCESS) return error.OpenFailed;
    return @intCast(fd);
}

fn fill(i: usize) void {
    var rand = std.Random.DefaultPrng.init(i);
    rand.random().bytes(&block);
}

fn run(mode: Mode) !void {
    const group: usize = if (mode == .grouped) 4 else 1;
    const start = now();
    var fd = try open(true);
    defer _ = linux.unlink(name);
    defer if (fd >= 0) {
        _ = linux.close(fd);
    };
    if (mode == .reserved) {
        // FALLOC_FL_KEEP_SIZE. A crash must never expose padding as records.
        if (linux.fallocate(fd, 1, 0, count * size) != 0) return error.ReservationFailed;
        if (linux.lseek(fd, 0, linux.SEEK.END) != 0) return error.LengthChanged;
    }
    if (mode == .reopen or mode == .windowed) {
        if (linux.close(fd) != 0) return error.CloseFailed;
        fd = -1;
    }
    const setup = now() - start;
    var samples: [count]u64 = undefined;
    var syncs: [count]u64 = undefined;
    var opened: u64 = 0;
    var acked: usize = 0;
    while (acked < count) {
        const begin = now();
        if (mode == .reopen or mode == .windowed) {
            fd = try open(false);
            if (linux.lseek(fd, 0, linux.SEEK.END) != acked * size) return error.BadOffset;
            opened += now() - begin;
        }
        if (mode == .windowed) {
            const window = 4 << 20;
            const offset = acked * size;
            if (offset == 0 or offset / window != (offset + size - 1) / window or offset % window == 0) {
                const limit = std.mem.alignForward(usize, offset + size, window);
                if (linux.fallocate(fd, 1, @intCast(offset), @intCast(limit - offset)) != 0) return error.ReservationFailed;
                if (linux.lseek(fd, 0, linux.SEEK.END) != offset) return error.LengthChanged;
            }
        }
        for (acked..acked + group) |i| {
            fill(i);
            if (linux.write(fd, &block, size) != size) return error.ShortWrite;
        }
        const barrier = now();
        if (linux.fsync(fd) != 0) return error.SyncFailed;
        const synced = now() - barrier;
        if (mode == .reopen or mode == .windowed) {
            if (linux.close(fd) != 0) return error.CloseFailed;
            fd = -1;
        }
        const elapsed = now() - begin;
        @memset(samples[acked..][0..group], elapsed);
        @memset(syncs[acked..][0..group], synced);
        acked += group;
    }
    const total = now() - start;
    if (fd >= 0) {
        if (linux.close(fd) != 0) return error.CloseFailed;
        fd = -1;
    }
    fd = try open(false);
    if (linux.lseek(fd, 0, linux.SEEK.END) != count * size) return error.BadLength;
    for (0..acked) |i| {
        fill(i);
        if (linux.pread(fd, &check, size, @intCast(i * size)) != size or !std.mem.eql(u8, &block, &check)) return error.BadRecovery;
    }
    std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
    std.mem.sort(u64, &syncs, {}, std.sort.asc(u64));
    const p95 = (count * 95 + 99) / 100 - 1;
    std.debug.print("mode={s} acked={} syncs={} setup_us={} open_seek_us={} p95_us={} max_us={} sync_p95_us={} total_us={}\n", .{ @tagName(mode), acked, count / group, setup / 1000, opened / 1000, samples[p95] / 1000, samples[count - 1] / 1000, syncs[p95] / 1000, total / 1000 });
}

pub fn main() !void {
    for ([_]Mode{ .reopen, .windowed, .retained, .reserved, .grouped, .grouped, .reserved, .retained, .windowed, .reopen }) |mode| try run(mode);
}
