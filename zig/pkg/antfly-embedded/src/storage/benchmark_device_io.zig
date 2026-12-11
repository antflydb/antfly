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

pub const Device = struct {
    reads: u64,
    bytes: u64,

    pub fn sample() !?@This() {
        return sampleWithIo(std.testing.io);
    }

    /// Linux creates a cgroup device row on its first accounted I/O. The
    /// closing sample must still observe the selected device.
    pub fn baseline() !?@This() {
        return sample() catch |err| switch (err) {
            error.MissingBenchmarkDevice => .{ .reads = 0, .bytes = 0 },
            else => err,
        };
    }

    pub fn sampleWithIo(io: std.Io) !?@This() {
        const dev = std.c.getenv("ANTFLY_BENCH_DENSE_IO_DEVICE") orelse return null;
        const counters = try std.Io.Dir.cwd().openFile(io, "/sys/fs/cgroup/io.stat", .{});
        defer counters.close(io);
        var buffer: [4096]u8 = undefined;
        var reader = counters.readerStreaming(io, &buffer);
        const raw = try reader.interface.allocRemaining(std.heap.page_allocator, .limited(65536));
        defer std.heap.page_allocator.free(raw);
        var lines = std.mem.tokenizeScalar(u8, raw, '\n');
        while (lines.next()) |line| {
            var fields = std.mem.tokenizeScalar(u8, line, ' ');
            if (!std.mem.eql(u8, fields.next() orelse continue, std.mem.span(dev))) continue;
            var reads: ?u64 = null;
            var bytes: ?u64 = null;
            while (fields.next()) |field| {
                if (std.mem.startsWith(u8, field, "rios=")) reads = try std.fmt.parseInt(u64, field[5..], 10);
                if (std.mem.startsWith(u8, field, "rbytes=")) bytes = try std.fmt.parseInt(u64, field[7..], 10);
            }
            return .{ .reads = reads orelse return error.MissingDeviceCounter, .bytes = bytes orelse return error.MissingDeviceCounter };
        }
        return error.MissingBenchmarkDevice;
    }
};

/// Only for private benchmark fixtures. Reject an unverified cold sample.
pub fn evictMappedFile(alloc: std.mem.Allocator, file: std.Io.File, mapping: []align(std.heap.page_size_min) u8) !usize {
    if (@import("builtin").os.tag != .linux) return error.RequiresLinux;
    try std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.DONTNEED);
    if (std.os.linux.fadvise(file.handle, 0, 0, std.os.linux.POSIX_FADV.DONTNEED) != 0) return error.EvictionFailed;
    const pages = try std.math.divCeil(usize, mapping.len, std.heap.pageSize());
    const residency = try alloc.alloc(u8, pages);
    defer alloc.free(residency);
    if (std.os.linux.mincore(mapping.ptr, mapping.len, residency.ptr) != 0) return error.ResidencyUnavailable;
    for (residency) |page| if (page & 1 != 0) return error.FixturePagesStillResident;
    return pages;
}

test "cold benchmark verifies zero resident file pages before reading" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const file = try tmp.dir.createFile(io, "pages", .{ .read = true });
    defer file.close(io);
    const bytes: [128 * 1024]u8 = @splat(91);
    try file.writeStreamingAll(io, &bytes);
    try file.sync(io);
    const mapping = try std.posix.mmap(null, bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
    defer std.posix.munmap(mapping);
    try std.testing.expectEqual(@as(u8, 91), mapping[0]);
    try std.testing.expectEqual(try std.math.divCeil(usize, bytes.len, std.heap.pageSize()), try evictMappedFile(std.testing.allocator, file, mapping));
    try std.testing.expectEqualSlices(u8, &bytes, mapping);
}
