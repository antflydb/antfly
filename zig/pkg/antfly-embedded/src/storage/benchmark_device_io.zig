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
