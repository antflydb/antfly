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

//! Linux only. Use the two filters on separate disposable volumes as described
//! in passage_write_stall.md. The seed phase refuses to replace existing files.
const std = @import("std");
const io = std.testing.io;
const sizes = [_]usize{ 0, 921984, 3246080 };
const rounds = 4;
const batch: [32 * 768 * 4]u8 = @splat(0xa5);

fn filename(buf: []u8, round: usize, size: usize) ![]const u8 {
    return std.fmt.bufPrint(buf, "synthetic-{d}-{d}.afvw", .{ round, size });
}

fn fill(data: []u8, round: usize) void {
    var rng = std.Random.DefaultPrng.init(round);
    rng.random().bytes(data);
}

test "seed source append" {
    for (0..rounds) |round| for (sizes) |size| {
        var buf: [64]u8 = undefined;
        const file = try std.Io.Dir.cwd().createFile(io, try filename(&buf, round, size), .{ .exclusive = true });
        defer file.close(io);
        const data = try std.testing.allocator.alloc(u8, size);
        defer std.testing.allocator.free(data);
        fill(data, round);
        try file.writeStreamingAll(io, data);
        try file.sync(io);
        if (std.os.linux.fadvise(file.handle, 0, 0, 4) != 0) return error.EvictionAdviceFailed;
    };
}

fn now() i96 {
    return std.Io.Clock.awake.now(io).nanoseconds;
}

test "measure source append" {
    for (0..rounds) |round| for (sizes) |size| {
        var buf: [64]u8 = undefined;
        const path = try filename(&buf, round, size);
        // Check for a seeded file before opening with create semantics.
        try std.testing.expectEqual(size, (try std.Io.Dir.cwd().statFile(io, path, .{})).size);
        for (0..2) |pass| {
            const start = now();
            const file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = false });
            defer file.close(io);
            const opened = now();
            const offset = (try file.stat(io)).size;
            const sized = now();
            var buffer: [4096]u8 = undefined;
            var writer = file.writer(io, &buffer);
            try writer.seekTo(offset);
            const sought = now();
            try std.testing.expectEqual(size + batch.len * pass, offset);
            try writer.interface.writeAll(&batch);
            try writer.end();
            const written = now();
            try file.sync(io);
            const synced = now();
            std.debug.print("append round={d} bytes={d} pass={d} open_ns={d} stat_ns={d} seek_ns={d} write_ns={d} sync_ns={d}\n", .{ round, size, pass, opened - start, sized - opened, sought - sized, written - sought, synced - written });
        }
        const expected = try std.testing.allocator.alloc(u8, size + 2 * batch.len);
        defer std.testing.allocator.free(expected);
        fill(expected[0..size], round);
        @memset(expected[size..], 0xa5);
        const actual = try std.Io.Dir.cwd().readFileAlloc(io, path, std.testing.allocator, .limited(expected.len + 1));
        defer std.testing.allocator.free(actual);
        try std.testing.expectEqualSlices(u8, expected, actual);
    };
}
