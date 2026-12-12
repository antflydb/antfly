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

//! Standalone filesystem experiment for the 128-shard source WAL checkpoint.
//! Run with zig test scripts/bench/checkpoint_shard_sync.zig -lc -O ReleaseFast.
//! Each shard has its own file durability barrier. CURRENT is outside this
//! fixture. Only the order of staging, file sync and rename changes.
const std = @import("std");

fn syncOne(io: std.Io, file: std.Io.File, failure: *?anyerror) void {
    file.sync(io) catch |err| {
        failure.* = err;
    };
}

fn run(width: usize, concurrent: bool) !void {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const count = 128;
    const payload_size = 384 * 1024;
    var payload = try std.testing.allocator.alloc(u8, payload_size);
    defer std.testing.allocator.free(payload);
    var random = std.Random.DefaultPrng.init(42);
    random.random().bytes(payload);
    var paths: [count][12]u8 = undefined;
    var finals: [count][12]u8 = undefined;
    var hashes: [count]u64 = undefined;
    for (0..count) |i| {
        _ = try std.fmt.bufPrint(&paths[i], "temp-{d:0>7}", .{i});
        _ = try std.fmt.bufPrint(&finals[i], "data-{d:0>7}", .{i});
    }
    const start = std.Io.Clock.awake.now(io);
    var base: usize = 0;
    while (base < count) : (base += width) {
        var files: [8]std.Io.File = undefined;
        var opened: usize = 0;
        var closed: usize = 0;
        defer for (files[closed..opened]) |file| file.close(io);
        for (base..base + width) |i| {
            const file = try tmp.dir.createFile(io, &paths[i], .{ .exclusive = true });
            files[opened] = file;
            opened += 1;
            payload[0] = @intCast(i);
            hashes[i] = std.hash.XxHash64.hash(0, payload);
            try file.writeStreamingAll(io, payload);
        }
        if (concurrent) {
            var group: std.Io.Group = .init;
            var failures: [8]?anyerror = @splat(null);
            defer group.await(io) catch {};
            for (files[1..opened], 1..) |file, i| try group.concurrent(io, syncOne, .{ io, file, &failures[i] });
            syncOne(io, files[0], &failures[0]);
            try group.await(io);
            for (failures[0..opened]) |failure| if (failure) |err| return err;
        }
        for (files[0..opened], base..) |file, i| {
            if (!concurrent) try file.sync(io);
            file.close(io);
            closed += 1;
            try tmp.dir.rename(&paths[i], tmp.dir, &finals[i], io);
        }
    }
    while (true) switch (std.posix.errno(std.posix.system.fsync(tmp.dir.handle))) {
        .SUCCESS => break,
        .INTR => continue,
        else => |err| return std.posix.unexpectedErrno(err),
    };
    const elapsed = start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds();
    for (&finals, hashes) |*path, hash| {
        const file = try tmp.dir.openFile(io, path, .{});
        defer file.close(io);
        try std.testing.expectEqual(payload_size, try file.readPositionalAll(io, payload, 0));
        try std.testing.expectEqual(hash, std.hash.XxHash64.hash(0, payload));
    }
    std.debug.print("shards={d} bytes_per_shard={d} max_open={d} concurrent={} elapsed_ms={d}\n", .{ count, payload_size, width, concurrent, elapsed });
}

test "128 synced checkpoint shard files survive reopen" {
    for ([_]usize{ 1, 8, 8, 8, 8, 1 }, [_]bool{ false, false, true, true, false, false }) |width, concurrent| try run(width, concurrent);
}
