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

//! Synthetic CPU and allocation comparison. All bytes are resident before
//! timing. Include teardown of per-extent indexes in the original control.
//! Run with the filtered Zig command in vdb_scale.md.
const std = @import("std");
const wal = @import("posting_wal");
const alloc = std.heap.page_allocator;

fn original(bytes: []const u8, sealed: []const wal.Checkpoint.SealedWal) !wal.Replay {
    var offset: usize = 0;
    for (sealed) |extent| {
        const len: usize = @intCast(extent.committed_bytes);
        var partial = try wal.Replay.parse(alloc, bytes[offset..][0..len]);
        defer partial.deinit();
        if (partial.committed_bytes != len or partial.covered_source_sequence != extent.covered_source_sequence or
            partial.last_committed_batch != extent.last_batch) return error.InvalidPostingWalBoundary;
        offset += len;
    }
    return wal.Replay.parse(alloc, bytes);
}

test "sealed prefix benchmark" {
    const records = 8192;
    const payload: [2048]u8 = @splat(0x3c);
    var writer = wal.Writer.init(alloc);
    defer writer.deinit();
    var extents: [8]wal.Checkpoint.SealedWal = undefined;
    var batch: u64 = 0;
    for (&extents, 1..) |*extent, n| {
        const start = writer.bytes().len;
        for (0..records) |i| {
            if (i % 128 == 0) batch += 1;
            try writer.append(.base, batch, (i * 7919 + n * 13) % records + 1, batch, &payload);
            if (i % 128 == 127) try writer.commit(batch, batch);
        }
        extent.* = .{ .generation = n, .committed_bytes = writer.bytes().len - start, .covered_source_sequence = batch, .last_batch = batch };
    }
    try writer.append(.base, batch + 1, 1, batch + 1, "active");
    try writer.commit(batch + 1, batch + 1);
    const bytes = writer.bytes();
    for ([_]bool{ false, true, true, false, false, true, true, false }) |single| {
        const start = std.Io.Clock.awake.now(std.testing.io);
        var replay = if (single) try wal.Replay.parseWithSealedPrefix(alloc, bytes, &extents) else try original(bytes, &extents);
        defer replay.deinit();
        const elapsed = start.durationTo(std.Io.Clock.awake.now(std.testing.io)).toNanoseconds();
        try std.testing.expectEqual(bytes.len, replay.committed_bytes);
        try std.testing.expectEqual(records * extents.len + 1, replay.records.items.len);
        try std.testing.expectEqualStrings("active", replay.latest(1, .base).?.payload);
        var it = replay.recordsFor(1);
        var count: usize = 0;
        while (it.next()) |_| count += 1;
        try std.testing.expectEqual(extents.len + 1, count);
        std.debug.print("sealed_replay single={} bytes={} frames={} ns={}\n", .{ single, bytes.len, replay.records.items.len + batch + 1, elapsed });
    }
}
