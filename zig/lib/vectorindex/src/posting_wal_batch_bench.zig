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
const wal = @import("posting_wal.zig");
const alloc = std.heap.smp_allocator;

fn measure(records: []const wal.BatchRecord, limit: usize, iterations: usize, sealed: bool) !i128 {
    const start = std.Io.Clock.awake.now(std.testing.io);
    for (0..iterations) |_| {
        if (sealed) {
            const bytes = try wal.encodeBatchAlloc(alloc, 7, 10, 8, records, 11, limit);
            defer alloc.free(bytes);
            std.mem.doNotOptimizeAway(bytes.ptr);
        } else {
            var writer = wal.Writer.initAfterCommitted(alloc, 7, 10);
            defer writer.deinit();
            for (records) |r| try writer.append(r.kind, 8, r.posting_id, r.source_sequence, r.payload);
            try writer.commit(8, 11);
            std.mem.doNotOptimizeAway(writer.bytes().ptr);
        }
    }
    return @divTrunc(std.Io.Clock.awake.now(std.testing.io).nanoseconds - start.nanoseconds, iterations);
}

fn compare(count: usize, size: usize, iterations: usize) !void {
    const payload = try alloc.alloc(u8, count * size);
    defer alloc.free(payload);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i);
    const records = try alloc.alloc(wal.BatchRecord, count);
    defer alloc.free(records);
    var reference = wal.Writer.initAfterCommitted(alloc, 7, 10);
    defer reference.deinit();
    for (records, 0..) |*r, i| {
        r.* = .{ .kind = .mutation, .posting_id = i + 1, .source_sequence = 11, .payload = payload[i * size ..][0..size] };
        try reference.append(r.kind, 8, r.posting_id, 11, r.payload);
    }
    try reference.commit(8, 11);
    const limit = reference.bytes().len;
    const encoded = try wal.encodeBatchAlloc(alloc, 7, 10, 8, records, 11, limit);
    defer alloc.free(encoded);
    try std.testing.expectEqualSlices(u8, reference.bytes(), encoded);
    try std.testing.expectError(error.PostingWalTooLarge, wal.encodeBatchAlloc(alloc, 7, 10, 8, records, 11, limit - 1));
    var samples: [2][11]i128 = undefined;
    for (0..11) |i| {
        for (0..2) |j| {
            const arm = (i + j) % 2;
            samples[arm][i] = try measure(records, limit, iterations, arm == 1);
        }
    }
    for (&samples) |*results| std.mem.sort(i128, results, {}, std.sort.asc(i128));
    std.debug.print("wal_encoding records={} payload={} incremental_median_ns={} sealed_median_ns={}\n", .{ count, size, samples[0][5], samples[1][5] });
}

// CPU and allocation only. No file writes, syncs or checkpoint scheduling.
test "posting WAL batch benchmark" {
    try compare(1, 64, 10000);
    try compare(128, 4096, 64);
    try compare(1024, 64, 128);
}
