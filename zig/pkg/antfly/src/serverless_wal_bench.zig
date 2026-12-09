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

//! Filesystem WAL append allocation and latency benchmark. Peak counts live
//! bytes requested from the store allocator, excluding stack and OS pages.
const std = @import("std");
const Store = @import("serverless/wal/fs_store.zig").FsStore;
const Meter = struct {
    live: usize = 0,
    peak: usize = 0,
    pub fn allocator(self: *Meter) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        const result = std.heap.c_allocator.rawAlloc(len, alignment, ra) orelse return null;
        self.live += len;
        self.peak = @max(self.peak, self.live);
        return result;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        if (!std.heap.c_allocator.rawResize(memory, alignment, len, ra)) return false;
        self.live = self.live - memory.len + len;
        self.peak = @max(self.peak, self.live);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        const result = std.heap.c_allocator.rawRemap(memory, alignment, len, ra) orelse return null;
        self.live = self.live - memory.len + len;
        self.peak = @max(self.peak, self.live);
        return result;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Meter = @ptrCast(@alignCast(ctx));
        std.heap.c_allocator.rawFree(memory, alignment, ra);
        self.live -= memory.len;
    }
};

test "filesystem WAL scaling probe" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    for ([_]usize{ 16, 256, 4096 }) |record_count| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const root = try tmp.dir.realPathFileAlloc(io, ".", alloc);
        defer alloc.free(root);
        var seed = try Store.init(alloc, root);
        defer seed.deinit();
        _ = try seed.append("docs", 0, "seed");
        // Seed in linear time, outside the measured allocator and interval.
        const record = try @import("serverless/wal/record_codec.zig").encodeRecordAlloc(alloc, 1, 0, &@as([4076]u8, @splat(42)));
        defer alloc.free(record);
        {
            const file = try tmp.dir.createFile(io, "docs/wal.log", .{});
            defer file.close(io);
            var buf: [65536]u8 = undefined;
            var writer = file.writer(io, &buf);
            for (0..record_count) |i| {
                std.mem.writeInt(u64, record[0..8], i + 1, .little);
                try writer.interface.writeAll(record);
            }
            try writer.end();
        }
        var times: [7]u64 = undefined;
        var peak: usize = 0;
        for (&times, 0..) |*elapsed, i| {
            var meter: Meter = .{};
            var client: Store = .{ .alloc = meter.allocator(), .root_dir = seed.root_dir };
            const before = std.Io.Timestamp.now(io, .awake);
            const lsn = try client.append("docs", 0, &@as([1024]u8, @splat(0)));
            elapsed.* = @intCast(std.Io.Timestamp.now(io, .awake).toNanoseconds() - before.toNanoseconds());
            try std.testing.expectEqual(record_count + i + 1, lsn);
            try std.testing.expectEqual(0, meter.live);
            peak = @max(peak, meter.peak);
        }
        std.mem.sort(u64, &times, {}, std.sort.asc(u64));
        std.debug.print("seed_bytes={d} peak={d} median_ns={d}\n", .{ record_count * record.len, peak, times[times.len / 2] });
    }
}
