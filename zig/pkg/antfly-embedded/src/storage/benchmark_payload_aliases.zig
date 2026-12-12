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

//! Frozen-shard experiment. Only physical float32 addresses are shared.
//! The builder borrows immutable bytes until finish; the result owns no payloads.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Row = struct { generation: u64, shard: u32, row: u32 };
const Content = struct { generation: u64, bytes: []const u8 };
const Context = struct {
    pub fn hash(_: Context, key: Content) u64 {
        return std.hash.Wyhash.hash(key.generation, key.bytes);
    }
    pub fn eql(_: Context, a: Content, b: Content) bool {
        return a.generation == b.generation and std.mem.eql(u8, a.bytes, b.bytes);
    }
};

/// Full-generation construction visits each float32 payload in row order.
pub fn prepareScan(mapping: []align(std.heap.page_size_min) u8) void {
    if (comptime @import("builtin").os.tag == .linux) {
        std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.NORMAL) catch {};
    }
}

pub const Aliases = std.AutoHashMapUnmanaged(Row, Row);
pub const Builder = struct {
    representatives: std.HashMapUnmanaged(Content, Row, Context, std.hash_map.default_max_load_percentage) = .empty,
    aliases: Aliases = .empty,

    pub fn add(self: *Builder, alloc: Allocator, row: Row, bytes: []const u8) !void {
        const representative = try self.representatives.getOrPut(alloc, .{ .generation = row.generation, .bytes = bytes });
        if (!representative.found_existing) {
            representative.value_ptr.* = row;
        } else {
            try self.aliases.putNoClobber(alloc, row, representative.value_ptr.*);
        }
    }

    pub fn deinit(self: *Builder, alloc: Allocator) void {
        self.representatives.deinit(alloc);
        self.aliases.deinit(alloc);
    }
};

test "payload sharing preserves generations and exact float bits across shards" {
    var builder: Builder = .{};
    defer builder.deinit(std.testing.allocator);
    const a: Row = .{ .generation = 2, .shard = 5, .row = 0 };
    const b: Row = .{ .generation = 2, .shard = 7, .row = 0 };
    const c: Row = .{ .generation = 3, .shard = 5, .row = 0 };
    const d: Row = .{ .generation = 2, .shard = 5, .row = 1 };
    try builder.add(std.testing.allocator, a, &.{ 0, 0, 0, 0 });
    try builder.add(std.testing.allocator, b, &.{ 0, 0, 0, 0 });
    try builder.add(std.testing.allocator, c, &.{ 0, 0, 0, 0 });
    try builder.add(std.testing.allocator, d, &.{ 0, 0, 0, 128 });
    try std.testing.expectEqual(@as(usize, 1), builder.aliases.count());
    try std.testing.expectEqual(a, builder.aliases.get(b).?);
}

test "cold payload alias preparation scans identical rows with point and normal advice" {
    const builtin = @import("builtin");
    if (builtin.os.tag != .linux or !builtin.link_libc) return error.SkipZigTest;
    if (std.c.getenv("ANTFLY_BENCH_DENSE_IO_DEVICE") == null) return error.SkipZigTest;
    const bench = @import("benchmark_device_io.zig");
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "payloads", .{ .read = true });
    defer file.close(io);
    const unique = 8192;
    const stride = 768 * @sizeOf(f32);
    var raw: [stride]u8 = undefined;
    for (0..2) |_| {
        var rng = std.Random.DefaultPrng.init(1932);
        for (0..unique) |i| {
            rng.random().bytes(&raw);
            std.mem.writeInt(u32, raw[0..4], @intCast(i), .little);
            try file.writeStreamingAll(io, &raw);
        }
    }
    try file.sync(io);
    for ([_]bool{ false, true, true, false }) |normal| {
        const map = try std.posix.mmap(null, 2 * unique * stride, .{ .READ = true }, .{ .TYPE = .PRIVATE }, file.handle, 0);
        defer std.posix.munmap(map);
        _ = try bench.evictMappedFile(alloc, file, map);
        try std.posix.madvise(map.ptr, map.len, std.posix.MADV.RANDOM);
        if (normal) prepareScan(map);
        const before = (try bench.Device.baseline()).?;
        const start = std.Io.Clock.awake.now(io);
        var builder: Builder = .{};
        defer builder.deinit(alloc);
        for (0..2 * unique) |i| {
            const row: Row = .{ .generation = 1, .shard = 0, .row = @intCast(i) };
            try builder.add(alloc, row, map[i * stride ..][0..stride]);
            const representative = builder.aliases.get(row) orelse row;
            try std.testing.expectEqual(@as(u32, @intCast(i % unique)), representative.row);
        }
        const ns = start.durationTo(std.Io.Clock.awake.now(io)).toNanoseconds();
        const after = (try bench.Device.sample()).?;
        try std.testing.expectEqual(@as(usize, unique), builder.aliases.count());
        try std.testing.expect(after.reads > before.reads and after.bytes > before.bytes);
        std.debug.print("alias_scan normal={} ns={d} reads={d} bytes={d} duplicates={d}\n", .{
            normal, ns, after.reads - before.reads, after.bytes - before.bytes, builder.aliases.count(),
        });
    }
}
