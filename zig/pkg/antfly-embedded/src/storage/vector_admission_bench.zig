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

//! Cold admission followed by lookups on the pinned reader set.
const std = @import("std");
const vb = @import("antfly_vectorindex").vector_block;
const bench = @import("benchmark_device_io.zig");
const recovery = @import("cold_recovery.zig");
const io = std.testing.io;
const alloc = std.heap.page_allocator;
const Sha = std.crypto.hash.sha2.Sha256;
const Mapping = []align(std.heap.page_size_min) u8;

const Block = struct {
    file: std.Io.File,
    data: Mapping,
    start: usize,
    length: usize,
    checksum: u32,
    generation: u64,
    shard: u32,
    sequence: u64,
    digest: [32]u8,
    sample: ?vb.ValueLocation,

    fn capture(file: std.Io.File, data: Mapping, out: *std.ArrayList(u8)) !Block {
        const r = try vb.Reader.init(data);
        const start = out.items.len;
        try r.appendMetadata(alloc, out, 256 * 1024 * 1024);
        var sample: ?vb.ValueLocation = null;
        for (0..r.count) |i| {
            if (r.sourceIdentityAt(i).vector) {
                sample = try location(r, i);
                break;
            }
        }
        var digest: [32]u8 = undefined;
        Sha.hash(out.items[start..], &digest, .{});
        return .{ .file = file, .data = data, .start = start, .length = out.items.len - start, .checksum = r.admissionChecksum(), .generation = r.generation, .shard = r.shard_id, .sequence = r.covered_source_sequence, .digest = digest, .sample = sample };
    }

    fn location(r: vb.Reader, i: usize) !vb.ValueLocation {
        const id = r.sourceIdentityAt(i);
        const value = try r.locateHashed(id.key, id.hash, id.source_sequence, id.revision);
        if (value != .vector) return error.ExpectedVector;
        return value.vector;
    }

    fn check(b: Block, image: ?[]const u8) !vb.Reader {
        const r = if (image) |bytes| blk: {
            const region = bytes[b.start..][0..b.length];
            var actual: [32]u8 = undefined;
            Sha.hash(region, &actual, .{});
            if (!std.mem.eql(u8, &actual, &b.digest)) return error.ImageMismatch;
            break :blk try vb.Reader.initWithMetadata(b.data, region, b.checksum);
        } else try vb.Reader.init(b.data);
        if (r.admissionChecksum() != b.checksum or r.generation != b.generation or r.shard_id != b.shard or r.covered_source_sequence != b.sequence) return error.DescriptorMismatch;
        if (b.sample) |expected| if (!std.meta.eql(expected, try location(r, expected.index_row))) return error.LocationMismatch;
        return r;
    }
};

const Wave = struct {
    blocks: []const Block,
    image: ?[]const u8,
    readers: []vb.Reader,
    errors: [recovery.max_lanes]?anyerror = @splat(null),
    pub fn runLane(w: *@This(), lane: usize, lanes: usize) void {
        const n = w.blocks.len;
        const start = n * lane / lanes;
        for (w.blocks[start .. n * (lane + 1) / lanes], start..) |b, i| w.readers[i] = b.check(w.image) catch |err| {
            w.errors[lane] = err;
            return;
        };
    }
};
fn now() i96 {
    return std.Io.Clock.awake.now(io).nanoseconds;
}

test "source block admission sequential metadata" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const path = std.c.getenv("ANTFLY_BENCH_BLOCK_DIR") orelse return error.SkipZigTest;
    var dir = try std.Io.Dir.cwd().openDir(io, std.mem.span(path), .{ .iterate = true });
    defer dir.close(io);
    var list: std.ArrayList(Block) = .empty;
    defer {
        for (list.items) |b| {
            std.posix.munmap(b.data);
            b.file.close(io);
        }
        list.deinit(alloc);
    }
    var image: std.ArrayList(u8) = .empty;
    defer image.deinit(alloc);
    var total: usize = 0;
    const start = now();
    const before = (try bench.Device.baseline()) orelse return error.DeviceRequired;
    var it = dir.iterate();
    while (try it.next(io)) |e| {
        if (e.kind != .file or !std.mem.endsWith(u8, e.name, ".afvb")) continue;
        const file = try dir.openFile(io, e.name, .{});
        errdefer file.close(io);
        const size = (try file.stat(io)).size;
        if (size > 16 * 1024 * 1024) return error.BlockTooLarge;
        total += size;
        const data = try std.posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .PRIVATE }, file.handle, 0);
        errdefer std.posix.munmap(data);
        try list.append(alloc, try Block.capture(file, data, &image));
    }
    if (list.items.len == 0) return error.EmptyFixture;
    const side = try std.Io.Dir.cwd().createFile(io, "metadata.tmp", .{ .read = true, .exclusive = true });
    defer std.Io.Dir.cwd().deleteFile(io, "metadata.tmp") catch {};
    defer side.close(io);
    try side.writeStreamingAll(io, image.items);
    try side.sync(io);
    const after = (try bench.Device.sample()).?;
    std.debug.print("PREP blocks={} native={} image={} ns={} reads={} bytes={}\n", .{ list.items.len, total, image.items.len, now() - start, after.reads - before.reads, after.bytes - before.bytes });
    const map = try std.posix.mmap(null, image.items.len, .{ .READ = true }, .{ .TYPE = .SHARED }, side.handle, 0);
    defer std.posix.munmap(map);
    const readers = try alloc.alloc(vb.Reader, list.items.len);
    defer alloc.free(readers);
    image.items[0] ^= 1;
    try std.testing.expectError(error.ImageMismatch, list.items[0].check(image.items));
    image.items[0] ^= 1;
    for ([_]bool{ false, true, true, false }) |compact| {
        var pages: usize = 0;
        for (list.items) |b| pages += try bench.evictMappedFile(alloc, b.file, b.data);
        pages += try bench.evictMappedFile(alloc, side, map);
        for ([_]bool{ false, true }) |warm| {
            try bench.waveResidentMemory(warm, false);
            const a = (try bench.Device.sample()).?;
            const t = now();
            if (compact) {
                var pos: usize = 0;
                while (pos < image.items.len) {
                    const dst = image.items[pos..@min(pos + 1024 * 1024, image.items.len)];
                    if (try side.readPositionalAll(io, dst, pos) != dst.len) return error.ShortRead;
                    pos += dst.len;
                }
            }
            var wave: Wave = .{ .blocks = list.items, .image = if (compact) image.items else null, .readers = readers };
            recovery.run(&wave);
            for (wave.errors) |err| if (err) |failure| return failure;
            const elapsed = now() - t;
            const z = (try bench.Device.sample()).?;
            if (!warm and z.reads == a.reads) return error.NoDeviceReads;
            std.debug.print("ADMIT compact={} warm={} pages={} ns={} reads={} bytes={}\n", .{ compact, warm, pages, elapsed, z.reads - a.reads, z.bytes - a.bytes });
            try bench.waveResidentMemory(warm, true);
            const lookup_start = now();
            var rows: usize = 0;
            for (readers) |r| {
                for (0..r.count) |i| {
                    const id = r.sourceIdentityAt(i);
                    const hit = try r.locateHashed(id.key, id.hash, id.source_sequence, id.revision);
                    switch (hit) {
                        .vector => |v| if (!id.vector or v.index_row != i) return error.LocationMismatch,
                        .tombstone => if (id.vector) return error.ExpectedVector,
                        .missing => return error.MissingEntry,
                    }
                    rows += 1;
                }
            }
            const lookup_ns = now() - lookup_start;
            const end = (try bench.Device.sample()).?;
            std.debug.print("LOOKUP rows={} ns={} reads={} bytes={}\n", .{ rows, lookup_ns, end.reads - z.reads, end.bytes - z.bytes });
            if (compact and end.reads != z.reads) return error.UnexpectedMetadataIo;
        }
    }
    var probes: usize = 0;
    for (list.items) |b| if (b.sample) |s| {
        const r = try b.check(image.items);
        const id = r.sourceIdentityAt(s.index_row);
        const hit = try r.get(id.key, id.source_sequence, id.revision);
        if (hit != .vector or hit.vector.bytes.ptr != b.data.ptr + s.vector_offset) return error.LocationMismatch;
        probes += 1;
    };
    if (probes == 0) return error.NoSamples;
    std.debug.print("PAYLOAD verified={}\n", .{probes});
}

test "metadata admission fences interleaved and clustered blocks" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "sample", .{ .read = true });
    defer file.close(io);
    var image: std.ArrayList(u8) = .empty;
    defer image.deinit(alloc);
    for ([_]bool{ false, true }) |cluster| {
        var writer = try vb.Writer.init(std.testing.allocator, 9, 0, 1, 5);
        defer writer.deinit();
        writer.cluster_projections = cluster;
        const keys = if (vb.keyHash("x") < vb.keyHash("long-key")) [2][]const u8{ "x", "long-key" } else [2][]const u8{ "long-key", "x" };
        const vec: [768]f32 = @splat(0.25);
        try writer.appendVector(keys[0], 4, 1, &vec);
        try writer.appendTombstone(keys[1], 5, 2);
        const raw = try writer.build();
        defer std.testing.allocator.free(raw);
        const data = try alloc.alignedAlloc(u8, .fromByteUnits(std.heap.page_size_min), raw.len);
        defer alloc.free(data);
        @memcpy(data, raw);
        var b = try Block.capture(file, data, &image);
        try std.testing.expect(image.items.len - b.start < 512);
        _ = try b.check(null);
        const r = try b.check(image.items);
        try std.testing.expect((try r.locateHashed(keys[1], vb.keyHash(keys[1]), 5, null)) == .tombstone);
        b.generation += 1;
        try std.testing.expectError(error.DescriptorMismatch, b.check(image.items));
        b.generation -= 1;
        image.items[b.start + 48] ^= 1;
        try std.testing.expectError(error.ImageMismatch, b.check(image.items));
        image.items[b.start + 48] ^= 1;
        const v = b.sample.?;
        data[v.vector_offset] ^= 1;
        _ = try b.check(image.items);
        try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, r.get(keys[0], 4, 1));
    }
}
