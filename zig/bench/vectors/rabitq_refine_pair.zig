// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Time paired multi-bit rescoring on an identical, pre-encoded stream.
//! Build with two named modules rooted at lib/vector/src/rabitq_ex.zig.
//! Includes preparing the query for each leaf, excludes encoding and I/O.
const std = @import("std");
const before = @import("before");
const after = @import("after");
const alloc = std.heap.c_allocator;
const leaves = 358;
const per_leaf = 109;
const rows = leaves * per_leaf;
const Result = struct { distance: u32, bound: u32 };

fn randomUnit(rand: std.Random, values: []f32) void {
    var norm: f32 = 0;
    for (values) |*v| {
        v.* = rand.float(f32) - 0.5;
        norm += v.* * v.*;
    }
    for (values) |*v| v.* /= @sqrt(norm);
}

noinline fn rescore(comptime m: type, bits: u8, query: []const f32, centroid: []const f32, codes: []const u8, out: []Result) !void {
    const codec = try m.Codec.init(query.len, bits, .cosine);
    const width = codec.rowBytes();
    for (0..leaves) |leaf| {
        var scratch: [2 * 1536 * @sizeOf(f32) + 64]u8 = undefined;
        var fba = std.heap.FixedBufferAllocator.init(&scratch);
        var prepared = try codec.prepare(fba.allocator(), centroid, query);
        defer prepared.deinit(fba.allocator());
        const start = leaf * per_leaf;
        for (start..start + per_leaf) |i| {
            const est = codec.estimate(&prepared, codes[i * width ..][0..width]);
            out[i] = .{ .distance = @bitCast(est.distance), .bound = @bitCast(est.bound) };
        }
    }
}

pub fn main(init: std.process.Init) !void {
    var prng = std.Random.DefaultPrng.init(8896);
    const rand = prng.random();
    const reference = try alloc.alloc(Result, rows);
    defer alloc.free(reference);
    const candidate = try alloc.alloc(Result, rows);
    defer alloc.free(candidate);
    for ([_]usize{ 768, 1536 }) |dims| {
        const centroid = try alloc.alloc(f32, dims);
        defer alloc.free(centroid);
        randomUnit(rand, centroid);
        for (centroid) |*v| v.* *= 0.1;
        const q = try alloc.alloc(f32, dims);
        defer alloc.free(q);
        for ([_]u8{ 4, 2, 8 }) |bits| {
            const codec = try before.Codec.init(dims, bits, .cosine);
            const width = codec.rowBytes();
            const codes = try alloc.alloc(u8, rows * width);
            defer alloc.free(codes);
            // Generate a small corpus once. Rotate each repetition across
            // separate bytes so neither implementation scores an L1-only set.
            for (0..rows) |i| {
                const dest = codes[i * width ..][0..width];
                if (i < 251) {
                    randomUnit(rand, q);
                    try codec.encodeAlloc(alloc, centroid, q, dest);
                } else @memcpy(dest, codes[(i % 251) * width ..][0..width]);
            }
            for (0..34) |round| {
                randomUnit(rand, q);
                var elapsed: [2]i96 = undefined;
                for (0..2) |slot| {
                    const side = (round + slot) % 2;
                    const start = std.Io.Clock.awake.now(init.io).nanoseconds;
                    if (side == 0) {
                        try rescore(before, bits, q, centroid, codes, reference);
                    } else try rescore(after, bits, q, centroid, codes, candidate);
                    elapsed[side] = @intCast(std.Io.Clock.awake.now(init.io).nanoseconds - start);
                }
                if (!std.mem.eql(u8, std.mem.sliceAsBytes(reference), std.mem.sliceAsBytes(candidate))) return error.ChangedScoreOrBound;
                if (round >= 2) std.debug.print("rescore dims={} bits={} round={} rows={} old_ns={} new_ns={}\n", .{ dims, bits, round, rows, elapsed[0], elapsed[1] });
            }
        }
    }
}
