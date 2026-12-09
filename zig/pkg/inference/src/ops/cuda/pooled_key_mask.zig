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

//! Standalone pooled-key mask dispatch. All buffers are caller-owned and must
//! survive stream completion, including after a partial submission failure.
const std = @import("std");
const CudaContext = @import("context.zig").CudaContext;
const buffer = @import("buffer.zig");
const Buffer = buffer.DeviceBuffer;
const catalog = @import("../../tile/cuda_standalone.zig");
const family = @import("../../tile/families/pooled_key_selection.zig");
const embedded = @import("embedded_module.zig");
pub const Shape = family.MaskShape;
pub const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.pooled_selection).image;
}, catalog.pooled_selection_entries);
const threads = catalog.pooled_selection.threads;

pub const Buffers = struct { scores: Buffer, members: Buffer, tail: Buffer, mask: Buffer, scratch: Buffer = .{} };

// Thresholds come from the single-query GB10 comparison. Zero-budget rows
// only clear a mask and copy the tail, so the cost scales with cells.
fn tilesFor(major: i32, minor: i32, p: Shape) u32 {
    if (major != 12 or minor != 1 or p.queries != 1 or p.cells == 0) return 0;
    if (p.keep_blocks == 0 or p.pools == 0) return if (p.cells >= 262144) threads else 0;
    const wide = if (p.keep_blocks >= p.pools) p.pools >= 4096 else p.pools >= 8192;
    if (!wide) return 0;
    return @min(threads, 1 + (p.pools - 1) / 256);
}

pub fn workspaceBytes(major: i32, minor: i32, p: Shape) usize {
    const tiles = tilesFor(major, minor, p);
    return if (tiles == 0 or p.keep_blocks == 0 or p.keep_blocks >= p.pools) 0 else (2 + 256 * tiles) * @sizeOf(u32);
}

fn matrixBytes(rows: u32, cols: u32, item: usize) !usize {
    return std.math.mul(usize, try std.math.mul(usize, rows, cols), item);
}

pub fn launch(program: *Program, ctx: *CudaContext, shape: Shape, buffers: Buffers) !void {
    if (shape.queries == 0 or shape.cells == 0) return;
    if (shape.members <= 1 or shape.queries > std.math.maxInt(i32)) return error.InvalidShape;
    const tiles = tilesFor(ctx.info.compute_major, ctx.info.compute_minor, shape);
    const scratch_bytes = workspaceBytes(ctx.info.compute_major, ctx.info.compute_minor, shape);
    const pools = if (shape.keep_blocks == 0) 0 else shape.pools;
    try buffer.validateRegions(5, .{ buffers.scores, buffers.members, buffers.tail, buffers.mask, buffers.scratch }, .{
        try matrixBytes(shape.queries, pools, 4),             try matrixBytes(pools, shape.members, 4),
        try matrixBytes(shape.queries, shape.members - 1, 4), try matrixBytes(shape.queries, shape.cells, 2),
        scratch_bytes,
    }, .{ 4, 4, 4, 2, 4 }, 3);

    try program.init(ctx);
    var scores = buffers.scores.ptr;
    var members = buffers.members.ptr;
    var tail = buffers.tail.ptr;
    var mask = buffers.mask.ptr;
    if (tiles == 0) {
        var p = shape;
        var args = [_]?*anyopaque{ &scores, &members, &tail, &mask, &p };
        return program.launch(ctx, .mask, p.queries, 1, threads, &args);
    }
    var scratch = buffers.scratch.ptr;
    var p = family.RadixShape{ .queries = shape.queries, .pools = shape.pools, .members = shape.members, .cells = shape.cells, .keep_blocks = shape.keep_blocks, .tiles = tiles, .shift = 24 };
    var histogram = [_]?*anyopaque{ &scores, &scratch, &mask, &p };
    var cutoff = [_]?*anyopaque{ &scratch, &p };
    while (true) {
        try program.launch(ctx, .histogram, tiles, p.queries, threads, &histogram);
        if (scratch_bytes == 0) break;
        try program.launch(ctx, .cutoff, p.queries, 1, threads, &cutoff);
        if (p.shift == 0) break;
        p.shift -= 8;
    }
    var scatter = [_]?*anyopaque{ &scores, &members, &tail, &scratch, &mask, &p };
    try program.launch(ctx, .scatter, tiles, p.queries, threads, &scatter);
}

test "pooled key mask dispatch admits measured shapes and budgets" {
    var shape = Shape{ .queries = 1, .pools = 8191, .cells = 65536, .members = 4, .keep_blocks = 128 };
    try std.testing.expectEqual(0, tilesFor(12, 1, shape));
    shape.pools += 1;
    try std.testing.expectEqual(32, tilesFor(12, 1, shape));
    try std.testing.expectEqual(32776, workspaceBytes(12, 1, shape));
    try std.testing.expectEqual(0, tilesFor(8, 9, shape));
    shape.queries = 2;
    try std.testing.expectEqual(0, tilesFor(12, 1, shape));
    shape.queries = 1;
    shape.keep_blocks = shape.pools;
    try std.testing.expectEqual(32, tilesFor(12, 1, shape));
    try std.testing.expectEqual(0, workspaceBytes(12, 1, shape));
    shape.keep_blocks = 0;
    try std.testing.expectEqual(0, tilesFor(12, 1, shape));
    shape.cells = 262144;
    try std.testing.expectEqual(128, tilesFor(12, 1, shape));
    shape.pools = 0;
    try std.testing.expectEqual(128, tilesFor(12, 1, shape));
}

test "pooled key mask dispatch executes the full stream-ordered selection" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    var ctx = CudaContext.initDefault() catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer ctx.deinit();
    var program: Program = .{};
    defer program.deinit(&ctx);
    const pools = 8193;
    const shape = Shape{ .queries = 1, .pools = pools, .cells = 2 * pools + 1, .members = 2, .keep_blocks = 3 };
    const scratch_bytes = workspaceBytes(ctx.info.compute_major, ctx.info.compute_minor, shape);
    var scores = try Buffer.alloc(&ctx, pools * 4);
    defer scores.free(&ctx);
    var members = try Buffer.alloc(&ctx, pools * 2 * 4);
    defer members.free(&ctx);
    var tail = try Buffer.alloc(&ctx, 4);
    defer tail.free(&ctx);
    var mask = try Buffer.alloc(&ctx, shape.cells * 2);
    defer mask.free(&ctx);
    var scratch = if (scratch_bytes == 0) Buffer{} else try Buffer.alloc(&ctx, scratch_bytes);
    defer scratch.free(&ctx);
    var inputs = Buffers{ .scores = scores, .members = members, .tail = tail, .mask = mask, .scratch = scratch };
    if (scratch_bytes > 0) {
        inputs.scratch.len -= 1;
        try std.testing.expectError(error.InvalidShape, launch(&program, &ctx, shape, inputs));
        try std.testing.expect(program.module == null);
        inputs.scratch = scratch;
    }
    var values: [pools]f32 = @splat(0);
    values[pools - 1] = 1;
    var ids: [pools * 2]u32 = undefined;
    for (&ids, 0..) |*id, i| id.* = @intCast(i);
    const tail_id: u32 = shape.cells - 1;
    try scores.copyFromHost(&ctx, std.mem.asBytes(&values));
    try members.copyFromHost(&ctx, std.mem.asBytes(&ids));
    try tail.copyFromHost(&ctx, std.mem.asBytes(&tail_id));
    // Reuse the same scratch and mask on the same stream. A shorter selection
    // must clear prior cells, including when only the tail remains.
    for ([_]u32{ 3, 2, pools, 0 }) |budget| {
        var current = shape;
        current.keep_blocks = budget;
        var views = inputs;
        if (budget == 0) {
            views.scores = .{};
            views.members = .{};
        }
        if (workspaceBytes(ctx.info.compute_major, ctx.info.compute_minor, current) == 0) views.scratch = .{};
        try launch(&program, &ctx, current, views);
        var output: [shape.cells]u16 = undefined;
        try mask.copyToHost(&ctx, std.mem.asBytes(&output));
        try ctx.synchronize();
        for (output, 0..) |bits, i| {
            const live = i == tail_id or (budget > 0 and (i / 2 == pools - 1 or i / 2 < budget - 1));
            try std.testing.expectEqual(@as(u16, if (live) 0 else 0xfc00), bits);
        }
    }
}
