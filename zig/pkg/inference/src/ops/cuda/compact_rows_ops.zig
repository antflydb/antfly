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

//! `CudaCompute` entries over compact token rows (`compact_rows.zig`):
//! `embeddingHeadPrepare`, `maskedMeanSegments` and `maskedMeanBatch`, the
//! contracts native and Metal implement. F32 rows in and out; host offsets
//! and masks go up through the temporary index staging.

const std = @import("std");
const ops = @import("../ops.zig");
const cuda_compute = @import("cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CT = ops.CT;
const tensorFromCt = cuda_compute.tensorFromCt;
const ensureF32 = cuda_compute.ensureF32;
const checkedMul = cuda_compute.checkedMul;
const OwnedF32Output = cuda_compute.OwnedF32Output;

pub fn embeddingHeadPrepareOp(ctx: *anyopaque, input: CT, weight: ?CT, gather: ?CT, p: ops.EmbeddingHeadParams) anyerror!CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    try p.validate();
    if ((p.gather != 0) != (gather != null) or (p.weighted != 0) != (weight != null) or p.cached_rotary != 0) return error.InvalidTensorShape;
    const source = tensorFromCt(input);
    try ensureF32(source);
    if (source.elem_count != try checkedMul(p.source_rows, p.stride)) return error.InvalidTensorShape;
    const ids = if (gather) |g| tensorFromCt(g) else null;
    if (ids) |t| if (t.dtype != .i32 or t.elem_count != p.rows) return error.InvalidTensorShape;
    const gamma = if (weight) |w| tensorFromCt(w) else null;
    if (gamma) |t| {
        try ensureF32(t);
        if (t.elem_count != p.dim) return error.InvalidTensorShape;
    }
    const pairs = try checkedMul(p.rows, p.heads);
    const count = try checkedMul(pairs, p.dim);
    var output = try OwnedF32Output.alloc2(self, pairs, p.dim, count);
    defer output.deinit();
    try self.kernels.compact_rows.heads(&self.ctx, output.buffer, source.buffer, if (gamma) |t| t.buffer else null, if (ids) |t| t.buffer else null, .{
        .rows = p.rows,
        .heads = p.heads,
        .source_heads = p.source_heads,
        .dim = p.dim,
        .stride = p.stride,
        .start = p.start,
        .sequence = p.sequence,
        .rotate = p.rotate,
        .gather = p.gather,
        .weighted = p.weighted,
        .eps = p.eps,
        .theta = p.theta,
        .scale = p.scale,
    });
    return output.intoTensor();
}

pub fn maskedMeanSegmentsOp(ctx: *anyopaque, input: CT, offsets: []const usize, width: usize) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (offsets.len < 2 or width == 0) return error.InvalidTensorShape;
    const source = tensorFromCt(input);
    try ensureF32(source);
    const rows = offsets[offsets.len - 1];
    if (offsets[0] != 0 or source.elem_count != try checkedMul(rows, width) or rows > std.math.maxInt(u32)) return error.InvalidTensorShape;
    var bounds: [65]u32 = undefined;
    if (offsets.len > bounds.len) return null;
    for (offsets, bounds[0..offsets.len], 0..) |value, *dest, i| {
        if (i != 0 and value < offsets[i - 1]) return error.InvalidTensorShape;
        dest.* = @intCast(value);
    }
    const items = offsets.len - 1;
    var output = try OwnedF32Output.alloc2(self, items, width, try checkedMul(items, width));
    defer output.deinit();
    const device = try cuda_compute.uploadTempU32(self, bounds[0..offsets.len]);
    try self.kernels.compact_rows.segmentMean(&self.ctx, output.buffer, source.buffer, device, items, width);
    return output.intoTensor();
}

/// `maskedMeanSegmentsOp` over device bounds (I32, `items + 1`, ascending
/// from 0 to the input's rows; the caller builds them).
pub fn maskedMeanSegmentsDeviceOp(ctx: *anyopaque, input: CT, offsets: CT, items: usize, width: usize) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (items == 0 or width == 0) return error.InvalidTensorShape;
    const source = tensorFromCt(input);
    try ensureF32(source);
    const bounds = tensorFromCt(offsets);
    if (bounds.dtype != .i32 or bounds.quant_type != null or bounds.elem_count != items + 1) return error.InvalidTensorShape;
    if (source.elem_count % width != 0 or source.elem_count / width > std.math.maxInt(u32)) return error.InvalidTensorShape;
    var output = try OwnedF32Output.alloc2(self, items, width, try checkedMul(items, width));
    defer output.deinit();
    try self.kernels.compact_rows.segmentMean(&self.ctx, output.buffer, source.buffer, bounds.buffer, items, width);
    return output.intoTensor();
}

pub fn maskedMeanBatchOp(ctx: *anyopaque, input: CT, mask: ?[]const i64, batch: usize, sequence: usize, width: usize, dimensions: usize, normalize: bool) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (batch == 0 or sequence == 0 or width == 0 or dimensions == 0 or dimensions > width) return error.InvalidTensorShape;
    const source = tensorFromCt(input);
    try ensureF32(source);
    if (source.elem_count != try checkedMul(try checkedMul(batch, sequence), width)) return error.InvalidTensorShape;
    if (mask) |values| if (values.len != try checkedMul(batch, sequence)) return error.InvalidTensorShape;
    var output = try OwnedF32Output.alloc2(self, batch, dimensions, try checkedMul(batch, dimensions));
    defer output.deinit();
    if (sequence == 1 and mask == null) {
        try self.kernels.compact_rows.prefixL2(&self.ctx, output.buffer, source.buffer, batch, width, dimensions, normalize);
        return output.intoTensor();
    }
    var pooled = try OwnedF32Output.alloc2(self, batch, width, try checkedMul(batch, width));
    defer pooled.deinit();
    const device = if (mask) |values| try cuda_compute.uploadTempI64(self, values) else null;
    try self.kernels.compact_rows.maskedMean(&self.ctx, pooled.buffer, source.buffer, device, batch, sequence, width);
    try self.kernels.compact_rows.prefixL2(&self.ctx, output.buffer, pooled.buffer, batch, width, dimensions, normalize);
    return output.intoTensor();
}

test "CUDA compact rows prepare heads at explicit positions and pool segments as the F64 oracle" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.testing.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = &compute.computeBackend();
    const reference = @import("antfly_tile").compact_rows.referenceHead;
    var prng = std.Random.DefaultPrng.init(0x6567);
    const random = prng.random();
    // Packed Q/K/V rows of EmbeddingGemma 2's sliding (4/2 heads of 256) and
    // global (4/1 heads of 512) layers; K starts after Q, explicit positions.
    for ([_][3]u32{ .{ 4, 2, 256 }, .{ 4, 1, 512 } }) |shape| {
        const heads = shape[0];
        const kv = shape[1];
        const dim = shape[2];
        const rows: u32 = 7;
        const stride = (heads + 2 * kv) * dim;
        const input = try a.alloc(f32, rows * stride);
        defer a.free(input);
        for (input) |*x| x.* = random.float(f32) * 4 - 2;
        const weight = try a.alloc(f32, dim);
        defer a.free(weight);
        for (weight) |*x| x.* = random.float(f32) + 0.5;
        const positions = [_]i32{ 0, 1, 2, 0, 1, 2, 4095 };
        const x = try cb.fromFloat32Shape(input, &.{ @intCast(rows), @intCast(stride) });
        defer cb.free(x);
        const w = try cb.fromFloat32Shape(weight, &.{@intCast(dim)});
        defer cb.free(w);
        const ids = (try cb.fromInt32Shape(&positions, &.{@intCast(rows)})).?;
        defer cb.free(ids);
        for ([_]struct { start: u32, heads: u32, rotate: bool }{ .{ .start = 0, .heads = heads, .rotate = true }, .{ .start = heads * dim, .heads = kv, .rotate = true }, .{ .start = (heads + kv) * dim, .heads = kv, .rotate = false } }) |part| {
            const out = try embeddingHeadPrepareOp(cb.ptr, x, if (part.rotate) w else null, ids, .{ .source_rows = rows, .rows = rows, .source_heads = part.heads, .heads = part.heads, .dim = dim, .sequence = 8192, .stride = stride, .start = part.start, .rotate = @intFromBool(part.rotate), .gather = 2, .weighted = @intFromBool(part.rotate), .eps = 1e-6, .theta = if (dim == 512) 1e6 else 1e4, .scale = 1 });
            defer cb.free(out);
            const got = try cb.toFloat32(out, a);
            defer a.free(got);
            const expected = try a.alloc(f64, dim);
            defer a.free(expected);
            for (0..rows) |r| for (0..part.heads) |h| {
                const src = input[r * stride + part.start + h * dim ..][0..dim];
                const theta: f64 = if (dim == 512) 1e6 else 1e4;
                reference(src, if (part.rotate) weight else null, part.rotate, theta, @floatFromInt(positions[r]), 1, 1e-6, expected);
                const half = dim / 2;
                for (expected, got[(r * part.heads + h) * dim ..][0..dim], 0..) |e, g, c| {
                    // The kernel forms each angle in F32, as the model's own
                    // rotary does (an F32 inverse frequency times an F32
                    // position): powf (4 ulp, the CUDA math library's bound),
                    // the reciprocal and the product round it by up to 5 ulp,
                    // an error of radius * angle * 5 * 2^-24 at large
                    // positions (about 1.2e-3 for a unit pair at 4095 rad).
                    // The F64 oracle forms the
                    // angle exactly, so that rounding is allowed on top of
                    // the arithmetic tolerance.
                    const j = c % half;
                    const angle = if (part.rotate) @as(f64, @floatFromInt(positions[r])) / std.math.pow(f64, theta, @as(f64, @floatFromInt(2 * j)) / @as(f64, @floatFromInt(dim))) else 0;
                    const radius = @sqrt(expected[j] * expected[j] + expected[half + j] * expected[half + j]);
                    const rounding = radius * angle * 5.0 * std.math.pow(f64, 2, -24);
                    try std.testing.expectApproxEqAbs(e, @as(f64, g), 2e-4 * @max(1, @abs(e)) + rounding);
                }
            };
        }
    }
    // Segment means over uneven items, then truncation and L2.
    const width = 768;
    const offsets = [_]usize{ 0, 3, 4, 11 };
    const values = try a.alloc(f32, 11 * width);
    defer a.free(values);
    for (values) |*v| v.* = random.float(f32) - 0.5;
    const t = try cb.fromFloat32Shape(values, &.{ 11, width });
    defer cb.free(t);
    const means = (try maskedMeanSegmentsOp(cb.ptr, t, &offsets, width)).?;
    defer cb.free(means);
    const pooled = (try maskedMeanBatchOp(cb.ptr, means, null, 3, 1, width, 256, true)).?;
    defer cb.free(pooled);
    const got = try cb.toFloat32(pooled, a);
    defer a.free(got);
    for (0..3) |item| {
        var mean: [256]f64 = undefined;
        var norm: f64 = 0;
        for (0..256) |c| {
            var sum: f64 = 0;
            for (offsets[item]..offsets[item + 1]) |r| sum += values[r * width + c];
            mean[c] = sum / @as(f64, @floatFromInt(offsets[item + 1] - offsets[item]));
            norm += mean[c] * mean[c];
        }
        for (0..256) |c| try std.testing.expectApproxEqAbs(mean[c] / @sqrt(norm), @as(f64, got[item * 256 + c]), 1e-5);
    }
}
