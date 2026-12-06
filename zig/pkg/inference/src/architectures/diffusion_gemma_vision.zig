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

//! Gemma 4 axial vision attention in the DiffusionGemma source arithmetic mode.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const arithmetic = @import("diffusion_gemma_arithmetic.zig");
const CT = ops.CT;

fn publish(cb: *const ops.ComputeBackend, owned: CT) !CT {
    errdefer cb.free(owned);
    if (try cb.tryRoundOwnedBf16F32(owned)) return owned;
    const rounded = (try cb.tryRoundBf16F32(owned)) orelse return error.SourceArithmeticUnavailable;
    if (rounded == owned) return error.InvalidSourceArithmeticOwnership;
    cb.free(owned);
    return rounded;
}

/// The vision tower consumes the published BF16 norm in its rotary and
/// residual arithmetic. Metal's norm primitive returns an F32 tensor.
pub fn normalize(cb: *const ops.ComputeBackend, input: CT, weight: ?CT, width: usize, eps: f32) !CT {
    const normed = if (weight) |w| try arithmetic.rmsNorm(cb, input, w, width, eps) else (try arithmetic.rmsNormBare(cb, input, width, eps)) orelse return error.SourceArithmeticUnavailable;
    return if (cb.kind() == .metal) publish(cb, normed) else normed;
}

pub fn normalizeHeads(cb: *const ops.ComputeBackend, input: CT, weight: ?CT, rows: usize, heads: usize, dim: usize, eps: f32) !CT {
    const chunks = try cb.primReshape(input, &.{ @intCast(rows * heads), @intCast(dim) });
    defer cb.free(chunks);
    return normalize(cb, chunks, weight, dim, eps);
}

pub fn rotate(cb: *const ops.ComputeBackend, a: std.mem.Allocator, normed: CT, grid_x: usize, grid_y: usize, batch: usize, heads: usize, dim: usize, theta: f32) !CT {
    if (dim == 0 or dim % 4 != 0) return error.InvalidShape;
    const rows = batch * grid_x * grid_y;
    const quarter = dim / 4;
    // Each axis rotates two adjacent quarters of a head independently.
    const axes = try cb.primReshape(normed, &.{ @intCast(rows * heads * 2), @intCast(2 * quarter) });
    defer cb.free(axes);
    const lo = try cb.sliceLastDim(axes, 0, quarter);
    defer cb.free(lo);
    const hi = try cb.sliceLastDim(axes, quarter, 2 * quarter);
    defer cb.free(hi);
    const swapped = try cb.concat(hi, lo, rows * heads * 2, quarter, quarter);
    defer cb.free(swapped);
    const cos = try a.alloc(f32, rows * dim);
    defer a.free(cos);
    const sin = try a.alloc(f32, rows * dim);
    defer a.free(sin);
    const round = @import("antfly_tile").fexpr.roundBf16Value;
    for (0..quarter) |lane| {
        // The loaded BF16 vision tower keeps its registered frequencies in
        // BF16, then widens them for the position multiply and trigonometry.
        const inv = round(1 / std.math.pow(f32, theta, @as(f32, @floatFromInt(lane)) / @as(f32, @floatFromInt(quarter))));
        for (0..rows) |row| {
            for ([_]usize{ row % grid_x, (row / grid_x) % grid_y }, 0..) |position, axis| {
                const angle = @as(f32, @floatFromInt(position)) * inv;
                const base = row * dim + axis * 2 * quarter + lane;
                cos[base] = round(@cos(angle));
                cos[base + quarter] = cos[base];
                sin[base + quarter] = round(@sin(angle));
                sin[base] = -sin[base + quarter];
            }
        }
    }
    const shape = [_]i64{ @intCast(rows), @intCast(heads), @intCast(dim) };
    const coeff_shape = [_]i64{ @intCast(rows), @intCast(dim) };
    var parts: [2]CT = undefined;
    var initialized: usize = 0;
    defer for (parts[0..initialized]) |part| cb.free(part);
    for ([_][]const f32{ cos, sin }, [_]CT{ normed, swapped }) |table, values| {
        const coeff = try cb.fromFloat32Shape(table, &.{ @intCast(rows), @intCast(dim) });
        defer cb.free(coeff);
        const repeated = try cb.primBroadcastInDim(coeff, &shape, &.{ 0, 2 }, &coeff_shape);
        defer cb.free(repeated);
        const x = try cb.primReshape(values, &shape);
        defer cb.free(x);
        parts[initialized] = try publish(cb, try cb.multiply(x, repeated));
        initialized += 1;
    }
    return publish(cb, try cb.add(parts[0], parts[1]));
}

fn headMajor(cb: *const ops.ComputeBackend, input: CT, batch: usize, sequence: usize, heads: usize, dim: usize) !CT {
    const shape = [_]i64{ @intCast(batch), @intCast(sequence), @intCast(heads), @intCast(dim) };
    const separated = try cb.primReshape(input, &shape);
    defer cb.free(separated);
    const transposed = try cb.primTranspose(separated, &.{ 0, 2, 1, 3 }, &shape);
    defer cb.free(transposed);
    return cb.primReshape(transposed, &.{ @intCast(batch * heads * sequence), @intCast(dim) });
}

pub fn padRows(cb: *const ops.ComputeBackend, a: std.mem.Allocator, input: CT, batch: usize, sequence: usize, physical: usize, width: usize) !CT {
    if (physical < sequence) return error.InvalidShape;
    const plane = try cb.trainingZeroF32(batch * physical * width, &.{ @intCast(batch * physical), @intCast(width) });
    errdefer cb.free(plane);
    for (0..batch) |index| {
        if (!try cb.copyRows2D(a, plane, index * physical, input, index * sequence, sequence, width)) return error.SourceArithmeticUnavailable;
    }
    return plane;
}

fn paddedHeads(cb: *const ops.ComputeBackend, a: std.mem.Allocator, input: CT, batch: usize, sequence: usize, physical: usize, heads: usize, dim: usize) !CT {
    const padded = if (physical != sequence) try padRows(cb, a, input, batch, sequence, physical, heads * dim) else null;
    defer if (padded) |t| cb.free(t);
    const rows = try headMajor(cb, padded orelse input, batch, physical, heads, dim);
    defer cb.free(rows);
    return cb.primReshape(rows, &.{ @intCast(batch * heads), @intCast(physical), @intCast(dim) });
}

fn keyPadding(cb: *const ops.ComputeBackend, a: std.mem.Allocator, sequence: usize, physical: usize) !?CT {
    if (sequence == physical) return null;
    const bias = try a.alloc(f32, physical);
    defer a.free(bias);
    @memset(bias[0..sequence], 0);
    @memset(bias[sequence..], -std.math.inf(f32));
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(bias, &.{@intCast(physical)}));
}

fn scoreProbabilities(cb: *const ops.ComputeBackend, q: CT, k: CT, padding: ?CT, rows: usize, physical: usize) !CT {
    if (comptime !@import("build_options").enable_cuda) return error.SourceArithmeticUnavailable;
    const normalized = block: {
        var scores = (try cb.tryBf16SourceOperation(&.{ .batched_matmul = .{ .lhs = q, .rhs = k, .transpose_rhs = true } })) orelse return error.SourceArithmeticUnavailable;
        errdefer cb.free(scores);
        if (padding) |bias| scores = (try cb.addBiasRowsConsume(scores, bias, rows, physical)) orelse return error.SourceArithmeticUnavailable;
        try @import("../ops/cuda/cuda_compute.zig").sourceRowSoftmaxInPlace(cb, scores, physical);
        break :block scores;
    };
    return publish(cb, normalized);
}

pub fn attend(cb: *const ops.ComputeBackend, a: std.mem.Allocator, query: CT, key: CT, value: CT, batch: usize, sequence: usize, physical: usize, heads: usize, dim: usize) !CT {
    if (physical < sequence) return error.InvalidShape;
    // Both physical axes and the full head batch select the source BF16 GEMM
    // schedule. Changing only the last query tile can first diverge in layer 12.
    const mps = @import("diffusion_gemma_mps_reference.zig");
    // MPS score and value products can use compact rows. The softmax
    // reduction must retain the reference key width for source arithmetic.
    const metal_source = cb.kind() == .metal and mps.active();
    const physical_mps = metal_source and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_PADDED_VISION_ATTENTION");
    const extent = if (metal_source) sequence else physical;
    const operand_shape = [3]i64{ @intCast(batch * heads), @intCast(extent), @intCast(dim) };
    const q = try paddedHeads(cb, a, query, batch, sequence, extent, heads, dim);
    defer cb.free(q);
    const k = try paddedHeads(cb, a, key, batch, sequence, extent, heads, dim);
    defer cb.free(k);
    const v = try paddedHeads(cb, a, value, batch, sequence, extent, heads, dim);
    defer cb.free(v);
    const mask = if (metal_source) null else try keyPadding(cb, a, sequence, extent);
    defer if (mask) |t| cb.free(t);
    try cb.checkExecutionControl();
    const probs = if (metal_source) probabilities: {
        const scores = try mps.attentionDot(cb, q, k, operand_shape, operand_shape, false);
        defer cb.free(scores);
        break :probabilities try mps.softmaxPaddedWidth(cb, scores, extent, operand_shape[0], operand_shape[1], if (physical_mps) physical else extent);
    } else try scoreProbabilities(cb, q, k, mask, batch * heads * extent, extent);
    defer cb.free(probs);
    const mixed = if (metal_source) try mps.attentionDot(cb, probs, v, .{ operand_shape[0], operand_shape[1], operand_shape[1] }, operand_shape, true) else (try cb.tryBf16SourceOperation(&.{ .batched_matmul = .{ .lhs = probs, .rhs = v, .transpose_rhs = false } })) orelse return error.SourceArithmeticUnavailable;
    defer cb.free(mixed);
    const shape = [_]i64{ @intCast(batch), @intCast(heads), @intCast(extent), @intCast(dim) };
    const separated = try cb.primReshape(mixed, &shape);
    defer cb.free(separated);
    const transposed = try cb.primTranspose(separated, &.{ 0, 2, 1, 3 }, &shape);
    defer cb.free(transposed);
    const rows = try cb.primReshape(transposed, &.{ @intCast(batch * extent), @intCast(heads * dim) });
    if (sequence == extent) return rows;
    defer cb.free(rows);
    const result = (try cb.allocUninitF32Shape(&.{ @intCast(batch * sequence), @intCast(heads * dim) })) orelse return error.SourceArithmeticUnavailable;
    errdefer cb.free(result);
    for (0..batch) |b| if (!try cb.copyRows2D(a, result, b * sequence, rows, b * extent, sequence, heads * dim)) return error.SourceArithmeticUnavailable;
    return result;
}
