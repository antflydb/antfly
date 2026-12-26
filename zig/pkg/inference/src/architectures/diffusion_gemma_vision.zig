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

pub const AxialRotaryTables = struct {
    coefficients: [2]CT,
    patches: usize,
    dim: usize,
    /// The coefficients broadcast over batch and heads, built by the first
    /// rotation and reused by every query and key rotation of the tower:
    /// each layer otherwise rebuilt the same two planes twice.
    /// `ANTFLY_DIFFUSIONGEMMA_VISION_ROTARY_REUSE=0` rebuilds them per call.
    repeated: [2]?CT = .{ null, null },
    repeated_batch: usize = 0,
    repeated_heads: usize = 0,

    pub fn init(cb: *const ops.ComputeBackend, a: std.mem.Allocator, grid_x: usize, grid_y: usize, dim: usize, theta: f32) !AxialRotaryTables {
        if (grid_x == 0 or grid_y == 0 or dim == 0 or dim % 4 != 0) return error.InvalidShape;
        const patches = try std.math.mul(usize, grid_x, grid_y);
        const quarter = dim / 4;
        // Horizontal and vertical coordinates use the same frequency schedule.
        // Compute each coordinate once. All frames share the resulting patch grid.
        const axis_width = 2 * quarter;
        const extent = @max(grid_x, grid_y);
        const axis_count = try std.math.mul(usize, extent, axis_width);
        const axis_cos = try a.alloc(f32, axis_count);
        defer a.free(axis_cos);
        const axis_sin = try a.alloc(f32, axis_count);
        defer a.free(axis_sin);
        const round = @import("antfly_tile").fexpr.roundBf16Value;
        for (0..quarter) |lane| {
            const inv = round(1 / std.math.pow(f32, theta, @as(f32, @floatFromInt(lane)) / @as(f32, @floatFromInt(quarter))));
            for (0..extent) |position| {
                const angle = @as(f32, @floatFromInt(position)) * inv;
                const base = position * axis_width + lane;
                axis_cos[base] = round(@cos(angle));
                axis_cos[base + quarter] = axis_cos[base];
                axis_sin[base + quarter] = round(@sin(angle));
                axis_sin[base] = -axis_sin[base + quarter];
            }
        }
        const table = try a.alloc(f32, try std.math.mul(usize, patches, dim));
        defer a.free(table);
        var coefficients: [2]CT = undefined;
        var count: usize = 0;
        errdefer for (coefficients[0..count]) |coeff| cb.free(coeff);
        for ([_][]const f32{ axis_cos, axis_sin }) |axis| {
            for (0..grid_y) |y| {
                for (0..grid_x) |x| {
                    const dst = table[(y * grid_x + x) * dim ..][0..dim];
                    @memcpy(dst[0..axis_width], axis[x * axis_width ..][0..axis_width]);
                    @memcpy(dst[axis_width..], axis[y * axis_width ..][0..axis_width]);
                }
            }
            const coeff = try cb.fromFloat32Shape(table, &.{ @intCast(patches), @intCast(dim) });
            coefficients[count] = try cb.ensureDeviceResidentOwned(coeff);
            count += 1;
        }
        return .{ .coefficients = coefficients, .patches = patches, .dim = dim };
    }

    pub fn deinit(self: *AxialRotaryTables, cb: *const ops.ComputeBackend) void {
        self.releaseRepeated(cb);
        for (self.coefficients) |coeff| cb.free(coeff);
    }

    fn releaseRepeated(self: *AxialRotaryTables, cb: *const ops.ComputeBackend) void {
        for (&self.repeated) |*plane| if (plane.*) |value| {
            cb.free(value);
            plane.* = null;
        };
    }

    /// The broadcast coefficient plane `index` for `batch` x `heads`, owned by
    /// the caller when `owned` is set.
    fn repeatedPlane(self: *AxialRotaryTables, cb: *const ops.ComputeBackend, index: usize, batch: usize, heads: usize, owned: *bool) !CT {
        const shape = [_]i64{ @intCast(batch), @intCast(self.patches), @intCast(heads), @intCast(self.dim) };
        const coeff_shape = [_]i64{ @intCast(self.patches), @intCast(self.dim) };
        const reuse = @import("antfly_platform").env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_VISION_ROTARY_REUSE", true);
        if (!reuse) {
            owned.* = true;
            return cb.primBroadcastInDim(self.coefficients[index], &shape, &.{ 1, 3 }, &coeff_shape);
        }
        owned.* = false;
        if (self.repeated_batch != batch or self.repeated_heads != heads) {
            self.releaseRepeated(cb);
            self.repeated_batch = batch;
            self.repeated_heads = heads;
        }
        if (self.repeated[index]) |plane| return plane;
        const plane = try cb.primBroadcastInDim(self.coefficients[index], &shape, &.{ 1, 3 }, &coeff_shape);
        self.repeated[index] = plane;
        return plane;
    }

    pub fn rotate(self: *AxialRotaryTables, cb: *const ops.ComputeBackend, normed: CT, batch: usize, heads: usize) !CT {
        const dim = self.dim;
        const quarter = dim / 4;
        const rows = try std.math.mul(usize, batch, self.patches);
        // Each axis rotates two adjacent quarters of a head independently.
        const axes = try cb.primReshape(normed, &.{ @intCast(rows * heads * 2), @intCast(2 * quarter) });
        defer cb.free(axes);
        const lo = try cb.sliceLastDim(axes, 0, quarter);
        defer cb.free(lo);
        const hi = try cb.sliceLastDim(axes, quarter, 2 * quarter);
        defer cb.free(hi);
        const swapped = try cb.concat(hi, lo, rows * heads * 2, quarter, quarter);
        defer cb.free(swapped);
        const shape = [_]i64{ @intCast(batch), @intCast(self.patches), @intCast(heads), @intCast(dim) };
        var parts: [2]CT = undefined;
        var initialized: usize = 0;
        defer for (parts[0..initialized]) |part| cb.free(part);
        for ([_]CT{ normed, swapped }, 0..) |values, index| {
            var owned = false;
            const repeated = try self.repeatedPlane(cb, index, batch, heads, &owned);
            defer if (owned) cb.free(repeated);
            const x = try cb.primReshape(values, &shape);
            defer cb.free(x);
            parts[initialized] = try publish(cb, try cb.multiply(x, repeated));
            initialized += 1;
        }
        const mixed = try publish(cb, try cb.add(parts[0], parts[1]));
        defer cb.free(mixed);
        return cb.primReshape(mixed, &.{ @intCast(rows), @intCast(heads), @intCast(dim) });
    }
};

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

/// The probability planes of the source attention. Every path below gives the
/// same bits (checked word for word on the invoice and a four-frame clip,
/// which also match Transformers CUDA eager); the defaults avoid the F32
/// score plane: the score GEMM publishes BF16 and one 1,024-thread row
/// softmax over the valid key prefix writes BF16 probabilities in place.
/// Without that kernel (widths up to 512 or over 3,072) the F32 plane takes
/// the masked softmax and one direct BF16 pack. Each switch `=0` restores the
/// earlier step: `..._COMPACT_VISION_SCORES` (BF16 scores),
/// `..._MASKED_VISION_SOFTMAX` (padding bias rows), `..._PACKED_VISION_SOFTMAX`
/// (round, then pack in the value GEMM).
fn scoreProbabilities(cb: *const ops.ComputeBackend, a: std.mem.Allocator, q: CT, k: CT, sequence: usize, rows: usize, physical: usize) !CT {
    if (comptime !@import("build_options").enable_cuda) return error.SourceArithmeticUnavailable;
    const env = @import("antfly_platform").env;
    if (env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_COMPACT_VISION_SCORES", true)) {
        if (try @import("../ops/cuda/cuda_compute.zig").tryCompactAttentionProbabilities(cb, q, k, sequence, physical)) |probabilities| {
            if (@import("antfly_platform").env.getenvBool("ANTFLY_GEMMA4_VISION_PROFILE"))
                std.log.info("compact BF16 vision scores rows={d} width={d} valid={d}", .{ rows, physical, sequence });
            return probabilities;
        }
    }
    const normalized = block: {
        var scores = (try cb.tryBf16SourceOperation(&.{ .batched_matmul = .{ .lhs = q, .rhs = k, .transpose_rhs = true } })) orelse return error.SourceArithmeticUnavailable;
        errdefer cb.free(scores);
        const cuda = @import("../ops/cuda/cuda_compute.zig");
        const masked = sequence < physical and env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_MASKED_VISION_SOFTMAX", true);
        if (masked and physical > 1024 and physical <= 3072 and rows / physical <= 65535) {
            try cuda.sourceMaskedSquareSoftmaxInPlace(cb, scores, sequence, physical);
        } else {
            const filled = masked and try cuda.tryFillSourceScorePadding(cb, scores, sequence, physical);
            const padding = if (filled) null else try keyPadding(cb, a, sequence, physical);
            if (padding) |bias| {
                defer cb.free(bias);
                scores = (try cb.addBiasRowsConsume(scores, bias, rows, physical)) orelse return error.SourceArithmeticUnavailable;
            }
            try cuda.sourceRowSoftmaxInPlace(cb, scores, physical);
        }
        break :block scores;
    };
    if (env.getenvBoolDefault("ANTFLY_DIFFUSIONGEMMA_CUDA_PACKED_VISION_SOFTMAX", true)) {
        defer cb.free(normalized);
        return @import("../ops/cuda/cuda_compute.zig").packSourceBf16(cb, normalized);
    }
    // The value GEMM packs its F32 left operand to BF16 before multiplication.
    if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_DEFER_VISION_PROBABILITY_ROUND")) return normalized;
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
    const physical_mps = metal_source and mps.qualifiedOption("ANTFLY_DIFFUSIONGEMMA_METAL_PADDED_VISION_ATTENTION");
    const extent = if (metal_source) sequence else physical;
    const operand_shape = [3]i64{ @intCast(batch * heads), @intCast(extent), @intCast(dim) };
    const q = try paddedHeads(cb, a, query, batch, sequence, extent, heads, dim);
    defer cb.free(q);
    const k = try paddedHeads(cb, a, key, batch, sequence, extent, heads, dim);
    defer cb.free(k);
    const v = try paddedHeads(cb, a, value, batch, sequence, extent, heads, dim);
    defer cb.free(v);
    try cb.checkExecutionControl();
    const probs = if (metal_source) probabilities: {
        const scores = try mps.attentionDot(cb, q, k, operand_shape, operand_shape, false);
        defer cb.free(scores);
        break :probabilities try mps.softmaxPaddedWidth(cb, scores, extent, operand_shape[0], operand_shape[1], if (physical_mps) physical else extent);
    } else try scoreProbabilities(cb, a, q, k, sequence, batch * heads * extent, extent);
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
