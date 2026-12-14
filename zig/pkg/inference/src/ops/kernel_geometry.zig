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

/// Semantic slots within a decoder's physical layer workspace. Providers
/// and callers use the same roles when reserving and binding each plane.
pub const DecoderWorkspace = struct {
    pub const AttentionProjection = enum { query, key, value };
    pub const RecurrentProjection = enum { mixed, gate, beta, decay };
    pub const NormWeight = enum { hidden, query, key };
};

/// Row capacity of the CUDA paged decoder packet ABI. Task partitioning,
/// packet scratch and descriptor arrays must agree on this limit.
pub const cuda_paged_decode_packet_rows = 64;

/// Physical dense-attention storage shared by CPU, Metal and CUDA adapters.
/// The values preserve the native Metal ABI. Unrecognized shapes remain an
/// explicit compatibility decision of the caller, rather than a model hint.
pub const DenseAttentionLayout = enum(u32) {
    head_major = 0,
    token_major = 1,

    pub fn fromShape(comptime Int: type, shape: []const Int, batch: usize, sequence: usize, heads: usize, dim: usize) ?DenseAttentionLayout {
        if (batch == 0 or sequence == 0 or heads == 0 or dim == 0) return null;
        const tokens = std.math.mul(usize, batch, sequence) catch return null;
        const hidden = std.math.mul(usize, heads, dim) catch return null;
        const batch_heads = std.math.mul(usize, batch, heads) catch return null;
        const b = std.math.cast(Int, batch) orelse return null;
        const n = std.math.cast(Int, sequence) orelse return null;
        const h = std.math.cast(Int, heads) orelse return null;
        const d = std.math.cast(Int, dim) orelse return null;
        if (shape.len == 2) {
            const rows = std.math.cast(Int, tokens) orelse return null;
            const width = std.math.cast(Int, hidden) orelse return null;
            if (shape[0] == rows and shape[1] == width) return .token_major;
        } else if (shape.len == 3) {
            const bh = std.math.cast(Int, batch_heads) orelse return null;
            if (shape[0] == bh and shape[1] == n and shape[2] == d) return .head_major;
        } else if (shape.len == 4) {
            if (shape[0] == b and shape[1] == h and shape[2] == n and shape[3] == d) return .head_major;
        }
        return null;
    }
};

test "dense attention physical layouts preserve integer widths and reject overflow" {
    const L = DenseAttentionLayout;
    try std.testing.expectEqual(L.token_major, L.fromShape(i64, &.{ 6, 14 }, 2, 3, 2, 7).?);
    try std.testing.expectEqual(L.head_major, L.fromShape(i32, &.{ 4, 3, 7 }, 2, 3, 2, 7).?);
    try std.testing.expectEqual(L.head_major, L.fromShape(i64, &.{ 2, 2, 3, 7 }, 2, 3, 2, 7).?);
    try std.testing.expect(L.fromShape(i32, &.{ 6, 15 }, 2, 3, 2, 7) == null);
    try std.testing.expect(L.fromShape(i32, &.{ 6, 14 }, 0, 3, 2, 7) == null);
    try std.testing.expect(L.fromShape(i32, &.{ 6, 14 }, std.math.maxInt(usize), 3, 2, 7) == null);
}

pub const BatchedDotGeneralPlan = struct {
    batch_count: usize,
    m: usize,
    n: usize,
    k: usize,
    lhs_contract_last: bool,
    rhs_contract_last: bool,
};

pub fn planBatchedDotGeneral(
    lhs_shape: []const i64,
    rhs_shape: []const i64,
    lhs_contracting: []const u8,
    rhs_contracting: []const u8,
    lhs_batch: []const u8,
    rhs_batch: []const u8,
) !BatchedDotGeneralPlan {
    if (lhs_contracting.len != 1 or rhs_contracting.len != 1) return error.UnsupportedShape;
    if (lhs_batch.len == 0 or lhs_batch.len != rhs_batch.len) return error.UnsupportedShape;
    if (lhs_shape.len != rhs_shape.len or lhs_shape.len != lhs_batch.len + 2 or lhs_shape.len > 8) {
        return error.UnsupportedShape;
    }

    const rank = lhs_shape.len;
    const matrix_axis0 = rank - 2;
    const matrix_axis1 = rank - 1;
    const lhs_contract_axis: usize = lhs_contracting[0];
    const rhs_contract_axis: usize = rhs_contracting[0];
    if ((lhs_contract_axis != matrix_axis0 and lhs_contract_axis != matrix_axis1) or
        (rhs_contract_axis != matrix_axis0 and rhs_contract_axis != matrix_axis1))
    {
        return error.UnsupportedShape;
    }
    const lhs_free_axis = if (lhs_contract_axis == matrix_axis0) matrix_axis1 else matrix_axis0;
    const rhs_free_axis = if (rhs_contract_axis == matrix_axis0) matrix_axis1 else matrix_axis0;

    var batch_count: usize = 1;
    for (lhs_batch, 0..) |lhs_axis, idx| {
        const rhs_axis = rhs_batch[idx];
        if (lhs_axis != idx or rhs_axis != idx) return error.UnsupportedShape;
        const batch_dim = lhs_shape[idx];
        if (batch_dim <= 0 or rhs_shape[idx] != batch_dim) return error.InvalidShape;
        batch_count = try std.math.mul(usize, batch_count, @intCast(batch_dim));
    }

    const m_i64 = lhs_shape[lhs_free_axis];
    const k_i64 = lhs_shape[lhs_contract_axis];
    const rhs_k_i64 = rhs_shape[rhs_contract_axis];
    const n_i64 = rhs_shape[rhs_free_axis];
    if (m_i64 <= 0 or k_i64 <= 0 or n_i64 <= 0 or rhs_k_i64 != k_i64) return error.InvalidShape;
    return .{
        .batch_count = batch_count,
        .m = @intCast(m_i64),
        .n = @intCast(n_i64),
        .k = @intCast(k_i64),
        .lhs_contract_last = lhs_contract_axis == matrix_axis1,
        .rhs_contract_last = rhs_contract_axis == matrix_axis1,
    };
}

pub const ReductionMode = enum(u32) { sum = 0, max = 1, mean = 2 };
/// Canonical keep-dimensions geometry shared by validation and launchers.
/// Duplicate axes are a set, consistently across CPU and accelerator targets.
pub const ReductionGeometry = struct {
    dims: [8]u32 = @splat(1),
    output_dims: [8]i64 = @splat(1),
    rank: u8,
    mask: u32 = 0,
    input_count: usize = 1,
    output_count: usize = 1,
    reduce_count: usize = 1,
    pub fn init(shape: []const i64, axes: []const u8) !ReductionGeometry {
        if (shape.len > 8) return error.InvalidShape;
        var result = ReductionGeometry{ .rank = @intCast(shape.len) };
        for (shape, 0..) |dim, i| {
            if (dim <= 0 or dim > std.math.maxInt(i32)) return error.InvalidShape;
            result.dims[i] = @intCast(dim);
            result.input_count = try std.math.mul(usize, result.input_count, @intCast(dim));
        }
        for (axes) |axis| {
            if (axis >= shape.len) return error.InvalidShape;
            result.mask |= @as(u32, 1) << @intCast(axis);
        }
        for (shape, 0..) |dim, i| {
            if (result.reduced(i)) {
                result.reduce_count = try std.math.mul(usize, result.reduce_count, @intCast(dim));
            } else {
                result.output_dims[i] = dim;
                result.output_count = try std.math.mul(usize, result.output_count, @intCast(dim));
            }
        }
        return result;
    }
    pub fn reduced(self: ReductionGeometry, axis: usize) bool {
        return (self.mask & (@as(u32, 1) << @intCast(axis))) != 0;
    }
};

/// Exact single-axis address mapping for a keep-dimensions reduction. The
/// same descriptor drives eager and assigned-storage execution on Metal.
pub const ReductionAxis = struct {
    out_strides: [8]u32 = @splat(0),
    input_strides_for_out: [8]u32 = @splat(0),
    axis: u8,
    reduce_stride: u32 = 0,

    pub fn init(geometry: ReductionGeometry) !ReductionAxis {
        if (geometry.rank == 0 or geometry.rank > 8 or @popCount(geometry.mask) != 1 or geometry.mask >> @intCast(geometry.rank) != 0) return error.InvalidShape;
        var result = ReductionAxis{ .axis = @intCast(@ctz(geometry.mask)) };
        var input_stride: u32 = 1;
        var output_stride: u32 = 1;
        var axis: usize = geometry.rank;
        while (axis > 0) {
            axis -= 1;
            const dim = geometry.dims[axis];
            if (dim == 0) return error.InvalidShape;
            result.out_strides[axis] = output_stride;
            if (axis == result.axis) {
                result.reduce_stride = input_stride;
            } else {
                result.input_strides_for_out[axis] = input_stride;
                output_stride = try std.math.mul(u32, output_stride, dim);
            }
            input_stride = try std.math.mul(u32, input_stride, dim);
        }
        if (input_stride != geometry.input_count or output_stride != geometry.output_count or geometry.reduce_count != geometry.dims[result.axis]) return error.InvalidShape;
        return result;
    }
};

/// Dense rank-two or leading-batch matrix contraction. Target kernels choose
/// their own precision, tiling and GEMM implementations from this geometry.
pub fn planDenseDotGeneral(lhs: []const i64, rhs: []const i64, lc: []const u8, rc: []const u8, lb: []const u8, rb: []const u8) !BatchedDotGeneralPlan {
    if (lb.len != 0 or rb.len != 0) return planBatchedDotGeneral(lhs, rhs, lc, rc, lb, rb);
    if (lhs.len != 2 or rhs.len != 2 or lc.len != 1 or rc.len != 1 or lc[0] > 1 or rc[0] > 1) return error.UnsupportedShape;
    for (lhs) |dim| if (dim <= 0) return error.InvalidShape;
    for (rhs) |dim| if (dim <= 0) return error.InvalidShape;
    if (lhs[lc[0]] != rhs[rc[0]]) return error.InvalidShape;
    return .{ .batch_count = 1, .m = @intCast(lhs[1 - lc[0]]), .n = @intCast(rhs[1 - rc[0]]), .k = @intCast(lhs[lc[0]]), .lhs_contract_last = lc[0] == 1, .rhs_contract_last = rc[0] == 1 };
}

/// Dense row geometry; empty row sets are legal, zero width is not.
pub const DenseRows = struct {
    rows: usize,
    width: usize,
    pub inline fn init(elements: usize, width: usize) error{InvalidShape}!DenseRows {
        if (width == 0 or elements % width != 0) return error.InvalidShape;
        return .{ .rows = elements / width, .width = width };
    }
};

/// Local relative attention retains different dot/softmax association profiles.
/// Neither profile narrows F32 logits or probabilities to BF16.
pub const LocalRelativeAttentionArithmetic = enum { combined_f32, independent_f32 };
/// Numerical value publication while physical storage remains F32.
pub const F32ValuePublication = enum { f32, bf16_values_f32 };

/// These are different numerical reduction orders, not interchangeable launch
/// tuning. The four-lane program groups rows before reducing each row's four
/// independent contiguous accumulators.
pub const RmsReductionSchedule = enum { warp_block_256, contiguous_four_lane, source_contiguous };

pub const RmsReductionLaunch = struct {
    grid: [3]u32,
    block: [3]u32,

    /// Physical rows bound storage and the grid. Reference rows select the
    /// arithmetic grouping of the original tensor, including its own padding.
    pub fn init(schedule: RmsReductionSchedule, physical_rows: u32, reference_rows: u32, width: u32) !RmsReductionLaunch {
        if (physical_rows == 0 or reference_rows == 0 or width == 0 or
            (schedule != .source_contiguous and reference_rows > physical_rows)) return error.InvalidShape;
        if (schedule == .warp_block_256) return .{ .grid = .{ physical_rows, 1, 1 }, .block = .{ 256, 1, 1 } };
        if (schedule == .source_contiguous) {
            // Contiguous source means use vector4 input loads from width128,
            // scalar loads below it, and power-of-two block-x reductions.
            // Admit only independently compared widths, not arbitrary shapes.
            switch (width) {
                64, 72, 256, 512, 768, 1024, 1152, 1536, 2816 => {},
                else => return error.UnsupportedShape,
            }
            const source_height = std.math.floorPowerOfTwo(u32, @min(reference_rows, 16));
            const columns = if (width >= 128) width / 4 else width;
            const lanes = @min(std.math.floorPowerOfTwo(u32, columns), 512 / source_height);
            // Rows have independent statistics. Retain the source's block-x
            // association while omitting its unneeded padded rows/warps.
            const height = std.math.floorPowerOfTwo(u32, @min(physical_rows, source_height));
            return .{ .grid = .{ physical_rows / height + @intFromBool(physical_rows % height != 0), 1, 1 }, .block = .{ lanes, height, 1 } };
        }
        // The retained program has unsegmented warp shuffles and 512 shared
        // lanes. Only these independently qualified widths guarantee a whole
        // warp per row and a power-of-two x dimension for every row grouping.
        if (width != 256 and width != 512) return error.UnsupportedShape;
        const height: u32 = std.math.floorPowerOfTwo(u32, @min(reference_rows, 16));
        const lanes: u32 = @min(width / 4, 512 / height);
        // Quotient/remainder avoids overflowing physical_rows + height - 1.
        const blocks: u32 = physical_rows / height + @intFromBool(physical_rows % height != 0);
        return .{ .grid = .{ blocks, 1, 1 }, .block = .{ lanes, height, 1 } };
    }
};

test "RMS launch keeps source row grouping independent of padded storage" {
    const one = try RmsReductionLaunch.init(.contiguous_four_lane, 16, 1, 512);
    try std.testing.expectEqual([3]u32{ 16, 1, 1 }, one.grid);
    try std.testing.expectEqual([3]u32{ 128, 1, 1 }, one.block);
    const three = try RmsReductionLaunch.init(.contiguous_four_lane, 16, 3, 512);
    try std.testing.expectEqual([3]u32{ 8, 1, 1 }, three.grid);
    try std.testing.expectEqual([3]u32{ 128, 2, 1 }, three.block);
    const padded = try RmsReductionLaunch.init(.contiguous_four_lane, 192, 3, 512);
    try std.testing.expectEqual(three.block, padded.block);
    try std.testing.expectEqual([3]u32{ 96, 1, 1 }, padded.grid);
    const sixteen = try RmsReductionLaunch.init(.contiguous_four_lane, 16, 16, 512);
    try std.testing.expectEqual([3]u32{ 32, 16, 1 }, sixteen.block);
    try std.testing.expect(!std.meta.eql(three.block, sixteen.block));
    const legacy = try RmsReductionLaunch.init(.warp_block_256, 177, 3, 769);
    try std.testing.expectEqual([3]u32{ 177, 1, 1 }, legacy.grid);
    try std.testing.expectEqual([3]u32{ 256, 1, 1 }, legacy.block);
}

test "RMS launch bounds retained four-lane storage and rejects unqualified widths" {
    for ([_]u32{ 1, 2, 3, 7, 15, 16, 17, 177, 8192, std.math.maxInt(u32) }) |rows| {
        for ([_]u32{ 256, 512 }) |width| {
            const plan = try RmsReductionLaunch.init(.contiguous_four_lane, rows, rows, width);
            try std.testing.expect(plan.block[0] >= 32 and std.math.isPowerOfTwo(plan.block[0]));
            try std.testing.expect(plan.block[1] <= 16 and std.math.isPowerOfTwo(plan.block[1]));
            try std.testing.expect(plan.block[0] * plan.block[1] <= 512);
            const covered = @as(u64, plan.grid[0]) * plan.block[1];
            try std.testing.expect(covered >= rows and covered - rows < plan.block[1]);
        }
    }
    for ([_]u32{ 1, 32, 64, 128, 768, 1536 }) |width|
        try std.testing.expectError(error.UnsupportedShape, RmsReductionLaunch.init(.contiguous_four_lane, 16, 16, width));
    try std.testing.expectError(error.InvalidShape, RmsReductionLaunch.init(.contiguous_four_lane, 0, 0, 512));
    try std.testing.expectError(error.InvalidShape, RmsReductionLaunch.init(.contiguous_four_lane, 16, 0, 512));
    try std.testing.expectError(error.InvalidShape, RmsReductionLaunch.init(.contiguous_four_lane, 16, 17, 512));
    try std.testing.expectError(error.InvalidShape, RmsReductionLaunch.init(.warp_block_256, 16, 16, 0));
}

test "source RMS launch distinguishes scalar input from vector4 and rounds block width down" {
    const scalar = try RmsReductionLaunch.init(.source_contiguous, 16, 1, 64);
    try std.testing.expectEqual([3]u32{ 64, 1, 1 }, scalar.block);
    const vector = try RmsReductionLaunch.init(.source_contiguous, 16, 1, 768);
    try std.testing.expectEqual([3]u32{ 128, 1, 1 }, vector.block);
    const source_padded = try RmsReductionLaunch.init(.source_contiguous, 9, 2520, 768);
    try std.testing.expectEqual([3]u32{ 32, 8, 1 }, source_padded.block);
    try std.testing.expectEqual([3]u32{ 2, 1, 1 }, source_padded.grid);
    const single_source_padded = try RmsReductionLaunch.init(.source_contiguous, 1, 2520, 64);
    try std.testing.expectEqual([3]u32{ 32, 1, 1 }, single_source_padded.block);
    for ([_]u32{ 64, 72, 256, 512, 768, 1024, 1152, 1536, 2816 }) |width| {
        const padded = try RmsReductionLaunch.init(.source_contiguous, 192, 145, width);
        const original = try RmsReductionLaunch.init(.source_contiguous, 145, 145, width);
        try std.testing.expectEqual(original.block, padded.block);
        try std.testing.expect(padded.block[0] >= 32 and std.math.isPowerOfTwo(padded.block[0]));
        try std.testing.expect(padded.block[0] * padded.block[1] <= 512);
        try std.testing.expect(padded.grid[0] * padded.block[1] >= 192);
    }
    try std.testing.expectError(error.UnsupportedShape, RmsReductionLaunch.init(.source_contiguous, 16, 16, 128));
    try std.testing.expectError(error.UnsupportedShape, RmsReductionLaunch.init(.contiguous_four_lane, 16, 16, 768));
}

/// Source eager-storage boundaries for RGB rescale then affine patch input.
/// Physical output remains F32; the typed BF16 source stores are explicit.
pub const PixelScaleStorage = enum(u32) {
    f32 = 0,
    bf16 = 1,

    pub fn scale(self: PixelScaleStorage, normalized: f32) f32 {
        if (self == .f32) return 2.0 * (normalized - 0.5);
        const stored = roundFinite(normalized);
        const centered = roundFinite(stored - 0.5);
        return roundFinite(2.0 * centered);
    }

    fn roundFinite(value: f32) f32 {
        // Image producers supply finite RGB rescale/affine values in [-1,1].
        const bits: u32 = @bitCast(value);
        const rounded = (bits + 0x7fff + ((bits >> 16) & 1)) & 0xffff0000;
        return @bitCast(rounded);
    }
};

test "typed pixel source storage retains eager scalar nodes" {
    try std.testing.expectEqual(@as(f32, -1), PixelScaleStorage.bf16.scale(0));
    try std.testing.expectEqual(@as(f32, 1), PixelScaleStorage.bf16.scale(1));
    try std.testing.expectEqual(@as(f32, -0.49609375), PixelScaleStorage.bf16.scale(@as(f32, 64) / 255));
    try std.testing.expect(PixelScaleStorage.f32.scale(@as(f32, 64) / 255) != PixelScaleStorage.bf16.scale(@as(f32, 64) / 255));
}

/// One admitted source patch-projection cohort. This cap is independent of
/// pooled text-encoder token rows and shared by producer and phase planner.
pub const SourcePatchProjectionLimits = struct {
    pub const max_rows: usize = 8 * 3136;
    pub const max_width: usize = 768;
    pub const max_columns: usize = 768;

    pub fn validate(rows: usize, width: usize, columns: usize) error{InvalidShape}!void {
        if (rows == 0 or rows > max_rows or width == 0 or width > max_width or columns == 0 or columns > max_columns) return error.InvalidShape;
    }
};

test "source patch cohort bounds are independent of pooled token geometry" {
    try SourcePatchProjectionLimits.validate(8 * 3136, 768, 768);
    try SourcePatchProjectionLimits.validate(1, 2, 2);
    try std.testing.expectError(error.InvalidShape, SourcePatchProjectionLimits.validate(8 * 3136 + 1, 768, 768));
    try std.testing.expectError(error.InvalidShape, SourcePatchProjectionLimits.validate(1, 769, 768));
    try std.testing.expectError(error.InvalidShape, SourcePatchProjectionLimits.validate(1, 768, 769));
    try std.testing.expectError(error.InvalidShape, SourcePatchProjectionLimits.validate(0, 768, 768));
}

/// Host rotary storage policy, independent of model names. Wire value 1
/// remains the historical C++ partial-product helper used by optional fused
/// kernels; the ordinary launcher selects F32 or complete BF16 source nodes.
pub const RotaryProducts = enum(u32) { f32 = 0, bf16_source = 2 };

/// Validate element regions before any copy or device submission. Keep the
/// original product-check order so callers can preserve their error mapping.
pub const RowCopy = struct {
    destination: usize,
    source: usize,
    elements: usize,
    pub inline fn init(dst_elements: usize, src_elements: usize, dst_row: usize, src_row: usize, rows: usize, cols: usize) !RowCopy {
        const dst = try std.math.mul(usize, dst_row, cols);
        const src = try std.math.mul(usize, src_row, cols);
        const count = try std.math.mul(usize, rows, cols);
        if (cols == 0 or dst_elements % cols != 0 or src_elements % cols != 0 or
            dst > dst_elements or count > dst_elements - dst or
            src > src_elements or count > src_elements - src) return error.InvalidShape;
        return .{ .destination = dst, .source = src, .elements = count };
    }
};

/// Symmetric padding and unit dilation; native schedules retain their own
/// indexing, grouping and workspace policy.
pub inline fn convolutionOutput(input: usize, kernel: usize, stride: usize, padding: usize) !usize {
    if (kernel == 0 or stride == 0) return error.InvalidShape;
    const padded = try std.math.add(usize, input, try std.math.mul(usize, padding, 2));
    if (kernel > padded) return error.InvalidShape;
    return (padded - kernel) / stride + 1;
}

/// Symmetric padding, explicit dilation: the receptive field is the dilated
/// (a.k.a. "effective") kernel size `dilation * (kernel - 1) + 1`. `dilation
/// == 1` reduces to `convolutionOutput`.
pub inline fn convolutionOutputDilated(input: usize, kernel: usize, stride: usize, padding: usize, dilation: usize) !usize {
    if (kernel == 0 or stride == 0 or dilation == 0) return error.InvalidShape;
    const effective_kernel = try std.math.add(usize, try std.math.mul(usize, kernel - 1, dilation), 1);
    const padded = try std.math.add(usize, input, try std.math.mul(usize, padding, 2));
    if (effective_kernel > padded) return error.InvalidShape;
    return (padded - effective_kernel) / stride + 1;
}

test "shared row and convolution geometry preserve empty bounds and overflow" {
    const empty = try DenseRows.init(0, 4);
    try std.testing.expectEqual(@as(usize, 0), empty.rows);
    try std.testing.expectError(error.InvalidShape, DenseRows.init(0, 0));
    try std.testing.expectError(error.InvalidShape, DenseRows.init(7, 4));
    const copy = try RowCopy.init(24, 16, 3, 1, 2, 4);
    try std.testing.expectEqual(@as(usize, 12), copy.destination);
    try std.testing.expectEqual(@as(usize, 4), copy.source);
    try std.testing.expectEqual(@as(usize, 8), copy.elements);
    _ = try RowCopy.init(24, 16, 6, 4, 0, 4);
    try std.testing.expectError(error.InvalidShape, RowCopy.init(24, 16, 6, 4, 1, 4));
    try std.testing.expectError(error.InvalidShape, RowCopy.init(24, 15, 0, 0, 1, 4));
    try std.testing.expectError(error.Overflow, RowCopy.init(0, 0, 0, std.math.maxInt(usize), 0, 2));
    try std.testing.expectEqual(@as(usize, 4), try convolutionOutput(7, 3, 2, 1));
    try std.testing.expectEqual(@as(usize, 1), try convolutionOutput(1, 1, 1, 0));
    try std.testing.expectError(error.InvalidShape, convolutionOutput(1, 3, 1, 0));
    try std.testing.expectError(error.InvalidShape, convolutionOutput(1, 1, 0, 0));
    try std.testing.expectError(error.Overflow, convolutionOutput(1, 1, 1, std.math.maxInt(usize)));
    try std.testing.expectEqual(try convolutionOutput(7, 3, 2, 1), try convolutionOutputDilated(7, 3, 2, 1, 1));
    // kernel 3, dilation 2 -> effective kernel 5.
    try std.testing.expectEqual(@as(usize, 1), try convolutionOutputDilated(5, 3, 1, 0, 2));
    try std.testing.expectEqual(@as(usize, 5), try convolutionOutputDilated(9, 3, 1, 0, 2));
    try std.testing.expectError(error.InvalidShape, convolutionOutputDilated(4, 3, 1, 0, 2));
    try std.testing.expectError(error.InvalidShape, convolutionOutputDilated(7, 3, 2, 1, 0));
    try std.testing.expectError(error.Overflow, convolutionOutputDilated(1, 3, 1, 0, std.math.maxInt(usize)));
}

/// Resolve the shared target-shape convention after callers resolve their input.
/// Mapping legality, storage layout and dtype admission stay with each adapter.
/// Unmapped/nonpositive target extents become one; the first mapped input wins.
pub inline fn resolveBroadcastOutput(input: []const i64, target: []const i64, mapping: []const u8, output: []i64) !usize {
    return resolveBroadcastOutputBounded(i64, std.math.maxInt(i64), input, target, mapping, output);
}

/// Scalar-width admission belongs to the caller and occurs before each product.
pub inline fn resolveBroadcastOutputBounded(comptime Input: type, comptime max_dim: i64, input: []const Input, target: []const i64, mapping: []const u8, output: []i64) !usize {
    if (target.len > output.len) return error.InvalidShape;
    var count: usize = 1;
    for (target, 0..) |extent, axis| {
        var dim = extent;
        if (dim <= 0) {
            for (mapping[0..@min(mapping.len, input.len)], 0..) |mapped, in_axis| {
                if (mapped == axis) {
                    dim = @intCast(input[in_axis]);
                    break;
                }
            }
        }
        if (dim <= 0) dim = 1;
        if (dim > max_dim) return error.InvalidShape;
        output[axis] = dim;
        count = try std.math.mul(usize, count, std.math.cast(usize, dim) orelse return error.Overflow);
    }
    return count;
}

test "resolved broadcast geometry preserves scalar inferred tiled and bounded output" {
    var output: [8]i64 = undefined;
    try std.testing.expectEqual(@as(usize, 6), try resolveBroadcastOutput(&.{}, &.{ 2, 3 }, &.{}, &output));
    try std.testing.expectEqualSlices(i64, &.{ 2, 3 }, output[0..2]);
    try std.testing.expectEqual(@as(usize, 6), try resolveBroadcastOutput(&.{ 2, 3 }, &.{ -1, 0, -1 }, &.{ 0, 2 }, &output));
    try std.testing.expectEqualSlices(i64, &.{ 2, 1, 3 }, output[0..3]);
    // Tiling validation stays with the caller; no implicit singleton rewrite.
    try std.testing.expectEqual(@as(usize, 12), try resolveBroadcastOutput(&.{ 2, 3 }, &.{ 2, 6 }, &.{ 0, 1 }, &output));
    try std.testing.expectEqualSlices(i64, &.{ 2, 6 }, output[0..2]);
    try std.testing.expectEqual(@as(usize, 1), try resolveBroadcastOutput(&.{}, &.{}, &.{}, &output));
    try std.testing.expectError(error.InvalidShape, resolveBroadcastOutput(&.{}, &.{ 1, 2 }, &.{}, output[0..1]));
    try std.testing.expectError(error.Overflow, resolveBroadcastOutput(&.{}, &.{ std.math.maxInt(i64), 3 }, &.{}, &output));
}

/// Permute an already resolved shape. Storage, strides and aliasing remain
/// backend decisions. Writing into caller scratch avoids a second shape owner.
pub inline fn transposeShape(input: []const i64, permutation: []const u8, output: []i64) !void {
    if (input.len > 8 or permutation.len != input.len or output.len < input.len) return error.InvalidShape;
    var seen: u8 = 0;
    for (permutation, 0..) |axis, i| {
        if (axis >= input.len) return error.InvalidShape;
        const bit = @as(u8, 1) << @intCast(axis);
        if (seen & bit != 0) return error.InvalidShape;
        seen |= bit;
        output[i] = input[axis];
    }
}

/// Positive-step slice normalization. Metal's historical host path permits
/// starts beyond the dimension; bounded CPU/CUDA maps clip both endpoints.
pub const SliceAxis = struct {
    start: usize,
    stride: usize,
    size: i64,
    pub inline fn init(comptime bounded: bool, dim: i64, raw_start: i64, raw_limit: i64, step: i64, symbolic: bool) !SliceAxis {
        if (dim < 0 or step <= 0) return error.UnsupportedShape;
        var start = raw_start;
        var limit = raw_limit;
        if (start < 0) start += dim;
        if (limit < 0) limit = if (symbolic and start == 0 and step == 1) dim else limit + dim;
        start = if (bounded) std.math.clamp(start, 0, dim) else @max(start, 0);
        limit = if (bounded) std.math.clamp(limit, 0, dim) else @max(start, @min(limit, dim));
        const size = if (limit <= start) 0 else @divTrunc(limit - start - 1, step) + 1;
        return .{ .start = std.math.cast(usize, start) orelse return error.Overflow, .stride = std.math.cast(usize, step) orelse return error.Overflow, .size = size };
    }
};

test "resolved transpose rejects duplicate axes and preserves rank zero and rank eight" {
    var output: [8]i64 = undefined;
    try transposeShape(&.{ 2, 3, 4 }, &.{ 2, 0, 1 }, &output);
    try std.testing.expectEqualSlices(i64, &.{ 4, 2, 3 }, output[0..3]);
    try transposeShape(&.{}, &.{}, &output);
    try transposeShape(&.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ 7, 6, 5, 4, 3, 2, 1, 0 }, &output);
    try std.testing.expectEqualSlices(i64, &.{ 8, 7, 6, 5, 4, 3, 2, 1 }, &output);
    try std.testing.expectError(error.InvalidShape, transposeShape(&.{ 2, 3 }, &.{ 1, 1 }, &output));
    try std.testing.expectError(error.InvalidShape, transposeShape(&.{2}, &.{1}, &output));
    try std.testing.expectError(error.InvalidShape, transposeShape(&.{2}, &.{}, &output));
    try std.testing.expectError(error.InvalidShape, transposeShape(&.{2}, &.{0}, output[0..0]));
}

test "positive slice axis preserves clipping symbolic limits and empty maps without rounding overflow" {
    try std.testing.expectEqual(SliceAxis{ .start = 1, .stride = 2, .size = 2 }, try SliceAxis.init(true, 5, -4, -1, 2, false));
    try std.testing.expectEqual(@as(i64, 5), (try SliceAxis.init(true, 5, 0, -1, 1, true)).size);
    try std.testing.expectEqual(@as(i64, 4), (try SliceAxis.init(true, 5, 0, -1, 1, false)).size);
    try std.testing.expectEqual(@as(usize, 5), (try SliceAxis.init(true, 5, 99, 100, 1, false)).start);
    try std.testing.expectEqual(@as(usize, 99), (try SliceAxis.init(false, 5, 99, 100, 1, false)).start);
    try std.testing.expectEqual(@as(i64, 0), (try SliceAxis.init(false, 5, 0, -99, 1, false)).size);
    try std.testing.expectEqual(@as(i64, 0), (try SliceAxis.init(true, 0, 0, 0, 1, false)).size);
    try std.testing.expectEqual(@as(i64, 1), (try SliceAxis.init(true, std.math.maxInt(i64), 0, std.math.maxInt(i64), std.math.maxInt(i64), false)).size);
    try std.testing.expectError(error.UnsupportedShape, SliceAxis.init(true, 3, 0, 3, 0, false));
}

/// Dense gather's three physical regions, independent of index dtype and
/// the backend's decision to execute on a device or materialize on the host.
pub const GatherAxis = struct {
    prefix: usize,
    extent: usize,
    suffix: usize,
    pub inline fn init(comptime max_extent: usize, input: []const i64, axis: usize) !GatherAxis {
        if (axis >= input.len) return error.InvalidShape;
        var prefix: usize = 1;
        for (input[0..axis]) |dim| {
            if (dim <= 0) return error.InvalidShape;
            prefix = try std.math.mul(usize, prefix, std.math.cast(usize, dim) orelse return error.Overflow);
        }
        const extent = std.math.cast(usize, input[axis]) orelse return error.InvalidShape;
        if (extent == 0 or extent > max_extent) return error.InvalidShape;
        var suffix: usize = 1;
        for (input[axis + 1 ..]) |dim| {
            if (dim <= 0) return error.InvalidShape;
            suffix = try std.math.mul(usize, suffix, std.math.cast(usize, dim) orelse return error.Overflow);
        }
        return .{ .prefix = prefix, .extent = extent, .suffix = suffix };
    }
    pub inline fn count(self: GatherAxis, indices: usize) !usize {
        return std.math.mul(usize, try std.math.mul(usize, self.prefix, indices), self.suffix);
    }
};

/// Insert the logical index shape at the selected input axis. Scalar index
/// normalization, concrete-dimension admission and gather-ND remain callers'
/// policies. The output storage belongs to the caller.
pub inline fn gatherShape(input: []const i64, indices: []const i64, axis: usize, output: []i64) !usize {
    if (axis >= input.len) return error.InvalidShape;
    const rank = try std.math.add(usize, input.len - 1, indices.len);
    if (rank > output.len) return error.InvalidShape;
    @memcpy(output[0..axis], input[0..axis]);
    @memcpy(output[axis..][0..indices.len], indices);
    @memcpy(output[axis + indices.len ..][0 .. input.len - axis - 1], input[axis + 1 ..]);
    return rank;
}

test "resolved gather geometry covers prefixes scalar indices rank bounds and overflow" {
    const geometry = try GatherAxis.init(std.math.maxInt(usize), &.{ 2, 3, 4 }, 1);
    try std.testing.expectEqual(GatherAxis{ .prefix = 2, .extent = 3, .suffix = 4 }, geometry);
    try std.testing.expectEqual(@as(usize, 16), try geometry.count(2));
    try std.testing.expectEqual(@as(usize, 0), try geometry.count(0));
    var output: [8]i64 = undefined;
    const rank = try gatherShape(&.{ 2, 3, 4 }, &.{ 5, 6 }, 1, &output);
    try std.testing.expectEqualSlices(i64, &.{ 2, 5, 6, 4 }, output[0..rank]);
    try std.testing.expectEqual(@as(usize, 2), try gatherShape(&.{ 2, 3, 4 }, &.{}, 1, &output));
    try std.testing.expectEqualSlices(i64, &.{ 2, 4 }, output[0..2]);
    try std.testing.expectError(error.InvalidShape, gatherShape(&.{ 2, 3 }, &.{ 4, 5 }, 0, output[0..2]));
    try std.testing.expectError(error.InvalidShape, GatherAxis.init(2, &.{3}, 0));
    try std.testing.expectError(error.InvalidShape, GatherAxis.init(8, &.{0}, 0));
    try std.testing.expectError(error.InvalidShape, GatherAxis.init(8, &.{3}, 1));
    const huge = GatherAxis{ .prefix = std.math.maxInt(usize), .extent = 1, .suffix = 2 };
    try std.testing.expectError(error.Overflow, huge.count(1));
}

/// Resolved ordinary concat regions. Representation and imported/broadcast
/// fallback resolution remain caller policy; this record owns no storage.
pub const ConcatAxis = struct {
    outer: usize,
    inner: usize,
    a_axis: usize,
    b_axis: usize,

    /// An empty concat axis contributes no payload. The other operand has
    /// the exact result geometry when all remaining axes agree.
    pub fn emptyIdentity(a: []const i64, b: []const i64, axis: usize) ?enum { lhs, rhs } {
        if (a.len != b.len or axis >= a.len or (a[axis] != 0 and b[axis] != 0)) return null;
        for (a, b, 0..) |lhs, rhs, dim| {
            if (lhs < 0 or rhs < 0 or (dim != axis and lhs != rhs)) return null;
        }
        return if (a[axis] == 0) .rhs else .lhs;
    }

    pub inline fn init(a: []const i64, b: []const i64, axis: usize, output: []i64) !ConcatAxis {
        if (a.len == 0 or a.len > 8 or a.len != b.len or axis >= a.len or output.len < a.len) return error.InvalidShape;
        var result = ConcatAxis{ .outer = 1, .inner = 1, .a_axis = 0, .b_axis = 0 };
        for (a, b, 0..) |ad, bd, dim| {
            if (ad <= 0 or bd <= 0 or (dim != axis and ad != bd)) return error.InvalidShape;
            const extent = std.math.cast(usize, ad) orelse return error.Overflow;
            output[dim] = if (dim == axis) try std.math.add(i64, ad, bd) else ad;
            if (dim < axis) result.outer = try std.math.mul(usize, result.outer, extent);
            if (dim > axis) result.inner = try std.math.mul(usize, result.inner, extent);
        }
        result.a_axis = std.math.cast(usize, a[axis]) orelse return error.Overflow;
        result.b_axis = std.math.cast(usize, b[axis]) orelse return error.Overflow;
        return result;
    }
    pub inline fn aCount(self: ConcatAxis) !usize {
        return std.math.mul(usize, try std.math.mul(usize, self.outer, self.a_axis), self.inner);
    }
    pub inline fn bCount(self: ConcatAxis) !usize {
        return std.math.mul(usize, try std.math.mul(usize, self.outer, self.b_axis), self.inner);
    }
    pub inline fn count(self: ConcatAxis) !usize {
        return std.math.mul(usize, try std.math.mul(usize, self.outer, try std.math.add(usize, self.a_axis, self.b_axis)), self.inner);
    }
};

test "resolved concat regions reject incompatible axes and preserve checked output extents" {
    var output: [8]i64 = undefined;
    const axis = try ConcatAxis.init(&.{ 2, 3, 4 }, &.{ 2, 5, 4 }, 1, &output);
    try std.testing.expectEqualSlices(i64, &.{ 2, 8, 4 }, output[0..3]);
    try std.testing.expectEqual(@as(usize, 24), try axis.aCount());
    try std.testing.expectEqual(@as(usize, 40), try axis.bCount());
    try std.testing.expectEqual(@as(usize, 64), try axis.count());
    try std.testing.expectError(error.InvalidShape, ConcatAxis.init(&.{ 2, 3 }, &.{ 3, 4 }, 1, &output));
    try std.testing.expectError(error.InvalidShape, ConcatAxis.init(&.{1}, &.{1}, 1, &output));
    try std.testing.expectError(error.InvalidShape, ConcatAxis.init(&.{0}, &.{1}, 0, &output));
    try std.testing.expectError(error.Overflow, ConcatAxis.init(&.{std.math.maxInt(i64)}, &.{1}, 0, &output));
    const huge = ConcatAxis{ .outer = std.math.maxInt(usize), .inner = 2, .a_axis = 1, .b_axis = 1 };
    try std.testing.expectError(error.Overflow, huge.aCount());
    try std.testing.expectError(error.Overflow, huge.count());
}

pub const BroadcastExtentPolicy = enum { positive, nonnegative, symbolic, loose };

/// Fold one resolved trailing axis without changing each adapter's admission.
/// Symbolic CPU resolution permits matching unknown/empty dimensions; typed
/// selection permits empty dimensions; ordinary CUDA arithmetic requires > 0.
pub inline fn broadcastExtent(comptime policy: BroadcastExtentPolicy, a: i64, b: i64) !i64 {
    if (comptime policy == .loose) {
        if (a > 1 and b > 1 and a != b) return error.ShapeMismatch;
        if (a > 1) return a;
        if (b > 1) return b;
        return if (a <= 0 or b <= 0) -1 else 1;
    }
    if (policy == .positive and (a <= 0 or b <= 0)) return error.InvalidTensorShape;
    if (policy == .nonnegative and (a < 0 or b < 0)) return error.InvalidTensorShape;
    if (a != b and a != 1 and b != 1) return error.ShapeMismatch;
    return if (a == 1) b else a;
}

pub inline fn rightAlignedShape(comptime count: usize, comptime policy: BroadcastExtentPolicy, inputs: [count][]const i64, output: []i64) !usize {
    var rank: usize = 0;
    for (inputs) |shape| rank = @max(rank, shape.len);
    if (rank > 8 or rank > output.len) return error.InvalidTensorShape;
    var trailing: usize = 0;
    while (trailing < rank) : (trailing += 1) {
        var extent: i64 = 1;
        for (inputs) |shape| extent = try broadcastExtent(policy, extent, if (trailing < shape.len) shape[shape.len - 1 - trailing] else 1);
        output[rank - 1 - trailing] = extent;
    }
    return rank;
}

test "right aligned output geometry preserves scalar empty and symbolic policies" {
    var output: [8]i64 = undefined;
    const rank = try rightAlignedShape(3, .positive, .{ &.{ 2, 1 }, &.{3}, &.{1} }, &output);
    try std.testing.expectEqual(@as(usize, 2), rank);
    try std.testing.expectEqualSlices(i64, &.{ 2, 3 }, output[0..rank]);
    try std.testing.expectEqual(@as(usize, 0), try rightAlignedShape(2, .positive, .{ &.{}, &.{} }, &output));
    _ = try rightAlignedShape(2, .nonnegative, .{ &.{ 0, 3 }, &.{ 1, 3 } }, &output);
    try std.testing.expectEqualSlices(i64, &.{ 0, 3 }, output[0..2]);
    _ = try rightAlignedShape(2, .symbolic, .{ &.{ -1, 3 }, &.{1} }, &output);
    try std.testing.expectEqualSlices(i64, &.{ -1, 3 }, output[0..2]);
    try std.testing.expectError(error.InvalidTensorShape, rightAlignedShape(2, .positive, .{ &.{0}, &.{1} }, &output));
    try std.testing.expectError(error.ShapeMismatch, rightAlignedShape(2, .symbolic, .{ &.{-1}, &.{2} }, &output));
}

/// Subtraction avoids address-end overflow; callers use logical byte extents.
pub inline fn byteRangesOverlap(a: u64, a_bytes: usize, b: u64, b_bytes: usize) bool {
    if (a_bytes == 0 or b_bytes == 0) return false;
    return if (a <= b) b - a < a_bytes else a - b < b_bytes;
}

/// Imported graphs carry compatibility-specific reshape conventions. These are
/// compile-time metadata policies; storage, views and schedules stay at callers.
pub const ReshapeCompatibility = struct {
    rescale_leading_batch: bool = false,
    infer_batch_sequence: bool = false,
    preserve_mask_batch: bool = false,
    collapse_pair_first: bool = false,
    flatten_four_axes: bool = false,
};

pub fn inferReshapeShapeWithNumel(comptime compatibility: ReshapeCompatibility, input_shape: []const i64, target_shape: []const i64, input_numel: usize) ?[8]i64 {
    if (target_shape.len > 8) return null;
    var resolved: [8]i64 = undefined;
    var negative_count: usize = 0;
    for (target_shape, 0..) |dim, i| {
        resolved[i] = dim;
        if (dim < 0) negative_count += 1;
    }

    if (negative_count > 1 and target_shape.len == input_shape.len) {
        for (target_shape, 0..) |dim, i| {
            if (dim >= 0) continue;
            const input_dim = input_shape[i];
            if (input_dim > 0) resolved[i] = input_dim;
        }
    }
    if (comptime compatibility.rescale_leading_batch) {
        if (negative_count == 0 and input_shape.len > 0 and target_shape.len > 0 and input_shape[0] > 1 and target_shape[0] > 1 and target_shape.len != input_shape.len) {
            const target_numel = positiveElementCount(target_shape) orelse return null;
            if (target_numel > 0 and input_numel > target_numel and input_numel % target_numel == 0) {
                const batch_factor = input_numel / target_numel;
                const scaled = @as(usize, @intCast(target_shape[0])) * batch_factor;
                resolved[0] = std.math.cast(i64, scaled) orelse return null;
                if (positiveElementCount(resolved[0..target_shape.len])) |resolved_numel| {
                    if (resolved_numel == input_numel) return resolved;
                }
            }
        }
    }
    if (comptime compatibility.rescale_leading_batch) {
        if (negative_count == 0 and input_shape.len > 0 and target_shape.len > 0 and input_shape[0] > 1 and target_shape[0] == 1) {
            const target_numel = positiveElementCount(target_shape) orelse return null;
            if (target_numel > 0 and input_numel > target_numel and input_numel % target_numel == 0) {
                const batch_factor = input_numel / target_numel;
                if (batch_factor == @as(usize, @intCast(input_shape[0]))) {
                    resolved[0] = input_shape[0];
                    if (positiveElementCount(resolved[0..target_shape.len])) |resolved_numel| {
                        if (resolved_numel == input_numel) return resolved;
                    }
                }
            }
        }
    }
    if (comptime compatibility.collapse_pair_first) {
        if (negative_count > 1 and target_shape.len + 1 == input_shape.len and target_shape.len == 2) {
            var trailing_aligned = true;
            for (1..target_shape.len) |i| {
                const input_dim = input_shape[i + 1];
                if (resolved[i] < 0 and input_dim > 0) {
                    resolved[i] = input_dim;
                } else if (resolved[i] > 0 and input_dim > 0 and resolved[i] != input_dim) {
                    trailing_aligned = false;
                    break;
                }
            }
            if (trailing_aligned and resolved[0] < 0) {
                var collapsed: usize = 1;
                var valid = true;
                for (input_shape[0..2]) |dim| {
                    if (dim <= 0) {
                        valid = false;
                        break;
                    }
                    collapsed = std.math.mul(usize, collapsed, @intCast(dim)) catch {
                        valid = false;
                        break;
                    };
                }
                if (valid) resolved[0] = @intCast(collapsed);
            }
        }
    }

    // Collapse inner singleton input dims (e.g. `{77, 1, 512}` → `{77, 512}`) so
    // that attention-head splits can still resolve against the effective shape.
    if (negative_count > 1 and input_shape.len >= 3 and target_shape.len == input_shape.len + 1 and resolved[0] == 1) {
        var collapsed: [8]i64 = undefined;
        var collapsed_len: usize = 0;
        for (input_shape, 0..) |dim, i| {
            if (i > 0 and i < input_shape.len - 1 and dim == 1) continue;
            collapsed[collapsed_len] = dim;
            collapsed_len += 1;
        }
        if (collapsed_len < input_shape.len and target_shape.len == collapsed_len + 2) {
            const input_last = collapsed[collapsed_len - 1];
            const target_last = target_shape[target_shape.len - 1];
            if (input_last > 0 and target_last > 0 and @rem(input_last, target_last) == 0) {
                for (0..collapsed_len - 1) |i| {
                    const target_index = i + 1;
                    if (resolved[target_index] < 0 and collapsed[i] > 0) {
                        resolved[target_index] = collapsed[i];
                    }
                }
                if (resolved[target_shape.len - 2] < 0) {
                    resolved[target_shape.len - 2] = @divTrunc(input_last, target_last);
                }
            }
        }
    }

    if (negative_count > 1 and input_shape.len == 3 and target_shape.len == 4 and resolved[1] > 0 and resolved[3] > 0) {
        const hidden = input_shape[2];
        if (hidden > 0 and @rem(hidden, resolved[3]) == 0) {
            if (resolved[0] < 0 and input_shape[0] > 0) resolved[0] = input_shape[0];
            if (resolved[2] < 0) resolved[2] = @divTrunc(hidden, resolved[3]);
        }
    }

    // Unflatten multi-head attention outputs:
    //   [batch * heads, seq, head_dim] -> [batch, heads, seq, head_dim]
    if (negative_count > 1 and input_shape.len == 3 and target_shape.len == 4 and resolved[1] > 0) {
        const head_count: usize = @intCast(resolved[1]);
        var unflatten_known_product: usize = head_count;
        var can_unflatten = head_count > 0;
        if (input_shape[1] > 0) {
            unflatten_known_product = std.math.mul(usize, unflatten_known_product, @intCast(input_shape[1])) catch 0;
            can_unflatten = can_unflatten and unflatten_known_product > 0;
        }
        if (input_shape[2] > 0) {
            unflatten_known_product = std.math.mul(usize, unflatten_known_product, @intCast(input_shape[2])) catch 0;
            can_unflatten = can_unflatten and unflatten_known_product > 0;
        } else {
            can_unflatten = false;
        }
        if (can_unflatten and input_shape[1] > 0 and input_numel % unflatten_known_product == 0) {
            if (resolved[2] < 0) {
                resolved[2] = input_shape[1];
            }
            if (resolved[3] < 0) {
                resolved[3] = input_shape[2];
            }
            if (input_shape[0] > 0 and resolved[0] < 0) {
                const batch_heads: usize = @intCast(input_shape[0]);
                if (batch_heads % head_count == 0) {
                    resolved[0] = @intCast(batch_heads / head_count);
                }
            }
            var unresolved: usize = 0;
            var unresolved_index: usize = 0;
            var known_product: usize = head_count;
            var valid = true;
            for ([_]usize{ 0, 2, 3 }) |axis| {
                const dim = resolved[axis];
                if (dim > 0) {
                    known_product = std.math.mul(usize, known_product, @intCast(dim)) catch {
                        valid = false;
                        break;
                    };
                } else {
                    unresolved += 1;
                    unresolved_index = axis;
                }
            }
            if (valid and unresolved == 1 and known_product > 0 and input_numel % known_product == 0) {
                resolved[unresolved_index] = @intCast(input_numel / known_product);
            }
        }
    }

    if (negative_count > 1 and target_shape.len == input_shape.len + 1 and target_shape.len >= 2) {
        const input_last = input_shape[input_shape.len - 1];
        const target_last = target_shape[target_shape.len - 1];
        if (input_last > 0) {
            for (0..input_shape.len - 1) |i| {
                if (resolved[i] < 0 and input_shape[i] > 0) resolved[i] = input_shape[i];
            }
            if (resolved[target_shape.len - 1] < 0 and resolved[target_shape.len - 2] > 0 and @rem(input_last, resolved[target_shape.len - 2]) == 0) {
                resolved[target_shape.len - 1] = @divTrunc(input_last, resolved[target_shape.len - 2]);
            }
        }
        if (input_last > 0 and target_last > 0 and @rem(input_last, target_last) == 0) {
            if (resolved[0] > 0 and input_numel % @as(usize, @intCast(input_last)) == 0) {
                const prefix_numel = input_numel / @as(usize, @intCast(input_last));
                const leading_dim: usize = @intCast(resolved[0]);
                if (leading_dim > 0 and prefix_numel % leading_dim == 0 and resolved[1] < 0) {
                    resolved[1] = @intCast(prefix_numel / leading_dim);
                }
            }
            for (0..input_shape.len - 1) |i| {
                if (resolved[i] < 0 and input_shape[i] > 0) resolved[i] = input_shape[i];
            }
            if (resolved[input_shape.len - 1] < 0) {
                resolved[input_shape.len - 1] = @divTrunc(input_last, target_last);
            }
        }
    }

    if (negative_count > 1 and input_shape.len == 3 and target_shape.len == 4 and resolved[1] > 0) {
        const input_last = input_shape[2];
        if (input_last > 0 and @rem(input_last, resolved[1]) == 0) {
            if (resolved[3] < 0) {
                resolved[3] = @divTrunc(input_last, resolved[1]);
            }
            if (resolved[2] < 0) {
                if (input_shape[1] > 0) {
                    resolved[2] = input_shape[1];
                } else {
                    const prefix_numel = input_numel / @as(usize, @intCast(input_last));
                    if (resolved[0] < 0) {
                        resolved[0] = 1;
                        resolved[2] = @intCast(prefix_numel);
                    }
                }
            }
            if (resolved[0] < 0 and input_shape[0] > 0) {
                resolved[0] = input_shape[0];
            }
        }
    }
    if (comptime compatibility.infer_batch_sequence) {
        if (negative_count > 1 and target_shape.len == 4 and resolved[0] < 0 and resolved[1] < 0 and resolved[2] > 0 and resolved[3] > 0) {
            const head_count: usize = @intCast(resolved[2]);
            const head_dim: usize = @intCast(resolved[3]);
            const hidden = std.math.mul(usize, head_count, head_dim) catch 0;
            if (hidden > 0 and input_numel % hidden == 0) {
                const prefix = input_numel / hidden;
                if (input_shape.len > 0 and input_shape[0] > 0) {
                    const batch: usize = @intCast(input_shape[0]);
                    if (batch > 0 and prefix % batch == 0) {
                        resolved[0] = input_shape[0];
                        resolved[1] = @intCast(prefix / batch);
                    }
                } else {
                    resolved[0] = 1;
                    resolved[1] = @intCast(prefix);
                }
            }
        }
    }

    if (negative_count > 1 and target_shape.len == input_shape.len + 2 and target_shape.len >= 3 and resolved[0] == 1) {
        const input_last = input_shape[input_shape.len - 1];
        const target_last = target_shape[target_shape.len - 1];
        if (input_last > 0 and target_last > 0 and @rem(input_last, target_last) == 0) {
            for (0..input_shape.len - 1) |i| {
                const target_index = i + 1;
                if (resolved[target_index] < 0 and input_shape[i] > 0) {
                    resolved[target_index] = input_shape[i];
                }
            }
            if (resolved[target_shape.len - 2] < 0) {
                resolved[target_shape.len - 2] = @divTrunc(input_last, target_last);
            }
        }
    }
    if (comptime compatibility.preserve_mask_batch) {
        if (negative_count > 1 and input_shape.len == 2 and target_shape.len == 4 and target_shape[1] == 1 and target_shape[2] == 1) {
            const batch = input_shape[0];
            const seq_len = input_shape[1];
            if (batch > 0 and seq_len > 0 and input_numel == @as(usize, @intCast(batch)) * @as(usize, @intCast(seq_len))) {
                if (resolved[0] < 0) resolved[0] = batch;
                if (resolved[3] < 0) resolved[3] = seq_len;
            }
        }
    }

    if (negative_count > 1 and target_shape.len + 1 == input_shape.len and target_shape.len >= 3) {
        var valid = true;
        for (0..target_shape.len - 1) |i| {
            const input_dim = input_shape[i];
            if (resolved[i] < 0 and input_dim > 0) {
                resolved[i] = input_dim;
            } else if (resolved[i] > 0 and input_dim > 0 and resolved[i] != input_dim) {
                valid = false;
                break;
            }
        }
        if (valid) {
            var collapsed: usize = 1;
            for (input_shape[target_shape.len - 1 .. input_shape.len]) |dim| {
                if (dim <= 0) {
                    valid = false;
                    break;
                }
                collapsed = std.math.mul(usize, collapsed, @intCast(dim)) catch {
                    valid = false;
                    break;
                };
            }
            if (valid) {
                const last_index = target_shape.len - 1;
                if (resolved[last_index] < 0) {
                    resolved[last_index] = @intCast(collapsed);
                } else if (resolved[last_index] != @as(i64, @intCast(collapsed))) {
                    valid = false;
                }
            }
        }
    }
    if (comptime compatibility.flatten_four_axes) {
        if (negative_count > 1 and input_shape.len == 4 and target_shape.len == 3) {
            const input_last = input_shape[3];
            const target_last = target_shape[2];
            if (input_last > 0 and target_last > 0 and input_last == target_last) {
                const leading = if (resolved[0] > 0) resolved[0] else if (input_shape[0] > 0) input_shape[0] else 1;
                const leading_usize: usize = @intCast(leading);
                const last_usize: usize = @intCast(target_last);
                const known_product = std.math.mul(usize, leading_usize, last_usize) catch 0;
                if (known_product > 0 and input_numel % known_product == 0) {
                    resolved[0] = leading;
                    resolved[1] = @intCast(input_numel / known_product);
                    resolved[2] = target_last;
                }
            }
        }
    }

    if (negative_count > 1 and target_shape.len + 1 == input_shape.len and target_shape.len >= 2 and resolved[0] > 0 and input_shape[0] > 0 and resolved[0] == input_shape[0]) {
        var valid = true;
        for (1..target_shape.len - 1) |i| {
            const input_dim = input_shape[i];
            if (resolved[i] < 0 and input_dim > 0) {
                resolved[i] = input_dim;
            } else if (resolved[i] > 0 and input_dim > 0 and resolved[i] != input_dim) {
                valid = false;
                break;
            }
        }
        if (valid) {
            var collapsed: usize = 1;
            for (input_shape[target_shape.len - 1 .. input_shape.len]) |dim| {
                if (dim <= 0) {
                    valid = false;
                    break;
                }
                collapsed = std.math.mul(usize, collapsed, @intCast(dim)) catch {
                    valid = false;
                    break;
                };
            }
            if (valid) {
                const last_index = target_shape.len - 1;
                if (resolved[last_index] < 0) {
                    resolved[last_index] = @intCast(collapsed);
                } else if (resolved[last_index] != @as(i64, @intCast(collapsed))) {
                    valid = false;
                }
            }
        }
    }
    if (comptime !compatibility.collapse_pair_first) {
        if (negative_count > 1 and target_shape.len + 1 == input_shape.len and target_shape.len == 2) {
            var trailing_aligned = true;
            for (1..target_shape.len) |i| {
                const input_dim = input_shape[i + 1];
                if (resolved[i] < 0 and input_dim > 0) {
                    resolved[i] = input_dim;
                } else if (resolved[i] > 0 and input_dim > 0 and resolved[i] != input_dim) {
                    trailing_aligned = false;
                    break;
                }
            }
            if (trailing_aligned and resolved[0] < 0) {
                var collapsed: usize = 1;
                var valid = true;
                for (input_shape[0..2]) |dim| {
                    if (dim <= 0) {
                        valid = false;
                        break;
                    }
                    collapsed = std.math.mul(usize, collapsed, @intCast(dim)) catch {
                        valid = false;
                        break;
                    };
                }
                if (valid) resolved[0] = @intCast(collapsed);
            }
        }
    }

    if (negative_count > 1) {
        var known_product: usize = 1;
        var valid = true;
        for (resolved[0..target_shape.len]) |dim| {
            if (dim <= 0) continue;
            known_product = std.math.mul(usize, known_product, @intCast(dim)) catch {
                valid = false;
                break;
            };
        }
        if (valid and known_product == input_numel) {
            for (0..target_shape.len) |i| {
                if (resolved[i] < 0) resolved[i] = 1;
            }
            negative_count = 0;
        }
    }

    var infer_index: ?usize = null;
    var known_product: usize = 1;

    for (resolved[0..target_shape.len], 0..) |dim, i| {
        if (dim == -1) {
            if (infer_index != null) return null;
            infer_index = i;
            continue;
        }
        if (dim <= 0) return null;
        known_product = std.math.mul(usize, known_product, @intCast(dim)) catch return null;
    }

    if (infer_index) |idx| {
        if (known_product == 0 or input_numel % known_product != 0) return null;
        resolved[idx] = @intCast(input_numel / known_product);
    } else if (known_product != input_numel) {
        return null;
    }

    for (resolved[0..target_shape.len]) |dim| {
        if (dim <= 0) return null;
    }
    return resolved;
}

fn positiveElementCount(shape: []const i64) ?usize {
    var count: usize = 1;
    for (shape) |dim| {
        if (dim <= 0) return null;
        count = std.math.mul(usize, count, @intCast(dim)) catch return null;
    }
    return count;
}

test "loose broadcast resolves known extents while preserving symbolic axes" {
    var output: [8]i64 = undefined;
    const rank = try rightAlignedShape(3, .loose, .{ &.{ -2, 1, 0 }, &.{ 1, 3, 1 }, &.{ 1, -1, 1 } }, &output);
    try std.testing.expectEqual(@as(usize, 3), rank);
    try std.testing.expectEqualSlices(i64, &.{ -1, 3, -1 }, output[0..rank]);
    try std.testing.expectError(error.ShapeMismatch, rightAlignedShape(3, .loose, .{ &.{2}, &.{3}, &.{-1} }, &output));
}

test "shared reshape compatibility retains batch scaling and symbolic attention policies" {
    const native = ReshapeCompatibility{ .rescale_leading_batch = true, .infer_batch_sequence = true, .preserve_mask_batch = true };
    const metal = ReshapeCompatibility{ .collapse_pair_first = true, .flatten_four_axes = true };
    const batched = inferReshapeShapeWithNumel(native, &.{ 2, 3, 4 }, &.{ 3, 4 }, 24).?;
    try std.testing.expectEqualSlices(i64, &.{ 6, 4 }, batched[0..2]);
    try std.testing.expect(inferReshapeShapeWithNumel(metal, &.{ 2, 3, 4 }, &.{ 3, 4 }, 24) == null);
    const mask = inferReshapeShapeWithNumel(native, &.{ 3, 512 }, &.{ -1, 1, 1, -1 }, 3 * 512).?;
    try std.testing.expectEqualSlices(i64, &.{ 3, 1, 1, 512 }, mask[0..4]);
    const heads = inferReshapeShapeWithNumel(metal, &.{ 1, -1, -1, 64 }, &.{ -1, -1, 64 }, 8 * 77 * 64).?;
    try std.testing.expectEqualSlices(i64, &.{ 1, 616, 64 }, heads[0..3]);
    try std.testing.expect(inferReshapeShapeWithNumel(native, &.{4}, &.{3}, 4) == null);
}

pub fn ropeChunksPerToken(logical_shape: ?[]const i64, total_chunks: usize, seq_len: usize, head_dim: usize) usize {
    if (logical_shape) |shape| {
        if (shape.len == 2 and shape[0] > 0 and shape[1] > 0 and
            @as(usize, @intCast(shape[0])) % seq_len == 0 and
            @as(usize, @intCast(shape[1])) % head_dim == 0)
        {
            const chunks_per_token = @as(usize, @intCast(shape[1])) / head_dim;
            if (chunks_per_token > 0 and chunks_per_token * @as(usize, @intCast(shape[0])) == total_chunks) {
                return chunks_per_token;
            }
        }
    }
    return total_chunks / seq_len;
}

test "single-axis reduction address plans preserve outer inner and keep-dimension strides" {
    const geometry = try ReductionGeometry.init(&.{ 2, 3, 4 }, &.{1});
    const plan = try ReductionAxis.init(geometry);
    try std.testing.expectEqual(@as(u8, 1), plan.axis);
    try std.testing.expectEqual(@as(u32, 4), plan.reduce_stride);
    try std.testing.expectEqualSlices(u32, &.{ 4, 4, 1 }, plan.out_strides[0..3]);
    try std.testing.expectEqualSlices(u32, &.{ 12, 0, 1 }, plan.input_strides_for_out[0..3]);
    const outer = try ReductionAxis.init(try ReductionGeometry.init(&.{ 2, 3, 4 }, &.{0}));
    try std.testing.expectEqual(@as(u32, 12), outer.reduce_stride);
    try std.testing.expectEqualSlices(u32, &.{ 12, 4, 1 }, outer.out_strides[0..3]);
    try std.testing.expectEqualSlices(u32, &.{ 0, 4, 1 }, outer.input_strides_for_out[0..3]);
    try std.testing.expectError(error.InvalidShape, ReductionAxis.init(try ReductionGeometry.init(&.{ 2, 3 }, &.{})));
    try std.testing.expectError(error.InvalidShape, ReductionAxis.init(try ReductionGeometry.init(&.{ 2, 3 }, &.{ 0, 1 })));
    try std.testing.expectError(error.Overflow, ReductionAxis.init(try ReductionGeometry.init(&.{ 65536, 65536 }, &.{0})));
    var malformed = geometry;
    malformed.output_count += 1;
    try std.testing.expectError(error.InvalidShape, ReductionAxis.init(malformed));
}

/// Grouped projection weights are already concatenated along output rows.
/// The hint can select a tuned schedule, but never changes the GEMM layout.
pub fn validateProjectionGroups(widths: []const u32, count: usize, out_dim: usize) !void {
    if (count > widths.len) return error.InvalidTensorShape;
    if (count == 0) return;
    var total: usize = 0;
    for (widths[0..count]) |width| {
        if (width == 0) return error.InvalidTensorShape;
        total = std.math.add(usize, total, width) catch return error.InvalidTensorShape;
    }
    if (total != out_dim) return error.InvalidTensorShape;
}

test "grouped projection hints retain combined matrix geometry and reject invalid splits" {
    try validateProjectionGroups(&.{ 32, 8, 8, 0 }, 3, 48);
    try validateProjectionGroups(&.{}, 0, 48);
    try std.testing.expectError(error.InvalidTensorShape, validateProjectionGroups(&.{ 32, 8 }, 3, 48));
    try std.testing.expectError(error.InvalidTensorShape, validateProjectionGroups(&.{ 32, 0, 16 }, 3, 48));
    try std.testing.expectError(error.InvalidTensorShape, validateProjectionGroups(&.{ 32, 8, 8 }, 3, 47));
    try std.testing.expectError(error.InvalidTensorShape, validateProjectionGroups(&.{ 4294967295, 1 }, 2, 4294967295));
}

/// Validates exhaustive nonempty slices of a contiguous row bank.
pub fn validateRowPartition(spans: []const usize, rows: usize) error{InvalidShape}!void {
    if (spans.len == 0) return error.InvalidShape;
    var remaining = rows;
    for (spans) |span| {
        if (span == 0 or span > remaining) return error.InvalidShape;
        remaining -= span;
    }
    if (remaining != 0) return error.InvalidShape;
}

/// The source operator's actual GEMM M is independent of the valid row count.
/// This descriptor never invents padding: its producer must materialize every
/// physical input row, and the result keeps every physical row for later ops.
pub const SourceGemmRows = struct {
    logical: usize,
    physical: usize,
    pub fn resolve(logical: usize, source_rows: ?usize) error{InvalidShape}!@This() {
        const value = @This(){ .logical = logical, .physical = source_rows orelse logical };
        try value.validate();
        return value;
    }
    pub fn validate(self: @This()) error{InvalidShape}!void {
        if (self.logical == 0 or self.physical < self.logical) return error.InvalidShape;
    }
};

test "source GEMM rows preserve actual physical extent without fabricating padding values" {
    const old = try SourceGemmRows.resolve(2340, null);
    try std.testing.expectEqual(@as(usize, 2340), old.logical);
    try std.testing.expectEqual(old.logical, old.physical);
    const padded = try SourceGemmRows.resolve(2340, 2520);
    try std.testing.expectEqual(@as(usize, 2340), padded.logical);
    try std.testing.expectEqual(@as(usize, 2520), padded.physical);
    try std.testing.expectError(error.InvalidShape, SourceGemmRows.resolve(0, 2520));
    try std.testing.expectError(error.InvalidShape, SourceGemmRows.resolve(2340, 2339));
    try std.testing.expectError(error.InvalidShape, SourceGemmRows.resolve(1, 0));
}

/// Bounded row-major score bank for unmasked BSHD attention. A tail tile packs
/// only its live rows per head, so ordinary row softmax needs no padded mask.
pub const UnmaskedAttentionTile = struct {
    tile_rows: usize,
    score_elements: usize,
    score_bytes: usize,
    hidden: usize,
    elements: usize,

    /// Device score plane used by CUDA's unmasked tiled F32 attention.
    /// Admission and dispatch must select the same row tile and byte ceiling.
    pub fn cudaF32(batch: usize, sequence: usize, heads: usize, dim: usize) !UnmaskedAttentionTile {
        return init(batch, sequence, heads, dim, if (dim == 72) 256 else 512, 64 * 1024 * 1024);
    }

    pub fn init(batch: usize, sequence: usize, heads: usize, dim: usize, preferred_rows: usize, score_limit: usize) !UnmaskedAttentionTile {
        if (batch == 0 or sequence == 0 or heads == 0 or dim == 0 or preferred_rows == 0) return error.InvalidShape;
        const hidden = try std.math.mul(usize, heads, dim);
        const elements = try std.math.mul(usize, try std.math.mul(usize, batch, sequence), hidden);
        const score_row = try std.math.mul(usize, try std.math.mul(usize, heads, sequence), @sizeOf(f32));
        const available = @min(sequence, @min(preferred_rows, score_limit / score_row));
        if (available == 0) return error.InsufficientWorkspace;
        const tile = std.math.floorPowerOfTwo(usize, available);
        const score_bytes = try std.math.mul(usize, score_row, tile);
        return .{ .tile_rows = tile, .score_elements = score_bytes / 4, .score_bytes = score_bytes, .hidden = hidden, .elements = elements };
    }
};

test "unmasked attention tiles bound score storage and preserve tail geometry" {
    const plan = try UnmaskedAttentionTile.init(2, 513, 12, 64, 128, 64 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 128), plan.tile_rows);
    try std.testing.expectEqual(@as(usize, 2 * 513 * 768), plan.elements);
    try std.testing.expectEqual(@as(usize, 12 * 128 * 513 * 4), plan.score_bytes);
    const bounded = try UnmaskedAttentionTile.init(1, 8192, 32, 128, 128, 64 * 1024 * 1024);
    try std.testing.expectEqual(@as(usize, 64), bounded.tile_rows);
    try std.testing.expect(bounded.score_bytes <= 64 * 1024 * 1024);
    try std.testing.expectError(error.InsufficientWorkspace, UnmaskedAttentionTile.init(1, 513, 12, 64, 128, 1));
    try std.testing.expectError(error.InvalidShape, UnmaskedAttentionTile.init(0, 513, 12, 64, 128, 1));
    try std.testing.expectError(error.Overflow, UnmaskedAttentionTile.init(2, std.math.maxInt(usize), 12, 64, 128, 64 * 1024 * 1024));
}

test "contiguous row partitions account for every row without summing unchecked lengths" {
    try validateRowPartition(&.{ 3, 1, 5 }, 9);
    try std.testing.expectError(error.InvalidShape, validateRowPartition(&.{}, 0));
    try std.testing.expectError(error.InvalidShape, validateRowPartition(&.{ 3, 0, 6 }, 9));
    try std.testing.expectError(error.InvalidShape, validateRowPartition(&.{ 3, 5 }, 9));
    try std.testing.expectError(error.InvalidShape, validateRowPartition(&.{ std.math.maxInt(usize), 1 }, std.math.maxInt(usize)));
}
