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

//! GLiDE paths of `CudaCompute`.
//!
//! Only GLiDE-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const gated_projection = @import("../../../gated_projection.zig");
const buffer_mod = @import("../../../buffer.zig");
const linalg = @import("inference_linalg");
const ops = @import("../../../../ops.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const tensor_mod = @import("../../../../../backends/tensor.zig");
const cuda_compute = @import("../../../cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const CudaTensor = cuda_compute.CudaTensor;
const OwnedF32Output = cuda_compute.OwnedF32Output;
const SourceLinearTemporary = cuda_compute.SourceLinearTemporary;
const allocDecoderOperationScratch = cuda_compute.allocDecoderOperationScratch;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const allocUninitF32ShapeOp = cuda_compute.allocUninitF32ShapeOp;
const checkedMul = cuda_compute.checkedMul;
const copyFromDeviceTracked = cuda_compute.copyFromDeviceTracked;
const cublasLtWorkspace = cuda_compute.cublasLtWorkspace;
const encoderLocalAttention = cuda_compute.encoderLocalAttention;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const freeTensor = cuda_compute.freeTensor;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const sliceRows2DOp = cuda_compute.sliceRows2DOp;
const tensorFromCt = cuda_compute.tensorFromCt;
const uploadTempU32 = cuda_compute.uploadTempU32;

/// GLiDE state carried by `CudaCompute.glide`.
pub const State = struct {
    cuda: bool = false,
    // The 16-token fused grouped schedule is qualified on SM121.
    grouped_chunk16: bool = false,
    gb10_gate_up_workspace: bool = false,
    gb10_long_temp_cache: bool = false,
    gb10_vision_attention: bool = false,
    // This session preserved the original BF16 projections at upload.
    multimodal_bf16: bool = false,
    bf16_vision_hd64: bool = false,
    vision_cudnn_default: bool = true,
    vision_byte_welford: bool = false,
    stream_mapped_upload: bool = false,
    attention: @import("attention.zig").Module = .{},
    /// Unmasked flash attention for square segments (no N^2 workspace, no
    /// cuDNN). `ANTFLY_GLIDE_CUDA_FLASH_ATTENTION=0` leaves them to the flash
    /// graph and the dense tiles.
    flash: @import("../../../unmasked_gqa_flash.zig").Module = .{},
    square_flash: bool = true,
    delta: @import("delta.zig").Module = .{},
    activation: @import("activation.zig").Module = .{},
    request_shape: ?[3]usize = null,

    fn preferVisionCudnn(self: *const State, head_dim: usize) bool {
        // For the BF16 layer comparison, use reverse 128-key tiles to
        // match the publisher's probability rounding on head dimension 64.
        return self.vision_cudnn_default or (head_dim == 64 and !self.vision_byte_welford);
    }
};

const InputNorm = ops.GatedFfnNoBiasRequest.InputNorm;

// Both fan-out projections and the gated FFN have a single F16 consumer
// layout. Keep the F32 row reduction and round once into that layout.
fn prepareProjectionInput(self: *CudaCompute, input: *const CudaTensor, pre_norm: ?InputNorm, rows: usize, hidden: usize) !bool {
    const pre = pre_norm orelse return true;
    if (self.ctx.info.compute_major != 12 or self.ctx.info.compute_minor != 1 or rows < 128) return false;
    const norm = tensorFromCt(pre.weight);
    if (norm.strict_resident_training or input.strict_resident_training or norm.quant_type != null or norm.dtype != .f32) return false;
    try ensureCount(norm, hidden);
    if (norm.buffer.ptr == 0 or norm.buffer.len < hidden * @sizeOf(f32) or
        !std.math.isFinite(pre.eps) or pre.eps <= 0 or !std.math.isFinite(pre.offset)) return error.InvalidShape;
    try self.lighton.activation.init(&self.ctx);
    return true;
}

fn stageProjectionInput(self: *CudaCompute, dst: buffer_mod.DeviceBuffer, src: buffer_mod.DeviceBuffer, pre_norm: ?InputNorm, rows: usize, hidden: usize) !void {
    if (pre_norm) |pre| {
        const offset = if (std.math.approxEqAbs(f32, pre.offset, 0, 1e-6)) 0 else pre.offset;
        try self.lighton.activation.runRmsF16(&self.ctx, .{ dst.ptr, src.ptr, tensorFromCt(pre.weight).buffer.ptr }, @intCast(rows), @intCast(hidden), pre.eps, offset);
    } else {
        try self.kernels.launchF32ToF16(&self.ctx, dst, src, rows * hidden);
    }
}

/// GLiDE's four independent DeltaNet projections consume the same input.
/// Stage it once without concatenating weights or changing GEMM arithmetic.
pub fn glideDeltaProjections(cb: *const ops.ComputeBackend, input_ct: CT, pre_norm: ?InputNorm, weights: [4]CT, widths: [4]usize, rows: usize, hidden: usize) !?[4]CT {
    const expected_widths: [4]usize = switch (hidden) {
        1024, 2048 => .{ 6144, 2048, 16, 16 },
        2560 => .{ 8192, 4096, 32, 32 },
        5120 => .{ 10240, 6144, 48, 48 },
        else => return null,
    };
    if (!std.mem.eql(usize, &widths, &expected_widths)) return null;
    return sharedProjections(4, cb, input_ct, pre_norm, weights, widths, rows, hidden);
}

/// Stage one normalized operand for a set of independent projections.
/// Keep checkpoint weights separate and retain each GEMM's original shape.
pub fn sharedProjections(comptime count: usize, cb: *const ops.ComputeBackend, input_ct: CT, pre_norm: ?InputNorm, weights: [count]CT, widths: [count]usize, rows: usize, hidden: usize) !?[count]CT {
    if (hidden == 0 or hidden > 16384) return null;
    for (widths) |width| if (width == 0 or width > 32768) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!self.glide.cuda or self.strict_f32_weights or self.cublaslt == null or
        rows == 0 or rows > sharedRowLimit() or (rows < 256 and hidden != 5120 and !(self.glide.grouped_chunk16 and rows >= 128)) or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        platform.env.getenvBool("ANTFLY_GLIDE_CUDA_DISABLE_SHARED_PROJECTIONS")) return null;
    const input = tensorFromCt(input_ct);
    try ensureF32(input);
    try ensureCount(input, rows * hidden);
    if (input.buffer.ptr == 0 or input.buffer.len < rows * hidden * 4) return error.InvalidShape;
    for (weights, widths) |weight_ct, width| {
        const weight = tensorFromCt(weight_ct);
        if (weight.quant_type != null or weight.dtype != .f16) return null;
        try ensureCount(weight, hidden * width);
        if (weight.buffer.ptr == 0 or weight.buffer.len < hidden * width * 2) return error.InvalidShape;
    }
    if (!try prepareProjectionInput(self, input, pre_norm, rows, hidden)) return null;
    var staged = try allocDecoderOperationScratch(self, rows, try checkedMul(try checkedMul(rows, hidden), 2));
    defer releaseDeviceBuffer(self, &staged);
    var result: [count]CT = undefined;
    var initialized: usize = 0;
    errdefer for (result[0..initialized]) |value| cb.free(value);
    try stageProjectionInput(self, staged, input.buffer, pre_norm, rows, hidden);
    for (weights, widths, &result) |weight, width, *out| {
        out.* = (try allocUninitF32ShapeOp(self, &.{ @intCast(rows), @intCast(width) })).?;
        initialized += 1;
        try self.cublaslt.?.matmulF16WeightF32Out(&self.ctx, tensorFromCt(out.*).buffer, staged, tensorFromCt(weight).buffer, cublasLtWorkspace(self), rows, hidden, width);
        self.stats.f16_cublaslt_linear_calls += 1;
    }
    self.stats.f16_cublaslt_activation_staging_calls += 1;
    return result;
}

/// Rows the staged F16 projections and the residual output projection
/// (`gated_projection.Residual`) take: every row the recurrence takes
/// (262,144). They were first qualified to 16,384; past it the Decider
/// projected each weight from its own F32-to-F16 conversion, and staging
/// the input once took 38,912 tokens from 8.06 to 7.08 s with the same
/// probabilities. `ANTFLY_GLIDE_CUDA_SHARED_ROWS` lowers it.
pub fn sharedRowLimit() usize {
    const raw = platform.env.getenvUsize("ANTFLY_GLIDE_CUDA_SHARED_ROWS") orelse return 262144;
    return @min(raw, 262144);
}

/// `ComputeBackend.linearNoBiasQuad`: the four projections stage their
/// shared input once (`sharedProjections`).
pub fn linearNoBiasQuadOp(ctx: *anyopaque, input: CT, weights: []const CT, rows: usize, in_dim: usize, out_dims: []const usize) anyerror!?ops.LinearNoBiasQuadResult {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (weights.len != 4 or out_dims.len != 4) return error.InvalidTensorShape;
    const cb = self.computeBackend();
    const out = (try sharedProjections(4, &cb, input, null, weights[0..4].*, out_dims[0..4].*, rows, in_dim)) orelse return null;
    return .{ .first = out[0], .second = out[1], .third = out[2], .fourth = out[3] };
}

/// `linearNoBiasQkv` of a GLiDE context: one staged input for the three.
pub fn linearNoBiasQkvShared(self: *CudaCompute, input: CT, q_weight: CT, k_weight: CT, v_weight: CT, rows: usize, in_dim: usize, q_out_dim: usize, kv_out_dim: usize) !?ops.LinearNoBiasTripleResult {
    if (!self.glide.cuda) return null;
    const cb = self.computeBackend();
    const out = (try sharedProjections(3, &cb, input, null, .{ q_weight, k_weight, v_weight }, .{ q_out_dim, kv_out_dim, kv_out_dim }, rows, in_dim)) orelse return null;
    return .{ .first = out[0], .second = out[1], .third = out[2] };
}

// The 13.0 Lt heuristic picks a faster FP16 gate/up algorithm on SM121
// when these FFN tiles can offer workspace. The down GEMM prefers the
// ordinary heuristic. A new backend or different dimensions keep its policy.
pub fn gateUpWorkspaceBytes(qualified: bool, rows: usize, hidden: usize, intermediate: usize) usize {
    return if (qualified and rows >= 704 and rows <= 832 and hidden == 5120 and intermediate == 17408)
        32 * 1024 * 1024
    else
        0;
}

/// The tiled FFN works a row tile at a time; its bound is the Qwen3.5
/// backbones' 262,144 positions, not the scratch.
pub const max_ffn_rows: usize = 262144;

pub fn glideGatedFfnNoBias(self: *CudaCompute, request: *const ops.GatedFfnNoBiasRequest) !?CT {
    if (!self.glide.cuda or self.strict_f32_weights or self.cublaslt == null or
        platform.env.getenvBool("ANTFLY_GLIDE_CUDA_DISABLE_TILED_FFN") or
        request.activation != .silu or request.rows == 0 or request.rows > max_ffn_rows or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return null;
    const rows = request.rows;
    const hidden = request.hidden_size;
    const intermediate = request.intermediate_size;
    if (!((hidden == 1024 and intermediate == 3584) or (hidden == 2048 and intermediate == 6144) or (hidden == 2560 and intermediate == 9216) or (hidden == 5120 and intermediate == 17408))) return null;
    const input = tensorFromCt(request.input);
    try ensureF32(input);
    const input_count = try checkedMul(rows, hidden);
    try ensureCount(input, input_count);
    if (input.buffer.ptr == 0 or input.buffer.len < input_count * 4) return error.InvalidShape;
    const gate = tensorFromCt(request.gate_weight);
    const up = tensorFromCt(request.up_weight);
    const down = tensorFromCt(request.down_weight);
    const weight_count = hidden * intermediate;
    for ([_]*const CudaTensor{ gate, up, down }) |weight| {
        if (weight.quant_type != null or weight.dtype != .f16) return null;
        try ensureCount(weight, weight_count);
        if (weight.buffer.ptr == 0 or weight.buffer.len < weight_count * 2) return error.InvalidShape;
    }
    if (!try prepareProjectionInput(self, input, request.preNormResidual(), rows, hidden)) return null;
    // Scratch is bounded by a row tile, independent of packed batch length.
    // Gate/up share one input conversion and the F32 activation never escapes.
    // Larger decoder weights exceed L4's cache; larger row tiles amortize
    // their reads while keeping the activation workspace explicitly bounded.
    const workspace = cublasLtWorkspace(self);
    const can_panel = gated_projection.supported(&self.ctx, &self.cublaslt.?) and workspace.len == 0 and
        gate.buffer.ptr % 256 == 0 and up.buffer.ptr % 256 == 0;
    const default_tile = if (can_panel)
        gated_projection.rowLimit(rows, hidden, intermediate, cuda_compute.cudaTempCacheBudgetBytes(self))
    else
        4096;
    const limit = platform.env.getenvUsize("ANTFLY_GLIDE_CUDA_FFN_TILE_ROWS") orelse default_tile;
    if (limit == 0 or limit > 4096) return error.InvalidShape;
    const tile = @min(rows, limit);
    const gate_up_bytes = gateUpWorkspaceBytes(self.glide.gb10_gate_up_workspace, tile, hidden, intermediate);
    const columns = if (can_panel and gate_up_bytes == 0)
        gated_projection.panelWidth(tile, hidden, intermediate)
    else
        intermediate;
    const blocked = columns != intermediate;
    if (blocked) try self.lighton.activation.init(&self.ctx);
    const layout = if (blocked)
        try CudaCompute.DenseFfnProgram.Layout.initPanels(tile, hidden, intermediate, columns)
    else
        try CudaCompute.DenseFfnProgram.Layout.init(tile, hidden, intermediate, gate_up_bytes);
    const capture = if (self.execution_scope != null) try SourceLinearTemporary.preflightCapture(self) else false;
    var output = try OwnedF32Output.alloc2(self, rows, hidden, input_count);
    defer output.deinit();
    const vendor_offset = std.mem.alignForward(usize, layout.scratch_bytes, buffer_mod.DeviceBuffer.allocation_alignment);
    const temporary_bytes = try std.math.add(usize, vendor_offset, layout.vendor_bytes);
    var temporary = try SourceLinearTemporary.acquireCachedOrDeclared(self, temporary_bytes, capture);
    defer temporary.deinit(self);
    const staged = try temporary.bank.borrowRange(0, tile * hidden * @sizeOf(f16));
    const activated = try temporary.bank.borrowRange(layout.activation_offset, tile * intermediate * @sizeOf(f16));
    const gate_values = try temporary.bank.borrowRange(layout.gate_offset, tile * columns * @sizeOf(f32));
    const up_values = try temporary.bank.borrowRange(layout.up_offset, gate_values.len);
    const gate_up_workspace = if (gate_up_bytes != 0) try temporary.bank.borrowRange(vendor_offset, gate_up_bytes) else workspace;
    var first: usize = 0;
    while (first < rows) : (first += tile) {
        const count = @min(tile, rows - first);
        const source = try input.buffer.borrowRange(first * hidden * 4, count * hidden * 4);
        const target = try output.buffer.borrowRange(first * hidden * 4, count * hidden * 4);
        try stageProjectionInput(self, staged, source, request.preNormResidual(), count, hidden);
        if (blocked) {
            const panels = gated_projection.Panels{
                .rows = count,
                .hidden = hidden,
                .intermediate = intermediate,
                .columns = columns,
                .input = staged,
                .output = activated,
                .weights = .{ gate.buffer, up.buffer },
                .projections = .{ gate_values, up_values },
            };
            try panels.run(&self.ctx, &self.cublaslt.?, &self.lighton.activation);
        } else {
            const gate_up = if (count == tile) gate_up_workspace else workspace;
            try self.cublaslt.?.matmulF16WeightF32Out(&self.ctx, gate_values, staged, gate.buffer, gate_up, count, hidden, intermediate);
            try self.cublaslt.?.matmulF16WeightF32Out(&self.ctx, up_values, staged, up.buffer, gate_up, count, hidden, intermediate);
            try self.glide.activation.run(&self.ctx, .{ activated.ptr, gate_values.ptr, up_values.ptr }, @intCast(count * intermediate));
        }
        if (request.preNormResidual() != null) {
            try self.cublaslt.?.matmulF16WeightResidualF32Out(&self.ctx, target, activated, down.buffer, source, workspace, count, intermediate, hidden);
        } else {
            try self.cublaslt.?.matmulF16WeightF32Out(&self.ctx, target, activated, down.buffer, workspace, count, intermediate, hidden);
        }
        self.stats.f16_cublaslt_activation_staging_calls += 1;
        self.stats.f16_cublaslt_linear_calls += 2 * (intermediate / columns) + 1;
        self.stats.launch_elementwise += intermediate / columns;
    }
    return output.intoTensor();
}

/// GLiDE's encoder projects packed rows, then reuses the existing local/global
/// ModernBERT kernels independently for each row. A pruned query is staged at
/// its original position, preserving the same local-window semantics.
pub fn glideEncoderSegmentAttention(ctx: *anyopaque, q: CT, k: CT, v: CT, request: *const ops.SegmentAttention) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (!self.glide.cuda or request.head_dim != 64) return null;
    const r = request.*;
    if (r.queries == 0 or r.keys == 0 or r.num_heads == 0 or
        r.ranges.len != try checkedMul(r.queries, 6) or
        r.query_positions.len != r.queries or r.key_positions.len != r.keys) return error.InvalidShape;
    const width = try checkedMul(r.num_heads, 64);
    if (width > std.math.maxInt(i32) or r.queries > std.math.maxInt(i32) or r.keys > std.math.maxInt(i32)) return error.InvalidShape;
    for ([_]CT{ q, k, v }, [_]usize{ r.queries, r.keys, r.keys }) |input, rows| {
        const count = try checkedMul(rows, width);
        try ensureF32(tensorFromCt(input));
        try ensureCount(tensorFromCt(input), count);
        if (tensorFromCt(input).buffer.ptr == 0 or tensorFromCt(input).buffer.len < try checkedMul(count, 4)) return error.InvalidShape;
    }
    // Validate every row before submitting any work. General tree masks keep
    // the existing fallback; the encoder's row layout is contiguous.
    var first: usize = 0;
    while (first < r.queries) {
        const ranges = r.ranges[first * 6 ..][0..6];
        for (0..3) |i| if (ranges[i * 2] > ranges[i * 2 + 1] or ranges[i * 2 + 1] > r.keys) return error.InvalidShape;
        if (ranges[0] >= ranges[1] or ranges[1] > r.keys) return error.InvalidShape;
        if (ranges[2] != ranges[3] or ranges[4] != ranges[5]) return null;
        var end = first + 1;
        while (end < r.queries and std.mem.eql(u32, ranges, r.ranges[end * 6 ..][0..6])) : (end += 1) {}
        const length = ranges[1] - ranges[0];
        if (length > 8192) return null;
        if (end - first != length and end - first != 1) return null;
        for (r.key_positions[ranges[0]..ranges[1]], 0..) |position, i| if (position != i) return error.InvalidShape;
        for (r.query_positions[first..end], 0..) |position, i| {
            if (position < 0 or position >= length) return error.InvalidShape;
            if (end - first != 1 and position != i) return error.InvalidShape;
        }
        first = end;
    }
    const output = (try allocUninitF32ShapeOp(self, &.{ @intCast(r.queries), @intCast(width) })).?;
    errdefer freeTensor(self, output);
    first = 0;
    while (first < r.queries) {
        const ranges = r.ranges[first * 6 ..][0..6];
        var end = first + 1;
        while (end < r.queries and std.mem.eql(u32, ranges, r.ranges[end * 6 ..][0..6])) : (end += 1) {}
        const length = ranges[1] - ranges[0];
        const q_view = try sliceRows2DOp(self, q, first, end - first, width);
        defer freeTensor(self, q_view);
        const k_view = try sliceRows2DOp(self, k, ranges[0], length, width);
        defer freeTensor(self, k_view);
        const v_view = try sliceRows2DOp(self, v, ranges[0], length, width);
        defer freeTensor(self, v_view);
        const pruned = end - first != length;
        const row_query = if (pruned) (try allocUninitF32ShapeOp(self, &.{ @intCast(length), @intCast(width) })).? else q_view;
        defer if (pruned) freeTensor(self, row_query);
        const readout: usize = @intCast(r.query_positions[first]);
        if (pruned) {
            try self.kernels.launchFillF32(&self.ctx, tensorFromCt(row_query).buffer, length * width, 0);
            const target = try tensorFromCt(row_query).buffer.borrowRange(readout * width * 4, width * 4);
            try copyFromDeviceTracked(self, target, tensorFromCt(q_view).buffer, width * 4);
        }
        const mask = try self.allocator.alloc(i64, length);
        defer self.allocator.free(mask);
        @memset(mask, 1);
        const result = try encoderLocalAttention(self, row_query, k_view, v_view, mask, 1, length, r.num_heads, 64, @min(r.window, length));
        defer freeTensor(self, result);
        const bytes = (end - first) * width * 4;
        const target = try tensorFromCt(output).buffer.borrowRange(first * width * 4, bytes);
        const source = try tensorFromCt(result).buffer.borrowRange(if (pruned) readout * width * 4 else 0, bytes);
        try copyFromDeviceTracked(self, target, source, bytes);
        first = end;
    }
    return output;
}

const GlideDenseLayout = struct {
    offsets: [6]usize,
    sizes: [6]usize,
    total: usize,
    tile: usize,
    padded_keys: usize,
    per_group: bool,
};

fn glideDenseLayout(heads: usize, kv_heads: usize, keys: usize, queries: usize, limit: usize, allow_group: bool) !?GlideDenseLayout {
    // Aligned K/V leading dimensions admit tensor-core GEMMs even for odd
    // prompt lengths. Padding never participates in the softmax denominator.
    const padded_keys = (try std.math.add(usize, keys, 15)) & ~@as(usize, 15);
    const kv = try checkedMul(try checkedMul(kv_heads, padded_keys), 512);
    const fixed = try checkedMul(kv, 2);
    if (fixed >= limit) return null;
    // Reuse one score/probability plane across KV groups. At 2048 keys
    // and four query heads per group this limits that pair to 6 MiB.
    const per_group = allow_group and keys >= 1024 and keys <= 8192 and queries >= 128;
    const score_heads = if (per_group) heads / kv_heads else heads;
    const per_query = try std.math.add(usize, try checkedMul(heads, 1536), try checkedMul(score_heads, try checkedMul(padded_keys, 6)));
    // Reserve alignment slop for six independently aligned regions.
    if (limit - fixed <= 1536) return null;
    // Compact K/V and smaller long-prompt score tiles reduce cache pressure.
    // Shorter contexts retain larger GEMMs to amortize launch overhead.
    // A four-head group at 4,096 keys needs 9 MiB for 96 rows.
    // Larger planes compete with K and V for cache residency.
    const tile_limit: usize = if (per_group)
        (if (keys <= 1024) 256 else if (keys <= 3072 or keys > 4096) 128 else if (score_heads == 6) 64 else 96)
    else if (keys <= 3072) 256 else 128;
    const tile = @min(@min(queries, tile_limit), (limit - fixed - 1536) / per_query);
    if (tile == 0) return null;
    const q = try checkedMul(try checkedMul(heads, tile), 512);
    const scores = try checkedMul(try checkedMul(score_heads, tile), padded_keys);
    var result = GlideDenseLayout{ .offsets = undefined, .sizes = .{ q, kv, kv, scores * 4, scores * 2, q * 2 }, .total = 0, .tile = tile, .padded_keys = padded_keys, .per_group = per_group };
    for (&result.offsets, result.sizes) |*offset, size| {
        result.total = std.mem.alignForward(usize, result.total, 256);
        offset.* = result.total;
        result.total = try std.math.add(usize, result.total, size);
    }
    return result;
}

/// One square segment (every query row sees every key of it) through the
/// unmasked flash kernel: the segment's keys and values are rounded once to
/// F16 rows, the query inside the kernel. False leaves the segment to the
/// flash graph and the dense tiles.
fn squareSegmentFlashAttention(self: *CudaCompute, q: CT, k: CT, v: CT, output: CT, request: *const ops.SegmentAttentionGrouped, row: usize, key_start: usize, keys: usize) !bool {
    const flash = @import("../../../unmasked_gqa_flash.zig");
    const a = request.visibility;
    if (!self.glide.square_flash or !platform.env.getenvBoolDefault("ANTFLY_GLIDE_CUDA_FLASH_ATTENTION", true) or
        !flash.supported(self.ctx.info.compute_major, self.ctx.info.driver_version, a.num_heads, request.num_kv_heads, a.head_dim)) return false;
    const q_stride = a.num_heads * 256 * 4;
    const kv_width = request.num_kv_heads * 256;
    const kv_count = try checkedMul(keys, kv_width);
    var halves: [2]buffer_mod.DeviceBuffer = .{ .{}, .{} };
    defer for (&halves) |*buffer| releaseDeviceBuffer(self, buffer);
    for (&halves, [_]CT{ k, v }) |*buffer, source| {
        buffer.* = try allocOperationScratch(self, try checkedMul(kv_count, @sizeOf(u16)));
        try self.kernels.launchF32ToF16(&self.ctx, buffer.*, try tensorFromCt(source).buffer.borrowRange(key_start * kv_width * 4, kv_count * 4), kv_count);
    }
    return self.glide.flash.run(&self.ctx, .{
        .out = try tensorFromCt(output).buffer.borrowRange(row * q_stride, keys * q_stride),
        .q = try tensorFromCt(q).buffer.borrowRange(row * q_stride, keys * q_stride),
        .k = halves[0],
        .v = halves[1],
        .rows = keys,
        .keys = keys,
        .heads = a.num_heads,
        .kv_heads = request.num_kv_heads,
        .dim = 256,
        .scale = request.score_scale,
    });
}

fn glideDenseAttention(self: *CudaCompute, q: CT, k: CT, v: CT, output: CT, request: *const ops.SegmentAttentionGrouped) !bool {
    if (self.cublaslt == null or self.strict_f32_weights or platform.env.getenvBool("ANTFLY_GLIDE_CUDA_NO_DENSE_ATTENTION")) return false;
    const a = request.visibility;
    const allow_group = gated_projection.supported(&self.ctx, &self.cublaslt.?) and a.num_heads / request.num_kv_heads <= 8;
    // The dense tiles cover a single contiguous bidirectional row. General
    // disjoint visibility stays on the streaming kernel without an N^2 mask.
    var row: usize = 0;
    while (row < a.queries) {
        const ranges = a.ranges[row * 6 ..][0..6];
        if (ranges[0] == ranges[1] or ranges[2] != ranges[3] or ranges[4] != ranges[5]) return false;
        var end = row + 1;
        while (end < a.queries and std.mem.eql(u32, ranges, a.ranges[end * 6 ..][0..6])) : (end += 1) {}
        const keys = ranges[1] - ranges[0];
        // Square segments past the dense tiles' budget can still take the
        // flash graph below; a decline there falls back to the tiled kernel.
        if (try glideDenseLayout(a.num_heads, request.num_kv_heads, keys, end - row, request.workspace_limit_bytes, allow_group)) |layout| {
            if (layout.per_group) try self.lighton.activation.init(&self.ctx);
        } else if (end - row != keys or keys < 2048) return false;
        row = end;
    }
    row = 0;
    while (row < a.queries) {
        const ranges = a.ranges[row * 6 ..][0..6];
        var end = row + 1;
        while (end < a.queries and std.mem.eql(u32, ranges, a.ranges[end * 6 ..][0..6])) : (end += 1) {}
        const keys = ranges[1] - ranges[0];
        if (request.control) |control| try control.check();
        // A pruned readout has fewer queries than visible keys. Only square
        // segments can use the unmasked vendor graph, one graph per range.
        if (end - row == keys and keys >= 2048) {
            const q_stride = a.num_heads * 256 * 4;
            const kv_stride = request.num_kv_heads * 256 * 4;
            if (try squareSegmentFlashAttention(self, q, k, v, output, request, row, ranges[0], keys)) {
                row = end;
                continue;
            }
            // The flash graph's F16 copies of Q, K, V and its output grow with
            // the segment, never with its square: they are half the F32
            // tensors this call already holds. Admit them past the fixed
            // dense-tile budget; the run budget still bounds the allocation.
            const staging_limit = @max(request.workspace_limit_bytes, try checkedMul(keys, 2 * q_stride + 2 * kv_stride));
            if (try cuda_compute.tryDenseGroupedSdpa(self, .{
                .batch = 1,
                .sequence = keys,
                .q_heads = a.num_heads,
                .kv_heads = request.num_kv_heads,
                .dim = 256,
                .scale = request.score_scale,
                .dtype = .f16,
            }, .{
                try tensorFromCt(q).buffer.borrowRange(row * q_stride, keys * q_stride),
                try tensorFromCt(k).buffer.borrowRange(ranges[0] * kv_stride, keys * kv_stride),
                try tensorFromCt(v).buffer.borrowRange(ranges[0] * kv_stride, keys * kv_stride),
            }, try tensorFromCt(output).buffer.borrowRange(row * q_stride, keys * q_stride), staging_limit)) {
                row = end;
                continue;
            }
        }
        // The tiled kernel rewrites every row, including any already written.
        const layout = (try glideDenseLayout(a.num_heads, request.num_kv_heads, keys, end - row, request.workspace_limit_bytes, allow_group)) orelse return false;
        var arena = try allocOperationScratch(self, layout.total);
        defer releaseDeviceBuffer(self, &arena);
        var buffers: [6]buffer_mod.DeviceBuffer = undefined;
        for (&buffers, layout.offsets, layout.sizes) |*buf, offset, size| buf.* = try arena.borrowRange(offset, size);
        var p = @import("attention.zig").DenseParams{
            .q = tensorFromCt(q).buffer.ptr,
            .k = tensorFromCt(k).buffer.ptr,
            .v = tensorFromCt(v).buffer.ptr,
            .out = tensorFromCt(output).buffer.ptr,
            .qp = buffers[0].ptr,
            .kp = buffers[1].ptr,
            .vp = buffers[2].ptr,
            .scores = buffers[3].ptr,
            .probabilities = buffers[4].ptr,
            .op = buffers[5].ptr,
            .query_start = @intCast(row),
            .key_start = ranges[0],
            .queries = 0,
            .keys = keys,
            .heads = @intCast(a.num_heads),
            .kv_heads = @intCast(request.num_kv_heads),
            .scale = request.score_scale,
            .padded_keys = @intCast(layout.padded_keys),
        };
        try self.glide.attention.dense(&self.ctx, 0, p);
        var start = row;
        while (start < end) : (start += layout.tile) {
            if (request.control) |control| try control.check();
            const count = @min(layout.tile, end - start);
            p.query_start = @intCast(start);
            p.queries = @intCast(count);
            try self.glide.attention.dense(&self.ctx, 1, p);
            // Query heads sharing one KV head are adjacent in the packed
            // layout. Flatten them into GEMM rows so each KV matrix is stored
            // once; score/output rows retain their original head order.
            const group_rows = count * (a.num_heads / request.num_kv_heads);
            const q_bytes = group_rows * 256 * 2;
            const kv_bytes = layout.padded_keys * 256 * 2;
            const score_bytes = group_rows * layout.padded_keys * 4;
            const probability_bytes = score_bytes / 2;
            const output_bytes = q_bytes * 2;
            const group_count = if (layout.per_group) @as(usize, 1) else request.num_kv_heads;
            var first: usize = 0;
            while (first < request.num_kv_heads) : (first += group_count) {
                for (first..first + group_count, 0..) |head, local| {
                    const query = try buffers[0].borrowRange(head * q_bytes, q_bytes);
                    const key = try buffers[1].borrowRange(head * kv_bytes, kv_bytes);
                    const scores = try buffers[3].borrowRange(local * score_bytes, score_bytes);
                    try self.cublaslt.?.matmulF16WeightF32Out(&self.ctx, scores, query, key, cublasLtWorkspace(self), group_rows, 256, layout.padded_keys);
                }
                if (layout.per_group) {
                    try self.lighton.activation.softmaxF16(&self.ctx, p.probabilities, p.scores, @intCast(group_rows), p.keys, p.padded_keys, p.scale);
                } else try self.glide.attention.dense(&self.ctx, 2, p);
                for (first..first + group_count, 0..) |head, local| {
                    const probabilities = try buffers[4].borrowRange(local * probability_bytes, probability_bytes);
                    const value = try buffers[2].borrowRange(head * kv_bytes, kv_bytes);
                    const destination = try buffers[5].borrowRange(head * output_bytes, output_bytes);
                    try self.cublaslt.?.matmulF16WeightF32Out(&self.ctx, destination, probabilities, value, cublasLtWorkspace(self), group_rows, layout.padded_keys, 256);
                }
            }
            try self.glide.attention.dense(&self.ctx, 3, p);
        }
        row = end;
    }
    return true;
}

pub fn glideSegmentAttentionGrouped(ctx: *anyopaque, q: CT, k: CT, v: CT, request: *const ops.SegmentAttentionGrouped) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const a = request.visibility;
    if (!self.glide.cuda) return null;
    // This kernel implements global packed ranges, never causal or local masks.
    if (a.head_dim != 256 or a.window != std.math.maxInt(u32) or request.metadata != null) return null;
    if (a.queries == 0 or a.keys == 0 or a.num_heads == 0 or request.num_kv_heads == 0 or
        a.num_heads % request.num_kv_heads != 0 or a.ranges.len != try checkedMul(a.queries, 6) or
        !std.math.isFinite(request.score_scale)) return error.InvalidShape;
    const work = try checkedMul(a.queries, a.num_heads);
    if (work > std.math.maxInt(u32) - 3 or a.keys > std.math.maxInt(u32)) return error.InvalidShape;
    for (0..a.queries) |row| {
        var previous: u32 = 0;
        for (0..3) |segment| {
            const begin = a.ranges[row * 6 + segment * 2];
            const end = a.ranges[row * 6 + segment * 2 + 1];
            if (begin > end or end > a.keys) return error.InvalidShape;
            if (begin != end) {
                if (begin < previous) return error.InvalidShape;
                previous = end;
            }
        }
    }
    const count = try checkedMul(work, 256);
    const kv_count = try checkedMul(try checkedMul(a.keys, request.num_kv_heads), 256);
    if (count > std.math.maxInt(u32) or kv_count > std.math.maxInt(u32) or
        a.queries > std.math.maxInt(i32) or a.num_heads > std.math.maxInt(i32) / 256) return error.InvalidShape;
    for ([_]CT{ q, k, v }, [_]usize{ count, kv_count, kv_count }) |input, expected| {
        try ensureF32(tensorFromCt(input));
        try ensureCount(tensorFromCt(input), expected);
        if (tensorFromCt(input).buffer.ptr == 0 or tensorFromCt(input).buffer.len < try checkedMul(expected, 4)) return error.InvalidShape;
    }
    if (request.control) |control| try control.check();
    const shape = [_]i32{ @intCast(a.queries), @intCast(a.num_heads * 256) };
    const output = (try allocUninitF32ShapeOp(self, &shape)).?;
    errdefer freeTensor(self, output);
    if (try glideDenseAttention(self, q, k, v, output, request)) {
        if (request.control) |control| try control.check();
        return output;
    }
    const ranges = try uploadTempU32(self, a.ranges);
    try self.glide.attention.run(&self.ctx, .{
        .q = tensorFromCt(q).buffer.ptr,
        .k = tensorFromCt(k).buffer.ptr,
        .v = tensorFromCt(v).buffer.ptr,
        .out = tensorFromCt(output).buffer.ptr,
        .ranges = ranges.ptr,
        .queries = @intCast(a.queries),
        .heads = @intCast(a.num_heads),
        .kv_heads = @intCast(request.num_kv_heads),
        .scale = request.score_scale,
    }, !self.strict_f32_weights);
    self.stats.launch_other += 1;
    if (request.control) |control| try control.check();
    return output;
}

test "GLiDE CUDA square segments take the unmasked flash kernel within F16 rounding of an F64 oracle" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    if (!@import("../../../unmasked_gqa_flash.zig").supported(compute.ctx.info.compute_major, compute.ctx.info.driver_version, 16, 4, 256)) return error.SkipZigTest;
    const cb = compute.computeBackend();
    // A short segment the dense tiles take, then a square segment past a
    // 64-row tile and a 32-key tile, at Decider's sixteen heads on four.
    const heads = 16;
    const kv_heads = 4;
    const short = 37;
    const rows = short + 2131;
    const q = try a.alloc(f32, rows * heads * 256);
    defer a.free(q);
    const k = try a.alloc(f32, rows * kv_heads * 256);
    defer a.free(k);
    const v = try a.alloc(f32, rows * kv_heads * 256);
    defer a.free(v);
    var prng = std.Random.DefaultPrng.init(2131);
    const random = prng.random();
    for (q) |*x| x.* = random.floatNorm(f32);
    for (k, v) |*x, *y| {
        x.* = @as(f32, @floatCast(@as(f16, @floatCast(random.floatNorm(f32)))));
        y.* = @as(f32, @floatCast(@as(f16, @floatCast(random.floatNorm(f32)))));
    }
    const ranges = try a.alloc(u32, rows * 6);
    defer a.free(ranges);
    const positions = try a.alloc(i32, rows);
    defer a.free(positions);
    for (0..rows) |row| {
        ranges[row * 6 ..][0..6].* = if (row < short) .{ 0, short, 0, 0, 0, 0 } else .{ short, rows, 0, 0, 0, 0 };
        positions[row] = @intCast(if (row < short) row else row - short);
    }
    const qc = try cb.fromFloat32Shape(q, &.{ rows, heads * 256 });
    defer cb.free(qc);
    const kc = try cb.fromFloat32Shape(k, &.{ rows, kv_heads * 256 });
    defer cb.free(kc);
    const vc = try cb.fromFloat32Shape(v, &.{ rows, kv_heads * 256 });
    defer cb.free(vc);
    const request = ops.SegmentAttentionGrouped{
        .visibility = .{ .ranges = ranges, .query_positions = positions, .key_positions = positions, .queries = rows, .keys = rows, .num_heads = heads, .head_dim = 256 },
        .num_kv_heads = kv_heads,
        .score_scale = 1.0 / 16.0,
    };
    const calls = compute.glide.flash.calls;
    const output = (try glideSegmentAttentionGrouped(&compute, qc, kc, vc, &request)).?;
    defer cb.free(output);
    try std.testing.expectEqual(calls + 1, compute.glide.flash.calls);
    const actual = try cb.toFloat32(output, a);
    defer a.free(actual);
    const scores = try a.alloc(f64, rows);
    defer a.free(scores);
    var worst: f64 = 0;
    for ([_]usize{ 0, short - 1, short, short + 1, short + 63, short + 64, short + 1000, rows - 2, rows - 1 }) |row| {
        const begin: usize = if (row < short) 0 else short;
        const end: usize = if (row < short) short else rows;
        for (0..heads) |head| {
            const kv_head = head / (heads / kv_heads);
            var maximum: f64 = -std.math.inf(f64);
            for (begin..end) |key| {
                var dot: f64 = 0;
                for (0..256) |d| dot += @as(f64, q[(row * heads + head) * 256 + d]) * @as(f64, k[(key * kv_heads + kv_head) * 256 + d]);
                scores[key] = dot / 16.0;
                maximum = @max(maximum, scores[key]);
            }
            var denominator: f64 = 0;
            for (begin..end) |key| {
                scores[key] = @exp(scores[key] - maximum);
                denominator += scores[key];
            }
            for (0..256) |d| {
                var numerator: f64 = 0;
                for (begin..end) |key| numerator += scores[key] * @as(f64, v[(key * kv_heads + kv_head) * 256 + d]);
                worst = @max(worst, @abs(numerator / denominator - @as(f64, actual[(row * heads + head) * 256 + d])));
            }
        }
    }
    // F16 queries and tile probabilities: 3.8e-5 at 2,048 keys standalone.
    try std.testing.expect(worst < 5e-4);
}

test "GLiDE CUDA shared projection staging matches independent projections" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    const cb = compute.computeBackend();
    for ([_]usize{ 1024, 2048, 2560 }) |hidden| {
        compute.glide.grouped_chunk16 = hidden == 2560;
        const rows: usize = if (hidden == 2560) 152 else 257;
        const widths: [4]usize = if (hidden == 2560) .{ 8192, 4096, 32, 32 } else .{ 6144, 2048, 16, 16 };
        const data = try a.alloc(f32, rows * hidden);
        defer a.free(data);
        for (data, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 997)) * 0.079);
        const input = try cb.fromFloat32Shape(data, &.{ @intCast(rows), @intCast(hidden) });
        defer cb.free(input);
        var weights: [4]CT = undefined;
        var loaded: usize = 0;
        defer for (weights[0..loaded]) |weight| cb.free(weight);
        for (widths, 0..) |width, index| {
            const values = try a.alloc(f16, hidden * width);
            defer a.free(values);
            for (values, 0..) |*value, i| value.* = @floatCast(@sin(@as(f32, @floatFromInt((i * 7 + index) % 997)) * 0.71) * 0.025);
            var name_buf: [64]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "glide-projection-{d}-{d}", .{ hidden, index });
            const shape = [_]i64{ @intCast(width), @intCast(hidden) };
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(values), .dtype = .f16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertGlideWeightFromTensor(try a.dupe(u8, name), &tensor);
        }
        // Resident tensor pointers are stable after model loading finishes;
        // insertion can grow the map, so acquire them only after all inserts.
        for (&weights, 0..) |*weight, index| {
            var name_buf: [64]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "glide-projection-{d}-{d}", .{ hidden, index });
            weight.* = try cb.getWeight(name);
            loaded += 1;
        }
        const actual = (try CudaCompute.glideDeltaProjections(&cb, input, null, weights, widths, rows, hidden)).?;
        defer for (actual) |value| cb.free(value);
        for (weights, widths, actual) |weight, width, got| {
            const expected = try cb.linearNoBias(input, weight, rows, hidden, width);
            defer cb.free(expected);
            const want_values = try cb.toFloat32(expected, a);
            defer a.free(want_values);
            const got_values = try cb.toFloat32(got, a);
            defer a.free(got_values);
            for (want_values, got_values) |want, value| try std.testing.expectApproxEqAbs(want, value, 1e-5);
        }
        if (compute.ctx.info.compute_major == 12 and compute.ctx.info.compute_minor == 1) {
            const norm = try cb.fromFloat32(data[0..hidden]);
            defer cb.free(norm);
            const normalized = try cb.rmsNorm(input, norm, hidden, 1e-6);
            defer cb.free(normalized);
            const separate = (try CudaCompute.glideDeltaProjections(&cb, normalized, null, weights, widths, rows, hidden)).?;
            defer for (separate) |value| cb.free(value);
            const fused = (try CudaCompute.glideDeltaProjections(&cb, input, .{ .weight = norm, .eps = 1e-6 }, weights, widths, rows, hidden)).?;
            defer for (fused) |value| cb.free(value);
            for (separate, fused) |ref, value| {
                const expected = try cb.toFloat32(ref, a);
                defer a.free(expected);
                const got = try cb.toFloat32(value, a);
                defer a.free(got);
                try std.testing.expectEqualSlices(f32, expected, got);
            }
        }
        const launches = compute.ctx.stats.kernel_launches;
        var bad = tensorFromCt(input).*;
        // A pooled device allocation can exceed this tensor's logical extent.
        bad.buffer.len = rows * hidden * @sizeOf(f32) - @sizeOf(f32);
        try std.testing.expectError(error.InvalidShape, CudaCompute.glideDeltaProjections(&cb, @ptrCast(&bad), null, weights, widths, rows, hidden));
        compute.strict_f32_weights = true;
        try std.testing.expect((try CudaCompute.glideDeltaProjections(&cb, input, null, weights, widths, rows, hidden)) == null);
        compute.strict_f32_weights = false;
        try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
    }
}

test "GLiDE CUDA packed encoder preserves local global and pruned row attention" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    compute.gliner.encoder_attention = true;
    const cb = compute.computeBackend();
    const keys = 38;
    const heads = 2;
    const width = heads * 64;
    var q: [keys * width]f32 = undefined;
    var k: [keys * width]f32 = undefined;
    var v: [keys * width]f32 = undefined;
    for (&q, &k, &v, 0..) |*query, *key, *value, i| {
        query.* = @sin(@as(f32, @floatFromInt(i)) * 0.037);
        key.* = @cos(@as(f32, @floatFromInt(i)) * 0.019);
        value.* = @sin(@as(f32, @floatFromInt(i)) * 0.021);
    }
    var ranges: [keys * 6]u32 = undefined;
    var positions: [keys]i32 = undefined;
    for (0..keys) |i| {
        ranges[i * 6 ..][0..6].* = if (i < 5) .{ 0, 5, 0, 0, 0, 0 } else .{ 5, keys, 0, 0, 0, 0 };
        positions[i] = @intCast(if (i < 5) i else i - 5);
    }
    const kc = try cb.fromFloat32Shape(&k, &.{ keys, width });
    defer cb.free(kc);
    const vc = try cb.fromFloat32Shape(&v, &.{ keys, width });
    defer cb.free(vc);
    for ([_]bool{ false, true }) |pruned| {
        const queries: usize = if (pruned) 2 else keys;
        var compact_q: [2 * width]f32 = undefined;
        @memcpy(compact_q[0..width], q[2 * width ..][0..width]);
        @memcpy(compact_q[width..], q[37 * width ..][0..width]);
        const q_data: []const f32 = if (pruned) &compact_q else &q;
        const compact_ranges = ranges[2 * 6 ..][0..6].* ++ ranges[37 * 6 ..][0..6].*;
        const compact_positions = [_]i32{ 2, 32 };
        const qc = try cb.fromFloat32Shape(q_data, &.{ @intCast(queries), width });
        defer cb.free(qc);
        for ([_]u32{ 2, std.math.maxInt(u32) }) |window| {
            const request = ops.SegmentAttention{
                .ranges = if (pruned) &compact_ranges else &ranges,
                .query_positions = if (pruned) &compact_positions else &positions,
                .key_positions = &positions,
                .window = window,
                .queries = queries,
                .keys = keys,
                .num_heads = heads,
                .head_dim = 64,
            };
            const expected = try linalg.segmentAttentionHost(a, q_data, &k, &v, request.ranges, request.query_positions, &positions, window, queries, keys, heads, 64);
            defer a.free(expected);
            for ([_]bool{ false, true }) |mixed| {
                compute.gliner.mixed_attention = mixed;
                const output = (try glideEncoderSegmentAttention(&compute, qc, kc, vc, &request)).?;
                defer cb.free(output);
                const actual = try cb.toFloat32(output, a);
                defer a.free(actual);
                for (expected, actual) |want, got| try std.testing.expectApproxEqAbs(want, got, if (mixed) @as(f32, 2e-3) else 3e-6);
            }
            const launches = compute.ctx.stats.kernel_launches;
            positions[keys - 1] = -1;
            try std.testing.expectError(error.InvalidShape, glideEncoderSegmentAttention(&compute, qc, kc, vc, &request));
            positions[keys - 1] = 32;
            var truncated = tensorFromCt(kc).*;
            truncated.buffer.len -= 4;
            try std.testing.expectError(error.InvalidShape, glideEncoderSegmentAttention(&compute, qc, @ptrCast(&truncated), vc, &request));
            compute.glide.cuda = false;
            try std.testing.expect((try glideEncoderSegmentAttention(&compute, qc, kc, vc, &request)) == null);
            compute.glide.cuda = true;
            try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        }
    }
}

test "GLiDE CUDA dense attention workspace remains bounded" {
    const grouped = (try glideDenseLayout(16, 4, 2048, 2048, 64 << 20, true)).?;
    try std.testing.expect(grouped.per_group);
    try std.testing.expectEqual(128, grouped.tile);
    try std.testing.expectEqual(6 << 20, grouped.sizes[3] + grouped.sizes[4]);
    const long = (try glideDenseLayout(16, 4, 4096, 4096, 64 << 20, true)).?;
    try std.testing.expectEqual(96, long.tile);
    try std.testing.expectEqual(9 << 20, long.sizes[3] + long.sizes[4]);
    const wide = (try glideDenseLayout(24, 4, 4096, 4096, 64 << 20, true)).?;
    try std.testing.expectEqual(64, wide.tile);
    try std.testing.expectEqual(96, (try glideDenseLayout(8, 1, 4096, 257, 64 << 20, true)).?.tile);
    const longest = (try glideDenseLayout(24, 4, 8192, 8192, 256 << 20, true)).?;
    try std.testing.expect(longest.per_group and longest.tile == 128 and longest.total <= 256 << 20);
    for ([_]usize{ 1023, 8193 }) |keys| try std.testing.expect(!(try glideDenseLayout(16, 4, keys, 2048, 64 << 20, true)).?.per_group);
    try std.testing.expect(!(try glideDenseLayout(16, 4, 2048, 1, 64 << 20, true)).?.per_group);

    const limit = 256 * 1024 * 1024;
    for ([_]usize{ 1, 17, 129, 5129, 16384, 40000 }) |n| {
        const layout = (try glideDenseLayout(8, 2, n, n, limit, false)).?;
        try std.testing.expectEqual(@as(usize, 0), layout.padded_keys % 16);
        try std.testing.expect(layout.padded_keys >= n and layout.padded_keys - n < 16);
        try std.testing.expect(layout.total <= limit and layout.tile > 0 and layout.tile <= (if (n <= 3072) @as(usize, 256) else 128));
        try std.testing.expectEqual(2 * layout.padded_keys * 256 * @sizeOf(f16), layout.sizes[1]);
        try std.testing.expectEqual(layout.sizes[1], layout.sizes[2]);
        for (layout.offsets, layout.sizes, 0..) |offset, size, i| {
            try std.testing.expectEqual(@as(usize, 0), offset % 256);
            try std.testing.expect(offset + size <= layout.total);
            if (i > 0) try std.testing.expect(offset >= layout.offsets[i - 1] + layout.sizes[i - 1]);
        }
    }
    try std.testing.expect((try glideDenseLayout(8, 8, 40000, 40000, limit, false)) == null);
    try std.testing.expect((try glideDenseLayout(8, 2, 33, 17, 1024, false)) == null);
}

test "GLiDE CUDA compact attention preserves KV groups and query tile tails" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    try checkCompactAttention(&compute, 257);
    try checkCompactAttention(&compute, 2051);
    try checkCompactAttention(&compute, 4095);
    try checkCompactAttention(&compute, 8193);
}

test "GLiDE CUDA dense GQA past 8,192 keys takes the cuDNN flash graph" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    if (compute.cublaslt == null or compute.ctx.info.compute_major != 12 or compute.ctx.info.compute_minor != 1) return error.SkipZigTest;
    // The unmasked flash kernel takes square segments first; this checks the
    // vendor graph behind it.
    compute.glide.square_flash = false;
    const cb = compute.computeBackend();
    // Decider fell to the tiled kernel here: 4.5x the publisher's graph at 38,912 tokens.
    const n = 16384;
    const heads = 16;
    const ranges = try a.alloc(u32, n * 6);
    defer a.free(ranges);
    const pos = try a.alloc(i32, n);
    defer a.free(pos);
    for (0..n) |i| {
        @memcpy(ranges[i * 6 ..][0..6], &[_]u32{ 0, n, 0, 0, 0, 0 });
        pos[i] = @intCast(i);
    }
    // Zero queries weigh every key equally: each head returns its KV group's mean value.
    const values = try a.alloc(f32, n * 4 * 256);
    defer a.free(values);
    for (values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(i / 256 % 4 + 1)) / 4 + (if (i / (4 * 256) % 2 == 0) @as(f32, 0.5) else -0.5);
    const v = try cb.fromFloat32Shape(values, &.{ n, 4 * 256 });
    defer cb.free(v);
    @memset(values, 0);
    const k = try cb.fromFloat32Shape(values, &.{ n, 4 * 256 });
    defer cb.free(k);
    const zeros = try a.alloc(f32, n * heads * 256);
    defer a.free(zeros);
    @memset(zeros, 0);
    const q = try cb.fromFloat32Shape(zeros, &.{ n, heads * 256 });
    defer cb.free(q);
    const req = ops.SegmentAttentionGrouped{ .visibility = .{
        .ranges = ranges,
        .query_positions = pos,
        .key_positions = pos,
        .queries = n,
        .keys = n,
        .num_heads = heads,
        .head_dim = 256,
    }, .num_kv_heads = 4, .score_scale = 0.0625 };
    const before = compute.stats.launch_attention;
    const result = (try glideSegmentAttentionGrouped(&compute, q, k, v, &req)).?;
    defer cb.free(result);
    // Without a cuDNN 9 library the tiled kernels serve every length.
    if (compute.embedding_gemma2.cudnn == null) return error.SkipZigTest;
    std.debug.print("GLiDE long dense GQA cuDNN stats {any}\n", .{compute.embedding_gemma2.cudnn.?.stats_});
    try std.testing.expectEqual(before + 1, compute.stats.launch_attention);
    const actual = try cb.toFloat32(result, a);
    defer a.free(actual);
    for (actual, 0..) |got, i| {
        const group: f32 = @floatFromInt(i / 256 % heads / (heads / 4));
        try std.testing.expectApproxEqAbs((group + 1) / 4, got, 2e-3);
    }
}

test "GLiDE CUDA packed dense GQA keeps segments separate under both workspace limits" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    if (compute.cublaslt == null or platform.env.getenvBool("ANTFLY_GLIDE_CUDA_NO_DENSE_ATTENTION")) return error.SkipZigTest;
    const cb = compute.computeBackend();
    const n = 2048;
    const count = 2 * n;
    var ranges: [count * 6]u32 = @splat(0);
    const pos: [count]i32 = @splat(0);
    for (0..count) |i| {
        ranges[i * 6] = if (i < n) 0 else n;
        ranges[i * 6 + 1] = if (i < n) n else count;
    }
    const values = try a.alloc(f32, count * 4 * 256);
    defer a.free(values);
    for (values, 0..) |*value, i| {
        const head: f32 = @floatFromInt(i / 256 % 4);
        value.* = (head + 1) / 4 * (if (i < values.len / 2) @as(f32, 1) else -1);
    }
    const v = try cb.fromFloat32Shape(values, &.{ count, 4 * 256 });
    defer cb.free(v);
    @memset(values, 0);
    const k = try cb.fromFloat32Shape(values, &.{ count, 4 * 256 });
    defer cb.free(k);
    for ([_]usize{ 16, 24 }) |heads| {
        const zeros = try a.alloc(f32, count * heads * 256);
        defer a.free(zeros);
        @memset(zeros, 0);
        const q = try cb.fromFloat32Shape(zeros, &.{ count, @intCast(heads * 256) });
        defer cb.free(q);
        for ([_]usize{ 24 << 20, 256 << 20 }) |limit| {
            const req = ops.SegmentAttentionGrouped{ .visibility = .{
                .ranges = &ranges,
                .query_positions = &pos,
                .key_positions = &pos,
                .queries = count,
                .keys = count,
                .num_heads = heads,
                .head_dim = 256,
            }, .num_kv_heads = 4, .score_scale = 0.0625, .workspace_limit_bytes = limit };
            const before = compute.stats.launch_attention;
            const result = (try glideSegmentAttentionGrouped(&compute, q, k, v, &req)).?;
            defer cb.free(result);
            if (limit == 24 << 20) try std.testing.expectEqual(before, compute.stats.launch_attention);
            if (limit == 256 << 20 and platform.env.getenvBool("ANTFLY_TEST_REQUIRE_GROUPED_SDPA"))
                try std.testing.expectEqual(before + 2, compute.stats.launch_attention);
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            for (actual, 0..) |got, i| {
                const head: f32 = @floatFromInt(i / 256 % heads / (heads / 4));
                const expected = (head + 1) / 4 * (if (i < actual.len / 2) @as(f32, 1) else -1);
                try std.testing.expectApproxEqAbs(expected, got, 2e-3);
            }
        }
    }
}

fn checkCompactAttention(compute: *CudaCompute, comptime keys: usize) !void {
    const a = std.testing.allocator;
    const cb = compute.computeBackend();
    const queries = 259;
    const heads = 8;
    const dim = 256;
    const q = try a.alloc(f32, queries * heads * dim);
    defer a.free(q);
    for (q, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i % 1319)) * 0.037) * 0.2;
    const qc = try cb.fromFloat32Shape(q, &.{ queries, heads * dim });
    defer cb.free(qc);
    var ranges: [queries * 6]u32 = @splat(0);
    for (0..queries) |row| {
        ranges[row * 6] = if (row < 257) 1 else 3;
        ranges[row * 6 + 1] = if (row < 257) keys - 1 else 36;
    }
    const qp: [queries]i32 = @splat(0);
    const kp: [keys]i32 = @splat(0);
    for ([_]usize{ 1, 2, 8 }) |kv_heads| {
        const k = try a.alloc(f32, keys * kv_heads * dim);
        defer a.free(k);
        const v = try a.alloc(f32, k.len);
        defer a.free(v);
        for (k, v, 0..) |*key, *value, i| {
            key.* = @cos(@as(f32, @floatFromInt(i % 1999)) * 0.019) * 0.3;
            value.* = @sin(@as(f32, @floatFromInt(i % 1733)) * 0.021);
        }
        const kc = try cb.fromFloat32Shape(k, &.{ keys, @intCast(kv_heads * dim) });
        defer cb.free(kc);
        const vc = try cb.fromFloat32Shape(v, &.{ keys, @intCast(kv_heads * dim) });
        defer cb.free(vc);
        const request = ops.SegmentAttentionGrouped{ .visibility = .{
            .ranges = &ranges,
            .query_positions = &qp,
            .key_positions = &kp,
            .queries = queries,
            .keys = keys,
            .num_heads = heads,
            .head_dim = dim,
        }, .num_kv_heads = kv_heads, .score_scale = 0.0625 };
        compute.strict_f32_weights = true;
        const reference = (try glideSegmentAttentionGrouped(compute, qc, kc, vc, &request)).?;
        defer cb.free(reference);
        compute.strict_f32_weights = false;
        const before = compute.lighton.activation.calls;
        const output = (try glideSegmentAttentionGrouped(compute, qc, kc, vc, &request)).?;
        defer cb.free(output);
        if (keys >= 2051 and compute.cublaslt != null and gated_projection.supported(&compute.ctx, &compute.cublaslt.?) and
            !platform.env.getenvBool("ANTFLY_GLIDE_CUDA_NO_DENSE_ATTENTION"))
        {
            // Two complete tiles and a partial tail, followed by a short
            // segment that must retain the ordinary all-heads path.
            try std.testing.expectEqual(before + 3 * kv_heads, compute.lighton.activation.calls);
        }
        const expected = try cb.toFloat32(reference, a);
        defer a.free(expected);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (expected, actual) |want, got| try std.testing.expectApproxEqAbs(want, got, 2e-3);
    }
}

test "GLiDE CUDA grouped attention matches dense oracle and rejects invalid work before launch" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.glide.cuda = true;
    const cb = compute.computeBackend();
    const queries = 3;
    const keys = 36;
    const heads = 8;
    const kv_heads = 2;
    const dim = 256;
    const q = try a.alloc(f32, queries * heads * dim);
    defer a.free(q);
    const k = try a.alloc(f32, keys * kv_heads * dim);
    defer a.free(k);
    const v = try a.alloc(f32, k.len);
    defer a.free(v);
    for (q, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.037);
    for (k, v, 0..) |*key, *value, i| {
        key.* = @cos(@as(f32, @floatFromInt(i)) * 0.019);
        value.* = @sin(@as(f32, @floatFromInt(i)) * 0.021);
    }
    const expanded_k = try a.alloc(f32, keys * heads * dim);
    defer a.free(expanded_k);
    const expanded_v = try a.alloc(f32, expanded_k.len);
    defer a.free(expanded_v);
    for (0..keys) |row| for (0..heads) |h| {
        const source = (row * kv_heads + h / 4) * dim;
        const target = (row * heads + h) * dim;
        @memcpy(expanded_k[target..][0..dim], k[source..][0..dim]);
        @memcpy(expanded_v[target..][0..dim], v[source..][0..dim]);
    };
    var ranges = [_]u32{ 0, 1, 0, 0, 0, 0, 1, 34, 0, 0, 0, 0, 34, 36, 0, 0, 0, 0 };
    const qp = [_]i32{ 0, 32, 1 };
    const kp: [keys]i32 = @splat(0);
    const expected = try linalg.segmentAttentionHost(a, q, expanded_k, expanded_v, &ranges, &qp, &kp, std.math.maxInt(u32), queries, keys, heads, dim);
    defer a.free(expected);
    const qc = try cb.fromFloat32Shape(q, &.{ queries, heads * dim });
    defer cb.free(qc);
    const kc = try cb.fromFloat32Shape(k, &.{ keys, kv_heads * dim });
    defer cb.free(kc);
    const vc = try cb.fromFloat32Shape(v, &.{ keys, kv_heads * dim });
    defer cb.free(vc);
    var request = ops.SegmentAttentionGrouped{ .visibility = .{
        .ranges = &ranges,
        .query_positions = &qp,
        .key_positions = &kp,
        .queries = queries,
        .keys = keys,
        .num_heads = heads,
        .head_dim = dim,
    }, .num_kv_heads = kv_heads, .score_scale = 0.0625 };
    for ([_]bool{ true, false }) |exact| {
        compute.strict_f32_weights = exact;
        const output = (try glideSegmentAttentionGrouped(&compute, qc, kc, vc, &request)).?;
        defer cb.free(output);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (expected, actual) |want, got| try std.testing.expectApproxEqAbs(want, got, if (exact) @as(f32, 3e-6) else 2e-3);
    }
    const launches = compute.ctx.stats.kernel_launches;
    ranges[1] = keys + 1;
    try std.testing.expectError(error.InvalidShape, glideSegmentAttentionGrouped(&compute, qc, kc, vc, &request));
    ranges[1] = 1;
    var truncated = tensorFromCt(kc).*;
    truncated.buffer.len -= 4;
    try std.testing.expectError(error.InvalidShape, glideSegmentAttentionGrouped(&compute, qc, @ptrCast(&truncated), vc, &request));
    request.control = .{ .deadline_ns = 1 };
    try std.testing.expectError(error.Timeout, glideSegmentAttentionGrouped(&compute, qc, kc, vc, &request));
    try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
}

test "GLiDE CUDA GB10 gate and up workspace applies only to the qualified FFN tiles" {
    const bytes = 32 * 1024 * 1024;
    for ([_]usize{ 704, 752, 753, 768, 800, 832 }) |rows| try std.testing.expectEqual(bytes, gateUpWorkspaceBytes(true, rows, 5120, 17408));
    for ([_]usize{ 87, 703, 833, 2088, 4096 }) |rows| try std.testing.expectEqual(0, gateUpWorkspaceBytes(true, rows, 5120, 17408));
    try std.testing.expectEqual(0, gateUpWorkspaceBytes(true, 753, 2048, 6144));
    try std.testing.expectEqual(0, gateUpWorkspaceBytes(false, 753, 5120, 17408));
}

test "GLiDE CUDA vision cuDNN preferences isolate the BF16 layer comparison" {
    const glide = State{};
    const decider = State{ .vision_cudnn_default = false };
    const control = State{ .vision_cudnn_default = false, .vision_byte_welford = true };
    for ([_]usize{ 64, 72 }) |dim| {
        try std.testing.expect(glide.preferVisionCudnn(dim));
        try std.testing.expectEqual(dim == 64, decider.preferVisionCudnn(dim));
        try std.testing.expect(!control.preferVisionCudnn(dim));
    }
}

test "GLiDE CUDA BF16 noncausal attention rescales a partial final key tile before publication" {
    if (comptime !@import("build_options").enable_cuda or !@import("../../../artifact.zig").is_fatbin) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major != 12 or compute.ctx.info.compute_minor != 1) return error.SkipZigTest;
    const cb = compute.computeBackend();
    const n = 132;
    const width = 2 * 64;
    const q: [n * width]f32 = @splat(1);
    var k: [n * width]f32 = undefined;
    var v: [n * width]f32 = undefined;
    for (&k, &v, 0..) |*key, *value, i| {
        key.* = if (i / width < 128) 0.125 else 0;
        value.* = if (i / width < 128) 0 else if (i % width < 64) 1 else -1;
    }
    const qc = try cb.fromFloat32Shape(&q, &.{ n, width });
    defer cb.free(qc);
    const kc = try cb.fromFloat32Shape(&k, &.{ n, width });
    defer cb.free(kc);
    const vc = try cb.fromFloat32Shape(&v, &.{ n, width });
    defer cb.free(vc);
    const out = (try allocUninitF32ShapeOp(&compute, &.{ n, width })).?;
    defer cb.free(out);
    try std.testing.expect(try compute.kernels.launchBshdBf16M16N128Reverse(&compute.ctx, tensorFromCt(out).buffer, tensorFromCt(qc).buffer, tensorFromCt(kc).buffer, tensorFromCt(vc).buffer, 1, n, 2, 64));
    const actual = try cb.toFloat32(out, a);
    defer a.free(actual);
    // The trailing four keys have score 0. Visiting them first leaves
    // their numerator in FP32 when the maximum rises to 1. Forward order
    // would instead narrow exp(-1) to BF16 before the value product.
    const expected: f32 = 4 / (128 * @exp(@as(f32, 1)) + 4);
    for (actual, 0..) |x, i| try std.testing.expectApproxEqAbs(if (i % width < 64) expected else -expected, x, 1e-7);
}

/// GB10 qualification for the shared GLiDE and Decider spatial tower.
pub fn tryVisionAttention(self: *CudaCompute, q_ct: CT, k_ct: CT, v_ct: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) !?CT {
    const hd64 = head_dim == 64;
    if (hd64 and !self.glide.bf16_vision_hd64) return null;
    if (self.glide.gb10_vision_attention and @import("../../../cudnn_sdpa.zig").singleImageVisionShape(batch, seq_len, num_heads, head_dim) and
        !self.ctx.debug_graph_capture_active and !self.debug_cuda_graph_capture_active)
    {
        if (platform.env.getenvBoolDefault("ANTFLY_GLIDE_VISION_CUDNN", self.glide.preferVisionCudnn(head_dim))) {
            if (try cuda_compute.tryReducedVisionCudnnInput(self, tensorFromCt(q_ct), tensorFromCt(k_ct), tensorFromCt(v_ct), null, null, batch, seq_len, num_heads, head_dim, true)) |result| {
                if (self.stats.launch_qwen3vl_vision_attention == 1) std.log.info("glide_cuda_vision_attention backend=cudnn_bf16 rows={d} heads=16 dim={d}", .{ seq_len, head_dim });
                return result;
            }
        }
        if (hd64 and self.kernels.sdpa_bshd_bf16_m16n128_reverse != null) {
            const q = tensorFromCt(q_ct);
            var output = try OwnedF32Output.alloc(self, q.shape, q.elem_count);
            defer output.deinit();
            if (try self.kernels.launchBshdBf16M16N128Reverse(&self.ctx, output.buffer, q.buffer, tensorFromCt(k_ct).buffer, tensorFromCt(v_ct).buffer, batch, seq_len, num_heads, head_dim)) {
                self.stats.launch_attention += 1;
                if (self.stats.launch_qwen3vl_vision_attention == 1) std.log.info("glide_cuda_vision_attention backend=bf16_m16n128_reverse rows={d} heads=16 dim=64", .{seq_len});
                return output.intoTensor();
            }
        }
        if (!hd64 and cuda_compute.cudaF32TiledAttentionEnabled(true)) {
            if (try cuda_compute.tryUnmaskedTiledF32Attention(self, q_ct, k_ct, v_ct, batch, seq_len, num_heads, head_dim, false, true)) |result| {
                if (self.stats.launch_qwen3vl_vision_attention == 1) std.log.info("glide_cuda_vision_attention backend=ordered_f32 rows={d} heads=16 dim=72", .{seq_len});
                return result;
            }
        }
    }
    return null;
}
