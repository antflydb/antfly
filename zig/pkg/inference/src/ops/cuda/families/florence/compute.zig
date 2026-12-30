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

//! Florence-2 paths of `CudaCompute`.
//!
//! Only Florence-2-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const buffer_mod = @import("../../buffer.zig");
const cublaslt_mod = @import("../../cublaslt.zig");
const cuda_enabled = @import("build_options").enable_cuda;
const driver_mod = @import("../../driver.zig");
const ops = @import("../../../ops.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const tensor_mod = @import("../../../../backends/tensor.zig");
const cuda_compute = @import("../../cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const CudaTensor = cuda_compute.CudaTensor;
const OwnedF32Output = cuda_compute.OwnedF32Output;
const alignedWorkspaceSize = cuda_compute.alignedWorkspaceSize;
const allocDeviceBuffer = cuda_compute.allocDeviceBuffer;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const allocShape2 = cuda_compute.allocShape2;
const allocUninitF32ShapeOp = cuda_compute.allocUninitF32ShapeOp;
const appendWorkspaceRegion = cuda_compute.appendWorkspaceRegion;
const canUseF16TensorCoreWeights = cuda_compute.canUseF16TensorCoreWeights;
const checkedAdd = cuda_compute.checkedAdd;
const checkedMul = cuda_compute.checkedMul;
const convertF16ActivationForCublasLt = cuda_compute.convertF16ActivationForCublasLt;
const copyToHostTrackedAndSync = cuda_compute.copyToHostTrackedAndSync;
const createTensor = cuda_compute.createTensor;
const cublasLtWorkspace = cuda_compute.cublasLtWorkspace;
const cudaCublasLtEnabled = cuda_compute.cudaCublasLtEnabled;
const discardUnpublishedDeviceBuffer = cuda_compute.discardUnpublishedDeviceBuffer;
const downloadAlloc = cuda_compute.downloadAlloc;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const freeTensor = cuda_compute.freeTensor;
const fromFloat32ShapeOp = cuda_compute.fromFloat32ShapeOp;
const isF16Weight = cuda_compute.isF16Weight;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const tensorFromCt = cuda_compute.tensorFromCt;

/// Florence-2 state carried by `CudaCompute.florence`.
pub const State = struct {
    fused: @import("../../encoder_decoder_fusions.zig").Module = .{},
    fused_depthwise_enabled: bool = false,
    bart_ffn_enabled: bool = false,
    bart_ffn_calls: usize = 0,
    fused_append_enabled: bool = false,
    fused_cross_enabled: bool = false,
    fused_mlp_enabled: bool = false,
    fused_mlp_calls: usize = 0,
    fused_attention_inputs_enabled: bool = false,
    f16_weights_enabled: bool = false,
    channel_tc_enabled: bool = false,
    channel_tc_calls: usize = 0,
    grouped_channel_tc_enabled: bool = false,
    grouped_channel_tc_calls: usize = 0,
    fused_bias_enabled: bool = false,
    fused_bias_calls: usize = 0,
    batched_vision_tail_calls: usize = 0,
    tail_row_f32: ?CT = null,
    tail_col_f32: ?CT = null,
    tail_temporal_f32: ?CT = null,
    image_projection_t_f32: ?CT = null,
    tail_row_source_ptr: driver_mod.CUdeviceptr = 0,
    tail_col_source_ptr: driver_mod.CUdeviceptr = 0,
    tail_temporal_source_ptr: driver_mod.CUdeviceptr = 0,
    image_projection_source_ptr: driver_mod.CUdeviceptr = 0,
    image_projection_vision_dim: usize = 0,
    image_projection_projection_dim: usize = 0,

    /// Routes chosen from the environment when the backend starts.
    pub fn configured() State {
        return .{
            .fused_attention_inputs_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_FUSED_ATTENTION_INPUTS"),
            .grouped_channel_tc_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_GROUPED_CHANNEL_TC"),
            .f16_weights_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_F16_WEIGHTS"),
            .channel_tc_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_CHANNEL_TC"),
            .fused_bias_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_FUSED_BIAS"),
            .fused_depthwise_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_FUSED_DEPTHWISE"),
            .bart_ffn_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_BART_FFN"),
            .fused_append_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_FUSED_KV_APPEND"),
            .fused_cross_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_FUSED_CROSS_ATTENTION"),
            .fused_mlp_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_FLORENCE_FUSED_MLP"),
        };
    }
};

pub fn florenceBartFfn(cb: *const ops.ComputeBackend, input_ct: CT, weights: [6]CT, rows: usize, dim: usize, hidden: usize) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.capability_profile != .florence2 or !self.florence.bart_ffn_enabled or !self.florence.f16_weights_enabled or !self.florence.fused_bias_enabled or
        self.ctx.info.compute_major < 8 or self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        rows < 2 or rows > 8192 or dim != 768 or hidden != 3072 or !cudaCublasLtEnabled() or self.cublaslt == null) return null;
    const input = tensorFromCt(input_ct);
    try ensureF32(input);
    const count = rows * dim;
    const wide = rows * hidden;
    try ensureCount(input, count);
    const tensors = [6]*const CudaTensor{ tensorFromCt(weights[0]), tensorFromCt(weights[1]), tensorFromCt(weights[2]), tensorFromCt(weights[3]), tensorFromCt(weights[4]), tensorFromCt(weights[5]) };
    const counts = [_]usize{ hidden * dim, hidden, dim * hidden, dim, dim, dim };
    for (tensors, counts, 0..) |tensor, n, i| {
        if (i == 0 or i == 2) {
            if (tensor.quant_type != null or tensor.dtype != .f16) return null;
        } else try ensureF32(tensor);
        try ensureCount(tensor, n);
    }
    try self.florence.fused.init(&self.ctx);
    if (!canUseF16TensorCoreWeights(self)) return null;
    const layout = try @import("../../dense_ffn_workspace.zig").GeluWorkspace.init(count, wide, false, true);
    var scratch = try allocOperationScratch(self, layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    const staged = try layout.normalized.view(scratch);
    const projected = try layout.projected.view(scratch);
    const activated = try layout.activated.view(scratch);
    const biased = try layout.biased.view(scratch);
    var output = try OwnedF32Output.alloc2(self, rows, dim, count);
    defer output.deinit();
    const blas = &self.cublaslt.?;
    const workspace = cublasLtWorkspace(self);
    var first = blas.preflightUntunedDense(&self.ctx, .{ .precision = .f16, .with_bias = true, .rows = rows, .in_dim = dim, .out_dim = hidden }, .{ .dst = projected, .input = staged, .weight = tensors[0].buffer, .bias = tensors[1].buffer, .workspace = workspace }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer first.deinit();
    var second = blas.preflightUntunedDense(&self.ctx, .{ .precision = .f16, .with_bias = true, .rows = rows, .in_dim = hidden, .out_dim = dim }, .{ .dst = biased, .input = activated, .weight = tensors[2].buffer, .bias = tensors[3].buffer, .workspace = workspace }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer second.deinit();
    // Both vendor plans precede the first cast. Every later error is
    // fatal, and drains before either owned descriptor/output retires.
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    try convertF16ActivationForCublasLt(self, input, staged, rows, dim);
    try first.submit(&self.ctx);
    try self.florence.fused.runGelu(&self.ctx, activated.ptr, projected.ptr, @intCast(wide));
    try second.submit(&self.ctx);
    try self.kernels.launchAddLayerNormF32(&self.ctx, output.buffer, input.buffer, biased, tensors[4].buffer, tensors[5].buffer, rows, dim, 1e-5);
    self.florence.bart_ffn_calls += 1;
    return output.intoTensor();
}

/// DaViT MLP with the existing FP32 norm/GELU arithmetic and FP16
/// storage at its two GEMM inputs. All scratch belongs to this invocation.
pub fn florenceMlp(cb: *const ops.ComputeBackend, input: CT, weights: [6]CT, rows: usize, dim: usize, hidden: usize) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.capability_profile != .florence2 or !self.florence.fused_mlp_enabled or
        !self.florence.f16_weights_enabled or !canUseF16TensorCoreWeights(self) or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        rows == 0 or rows > 64 * 192 * 192 or hidden != dim * 4 or
        (dim != 128 and dim != 256 and dim != 512 and dim != 1024)) return null;
    const blas = &(self.cublaslt orelse return null);
    const it = tensorFromCt(input);
    var wt: [6]*CudaTensor = undefined;
    for (weights, 0..) |w, i| wt[i] = tensorFromCt(w);
    if (!isF16Weight(wt[2]) or !isF16Weight(wt[4])) return null;
    try ensureF32(it);
    for ([_]usize{ 0, 1, 3, 5 }) |i| try ensureF32(wt[i]);
    const count = try checkedMul(rows, dim);
    const wide = try checkedMul(rows, hidden);
    if (wide > std.math.maxInt(u32) - 255) return null;
    try ensureCount(it, count);
    for ([_]usize{ 0, 1, 5 }) |i| try ensureCount(wt[i], dim);
    try ensureCount(wt[2], try checkedMul(dim, hidden));
    try ensureCount(wt[3], hidden);
    try ensureCount(wt[4], try checkedMul(dim, hidden));
    try self.florence.fused.init(&self.ctx);
    const layout = try @import("../../dense_ffn_workspace.zig").GeluWorkspace.init(count, wide, false, false);
    var scratch = try allocOperationScratch(self, layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    const normalized = try layout.normalized.view(scratch);
    const projected = try layout.projected.view(scratch);
    const activated = try layout.activated.view(scratch);
    var output = try OwnedF32Output.alloc2(self, rows, dim, count);
    defer output.deinit();
    const workspace = cublasLtWorkspace(self);
    var first = blas.preflightUntunedDense(&self.ctx, .{ .precision = .f16, .with_bias = true, .rows = rows, .in_dim = dim, .out_dim = hidden }, .{ .dst = projected, .input = normalized, .weight = wt[2].buffer, .bias = wt[3].buffer, .workspace = workspace }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer first.deinit();
    var second = blas.preflightUntunedDense(&self.ctx, .{ .precision = .f16, .with_bias = true, .rows = rows, .in_dim = hidden, .out_dim = dim }, .{ .dst = output.buffer, .input = activated, .weight = wt[4].buffer, .bias = wt[5].buffer, .workspace = workspace }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer second.deinit();
    // Both plans and output metadata precede normalization. Every later
    // error drains the committed block before its temporary storage dies.
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    try self.florence.fused.runNorm(&self.ctx, .{ normalized.ptr, it.buffer.ptr, wt[0].buffer.ptr, wt[1].buffer.ptr }, @intCast(rows), @intCast(dim));
    try first.submit(&self.ctx);
    try self.florence.fused.runGelu(&self.ctx, activated.ptr, projected.ptr, @intCast(wide));
    try second.submit(&self.ctx);
    try self.kernels.launchElementwiseF32(&self.ctx, output.buffer, it.buffer, output.buffer, count, .add);
    self.florence.fused_mlp_calls += 1;
    return output.intoTensor();
}

pub fn florenceAppendSelfCachePair(cb: *const ops.ComputeBackend, slabs: [2]CT, next: [2]CT, batch: usize, capacity: usize, old_len: usize, dim: usize) !?[2]CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.capability_profile != .florence2 or !self.florence.fused_append_enabled or self.ctx.info.compute_major < 8) return null;
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return error.CudaGraphCaptureUnsafeTempAlloc;
    if (batch == 0 or batch > 64 or capacity == 0 or capacity > 1024 or old_len >= capacity or dim != 768) return null;
    const length = old_len + 1;
    const slab_bytes = try checkedMul(try checkedMul(try checkedMul(batch, capacity), dim), 4);
    const next_bytes = try checkedMul(try checkedMul(batch, dim), 4);
    const count = try checkedMul(try checkedMul(batch, length), dim);
    for (slabs, next) |slab, row| {
        const st = tensorFromCt(slab);
        const nt = tensorFromCt(row);
        try ensureF32(st);
        try ensureF32(nt);
        if (st.elem_count < slab_bytes / 4 or st.buffer.len < slab_bytes or nt.elem_count != next_bytes / 4 or nt.buffer.len < next_bytes) return error.InvalidTensorShape;
    }
    const sk = tensorFromCt(slabs[0]).buffer.ptr;
    const sv = tensorFromCt(slabs[1]).buffer.ptr;
    if (sk < sv + slab_bytes and sv < sk + slab_bytes) return error.InvalidTensorShape;
    for (next) |row| {
        const p = tensorFromCt(row).buffer.ptr;
        if ((p < sk + slab_bytes and sk < p + next_bytes) or (p < sv + slab_bytes and sv < p + next_bytes)) return error.InvalidTensorShape;
    }
    try self.florence.fused.init(&self.ctx);
    const out_k = (try allocUninitF32ShapeOp(self, &.{ @intCast(batch * length), @intCast(dim) })).?;
    errdefer cb.free(out_k);
    const out_v = (try allocUninitF32ShapeOp(self, &.{ @intCast(batch * length), @intCast(dim) })).?;
    errdefer cb.free(out_v);
    try self.florence.fused.runAppendKv(&self.ctx, .{ tensorFromCt(out_k).buffer.ptr, tensorFromCt(out_v).buffer.ptr, sk, sv, tensorFromCt(next[0]).buffer.ptr, tensorFromCt(next[1]).buffer.ptr }, @intCast(count), @intCast(capacity), @intCast(old_len), @intCast(dim));
    return .{ out_k, out_v };
}

const FlorenceTailCacheSlot = enum { row, col, temporal };

fn cachedFlorenceTailF32(
    self: *CudaCompute,
    slot: FlorenceTailCacheSlot,
    source: *const CudaTensor,
) !CT {
    const cached: *?CT = switch (slot) {
        .row => &self.florence.tail_row_f32,
        .col => &self.florence.tail_col_f32,
        .temporal => &self.florence.tail_temporal_f32,
    };
    const source_ptr: *driver_mod.CUdeviceptr = switch (slot) {
        .row => &self.florence.tail_row_source_ptr,
        .col => &self.florence.tail_col_source_ptr,
        .temporal => &self.florence.tail_temporal_source_ptr,
    };
    if (cached.*) |tensor| {
        if (source_ptr.* == source.buffer.ptr) return tensor;
        freeTensor(self, tensor);
        cached.* = null;
        source_ptr.* = 0;
    }

    const data = try downloadAlloc(self, source);
    defer self.allocator.free(data);
    const shape = [_]i32{@intCast(data.len)};
    const tensor = try fromFloat32ShapeOp(self, data, &shape);
    cached.* = tensor;
    source_ptr.* = source.buffer.ptr;
    return tensor;
}

pub fn cachedFlorenceImageProjectionTransposedF32(
    self: *CudaCompute,
    source: *const CudaTensor,
    vision_dim: usize,
    projection_dim: usize,
) !CT {
    if (self.florence.image_projection_t_f32) |tensor| {
        if (self.florence.image_projection_source_ptr == source.buffer.ptr and
            self.florence.image_projection_vision_dim == vision_dim and
            self.florence.image_projection_projection_dim == projection_dim)
        {
            return tensor;
        }
        freeTensor(self, tensor);
        self.florence.image_projection_t_f32 = null;
        self.florence.image_projection_source_ptr = 0;
        self.florence.image_projection_vision_dim = 0;
        self.florence.image_projection_projection_dim = 0;
    }

    const expected = try checkedMul(vision_dim, projection_dim);
    if (source.elem_count != expected) return error.InvalidShape;
    const data = try downloadAlloc(self, source);
    defer self.allocator.free(data);
    const transposed = try self.allocator.alloc(f32, expected);
    defer self.allocator.free(transposed);
    for (0..vision_dim) |i| {
        for (0..projection_dim) |j| {
            transposed[j * vision_dim + i] = data[i * projection_dim + j];
        }
    }
    const shape = [_]i32{ @intCast(projection_dim), @intCast(vision_dim) };
    const tensor = try fromFloat32ShapeOp(self, transposed, &shape);
    self.florence.image_projection_t_f32 = tensor;
    self.florence.image_projection_source_ptr = source.buffer.ptr;
    self.florence.image_projection_vision_dim = vision_dim;
    self.florence.image_projection_projection_dim = projection_dim;
    return tensor;
}

pub fn florenceVisionTailSourcesOp(
    ctx: *anyopaque,
    tokens: CT,
    row_embed: CT,
    col_embed: CT,
    temporal_embed: ?CT,
    batch: usize,
    height: usize,
    width: usize,
    dim: usize,
) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const token_tensor = tensorFromCt(tokens);
    var row_tensor = tensorFromCt(row_embed);
    var col_tensor = tensorFromCt(col_embed);
    try ensureF32(token_tensor);
    const row_dtype = florenceTailWeightDTypeCode(row_tensor) catch |err| switch (err) {
        error.UnsupportedTensorType => blk: {
            const cached = try cachedFlorenceTailF32(self, .row, row_tensor);
            row_tensor = tensorFromCt(cached);
            break :blk @as(u32, 0);
        },
    };
    const col_dtype = florenceTailWeightDTypeCode(col_tensor) catch |err| switch (err) {
        error.UnsupportedTensorType => blk: {
            const cached = try cachedFlorenceTailF32(self, .col, col_tensor);
            col_tensor = tensorFromCt(cached);
            break :blk @as(u32, 0);
        },
    };
    if (batch == 0 or height == 0 or width == 0 or dim == 0) return error.InvalidShape;

    const token_count = try checkedMul(height, width);
    const source_rows = try checkedMul(batch, token_count);
    if (token_tensor.elem_count != try checkedMul(source_rows, dim)) return error.InvalidShape;
    if (row_tensor.elem_count < try checkedMul(height, dim / 2)) return error.InvalidShape;
    if (col_tensor.elem_count < try checkedMul(width, dim - dim / 2)) return error.InvalidShape;

    var temporal_dtype: u32 = 0;
    const temporal_buffer = blk: {
        if (temporal_embed) |temporal| {
            var temporal_tensor = tensorFromCt(temporal);
            temporal_dtype = florenceTailWeightDTypeCode(temporal_tensor) catch |err| switch (err) {
                error.UnsupportedTensorType => cached_blk: {
                    const cached = try cachedFlorenceTailF32(self, .temporal, temporal_tensor);
                    temporal_tensor = tensorFromCt(cached);
                    break :cached_blk @as(u32, 0);
                },
            };
            if (temporal_tensor.elem_count < dim) return error.InvalidShape;
            break :blk temporal_tensor.buffer;
        }
        break :blk buffer_mod.DeviceBuffer{};
    };

    const out_seq = try checkedAdd(token_count, 1);
    const out_rows = try checkedMul(batch, out_seq);
    const out_count = try checkedMul(out_rows, dim);
    const out_byte_len = try checkedMul(out_count, @sizeOf(f32));
    var device = try allocDeviceBuffer(self, out_byte_len);
    errdefer discardUnpublishedDeviceBuffer(self, &device);

    self.kernels.launchFlorenceVisionTailSourcesF32(
        &self.ctx,
        device,
        token_tensor.buffer,
        row_tensor.buffer,
        col_tensor.buffer,
        temporal_buffer,
        batch,
        height,
        width,
        dim,
        temporal_embed != null,
        row_dtype,
        col_dtype,
        temporal_dtype,
    ) catch |err| switch (err) {
        error.CudaKernelUnavailable => {
            discardUnpublishedDeviceBuffer(self, &device);
            return null;
        },
        else => return err,
    };

    const shape = try allocShape2(self.allocator, out_rows, dim);
    errdefer self.allocator.free(shape);
    self.florence.batched_vision_tail_calls += @intFromBool(batch > 1);
    return try createTensor(self, device, shape, out_count);
}

fn florenceTailWeightDTypeCode(tensor: *const CudaTensor) !u32 {
    if (tensor.quant_type != null) return error.UnsupportedTensorType;
    return switch (tensor.dtype) {
        .f32 => 0,
        .f16 => 1,
        .bf16 => 2,
        else => error.UnsupportedTensorType,
    };
}

/// Fuse only existing FP32 norm -> FP16 GEMM-input boundaries. Public QKV
/// and attention outputs remain FP32. Padding/capture/unqualified weights keep
/// the original path; no request state or persistent storage is introduced.
pub fn tryFlorenceAttentionQkv(self: *CudaCompute, input: CT, norm_weight: CT, norm_bias: CT, qkv_weight: CT, qkv_bias: CT, batch: usize, height: usize, width: usize, dim: usize, window: usize) !?CT {
    if (self.capability_profile != .florence2 or !self.florence.fused_attention_inputs_enabled or
        !self.florence.f16_weights_enabled or !canUseF16TensorCoreWeights(self) or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        batch == 0 or batch > 64 or height == 0 or width == 0 or
        (dim != 128 and dim != 256 and dim != 512 and dim != 1024) or
        (window != 0 and (window != 12 or height % window != 0 or width % window != 0))) return null;
    const rows = try checkedMul(batch, try checkedMul(height, width));
    if (rows > 64 * 192 * 192) return null;
    const count = try checkedMul(rows, dim);
    const it = tensorFromCt(input);
    const gamma = tensorFromCt(norm_weight);
    const beta = tensorFromCt(norm_bias);
    const weight = tensorFromCt(qkv_weight);
    const bias = tensorFromCt(qkv_bias);
    if (!isF16Weight(weight)) return null;
    const blas = &(self.cublaslt orelse return null);
    try ensureF32(it);
    try ensureF32(gamma);
    try ensureF32(beta);
    try ensureF32(bias);
    try ensureCount(it, count);
    try ensureCount(gamma, dim);
    try ensureCount(beta, dim);
    try ensureCount(weight, try checkedMul(dim, dim * 3));
    try ensureCount(bias, dim * 3);
    try self.florence.fused.init(&self.ctx);
    var normalized = try allocDeviceBuffer(self, try checkedMul(count, 2));
    defer releaseDeviceBuffer(self, &normalized);
    var output = try allocDeviceBuffer(self, try checkedMul(count, 12));
    errdefer releaseDeviceBuffer(self, &output);
    const shape = try allocShape2(self.allocator, rows, dim * 3);
    errdefer self.allocator.free(shape);
    errdefer self.ctx.synchronize() catch {};
    const pointers = [4]driver_mod.CUdeviceptr{ normalized.ptr, it.buffer.ptr, gamma.buffer.ptr, beta.buffer.ptr };
    if (window == 0) try self.florence.fused.runNorm(&self.ctx, pointers, @intCast(rows), @intCast(dim)) else try self.florence.fused.runWindowNorm(&self.ctx, pointers, @intCast(rows), @intCast(dim), @intCast(height), @intCast(width), @intCast(window));
    blas.matmulF16WeightBiasF32Out(&self.ctx, output, normalized, weight.buffer, bias.buffer, cublasLtWorkspace(self), rows, dim, dim * 3) catch {
        try self.ctx.synchronize();
        releaseDeviceBuffer(self, &output);
        self.allocator.free(shape);
        return null;
    };
    self.florence.fused.attention_input_calls += 1;
    return createTensor(self, output, shape, count * 3);
}

fn tryFlorenceGroupedChannel(self: *CudaCompute, packed_qkv: buffer_mod.DeviceBuffer, scores: buffer_mod.DeviceBuffer, probabilities: buffer_mod.DeviceBuffer, output: buffer_mod.DeviceBuffer, seq: usize, dim: usize, groups: usize) !bool {
    const blas = &self.cublaslt.?;
    const workspace = cublasLtWorkspace(self);
    const channels: usize = 32;
    const k = buffer_mod.DeviceBuffer{ .ptr = packed_qkv.ptr + dim * 2, .len = packed_qkv.len - dim * 2 };
    const v = buffer_mod.DeviceBuffer{ .ptr = packed_qkv.ptr + dim * 4, .len = packed_qkv.len - dim * 4 };
    blas.matmulAttentionStrided(&self.ctx, scores, packed_qkv, k, workspace, channels, channels, seq, dim * 3, dim * 3, channels, groups, channels, channels, channels * channels, true, false, true, 1.0 / @sqrt(@as(f32, @floatFromInt(seq))), true) catch |err| switch (err) {
        error.CublasLtUnsupported => return false,
        else => return err,
    };
    try self.kernels.launchPrimitiveSoftmaxF32(&self.ctx, scores, scores, groups * channels * channels, channels, false);
    try self.kernels.launchF32ToF16(&self.ctx, probabilities, scores, groups * channels * channels);
    blas.matmulAttentionStrided(&self.ctx, output, v, probabilities, workspace, seq, channels, channels, dim * 3, channels, dim, groups, channels, channels * channels, channels, false, true, true, 1, true) catch |err| switch (err) {
        // This stateless output has not been published. The ordinary group
        // loop overwrites the complete result, without replaying model state.
        error.CublasLtUnsupported => return false,
        else => return err,
    };
    self.florence.grouped_channel_tc_calls += 1;
    return true;
}

pub fn tryFlorenceChannelTensorCore(self: *CudaCompute, qkv: *const CudaTensor, batch: usize, seq_len: usize, dim: usize, groups: usize) !?CT {
    if (self.capability_profile != .florence2 or !self.florence.f16_weights_enabled or !self.florence.channel_tc_enabled or
        !canUseF16TensorCoreWeights(self) or batch == 0 or batch > 64 or seq_len == 0 or seq_len > 36864 or
        (dim != 128 and dim != 256 and dim != 512 and dim != 1024) or groups != dim / 32 or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return null;
    const blas = &(self.cublaslt orelse return null);
    try ensureF32(qkv);
    const rows = try checkedMul(batch, seq_len);
    const count = try checkedMul(rows, dim);
    try ensureCount(qkv, try checkedMul(count, 3));
    const packed_bytes = try checkedMul(qkv.elem_count, 2);
    if (packed_bytes > 512 * 1024 * 1024) return null;
    const channels: usize = 32;
    const score_count = try checkedMul(try checkedMul(batch, groups), channels * channels);
    const layout = try buffer_mod.WorkspaceLayout(3).init(.{ packed_bytes, try checkedMul(score_count, 4), try checkedMul(score_count, 2) });
    var scratch = try allocOperationScratch(self, layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    const packed_qkv, const scores, const probabilities = try layout.bind(scratch);
    const shape = try allocShape2(self.allocator, rows, dim);
    errdefer self.allocator.free(shape);
    var output = try allocDeviceBuffer(self, try checkedMul(count, 4));
    errdefer releaseDeviceBuffer(self, &output);
    const workspace = cublasLtWorkspace(self);
    // F16 operands follow the original checkpoint's channel-attention policy.
    // F32 scores/softmax and accumulation retain an independent stable oracle.
    errdefer self.ctx.synchronize() catch {};
    try self.kernels.launchF32ToF16(&self.ctx, packed_qkv, qkv.buffer, qkv.elem_count);
    if (batch == 1 and self.florence.grouped_channel_tc_enabled and
        try tryFlorenceGroupedChannel(self, packed_qkv, scores, probabilities, output, seq_len, dim, groups))
    {
        self.florence.channel_tc_calls += 1;
        return createTensor(self, output, shape, count);
    }
    const stride = try checkedMul(seq_len, try checkedMul(dim, 3));
    const score_stride = try checkedMul(groups, channels * channels);
    for (0..groups) |group| {
        const q = buffer_mod.DeviceBuffer{ .ptr = packed_qkv.ptr + group * channels * 2, .len = packed_qkv.len - group * channels * 2 };
        const k_offset = (dim + group * channels) * 2;
        const k = buffer_mod.DeviceBuffer{ .ptr = packed_qkv.ptr + k_offset, .len = packed_qkv.len - k_offset };
        const offset = group * channels * channels * 4;
        const destination = buffer_mod.DeviceBuffer{ .ptr = scores.ptr + offset, .len = scores.len - offset };
        try blas.matmulAttentionStrided(&self.ctx, destination, q, k, workspace, channels, channels, seq_len, dim * 3, dim * 3, channels, batch, stride, stride, score_stride, true, false, true, 1.0 / @sqrt(@as(f32, @floatFromInt(seq_len))), true);
    }
    try self.kernels.launchPrimitiveSoftmaxF32(&self.ctx, scores, scores, score_count, channels, false);
    try self.kernels.launchF32ToF16(&self.ctx, probabilities, scores, score_count);
    for (0..groups) |group| {
        const v_offset = (dim * 2 + group * channels) * 2;
        const v = buffer_mod.DeviceBuffer{ .ptr = packed_qkv.ptr + v_offset, .len = packed_qkv.len - v_offset };
        const score_offset = group * channels * channels * 2;
        const probability = buffer_mod.DeviceBuffer{ .ptr = probabilities.ptr + score_offset, .len = probabilities.len - score_offset };
        const offset = group * channels * 4;
        const destination = buffer_mod.DeviceBuffer{ .ptr = output.ptr + offset, .len = output.len - offset };
        try blas.matmulAttentionStrided(&self.ctx, destination, v, probability, workspace, seq_len, channels, channels, dim * 3, channels, dim, batch, stride, score_stride, seq_len * dim, false, true, true, 1, true);
    }
    self.florence.channel_tc_calls += 1;
    return createTensor(self, output, shape, count);
}

pub fn tryFlorenceCudnnConv(self: *CudaCompute, output: buffer_mod.DeviceBuffer, input: *const CudaTensor, weight: *const CudaTensor, bias: *const CudaTensor, key: @import("../../cudnn_conv.zig").Key) !bool {
    if (!key.eligible() or self.vendor_convolution_unavailable) return false;
    if (self.vendor_convolution == null) {
        self.vendor_convolution = @import("../../cudnn_conv.zig").Module.init(self.ctx.stream) catch {
            self.vendor_convolution_unavailable = true;
            return false;
        };
    }
    const module = &self.vendor_convolution.?;
    if (module.needsRetirement(key)) {
        if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or try self.ctx.streamCaptureActive()) return false;
        try self.ctx.synchronize();
        module.retireOldestAfterCompletion();
    }
    const plan = (module.plan(key) catch return false) orelse return false;
    const out_count = try checkedMul(try checkedMul(key.batch, key.outputs), try checkedMul(key.outHeight(), key.outWidth()));
    const input_bytes = try checkedMul(input.elem_count, 2);
    const weight_bytes = try checkedMul(weight.elem_count, 2);
    const bias_bytes = try checkedMul(bias.elem_count, 2);
    const output_bytes = try checkedMul(out_count, 2);
    var cursor: usize = 0;
    const input_offset = try appendWorkspaceRegion(&cursor, input_bytes);
    const weight_offset = try appendWorkspaceRegion(&cursor, weight_bytes);
    const bias_offset = try appendWorkspaceRegion(&cursor, bias_bytes);
    const output_offset = try appendWorkspaceRegion(&cursor, output_bytes);
    const workspace_offset = try appendWorkspaceRegion(&cursor, plan.workspace_bytes);
    const bytes = try alignedWorkspaceSize(cursor);
    if (self.run_budget) |budget| {
        const limit = budget.limits.scratch_limit_bytes;
        const growth = bytes -| self.embedding_gemma2.cudnn_attention_scratch.buffer.len;
        if (limit != 0 and growth > limit -| budget.scratchTotalBytes()) return false;
    }
    const arena = self.embedding_gemma2.cudnn_attention_scratch.acquire(&self.ctx, bytes) catch return false;
    const x = try arena.borrowRange(input_offset, input_bytes);
    const w = try arena.borrowRange(weight_offset, weight_bytes);
    const b = try arena.borrowRange(bias_offset, bias_bytes);
    const y = try arena.borrowRange(output_offset, output_bytes);
    const workspace = try arena.borrowRange(workspace_offset, plan.workspace_bytes);
    // After the first cast, failure is fatal to this forward. Drain before
    // the caller can release its output; never replay a partially queued op.
    errdefer self.ctx.synchronize() catch {};
    try self.kernels.launchF32ToF16(&self.ctx, x, input.buffer, input.elem_count);
    try self.kernels.launchF32ToF16(&self.ctx, w, weight.buffer, weight.elem_count);
    try self.kernels.launchF32ToF16(&self.ctx, b, bias.buffer, bias.elem_count);
    try module.run(plan, .{ .input = .{ .ptr = x.ptr, .bytes = x.len }, .weight = .{ .ptr = w.ptr, .bytes = w.len }, .bias = .{ .ptr = b.ptr, .bytes = b.len }, .output = .{ .ptr = y.ptr, .bytes = y.len }, .workspace = .{ .ptr = workspace.ptr, .bytes = workspace.len } });
    try self.scalar_clamp_kernel.widen16Bit(&self.ctx, y.ptr, output.ptr, out_count, false);
    return true;
}

test "LightOnOCR3 CUDA Florence cuDNN convolutions match CPU borders channels and batch lanes" {
    try built_architectures.skipUnless(.florence);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const K = @import("../../cudnn_conv.zig").Key;
    for ([_]K{
        .{ .batch = 2, .inputs = 3, .outputs = 128, .height = 32, .width = 28, .kernel = 7, .stride = 4, .padding = 3 },
        .{ .batch = 2, .inputs = 128, .outputs = 256, .height = 12, .width = 10, .kernel = 3, .stride = 2, .padding = 1 },
    }) |key| {
        const inputs = try a.alloc(f32, key.batch * key.inputs * key.height * key.width);
        defer a.free(inputs);
        const weights = try a.alloc(f32, key.outputs * key.inputs * key.kernel * key.kernel);
        defer a.free(weights);
        const biases = try a.alloc(f32, key.outputs);
        defer a.free(biases);
        for (inputs, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 17) % 31)) - 15)) / 64;
        for (weights, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 11) % 29)) - 14)) / 256;
        for (biases, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 32;
        const x = try cb.fromFloat32(inputs);
        defer cb.free(x);
        const w = try cb.fromFloat32(weights);
        defer cb.free(w);
        const b = try cb.fromFloat32(biases);
        defer cb.free(b);
        const oh = key.outHeight();
        const ow = key.outWidth();
        const count = key.batch * key.outputs * oh * ow;
        const guarded = try a.alloc(f32, count + 16);
        defer a.free(guarded);
        @memset(guarded, 123456);
        const out = try cb.fromFloat32(guarded);
        defer cb.free(out);
        if (!try tryFlorenceCudnnConv(&compute, tensorFromCt(out).buffer, tensorFromCt(x), tensorFromCt(w), tensorFromCt(b), key)) {
            if (platform.env.getenvBool("ANTFLY_TEST_REQUIRE_LIGHTON_CUDNN")) return error.CudnnUnavailable;
            return error.SkipZigTest;
        }
        const actual = try cb.toFloat32(out, a);
        defer a.free(actual);
        for (actual[count..]) |value| try std.testing.expectEqual(@as(f32, 123456), value);
        for (0..key.batch) |page| for ([_]usize{ 0, 1, key.outputs - 1 }) |channel| for ([_]usize{ 0, oh / 2, oh - 1 }) |y| for ([_]usize{ 0, ow - 1 }) |z| {
            var expected: f64 = 0;
            for (0..key.inputs) |input_channel| for (0..key.kernel) |ky| for (0..key.kernel) |kx| {
                const iy = @as(isize, @intCast(y * key.stride + ky)) - @as(isize, @intCast(key.padding));
                const ix = @as(isize, @intCast(z * key.stride + kx)) - @as(isize, @intCast(key.padding));
                if (iy < 0 or ix < 0 or iy >= key.height or ix >= key.width) continue;
                const input_index = ((page * key.inputs + input_channel) * key.height + @as(usize, @intCast(iy))) * key.width + @as(usize, @intCast(ix));
                const weight_index = ((channel * key.inputs + input_channel) * key.kernel + ky) * key.kernel + kx;
                expected += @as(f64, inputs[input_index]) * @as(f64, weights[weight_index]);
            };
            const rounded: f16 = @floatCast(expected);
            const with_bias: f16 = @floatCast(@as(f32, rounded) + biases[channel]);
            try std.testing.expectApproxEqAbs(@as(f32, with_bias), actual[((page * key.outputs + channel) * oh + y) * ow + z], 5e-4);
        };
    }
    try std.testing.expectEqual(@as(usize, 2), compute.vendor_convolution.?.calls);
}

test "LightOnOCR3 CUDA Florence channel tensor cores match independent attention at all DaViT stages" {
    try built_architectures.skipUnless(.florence);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .florence2;
    compute.florence.f16_weights_enabled = true;
    compute.florence.channel_tc_enabled = true;
    const cb = compute.computeBackend();
    compute.florence.grouped_channel_tc_enabled = true;
    compute.cublaslt.?.attention_plan_cache_enabled = true;
    for ([_]usize{ 1, 2 }) |batch| for ([_]usize{ 128, 256, 512, 1024 }, [_]usize{ 36864, 9216, 2304, 576 }) |dim, seq| {
        const groups = dim / 32;
        const count = batch * seq * dim;
        const data = try a.alloc(f32, count * 3);
        defer a.free(data);
        for (data, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 17) % 31)) - 15)) / 64;
        const input = try cb.fromFloat32Shape(data, &.{ @intCast(batch * seq), @intCast(3 * dim) });
        defer cb.free(input);
        const output = (try tryFlorenceChannelTensorCore(&compute, tensorFromCt(input), batch, seq, dim, groups)) orelse return error.CublasLtUnavailable;
        defer cb.free(output);
        const score_count = batch * groups * 32 * 32;
        var scores = try allocDeviceBuffer(&compute, score_count * 4);
        defer releaseDeviceBuffer(&compute, &scores);
        try compute.kernels.launchChannelScoresSoftmaxF32(&compute.ctx, scores, tensorFromCt(input).buffer, batch, seq, dim, groups);
        var expected = try allocDeviceBuffer(&compute, count * 4);
        defer releaseDeviceBuffer(&compute, &expected);
        try compute.kernels.launchChannelApplyF32(&compute.ctx, expected, tensorFromCt(input).buffer, scores, batch, seq, dim, groups);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        const gold = try a.alloc(f32, count);
        defer a.free(gold);
        try copyToHostTrackedAndSync(&compute, expected, std.mem.sliceAsBytes(gold));
        for (gold, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
        const after = try cb.toFloat32(input, a);
        defer a.free(after);
        try std.testing.expectEqualSlices(f32, data, after);
    };
    try std.testing.expectEqual(@as(usize, 8), compute.florence.channel_tc_calls);
    try std.testing.expectEqual(@as(usize, 4), compute.florence.grouped_channel_tc_calls);
    try std.testing.expect(compute.cublaslt.?.attention_plans.count() > 0);
    try std.testing.expect(compute.cublaslt.?.attention_plan_cache_hits > 0);
}

test "LightOnOCR3 CUDA Florence fused DaViT MLP preserves exact GELU and residual at all stages" {
    try built_architectures.skipUnless(.florence);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .florence2;
    compute.florence.f16_weights_enabled = true;
    compute.florence.fused_mlp_enabled = true;
    compute.florence.fused_bias_enabled = false;
    const cb = compute.computeBackend();
    for ([_]usize{ 128, 256, 512, 1024 }, 0..) |dim, stage| {
        const hidden = dim * 4;
        const matrix = try a.alloc(f16, dim * hidden);
        defer a.free(matrix);
        var weights: [6]CT = undefined;
        for ([_]usize{ 2, 4 }) |slot| {
            for (matrix, 0..) |*v, i| v.* = @floatCast(@as(f32, @floatFromInt(@as(i32, @intCast((i * 13 + slot) % 31)) - 15)) / 1024);
            const name = try std.fmt.allocPrint(a, "fused_mlp.{d}.{d}", .{ stage, slot });
            defer a.free(name);
            const shape = [_]i64{ @intCast(if (slot == 2) hidden else dim), @intCast(if (slot == 2) dim else hidden) };
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .f16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertF16WeightFromTensor(try a.dupe(u8, name), &tensor);
            weights[slot] = try cb.getWeight(name);
        }
        for ([_]usize{ 0, 1, 3, 5 }) |slot| {
            const values = try a.alloc(f32, if (slot == 3) hidden else dim);
            defer a.free(values);
            for (values, 0..) |*v, i| v.* = (if (slot == 0) @as(f32, 0.75) else 0) + @as(f32, @floatFromInt(i % 17)) / 512;
            weights[slot] = try cb.fromFloat32(values);
        }
        defer for ([_]usize{ 0, 1, 3, 5 }) |slot| cb.free(weights[slot]);
        for ([_]usize{ 1, 17, 129 }) |rows| {
            const values = try a.alloc(f32, rows * dim);
            defer a.free(values);
            for (values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 79)) - 39)) / 32;
            const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(dim) });
            defer cb.free(input);
            const norm = try cb.layerNorm(input, weights[0], weights[1], dim, 1e-5);
            defer cb.free(norm);
            const first = try cb.linear(norm, weights[2], weights[3], rows, dim, hidden);
            defer cb.free(first);
            const activated = (try cb.geluExact(first)).?;
            defer cb.free(activated);
            const second = try cb.linear(activated, weights[4], weights[5], rows, hidden, dim);
            defer cb.free(second);
            const reference = try cb.add(input, second);
            defer cb.free(reference);
            if (stage == 0 and rows == 1) try checkFlorenceMlpCommitBoundary(&compute, &cb, input, weights, rows, dim, hidden);
            const fused = (try CudaCompute.florenceMlp(&cb, input, weights, rows, dim, hidden)).?;
            defer cb.free(fused);
            const expected = try cb.toFloat32(reference, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(fused, a);
            defer a.free(actual);
            for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 2e-4);
            const unchanged = try cb.toFloat32(input, a);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(f32, values, unchanged);
            compute.capability_profile = .embedding_gemma2;
            try std.testing.expect(try CudaCompute.florenceMlp(&cb, input, weights, rows, dim, hidden) == null);
            compute.capability_profile = .florence2;
        }
    }
    try std.testing.expectEqual(@as(usize, 12), compute.florence.fused_mlp_calls);
}

test "LightOnOCR3 CUDA Florence fused attention QKV matches both original layouts and rejects padding and other profiles" {
    try built_architectures.skipUnless(.florence);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.capability_profile = .florence2;
    compute.florence.f16_weights_enabled = true;
    compute.florence.fused_attention_inputs_enabled = true;
    const cb = compute.computeBackend();
    for ([_]usize{ 128, 256, 512, 1024 }) |dim| {
        const matrix = try a.alloc(f16, dim * dim * 3);
        defer a.free(matrix);
        for (matrix, 0..) |*v, i| v.* = @floatCast(@as(f32, @floatFromInt(@as(i32, @intCast((i * 13) % 31)) - 15)) / 1024);
        const name = try std.fmt.allocPrint(a, "fused_attention.{d}", .{dim});
        defer a.free(name);
        const shape = [_]i64{ @intCast(dim * 3), @intCast(dim) };
        const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .f16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertF16WeightFromTensor(try a.dupe(u8, name), &tensor);
        const weight = try cb.getWeight(name);
        var params: [3]CT = undefined;
        for (&params, 0..) |*param, slot| {
            const values = try a.alloc(f32, if (slot == 2) dim * 3 else dim);
            defer a.free(values);
            for (values, 0..) |*v, i| v.* = (if (slot == 0) @as(f32, 0.75) else 0) + @as(f32, @floatFromInt(i % 17)) / 512;
            param.* = try cb.fromFloat32(values);
        }
        defer for (params) |param| cb.free(param);
        const rows = 2 * 12 * 24;
        const values = try a.alloc(f32, rows * dim);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 11 + i / dim) % 79)) - 39)) / 32;
        const input = try cb.fromFloat32Shape(values, &.{ rows, @intCast(dim) });
        defer cb.free(input);
        const norm = try cb.layerNorm(input, params[0], params[1], dim, 1e-5);
        defer cb.free(norm);
        for ([_]usize{ 0, 12 }) |window| {
            const fused = (try tryFlorenceAttentionQkv(&compute, input, params[0], params[1], weight, params[2], 2, 12, 24, dim, window)).?;
            defer cb.free(fused);
            var packed_tokens = norm;
            if (window != 0) {
                var storage = try allocDeviceBuffer(&compute, rows * dim * 4);
                errdefer releaseDeviceBuffer(&compute, &storage);
                try compute.kernels.launchPackWindowsF32(&compute.ctx, storage, tensorFromCt(norm).buffer, 2, 12, 24, dim, window, 12, 24);
                packed_tokens = try createTensor(&compute, storage, try allocShape2(a, rows, dim), rows * dim);
            }
            defer if (window != 0) cb.free(packed_tokens);
            const original = try cb.linear(packed_tokens, weight, params[2], rows, dim, dim * 3);
            defer cb.free(original);
            const expected = try cb.toFloat32(original, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(fused, a);
            defer a.free(actual);
            for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 2e-4);
        }
        try std.testing.expect(try tryFlorenceAttentionQkv(&compute, input, params[0], params[1], weight, params[2], 2, 11, 24, dim, 12) == null);
        compute.capability_profile = .embedding_gemma2;
        try std.testing.expect(try tryFlorenceAttentionQkv(&compute, input, params[0], params[1], weight, params[2], 2, 12, 24, dim, 0) == null);
        compute.capability_profile = .florence2;
        const unchanged = try cb.toFloat32(input, a);
        defer a.free(unchanged);
        try std.testing.expectEqualSlices(f32, values, unchanged);
    }
    try std.testing.expectEqual(@as(usize, 8), compute.florence.fused.attention_input_calls);
}

test "LightOnOCR3 CUDA Florence fused KV append preserves exact bits active prefixes and unused pages" {
    try built_architectures.skipUnless(.florence);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.capability_profile = .florence2;
    compute.florence.fused_append_enabled = true;
    const cb = compute.computeBackend();
    const batch = 3;
    const physical = 5;
    const capacity = 8;
    const old_len = 3;
    const dim = 768;
    const bits = [_]u32{ 0, 0x80000000, 0x7f800000, 0xff800000, 0x7fc12345, 0xffc23456, 0x3f800000, 0xbf800000 };
    var slab_values: [2][]f32 = undefined;
    var next_values: [2][]f32 = undefined;
    var filled: usize = 0;
    defer for (0..filled) |i| {
        a.free(slab_values[i]);
        a.free(next_values[i]);
    };
    var slabs: [2]CT = undefined;
    var rows: [2]CT = undefined;
    var tensors: usize = 0;
    defer for (0..tensors) |i| {
        cb.free(slabs[i]);
        cb.free(rows[i]);
    };
    for (0..2) |i| {
        slab_values[i] = try a.alloc(f32, physical * capacity * dim);
        errdefer if (filled == i) a.free(slab_values[i]);
        next_values[i] = try a.alloc(f32, batch * dim);
        filled += 1;
        for (slab_values[i], 0..) |*v, j| v.* = @as(f32, @floatFromInt((j + i * 19) % 97)) / 16;
        for (next_values[i], 0..) |*v, j| v.* = @bitCast(bits[(j + i) % bits.len]);
        slabs[i] = try cb.fromFloat32Shape(slab_values[i], &.{ physical * capacity, dim });
        errdefer if (tensors == i) cb.free(slabs[i]);
        rows[i] = try cb.fromFloat32Shape(next_values[i], &.{ batch, dim });
        tensors += 1;
    }
    compute.capability_profile = .lightonocr3;
    try std.testing.expect((try CudaCompute.florenceAppendSelfCachePair(&cb, slabs, rows, batch, capacity, old_len, dim)) == null);
    compute.capability_profile = .florence2;
    try std.testing.expectError(error.InvalidTensorShape, CudaCompute.florenceAppendSelfCachePair(&cb, .{ slabs[0], slabs[0] }, rows, batch, capacity, old_len, dim));
    const overlap = try cb.sliceRows2D(a, slabs[0], 0, batch, dim);
    defer cb.free(overlap);
    try std.testing.expectError(error.InvalidTensorShape, CudaCompute.florenceAppendSelfCachePair(&cb, slabs, .{ overlap, rows[1] }, batch, capacity, old_len, dim));
    {
        compute.debug_cuda_graph_capture_active = true;
        defer compute.debug_cuda_graph_capture_active = false;
        try std.testing.expectError(error.CudaGraphCaptureUnsafeTempAlloc, CudaCompute.florenceAppendSelfCachePair(&cb, slabs, rows, batch, capacity, old_len, dim));
    }
    try std.testing.expect((try CudaCompute.florenceAppendSelfCachePair(&cb, slabs, rows, batch, capacity, capacity, dim)) == null);
    try std.testing.expectEqual(@as(usize, 0), compute.florence.fused.append_kv_calls);
    const result = (try CudaCompute.florenceAppendSelfCachePair(&cb, slabs, rows, batch, capacity, old_len, dim)).?;
    defer for (result) |out| cb.free(out);
    for (0..2) |i| {
        const expected = try a.alloc(f32, batch * (old_len + 1) * dim);
        defer a.free(expected);
        for (0..batch) |b| {
            for (0..old_len + 1) |t| {
                const source = if (t == old_len) next_values[i][b * dim ..][0..dim] else slab_values[i][(b * capacity + t) * dim ..][0..dim];
                @memcpy(expected[(b * (old_len + 1) + t) * dim ..][0..dim], source);
            }
            @memcpy(slab_values[i][(b * capacity + old_len) * dim ..][0..dim], next_values[i][b * dim ..][0..dim]);
        }
        const actual = try cb.toFloat32(result[i], a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual));
        const actual_slab = try cb.toFloat32(slabs[i], a);
        defer a.free(actual_slab);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(slab_values[i]), std.mem.sliceAsBytes(actual_slab));
        const actual_rows = try cb.toFloat32(rows[i], a);
        defer a.free(actual_rows);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(next_values[i]), std.mem.sliceAsBytes(actual_rows));
    }
    try std.testing.expectEqual(@as(usize, 1), compute.florence.fused.append_kv_calls);
}

test "LightOnOCR3 CUDA Florence BART FFN fusion preserves exact GELU residual and post norm" {
    try built_architectures.skipUnless(.florence);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .florence2;
    compute.florence.f16_weights_enabled = true;
    compute.florence.fused_bias_enabled = true;
    compute.florence.bart_ffn_enabled = true;
    const cb = compute.computeBackend();
    const dim = 768;
    const hidden = 3072;
    const bits = try a.alloc(u16, dim * hidden);
    defer a.free(bits);
    for (bits, 0..) |*v, i| v.* = @bitCast(@as(f16, @floatCast(@sin(@as(f32, @floatFromInt(i)) * 0.033) * 0.01)));
    const names = [_][]const u8{ "language_model.model.encoder.layers.0.fc1.weight", "language_model.model.encoder.layers.0.fc2.weight" };
    const shapes = [_][2]i64{ .{ hidden, dim }, .{ dim, hidden } };
    for (names, shapes) |name, shape| {
        var tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(bits), .dtype = .f16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertF16WeightFromTensor(try a.dupe(u8, name), &tensor);
    }
    const up = try cb.getWeight(names[0]);
    const down = try cb.getWeight(names[1]);
    const bias = try a.alloc(f32, hidden);
    defer a.free(bias);
    @memset(bias, 0.025);
    const up_bias = try cb.fromFloat32(bias);
    defer cb.free(up_bias);
    const down_bias = try cb.fromFloat32(bias[0..dim]);
    defer cb.free(down_bias);
    @memset(bias[0..dim], 1);
    const norm_weight = try cb.fromFloat32(bias[0..dim]);
    defer cb.free(norm_weight);
    @memset(bias[0..dim], 0.01);
    const norm_bias = try cb.fromFloat32(bias[0..dim]);
    defer cb.free(norm_bias);
    const weights = [_]CT{ up, up_bias, down, down_bias, norm_weight, norm_bias };
    for ([_]usize{ 2, 21, 32, 64, 2316 }) |rows| {
        const values = try a.alloc(f32, rows * dim);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.017) * 0.7;
        const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), dim });
        defer cb.free(input);
        if (rows == 2) try checkFlorenceFfnPreflightFault(&compute, &cb, input, weights, rows, dim, hidden);
        const first = try cb.linear(input, up, up_bias, rows, dim, hidden);
        defer cb.free(first);
        const activation = (try cb.geluExact(first)).?;
        defer cb.free(activation);
        const second = try cb.linear(activation, down, down_bias, rows, hidden, dim);
        defer cb.free(second);
        const sum = try cb.add(input, second);
        defer cb.free(sum);
        const reference = try cb.layerNorm(sum, norm_weight, norm_bias, dim, 1e-5);
        defer cb.free(reference);
        const result = (try CudaCompute.florenceBartFfn(&cb, input, weights, rows, dim, hidden)).?;
        defer cb.free(result);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        const expected = try cb.toFloat32(reference, a);
        defer a.free(expected);
        for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
        const unchanged = try cb.toFloat32(input, a);
        defer a.free(unchanged);
        try std.testing.expectEqualSlices(f32, values, unchanged);
        if (rows == 2) try checkFlorenceFfnSubmitFault(&compute, &cb, input, weights, rows, dim, hidden);
    }
    try std.testing.expectEqual(@as(usize, 5), compute.florence.bart_ffn_calls);
}

fn checkFlorenceFfnPreflightFault(compute: *CudaCompute, cb: *const ops.ComputeBackend, input: CT, weights: [6]CT, rows: usize, dim: usize, hidden: usize) !void {
    const Function = @TypeOf(@as(cublaslt_mod.CublasLt, undefined).fns.cublasLtMatmulAlgoGetHeuristic);
    const P = @typeInfo(@typeInfo(Function).pointer.child).@"fn".param_types;
    const Fault = struct {
        var actual: Function = undefined;
        var calls: usize = 0;
        var status: c_int = 15;
        fn heuristic(p0: P[0].?, p1: P[1].?, p2: P[2].?, p3: P[3].?, p4: P[4].?, p5: P[5].?, p6: P[6].?, p7: P[7].?, p8: P[8].?, p9: P[9].?) callconv(.c) c_int {
            calls += 1;
            if (calls == 2) return status;
            return actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9);
        }
    };
    Fault.actual = compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic;
    compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic = Fault.heuristic;
    defer compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic = Fault.actual;
    for ([_]c_int{ 15, 13 }) |status| {
        Fault.calls = 0;
        Fault.status = status;
        const stages = compute.stats.f16_cublaslt_activation_staging_calls;
        const successes = compute.florence.bart_ffn_calls;
        const attempted = CudaCompute.florenceBartFfn(cb, input, weights, rows, dim, hidden);
        if (status == 15) try std.testing.expect((try attempted) == null) else try std.testing.expectError(error.CublasLtError, attempted);
        try std.testing.expectEqual(@as(usize, 2), Fault.calls);
        try std.testing.expectEqual(stages, compute.stats.f16_cublaslt_activation_staging_calls);
        try std.testing.expectEqual(successes, compute.florence.bart_ffn_calls);
        try std.testing.expectEqual(@as(usize, 0), compute.cublaslt.?.tensor_core_plans.count());
    }
}

fn checkFlorenceFfnSubmitFault(compute: *CudaCompute, cb: *const ops.ComputeBackend, input: CT, weights: [6]CT, rows: usize, dim: usize, hidden: usize) !void {
    const Function = @TypeOf(@as(cublaslt_mod.CublasLt, undefined).fns.cublasLtMatmul);
    const P = @typeInfo(@typeInfo(Function).pointer.child).@"fn".param_types;
    const Fault = struct {
        var actual: Function = undefined;
        var calls: usize = 0;
        fn matmul(p0: P[0].?, p1: P[1].?, p2: P[2].?, p3: P[3].?, p4: P[4].?, p5: P[5].?, p6: P[6].?, p7: P[7].?, p8: P[8].?, p9: P[9].?, p10: P[10].?, p11: P[11].?, p12: P[12].?, p13: P[13].?, p14: P[14].?, p15: P[15].?) callconv(.c) c_int {
            calls += 1;
            if (calls == 2) return 13;
            return actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15);
        }
    };
    Fault.actual = compute.cublaslt.?.fns.cublasLtMatmul;
    compute.cublaslt.?.fns.cublasLtMatmul = Fault.matmul;
    defer compute.cublaslt.?.fns.cublasLtMatmul = Fault.actual;
    const stages = compute.stats.f16_cublaslt_activation_staging_calls;
    const successes = compute.florence.bart_ffn_calls;
    const waits = compute.ctx.stats.stream_syncs;
    Fault.calls = 0;
    try std.testing.expectError(error.CublasLtError, CudaCompute.florenceBartFfn(cb, input, weights, rows, dim, hidden));
    try std.testing.expectEqual(@as(usize, 2), Fault.calls); // first real GEMM and GELU ran
    try std.testing.expectEqual(stages + 1, compute.stats.f16_cublaslt_activation_staging_calls);
    try std.testing.expectEqual(successes, compute.florence.bart_ffn_calls);
    try std.testing.expect(compute.ctx.stats.stream_syncs > waits);
}

fn checkFlorenceMlpCommitBoundary(compute: *CudaCompute, cb: *const ops.ComputeBackend, input: CT, weights: [6]CT, rows: usize, dim: usize, hidden: usize) !void {
    const Launch = @TypeOf(@as(driver_mod.CudaDriver, undefined).fns.cuLaunchKernel);
    const L = @typeInfo(@typeInfo(Launch).pointer.child).@"fn".param_types;
    const LaunchProbe = struct {
        var actual: Launch = undefined;
        var calls: usize = 0;
        fn launch(p0: L[0].?, p1: L[1].?, p2: L[2].?, p3: L[3].?, p4: L[4].?, p5: L[5].?, p6: L[6].?, p7: L[7].?, p8: L[8].?, p9: L[9].?, p10: L[10].?) callconv(.c) driver_mod.CUresult {
            calls += 1;
            return actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10);
        }
    };
    LaunchProbe.actual = compute.ctx.driver.fns.cuLaunchKernel;
    compute.ctx.driver.fns.cuLaunchKernel = LaunchProbe.launch;
    defer compute.ctx.driver.fns.cuLaunchKernel = LaunchProbe.actual;
    const Heuristic = @TypeOf(@as(cublaslt_mod.CublasLt, undefined).fns.cublasLtMatmulAlgoGetHeuristic);
    const H = @typeInfo(@typeInfo(Heuristic).pointer.child).@"fn".param_types;
    const Metadata = struct {
        var actual: Heuristic = undefined;
        var calls: usize = 0;
        var status: c_int = 15;
        fn heuristic(p0: H[0].?, p1: H[1].?, p2: H[2].?, p3: H[3].?, p4: H[4].?, p5: H[5].?, p6: H[6].?, p7: H[7].?, p8: H[8].?, p9: H[9].?) callconv(.c) c_int {
            calls += 1;
            if (calls == 2) return status;
            return actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9);
        }
    };
    Metadata.actual = compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic;
    const cached = compute.cublaslt.?.tensor_core_plans.count();
    for ([_]c_int{ 15, 13 }) |status| {
        compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic = Metadata.heuristic;
        defer compute.cublaslt.?.fns.cublasLtMatmulAlgoGetHeuristic = Metadata.actual;
        Metadata.calls = 0;
        Metadata.status = status;
        LaunchProbe.calls = 0;
        const completed = compute.florence.fused_mlp_calls;
        const result = CudaCompute.florenceMlp(cb, input, weights, rows, dim, hidden);
        if (status == 15) try std.testing.expect((try result) == null) else try std.testing.expectError(error.CublasLtError, result);
        try std.testing.expectEqual(@as(usize, 2), Metadata.calls);
        try std.testing.expectEqual(@as(usize, 0), LaunchProbe.calls);
        try std.testing.expectEqual(completed, compute.florence.fused_mlp_calls);
        try std.testing.expectEqual(cached, compute.cublaslt.?.tensor_core_plans.count());
    }
    const Matmul = @TypeOf(@as(cublaslt_mod.CublasLt, undefined).fns.cublasLtMatmul);
    const M = @typeInfo(@typeInfo(Matmul).pointer.child).@"fn".param_types;
    const Submit = struct {
        var actual: Matmul = undefined;
        var calls: usize = 0;
        var fail_at: usize = 1;
        fn matmul(p0: M[0].?, p1: M[1].?, p2: M[2].?, p3: M[3].?, p4: M[4].?, p5: M[5].?, p6: M[6].?, p7: M[7].?, p8: M[8].?, p9: M[9].?, p10: M[10].?, p11: M[11].?, p12: M[12].?, p13: M[13].?, p14: M[14].?, p15: M[15].?) callconv(.c) c_int {
            calls += 1;
            const status = actual(p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15);
            if (status != 0) return status;
            return if (calls == fail_at) 13 else 0;
        }
    };
    Submit.actual = compute.cublaslt.?.fns.cublasLtMatmul;
    compute.cublaslt.?.fns.cublasLtMatmul = Submit.matmul;
    defer compute.cublaslt.?.fns.cublasLtMatmul = Submit.actual;
    for ([_]usize{ 1, 2 }) |fail_at| {
        Submit.calls = 0;
        Submit.fail_at = fail_at;
        LaunchProbe.calls = 0;
        const waits = compute.ctx.stats.stream_syncs;
        const completed = compute.florence.fused_mlp_calls;
        try std.testing.expectError(error.CublasLtError, CudaCompute.florenceMlp(cb, input, weights, rows, dim, hidden));
        try std.testing.expectEqual(fail_at, Submit.calls);
        // Norm precedes the first real GEMM; GELU precedes the second.
        try std.testing.expectEqual(fail_at, LaunchProbe.calls);
        try std.testing.expect(compute.ctx.stats.stream_syncs > waits);
        try std.testing.expectEqual(completed, compute.florence.fused_mlp_calls);
    }
}

const built_architectures = @import("../../../../architectures/built.zig");
