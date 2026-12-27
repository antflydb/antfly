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

//! GLiNER paths of `CudaCompute`.
//!
//! Only GLiNER-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const buffer_mod = @import("../../buffer.zig");
const ops = @import("../../../ops.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const cuda_compute = @import("../../cuda_compute.zig");
const driver_mod = @import("../../driver.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const CudaTensor = cuda_compute.CudaTensor;
const OwnedF32Output = cuda_compute.OwnedF32Output;
const allocDeviceBuffer = cuda_compute.allocDeviceBuffer;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const allocShape2 = cuda_compute.allocShape2;
const checkedMul = cuda_compute.checkedMul;
const compactDebertaRelativeProjectionEnabled = cuda_compute.compactDebertaRelativeProjectionEnabled;
const createTensor = cuda_compute.createTensor;
const createTensorWithDType = cuda_compute.createTensorWithDType;
const discardUnpublishedDeviceBuffer = cuda_compute.discardUnpublishedDeviceBuffer;
const embeddingLookup = cuda_compute.embeddingLookup;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const freeTensor = cuda_compute.freeTensor;
const getWeight = cuda_compute.getWeight;
const gliner25Bf16FfnAvailable = cuda_compute.gliner25Bf16FfnAvailable;
const gliner25NormInput = cuda_compute.gliner25NormInput;
const isBf16Weight = cuda_compute.isBf16Weight;
const isKnownQuant = cuda_compute.isKnownQuant;
const linear = cuda_compute.linear;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const tensorFromCt = cuda_compute.tensorFromCt;
const trainingBlas = cuda_compute.trainingBlas;
const tryGliner25Bf16Attention = cuda_compute.tryGliner25Bf16Attention;
const uploadTempI64 = cuda_compute.uploadTempI64;
const uploadTempU32Pair = cuda_compute.uploadTempU32Pair;

/// GLiNER state carried by `CudaCompute.gliner`.
pub const State = struct {
    // Explicit offline candidate; managed precision policy still rejects BF16.
    deberta_bf16: bool = false,
    bf16_reference: bool = false,
    bf16_full: @import("gliner25_bf16_full.zig").Module = .{},
    relative_generation: u64 = 0,
    relative_cache: @import("gliner25_relative_cache.zig").Cache = .{},
    gliner25_fast_f32_enabled: bool = false,
    gliner25_fast_f32_unavailable: bool = false,
    gliner25_fast_f32: @import("gliner25_fast_f32.zig").Module = .{},
    encoder_attention: bool = false,
    mixed_attention: bool = false,
    boundary_inference: bool = false,
    /// Boundary (relative) attention of width 64 runs the F16 tensor-core
    /// tiles of `mixed_attention` while the projections keep F32 weights.
    tensor_core_boundary_attention: bool = false,
    /// Diagnostic boundary compute mirrors. Original artifact tensors retain
    /// their FP32 identity; these buffers are owned for the model lifetime.
    boundary_f16_mirrors: std.AutoHashMapUnmanaged(driver_mod.CUdeviceptr, buffer_mod.DeviceBuffer) = .{},
    /// Opt-in decoded Q8 projection mirrors for the authenticated Decide-1B
    /// bundle. Raw Q8 embeddings/weights and all F32 heads remain resident.
    q8_f16_mirrors: bool = false,
    /// Long-context attention for the opt-in Q8 mirror profile. Kept separate
    /// from dense mixed precision and disabled without all 112 mirrors.
    q8_f16_attention: bool = false,
};

pub fn glinerWordEmbeddings(ctx: *anyopaque, request: *const ops.GlinerWordEmbeddingsRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const hidden_tensor = tensorFromCt(request.hidden);
    try ensureF32(hidden_tensor);
    if (request.batch == 0 or request.seq_len == 0 or request.hidden_size == 0) return error.InvalidShape;
    const token_count = try checkedMul(request.batch, request.seq_len);
    if (request.words_mask.len < token_count) return error.InvalidShape;
    try ensureCount(hidden_tensor, try checkedMul(token_count, request.hidden_size));

    const out_rows = try checkedMul(request.batch, request.num_words);
    const out_count = try checkedMul(out_rows, request.hidden_size);
    const shape = try allocShape2(self.allocator, out_rows, request.hidden_size);
    errdefer self.allocator.free(shape);
    var device = try allocDeviceBuffer(self, out_count * @sizeOf(f32));
    errdefer discardUnpublishedDeviceBuffer(self, &device);
    if (out_count == 0) return try createTensor(self, device, shape, out_count);

    const mask_device = try uploadTempI64(self, request.words_mask[0..token_count]);
    try self.kernels.launchGlinerWordEmbeddingsF32(
        &self.ctx,
        device,
        hidden_tensor.buffer,
        mask_device,
        request.batch,
        request.seq_len,
        request.hidden_size,
        request.num_words,
    );
    self.stats.launch_embedding += 1;
    return try createTensor(self, device, shape, out_count);
}

pub fn glinerLabelGruCombined(ctx: *anyopaque, request: *const ops.GlinerLabelGruCombinedRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const label_tensor = tensorFromCt(request.label_embeddings);
    try ensureF32(label_tensor);
    if (request.num_labels == 0 or request.hidden_size == 0) return error.InvalidShape;
    try ensureCount(label_tensor, try checkedMul(request.num_labels, request.hidden_size));

    const pos_w = try getWeight(ctx, "count_embed.pos_embedding.weight");
    const pos_tensor = tensorFromCt(pos_w);
    if (pos_tensor.elem_count < request.hidden_size) return error.InvalidShape;

    const label_count = try checkedMul(request.num_labels, request.hidden_size);
    const gate_dim = try checkedMul(request.hidden_size, 3);

    const pos_ct = if (pos_tensor.quant_type == null) blk: {
        if (pos_tensor.dtype != .f32) return null;
        const pos_shape = try allocShape2(self.allocator, request.num_labels, request.hidden_size);
        var pos_shape_owned = false;
        errdefer if (!pos_shape_owned) self.allocator.free(pos_shape);
        var pos_device = try allocDeviceBuffer(self, label_count * @sizeOf(f32));
        var pos_device_owned = false;
        errdefer if (!pos_device_owned) discardUnpublishedDeviceBuffer(self, &pos_device);
        try self.kernels.launchRepeatFirstRowF32(&self.ctx, pos_device, pos_tensor.buffer, request.num_labels, request.hidden_size);
        self.stats.launch_other += 1;
        const repeated = try createTensor(self, pos_device, pos_shape, label_count);
        pos_shape_owned = true;
        pos_device_owned = true;
        break :blk repeated;
    } else blk: {
        if (!isKnownQuant(pos_tensor, .Q4_K)) return null;
        if (request.hidden_size == 0 or request.hidden_size % 256 != 0) return error.InvalidShape;
        const zero_ids = try self.allocator.alloc(i64, request.num_labels);
        defer self.allocator.free(zero_ids);
        @memset(zero_ids, 0);
        break :blk try embeddingLookup(ctx, pos_w, zero_ids, request.num_labels, request.hidden_size);
    };
    defer freeTensor(ctx, pos_ct);

    const w_ih = try getWeight(ctx, "count_embed.gru.weight_ih_l0");
    const b_ih = try getWeight(ctx, "count_embed.gru.bias_ih_l0");
    const gi = try linear(ctx, pos_ct, w_ih, b_ih, request.num_labels, request.hidden_size, gate_dim);
    defer freeTensor(ctx, gi);

    const w_hh = try getWeight(ctx, "count_embed.gru.weight_hh_l0");
    const b_hh = try getWeight(ctx, "count_embed.gru.bias_hh_l0");
    const gh = try linear(ctx, request.label_embeddings, w_hh, b_hh, request.num_labels, request.hidden_size, gate_dim);
    defer freeTensor(ctx, gh);

    const gi_tensor = tensorFromCt(gi);
    const gh_tensor = tensorFromCt(gh);
    const shape = try allocShape2(self.allocator, request.num_labels, request.hidden_size);
    errdefer self.allocator.free(shape);
    var device = try allocDeviceBuffer(self, label_count * @sizeOf(f32));
    errdefer discardUnpublishedDeviceBuffer(self, &device);
    try self.kernels.launchGlinerGruCombineF32(
        &self.ctx,
        device,
        label_tensor.buffer,
        gi_tensor.buffer,
        gh_tensor.buffer,
        request.num_labels,
        request.hidden_size,
        request.add_residual,
    );
    self.stats.launch_other += 1;
    self.stats.gliner_label_gru_calls += 1;
    if (!request.add_residual) self.stats.gliner_label_gru_no_residual_calls += 1;
    return try createTensor(self, device, shape, label_count);
}

pub fn glinerGatherConcatRelu(ctx: *anyopaque, request: *const ops.GlinerGatherConcatReluRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (self.kernels.gliner_gather_concat_relu_f32 == null) return null;
    if (request.start_rows.len != request.rows or request.end_rows.len != request.rows) return error.InvalidShape;

    const start_tensor = tensorFromCt(request.start);
    const end_tensor = tensorFromCt(request.end);
    try ensureF32(start_tensor);
    try ensureF32(end_tensor);
    try ensureCount(start_tensor, try checkedMul(request.source_rows, request.dim));
    try ensureCount(end_tensor, try checkedMul(request.source_rows, request.dim));

    const row_devices = try uploadTempU32Pair(self, request.start_rows, request.end_rows);
    const out_dim = try checkedMul(request.dim, 2);
    const out_count = try checkedMul(request.rows, out_dim);
    var output = try OwnedF32Output.alloc2(self, request.rows, out_dim, out_count);
    defer output.deinit();
    const device = output.buffer;
    try self.kernels.launchGlinerGatherConcatReluF32(
        &self.ctx,
        device,
        start_tensor.buffer,
        end_tensor.buffer,
        row_devices.first,
        row_devices.second,
        request.source_rows,
        request.rows,
        request.dim,
    );
    self.stats.launch_other += 1;
    return output.intoTensor();
}

test "GLiNER BF16 optional FP32 softmax is required before upload and dispatch" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    var compute = CudaCompute.init(std.testing.allocator) catch |err| {
        if (platform.env.getenvBool("ANTFLY_REQUIRE_CUDA_TESTS")) return err;
        return error.SkipZigTest;
    };
    defer compute.deinit();
    const policy = @import("../../../../models/gliner25_bf16_policy.zig");
    const blas = try trainingBlas(&compute);
    if (!policy.runtimeEligible(compute.ctx.info.nameSlice(), compute.ctx.info.compute_major, compute.ctx.info.compute_minor, compute.ctx.info.driver_version, blas.version, if (compute.cublaslt) |lt| lt.version else null)) return error.SkipZigTest;
    try std.testing.expect(compute.prepareQualifiedGlinerBf16());
    const lt_version = compute.cublaslt.?.version;
    compute.cublaslt.?.version = 120800;
    try std.testing.expect(!compute.prepareQualifiedGlinerBf16());
    compute.cublaslt.?.version = lt_version;
    const saved = compute.kernels.gliner25_attention_softmax_f32;
    compute.kernels.gliner25_attention_softmax_f32 = null;
    defer compute.kernels.gliner25_attention_softmax_f32 = saved;
    try std.testing.expect(!compute.prepareQualifiedGlinerBf16());
    compute.gliner.deberta_bf16 = true;
    try std.testing.expect(!gliner25Bf16FfnAvailable(&compute));
    try std.testing.expect(!compactDebertaRelativeProjectionEnabled(&compute, 128));
    // The projections must decline before reading or allocating operands:
    // emitting BF16 QKV here would strand inference on the F32-only fallback.
    try std.testing.expectEqual(@as(?ops.DebertaBf16ProjectionsResult, null), try gliner25Bf16Projections(&compute, &.{
        .input = undefined,
        .weights = undefined,
        .biases = undefined,
        .count = 3,
        .rows = 128,
        .hidden = 768,
        .batch = 1,
        .sequence = 128,
    }));
    try std.testing.expect(!try tryGliner25Bf16Attention(&compute, .{}, @splat(.{}), 1, 128, 12, 255, false, true));
}

pub fn gliner25DenseFfnLayerNorm(ctx: *anyopaque, request: *const ops.DenseFfnLayerNormRequest) anyerror!?CT {
    if (!gliner25Bf16FfnAvailable(ctx)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const ffn = @import("gliner25_bf16_ffn.zig");
    _ = ffn.plan(request.rows, request.hidden_size, request.intermediate_size) orelse return null;
    if (request.activation != .gelu and request.activation != .gelu_exact) return null;
    const values = [_]*const CudaTensor{ tensorFromCt(request.input), tensorFromCt(request.residual), tensorFromCt(request.first_weight), tensorFromCt(request.first_bias), tensorFromCt(request.second_weight), tensorFromCt(request.second_bias), tensorFromCt(request.layer_norm_weight), tensorFromCt(request.layer_norm_bias) };
    if (!isBf16Weight(values[2]) or !isBf16Weight(values[4])) return null;
    for ([_]usize{ 0, 1, 3, 5, 6, 7 }) |i| try ensureF32(values[i]);
    const expected = [_]usize{ request.rows * request.hidden_size, request.rows * request.hidden_size, request.hidden_size * request.intermediate_size, request.intermediate_size, request.hidden_size * request.intermediate_size, request.hidden_size, request.hidden_size, request.hidden_size };
    for (values, expected) |value, n| try ensureCount(value, n);
    // The fused bias epilogue rounds once at the PyTorch Linear boundary.
    // If the immutable BF16 bias cache is denied, retain those semantics using
    // the F32 dot temporary and the subsequent bias/cast/GELU kernel instead.
    var reference = self.gliner.bf16_full;
    var first_bias_bf16: buffer_mod.DeviceBuffer = .{};
    if (self.gliner.bf16_reference and reference.flags & 2097152 != 0) {
        first_bias_bf16 = try gliner25ProjectionBias(self, values[3], request.intermediate_size);
        if (first_bias_bf16.ptr == 0) {
            reference.flags = (reference.flags & ~@as(u32, 2097152)) | 131072;
        }
    }
    const p = ffn.planWithFloatDot(request.rows, request.hidden_size, request.intermediate_size, self.gliner.bf16_reference and reference.flags & 131072 != 0 and reference.flags & 2097152 == 0) orelse return null;
    const shape = try allocShape2(self.allocator, request.rows, request.hidden_size);
    errdefer self.allocator.free(shape);
    const output_mirror = if (self.kernels.gliner25_norm_bf16_mirror != null) try self.gliner.relative_cache.reserveNorm(&self.ctx, request.rows * request.hidden_size) else null;
    const input_mirror = gliner25NormInput(self, values[0]);
    var bank = try allocOperationScratch(self, p.temporary_bytes);
    defer releaseDeviceBuffer(self, &bank);
    const temporary = try p.bind(bank, input_mirror);
    var output = try allocDeviceBuffer(self, p.narrow);
    errdefer releaseDeviceBuffer(self, &output);
    const workspace = try self.cublaslt_workspace_scratch.acquire(&self.ctx, @import("gliner25_bf16_attention.zig").workspace_limit);
    var inputs: [8]buffer_mod.DeviceBuffer = undefined;
    for (&inputs, values) |*buffer, value| buffer.* = value.buffer;
    if (output_mirror != null) self.gliner.relative_cache.invalidateNorm();
    const classic_down = try ffn.runWithReference(&self.ctx, &self.cublaslt.?, &self.kernels, workspace, output, temporary, inputs, input_mirror != null, output_mirror orelse .{}, request.rows, request.hidden_size, request.intermediate_size, request.eps, request.activation == .gelu_exact, if (self.gliner.bf16_reference) &reference else null, first_bias_bf16, if (self.gliner.bf16_reference and reference.flags & @import("gliner25_bf16_full.zig").separate_output_bias_flag != 0) try trainingBlas(self) else null);
    self.stats.gliner25_bf16_ffn_calls += 1;
    self.stats.gliner25_bf16_classic_linear_calls += @intFromBool(classic_down);
    self.stats.bf16_cublaslt_linear_calls += if (classic_down) @as(usize, 1) else 2;
    if (input_mirror == null) self.stats.bf16_cublaslt_activation_staging_calls += 1;
    self.stats.launch_linear += 2;
    self.stats.launch_elementwise += 1;
    self.stats.launch_norm += 1;
    self.stats.launch_norm_add_layer += 1;
    const result = try createTensor(self, output, shape, request.rows * request.hidden_size);
    if (output_mirror != null) {
        tensorFromCt(result).gliner_norm_generation = self.gliner.relative_cache.publishNorm(output.ptr, request.rows * request.hidden_size);
        self.stats.gliner25_bf16_norm_mirror_calls += 1;
        self.stats.gliner25_bf16_relative_cache_bytes = self.gliner.relative_cache.bytes;
    }
    return result;
}

fn gliner25RelativeKey(self: *CudaCompute, request: *const ops.DebertaBf16ProjectionsRequest) ?@import("gliner25_relative_cache.zig").Key {
    const policy = request.relative_policy orelse return null;
    if (request.count != 2 or self.resident_training_cache or self.lazy_host_store != null or !std.math.isFinite(policy.normalization_eps) or policy.normalization_eps <= 0) return null;
    const table = self.resident_weights.get("encoder.rel_embeddings.weight") orelse return null;
    const norm_weight = self.resident_weights.get("encoder.LayerNorm.weight") orelse return null;
    const norm_bias = self.resident_weights.get("encoder.LayerNorm.bias") orelse return null;
    if (table.dtype != .f32 or table.elem_count != @as(usize, policy.max_position) * request.hidden or norm_weight.dtype != .f32 or norm_weight.elem_count != request.hidden or norm_bias.dtype != .f32 or norm_bias.elem_count != request.hidden) return null;
    var sources: [7]u64 = .{ table.buffer.ptr, norm_weight.buffer.ptr, norm_bias.buffer.ptr, 0, 0, 0, 0 };
    const handles = [_]CT{ request.weights[0], request.biases[0], request.weights[1], request.biases[1] };
    for (handles, 3..) |handle, i| sources[i] = tensorFromCt(handle).buffer.ptr;
    const key: @import("gliner25_relative_cache.zig").Key = .{ .sources = sources, .generation = self.gliner.relative_generation, .sequence = request.sequence, .rows = request.rows, .hidden = request.hidden, .layout = @backingInt(policy.layout), .eps_bits = @bitCast(policy.normalization_eps), .buckets = policy.position_buckets, .positions = policy.max_position };
    // A hit was already proved to reference resident immutable model weights
    // at publication. Keep the O(weight-count) membership scan cold-only.
    if (self.gliner.relative_cache.contains(key)) return key;
    for (handles) |handle| {
        const source = tensorFromCt(handle);
        var resident = self.resident_weights.valueIterator();
        var found = false;
        while (resident.next()) |value| if (value.buffer.ptr == source.buffer.ptr and value.dtype == source.dtype and value.elem_count == source.elem_count) {
            found = true;
            break;
        };
        if (!found) return null;
    }
    return key;
}

fn gliner25ProjectionBias(self: *CudaCompute, tensor: *const CudaTensor, hidden: usize) !buffer_mod.DeviceBuffer {
    const cache = &self.gliner.relative_cache;
    const key = @import("gliner25_relative_cache.zig").BiasKey{ .source = tensor.buffer.ptr, .generation = self.gliner.relative_generation, .count = hidden };
    if (cache.getBias(key)) |value| {
        self.stats.gliner25_bf16_bias_cache_hits += 1;
        return value;
    }
    // Publication is restricted to immutable resident checkpoint sources.
    var resident = self.resident_weights.valueIterator();
    var found = false;
    while (resident.next()) |value| if (value.buffer.ptr == tensor.buffer.ptr and value.dtype == .f32 and value.elem_count == hidden) {
        found = true;
        break;
    };
    if (!found) return .{};
    const result = try cache.publishBias(self.allocator, &self.ctx, &self.kernels, key, tensor.buffer);
    self.stats.gliner25_bf16_relative_cache_bytes = cache.bytes;
    return result orelse .{};
}

fn gliner25BorrowRelative(self: *CudaCompute, buffers: [2]buffer_mod.DeviceBuffer, rows: usize, hidden: usize) !ops.DebertaBf16ProjectionsResult {
    var result: ops.DebertaBf16ProjectionsResult = @splat(null);
    errdefer for (result) |value| if (value) |tensor| freeTensor(self, tensor);
    for (buffers, 0..) |buffer, i| {
        const shape = try allocShape2(self.allocator, rows, hidden);
        const tensor = createTensorWithDType(self, buffer, shape, rows * hidden, .bf16) catch |err| {
            self.allocator.free(shape);
            return err;
        };
        tensorFromCt(tensor).owns_buffer = false;
        tensorFromCt(tensor).resident_owner = self;
        tensorFromCt(tensor).strict_resident_training = true;
        result[i] = tensor;
    }
    return result;
}

pub fn gliner25Bf16Projections(ctx: *anyopaque, request: *const ops.DebertaBf16ProjectionsRequest) anyerror!?ops.DebertaBf16ProjectionsResult {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const helper = @import("gliner25_bf16_projections.zig");
    if (!self.gliner.deberta_bf16 or !self.gliner25Bf16CapabilitiesAvailable() or
        request.batch == 0 or request.batch > 8 or request.sequence == 0 or request.sequence > 512 or (!self.gliner.bf16_reference and request.sequence % 8 != 0) or
        helper.plan(request.rows, request.hidden, request.count) == null) return null;
    const blas = trainingBlas(self) catch return null;
    if (!blas.supportsWorkspace() or !blas.supportsBf16PointerBatches()) return null;
    const workspace = self.cublaslt_workspace_scratch.acquire(&self.ctx, @import("gliner25_bf16_attention.zig").workspace_limit) catch return null;
    const input = tensorFromCt(request.input);
    try ensureF32(input);
    try ensureCount(input, request.rows * request.hidden);
    var weights: [3]buffer_mod.DeviceBuffer = @splat(.{});
    var biases: [3]buffer_mod.DeviceBuffer = @splat(.{});
    for (0..request.count) |i| {
        const weight = tensorFromCt(request.weights[i]);
        const bias = tensorFromCt(request.biases[i]);
        if (!isBf16Weight(weight)) return null;
        try ensureCount(weight, request.hidden * request.hidden);
        try ensureF32(bias);
        try ensureCount(bias, request.hidden);
        weights[i] = weight.buffer;
        biases[i] = bias.buffer;
    }
    // Captured work can outlive a later cache eviction. Keep its relative
    // operands private even if the driver capture was started externally.
    const cache_key = if (request.relative_policy != null and !try self.ctx.streamCaptureActive()) gliner25RelativeKey(self, request) else null;
    if (cache_key) |key| {
        if (self.gliner.relative_cache.get(key)) |cached| {
            self.stats.gliner25_bf16_relative_cache_hits += 1;
            return try gliner25BorrowRelative(self, cached, request.rows, request.hidden);
        }
        self.stats.gliner25_bf16_relative_cache_misses += 1;
    }
    var outputs: [3]buffer_mod.DeviceBuffer = @splat(.{});
    defer for (&outputs) |*value| if (value.ptr != 0) releaseDeviceBuffer(self, value);
    const p = helper.plan(request.rows, request.hidden, request.count).?;
    for (outputs[0..request.count]) |*value| value.* = try allocDeviceBuffer(self, p.output_bytes);
    var cached_biases: [3]buffer_mod.DeviceBuffer = @splat(.{});
    for (0..request.count) |i| cached_biases[i] = try gliner25ProjectionBias(self, tensorFromCt(request.biases[i]), request.hidden);
    const native_input = gliner25NormInput(self, input) orelse buffer_mod.DeviceBuffer{};
    // A warm norm mirror and immutable bias cache already own every operand.
    // Avoid allocating an unused staging buffer on each encoder layer.
    var temporary = if (helper.needsTemporary(native_input, cached_biases, request.count)) try allocOperationScratch(self, p.temporary_bytes) else buffer_mod.DeviceBuffer{};
    defer releaseDeviceBuffer(self, &temporary);
    try helper.run(&self.ctx, &self.cublaslt.?, &self.kernels, workspace, outputs, temporary, input.buffer, weights, biases, cached_biases, native_input, request.rows, request.hidden, request.count);
    var result: ops.DebertaBf16ProjectionsResult = @splat(null);
    errdefer for (result) |value| if (value) |tensor| freeTensor(ctx, tensor);
    for (0..request.count) |i| {
        const shape = try allocShape2(self.allocator, request.rows, request.hidden);
        result[i] = createTensorWithDType(self, outputs[i], shape, request.rows * request.hidden, .bf16) catch |err| {
            self.allocator.free(shape);
            return err;
        };
        outputs[i] = .{};
        tensorFromCt(result[i].?).resident_owner = self;
        tensorFromCt(result[i].?).strict_resident_training = true;
    }
    if (cache_key) |key| {
        _ = try self.gliner.relative_cache.publish(self.allocator, &self.ctx, key, .{ tensorFromCt(result[0].?).buffer, tensorFromCt(result[1].?).buffer });
        self.stats.gliner25_bf16_relative_cache_bytes = self.gliner.relative_cache.bytes;
    }
    self.stats.gliner25_bf16_projection_calls += 1;
    return result;
}
