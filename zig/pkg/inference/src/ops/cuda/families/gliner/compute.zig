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
const isBf16Weight = cuda_compute.isBf16Weight;
const isKnownQuant = cuda_compute.isKnownQuant;
const linear = cuda_compute.linear;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const tensorFromCt = cuda_compute.tensorFromCt;
const trainingBlas = cuda_compute.trainingBlas;
const uploadTempI64 = cuda_compute.uploadTempI64;
const uploadTempU32Pair = cuda_compute.uploadTempU32Pair;

/// GLiNER state carried by `CudaCompute.gliner`.
pub const State = struct {
    encoder_attention: bool = false,
    mixed_attention: bool = false,
    boundary_inference: bool = false,
    /// Boundary encoder matrices are stored in BF16: its norms and GELU also
    /// store BF16 copies of their outputs for the linears that read them.
    boundary_bf16_activations: bool = false,
    /// Boundary (relative) attention of width 64 runs the F16 tensor-core
    /// tiles of `mixed_attention` while the projections keep F32 weights.
    tensor_core_boundary_attention: bool = false,
    /// Diagnostic boundary compute mirrors. Original artifact tensors retain
    /// their FP32 identity; these buffers are owned for the model lifetime.
    /// Keyed by weight address and outside the forward replay pin token
    /// (`plan_pins`): safe only while entries are built before a pin (on
    /// first use) and freed at deinit. Any eviction added later must bump
    /// `resident_weights_generation`.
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
