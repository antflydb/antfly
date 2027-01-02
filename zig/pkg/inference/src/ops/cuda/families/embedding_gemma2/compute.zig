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

//! EmbeddingGemma 2 paths of `CudaCompute`.
//!
//! Only EmbeddingGemma 2-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const InferenceExecutionControl = @import("../../../../execution_control.zig").InferenceExecutionControl;
const buffer_mod = @import("../../buffer.zig");
const cuda_artifact = @import("../../artifact.zig");
const cudnn_sdpa_mod = @import("../../cudnn_sdpa.zig");
const driver_mod = @import("../../driver.zig");
const embedding_gemma2_arch = @import("../../../../architectures/embedding_gemma2_reference.zig");
const embedding_gemma2_cuda = @import("../../encoder_multimodal.zig");
const embedding_gemma2_global = @import("global.zig");
const embedding_gemma2_model = @import("../../../../models/embedding_gemma2.zig");
const embedding_gemma2_policy_mod = @import("policy.zig");
const embedding_gemma2_vision = @import("vision.zig");
const graph_mod = @import("../../graph.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const cuda_compute = @import("../../cuda_compute.zig");
const CudaTensor = cuda_compute.CudaTensor;
const scratch_mod = @import("../../scratch.zig");
const CudaCompute = cuda_compute.CudaCompute;
const AttentionWorkspace = cuda_compute.AttentionWorkspace;
const Bf16MatmulProgram = cuda_compute.Bf16MatmulProgram;
const CT = cuda_compute.CT;
const EmbeddingGemma2VisionPlan = cuda_compute.EmbeddingGemma2VisionPlan;
const EncoderOperations = cuda_compute.EncoderOperations;
const alignedWorkspaceSize = cuda_compute.alignedWorkspaceSize;
const allocDeviceBuffer = cuda_compute.allocDeviceBuffer;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const allocShape2 = cuda_compute.allocShape2;
const appendWorkspaceRegion = cuda_compute.appendWorkspaceRegion;
const audioExecutionOp = cuda_compute.audioExecutionOp;
const checkedAdd = cuda_compute.checkedAdd;
const checkedMul = cuda_compute.checkedMul;
const copyFromDeviceTracked = cuda_compute.copyFromDeviceTracked;
const copyFromHostTracked = cuda_compute.copyFromHostTracked;
const copyToHostTracked = cuda_compute.copyToHostTracked;
const copyToHostTrackedAndSync = cuda_compute.copyToHostTrackedAndSync;
const createTensor = cuda_compute.createTensor;
const cublasLtWorkspace = cuda_compute.cublasLtWorkspace;
const dupeShape = cuda_compute.dupeShape;
const embeddingGemma2Matmul = cuda_compute.embeddingGemma2Matmul;
const embeddingGemma2VisionPlan = cuda_compute.embeddingGemma2VisionPlan;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const f32ToBf16BitsRoundNearestEven = cuda_compute.f32ToBf16BitsRoundNearestEven;
const freeTensor = cuda_compute.freeTensor;
const metadataOnlyTestCompute = cuda_compute.metadataOnlyTestCompute;
const mropeWithDevicePositionsProducts = cuda_compute.mropeWithDevicePositionsProducts;
const multiplyScalar = cuda_compute.multiplyScalar;
const noteDownloadBucket = cuda_compute.noteDownloadBucket;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const tensorFromCt = cuda_compute.tensorFromCt;
const tryReducedVisionCudnn = cuda_compute.tryReducedVisionCudnn;
const AllocationStats = CudaCompute.AllocationStats;
const CacheFunding = CudaCompute.CacheFunding;
const encoderSourceMaskKind = CudaCompute.encoderSourceMaskKind;

/// EmbeddingGemma 2 state carried by `CudaCompute.embedding_gemma2`.
pub const State = struct {
    cudnn_attention_scratch: scratch_mod.DeviceScratch = .{},
    global_scratch: embedding_gemma2_global.Scratch = .{},
    cudnn: ?cudnn_sdpa_mod.Module = null,
    cudnn_unavailable: bool = false,
    /// Lazily loaded because only EmbeddingGemma 2 needs the bidirectional
    /// BF16 encoder kernels. Session serialization owns its mutable stats and
    /// all scratch remains in the ordinary CudaCompute arena.
    module: ?embedding_gemma2_cuda.Module = null,
    weights_validated: bool = false,
    vision_weights_validated: bool = false,
    resize: @import("resize.zig").Cache = .{},
    native_vision_launches: usize = 0,
    media_batches: usize = 0,
    constants: std.StringHashMapUnmanaged(*CudaTensor) = .empty,
    // Actual live roots include held borrowers after cache membership moves.
    constant_bytes: std.atomic.Value(usize) = .init(0),
    constant_count: std.atomic.Value(usize) = .init(0),
    constant_generation: u64 = 0,
    patch_rows_written: usize = 0,
    audio_constant_hits: u64 = 0,
    constant_hits: u64 = 0,
    constant_misses: u64 = 0,
    execution: @import("../../../../backends/embedding_gemma2_cuda.zig").Cache = .{},
    vision_graph_replays: u64 = 0,
    policy: @import("policy.zig").Policy = .{},
};

pub const EmbeddingGemma2TrainingAllocationStats = AllocationStats;

/// Applies to every physical DeviceBuffer owned by this CUDA context,
/// including loaded base weights, BF16 mirrors, adapter state, tape, and
/// cached temporaries. Driver/library-private allocations remain outside
/// this meter and require deployment headroom.
pub fn setEmbeddingGemma2TrainingDeviceLimit(self: *CudaCompute, bytes: usize) !void {
    if (self.capability_profile != .embedding_gemma2) return error.InvalidEmbeddingGemma2TrainingShape;
    try self.ctx.device_allocations.setLimit(bytes);
}

pub fn embeddingGemma2TrainingAllocationStats(self: *CudaCompute) EmbeddingGemma2TrainingAllocationStats {
    return self.allocationStats();
}

pub fn validateEmbeddingGemma2WeightShape(self: *CudaCompute, name: []const u8, expected: []const i64) !void {
    const tensor = try self.embeddingGemma2Weight(name);
    if (tensor.dtype != .bf16 and tensor.dtype != .f32)
        return error.EmbeddingGemma2RequiresBf16Weights;
    if (!std.mem.eql(i64, tensor.shape, expected)) return error.InvalidWeightShape;
}

pub fn validateEmbeddingGemma2Weights(self: *CudaCompute, config: embedding_gemma2_model.Config) !void {
    if (self.embedding_gemma2.weights_validated) return;
    const hidden: i64 = @intCast(config.hidden_size);
    const intermediate: i64 = @intCast(config.intermediate_size);
    const output_dim: i64 = @intCast(config.outputDim());
    try self.validateEmbeddingGemma2WeightShape(embedding_gemma2_arch.WeightNames.token_embedding, &.{ @intCast(config.vocab_size), hidden });
    try self.validateEmbeddingGemma2WeightShape(embedding_gemma2_arch.WeightNames.ple_projection, &.{ @intCast(config.num_hidden_layers * config.hidden_size), hidden });
    try self.validateEmbeddingGemma2WeightShape(embedding_gemma2_arch.WeightNames.ple_norm, &.{hidden});
    try self.validateEmbeddingGemma2WeightShape(embedding_gemma2_arch.WeightNames.final_norm, &.{hidden});
    try self.validateEmbeddingGemma2WeightShape(embedding_gemma2_arch.WeightNames.output_projection, &.{ output_dim, hidden });
    var name_buf: [256]u8 = undefined;
    for (0..config.num_hidden_layers) |layer_index| {
        const lc = try config.layer(layer_index);
        const query_width: i64 = @intCast(lc.queryWidth());
        const kv_width: i64 = @intCast(lc.keyValueWidth());
        const head_dim: i64 = @intCast(lc.head_dim);
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "input_layernorm.weight"), &.{hidden});
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "self_attn.q_proj.weight"), &.{ query_width, hidden });
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "self_attn.k_proj.weight"), &.{ kv_width, hidden });
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "self_attn.v_proj.weight"), &.{ kv_width, hidden });
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "self_attn.o_proj.weight"), &.{ hidden, query_width });
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "self_attn.q_norm.weight"), &.{head_dim});
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "self_attn.k_norm.weight"), &.{head_dim});
        inline for (.{ "post_attention_layernorm.weight", "pre_feedforward_layernorm.weight", "post_feedforward_layernorm.weight", "ple_block.post_per_layer_input_norm.weight" }) |suffix|
            try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, suffix), &.{hidden});
        inline for (.{ "mlp.gate_proj.weight", "mlp.up_proj.weight" }) |suffix|
            try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, suffix), &.{ intermediate, hidden });
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "mlp.down_proj.weight"), &.{ hidden, intermediate });
        inline for (.{ "ple_block.per_layer_input_gate.weight", "ple_block.per_layer_projection.weight" }) |suffix|
            try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, suffix), &.{ hidden, hidden });
        try self.validateEmbeddingGemma2WeightShape(try embedding_gemma2_arch.layerWeightName(&name_buf, layer_index, "layer_scalar"), &.{1});
    }
    self.embedding_gemma2.weights_validated = true;
}

/// The resident encoder's inputs: projected media rows only. Text token
/// ids run the ops forward through the model's plans.
pub const EmbeddingGemma2Input = union(enum) {
    input_embeddings: []const f32,
    /// Borrowed F32 rows produced by this session; caller retains ownership.
    resident_embeddings: CT,
};

pub fn evictEmbeddingGemma2Caches(self: *CudaCompute) !void {
    if (self.audio_execution_active) return error.ResourceTemporarilyUnavailable;
    try self.audio_plans.clearWithCleanup(.{});
    try self.embedding_gemma2.resize.clear(&self.ctx);
    try self.embedding_gemma2.execution.clear(self.allocator, &self.ctx);
    try self.embedding_gemma2.global_scratch.clear(&self.ctx);
    try self.clearEmbeddingGemma2Constants(false);
    _ = try self.ctx.evictVideoDecoder();
}

pub fn runEmbeddingGemma2(
    self: *CudaCompute,
    allocator: std.mem.Allocator,
    config: embedding_gemma2_model.Config,
    input: EmbeddingGemma2Input,
    attention_mask: []const i64,
    batch: usize,
    sequence: usize,
    requested_dim: usize,
    control: ?InferenceExecutionControl,
) ![]f32 {
    const policy = self.embeddingGemma2Policy(.encoder, batch, sequence);
    try config.validate();
    if (!config.isOfficialTextTopology()) return error.UnsupportedEmbeddingGemma2Topology;
    const request = embedding_gemma2_arch.Request{
        .input = switch (input) {
            .input_embeddings => |values| .{ .input_embeddings = values },
            .resident_embeddings => .{ .token_ids = &.{} },
        },
        .attention_mask = attention_mask,
        .batch = batch,
        .sequence = sequence,
    };
    if (input == .resident_embeddings) {
        try request.validateMask(config);
        const tensor = tensorFromCt(input.resident_embeddings);
        // Generic inference tensors predate owner tags; tagged training
        // handles must still belong to this compute instance.
        if (tensor.resident_owner) |owner| if (owner != self) return error.InvalidCudaState;
        if (tensor.dtype != .f32 and tensor.dtype != .bf16) return error.UnsupportedTensorType;
        const expected = [_]i64{ @intCast(try checkedMul(batch, sequence)), @intCast(config.hidden_size) };
        if (!std.mem.eql(i64, tensor.shape, &expected)) return error.InvalidShape;
        try ensureCount(tensor, try checkedMul(try checkedMul(batch, sequence), config.hidden_size));
    } else try request.validate(config);
    if (control) |value| try value.check();
    if (requested_dim == 0 or requested_dim > config.outputDim()) return error.InvalidEmbeddingGemma2Shape;
    const hidden: usize = config.hidden_size;
    const intermediate: usize = config.intermediate_size;
    const max_row_width = @max(intermediate, @max(config.outputDim(), 2048));
    var encoder_sequence = sequence;
    var encoder_input = input;
    var encoder_attention_mask = attention_mask;
    var padded_embeddings: ?[]f32 = null;
    defer if (padded_embeddings) |values| allocator.free(values);
    var padded_mask: ?[]i64 = null;
    defer if (padded_mask) |values| allocator.free(values);
    // The SM89 local-attention kernel consumes complete 64-query tiles.
    // For medium/long requests, zero-mask a short tail instead of sending
    // it through the exact one-warp path. Short requests stay unpadded so
    // their 24 layer GEMMs are not inflated up to 64 rows.
    const candidate = try self.encoderCacheSequence(config, batch, sequence);
    if (candidate != sequence) {
        encoder_sequence = candidate;
        const padded_rows = try std.math.mul(usize, batch, candidate);
        const padded_kernel_elements = std.math.mul(usize, padded_rows, max_row_width) catch return error.InvalidEmbeddingGemma2Shape;
        if (padded_rows > std.math.maxInt(u32) or batch > std.math.maxInt(u32) or padded_kernel_elements > std.math.maxInt(u32))
            return error.InvalidEmbeddingGemma2Shape;
        const mask_values = try allocator.alloc(i64, padded_rows);
        padded_mask = mask_values;
        @memset(mask_values, 0);
        for (0..batch) |bi| @memcpy(
            mask_values[bi * candidate ..][0..sequence],
            attention_mask[bi * sequence ..][0..sequence],
        );
        encoder_attention_mask = mask_values;
        switch (input) {
            .resident_embeddings => {}, // Pad the device rows below.
            .input_embeddings => |embeddings| {
                const padded_count = std.math.mul(usize, padded_rows, config.hidden_size) catch return error.InvalidEmbeddingGemma2Shape;
                const values = try allocator.alloc(f32, padded_count);
                padded_embeddings = values;
                @memset(values, 0);
                const source_stride = try std.math.mul(usize, sequence, config.hidden_size);
                const padded_stride = try std.math.mul(usize, candidate, config.hidden_size);
                for (0..batch) |bi| @memcpy(
                    values[bi * padded_stride ..][0..source_stride],
                    embeddings[bi * source_stride ..][0..source_stride],
                );
                encoder_input = .{ .input_embeddings = values };
            },
        }
    }
    const rows = try std.math.mul(usize, batch, encoder_sequence);
    var all_attention_tokens_valid = true;
    for (encoder_attention_mask) |value| all_attention_tokens_valid = all_attention_tokens_valid and value == 1;
    const max_kernel_elements = std.math.mul(usize, rows, max_row_width) catch return error.InvalidEmbeddingGemma2Shape;
    const ple_kernel_elements = (@import("../../../../backends/embedding_gemma2_cuda.zig").encoderPleBytes(rows, hidden, config.num_hidden_layers) catch return error.InvalidEmbeddingGemma2Shape) / @sizeOf(u16);
    if (rows > std.math.maxInt(u32) or batch > std.math.maxInt(u32) or max_kernel_elements > std.math.maxInt(u32) or ple_kernel_elements > std.math.maxInt(u32))
        return error.InvalidEmbeddingGemma2Shape;
    const module = try self.encoderMultimodalModule();
    try self.validateEmbeddingGemma2Weights(config);
    const stats_before = module.stats();
    defer if (false) {
        const after = module.stats();
        std.log.info(
            "embedding_gemma2_stats batch={} sequence={} encoder_sequence={} requested_dim={} cublaslt_matmuls={} classic_bf16_matmuls={} scalar_matmul_fallbacks={} attention_scalar_fallbacks={} attention_launches={} kernel_launches={} output_bytes={} packed_projection_launches_total={} fused_vision_launches_total={} extended_flash_launches_total={} embedding_graph_replays_total={} vision_batched_executes_total={} native_vision_launches_total={} resize_cache_hits_total={} resize_cache_misses_total={} media_batches_total={} fused_backbone_launches_total={} packed_head_launches_total={} packed_gelu_launches_total={} tuned_gemm_calls_total={} gemm_tuning_declines_total={} vision_residual_launches_total={} vision_graph_replays_total={} spatial_pool_launches_total={} short_cudnn_attention_launches_total={} bf16_bshd_prefix_rf_launches_total={} global_gemm_attention_calls_total={}",
            .{
                batch,
                sequence,
                encoder_sequence,
                requested_dim,
                after.cublaslt_matmuls - stats_before.cublaslt_matmuls,
                after.cublas_bf16_matmuls - stats_before.cublas_bf16_matmuls,
                after.scalar_matmul_fallbacks - stats_before.scalar_matmul_fallbacks,
                after.attention_scalar_fallbacks - stats_before.attention_scalar_fallbacks,
                after.attention_launches - stats_before.attention_launches,
                after.launches - stats_before.launches,
                after.output_bytes - stats_before.output_bytes,
                after.packed_projection_launches,
                after.fused_vision_launches,
                after.extended_flash_launches,
                self.stats.cuda_graph_capture_replays,
                if (self.embedding_gemma2.cudnn) |cudnn| cudnn.stats().vision_batched_executes else 0,
                self.embedding_gemma2.native_vision_launches,
                self.embedding_gemma2.resize.hits,
                self.embedding_gemma2.resize.misses,
                self.embedding_gemma2.media_batches,
                after.fused_backbone_launches,
                after.packed_head_launches,
                after.packed_gelu_launches,
                after.tuned_gemm_calls,
                after.gemm_tuning_declines,
                after.vision_residual_launches,
                self.embedding_gemma2.vision_graph_replays,
                after.spatial_pool_launches,
                after.short_cudnn_attention_launches,
                after.bf16_bshd_prefix_rf_launches,
                after.global_gemm_calls,
            },
        );
        std.log.info("embedding_gemma2_prep_stats audio_constant_hits_total={} model_constant_hits_total={} model_constant_live_bytes={} patch_rows_written_total={} audio_fft_launches_total={} audio_conv_tiled_launches_total={} audio_conv_bf16_launches_total={} audio_batch_layout_launches_total={} audio_frontend_fused_launches_total={} audio_arena_executes_total={} audio_graph_replays_total={} source_bf16_linear_calls_total={} source_grouped_bf16_calls_total={} source_bf16_bias_epilogues_total={} source_rms_contiguous_calls_total={} source_rms_channel_calls_total={} source_softplus_calls_total={} source_sinusoidal_calls_total={}", .{ self.embedding_gemma2.audio_constant_hits, self.embedding_gemma2.constant_hits, self.embedding_gemma2.constant_bytes.load(.acquire), self.embedding_gemma2.patch_rows_written, after.audio_fft_launches, after.audio_conv_tiled_launches, after.audio_conv_bf16_launches, after.audio_batch_layout_launches, after.audio_frontend_fused_launches, self.audio_arena_executes, self.audio_graph_replays, self.stats.source_bf16_linear_calls, self.stats.source_grouped_bf16_calls, self.stats.source_bf16_bias_epilogues, self.stats.source_rms_contiguous_calls, self.stats.source_rms_channel_calls, self.stats.source_softplus_calls, self.stats.source_sinusoidal_calls });
        if (self.vendor_convolution) |*vendor| {
            std.log.info("native_vendor_operation provider=cudnn operation=convolution successful_sdk_calls_total={} f16_calls_total={} bf16_calls_total={} backend_graph_calls_total={} bias_add_calls_total={} explicit_workspace_peak_bytes={} internal_workspace_bytes=unavailable gpu_kernel_count=unavailable", .{ vendor.calls, vendor.f16_calls, vendor.bf16_calls, vendor.graph_calls, vendor.bias_calls, vendor.workspace_peak_bytes });
        }
    };
    var host_lengths: [32]i32 = undefined;
    const prefix_mask = !all_attention_tokens_valid and batch <= host_lengths.len and
        cudnn_sdpa_mod.rightPaddedLengths(encoder_attention_mask, batch, encoder_sequence, host_lengths[0..batch]);
    const source_mask_kind = try encoderSourceMaskKind(attention_mask, batch, sequence);
    const retainable = policy.graph_replay and batch <= 4 and rows <= 4096;
    var workspace = (try self.encoderArenaRequest(config, batch, encoder_sequence, sequence, source_mask_kind, retainable)).arena;
    const arena = if (retainable) try self.embedding_gemma2.execution.bindArenaRequest(&self.ctx, workspace) else null;
    defer if (arena) |entry| entry.noteUse(&self.ctx);
    var eager: buffer_mod.DeviceBuffer = .{};
    defer releaseDeviceBuffer(self, &eager);
    const buffers = if (arena) |entry| entry.buffers else uncached: {
        if (retainable) workspace.sizes[7] = try checkedAdd(workspace.sizes[4], try self.encoderAttentionWorkspaceBytes(config, batch, encoder_sequence, sequence, source_mask_kind, false));
        if (!prefix_mask) workspace.sizes[1] = 0;
        const layout = try CacheFunding.Arena.privateLayout(workspace.sizes);
        eager = try allocOperationScratch(self, layout.bytes);
        break :uncached try layout.bind(eager);
    };
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    const mask = buffers[0];
    try copyFromHostTracked(self, mask, std.mem.sliceAsBytes(encoder_attention_mask));
    // cuDNN's padding descriptors consume one INT32 valid-prefix length
    // per row. Keep holes and left padding on the general masked kernels.
    var sequence_lengths: buffer_mod.DeviceBuffer = .{};
    if (prefix_mask) {
        sequence_lengths = buffers[1];
        try copyFromHostTracked(self, sequence_lengths, std.mem.sliceAsBytes(host_lengths[0..batch]));
    }
    const immutable = buffers[2];
    switch (encoder_input) {
        .resident_embeddings => |tensor| {
            const source_tensor = tensorFromCt(tensor);
            const element_bytes = source_tensor.dtype.byteSize();
            const row_bytes = sequence * hidden * element_bytes;
            // Initialize padding in the final BF16 arena; avoid a padded
            // F32 staging allocation and a subsequent full conversion.
            if (encoder_sequence != sequence) try self.kernels.launchFillF32(&self.ctx, immutable, rows * hidden / 2, 0);
            for (0..batch) |bi| {
                const dst = try immutable.borrowRange(bi * encoder_sequence * hidden * 2, sequence * hidden * 2);
                const src = try source_tensor.buffer.borrowRange(bi * row_bytes, row_bytes);
                if (source_tensor.dtype == .bf16) try copyFromDeviceTracked(self, dst, src, sequence * hidden * 2) else try self.kernels.launchF32ToBf16(&self.ctx, dst, src, sequence * hidden);
            }
        },
        .input_embeddings => |values| {
            if (values.len != rows * hidden) return error.InvalidEmbeddingGemma2Shape;
            const f32buf = try buffers[4].borrowRange(0, values.len * 4);
            try copyFromHostTracked(self, f32buf, std.mem.sliceAsBytes(values));
            try self.kernels.launchF32ToBf16(&self.ctx, immutable, f32buf, values.len);
        },
    }
    try buffers[3].copyFromDevice(&self.ctx, immutable, immutable.len);
    const attention_source = @import("../../../../backends/embedding_gemma2_cuda.zig").AttentionSource{ .sequence = sequence, .all_valid = source_mask_kind == 0, .mask_kind = source_mask_kind };
    const logical_metadata = if (arena != null) try mask.borrowRange(rows * 8, 8) else buffer_mod.DeviceBuffer{};
    const invocation = @import("../../../../backends/embedding_gemma2_cuda.zig").EncoderInvocation{
        .policy = policy,
        .config = config,
        .batch = batch,
        .sequence = encoder_sequence,
        .source = attention_source,
        .buffers = buffers,
        .lengths = sequence_lengths,
        .attention_workspace = try buffers[7].borrowRange(buffers[4].len, buffers[7].len - buffers[4].len),
        .logical_metadata = logical_metadata,
        .control = control,
    };
    if (arena) |entry| {
        // No captured host copy; update the retained device record before
        // graph selection/capture using the actual Arena-owned host cell.
        try entry.uploadLogical(&self.ctx, logical_metadata, attention_source);
        self.stats.h2d_bytes += logical_metadata.len;
    }
    const execution_started = platform.time.monotonicNs();
    var replay_sample: ?bool = null;
    if (arena) |entry| {
        // Other shapes can grow the cuDNN scratch or populate packed
        // weights. Never replay a graph with stale addresses/topology.
        if (!entry.attentionWorkspacesMatch(self.embedding_gemma2.cudnn_attention_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.generation, self.cublaslt_workspace_scratch.buffer.ptr) or entry.weight_generation != self.embedding_gemma2.execution.weight_generation) {
            try entry.invalidateGraph(&self.ctx);
        }
        try @import("../../../../backends/embedding_gemma2_cuda.zig").prepareAttentionSource(entry, &self.ctx, attention_source, config, policy, self.encoderGraphRouteState());
        const graph_action = entry.graphAction(entry.warm);
        if (entry.graph != null) {
            const replay = graph_action == .replay;
            if (replay) {
                try entry.launch(&self.ctx);
                self.stats.cuda_graph_capture_replays += 1;
            } else try invocation.run(EncoderOperations, self, module);
            replay_sample = replay;
        } else if (graph_action == .capture) capture: {
            self.ctx.beginStreamCapture(driver_mod.CU_STREAM_CAPTURE_MODE_RELAXED) catch {
                entry.disabled = true;
                try invocation.run(EncoderOperations, self, module);
                break :capture;
            };
            self.stats.cuda_graph_capture_begins += 1;
            invocation.run(EncoderOperations, self, module) catch |err| {
                graph_mod.discardRecording(&self.ctx);
                entry.captureFailed(err);
                if (err == error.Cancelled or err == error.Timeout) return err;
                // Capture records rather than executes these layers. A
                // backend which declines capture can still run eagerly.
                try invocation.run(EncoderOperations, self, module);
                break :capture;
            };
            entry.graph = graph_mod.endCaptureExec(&self.ctx) catch {
                entry.disabled = true;
                try invocation.run(EncoderOperations, self, module);
                break :capture;
            };
            self.stats.cuda_graph_capture_instantiates += 1;
            try entry.launch(&self.ctx);
        } else {
            try invocation.run(EncoderOperations, self, module);
            entry.warm = true;
            entry.setAttentionWorkspaces(self.embedding_gemma2.cudnn_attention_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.generation, self.cublaslt_workspace_scratch.buffer.ptr);
            entry.weight_generation = self.embedding_gemma2.execution.weight_generation;
        }
    } else try invocation.run(EncoderOperations, self, module);
    if (arena) |entry| @import("../../../../backends/embedding_gemma2_cuda.zig").noteAttentionSource(entry, attention_source, config, policy, self.encoderGraphRouteState());
    if (control) |value| try value.check();
    const full = buffers[9];
    const compact = if (requested_dim == config.outputDim()) full else compact: {
        const output = try buffers[4].borrowRange(0, batch * requested_dim * 4);
        try self.kernels.launchSliceLastDimF32(&self.ctx, output, full, batch, config.outputDim(), 0, requested_dim);
        break :compact output;
    };
    const result = try allocator.alloc(f32, batch * requested_dim);
    errdefer allocator.free(result);
    try copyToHostTrackedAndSync(self, compact, std.mem.sliceAsBytes(result));
    noteDownloadBucket(&self.stats, result.len * @sizeOf(f32));
    if (replay_sample) |replay| if (arena) |entry| entry.recordCompleted(replay, platform.time.monotonicNs() -| execution_started);
    if (control) |value| try value.check();
    for (0..batch) |bi| {
        const dst = result[bi * requested_dim ..][0..requested_dim];
        var norm_sq: f32 = 0;
        for (dst) |x| norm_sq += x * x;
        const inv: f32 = if (norm_sq > 0) 1.0 / @sqrt(norm_sq) else 0;
        for (dst) |*x| x.* *= inv;
    }
    return result;
}

pub fn embeddingGemma2Projection(self: *CudaCompute, module: *embedding_gemma2_cuda.Module, policy: embedding_gemma2_policy_mod.Policy, outputs: [3]buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, names: [3][]const u8, widths: [3]usize, rows: usize, in_dim: usize, joined: buffer_mod.DeviceBuffer, retain_packed: bool, matmul: Bf16MatmulProgram) !bool {
    var sources: [3]buffer_mod.DeviceBuffer = @splat(.{});
    var width: usize = 0;
    for (names, widths, sources[0..names.len]) |name, w, *source| {
        if (w == 0) continue;
        source.* = try self.embeddingGemma2Bf16Weight(name);
        width += w;
    }
    if (policy.packed_projections and joined.len >= rows * width * 2) {
        const buffer = self.embedding_gemma2.execution.findPacked(names[0]) orelse create: {
            if (self.ctx.debug_graph_capture_active) break :create null;
            const output = (try self.embedding_gemma2.execution.allocatePacked(self.allocator, &self.ctx, names[0], (try CudaCompute.directProjectionCacheRequest(names[0], width, in_dim)).packed_weight.bytes)) orelse break :create null;
            errdefer self.embedding_gemma2.execution.discardPacked(self.allocator, &self.ctx, names[0]) catch {
                if (self.ctx.prepared_cache_funding != null) platform.inference_process_supervisor.restartWorker();
            };
            var offset: usize = 0;
            for (sources, widths) |source, w| {
                if (w == 0) continue;
                const bytes = w * in_dim * 2;
                const destination: buffer_mod.DeviceBuffer = .{ .ptr = output.ptr + offset, .len = bytes };
                try destination.copyFromDevice(&self.ctx, source, bytes);
                offset += bytes;
            }
            break :create output;
        };
        if (buffer) |weights| {
            try embeddingGemma2Matmul(self, module, joined, input, weights, rows, in_dim, width, matmul);
            if (!retain_packed) try module.launchSplitColumns(&self.ctx, outputs, joined, @intCast(rows), .{ @intCast(widths[0]), @intCast(widths[1]), @intCast(widths[2]) });
            module.notePackedProjection();
            return true;
        }
    }
    for (outputs, sources, widths) |output, source, w| if (w != 0)
        try embeddingGemma2Matmul(self, module, output, input, source, rows, in_dim, w, matmul);
    return false;
}

fn embeddingGemma2TextCudnn(
    self: *CudaCompute,
    embedding_module: *embedding_gemma2_cuda.Module,
    out: buffer_mod.DeviceBuffer,
    q: buffer_mod.DeviceBuffer,
    k: buffer_mod.DeviceBuffer,
    v: buffer_mod.DeviceBuffer,
    program: embedding_gemma2_cuda.AttentionProgram,
    lengths: buffer_mod.DeviceBuffer,
) !bool {
    const shape = program.shape;
    const numerical_contract: cudnn_sdpa_mod.NumericalContract = switch (program.probability_schedule) {
        .flash_bf16 => .flash_bf16,
        .efficient_bf16 => .efficient_bf16,
    };
    if (!cudnn_sdpa_mod.supportsNumericalContract(numerical_contract)) return false;

    if (self.capability_profile != .embedding_gemma2 or self.ctx.info.compute_major < 8 or
        self.embedding_gemma2.cudnn_unavailable or
        false) return false;
    if (self.embedding_gemma2.cudnn == null) {
        self.embedding_gemma2.cudnn = cudnn_sdpa_mod.Module.init(self.ctx.stream) catch {
            self.embedding_gemma2.cudnn_unavailable = true;
            return false;
        };
    }
    const key = cudnn_sdpa_mod.Key{
        .numerical_contract = numerical_contract,
        .batch = shape.batch,
        .q_heads = shape.q_heads,
        .kv_heads = shape.kv_heads,
        .sequence = shape.seq,
        .dim = shape.head_dim,
        .scale = 1.0,
        .local_window_radius = if (shape.seq > 513) @intCast(shape.local_radius) else 0,
        .padding_mask = lengths.ptr != 0,
    };
    const cudnn = &self.embedding_gemma2.cudnn.?;
    const workspace_bytes = (try cudnn.workspaceBytesFor(key)) orelse return false;
    const max_workspace: usize = 32 * 1024 * 1024;
    if (workspace_bytes > max_workspace) return false;
    if (self.run_budget) |budget| {
        const limit = budget.limits.scratch_limit_bytes;
        const growth = workspace_bytes -| self.embedding_gemma2.cudnn_attention_scratch.buffer.len;
        if (limit != 0 and growth > limit -| budget.scratchTotalBytes()) return false;
    }
    const workspace = self.embedding_gemma2.cudnn_attention_scratch.acquire(&self.ctx, workspace_bytes) catch return false;
    const workspace_ptr = if (workspace_bytes == 0) @as(usize, 0) else workspace.ptr;
    if (lengths.ptr != 0) {
        // Padding queries may be left unwritten by fused SDPA. Clear their
        // output as well as valid rows so every subsequent GEMM sees finite,
        // deterministic BF16 inputs, including after arena reuse.
        try self.kernels.launchFillF32(&self.ctx, out, @as(usize, shape.batch) * shape.seq * shape.q_heads * shape.head_dim / 2, 0);
        if (!try cudnn.executeTextPadded(key, q.ptr, k.ptr, v.ptr, out.ptr, workspace_ptr, lengths.ptr)) return false;
    } else if (!try cudnn.executeText(key, q.ptr, k.ptr, v.ptr, out.ptr, workspace_ptr)) return false;
    embedding_module.noteAttentionLaunch();
    return true;
}

pub fn embeddingGemma2Attention(
    self: *CudaCompute,
    module: *embedding_gemma2_cuda.Module,
    policy: embedding_gemma2_policy_mod.Policy,
    out: buffer_mod.DeviceBuffer,
    q: buffer_mod.DeviceBuffer,
    k: buffer_mod.DeviceBuffer,
    v: buffer_mod.DeviceBuffer,
    mask: buffer_mod.DeviceBuffer,
    sequence_lengths: buffer_mod.DeviceBuffer,
    shape: embedding_gemma2_cuda.Attention,
    source_sequence: u32,
    all_tokens_valid: bool,
    attention_workspace: buffer_mod.DeviceBuffer,
    logical_metadata: buffer_mod.DeviceBuffer,
    control: ?InferenceExecutionControl,
) !void {
    var program = try embedding_gemma2_cuda.AttentionProgram.forResolvedMask(shape, source_sequence, all_tokens_valid, self.ctx.info.multiprocessor_count);
    program.logical_metadata = logical_metadata;
    try program.validate();
    if (policy.global_gemm and policy.matmul_arithmetic == .bf16_reduced and shape.batch == 1 and shape.seq >= 512 and shape.seq <= 8192 and
        shape.q_heads == 4 and shape.kv_heads == 1 and shape.head_dim == 512 and shape.local_radius == 0 and
        self.ctx.info.compute_major == 8 and self.ctx.info.compute_minor == 9 and self.cublaslt != null)
    {
        const tile = embedding_gemma2_global.queryTile(shape.seq);
        const layout = try embedding_gemma2_global.Layout.init(shape.seq, tile);
        const remaining = if (self.run_budget) |budget| if (budget.limits.scratch_limit_bytes != 0) budget.limits.scratch_limit_bytes -| budget.scratchTotalBytes() else std.math.maxInt(usize) else std.math.maxInt(usize);
        if (layout.total_bytes <= remaining and (!self.ctx.debug_graph_capture_active or self.embedding_gemma2.global_scratch.buffer.len >= layout.total_bytes)) {
            const scratch = try self.embedding_gemma2.global_scratch.acquire(&self.ctx, layout.total_bytes);
            if (scratch) |arena| {
                if (embedding_gemma2_global.execute(&self.ctx, module, &self.cublaslt.?, out, q, k, v, mask, shape.seq, arena, cublasLtWorkspace(self), tile, control)) |_| {
                    module.noteAttentionLaunch();
                    module.noteGlobalGemm();
                    return;
                } else |err| switch (err) {
                    error.CublasLtUnsupported => {},
                    else => return err,
                }
            }
        }
    }
    // Extended candidates retain the old exact routes as their fallback. A
    // bundled WMMA image is mandatory: portable SM75 PTX has empty bodies.
    if (policy.extended_flash) {
        const routes = embedding_gemma2_policy_mod.attentionRoutes(shape, cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor), if (all_tokens_valid) 0 else if (sequence_lengths.ptr != 0) 1 else 2);
        if (routes.cudnn and
            try embeddingGemma2TextCudnn(self, module, out, q, k, v, program, sequence_lengths))
        {
            module.noteExtendedFlash();
            if (shape.seq < 64) module.noteShortCudnnAttention();
            return;
        }
        if (routes.tiled) {
            try module.launchLocalFlashAttention(&self.ctx, out, q, k, v, mask, program, attention_workspace);
            module.noteExtendedFlash();
            return;
        }
    }
    if (shape.local_radius != 0) {
        // A single 512-token row leaves only 32 local WMMA blocks for the L4.
        // Use fused SDPA for this shape as well as the larger workloads. At
        // this length the inclusive local window covers the whole sequence.
        if ((all_tokens_valid or sequence_lengths.ptr != 0) and shape.local_radius == 512 and shape.q_heads == 4 and shape.kv_heads == 2 and
            shape.head_dim == 256 and shape.seq <= 8192 and shape.batch >= 1 and
            (shape.seq == 512 or @as(usize, shape.batch) * shape.seq >= 1024) and
            try embeddingGemma2TextCudnn(self, module, out, q, k, v, program, sequence_lengths)) return;
        // The online output accumulator uses the documented PTX MMA layout,
        // so eligibility follows the bundled BF16 instructions, not GPU names.
        if (self.ctx.info.compute_major >= 8 and
            cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor))
            return module.launchLocalFlashAttention(&self.ctx, out, q, k, v, mask, program, attention_workspace);
        module.noteAttentionFallback();
        return module.launchAttention(&self.ctx, out, q, k, v, mask, program, attention_workspace);
    }
    // The typed global MQA program has the same bounded layout contract as
    // local GQA. Record a fallback only when bundled BF16 instructions are
    // actually absent, rather than labeling the native non512 route scalar.
    if (embeddingGemma2GlobalFlashEligible(
        self.ctx.info.compute_major,
        self.ctx.info.compute_minor,
        cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor),
        shape,
    ))
        return module.launchLocalFlashAttention(&self.ctx, out, q, k, v, mask, program, attention_workspace);
    // Concurrent SM89 retrieval showed drift in direct cuBLASLt attention
    // despite identical algorithm configs. Use the generic attention fallback.
    module.noteAttentionFallback();
    return module.launchAttention(&self.ctx, out, q, k, v, mask, program, attention_workspace);
}

fn embeddingGemma2GlobalFlashEligible(compute_major: i32, compute_minor: i32, has_wmma_artifact: bool, shape: embedding_gemma2_cuda.Attention) bool {
    return compute_major >= 8 and compute_minor >= 0 and has_wmma_artifact and
        shape.batch >= 1 and shape.batch <= 65535 and shape.seq >= 1 and shape.seq <= 8192 and
        shape.q_heads == 4 and shape.kv_heads == 1 and shape.head_dim == 512 and shape.local_radius == 0;
}

fn embeddingGemma2VisionF32Tensor(
    self: *CudaCompute,
    module: *embedding_gemma2_cuda.Module,
    input: buffer_mod.DeviceBuffer,
    rows: usize,
    width: usize,
) !CT {
    const count = try checkedMul(rows, width);
    const shape = try allocShape2(self.allocator, rows, width);
    errdefer self.allocator.free(shape);
    var device = try allocDeviceBuffer(self, try checkedMul(count, @sizeOf(f32)));
    errdefer releaseDeviceBuffer(self, &device);
    errdefer self.ctx.synchronize() catch {};
    try module.launchBf16ToF32(&self.ctx, device, input, @intCast(count));
    return createTensor(self, device, shape, count);
}

pub fn runEmbeddingGemma2VisionTowerImpl(ctx: *anyopaque, input_ct: CT, logical_sequence: usize, source_sequence: ?usize, grid_x: usize, grid_y: usize, batch: usize, control: ?InferenceExecutionControl) anyerror!?CT {
    const sequence = (try @import("../../../kernel_geometry.zig").SourceGemmRows.resolve(logical_sequence, source_sequence)).physical;
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const policy = self.embeddingGemma2Policy(.vision, batch, sequence);
    if (!self.visionExecutionAvailable()) {
        if (source_sequence != null) return error.SourceStorageUnavailable;
        return null;
    }
    const plan = embedding_gemma2_vision.Plan{ .sequence = logical_sequence, .grid_x = grid_x, .grid_y = grid_y, .source_sequence = source_sequence };
    try plan.validate();
    if (batch == 0 or batch > 8) return error.InvalidEmbeddingGemma2Shape;
    if (control) |value| try value.check();
    const rows = try checkedMul(batch, sequence);
    const input = tensorFromCt(input_ct);
    try ensureF32(input);
    const hidden = embedding_gemma2_vision.hidden_size;
    const intermediate = embedding_gemma2_vision.intermediate_size;
    const count = try checkedMul(rows, hidden);
    try ensureCount(input, count);

    const prefix_rf = source_sequence != null and
        try self.embedding_gemma2.policy.prefixAttentionSchedule(cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor)) == .register_bf16_q64_k64;
    // This whole-tower receiver owns its output and arena learning. External
    // capture cannot grant those allocations a graph lifetime; internal warm
    // capture below reuses the existing admitted arena and resolved symbol.
    if (prefix_rf and (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or try self.ctx.streamCaptureActive())) return error.CudaGraphCaptureUnsafeMatmulPlan;

    // Validate the complete immutable weight contract before queueing work.
    var names: embedding_gemma2_vision.WeightNameStorage = .{};
    if (!self.embedding_gemma2.vision_weights_validated) {
        for (0..embedding_gemma2_vision.layer_count) |layer| {
            if (control) |value| try value.check();
            const w = try embedding_gemma2_vision.layerWeights(&names, layer);
            inline for (.{ w.input_norm, w.post_attention_norm, w.pre_ffn_norm, w.post_ffn_norm }) |name|
                try self.validateEmbeddingGemma2WeightShape(name, &.{hidden});
            inline for (.{ w.q, w.k, w.v, w.out }) |name|
                try self.validateEmbeddingGemma2WeightShape(name, &.{ hidden, hidden });
            inline for (.{ w.q_norm, w.k_norm }) |name|
                try self.validateEmbeddingGemma2WeightShape(name, &.{embedding_gemma2_vision.head_dim});
            inline for (.{ w.gate, w.up }) |name|
                try self.validateEmbeddingGemma2WeightShape(name, &.{ intermediate, hidden });
            try self.validateEmbeddingGemma2WeightShape(w.down, &.{ hidden, intermediate });
        }

        self.embedding_gemma2.vision_weights_validated = true;
    }

    const module = try self.encoderMultimodalModule();
    if (prefix_rf) try module.prepareBf16BshdPrefixRfAttention(&self.ctx);
    const fused = if (source_sequence == null and policy.fused_vision and !policy.native_vision)
        try embeddingGemma2VisionPlan(self, batch, sequence)
    else
        null;
    const native = policy.native_vision and cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor);
    const workspace = try self.visionWorkspace(batch, grid_x, grid_y, source_sequence, source_sequence != null or fused != null or native);
    const arena = if (policy.graph_replay) try self.embedding_gemma2.execution.bindArenaRequest(&self.ctx, workspace.request) else null;
    defer if (arena) |entry| entry.noteUse(&self.ctx);
    var eager: buffer_mod.DeviceBuffer = .{};
    defer releaseDeviceBuffer(self, &eager);
    const buffers = try workspace.layout.bind(if (arena) |entry| entry.buffers else uncached: {
        const layout = try CudaCompute.CacheFunding.Arena.privateLayout(workspace.request.sizes);
        eager = try allocOperationScratch(self, layout.bytes);
        break :uncached try layout.bind(eager);
    });
    const position_bytes = buffers[8].len;
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    const state = buffers[0];
    try self.kernels.launchF32ToBf16(&self.ctx, state, input.buffer, count);
    if (arena == null or !arena.?.geometry_ready) {
        const positions = try self.allocator.alloc(u32, position_bytes / @sizeOf(u32));
        defer self.allocator.free(positions);
        @memset(positions, 0);
        for (0..rows) |token| for (0..embedding_gemma2_vision.head_count) |head| {
            positions[(token * embedding_gemma2_vision.head_count + head) * 2] = if (token % sequence < logical_sequence) @intCast((token % sequence) % grid_x) else std.math.maxInt(u32);
            positions[(token * embedding_gemma2_vision.head_count + head) * 2 + 1] = if (token % sequence < logical_sequence) @intCast((token % sequence) / grid_x) else std.math.maxInt(u32);
        };
        try copyFromHostTracked(self, buffers[8], std.mem.sliceAsBytes(positions));
        if (arena) |entry| entry.geometry_ready = true;
    }
    const matmul = Bf16MatmulProgram{ .arithmetic = self.embedding_gemma2.policy.matmul_arithmetic, .workspace = buffers[9] };
    const run = EmbeddingGemma2VisionRun{ .compute = self, .module = module, .batch = batch, .sequence = sequence, .valid_sequence = logical_sequence, .source = workspace.source, .attention_workspace = buffers[10], .buffers = buffers[0..9].*, .fused = fused, .native = source_sequence == null and native, .control = control, .matmul = matmul };
    // Generic F32 attention owns transient tensors. Only the allocation-free
    // BF16 routes may capture; the reusable arena/geometry remains useful on
    // an eager fallback. Warm actual plans before entering driver capture.
    if (arena) |entry| {
        if (entry.attention_program_key != policy.arithmeticBits() or !entry.attentionWorkspacesMatch(self.embedding_gemma2.cudnn_attention_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.generation, self.cublaslt_workspace_scratch.buffer.ptr) or entry.weight_generation != self.embedding_gemma2.execution.weight_generation) {
            try self.ctx.destroyGraphExecChecked(&entry.graph);
            entry.warm = false;
        }
        if (entry.graph != null) {
            try entry.launch(&self.ctx);
            self.embedding_gemma2.vision_graph_replays += 1;
        } else if (entry.warm and !entry.disabled and (try run.captureReady())) capture: {
            self.ctx.beginStreamCapture(driver_mod.CU_STREAM_CAPTURE_MODE_RELAXED) catch {
                entry.disabled = true;
                try run.execute();
                break :capture;
            };
            run.execute() catch |err| {
                graph_mod.discardRecording(&self.ctx);
                entry.captureFailed(err);
                if (err == error.Cancelled or err == error.Timeout) return err;
                try run.execute();
                break :capture;
            };
            entry.graph = graph_mod.endCaptureExec(&self.ctx) catch {
                entry.disabled = true;
                try run.execute();
                break :capture;
            };
            try entry.launch(&self.ctx);
            self.embedding_gemma2.vision_graph_replays += 1;
        } else {
            try run.execute();
            entry.warm = true;
            entry.attention_program_key = policy.arithmeticBits();
            entry.setAttentionWorkspaces(self.embedding_gemma2.cudnn_attention_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.buffer.ptr, self.embedding_gemma2.global_scratch.generation, self.cublaslt_workspace_scratch.buffer.ptr);
            entry.weight_generation = self.embedding_gemma2.execution.weight_generation;
        }
    } else try run.execute();
    if (control) |value| try value.check();
    return try embeddingGemma2VisionF32Tensor(self, module, state, rows, hidden);
}

const EmbeddingGemma2VisionRun = struct {
    compute: *CudaCompute,
    module: *embedding_gemma2_cuda.Module,
    batch: usize,
    sequence: usize,
    valid_sequence: usize,
    source: ?CudaCompute.SourceVisionAttention,
    attention_workspace: buffer_mod.DeviceBuffer,
    buffers: [9]buffer_mod.DeviceBuffer,
    fused: ?EmbeddingGemma2VisionPlan,
    native: bool,
    control: ?InferenceExecutionControl,
    matmul: Bf16MatmulProgram,
    fn captureReady(job: @This()) !bool {
        const source = job.source orelse return job.native or job.fused != null;
        return switch (source) {
            .register_bf16_q64_k64 => job.module.bf16_bshd_prefix_rf != null,
            .online_wmma_bf16 => true,
            .tiled_bf16 => |tile| try tile.captureReady(&job.compute.ctx, &job.compute.cublaslt.?, job.buffers[4], job.buffers[6], job.buffers[7], job.buffers[3], job.attention_workspace),
        };
    }
    fn execute(job: @This()) !void {
        const self = job.compute;
        const ctx: *anyopaque = @ptrCast(self);
        const module = job.module;
        const batch = job.batch;
        const policy = self.embeddingGemma2Policy(.vision, job.batch, job.sequence);
        const sequence = job.sequence;
        const rows = batch * sequence;
        // Legacy dense calls retain their earlier reference-row association.
        // The source phase instead owns every padded row throughout the tower.
        // Its RMS launch geometry therefore uses the actual physical extent.
        const reference_rows = try checkedMul(batch, if (job.source != null) sequence else embedding_gemma2_vision.max_patches);
        const hidden = embedding_gemma2_vision.hidden_size;
        const intermediate = embedding_gemma2_vision.intermediate_size;
        const count = rows * hidden;
        const intermediate_count = rows * intermediate;
        const chunks = rows * embedding_gemma2_vision.head_count * 2;
        const state = job.buffers[0];
        const a = job.buffers[1];
        const b = job.buffers[2];
        const c = job.buffers[3];
        const d = job.buffers[4];
        const joined = job.buffers[5];
        const fused_q = job.buffers[6];
        const fused_k = job.buffers[7];
        const positions_device = job.buffers[8];
        const fused = job.fused;
        const native = job.native;
        const control = job.control;
        var names: embedding_gemma2_vision.WeightNameStorage = .{};
        const weight = struct {
            fn f(compute: *CudaCompute, name: []const u8) !buffer_mod.DeviceBuffer {
                return compute.embeddingGemma2Bf16Weight(name);
            }
        }.f;
        for (0..embedding_gemma2_vision.layer_count) |layer| {
            if (control) |value| try value.check();
            const w = try embedding_gemma2_vision.layerWeights(&names, layer);
            try module.launchRmsNormScheduled(&self.ctx, a, state, try weight(self, w.input_norm), @intCast(rows), @intCast(reference_rows), hidden, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
            const packed_qkv = try embeddingGemma2Projection(self, module, policy, .{ b, c, d }, a, .{ w.q, w.k, w.v }, .{ hidden, hidden, hidden }, rows, hidden, joined, native or fused != null, job.matmul);
            const packed_rotary = packed_qkv and (native or fused != null);
            if (packed_rotary) {
                try module.launchPackedHeads(&self.ctx, fused_q, fused_k, c, joined, try weight(self, w.q_norm), try weight(self, w.k_norm), .{}, positions_device, @intCast(rows), @intCast(sequence), embedding_gemma2_vision.head_count, embedding_gemma2_vision.head_count, embedding_gemma2_vision.head_dim, embedding_gemma2_vision.rms_norm_eps, embedding_gemma2_vision.rope_theta, null, true, embedding_gemma2_vision.q_attention_scale);
            } else {
                try module.launchRmsNormScheduled(&self.ctx, a, b, try weight(self, w.q_norm), @intCast(rows * embedding_gemma2_vision.head_count), @intCast(try checkedMul(reference_rows, embedding_gemma2_vision.head_count)), embedding_gemma2_vision.head_dim, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
                try module.launchRmsNormScheduled(&self.ctx, b, c, try weight(self, w.k_norm), @intCast(rows * embedding_gemma2_vision.head_count), @intCast(try checkedMul(reference_rows, embedding_gemma2_vision.head_count)), embedding_gemma2_vision.head_dim, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
                try module.launchRmsNormScheduled(&self.ctx, c, d, null, @intCast(rows * embedding_gemma2_vision.head_count), @intCast(try checkedMul(reference_rows, embedding_gemma2_vision.head_count)), embedding_gemma2_vision.head_dim, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
            }
            if (job.source) |source| {
                // Every physical row remains live. Signed source RoPE consumes
                // the actual -1 padded coordinates without changing valid rows.
                try module.launchSourceVisionRopePack(&self.ctx, fused_q, fused_k, a, b, positions_device, @intCast(count), embedding_gemma2_vision.rope_theta, embedding_gemma2_vision.q_attention_scale);
                switch (source) {
                    .register_bf16_q64_k64 => try module.launchBf16BshdPrefixRfAttention(&self.ctx, d, fused_q, fused_k, c, .{
                        .batch = @intCast(batch),
                        .physical_sequence = @intCast(sequence),
                        .query_sequence = @intCast(sequence),
                        .key_sequence = @intCast(job.valid_sequence),
                        .heads = embedding_gemma2_vision.head_count,
                        .score_scale = 1.0 / 8.0,
                    }),
                    .online_wmma_bf16 => {
                        try module.launchSourceNativeVision(&self.ctx, d, fused_q, fused_k, c, batch, sequence, job.valid_sequence);
                        self.embedding_gemma2.native_vision_launches += 1;
                    },
                    .tiled_bf16 => |tile| try tile.run(&self.ctx, &self.cublaslt.?, module, d, fused_q, fused_k, c, job.attention_workspace),
                }
                self.stats.launch_attention += 1;
            } else if (native) {
                if (!packed_rotary) try module.launchVisionRopePack(&self.ctx, fused_q, fused_k, a, b, positions_device, @intCast(count), embedding_gemma2_vision.rope_theta, embedding_gemma2_vision.q_attention_scale);
                try module.launchNativeVision(&self.ctx, d, fused_q, fused_k, c, batch, sequence);
                self.embedding_gemma2.native_vision_launches += 1;
                self.stats.launch_attention += 1;
            } else if (fused) |attention_plan| {
                if (!packed_rotary) try module.launchVisionRopePack(&self.ctx, fused_q, fused_k, a, b, positions_device, @intCast(count), embedding_gemma2_vision.rope_theta, embedding_gemma2_vision.q_attention_scale);
                const workspace = if (attention_plan.workspace.len == 0) @as(usize, 0) else attention_plan.workspace.ptr;
                if (!try self.embedding_gemma2.cudnn.?.executeVision(attention_plan.key, fused_q.ptr, fused_k.ptr, c.ptr, d.ptr, workspace)) return error.CudnnFailure;
                self.stats.launch_attention += 1;
                module.noteFusedVision();
            } else {
                const q_base = try embeddingGemma2VisionF32Tensor(self, module, a, chunks, embedding_gemma2_vision.head_dim / 2);
                defer freeTensor(ctx, q_base);
                const k_base = try embeddingGemma2VisionF32Tensor(self, module, b, chunks, embedding_gemma2_vision.head_dim / 2);
                defer freeTensor(ctx, k_base);
                const q_rope = try mropeWithDevicePositionsProducts(self, q_base, chunks, embedding_gemma2_vision.head_dim / 2, embedding_gemma2_vision.rope_theta, 1.0, positions_device, .{ embedding_gemma2_vision.head_dim / 4, 0, 0 }, .bf16_source);
                defer freeTensor(ctx, q_rope);
                const q_scaled = (try multiplyScalar(ctx, q_rope, embedding_gemma2_vision.q_attention_scale)) orelse return error.CudaKernelUnavailable;
                defer freeTensor(ctx, q_scaled);
                const k_rope = try mropeWithDevicePositionsProducts(self, k_base, chunks, embedding_gemma2_vision.head_dim / 2, embedding_gemma2_vision.rope_theta, 1.0, positions_device, .{ embedding_gemma2_vision.head_dim / 4, 0, 0 }, .bf16_source);
                defer freeTensor(ctx, k_rope);
                const v_f32 = try embeddingGemma2VisionF32Tensor(self, module, c, rows, hidden);
                defer freeTensor(ctx, v_f32);
                const attention = (try sdpaEmbeddingGemma2Vision(ctx, q_scaled, k_rope, v_f32, batch, sequence, embedding_gemma2_vision.head_count, embedding_gemma2_vision.head_dim)) orelse return error.CudaKernelUnavailable;
                defer freeTensor(ctx, attention);
                try self.kernels.launchF32ToBf16(&self.ctx, d, tensorFromCt(attention).buffer, count);
            }
            try embeddingGemma2Matmul(self, module, a, d, try weight(self, w.out), rows, hidden, hidden, job.matmul);
            if (self.embedding_gemma2.policy.fused_backbone) {
                try module.launchNormResidual(&self.ctx, state, a, a, try weight(self, w.post_attention_norm), try weight(self, w.pre_ffn_norm), null, @intCast(rows), hidden, embedding_gemma2_vision.rms_norm_eps);
                module.noteVisionResidual();
            } else {
                try module.launchRmsNormScheduled(&self.ctx, b, a, try weight(self, w.post_attention_norm), @intCast(rows), @intCast(reference_rows), hidden, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
                try module.launchResidual(&self.ctx, state, state, b, null, @intCast(count), 1, 0);
                try module.launchRmsNormScheduled(&self.ctx, a, state, try weight(self, w.pre_ffn_norm), @intCast(rows), @intCast(reference_rows), hidden, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
            }
            const packed_mlp = try embeddingGemma2Projection(self, module, policy, .{ b, c, .{} }, a, .{ w.gate, w.up, "" }, .{ intermediate, intermediate, 0 }, rows, hidden, joined, true, job.matmul);
            if (packed_mlp) try module.launchPackedGelu(&self.ctx, d, joined, @intCast(rows), @intCast(intermediate)) else try module.launchGeluMul(&self.ctx, d, b, c, @intCast(intermediate_count));
            try embeddingGemma2Matmul(self, module, a, d, try weight(self, w.down), rows, intermediate, hidden, job.matmul);
            if (self.embedding_gemma2.policy.fused_backbone) {
                try module.launchNormResidual(&self.ctx, state, .{}, a, try weight(self, w.post_ffn_norm), null, null, @intCast(rows), hidden, embedding_gemma2_vision.rms_norm_eps);
                module.noteVisionResidual();
            } else {
                try module.launchRmsNormScheduled(&self.ctx, b, a, try weight(self, w.post_ffn_norm), @intCast(rows), @intCast(reference_rows), hidden, embedding_gemma2_vision.rms_norm_eps, .source_contiguous);
                try module.launchResidual(&self.ctx, state, state, b, null, @intCast(count), 1, 0);
            }
        }
    }
};

pub fn sdpaEmbeddingGemma2Vision(ctx: *anyopaque, q_ct: CT, k_ct: CT, v_ct: CT, batch: usize, seq_len: usize, num_heads: usize, head_dim: usize) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    // This route is qualified only for the official HF vision tower. Keeping
    // the topology exact prevents silently changing other Qwen/Gemma models.
    if (batch == 0 or batch > 8 or seq_len == 0 or seq_len > 3136 or num_heads != 12 or head_dim != 64 or self.cublaslt == null or self.ctx.info.compute_major < 8) return null;
    const q_tensor = tensorFromCt(q_ct);
    const k_tensor = tensorFromCt(k_ct);
    const v_tensor = tensorFromCt(v_ct);
    try ensureF32(q_tensor);
    try ensureF32(k_tensor);
    try ensureF32(v_tensor);
    const hidden = try checkedMul(num_heads, head_dim);
    const count = try checkedMul(try checkedMul(batch, seq_len), hidden);
    try ensureCount(q_tensor, count);
    try ensureCount(k_tensor, count);
    try ensureCount(v_tensor, count);

    // The native online-softmax kernel consumes the same scaled Q and BF16
    // boundaries as this model's cuBLAS fallback. Its reduction order differs,
    // so keep a distinct identity/qualification profile. Try it before cuDNN
    // to make qualification deterministic even when cuDNN is installed.
    if (self.embedding_gemma2.policy.native_vision and cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor)) {
        const shape = try dupeShape(self.allocator, q_tensor.shape);
        errdefer self.allocator.free(shape);
        var device = try allocDeviceBuffer(self, count * @sizeOf(f32));
        errdefer releaseDeviceBuffer(self, &device);
        errdefer self.ctx.synchronize() catch {};
        if (try self.kernels.launchQwen3VlVisionAttentionTcBf16M32N16(&self.ctx, device, q_tensor.buffer, k_tensor.buffer, v_tensor.buffer, batch, seq_len, num_heads, head_dim)) {
            self.embedding_gemma2.native_vision_launches += 1;
            self.stats.launch_attention += 1;
            return createTensor(self, device, shape, count);
        }
        releaseDeviceBuffer(self, &device);
        self.allocator.free(shape);
    }

    if (try tryReducedVisionCudnn(self, q_tensor, k_tensor, v_tensor, batch, seq_len, num_heads, head_dim)) |result|
        return result;

    if (batch > 1) {
        const shape = try dupeShape(self.allocator, q_tensor.shape);
        errdefer self.allocator.free(shape);
        var device = try allocDeviceBuffer(self, try checkedMul(count, @sizeOf(f32)));
        errdefer releaseDeviceBuffer(self, &device);
        errdefer self.ctx.synchronize() catch {};
        const row_count = try checkedMul(seq_len, hidden);
        const row_bytes = try checkedMul(row_count, @sizeOf(f32));
        for (0..batch) |index| {
            var q_view = q_tensor.*;
            var k_view = k_tensor.*;
            var v_view = v_tensor.*;
            inline for (.{ &q_view, &k_view, &v_view }) |tensor| {
                tensor.buffer = .{ .ptr = tensor.buffer.ptr + index * row_bytes, .len = row_bytes };
                tensor.elem_count = row_count;
            }
            var row_shape = [_]i64{ @intCast(seq_len), @intCast(hidden) };
            q_view.shape = &row_shape;
            k_view.shape = &row_shape;
            v_view.shape = &row_shape;
            const result = (try sdpaEmbeddingGemma2Vision(ctx, @ptrCast(&q_view), @ptrCast(&k_view), @ptrCast(&v_view), 1, seq_len, num_heads, head_dim)) orelse return error.CudaKernelUnavailable;
            defer freeTensor(ctx, result);
            const dst: buffer_mod.DeviceBuffer = .{ .ptr = device.ptr + index * row_bytes, .len = row_bytes };
            try dst.copyFromDevice(&self.ctx, tensorFromCt(result).buffer, row_bytes);
        }
        return createTensor(self, device, shape, count);
    }

    const tile: usize = 1024;
    const activation_bytes = try checkedMul(count, @sizeOf(u16));
    const score_elements = try checkedMul(try checkedMul(num_heads, tile), seq_len);
    const score_bytes = try checkedMul(score_elements, @sizeOf(f32));
    const probability_bytes = try checkedMul(score_elements, @sizeOf(u16));
    var cursor: usize = 0;
    const q_offset = try appendWorkspaceRegion(&cursor, activation_bytes);
    const k_offset = try appendWorkspaceRegion(&cursor, activation_bytes);
    const v_offset = try appendWorkspaceRegion(&cursor, activation_bytes);
    const scores_offset = try appendWorkspaceRegion(&cursor, score_bytes);
    const probs_offset = try appendWorkspaceRegion(&cursor, probability_bytes);
    const arena_bytes = try alignedWorkspaceSize(cursor);
    var command = (try AttentionWorkspace.optional(self, arena_bytes)) orelse return null;
    defer command.deinit(self);
    const arena = command.buffer;
    const q_bf16 = try arena.borrowRange(q_offset, activation_bytes);
    const k_bf16 = try arena.borrowRange(k_offset, activation_bytes);
    const v_bf16 = try arena.borrowRange(v_offset, activation_bytes);
    const scores = try arena.borrowRange(scores_offset, score_bytes);
    const probs = try arena.borrowRange(probs_offset, probability_bytes);
    // Once the first conversion may have entered the stream, failures are
    // fail-closed errors rather than nullable declines. This prevents the
    // generic fallback from racing work that still references this arena.
    var work_queued = true;
    var output_cleanup_registered = false;
    errdefer if (work_queued and !output_cleanup_registered) self.ctx.synchronize() catch {};
    try self.kernels.launchF32ToBf16(&self.ctx, q_bf16, q_tensor.buffer, count);
    try self.kernels.launchF32ToBf16(&self.ctx, k_bf16, k_tensor.buffer, count);
    try self.kernels.launchF32ToBf16(&self.ctx, v_bf16, v_tensor.buffer, count);

    const shape = try dupeShape(self.allocator, q_tensor.shape);
    errdefer self.allocator.free(shape);
    var device = try allocDeviceBuffer(self, try checkedMul(count, @sizeOf(f32)));
    errdefer releaseDeviceBuffer(self, &device);
    // Registered after device cleanup so Zig's LIFO order drains the stream
    // before releasing an output referenced by earlier tiles.
    errdefer self.ctx.synchronize() catch {};
    output_cleanup_registered = true;
    const module = try self.encoderMultimodalModule();
    const blas = &self.cublaslt.?;
    const workspace = cublasLtWorkspace(self);
    const score_stride = try checkedMul(tile, seq_len);
    var qt: usize = 0;
    while (qt < seq_len) : (qt += tile) {
        const rows = @min(tile, seq_len - qt);
        const q_bytes = try checkedMul(try checkedMul(qt, hidden), @sizeOf(u16));
        const out_bytes = try checkedMul(try checkedMul(qt, hidden), @sizeOf(f32));
        const q_view: buffer_mod.DeviceBuffer = .{ .ptr = q_bf16.ptr + q_bytes, .len = q_bf16.len - q_bytes };
        const out_view: buffer_mod.DeviceBuffer = .{ .ptr = device.ptr + out_bytes, .len = device.len - out_bytes };
        // The projector pre-multiplies Q by sqrt(64); alpha restores the
        // official scale-1 attention logits.
        try blas.matmulEmbeddingGemma2Attention(&self.ctx, scores, q_view, k_bf16, workspace, rows, seq_len, head_dim, hidden, hidden, seq_len, num_heads, head_dim, head_dim, score_stride, false, true, true, 1.0 / 8.0);
        try module.launchAttentionSoftmax(&self.ctx, probs, scores, .{}, @intCast(seq_len), @intCast(qt), @intCast(rows), 0, @intCast(num_heads), @intCast(tile));
        try blas.matmulEmbeddingGemma2Attention(&self.ctx, out_view, probs, v_bf16, workspace, rows, head_dim, seq_len, seq_len, hidden, hidden, num_heads, score_stride, head_dim, head_dim, false, false, true, 1.0);
    }
    self.stats.launch_attention += 1;
    const result = try createTensor(self, device, shape, count);
    work_queued = false;
    return result;
}

test "EmbeddingGemma 2 global flash route uses compiled BF16 support and exact document geometry" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const global = embedding_gemma2_cuda.Attention{ .batch = 32, .seq = 512, .q_heads = 4, .kv_heads = 1, .head_dim = 512, .local_radius = 0 };
    try std.testing.expect(embeddingGemma2GlobalFlashEligible(8, 9, true, global));
    try std.testing.expect(!embeddingGemma2GlobalFlashEligible(8, 9, false, global));
    for ([_][2]i32{ .{ 8, 0 }, .{ 8, 6 }, .{ 8, 9 }, .{ 9, 0 }, .{ 12, 1 } }) |cc| {
        try std.testing.expect(embeddingGemma2GlobalFlashEligible(cc[0], cc[1], true, global));
        try std.testing.expect(!embeddingGemma2GlobalFlashEligible(cc[0], cc[1], false, global));
    }
    try std.testing.expect(!embeddingGemma2GlobalFlashEligible(7, 5, true, global));
    try std.testing.expect(embeddingGemma2GlobalFlashEligible(8, 9, true, .{ .batch = 32, .seq = 128, .q_heads = 4, .kv_heads = 1, .head_dim = 512, .local_radius = 0 }));
    for ([_]u32{ 0, 8193 }) |invalid_sequence| try std.testing.expect(!embeddingGemma2GlobalFlashEligible(8, 9, true, .{ .batch = 1, .seq = invalid_sequence, .q_heads = 4, .kv_heads = 1, .head_dim = 512, .local_radius = 0 }));
    try std.testing.expect(!embeddingGemma2GlobalFlashEligible(8, 9, true, .{ .batch = 32, .seq = 512, .q_heads = 4, .kv_heads = 2, .head_dim = 256, .local_radius = 0 }));
}

test "embeddinggemma2 CUDA native batched vision matches fallback across partial tiles" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    if (compute.cublaslt == null or !cuda_artifact.hasBf16WmmaCodeFor(compute.ctx.info.compute_major, compute.ctx.info.compute_minor)) return error.SkipZigTest;
    const cb = compute.computeBackend();
    for ([_]usize{ 17, 65, 128 }) |sequence| {
        const count = 2 * sequence * 768;
        const host = try a.alloc(f32, count);
        defer a.free(host);
        for (host, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 37)) - 18)) / 32.0;
        const input = try cb.fromFloat32Shape(host, &.{ @intCast(2 * sequence), 768 });
        defer cb.free(input);
        compute.embedding_gemma2.policy.native_vision = false;
        const reference = (try sdpaEmbeddingGemma2Vision(&compute, input, input, input, 2, sequence, 12, 64)).?;
        defer cb.free(reference);
        const expected = try cb.toFloat32(reference, a);
        defer a.free(expected);
        compute.embedding_gemma2.policy.native_vision = true;
        const before = compute.embedding_gemma2.native_vision_launches;
        const result = (try sdpaEmbeddingGemma2Vision(&compute, input, input, input, 2, sequence, 12, 64)).?;
        defer cb.free(result);
        try std.testing.expectEqual(before + 1, compute.embedding_gemma2.native_vision_launches);
        const actual = try cb.toFloat32(result, a);
        defer a.free(actual);
        for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 0.005);
    }
}

test "embeddinggemma2 CUDA extended dispatch matches scalar attention across short queries masks and tails" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .embedding_gemma2;
    compute.embedding_gemma2.policy.extended_flash = true;
    const module = try compute.encoderMultimodalModule();
    for ([_]u32{ 17, 65, 129 }) |sequence| for ([_]bool{ false, true }) |local| for (0..3) |mask_kind| {
        const shape = embedding_gemma2_cuda.Attention{ .batch = 2, .seq = sequence, .q_heads = 4, .kv_heads = if (local) 2 else 1, .head_dim = if (local) 256 else 512, .local_radius = if (local) 512 else 0 };
        const qcount = @as(usize, 2) * sequence * 4 * shape.head_dim;
        const kcount = @as(usize, 2) * sequence * shape.kv_heads * shape.head_dim;
        const host = try a.alloc(u16, qcount);
        defer a.free(host);
        for (host, 0..) |*v, i| v.* = f32ToBf16BitsRoundNearestEven(@as(f32, @floatFromInt(i % 31)) / 64 - 0.25);
        const mask = try a.alloc(i64, 2 * sequence);
        defer a.free(mask);
        for (mask, 0..) |*v, i| v.* = @intFromBool(switch (mask_kind) {
            0 => true,
            1 => i % sequence < sequence - 3,
            else => i % 7 != 0,
        });
        const lengths = [_]i32{ @intCast(sequence - 3), @intCast(sequence - 3) };
        const attention_program = try embedding_gemma2_cuda.AttentionProgram.forResolvedMask(shape, shape.seq, mask_kind == 0, compute.ctx.info.multiprocessor_count);
        const attention_workspace_bytes = (try attention_program.workspace()).total_bytes;
        var buffers: [8]buffer_mod.DeviceBuffer = @splat(.{});
        defer {
            compute.ctx.synchronize() catch {};
            for (&buffers) |*buffer| buffer.free(&compute.ctx);
        }
        for (&buffers, [_]usize{ qcount * 2, kcount * 2, kcount * 2, qcount * 2, qcount * 2, mask.len * 8, 8, attention_workspace_bytes }) |*buffer, bytes| buffer.* = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, bytes);
        try buffers[0].copyFromHost(&compute.ctx, std.mem.sliceAsBytes(host));
        try buffers[1].copyFromHost(&compute.ctx, std.mem.sliceAsBytes(host[0..kcount]));
        try buffers[2].copyFromHost(&compute.ctx, std.mem.sliceAsBytes(host[0..kcount]));
        try buffers[5].copyFromHost(&compute.ctx, std.mem.sliceAsBytes(mask));
        try buffers[6].copyFromHost(&compute.ctx, std.mem.sliceAsBytes(&lengths));
        try module.launchLegacyAttention(&compute.ctx, buffers[3], buffers[0], buffers[1], buffers[2], buffers[5], shape);
        try embeddingGemma2Attention(&compute, module, compute.embeddingGemma2Policy(.encoder, shape.batch, shape.seq), buffers[4], buffers[0], buffers[1], buffers[2], buffers[5], if (mask_kind == 1) buffers[6] else .{}, shape, shape.seq, mask_kind == 0, buffers[7], .{}, null);
        const expected = try a.alloc(u16, qcount);
        defer a.free(expected);
        const actual = try a.alloc(u16, qcount);
        defer a.free(actual);
        try buffers[3].copyToHost(&compute.ctx, std.mem.sliceAsBytes(expected));
        try buffers[4].copyToHost(&compute.ctx, std.mem.sliceAsBytes(actual));
        try compute.ctx.synchronize();
        for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(@as(f32, @bitCast(@as(u32, x) << 16)), @as(f32, @bitCast(@as(u32, y) << 16)), 0.005);
    };
}

test "embeddinggemma2 CUDA constant snapshots preserve bits after mutation eviction and warm reuse" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    var compute = try CudaCompute.testing.init(std.testing.allocator);
    defer compute.deinit();
    compute.capability_profile = .embedding_gemma2;
    const cb = compute.computeBackend();
    const original = [_]f32{ 0.125, -0.5, 2, 7 };
    const source = try cb.fromFloat32Shape(&original, &.{4});
    defer cb.free(source);
    const key = "audio_tower.prepared.query_scale.fixture";
    const first = (try cb.modelConstant(key, source)).?;
    defer cb.free(first);
    const mutation = [_]f32{ 4, 3, 2, 1 };
    try tensorFromCt(source).buffer.copyFromHost(&compute.ctx, std.mem.sliceAsBytes(&mutation));
    const before = compute.stats.to_float32_calls;
    const hit = (try cb.modelConstant(key, null)).?;
    defer cb.free(hit);
    try std.testing.expectEqual(before, compute.stats.to_float32_calls);
    try compute.evictEmbeddingGemma2Caches();
    const actual = try cb.toFloat32(hit, std.testing.allocator);
    defer std.testing.allocator.free(actual);
    try std.testing.expectEqualSlices(f32, &original, actual);
}

test "embeddinggemma2 CUDA active audio plan declines recursion and cache reclamation before GPU access" {
    try built_architectures.skipUnless(.embedding_gemma2);
    var compute = metadataOnlyTestCompute();

    compute.runtime_policy = @import("../../runtime_policy.zig").Policy.resolve();

    compute.capability_profile = .embedding_gemma2;
    compute.embedding_gemma2.policy = .{ .audio_graph = true };
    compute.audio_execution_active = true;
    try std.testing.expect(try audioExecutionOp(&compute, 0, undefined, undefined, undefined, .{}) == null);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, compute.evictEmbeddingGemma2Caches());
    var plan: @import("../../audio_execution_plan.zig").Plan = undefined;
    var scope = @import("../../../../execution/stream_workspace.zig").Scope{ .recipe = .{ .bound = &plan }, .base = 1 };
    compute.execution_scope = &scope;
    var bytes = [_]u8{0};
    const device = buffer_mod.DeviceBuffer{ .ptr = 1, .len = bytes.len };
    try std.testing.expectError(error.CudaGraphCaptureUnsafeHostCopy, copyFromHostTracked(&compute, device, &bytes));
    try std.testing.expectError(error.CudaGraphCaptureUnsafeHostCopy, copyToHostTracked(&compute, device, &bytes));
    try std.testing.expectError(error.CudaGraphCaptureUnsafeHostCopy, copyToHostTrackedAndSync(&compute, device, &bytes));
    try std.testing.expectError(error.InvalidCudaState, copyToHostTrackedAndSync(&compute, .{}, &bytes));
}

test "embeddinggemma2 CUDA generic full batch attention keeps read operands disjoint and repeats exactly" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    if (compute.cublaslt == null or compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    compute.capability_profile = .embedding_gemma2;
    // Unit targets the unchanged generic Lt+softmax family used in130
    // (attention_ws=0). This does not alter the public campaign/optin policy.
    compute.embedding_gemma2.cudnn_unavailable = true;
    compute.embedding_gemma2.policy = .{};
    const cb = compute.computeBackend();
    const batch = 4;
    const sequence = 846;
    const heads = 12;
    const dim = 64;
    const width = heads * dim;
    const count = batch * sequence * width;
    const host = try a.alloc(f32, count);
    defer a.free(host);
    errdefer compute.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    @memset(host, 0);
    const q = try cb.fromFloat32Shape(host, &.{ batch * sequence, width });
    defer cb.free(q);
    const k = try cb.fromFloat32Shape(host, &.{ batch * sequence, width });
    defer cb.free(k);
    try compute.ctx.synchronize(); // Original host upload must finish before source mutation.
    for (host, 0..) |*value, index| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(index % 17)) - 8)) / 8;
    const v = try cb.fromFloat32Shape(host, &.{ batch * sequence, width });
    defer cb.free(v);
    var expected: ?[]f32 = null;
    defer if (expected) |values| a.free(values);
    var scratch: u64 = 0;
    for (0..12) |_| {
        const output = (try sdpaEmbeddingGemma2Vision(&compute, q, k, v, batch, sequence, heads, dim)) orelse return error.ExpectedGenericAttention;
        defer cb.free(output);
        try buffer_mod.validateRegions(4, .{ tensorFromCt(q).buffer, tensorFromCt(k).buffer, tensorFromCt(v).buffer, tensorFromCt(output).buffer }, @splat(count * 4), @splat(4), 3);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        if (expected) |values| {
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(values), std.mem.sliceAsBytes(actual));
        } else expected = try a.dupe(f32, actual);
        const current_scratch = compute.attention_command_scratch.buffer.ptr;
        try std.testing.expect(current_scratch != 0);
        if (scratch == 0) scratch = current_scratch else try std.testing.expectEqual(scratch, current_scratch);
    }
    // Returned attention writes never clobber any original F32 input.
    const actual_v = try cb.toFloat32(v, a);
    defer a.free(actual_v);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(host), std.mem.sliceAsBytes(actual_v));
    for ([_]CT{ q, k }) |input| {
        const actual = try cb.toFloat32(input, a);
        defer a.free(actual);
        for (actual) |value| try std.testing.expectEqual(@as(f32, 0), value);
    }
}

const built_architectures = @import("../../../../architectures/built.zig");

const compact_ops = @import("../../../ops.zig");

/// Whether the compact attention block projects Q/K/V to BF16 rows (the
/// checkpoint's own activation precision) rather than F32 rows. The head
/// preparation reads either.
const compact_qkv_bf16 = true;

/// `ComputeBackend.embeddingCompactAttention` for EmbeddingGemma 2 text: the
/// input norm written once as BF16, the packed Q/K/V projection, the packed head preparation to F16 query, key and value
/// rows in one pass, ranged grouped flash attention writing BF16 rows, and
/// the output projection from them to F32. Between the projections no row
/// is written at four bytes, where the separate entries wrote Q/K/V, the
/// prepared heads and the attention output in F32 and converted K, V and the
/// attention output again.
pub fn embeddingCompactAttention(ctx: *anyopaque, layer: usize, input: CT, positions: ?CT, metadata: CT, p: compact_ops.EmbeddingAttentionParams) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (self.capability_profile != .embedding_gemma2) return null;
    const flash = @import("../../unmasked_gqa_flash.zig");
    const rows: usize = p.rows;
    const hidden: usize = p.hidden;
    const heads: usize = p.heads;
    const kv: usize = p.kv_heads;
    const dim: usize = p.dim;
    if (rows < 2 or hidden == 0 or heads == 0 or kv == 0 or heads % kv != 0 or dim == 0 or dim % 2 != 0 or p.sequence == 0) return null;
    if (!flash.supported(self.ctx.info.compute_major, self.ctx.info.driver_version, heads, kv, dim)) return null;
    const blas = if (self.cublaslt) |*value| value else return null;
    const input_tensor = tensorFromCt(input);
    try ensureF32(input_tensor);
    try ensureCount(input_tensor, try checkedMul(rows, hidden));
    const ranges = tensorFromCt(metadata);
    if (ranges.buffer.len < try checkedMul(rows, 6 * @sizeOf(u32))) return error.InvalidShape;
    const position_tensor = if (positions) |t| tensorFromCt(t) else null;
    if (position_tensor) |t| if (t.dtype != .i32 or t.elem_count < rows) return error.InvalidShape;
    var name_buffers: [7][128]u8 = undefined;
    const input_norm = tensorFromCt(try cuda_compute.getWeight(ctx, try std.fmt.bufPrint(&name_buffers[6], "language_model.layers.{d}.input_layernorm.weight", .{layer})));
    if (input_norm.dtype != .f32) return null;
    try ensureCount(input_norm, hidden);
    const names = [_][]const u8{
        try std.fmt.bufPrint(&name_buffers[0], "language_model.layers.{d}.self_attn.q_proj.weight", .{layer}),
        try std.fmt.bufPrint(&name_buffers[1], "language_model.layers.{d}.self_attn.k_proj.weight", .{layer}),
        try std.fmt.bufPrint(&name_buffers[2], "language_model.layers.{d}.self_attn.v_proj.weight", .{layer}),
    };
    const widths = [_]usize{ heads * dim, kv * dim, kv * dim };
    const width = (heads + 2 * kv) * dim;
    const packed_weights = (try cuda_compute.preparePackedNamedWeights(self, &names, &widths, hidden, width)) orelse return null;
    const o_weight = try self.embeddingGemma2Bf16Weight(try std.fmt.bufPrint(&name_buffers[3], "language_model.layers.{d}.self_attn.o_proj.weight", .{layer}));
    if (o_weight.len < try checkedMul(try checkedMul(hidden, heads * dim), 2)) return error.InvalidTensorShape;
    const q_norm = tensorFromCt(try cuda_compute.getWeight(ctx, try std.fmt.bufPrint(&name_buffers[4], "language_model.layers.{d}.self_attn.q_norm.weight", .{layer})));
    const k_norm = tensorFromCt(try cuda_compute.getWeight(ctx, try std.fmt.bufPrint(&name_buffers[5], "language_model.layers.{d}.self_attn.k_norm.weight", .{layer})));
    if (q_norm.dtype != .f32 or k_norm.dtype != .f32) return null;
    try ensureCount(q_norm, dim);
    try ensureCount(k_norm, dim);
    if (!cuda_compute.cudaCublasLtEnabled() or self.ctx.info.compute_major < 8) return null;
    // Row chunks of several-thousand-row forwards keep a chunk's packed
    // Q/K/V rows in L2 for the head pass; every chunk projects the same row
    // count from the padded normalized rows (`cuda_compute.l2RowChunk`).
    const chunk_rows = cuda_compute.l2RowChunk(self, rows, width * 2, try checkedMul(try checkedMul(hidden, width), 2));
    const chunk_count = std.math.divCeil(usize, rows, chunk_rows) catch unreachable;
    var normalized = try allocOperationScratch(self, try checkedMul(try checkedMul(chunk_count * chunk_rows, hidden), 2));
    defer releaseDeviceBuffer(self, &normalized);
    const projected_bytes = try checkedMul(try checkedMul(chunk_rows, width), if (compact_qkv_bf16) 2 else 4);
    var joined = try allocOperationScratch(self, projected_bytes);
    defer releaseDeviceBuffer(self, &joined);
    var prepared = try allocOperationScratch(self, try checkedMul(try checkedMul(rows, width), 2));
    defer releaseDeviceBuffer(self, &prepared);
    const query_values = try checkedMul(rows, heads * dim);
    var attention = try allocOperationScratch(self, try checkedMul(query_values, 2));
    defer releaseDeviceBuffer(self, &attention);
    var output = try cuda_compute.OwnedF32Output.alloc2(self, rows, hidden, try checkedMul(rows, hidden));
    defer output.deinit();
    const workspace = cublasLtWorkspace(self);
    var out_projection = (try cuda_compute.prepareBf16Projection(self, output.buffer, attention, o_weight, workspace, rows, heads * dim, hidden, false)) orelse return null;
    defer out_projection.deinit();
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    var profile_scope = cuda_compute.beginPrefillProfile(self, .attention, rows);
    defer if (profile_scope) |*scope| scope.end();
    try self.kernels.compact_rows.normBf16(&self.ctx, normalized, input_tensor.buffer, input_norm.buffer, rows, hidden, p.eps);
    for (0..chunk_count) |chunk| {
        const start = chunk * chunk_rows;
        const n = @min(chunk_rows, rows - start);
        const source = buffer_mod.DeviceBuffer{ .ptr = normalized.ptr + start * hidden * 2, .len = chunk_rows * hidden * 2 };
        if (compact_qkv_bf16)
            _ = try blas.matmulBf16WeightBf16OutWithTuning(&self.ctx, joined, source, packed_weights, workspace, chunk_rows, hidden, width, .{})
        else
            _ = try blas.matmulBf16WeightF32OutWithTuning(&self.ctx, joined, source, packed_weights, workspace, chunk_rows, hidden, width, .{});
        try self.kernels.compact_rows.packedQkv(&self.ctx, prepared, joined, q_norm.buffer, k_norm.buffer, if (position_tensor) |t| t.buffer else null, .{
            .rows = @intCast(n),
            .heads = p.heads,
            .kv_heads = p.kv_heads,
            .dim = p.dim,
            .sequence = p.sequence,
            .explicit_positions = @intFromBool(position_tensor != null),
            .bf16_input = @intFromBool(compact_qkv_bf16),
            .eps = p.eps,
            .theta = p.theta,
            .first_row = @intCast(start),
            .plane_rows = p.rows,
        });
    }
    const key_bytes = try checkedMul(try checkedMul(rows, kv * dim), 2);
    const query_bytes = try checkedMul(query_values, 2);
    if (!try self.kernels.grouped_flash.runCompact(&self.ctx, .{
        .out = attention,
        .q = .{ .ptr = prepared.ptr, .len = query_bytes },
        .k = .{ .ptr = prepared.ptr + query_bytes, .len = key_bytes },
        .v = .{ .ptr = prepared.ptr + query_bytes + key_bytes, .len = key_bytes },
        .rows = rows,
        .keys = rows,
        .heads = heads,
        .kv_heads = kv,
        .dim = dim,
        .scale = p.score_scale,
        .ranges = ranges.buffer,
    })) return error.CudaKernelUnavailable;
    try out_projection.submit(self);
    self.stats.bf16_cublaslt_linear_calls += 2;
    self.stats.launch_other += 1;
    return output.intoTensor();
}

/// `ComputeBackend.embeddingPerLayerInput` for EmbeddingGemma 2: the layer's
/// rows of the per-layer model projection over the token embeddings (F32
/// out), the per-layer input gate over the hidden rows (BF16 out), the
/// scaled projection norm and tanh-GELU gated product in one pass (BF16),
/// and the per-layer projection back to F32. The separate entries wrote the
/// projection, its scaled copy, the norm, the gate and the product in F32 and
/// converted the product again.
pub fn embeddingPerLayerInput(ctx: *anyopaque, layer: usize, hidden_rows: CT, embeddings: CT, p: compact_ops.EmbeddingPerLayerParams) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (self.capability_profile != .embedding_gemma2) return null;
    const rows: usize = p.rows;
    const hidden: usize = p.hidden;
    const width: usize = p.width;
    if (rows < 2 or hidden == 0 or width == 0) return null;
    const blas = if (self.cublaslt) |*value| value else return null;
    const hidden_tensor = tensorFromCt(hidden_rows);
    const embedding_tensor = tensorFromCt(embeddings);
    try ensureF32(hidden_tensor);
    try ensureF32(embedding_tensor);
    try ensureCount(hidden_tensor, try checkedMul(rows, hidden));
    try ensureCount(embedding_tensor, try checkedMul(rows, hidden));
    var name_buffers: [2][128]u8 = undefined;
    const slice_bytes = try checkedMul(try checkedMul(width, hidden), 2);
    const bank = try self.embeddingGemma2Bf16Weight("language_model.ple.per_layer_model_projection.weight");
    if (bank.len < try checkedMul(slice_bytes, layer + 1)) return error.InvalidTensorShape;
    const slice = buffer_mod.DeviceBuffer{ .ptr = bank.ptr + layer * slice_bytes, .len = slice_bytes };
    const gate_weight = try self.embeddingGemma2Bf16Weight(try std.fmt.bufPrint(&name_buffers[0], "language_model.layers.{d}.ple_block.per_layer_input_gate.weight", .{layer}));
    const out_weight = try self.embeddingGemma2Bf16Weight(try std.fmt.bufPrint(&name_buffers[1], "language_model.layers.{d}.ple_block.per_layer_projection.weight", .{layer}));
    if (gate_weight.len < slice_bytes or out_weight.len < slice_bytes) return error.InvalidTensorShape;
    const norm = tensorFromCt(try cuda_compute.getWeight(ctx, compact_ops.EmbeddingModelWeight.ple_norm.suffix()));
    if (norm.dtype != .f32) return null;
    try ensureCount(norm, width);
    const activation = (try cuda_compute.acquireBf16ActivationForCublasLt(self, hidden_tensor, rows, hidden, rows)) orelse return null;
    const values = try checkedMul(rows, width);
    // The embeddings' BF16 rows: the first layer converts them once and
    // leaves the copy on the embeddings tensor, owned by it, for every later
    // layer (the embeddings are read-only through the forward).
    const embedding_bytes = try checkedMul(try checkedMul(rows, hidden), 2);
    const embedding_mirror = embedding_tensor.bf16_mirror.ptr != 0 and embedding_tensor.bf16_mirror.len >= embedding_bytes;
    // Row chunks of several-thousand-row forwards keep a chunk's projection
    // and gate rows in L2 for the gated norm. Every chunk projects the same
    // row count: the embeddings' BF16 copy and the hidden rows' BF16 mirror
    // (`embeddingFeedForwardBlock`) carry the padding rows.
    const chunk_rows = cuda_compute.l2RowChunk(self, rows, width * 6, try checkedMul(try checkedMul(hidden, width), 4));
    const chunk_count = std.math.divCeil(usize, rows, chunk_rows) catch unreachable;
    if (chunk_count > 64) return null;
    const padded_bytes = try checkedMul(try checkedMul(chunk_count * chunk_rows, hidden), 2);
    const chunked = chunk_count > 1;
    const hidden_mirror_padded = hidden_tensor.bf16_mirror.ptr != 0 and hidden_tensor.bf16_mirror.len >= padded_bytes;
    if (chunked and !hidden_mirror_padded) return null;
    var staged: buffer_mod.DeviceBuffer = .{};
    errdefer if (staged.ptr != 0) cuda_compute.discardUnpublishedDeviceBuffer(self, &staged);
    if (!embedding_mirror or (chunked and embedding_tensor.bf16_mirror.len < padded_bytes)) staged = try allocDeviceBuffer(self, if (chunked) padded_bytes else embedding_bytes);
    const embedding_rows = if (staged.ptr == 0) embedding_tensor.bf16_mirror else staged;
    const chunk_values = try checkedMul(chunk_rows, width);
    var projected = try allocOperationScratch(self, try checkedMul(chunk_values, 4));
    defer releaseDeviceBuffer(self, &projected);
    var gate = try allocOperationScratch(self, try checkedMul(chunk_values, 2));
    defer releaseDeviceBuffer(self, &gate);
    var product = try allocOperationScratch(self, try checkedMul(values, 2));
    defer releaseDeviceBuffer(self, &product);
    var output = try cuda_compute.OwnedF32Output.alloc2(self, rows, hidden, try checkedMul(rows, hidden));
    defer output.deinit();
    const workspace = cublasLtWorkspace(self);
    var bank_projections: [64]cuda_compute.Bf16Projection = undefined;
    var prepared_banks: usize = 0;
    defer for (bank_projections[0..prepared_banks]) |*plan| plan.deinit();
    const projected_rows = if (chunked) chunk_rows else rows;
    for (0..chunk_count) |chunk| {
        const start = chunk * chunk_rows;
        const source = buffer_mod.DeviceBuffer{ .ptr = embedding_rows.ptr + start * hidden * 2, .len = projected_rows * hidden * 2 };
        bank_projections[chunk] = (try cuda_compute.prepareBf16Projection(self, projected, source, slice, workspace, projected_rows, hidden, width, false)) orelse return null;
        prepared_banks += 1;
    }
    var out_projection = (try cuda_compute.prepareBf16Projection(self, output.buffer, product, out_weight, workspace, rows, width, hidden, false)) orelse return null;
    defer out_projection.deinit();
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    var profile_scope = cuda_compute.beginPrefillProfile(self, .ple_dense, rows);
    defer if (profile_scope) |*scope| scope.end();
    if (staged.ptr != 0) {
        try self.kernels.launchF32ToBf16(&self.ctx, staged, embedding_tensor.buffer, rows * hidden);
        if (embedding_mirror and embedding_tensor.owns_bf16_mirror) cuda_compute.discardUnpublishedDeviceBuffer(self, &embedding_tensor.bf16_mirror);
        embedding_tensor.bf16_mirror = staged;
        embedding_tensor.owns_bf16_mirror = true;
        staged = .{};
    }
    try cuda_compute.convertBf16ActivationForCublasLt(self, hidden_tensor, activation, rows);
    for (bank_projections[0..chunk_count], 0..) |*bank_plan, chunk| {
        const start = chunk * chunk_rows;
        const n = @min(chunk_rows, rows - start);
        try bank_plan.submit(self);
        const source = buffer_mod.DeviceBuffer{ .ptr = activation.buffer.ptr + start * hidden * 2, .len = projected_rows * hidden * 2 };
        _ = try blas.matmulBf16WeightBf16OutWithTuning(&self.ctx, gate, source, gate_weight, workspace, projected_rows, hidden, width, .{});
        const destination = buffer_mod.DeviceBuffer{ .ptr = product.ptr + start * width * 2, .len = n * width * 2 };
        try self.kernels.compact_rows.gatedNorm(&self.ctx, destination, gate, projected, norm.buffer, n, width, p.scale, p.eps);
    }
    try out_projection.submit(self);
    self.stats.bf16_cublaslt_linear_calls += 3;
    return output.intoTensor();
}

/// `ComputeBackend.embeddingFeedForwardBlock` for EmbeddingGemma 2: the
/// post-attention residual add and the pre-feed-forward norm in one pass
/// (`r` in F32, the normalized rows in BF16 only), the packed gate/up
/// projection to BF16, the packed GELU product in BF16, the down projection
/// to F32 and the post-feed-forward residual add, which carries a BF16 copy
/// of its sum for the per-layer input gate that reads it next.
pub fn embeddingFeedForwardBlock(ctx: *anyopaque, layer: usize, input: CT, attention_rows: CT, p: compact_ops.EmbeddingFeedForwardParams) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (self.capability_profile != .embedding_gemma2) return null;
    const rows: usize = p.rows;
    const hidden: usize = p.hidden;
    const intermediate: usize = p.intermediate;
    if (rows < 2 or hidden == 0 or intermediate == 0) return null;
    if (!cuda_compute.cudaCublasLtEnabled() or self.ctx.info.compute_major < 8 or self.kernels.rms_norm_add_f32_bf16 == null) return null;
    const blas = if (self.cublaslt) |*value| value else return null;
    const input_tensor = tensorFromCt(input);
    const attention_tensor = tensorFromCt(attention_rows);
    try ensureF32(input_tensor);
    try ensureF32(attention_tensor);
    const values = try checkedMul(rows, hidden);
    try ensureCount(input_tensor, values);
    try ensureCount(attention_tensor, values);
    var name_buffers: [6][128]u8 = undefined;
    const names = [_][]const u8{
        try std.fmt.bufPrint(&name_buffers[0], "language_model.layers.{d}.mlp.gate_proj.weight", .{layer}),
        try std.fmt.bufPrint(&name_buffers[1], "language_model.layers.{d}.mlp.up_proj.weight", .{layer}),
    };
    const width = try checkedMul(intermediate, 2);
    const packed_weights = (try cuda_compute.preparePackedNamedWeights(self, &names, &.{ intermediate, intermediate }, hidden, width)) orelse return null;
    const down_weight = try self.embeddingGemma2Bf16Weight(try std.fmt.bufPrint(&name_buffers[2], "language_model.layers.{d}.mlp.down_proj.weight", .{layer}));
    if (down_weight.len < try checkedMul(try checkedMul(hidden, intermediate), 2)) return error.InvalidTensorShape;
    var norms: [3]*CudaTensor = undefined;
    for (&norms, [_][]const u8{ "post_attention_layernorm.weight", "pre_feedforward_layernorm.weight", "post_feedforward_layernorm.weight" }, name_buffers[3..6]) |*norm, suffix, *buffer| {
        norm.* = tensorFromCt(try cuda_compute.getWeight(ctx, try std.fmt.bufPrint(buffer, "language_model.layers.{d}.{s}", .{ layer, suffix })));
        if (norm.*.dtype != .f32) return null;
        try ensureCount(norm.*, hidden);
    }
    const module = try self.encoderMultimodalModule();
    var residual = try allocOperationScratch(self, try checkedMul(values, 4));
    defer releaseDeviceBuffer(self, &residual);
    // Row chunks of several-thousand-row forwards keep a chunk's gate/up rows
    // in L2 for the GELU product; every chunk projects the same row count
    // from the padded normalized rows.
    const chunk_rows = cuda_compute.l2RowChunk(self, rows, width * 2, try checkedMul(try checkedMul(hidden, width), 2));
    const chunk_count = std.math.divCeil(usize, rows, chunk_rows) catch unreachable;
    const padded_values = try checkedMul(chunk_count * chunk_rows, hidden);
    var normalized = try allocOperationScratch(self, try checkedMul(padded_values, 2));
    defer releaseDeviceBuffer(self, &normalized);
    var joined = try allocOperationScratch(self, try checkedMul(try checkedMul(chunk_rows, width), 2));
    defer releaseDeviceBuffer(self, &joined);
    var product = try allocOperationScratch(self, try checkedMul(try checkedMul(rows, intermediate), 2));
    defer releaseDeviceBuffer(self, &product);
    var down = try allocOperationScratch(self, try checkedMul(values, 4));
    defer releaseDeviceBuffer(self, &down);
    const workspace = cublasLtWorkspace(self);
    var down_projection = (try cuda_compute.prepareBf16Projection(self, down, product, down_weight, workspace, rows, intermediate, hidden, false)) orelse return null;
    defer down_projection.deinit();
    const shape = try allocShape2(self.allocator, rows, hidden);
    errdefer self.allocator.free(shape);
    var output = try allocDeviceBuffer(self, try checkedMul(values, 4));
    errdefer cuda_compute.discardUnpublishedDeviceBuffer(self, &output);
    // The mirror carries the per-layer input's padding rows when it chunks.
    const ple_chunk = cuda_compute.l2RowChunk(self, rows, hidden * 6, try checkedMul(hidden, hidden) * 4);
    var mirror = try allocDeviceBuffer(self, try checkedMul(try checkedMul((std.math.divCeil(usize, rows, ple_chunk) catch unreachable) * ple_chunk, hidden), 2));
    errdefer cuda_compute.discardUnpublishedDeviceBuffer(self, &mirror);
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    var profile_scope = cuda_compute.beginPrefillProfile(self, .ffn_block, rows);
    defer if (profile_scope) |*scope| scope.end();
    try self.kernels.compact_rows.residualNormPair(&self.ctx, residual, normalized, input_tensor.buffer, attention_tensor.buffer, norms[0].buffer, norms[1].buffer, rows, hidden, p.eps);
    for (0..chunk_count) |chunk| {
        const start = chunk * chunk_rows;
        const n = @min(chunk_rows, rows - start);
        const source = buffer_mod.DeviceBuffer{ .ptr = normalized.ptr + start * hidden * 2, .len = chunk_rows * hidden * 2 };
        const destination = buffer_mod.DeviceBuffer{ .ptr = product.ptr + start * intermediate * 2, .len = n * intermediate * 2 };
        _ = try blas.matmulBf16WeightBf16OutWithTuning(&self.ctx, joined, source, packed_weights, workspace, chunk_rows, hidden, width, .{});
        try module.launchPackedGelu(&self.ctx, destination, joined, @intCast(n), @intCast(intermediate));
    }
    try down_projection.submit(self);
    try self.kernels.launchRmsNormAddF32Bf16(&self.ctx, output, mirror, down, norms[2].buffer, residual, rows, hidden, p.eps);
    self.stats.bf16_cublaslt_linear_calls += 2;
    module.notePackedProjection();
    const result = try cuda_compute.createTensorWithDTypeAndBf16Mirror(self, output, mirror, shape, values, .f32);
    tensorFromCt(result).owns_bf16_mirror = true;
    return result;
}
