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

//! Resident BF16 EmbeddingGemma2 LoRA encoder orchestration.
//!
//! `CudaCompute` owns verified frozen base tensors. `ResidentAdapterState`
//! owns every trainable tensor; this layer only coordinates their lifetimes.

const std = @import("std");
const platform = @import("antfly_platform");
const model = @import("../models/embedding_gemma2.zig");
const cuda_compute = @import("../ops/cuda/cuda_compute.zig");
const buffer_mod = @import("../ops/cuda/buffer.zig");
const control_mod = @import("../execution_control.zig");
const training = @import("embedding_gemma2_training.zig");
const planning = @import("embedding_gemma2_cuda.zig");
const session_mod = @import("embedding_gemma2_cuda_session.zig");
const tape_mod = @import("embedding_gemma2_cuda_tape.zig");
const projection = @import("embedding_gemma2_cuda_projection.zig");
const attention = @import("embedding_gemma2_cuda_attention.zig");
const arch = @import("../architectures/embedding_gemma2_reference.zig");

const CudaCompute = cuda_compute.CudaCompute;
const DeviceBuffer = buffer_mod.DeviceBuffer;
const InferenceExecutionControl = control_mod.InferenceExecutionControl;

pub const PaddedInput = struct {
    token_ids: []const i64,
    attention_mask: []const i64,
    batch: u32,
    sequence: u32,

    pub fn validate(self: PaddedInput, plan: training.TrainingPlan, vocab_size: u32) !void {
        if (self.batch == 0 or self.batch > 2 or self.sequence == 0 or self.sequence > plan.max_sequence)
            return error.InvalidEmbeddingGemma2EncoderInput;
        const rows = std.math.mul(usize, self.batch, self.sequence) catch return error.InvalidEmbeddingGemma2EncoderInput;
        if (self.token_ids.len != rows or self.attention_mask.len != rows)
            return error.InvalidEmbeddingGemma2EncoderInput;
        for (0..self.batch) |batch_index| {
            const start = batch_index * self.sequence;
            var saw_padding = false;
            var valid_tokens: u32 = 0;
            for (self.token_ids[start..][0..self.sequence], self.attention_mask[start..][0..self.sequence]) |token, mask| {
                if (mask != 0 and mask != 1) return error.InvalidEmbeddingGemma2EncoderInput;
                if (mask == 0) {
                    saw_padding = true;
                    continue;
                }
                if (saw_padding or token < 0 or token >= vocab_size)
                    return error.InvalidEmbeddingGemma2EncoderInput;
                valid_tokens += 1;
            }
            if (valid_tokens == 0) return error.InvalidEmbeddingGemma2EncoderInput;
        }
    }
};

pub const ResidentOutput = struct {
    buffer: DeviceBuffer,
    batch: u32,
    width: u32 = 768,
};

const regions = @import("ml").graph.training.regions;
const LayerProgram = regions.Program(regions.Encoder);

pub const Encoder = struct {
    attention_forward: regions.Program(regions.PackedHeads),
    attention_backward: regions.Program(regions.PackedHeads),
    forward_plan: LayerProgram,
    backward_plan: LayerProgram,
    allocator: std.mem.Allocator,
    compute: *CudaCompute,
    config: model.Config,
    training_plan: training.TrainingPlan,
    adapters: *session_mod.ResidentAdapterState,
    limits: planning.Limits,
    tape_storage: buffer_mod.ResidentWorkspace(cuda_compute) = .{},
    forward_storage: buffer_mod.ResidentWorkspace(cuda_compute) = .{},
    backward_storage: buffer_mod.ResidentWorkspace(cuda_compute) = .{},
    blas_storage: buffer_mod.ResidentWorkspace(cuda_compute) = .{},

    pub fn init(
        allocator: std.mem.Allocator,
        compute: *CudaCompute,
        config: model.Config,
        training_plan: training.TrainingPlan,
        adapters: *session_mod.ResidentAdapterState,
        limits: planning.Limits,
    ) !Encoder {
        try training_plan.validate(config);
        if (training_plan.checkpoint_every_n_layers != 2 or adapters.compute != compute or
            adapters.layout.rank != training_plan.rank or adapters.admission.adapter_count != 169)
            return error.InvalidEmbeddingGemma2EncoderState;
        try adapters.layout.validate();
        return .{
            .allocator = allocator,
            .compute = compute,
            .config = config,
            .training_plan = training_plan,
            .attention_forward = try regions.packedHeads(allocator, false),
            .attention_backward = try regions.packedHeads(allocator, true),
            .forward_plan = try regions.encoder(allocator, false),
            .backward_plan = try regions.encoder(allocator, true),
            .adapters = adapters,
            .limits = limits,
        };
    }

    pub fn releaseOutput(self: *Encoder, output: *ResidentOutput) void {
        self.compute.releaseEmbeddingGemma2TrainingBuffer(&output.buffer);
        output.* = undefined;
    }

    pub fn encode(self: *Encoder, input: PaddedInput, control: ?InferenceExecutionControl) !ResidentOutput {
        try self.checkInput(input, control);
        const rows = try checkedMul(input.batch, input.sequence);
        var tape = try tape_mod.ResidentTape.bind(self.compute, &self.tape_storage, input.batch, input.sequence);
        var scratch = try ForwardScratch.init(self, rows, input.batch, input.sequence);
        errdefer self.compute.synchronizeEmbeddingGemma2Training() catch {};
        try scratch.uploadInput(self, input, try tape.layerCheckpoint(0));
        var execution = LayerExecutor{ .encoder = self, .scratch = &scratch, .tape = &tape, .control = control };
        try execution.project();
        const module = try self.compute.encoderMultimodalModule();
        const ctx = self.compute.embeddingGemma2TrainingContext();
        var output = ResidentOutput{
            .buffer = try self.compute.allocEmbeddingGemma2TrainingBuffer(try checkedBytes(input.batch, 768, @sizeOf(f32))),
            .batch = input.batch,
        };
        errdefer self.compute.releaseEmbeddingGemma2TrainingBuffer(&output.buffer);
        try module.launchTrainingMeanL2(ctx, output.buffer, scratch.projected, scratch.mask, input.batch, input.sequence, 768);
        if (control) |value| try value.check();
        try self.compute.synchronizeEmbeddingGemma2Training();
        if (control) |value| try value.check();
        return output;
    }

    /// Recompute the bounded forward graph and accumulate all 169 LoRA
    /// gradients into `current_grad`. `d_embedding_f32` is resident [B,768].
    pub fn replayBackward(self: *Encoder, input: PaddedInput, d_embedding_f32: DeviceBuffer, control: ?InferenceExecutionControl) !void {
        try self.checkInput(input, control);
        const rows = try checkedMul(input.batch, input.sequence);
        if (d_embedding_f32.ptr == 0 or d_embedding_f32.len < try checkedBytes(input.batch, 768, @sizeOf(f32)))
            return error.InvalidEmbeddingGemma2EncoderGradient;
        var tape = try tape_mod.ResidentTape.bind(self.compute, &self.tape_storage, input.batch, input.sequence);
        var forward = try ForwardScratch.init(self, rows, input.batch, input.sequence);
        var backward = try BackwardScratch.init(self, rows, input.batch, input.sequence);
        errdefer self.compute.synchronizeEmbeddingGemma2Training() catch {};
        try forward.uploadInput(self, input, try tape.layerCheckpoint(0));
        var execution = LayerExecutor{ .encoder = self, .scratch = &forward, .tape = &tape, .control = control, .backward = &backward };
        try execution.project();
        const module = try self.compute.encoderMultimodalModule();
        const ctx = self.compute.embeddingGemma2TrainingContext();
        const final_hidden = try execution.load(schedule.count);
        try module.launchMeanL2Vjp(ctx, backward.g[0], d_embedding_f32, forward.projected, forward.mask, input.batch, input.sequence, 768);
        try projection.backward(self.compute, self.adapters, embedding_projection_adapter_index, arch.WeightNames.output_projection, forward.final_norm, forward.low_rank, backward.g[0], rows, 512, 768, self.training_plan.alpha, backward.projectionBuffers(1, 2, 3, 4, 5, forward.workspace));
        try module.launchTrainingRmsNormInputVjp(ctx, backward.g[0], backward.g[1], final_hidden, try self.compute.embeddingGemma2Bf16Weight(arch.WeightNames.final_norm), @intCast(rows), 512, self.config.rms_norm_eps);
        try schedule.backward(&execution);
        try self.compute.synchronizeEmbeddingGemma2Training();
        if (control) |value| try value.check();
    }

    pub fn deinit(self: *Encoder) void {
        self.compute.synchronizeEmbeddingGemma2Training() catch {};
        self.blas_storage.deinit(self.compute);
        self.backward_storage.deinit(self.compute);
        self.forward_storage.deinit(self.compute);
        self.tape_storage.deinit(self.compute);
        self.* = undefined;
    }

    fn checkInput(self: *const Encoder, input: PaddedInput, control: ?InferenceExecutionControl) !void {
        try input.validate(self.training_plan, self.config.vocab_size);
        if (control) |value| try value.check();
        _ = try planning.plan(self.config, self.training_plan, input.batch, input.sequence, self.limits);
    }
};

const schedule = tape_mod.schedule;

// Typed device lowering for the graph's checkpointed chain. Only device
// views cross layer boundaries. The immutable input also feeds skip paths.
const LayerExecutor = struct {
    encoder: *Encoder,
    scratch: *ForwardScratch,
    tape: *tape_mod.ResidentTape,
    control: ?InferenceExecutionControl,
    backward: ?*BackwardScratch = null,

    pub fn rewind(self: *LayerExecutor, start: u32) !tape_mod.SegmentView {
        if (self.control) |value| try value.check();
        return self.tape.rewind(start);
    }

    pub fn load(self: *LayerExecutor, boundary: u32) !DeviceBuffer {
        return (try self.tape.layerCheckpoint(boundary)).buffer;
    }

    pub fn save(self: *LayerExecutor, boundary: u32, value: DeviceBuffer) !void {
        const dest = try self.load(boundary);
        try dest.copyFromDevice(self.encoder.compute.embeddingGemma2TrainingContext(), value, dest.len);
    }

    pub fn forward(self: *LayerExecutor, view: *tape_mod.SegmentView, relative: u32, layer: u32, input: DeviceBuffer) !DeviceBuffer {
        try forwardLayer(self.encoder, self.scratch, view, relative, layer, input, try self.load(0));
        return (try view.slot(relative, .layer_output_after_scalar)).buffer;
    }

    pub fn vjp(self: *LayerExecutor, view: *tape_mod.SegmentView, relative: u32, layer: u32) !void {
        const grad = self.backward orelse return error.MissingBackwardScratch;
        try backwardLayer(self.encoder, self.scratch, grad, view, relative, layer, try self.load(0), grad.g[0]);
    }

    fn project(self: *LayerExecutor) !void {
        try schedule.forward(self);
        const final_hidden = (try self.tape.layerCheckpoint(schedule.count)).buffer;
        const module = try self.encoder.compute.encoderMultimodalModule();
        const ctx = self.encoder.compute.embeddingGemma2TrainingContext();
        try module.launchTrainingRmsNorm(ctx, self.scratch.final_norm, final_hidden, try self.encoder.compute.embeddingGemma2Bf16Weight(arch.WeightNames.final_norm), @intCast(self.scratch.rows), 512, self.encoder.config.rms_norm_eps);
        try projection.forward(self.encoder.compute, self.encoder.adapters, embedding_projection_adapter_index, arch.WeightNames.output_projection, self.scratch.final_norm, self.scratch.rows, 512, 768, self.encoder.training_plan.alpha, .{
            .output_bf16 = self.scratch.projected,
            .low_rank_bf16 = self.scratch.low_rank,
            .delta_bf16 = self.scratch.delta,
            .workspace = self.scratch.workspace,
        });
    }
};

const BackwardScratch = struct {
    g: [10]DeviceBuffer,
    score: DeviceBuffer,

    fn init(encoder: *Encoder, rows: usize, batch: u32, sequence: u32) !BackwardScratch {
        const stride = try checkedBytes(rows, 2048, @sizeOf(f32));
        const score = try checkedBytes(try checkedMul(try checkedMul(batch, 4), sequence), sequence, @sizeOf(f32));
        const Slot = enum { planes, score };
        const plan = try buffer_mod.WorkspaceLayout(Slot).init(.init(.{ .planes = try checkedMul(10, stride), .score = score }));
        const storage = try encoder.backward_storage.acquire(encoder.compute, plan.bytes);
        const views = try plan.bindNamed(storage);
        var g: [10]DeviceBuffer = undefined;
        for (&g, 0..) |*plane, i| plane.* = try views.get(.planes).borrowRange(i * stride, stride);
        return .{ .g = g, .score = views.get(.score) };
    }
    fn projectionBuffers(self: *BackwardScratch, dx: usize, scaled: usize, dy_bf16: usize, input: usize, low_rank: usize, workspace: DeviceBuffer) projection.BackwardBuffers {
        return .{ .dx_f32 = self.g[dx], .dy_scaled_f32 = self.g[scaled], .dy_bf16 = bf16View(self.g[dy_bf16]), .input_f32 = self.g[input], .low_rank_f32 = self.g[low_rank], .workspace = workspace };
    }
};

fn backwardLayer(encoder: *Encoder, forward: *ForwardScratch, backward: *BackwardScratch, segment: *tape_mod.SegmentView, relative: u32, layer: u32, immutable: DeviceBuffer, dout: DeviceBuffer) !void {
    const rows = forward.rows;
    const count: u32 = @intCast(rows * 512);
    const geometry = try training.officialLayerGeometry(layer);
    const qw: usize = geometry.queryWidth();
    const kvw: usize = geometry.kvWidth();
    const module = try encoder.compute.encoderMultimodalModule();
    const ctx = encoder.compute.embeddingGemma2TrainingContext();
    var name: [256]u8 = undefined;
    const layer_input = (try segment.slot(relative, .layer_input)).buffer;
    const normed = (try segment.slot(relative, .attention_norm_input)).buffer;
    const ffn_input = (try segment.slot(relative, .ffn_norm_input)).buffer;
    const ffn_branch = (try segment.slot(relative, .ffn_residual)).buffer;
    const ple_activation = (try segment.slot(relative, .ple_gate_post_activation)).buffer;
    const shape = attention.Shape{ .batch = forward.batch, .sequence = forward.sequence, .kv_heads = geometry.kv_heads, .head_dim = geometry.head_dim, .local_radius = if (geometry.kind == .sliding_attention) 512 else 0 };
    // The workspace fixes the temporary views of each fused VJP.
    // Different projection visits write disjoint parameter gradients.
    for (encoder.backward_plan.steps()) |step| switch (step.op) {
        .layer_scale_vjp => {
            const scalar = try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "layer_scalar"));
            try module.launchScaleDeviceF32Bf16(ctx, backward.g[1], dout, scalar, count);
        },
        .conditioned_residual_vjp => {
            // Reconstruct the frozen PLE tail, then propagate its branch and residual.
            try module.launchTrainingRmsNorm(ctx, forward.a, ffn_branch, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "post_feedforward_layernorm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
            try module.launchResidual(ctx, forward.b, ffn_input, forward.a, null, count, 1, 0);
            const ple_all = try encoder.compute.embeddingGemma2Bf16Weight(arch.WeightNames.ple_projection);
            const ple_weight = DeviceBuffer{ .ptr = ple_all.ptr + @as(usize, layer) * 512 * 512 * 2, .len = 512 * 512 * 2 };
            try projection.baseForward(encoder.compute, ple_weight, immutable, forward.a, forward.workspace, rows, 512, 512);
            try module.launchScale(ctx, forward.a, forward.a, count, 1.0 / @sqrt(@as(f32, 512)));
            try module.launchTrainingRmsNorm(ctx, forward.c, forward.a, try encoder.compute.embeddingGemma2Bf16Weight(arch.WeightNames.ple_norm), @intCast(rows), 512, encoder.config.rms_norm_eps);
            const ple_gate_weight = try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "ple_block.per_layer_input_gate.weight"));
            try projection.baseForward(encoder.compute, ple_gate_weight, forward.b, forward.a, forward.workspace, rows, 512, 512);
            const ple_proj_weight = try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "ple_block.per_layer_projection.weight"));
            try projection.baseForward(encoder.compute, ple_proj_weight, ple_activation, forward.d, forward.workspace, rows, 512, 512);
            try module.launchResidualVjp(ctx, backward.g[2], backward.g[3], backward.g[1], null, count, 1, 0);
            try module.launchTrainingRmsNormInputVjp(ctx, backward.g[4], backward.g[3], forward.d, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "ple_block.post_per_layer_input_norm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
            try projection.baseInputVjp(encoder.compute, ple_proj_weight, backward.g[4], backward.g[5], bf16View(backward.g[6]), forward.workspace, rows, 512, 512);
            try module.launchGeluMulVjp(ctx, backward.g[6], backward.g[7], backward.g[5], forward.a, forward.c, count);
            try projection.baseInputVjp(encoder.compute, ple_gate_weight, backward.g[6], backward.g[8], bf16View(backward.g[9]), forward.workspace, rows, 512, 512);
            try module.launchAccumulateBf16BoundaryF32(ctx, backward.g[2], backward.g[8], count);
        },
        .adapter_down_vjp => {
            // FFN residual, trained down/gate/up projections, and input norm.
            try module.launchResidualVjp(ctx, backward.g[3], backward.g[4], backward.g[2], null, count, 1, 0);
            try module.launchTrainingRmsNormInputVjp(ctx, backward.g[5], backward.g[4], ffn_branch, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "post_feedforward_layernorm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
            try module.launchTrainingRmsNorm(ctx, forward.a, ffn_input, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "pre_feedforward_layernorm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
            try loraBackward(encoder, forward, backward, layer, .down_proj, (try segment.slot(relative, .gate_post_activation)).buffer, backward.g[5], rows, 2048, 512, 6, .{ 4, 7, 8, 2 }, &name);
        },
        .gelu_product_vjp => {
            try module.launchGeluMulVjp(ctx, backward.g[4], backward.g[5], backward.g[6], (try segment.slot(relative, .gate_pre_activation)).buffer, (try segment.slot(relative, .up_projection)).buffer, @intCast(rows * 2048));
        },
        .adapter_projection_vjp => switch (step.args[2]) {
            .gate_weight => try loraBackward(encoder, forward, backward, layer, .gate_proj, forward.a, backward.g[4], rows, 512, 2048, 6, .{ 7, 8, 9, 2 }, &name),
            .up_weight => try loraBackward(encoder, forward, backward, layer, .up_proj, forward.a, backward.g[5], rows, 512, 2048, 7, .{ 8, 9, 2, 4 }, &name),
            .o_weight => try loraBackward(encoder, forward, backward, layer, .o_proj, (try segment.slot(relative, .attention_context)).buffer, backward.g[6], rows, qw, 512, 7, .{ 3, 9, 1, 2 }, &name),
            .q_weight => try loraBackward(encoder, forward, backward, layer, .q_proj, normed, backward.g[3], rows, 512, qw, 6, .{ 1, 2, 7, 9 }, &name),
            .k_weight => try loraBackward(encoder, forward, backward, layer, .k_proj, normed, backward.g[4], rows, 512, kvw, 7, .{ 1, 2, 9, 3 }, &name),
            .v_weight => try loraBackward(encoder, forward, backward, layer, .v_proj, normed, backward.g[5], rows, 512, kvw, 9, .{ 1, 2, 3, 4 }, &name),
            else => unreachable,
        },
        .rounded_sum => try module.launchAccumulateBf16BoundaryF32(ctx, backward.g[sumSlot(step.args[0])], backward.g[sumSlot(step.args[1])], count),
        .pre_norm_add_vjp => switch (step.dst) {
            .mlp => {
                try module.launchTrainingRmsNormInputVjp(ctx, backward.g[7], backward.g[6], ffn_input, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "pre_feedforward_layernorm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
                try module.launchAccumulateBf16BoundaryF32(ctx, backward.g[3], backward.g[7], count);
            },
            .dx => {
                try module.launchTrainingRmsNormInputVjp(ctx, backward.g[7], backward.g[6], layer_input, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "input_layernorm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
                try module.launchAccumulateBf16BoundaryF32(ctx, backward.g[8], backward.g[7], count);
                if (dout.ptr != backward.g[8].ptr) try dout.copyFromDevice(ctx, backward.g[8], try checkedBytes(rows, 512, @sizeOf(f32)));
            },
            else => unreachable,
        },
        .post_norm_add_vjp => {
            // Attention residual and output projection.
            const attention_branch = (try segment.slot(relative, .attention_residual)).buffer;
            try module.launchResidualVjp(ctx, backward.g[8], backward.g[5], backward.g[3], null, count, 1, 0);
            try module.launchTrainingRmsNormInputVjp(ctx, backward.g[6], backward.g[5], attention_branch, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "post_attention_layernorm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
        },
        .masked_attention_vjp => {
            try attention.backward(&encoder.attention_backward, encoder.compute, (try segment.slot(relative, .q_post_rope)).buffer, (try segment.slot(relative, .k_post_rope)).buffer, (try segment.slot(relative, .v_post_norm)).buffer, (try segment.slot(relative, .attention_probabilities)).buffer, backward.g[7], shape, .{ .packed_scores_bf16 = forward.packed_scores, .dcontext_packed_f32 = forward.context_packed, .dprobabilities_f32 = forward.scores, .dscores_f32 = backward.score, .dq_packed_f32 = backward.g[1], .dq_f32 = backward.g[4], .dk_f32 = backward.g[5], .dv_f32 = backward.g[6], .workspace = forward.workspace });
        },
        .normalized_heads_vjp => {
            const layer_config = try encoder.config.layer(layer);
            try module.launchTrainingRopeVjp(ctx, backward.g[1], backward.g[2], backward.g[4], backward.g[5], forward.mask, .{ .batch = shape.batch, .seq = shape.sequence, .q_heads = 4, .kv_heads = shape.kv_heads, .head_dim = shape.head_dim, .local_radius = shape.local_radius }, layer_config.rope_theta, 1);
            try module.launchTrainingRmsNormInputVjp(ctx, backward.g[3], backward.g[1], (try segment.slot(relative, .q_pre_norm)).buffer, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "self_attn.q_norm.weight")), @intCast(rows * 4), geometry.head_dim, encoder.config.rms_norm_eps);
            try module.launchTrainingRmsNormInputVjp(ctx, backward.g[4], backward.g[2], (try segment.slot(relative, .k_pre_norm)).buffer, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "self_attn.k_norm.weight")), @intCast(rows * geometry.kv_heads), geometry.head_dim, encoder.config.rms_norm_eps);
            try loraForward(encoder, forward, layer, .v_proj, normed, forward.d, rows, 512, kvw, &name);
            try module.launchTrainingRmsNormInputVjp(ctx, backward.g[5], backward.g[6], forward.d, null, @intCast(rows * geometry.kv_heads), geometry.head_dim, encoder.config.rms_norm_eps);
        },

        else => unreachable,
    };
}

// An in-place BF16-boundary sum inherits its first operand's slot.
fn sumSlot(value: regions.Encoder) usize {
    return switch (value) {
        .gate_input, .dq => 6,
        .up_input, .dk, .kv => 7,
        .dv => 9,
        else => unreachable,
    };
}

const ProjectionTemps = [4]usize;

fn loraBackward(encoder: *Encoder, forward: *ForwardScratch, backward: *BackwardScratch, layer: u32, target: training.Target, input: DeviceBuffer, dy: DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize, dx: usize, temps: ProjectionTemps, name_buffer: []u8) !void {
    const specs = try training.projectionSpecs(layer);
    const spec = specs[@backingInt(target)];
    const name = try spec.name(name_buffer, layer);
    const index = try layerAdapterIndex(layer, target);
    try projection.replayRank(encoder.compute, encoder.adapters, index, input, forward.low_rank, forward.workspace, rows, in_dim);
    try projection.backward(encoder.compute, encoder.adapters, index, name, input, forward.low_rank, dy, rows, in_dim, out_dim, encoder.training_plan.alpha, backward.projectionBuffers(dx, temps[0], temps[1], temps[2], temps[3], forward.workspace));
}

fn bf16View(buffer: DeviceBuffer) DeviceBuffer {
    return .{ .ptr = buffer.ptr, .len = buffer.len };
}

const ForwardScratch = struct {
    batch: u32,
    sequence: u32,
    rows: usize,
    mask: DeviceBuffer,
    ids: DeviceBuffer,
    workspace: DeviceBuffer,
    low_rank: DeviceBuffer,
    delta: DeviceBuffer,
    a: DeviceBuffer,
    b: DeviceBuffer,
    c: DeviceBuffer,
    d: DeviceBuffer,
    packed_scores: DeviceBuffer,
    scores: DeviceBuffer,
    context_packed: DeviceBuffer,
    final_norm: DeviceBuffer,
    projected: DeviceBuffer,

    fn init(encoder: *Encoder, rows: usize, batch: u32, sequence: u32) !ForwardScratch {
        const Slot = enum { a, b, c, d, delta, packed_scores, context_packed, scores, mask, low_rank };
        const wide = try checkedBytes(rows, 2048, @sizeOf(u16));
        const packed_bytes = try checkedBytes(rows, 2048, @sizeOf(f32));
        const score_rows = try checkedMul(try checkedMul(batch, 4), sequence);
        const plan = try buffer_mod.WorkspaceLayout(Slot).init(.init(.{
            .a = wide,
            .b = wide,
            .c = wide,
            .d = wide,
            .delta = wide,
            .packed_scores = try checkedBytes(score_rows, sequence, @sizeOf(u16)),
            .context_packed = packed_bytes,
            .scores = try checkedBytes(score_rows, sequence, @sizeOf(f32)),
            .mask = try checkedBytes(rows, 1, @sizeOf(i64)),
            .low_rank = try checkedBytes(rows, encoder.training_plan.rank, @sizeOf(u16)),
        }));
        const storage = try encoder.forward_storage.acquire(encoder.compute, plan.bytes);
        const views = try plan.bindNamed(storage);
        const workspace = try encoder.blas_storage.acquire(encoder.compute, 32 * 1024 * 1024);
        // Lookup precedes every layer. The output projection and its VJP
        // finish before any layer replay. Both can borrow layer scratch.
        return .{
            .batch = batch,
            .sequence = sequence,
            .rows = rows,
            .a = views.get(.a),
            .b = views.get(.b),
            .c = views.get(.c),
            .d = views.get(.d),
            .mask = views.get(.mask),
            .workspace = workspace,
            .low_rank = views.get(.low_rank),
            .delta = views.get(.delta),
            .packed_scores = views.get(.packed_scores),
            .context_packed = views.get(.context_packed),
            .scores = views.get(.scores),
            .ids = try views.get(.a).borrowRange(0, views.get(.mask).len),
            .final_norm = try views.get(.a).borrowRange(0, try checkedBytes(rows, 512, @sizeOf(u16))),
            .projected = try views.get(.b).borrowRange(0, try checkedBytes(rows, 768, @sizeOf(u16))),
        };
    }
    fn uploadInput(self: *ForwardScratch, encoder: *Encoder, input: PaddedInput, checkpoint: tape_mod.TypedView) !void {
        const ctx = encoder.compute.embeddingGemma2TrainingContext();
        try self.mask.copyFromHost(ctx, std.mem.sliceAsBytes(input.attention_mask));
        try self.ids.copyFromHost(ctx, std.mem.sliceAsBytes(input.token_ids));
        const module = try encoder.compute.encoderMultimodalModule();
        try module.launchLookup(ctx, checkpoint.buffer, try encoder.compute.embeddingGemma2Bf16Weight(arch.WeightNames.token_embedding), self.ids, @intCast(input.token_ids.len), encoder.config.vocab_size, 512, 22.625);
    }
};

fn forwardLayer(encoder: *Encoder, scratch: *ForwardScratch, segment: *tape_mod.SegmentView, relative: u32, layer: u32, input: DeviceBuffer, immutable: DeviceBuffer) !void {
    const rows = scratch.rows;
    const geometry = try training.officialLayerGeometry(layer);
    const query_width: usize = geometry.queryWidth();
    const kv_width: usize = geometry.kvWidth();
    const module = try encoder.compute.encoderMultimodalModule();
    const ctx = encoder.compute.embeddingGemma2TrainingContext();
    const layer_input = (try segment.slot(relative, .layer_input)).buffer;
    if (layer_input.ptr != input.ptr or layer_input.len != input.len) return error.InvalidEmbeddingGemma2TapeView;
    const normed = (try segment.slot(relative, .attention_norm_input)).buffer;
    var name: [256]u8 = undefined;
    const q_pre = (try segment.slot(relative, .q_pre_norm)).buffer;
    const k_pre = (try segment.slot(relative, .k_pre_norm)).buffer;
    const q_rot = (try segment.slot(relative, .q_post_rope)).buffer;
    const k_rot = (try segment.slot(relative, .k_post_rope)).buffer;
    const v_norm = (try segment.slot(relative, .v_post_norm)).buffer;
    const shape = attention.Shape{ .batch = scratch.batch, .sequence = scratch.sequence, .kv_heads = geometry.kv_heads, .head_dim = geometry.head_dim, .local_radius = if (geometry.kind == .sliding_attention) 512 else 0 };
    const layer_config = try encoder.config.layer(layer);
    const probabilities = (try segment.slot(relative, .attention_probabilities)).buffer;
    const context = (try segment.slot(relative, .attention_context)).buffer;
    const attention_branch = (try segment.slot(relative, .attention_residual)).buffer;
    const ffn_input = (try segment.slot(relative, .ffn_norm_input)).buffer;
    const gate = (try segment.slot(relative, .gate_pre_activation)).buffer;
    const up = (try segment.slot(relative, .up_projection)).buffer;
    const activated = (try segment.slot(relative, .gate_post_activation)).buffer;
    const ffn_branch = (try segment.slot(relative, .ffn_residual)).buffer;
    const output = (try segment.slot(relative, .layer_output_after_scalar)).buffer;
    // Tape slots and ephemeral scratch are bindings of the optimized
    // program. Only the layer entry and exit cross a checkpoint boundary.
    var reg = std.EnumArray(regions.Encoder, DeviceBuffer).initFill(.{});
    reg.set(.x, layer_input);
    reg.set(.normed, normed);
    reg.set(.q, q_pre);
    reg.set(.k, k_pre);
    reg.set(.v, scratch.a);
    reg.set(.context, context);
    reg.set(.projected, attention_branch);
    reg.set(.mixed, ffn_input);
    reg.set(.hidden, scratch.a);
    reg.set(.gate, gate);
    reg.set(.up, up);
    reg.set(.active, activated);
    reg.set(.down, ffn_branch);
    reg.set(.branch, scratch.b);
    reg.set(.conditioned, output);
    reg.set(.output, output);
    for (encoder.forward_plan.steps()) |step| {
        const dst = reg.get(step.dst);
        const src = reg.get(step.args[0]);
        switch (step.op) {
            .rms => {
                const key: []const u8 = if (step.dst == .normed) "input_layernorm.weight" else "pre_feedforward_layernorm.weight";
                try module.launchTrainingRmsNorm(ctx, dst, src, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, key)), @intCast(rows), 512, encoder.config.rms_norm_eps);
            },
            .adapter_projection => {
                const target: training.Target, const inner: usize, const outer: usize = switch (step.args[1]) {
                    .q_weight => .{ .q_proj, 512, query_width },
                    .k_weight => .{ .k_proj, 512, kv_width },
                    .v_weight => .{ .v_proj, 512, kv_width },
                    .o_weight => .{ .o_proj, query_width, 512 },
                    .gate_weight => .{ .gate_proj, 512, 2048 },
                    .up_weight => .{ .up_proj, 512, 2048 },
                    .down_weight => .{ .down_proj, 2048, 512 },
                    else => unreachable,
                };
                try loraForward(encoder, scratch, layer, target, src, dst, rows, inner, outer, &name);
            },
            .post_norm_add => {
                const key: []const u8 = if (step.dst == .mixed) "post_attention_layernorm.weight" else "post_feedforward_layernorm.weight";
                try module.launchTrainingRmsNorm(ctx, scratch.a, reg.get(step.args[1]), try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, key)), @intCast(rows), 512, encoder.config.rms_norm_eps);
                try module.launchResidual(ctx, dst, src, scratch.a, null, @intCast(rows * 512), 1, 0);
            },
            .gelu_product => try module.launchGeluMul(ctx, dst, src, reg.get(step.args[1]), @intCast(rows * 2048)),
            .normalized_heads => {
                try module.launchTrainingRmsNorm(ctx, q_rot, q_pre, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "self_attn.q_norm.weight")), @intCast(rows * 4), geometry.head_dim, encoder.config.rms_norm_eps);
                try module.launchTrainingRmsNorm(ctx, k_rot, k_pre, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "self_attn.k_norm.weight")), @intCast(rows * geometry.kv_heads), geometry.head_dim, encoder.config.rms_norm_eps);
                try module.launchTrainingRmsNorm(ctx, v_norm, scratch.a, null, @intCast(rows * geometry.kv_heads), geometry.head_dim, encoder.config.rms_norm_eps);
            },
            .masked_attention => {
                try module.launchTrainingRope(ctx, q_rot, k_rot, scratch.mask, .{ .batch = shape.batch, .seq = shape.sequence, .q_heads = 4, .kv_heads = shape.kv_heads, .head_dim = shape.head_dim, .local_radius = shape.local_radius }, layer_config.rope_theta, 1);
                try attention.forward(&encoder.attention_forward, encoder.compute, q_rot, k_rot, v_norm, scratch.mask, shape, .{ .packed_scores_bf16 = scratch.packed_scores, .scores_f32 = scratch.scores, .probabilities_f32 = probabilities, .context_packed_f32 = scratch.context_packed, .context_bf16 = context, .workspace = scratch.workspace });
            },
            .conditioned_residual => {
                const ple_all = try encoder.compute.embeddingGemma2Bf16Weight(arch.WeightNames.ple_projection);
                const ple_weight = DeviceBuffer{ .ptr = ple_all.ptr + @as(usize, layer) * 512 * 512 * 2, .len = 512 * 512 * 2 };
                try projection.baseForward(encoder.compute, ple_weight, immutable, scratch.a, scratch.workspace, rows, 512, 512);
                try module.launchScale(ctx, scratch.a, scratch.a, @intCast(rows * 512), 1.0 / @sqrt(@as(f32, 512)));
                try module.launchTrainingRmsNorm(ctx, scratch.c, scratch.a, try encoder.compute.embeddingGemma2Bf16Weight(arch.WeightNames.ple_norm), @intCast(rows), 512, encoder.config.rms_norm_eps);
                try projection.baseForward(encoder.compute, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "ple_block.per_layer_input_gate.weight")), scratch.b, scratch.a, scratch.workspace, rows, 512, 512);
                const ple_activation = (try segment.slot(relative, .ple_gate_post_activation)).buffer;
                try module.launchGeluPle(ctx, ple_activation, scratch.a, scratch.c, @intCast(rows * 512));
                try projection.baseForward(encoder.compute, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "ple_block.per_layer_projection.weight")), ple_activation, scratch.a, scratch.workspace, rows, 512, 512);
                try module.launchTrainingRmsNorm(ctx, scratch.c, scratch.a, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "ple_block.post_per_layer_input_norm.weight")), @intCast(rows), 512, encoder.config.rms_norm_eps);
                try module.launchResidual(ctx, output, scratch.b, scratch.c, null, @intCast(rows * 512), 1, 0);
            },
            .layer_scale => {
                try module.launchScaleDevice(ctx, output, output, try encoder.compute.embeddingGemma2Bf16Weight(try arch.layerWeightName(&name, layer, "layer_scalar")), @intCast(rows * 512));
            },
            else => unreachable,
        }
    }
}

fn loraForward(encoder: *Encoder, scratch: *ForwardScratch, layer: u32, target: training.Target, input: DeviceBuffer, output: DeviceBuffer, rows: usize, input_dim: usize, output_dim: usize, name_buffer: []u8) !void {
    const specs = try training.projectionSpecs(layer);
    const spec = specs[@backingInt(target)];
    const name = try spec.name(name_buffer, layer);
    try projection.forward(encoder.compute, encoder.adapters, try layerAdapterIndex(layer, target), name, input, rows, input_dim, output_dim, encoder.training_plan.alpha, .{ .output_bf16 = output, .low_rank_bf16 = scratch.low_rank, .delta_bf16 = scratch.delta, .workspace = scratch.workspace });
}

fn checkedMul(a: anytype, b: anytype) !usize {
    return std.math.mul(usize, @intCast(a), @intCast(b)) catch error.EmbeddingGemma2EncoderOverflow;
}
fn checkedBytes(rows: anytype, width: anytype, size: usize) !usize {
    return checkedMul(try checkedMul(rows, width), size);
}

pub fn layerAdapterIndex(layer: u32, target: training.Target) !usize {
    if (layer >= 24 or target == .embedding_projection) return error.InvalidEmbeddingGemma2AdapterIndex;
    const offset: usize = switch (target) {
        .q_proj => 0,
        .k_proj => 1,
        .v_proj => 2,
        .o_proj => 3,
        .gate_proj => 4,
        .up_proj => 5,
        .down_proj => 6,
        .embedding_projection => unreachable,
    };
    return @as(usize, layer) * 7 + offset;
}

pub const embedding_projection_adapter_index: usize = 24 * 7;

test "EmbeddingGemma2 resident encoder validates padded batches" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const plan = training.TrainingPlan{};
    const valid = PaddedInput{
        .token_ids = &.{ 2, 9, 1, 0, 2, 8, 1, 0 },
        .attention_mask = &.{ 1, 1, 1, 0, 1, 1, 1, 0 },
        .batch = 2,
        .sequence = 4,
    };
    try valid.validate(plan, 32);
    var bad = valid;
    bad.attention_mask = &.{ 1, 0, 1, 0, 1, 1, 1, 0 };
    try std.testing.expectError(error.InvalidEmbeddingGemma2EncoderInput, bad.validate(plan, 32));
    bad = valid;
    bad.token_ids = &.{ 2, 33, 1, 0, 2, 8, 1, 0 };
    try std.testing.expectError(error.InvalidEmbeddingGemma2EncoderInput, bad.validate(plan, 32));
}

test "EmbeddingGemma2 resident encoder adapter ordering is exact" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try std.testing.expectEqual(@as(usize, 0), try layerAdapterIndex(0, .q_proj));
    try std.testing.expectEqual(@as(usize, 6), try layerAdapterIndex(0, .down_proj));
    try std.testing.expectEqual(@as(usize, 167), try layerAdapterIndex(23, .down_proj));
    try std.testing.expectEqual(@as(usize, 168), embedding_projection_adapter_index);
    try std.testing.expectError(error.InvalidEmbeddingGemma2AdapterIndex, layerAdapterIndex(24, .q_proj));
}

pub fn compileProbe() !void {
    // This branch is runtime-false but intentionally not comptime-known: Zig
    // must analyze the complete resident path without requiring a CUDA device.
    if (platform.env.getenvBoolDefault("ANTFLY_TEST_INSTANTIATE_EG2_ENCODER", false)) {
        var encoder: Encoder = undefined;
        var output = try encoder.encode(undefined, null);
        try encoder.replayBackward(undefined, undefined, null);
        encoder.releaseOutput(&output);
        encoder.deinit();
    }
}

test "EmbeddingGemma2 resident encoder public methods remain fully instantiated" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try compileProbe();
}

const built_architectures = @import("../architectures/built.zig");
