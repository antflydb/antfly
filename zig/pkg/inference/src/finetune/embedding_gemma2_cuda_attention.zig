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

//! Exact bounded resident attention forward/VJP for EG2 training (S <= 512).

const std = @import("std");
const training = @import("ml").graph.training;
const regions = training.regions;
const Program = regions.Program(regions.PackedHeads);
const Registers = std.EnumArray(regions.PackedHeads, DeviceBuffer);
const cuda_compute = @import("../ops/cuda/cuda_compute.zig");
const buffer_mod = @import("../ops/cuda/buffer.zig");
const module_mod = @import("../ops/cuda/encoder_multimodal.zig");

const CudaCompute = cuda_compute.CudaCompute;
const DeviceBuffer = buffer_mod.DeviceBuffer;

pub const Shape = struct {
    batch: u32,
    sequence: u32,
    query_heads: u32 = 4,
    kv_heads: u32,
    head_dim: u32,
    local_radius: u32,

    pub fn validate(self: Shape) !void {
        if (self.batch == 0 or self.batch > 2 or self.sequence == 0 or self.sequence > 512 or self.query_heads != 4 or
            !((self.kv_heads == 1 and self.head_dim == 512 and self.local_radius == 0) or
                (self.kv_heads == 2 and self.head_dim == 256 and self.local_radius == 512))) return error.InvalidEmbeddingGemma2TrainingAttention;
    }
};

pub const ForwardBuffers = struct {
    packed_scores_bf16: DeviceBuffer,
    scores_f32: DeviceBuffer,
    probabilities_f32: DeviceBuffer,
    context_packed_f32: DeviceBuffer,
    context_bf16: DeviceBuffer,
    workspace: DeviceBuffer,
};

/// Q occupies the output until QK finishes. K and V share the context
/// arena, and the PV contraction overwrites the dead packed K.
pub fn forward(plan: *const Program, compute: *CudaCompute, q: DeviceBuffer, k: DeviceBuffer, v: DeviceBuffer, mask: DeviceBuffer, shape: Shape, buffers: ForwardBuffers) !void {
    try shape.validate();
    try validateForward(q, k, v, mask, shape, buffers);
    const bytes = try mul(try tensorElements(shape.batch, shape.sequence, shape.query_heads, shape.head_dim), @sizeOf(u16));
    const packed_k = try buffers.context_packed_f32.borrowRange(0, bytes);
    const reg = Registers.initDefault(.{}, .{
        .raw_q = q,
        .raw_k = k,
        .raw_v = v,
        .mask = mask,
        .q = try buffers.context_bf16.borrowRange(0, bytes),
        .k = packed_k,
        .v = try buffers.context_packed_f32.borrowRange(bytes, bytes),
        .score = buffers.packed_scores_bf16,
        .wide_score = buffers.scores_f32,
        .probabilities = buffers.probabilities_f32,
        .p = buffers.packed_scores_bf16,
        .context = packed_k,
        .output = buffers.context_bf16,
    });
    try execute(plan, compute, shape, &reg, buffers.workspace);
    (try compute.encoderMultimodalModule()).noteAttentionLaunch();
}

pub const BackwardBuffers = struct {
    packed_scores_bf16: DeviceBuffer,
    dcontext_packed_f32: DeviceBuffer,
    dprobabilities_f32: DeviceBuffer,
    dscores_f32: DeviceBuffer,
    dq_packed_f32: DeviceBuffer,
    dq_f32: DeviceBuffer,
    dk_f32: DeviceBuffer,
    dv_f32: DeviceBuffer,
    workspace: DeviceBuffer,
};

pub fn backward(plan: *const Program, compute: *CudaCompute, q: DeviceBuffer, k: DeviceBuffer, v: DeviceBuffer, probabilities: DeviceBuffer, dcontext: DeviceBuffer, shape: Shape, buffers: BackwardBuffers) !void {
    try shape.validate();
    try validateBackward(q, k, v, probabilities, dcontext, shape, buffers);
    const bytes = try mul(try tensorElements(shape.batch, shape.sequence, shape.query_heads, shape.head_dim), @sizeOf(u16));
    const dc = try buffers.dcontext_packed_f32.borrowRange(0, bytes);
    const packed_q = try buffers.dq_packed_f32.borrowRange(0, bytes);
    // Repeated KV heads need the full query width before reduction.
    const grad = try buffers.dq_f32.borrowRange(0, bytes);
    const reg = Registers.initDefault(.{}, .{
        .raw_q = q,
        .raw_k = k,
        .raw_v = v,
        .dy = dcontext,
        .q = packed_q,
        .k = dc,
        .v = try buffers.dcontext_packed_f32.borrowRange(bytes, bytes),
        .dc = dc,
        .probabilities = probabilities,
        .p = buffers.packed_scores_bf16,
        .dp = buffers.packed_scores_bf16,
        .wide_dp = buffers.dprobabilities_f32,
        .wide_ds = buffers.dscores_f32,
        .ds = buffers.packed_scores_bf16,
        .dq = packed_q,
        .dk = grad,
        .dv = grad,
        .out_q = buffers.dq_f32,
        .out_k = buffers.dk_f32,
        .out_v = buffers.dv_f32,
    });
    try execute(plan, compute, shape, &reg, buffers.workspace);
}

/// The graph supplies both contraction operands and all rounding boundaries.
/// Keep the flattened batch * heads GEMMs for both attention topologies.
fn execute(plan: *const Program, compute: *CudaCompute, shape: Shape, reg: *const Registers, workspace: DeviceBuffer) !void {
    const module = try compute.encoderMultimodalModule();
    const ctx = compute.embeddingGemma2TrainingContext();
    const lt = try compute.embeddingGemma2TrainingCublasLt();
    const head = try mul(shape.sequence, shape.head_dim);
    const score = try mul(shape.sequence, shape.sequence);
    const scores = try count32(try scoreElements(shape));
    const batches = try mul(shape.batch, shape.query_heads);
    const geometry = training.Attention{ .rows = shape.sequence, .width = shape.head_dim };
    for (plan.steps()) |step| {
        const dst = reg.get(step.dst);
        const left = reg.get(step.args[0]);
        const right = reg.get(step.args[1]);
        const heads = if (step.args[1] == .kv_layout) shape.kv_heads else shape.query_heads;
        switch (step.op) {
            .pack_heads => try module.launchTrainingPackBhsdBf16(ctx, dst, left, shape.batch, shape.sequence, heads, shape.query_heads, shape.head_dim, step.args[0] == .dy),
            .unpack_heads => try module.launchTrainingUnpackBhsdBf16(ctx, dst, left, shape.batch, shape.sequence, shape.query_heads, heads, shape.head_dim, step.dst != .output),
            .widen_bf16 => try module.launchBf16ToF32(ctx, dst, left, scores),
            .narrow_bf16 => try module.launchF32ToBf16(ctx, dst, left, scores),
            .scaled_softmax => try module.launchTrainingSoftmax(ctx, dst, left, right, attentionShape(shape)),
            .scaled_softmax_vjp => try module.launchTrainingSoftmaxVjp(ctx, dst, left, right, attentionShape(shape)),
            .attention_context => try lt.matmulEmbeddingGemma2Attention(ctx, dst, left, right, workspace, shape.sequence, shape.head_dim, shape.sequence, shape.sequence, shape.head_dim, shape.head_dim, batches, score, head, head, false, false, false, 1.0),
            inline .attention_scores, .attention_dv, .attention_dp, .attention_dk, .attention_dq => |tag| {
                const op = geometry.product(switch (tag) {
                    .attention_scores => .score,
                    .attention_dv => .dv,
                    .attention_dp => .dp,
                    .attention_dk => .dk,
                    .attention_dq => .dq,
                    else => unreachable,
                });
                const square = tag == .attention_scores or tag == .attention_dp;
                try lt.matmulEmbeddingGemma2Attention(ctx, dst, left, right, workspace, op.m, op.n, op.k, if (op.transpose_left) op.m else op.k, if (op.transpose_right) op.k else op.n, op.n, batches, if (square) head else score, head, if (square) score else head, op.transpose_left, op.transpose_right, false, 1.0);
            },
            else => return error.InvalidTrainingGraph,
        }
    }
}

fn attentionShape(shape: Shape) module_mod.Attention {
    return .{ .batch = shape.batch, .seq = shape.sequence, .q_heads = shape.query_heads, .kv_heads = shape.kv_heads, .head_dim = shape.head_dim, .local_radius = shape.local_radius };
}
fn tensorElements(batch: anytype, sequence: anytype, heads: anytype, dim: anytype) !usize {
    return mul(mul(mul(batch, sequence) catch return error.InvalidEmbeddingGemma2TrainingAttention, heads) catch return error.InvalidEmbeddingGemma2TrainingAttention, dim);
}
fn scoreElements(shape: Shape) !usize {
    return mul(try mul(shape.batch, shape.query_heads), try mul(shape.sequence, shape.sequence));
}
fn count32(count: usize) !u32 {
    return std.math.cast(u32, count) orelse error.InvalidEmbeddingGemma2TrainingAttention;
}
fn mul(a: anytype, b: anytype) !usize {
    return std.math.mul(usize, @intCast(a), @intCast(b)) catch error.InvalidEmbeddingGemma2TrainingAttention;
}
fn require(buffer: DeviceBuffer, size: usize) !void {
    if (buffer.ptr == 0 or buffer.len < size) return error.InvalidEmbeddingGemma2TrainingAttention;
}
fn validateForward(q: DeviceBuffer, k: DeviceBuffer, v: DeviceBuffer, mask: DeviceBuffer, shape: Shape, buffers: ForwardBuffers) !void {
    const q_elements = try tensorElements(shape.batch, shape.sequence, shape.query_heads, shape.head_dim);
    const kv_elements = try tensorElements(shape.batch, shape.sequence, shape.kv_heads, shape.head_dim);
    const scores = try scoreElements(shape);
    try require(q, try mul(q_elements, @sizeOf(u16)));
    try require(k, try mul(kv_elements, @sizeOf(u16)));
    try require(v, try mul(kv_elements, @sizeOf(u16)));
    try require(mask, try mul(try mul(shape.batch, shape.sequence), @sizeOf(i64)));
    try require(buffers.context_packed_f32, try mul(q_elements, @sizeOf(f32)));
    try require(buffers.packed_scores_bf16, try mul(scores, @sizeOf(u16)));
    try require(buffers.scores_f32, try mul(scores, @sizeOf(f32)));
    try require(buffers.probabilities_f32, try mul(scores, @sizeOf(f32)));
    try require(buffers.context_bf16, try mul(q_elements, @sizeOf(u16)));
}
fn validateBackward(q: DeviceBuffer, k: DeviceBuffer, v: DeviceBuffer, probabilities: DeviceBuffer, dcontext: DeviceBuffer, shape: Shape, buffers: BackwardBuffers) !void {
    const q_elements = try tensorElements(shape.batch, shape.sequence, shape.query_heads, shape.head_dim);
    const kv_elements = try tensorElements(shape.batch, shape.sequence, shape.kv_heads, shape.head_dim);
    const scores = try scoreElements(shape);
    try require(q, try mul(q_elements, @sizeOf(u16)));
    try require(k, try mul(kv_elements, @sizeOf(u16)));
    try require(v, try mul(kv_elements, @sizeOf(u16)));
    try require(probabilities, try mul(scores, @sizeOf(f32)));
    try require(dcontext, try mul(q_elements, @sizeOf(f32)));
    for ([_]DeviceBuffer{ buffers.dcontext_packed_f32, buffers.dq_packed_f32, buffers.dq_f32 }) |buffer| try require(buffer, try mul(q_elements, @sizeOf(f32)));
    for ([_]DeviceBuffer{ buffers.dk_f32, buffers.dv_f32 }) |buffer| try require(buffer, try mul(kv_elements, @sizeOf(f32)));
    try require(buffers.packed_scores_bf16, try mul(scores, @sizeOf(u16)));
    for ([_]DeviceBuffer{ buffers.dprobabilities_f32, buffers.dscores_f32 }) |buffer| try require(buffer, try mul(scores, @sizeOf(f32)));
}

test "EmbeddingGemma2 training attention shape gates exact official topologies" {
    try built_architectures.skipUnless(.embedding_gemma2);
    try (Shape{ .batch = 2, .sequence = 512, .kv_heads = 2, .head_dim = 256, .local_radius = 512 }).validate();
    try (Shape{ .batch = 1, .sequence = 17, .kv_heads = 1, .head_dim = 512, .local_radius = 0 }).validate();
    try std.testing.expectError(error.InvalidEmbeddingGemma2TrainingAttention, (Shape{ .batch = 1, .sequence = 513, .kv_heads = 2, .head_dim = 256, .local_radius = 512 }).validate());
    try std.testing.expectError(error.InvalidEmbeddingGemma2TrainingAttention, (Shape{ .batch = 1, .sequence = 17, .kv_heads = 2, .head_dim = 512, .local_radius = 0 }).validate());
}

const built_architectures = @import("../architectures/built.zig");
