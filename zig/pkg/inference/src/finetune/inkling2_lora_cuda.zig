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

//! A native Inkling 2 SFT step over all stored attention projections and the
//! vocabulary head. Each stored factor has one optimizer state on CUDA.
const std = @import("std");
const decoder = @import("../architectures/inkling2_decoder_cuda.zig");
const graph = @import("../architectures/inkling2_training_cuda.zig");
const attention = @import("../architectures/inkling2_attention_weights.zig");
const checkpoint = @import("../architectures/inkling2_checkpoint.zig");
const frozen = @import("frozen_head_lora_cuda.zig");
const cuda = @import("../ops/cuda/buffer.zig");
const libraries = @import("../ops/cuda/libraries.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Buffer = cuda.DeviceBuffer;

pub const Arithmetic = enum { fast, reference };

const ReferenceSchedule = struct {
    f32_blas: libraries.Cublas,
    bf16_blas: libraries.Cublas,
    bf16_workspace: Buffer,
    scratch: Buffer = .{},

    fn init(ctx: *Context) !ReferenceSchedule {
        if (ctx.info.compute_major != 12 or ctx.info.compute_minor != 1) return error.UnsupportedInkling2TrainingArithmetic;
        var f32_blas = try libraries.Cublas.init(ctx.stream);
        errdefer f32_blas.deinit();
        var bf16_blas = try libraries.Cublas.init(ctx.stream);
        errdefer bf16_blas.deinit();
        try bf16_blas.requireBf16();
        return .{
            .f32_blas = f32_blas,
            .bf16_blas = bf16_blas,
            .bf16_workspace = try Buffer.alloc(ctx, try libraries.MatmulArithmetic.bf16_reduced.workspaceBytes(ctx.info.compute_major)),
        };
    }

    fn deinit(self: *ReferenceSchedule, ctx: *Context) void {
        self.bf16_blas.deinit();
        self.f32_blas.deinit();
        self.bf16_workspace.free(ctx);
        self.scratch.free(ctx);
    }

    fn bind(self: *ReferenceSchedule, model: *decoder.Decoder, tape: *graph.Tape) !void {
        const rows: usize = tape.rows;
        const width: usize = tape.width;
        const rank = model.text.loop_config.gate_rank;
        // Eight normalized sources, three grouped queries, and their scores
        // and weights dominate the other residual/controller scratch layouts.
        const bytes = @max(@max(rows * (11 * width + 48), rows * (6 * width + 16) + 4 * width), (rows + width) * rank) * @sizeOf(f32);
        if (self.scratch.len < bytes) {
            const replacement = try Buffer.alloc(model.ctx, bytes);
            self.scratch.free(model.ctx);
            self.scratch = replacement;
        }
        model.mix.training_schedule = .{ .blas = &self.f32_blas, .scratch = self.scratch };
        model.blas.training_classic_bf16 = .{ .blas = &self.bf16_blas, .arithmetic = .bf16_reduced, .workspace = self.bf16_workspace };
        model.attn.convolution.reference_arithmetic = true;
        model.attn.normalization.reference_arithmetic = true;
        tape.ffn.training_blas = &self.f32_blas;
        tape.attention_backward.tape.bf16_probability_context = true;
        tape.attention_backward.tape.tiled_bf16_probability_context = true;
    }

    fn unbind(model: *decoder.Decoder) void {
        model.mix.training_schedule = null;
        model.blas.training_classic_bf16 = null;
        model.attn.convolution.reference_arithmetic = false;
        model.attn.normalization.reference_arithmetic = false;
    }
};

pub const Step = struct {
    loss: f64,
    gradient_norm: f64,
    attention_gradient_norm: f64,
};

pub fn widths(text: checkpoint.TextConfig, kind: attention.Weight) [2]u32 {
    return if (kind == .out)
        .{ attention.projectionWidth(text, .q), text.hidden_size }
    else
        .{ text.hidden_size, attention.projectionWidth(text, kind) };
}

pub const Trainer = struct {
    allocator: std.mem.Allocator,
    model: *decoder.Decoder,
    head: *frozen.Trainer,
    parameters: frozen.Parameter,
    bindings: graph.Bindings,
    partial: Buffer,
    norm: Buffer,
    host: cuda.HostBuffer,
    tape: ?graph.Tape = null,
    reference: ?ReferenceSchedule = null,

    pub fn init(allocator: std.mem.Allocator, model: *decoder.Decoder, head: *frozen.Trainer, seed: u64) !Trainer {
        return initWithArithmetic(allocator, model, head, seed, .fast);
    }

    pub fn initWithArithmetic(allocator: std.mem.Allocator, model: *decoder.Decoder, head: *frozen.Trainer, seed: u64, arithmetic: Arithmetic) !Trainer {
        if (!model.training_graph or model.ctx != head.ctx or model.text.hidden_size != head.hidden) return error.InvalidInkling2TrainingState;
        const ctx = model.ctx;
        const rank = head.rank;
        const text = model.text;
        var count: usize = 0;
        for (attention.lora_projection_weights) |kind| {
            const shape = widths(text, kind);
            count = try std.math.add(usize, count, try std.math.mul(usize, rank, @as(usize, shape[0]) + shape[1]));
        }
        count = try std.math.mul(usize, count, checkpoint.layer_count);
        if (count > std.math.maxInt(u32)) return error.InvalidShape;
        const initial = try allocator.alloc(f32, count);
        defer allocator.free(initial);
        var random = std.Random.DefaultPrng.init(seed);
        var offset: usize = 0;
        for (0..checkpoint.layer_count) |_| for (attention.lora_projection_weights) |kind| {
            const shape = widths(text, kind);
            const n = @as(usize, rank) * shape[0];
            const m = @as(usize, rank) * shape[1];
            const limit = 1.0 / @sqrt(@as(f32, @floatFromInt(shape[0])));
            for (initial[offset..][0..n]) |*v| v.* = (2 * random.random().float(f32) - 1) * limit;
            @memset(initial[offset + n ..][0..m], 0);
            offset += n + m;
        };
        var params = try frozen.Parameter.init(allocator, ctx, count, initial);
        errdefer params.deinit(ctx);
        var bindings: graph.Bindings = undefined;
        offset = 0;
        for (&bindings) |*layer| for (layer, attention.lora_projection_weights) |*factor, kind| {
            const shape = widths(text, kind);
            const a = @as(usize, rank) * shape[0] * 4;
            const b = @as(usize, rank) * shape[1] * 4;
            factor.* = .{
                .a = try params.values.borrowRange(offset, a),
                .b = try params.values.borrowRange(offset + a, b),
                .gradients = .{
                    .a = try params.gradient.borrowRange(offset, a),
                    .b = try params.gradient.borrowRange(offset + a, b),
                },
            };
            offset += a + b;
        };
        var partial = try Buffer.alloc(ctx, ((count - 1) / 65536 + 1) * 4);
        errdefer partial.free(ctx);
        var norm = try Buffer.alloc(ctx, 4);
        errdefer norm.free(ctx);
        var reference: ?ReferenceSchedule = if (arithmetic == .reference) try ReferenceSchedule.init(ctx) else null;
        errdefer if (reference) |*active| active.deinit(ctx);
        return .{
            .allocator = allocator,
            .model = model,
            .head = head,
            .parameters = params,
            .bindings = bindings,
            .partial = partial,
            .norm = norm,
            .host = try cuda.HostBuffer.alloc(ctx, 4),
            .reference = reference,
        };
    }

    pub fn deinit(self: *Trainer) void {
        if (self.tape) |*tape| tape.deinit();
        const ctx = self.model.ctx;
        ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (self.reference) |*active| active.deinit(ctx);
        self.host.free(ctx);
        self.norm.free(ctx);
        self.partial.free(ctx);
        self.parameters.deinit(ctx);
    }

    fn forward(self: *Trainer, tokens: []const u32, targets: []const u32) !frozen.Batch {
        if (tokens.len < targets.len or targets.len == 0 or targets.len > self.head.max_rows or tokens.len > decoder.max_prefill_chunk_rows)
            return error.InvalidInkling2TrainingLength;
        const rows: u32 = @intCast(tokens.len);
        const model = self.model;
        const ctx = model.ctx;
        if (self.tape != null and self.tape.?.rows != rows) {
            self.tape.?.deinit();
            self.tape = null;
        }
        if (self.tape == null) self.tape = try graph.Tape.init(ctx, model.text, rows, self.head.rank, &self.bindings);
        const tape = &self.tape.?;
        if (self.reference) |*active| try active.bind(model, tape);
        var request: decoder.Request = undefined;
        try request.initWithPrefill(self.allocator, model, rows, rows);
        defer request.deinit() catch @panic("unable to release drained Inkling training request");
        request.use_native_prefill = rows >= decoder.native_prefill_min_rows;
        try request.appendTrainingGraph(tokens, tape);
        const width = tape.width;
        const bytes = @as(usize, width) * 2;
        const supervised = try tape.features.borrowRange((tokens.len - targets.len) * bytes, targets.len * bytes);
        return frozen.Batch.init(ctx, &tape.math, supervised, targets, width, self.head.vocab);
    }

    pub fn evaluate(self: *Trainer, tokens: []const u32, targets: []const u32) !f64 {
        defer if (self.reference != null) ReferenceSchedule.unbind(self.model);
        var batch = try self.forward(tokens, targets);
        defer batch.deinit(self.model.ctx);
        return self.head.evaluate(batch);
    }

    /// Materialize both the vocabulary and all tied attention gradients.
    pub fn backward(self: *Trainer, tokens: []const u32, targets: []const u32) !Step {
        return self.finishBackward(try self.localBackward(tokens, targets));
    }

    pub fn localBackward(self: *Trainer, tokens: []const u32, targets: []const u32) !f64 {
        const ctx = self.model.ctx;
        defer if (self.reference != null) ReferenceSchedule.unbind(self.model);
        var batch = try self.forward(tokens, targets);
        defer batch.deinit(ctx);
        const tape = &self.tape.?;
        const bytes = @as(usize, tape.width) * 4;
        const skip = tokens.len - targets.len;
        const grad = tape.get(.feature_grad);
        if (skip != 0) try tape.math.zeroF32(ctx, grad, @intCast(skip * tape.width));
        const loss = try self.head.seedTrainingGradient(batch, try grad.borrowRange(skip * bytes, targets.len * bytes));
        // The vocabulary head consumes an F32 view of a BF16 decoder output.
        // Its cotangent crosses the same BF16 boundary before decoder backward.
        if (self.reference != null) try tape.math.roundF32ThroughBf16(ctx, grad, grad, tape.values);
        try self.model.trainingGraphVjp(tape);
        return loss;
    }

    pub fn gradients(self: *Trainer) [3]Buffer {
        return .{ self.parameters.gradient, self.head.a.gradient, self.head.b.gradient };
    }

    pub fn finishBackward(self: *Trainer, loss: f64) !Step {
        const ctx = self.model.ctx;
        if (self.head.group) |group| try group.average(self.gradients());
        const math = &self.head.math;
        try math.launchNorm(ctx, .chunks, self.partial, self.parameters.gradient, self.parameters.gradient.len / 4);
        try math.launchNorm(ctx, .finish, self.norm, self.partial, self.partial.len / 4);
        try self.norm.copyToHost(ctx, self.host.bytes());
        const head_norm = try self.head.gradientNorm();
        const norm: f32 = @bitCast(std.mem.readInt(u32, self.host.constBytes()[0..4], .little));
        if (!std.math.isFinite(norm)) return error.NonFiniteTrainingGradient;
        const total = @sqrt(head_norm * head_norm + @as(f64, norm) * norm);
        return .{ .loss = loss, .gradient_norm = total, .attention_gradient_norm = norm };
    }

    pub fn train(self: *Trainer, tokens: []const u32, targets: []const u32, step: u32, rate: f64) !Step {
        if (step == 0 or step > 16777216 or !frozen.validLearningRate(rate)) return error.InvalidOptimizerState;
        const result = try self.backward(tokens, targets);
        try self.applyUpdate(step, rate);
        return result;
    }

    pub fn applyUpdate(self: *Trainer, step: u32, rate: f64) !void {
        if (step == 0 or step > 16777216 or !frozen.validLearningRate(rate)) return error.InvalidOptimizerState;
        const ctx = self.model.ctx;
        try self.parameters.update(ctx, &self.head.optimizer, step, rate);
        try self.head.update(step, rate);
        try ctx.synchronize();
    }
};
