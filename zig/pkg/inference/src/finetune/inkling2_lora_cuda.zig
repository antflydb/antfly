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
        var reference: ?ReferenceSchedule = if (arithmetic == .reference) try ReferenceSchedule.init(ctx) else null;
        errdefer if (reference) |*active| active.deinit(ctx);
        return .{
            .allocator = allocator,
            .model = model,
            .head = head,
            .parameters = params,
            .bindings = bindings,
            .reference = reference,
        };
    }

    pub fn deinit(self: *Trainer) void {
        if (self.tape) |*tape| tape.deinit();
        const ctx = self.model.ctx;
        ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (self.reference) |*active| active.deinit(ctx);
        self.parameters.deinit(ctx);
    }

    fn forward(self: *Trainer, tokens: []const u32, targets: []const u32) !struct { batch: frozen.Batch, suffix: training.SupervisedSuffix } {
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
        const suffix = try training.SupervisedSuffix.init(tokens.len, targets.len, width);
        const supervised = try suffix.view(u16, tape.features);
        // These two planes are first written by the decoder VJP, after
        // the readout consumed the supervised suffix and seeded feature_grad.
        return .{ .suffix = suffix, .batch = try frozen.Batch.borrow(ctx, &tape.math, supervised, targets, width, self.head.vocab, tape.get(.ffn_grad), tape.get(.attention_grad)) };
    }

    pub fn evaluate(self: *Trainer, tokens: []const u32, targets: []const u32) !f64 {
        defer if (self.reference != null) ReferenceSchedule.unbind(self.model);
        var result = try self.forward(tokens, targets);
        defer result.batch.deinit(self.model.ctx);
        return self.head.evaluate(result.batch);
    }

    /// Materialize both the vocabulary and all tied attention gradients.
    pub fn backward(self: *Trainer, tokens: []const u32, targets: []const u32) !Step {
        return self.finishBackward(try self.localBackward(tokens, targets));
    }

    pub fn localBackward(self: *Trainer, tokens: []const u32, targets: []const u32) !f64 {
        defer if (self.reference != null) ReferenceSchedule.unbind(self.model);
        var result = try self.forward(tokens, targets);
        defer result.batch.deinit(self.model.ctx);
        const tape = &self.tape.?;
        var binding = SeedBinding{ .trainer = self, .tape = tape, .batch = result.batch, .grad = tape.get(.feature_grad) };
        return result.suffix.backward(if (self.reference != null) .bf16_values_f32 else .f32, &binding);
    }

    const SeedBinding = struct {
        trainer: *Trainer,
        tape: *graph.Tape,
        batch: frozen.Batch,
        grad: Buffer,

        pub fn zeroPrefix(self: *@This(), count: u32) !void {
            try self.tape.math.zeroF32(self.trainer.model.ctx, self.grad, count);
        }
        pub fn readoutVjp(self: *@This(), suffix: training.SupervisedSuffix) !f64 {
            return self.trainer.head.seedTrainingGradient(self.batch, try suffix.view(f32, self.grad));
        }
        pub fn roundSeed(self: *@This(), count: u32) !void {
            try self.tape.math.roundF32ThroughBf16(self.trainer.model.ctx, self.grad, self.grad, count);
        }
        pub fn decoderVjp(self: *@This()) !void {
            try self.trainer.model.trainingGraphVjp(self.tape);
        }
    };

    pub fn gradients(self: *Trainer) [3]Buffer {
        return .{ self.parameters.gradient, self.head.a.gradient, self.head.b.gradient };
    }

    pub fn finishBackward(self: *Trainer, loss: f64) !Step {
        try self.reduce(.mean);
        return self.measure(loss);
    }

    fn reduce(self: *Trainer, comptime op: training.Reduction) !void {
        if (op != .mean) @compileError("per-conversation gradients require equal rank weights");
        if (self.head.group) |group| try group.average(self.gradients());
    }

    fn measure(self: *Trainer, loss: f64) !Step {
        const measured = try self.head.gradientNorms(self.parameters.gradient);
        const norm = measured.extra;
        const total = @sqrt(measured.head * measured.head + norm * norm);
        return .{ .loss = loss, .gradient_norm = total, .attention_gradient_norm = norm };
    }

    pub fn train(self: *Trainer, tokens: []const u32, targets: []const u32, step: u32, rate: f64) !Step {
        if (step == 0 or step > 16777216 or !frozen.validLearningRate(rate)) return error.InvalidOptimizerState;
        var region = UpdateRegion{ .trainer = self, .examples = &.{.{ .inputs = tokens, .targets = targets }}, .step = step, .rate = rate };
        const result = try training.Update.single(&region);
        return .{ .loss = result.loss, .gradient_norm = result.gradient_norm, .attention_gradient_norm = region.attention_gradient_norm };
    }

    pub fn applyUpdate(self: *Trainer, step: u32, rate: f64) !void {
        try self.updateSlots(step, rate, null, 1);
    }

    fn updateSlots(self: *Trainer, step: u32, rate: f64, window: ?*GradientWindow, scale: f32) !void {
        const ctx = self.model.ctx;
        try self.head.optimizer.run(ctx, 3, .{ self.parameters, self.head.a, self.head.b }, step, rate, window, scale);
        try ctx.synchronize();
    }
};

const training = @import("ml").graph.training;
const controls = @import("training_controls.zig");
const Example = @import("inkling2_examples.zig").Example;
pub const GradientWindow = @import("cuda_gradient_window.zig").Window(3);

pub const UpdateRegion = struct {
    trainer: *Trainer,
    examples: []const Example,
    config: controls.Config = .{},
    window: ?*GradientWindow = null,
    step: u32,
    rate: f64,
    input_tokens: usize = 0,
    supervised: usize = 0,
    attention_gradient_norm: f64 = 0,
    clip_scale: f32 = 1,

    pub fn execute(self: *@This()) !training.Update.Result {
        if (self.window == null or self.examples.len == 0 or self.step == 0) return error.InvalidOptimizerState;
        const plan = training.Update{ .microbatches = self.config.accumulation_steps };
        return plan.execute(self);
    }
    pub fn lossAndVjp(self: *@This(), micro: usize) !f64 {
        const world = self.trainer.head.world;
        const row = self.config.row(self.step - 1, micro, world.size, world.rank, self.examples.len);
        const e = self.examples[row];
        self.input_tokens += e.inputs.len;
        self.supervised += e.targets.len;
        return self.trainer.localBackward(e.inputs, e.targets);
    }
    pub fn accumulate(self: *@This(), micro: usize, count: u32) !void {
        try self.window.?.add(self.trainer.model.ctx, self.trainer.gradients(), micro, count);
    }
    pub fn reduce(self: *@This(), comptime op: training.Reduction) !void {
        try self.trainer.reduce(op);
    }
    pub fn norm(self: *@This()) !f64 {
        const result = try self.trainer.measure(0);
        self.attention_gradient_norm = result.attention_gradient_norm;
        return result.gradient_norm;
    }
    pub fn clip(self: *@This(), value: f64) !f32 {
        self.clip_scale = try self.config.clipScale(value);
        return self.clip_scale;
    }
    pub fn apply(self: *@This()) !void {
        try self.trainer.updateSlots(self.step, self.rate, self.window, self.clip_scale);
    }
};
