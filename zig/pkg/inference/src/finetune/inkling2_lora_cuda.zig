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
    expert_gradient_norm: f64 = 0,
};

pub fn widths(text: checkpoint.TextConfig, kind: attention.Weight) [2]u32 {
    return if (kind == .out)
        .{ attention.projectionWidth(text, .q), text.hidden_size }
    else
        .{ text.hidden_size, attention.projectionWidth(text, kind) };
}

const qat = @import("qat_cuda.zig");
const moe = @import("../architectures/inkling2_moe_backward_cuda.zig");
const packed_op = @import("../ops/cuda/block_scaled_projection_training.zig");

/// One logical projection in the packed bank. The stored layer may be
/// visited multiple times. All visits share the factors and moments.
pub const ExpertTarget = struct {
    layer: u32,
    id: u32,
    projection: moe.Projection,

    pub fn parse(value: []const u8) !ExpertTarget {
        var parts = std.mem.splitScalar(u8, value, ':');
        const layer = try std.fmt.parseInt(u32, parts.next() orelse return error.InvalidArguments, 10);
        const id = try std.fmt.parseInt(u32, parts.next() orelse return error.InvalidArguments, 10);
        const projection = std.meta.stringToEnum(moe.Projection, parts.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
        if (parts.next() != null or layer >= checkpoint.layer_count) return error.InvalidArguments;
        return .{ .layer = layer, .id = id, .projection = projection };
    }
    pub fn module(self: ExpertTarget, a: std.mem.Allocator) ![]const u8 {
        return std.fmt.allocPrint(a, "model.llm.layers.{d}.mlp.experts.{d}.{s}", .{ self.layer, self.id, @tagName(self.projection) });
    }
    pub fn validate(self: ExpertTarget, t: checkpoint.TextConfig, format: @import("qat_codec.zig").Format) !void {
        if (self.layer >= checkpoint.layer_count or self.id >= t.n_routed_experts) return error.InvalidExpertTarget;
        const cols = if (self.projection == .gate_up) t.hidden_size else t.intermediate_size;
        if (cols % format.width() != 0) return error.InvalidQatShape;
    }
    pub fn geometry(self: ExpertTarget, model: *decoder.Decoder) !packed_op.Geometry {
        const t = model.text;
        if (self.layer >= checkpoint.layer_count or self.id >= t.n_routed_experts) return error.InvalidExpertTarget;
        const gate = self.projection == .gate_up;
        return .{ .format = model.layers[self.layer].ffn.format, .experts = t.n_routed_experts, .in_dim = if (gate) t.hidden_size else t.intermediate_size, .out_dim = if (gate) @as(u32, t.intermediate_size) * 2 else t.hidden_size, .split_pairs = gate };
    }
};

/// One resident operand per stored projection, shared by every decoder visit.
/// The released PEFT adapter has alpha=rank. The expert weights stay packed.
pub const Quantized = struct {
    matrices: []qat.Matrix,
    names: [][]const u8,
    expert_base: Buffer = .{},
    resident: qat.Resident,

    pub fn init(arena: std.mem.Allocator, t: *Trainer, schedule: @import("qat_codec.zig").Schedule) !Quantized {
        const text = t.model.text;
        const count = attention.adapter_count + @as(usize, @intFromBool(t.expert != null));
        var self: Quantized = .{ .matrices = try arena.alloc(qat.Matrix, count), .names = try arena.alloc([]const u8, count), .resident = undefined };
        for (self.matrices[0..attention.adapter_count], self.names[0..attention.adapter_count], 0..) |*matrix, *name, index| {
            const p = try attention.adapterProjection(arena, text, index);
            name.* = p.native;
            const head = index == attention.adapter_count - 1;
            const padding = if (head) text.vocab_size - text.unpadded_vocab_size else 0;
            const factor = if (head) null else t.bindings[index / 4][index % 4];
            matrix.* = .{
                .format = schedule.format,
                .cols = @intCast(p.input),
                .rows = @intCast(p.output + padding),
                .padding = padding,
                .base = if (head) try t.model.paddedTrainingHead() else t.model.layers[index / 4].attn.get(attention.lora_projection_weights[index % 4]),
                .rank = t.head.rank,
                .scale = 1,
                .a = if (factor) |f| f.a else t.head.a.values,
                .b = if (factor) |f| f.b else t.head.b.values,
            };
        }
        const ctx = t.model.ctx;
        errdefer self.expert_base.free(ctx);
        if (t.expert) |expert| {
            if (schedule.start_step != 0 or schedule.mode != .qat) return error.InvalidQatSchedule;
            const target = t.target.?;
            const g = try target.geometry(t.model);
            if (g.in_dim % schedule.format.width() != 0) return error.InvalidQatShape;
            self.names[attention.adapter_count] = try std.fmt.allocPrint(arena, "{s}.weight", .{try target.module(arena)});
            self.expert_base = try Buffer.alloc(ctx, try g.expansionBytes());
            var op: packed_op.Module = .{};
            defer op.deinit(ctx);
            defer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            try op.decode(ctx, g, if (g.split_pairs) expert.layer.gate_up else expert.layer.down, expert.id, self.expert_base);
            self.matrices[attention.adapter_count] = .{ .format = schedule.format, .cols = g.in_dim, .rows = g.out_dim, .rank = expert.rank, .scale = 1, .base = self.expert_base, .a = expert.factors.a, .b = expert.factors.b };
        }
        self.resident = try qat.Resident.init(t.allocator, ctx, self.matrices);
        return self;
    }
    pub fn deinit(self: *Quantized, t: *Trainer) void {
        t.head.merged_head = null;
        for (&t.bindings) |*layer| {
            for (layer) |*factor| factor.merged = null;
        }
        if (t.expert) |*expert| expert.merged = .{};
        self.resident.deinit(t.allocator);
        self.expert_base.free(t.model.ctx);
    }

    pub fn bind(self: *Quantized, t: *Trainer, active: bool) !void {
        if (active) try self.resident.refresh(self.matrices);
        if (t.expert) |*expert| {
            if (!active) return error.InvalidQatSchedule;
            expert.merged = self.resident.weights[attention.adapter_count];
        }
        for (&t.bindings, 0..) |*layer, i| {
            for (layer, 0..) |*factor, j| factor.merged = if (active) self.resident.weights[i * 4 + j] else null;
        }
        t.head.merged_head = if (active) try self.resident.weights[attention.adapter_count - 1].borrowRange(0, @as(usize, t.head.hidden) * t.head.vocab * 2) else null;
    }
    pub fn save(self: *Quantized, a: std.mem.Allocator, io: std.Io, path: []const u8) !void {
        try self.resident.save(a, io, path, self.matrices, self.names);
    }
};

pub const Trainer = struct {
    allocator: std.mem.Allocator,
    model: *decoder.Decoder,
    head: *frozen.Trainer,
    parameters: frozen.Parameter,
    target: ?ExpertTarget = null,
    expert: ?moe.ExpertAdapter = null,
    bindings: graph.Bindings,
    tape: ?graph.Tape = null,
    reference: ?ReferenceSchedule = null,

    pub fn init(allocator: std.mem.Allocator, model: *decoder.Decoder, head: *frozen.Trainer, seed: u64) !Trainer {
        return initWithArithmetic(allocator, model, head, seed, .fast);
    }

    pub fn initWithArithmetic(allocator: std.mem.Allocator, model: *decoder.Decoder, head: *frozen.Trainer, seed: u64, arithmetic: Arithmetic) !Trainer {
        return initWithExpert(allocator, model, head, seed, arithmetic, null);
    }

    pub fn initWithExpert(allocator: std.mem.Allocator, model: *decoder.Decoder, head: *frozen.Trainer, seed: u64, arithmetic: Arithmetic, target: ?ExpertTarget) !Trainer {
        if (target != null and arithmetic != .fast) return error.UnsupportedQatTarget;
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
        const geometry = if (target) |selected| try selected.geometry(model) else null;
        if (geometry) |g| {
            count = try std.math.add(usize, count, try std.math.mul(usize, rank, @as(usize, g.in_dim) + g.out_dim));
        }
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
        if (geometry) |g| {
            const n = @as(usize, rank) * g.in_dim;
            const limit = 1.0 / @sqrt(@as(f32, @floatFromInt(g.in_dim)));
            for (initial[offset..][0..n]) |*v| v.* = (2 * random.random().float(f32) - 1) * limit;
            @memset(initial[offset + n ..], 0);
        }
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
        var expert: ?moe.ExpertAdapter = null;
        if (target) |selected| {
            const g = geometry.?;
            const a = @as(usize, rank) * g.in_dim * 4;
            const b = @as(usize, rank) * g.out_dim * 4;
            expert = .{
                .layer = &model.layers[selected.layer].ffn,
                .id = selected.id,
                .projection = selected.projection,
                .rank = rank,
                .factors = .{ .a = try params.values.borrowRange(offset, a), .b = try params.values.borrowRange(offset + a, b) },
                .gradients = .{ .a = try params.gradient.borrowRange(offset, a), .b = try params.gradient.borrowRange(offset + a, b) },
            };
        }
        var reference: ?ReferenceSchedule = if (arithmetic == .reference) try ReferenceSchedule.init(ctx) else null;
        errdefer if (reference) |*active| active.deinit(ctx);
        return .{
            .allocator = allocator,
            .model = model,
            .head = head,
            .parameters = params,
            .target = target,
            .expert = expert,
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
        if (self.expert) |expert| {
            if (expert.merged.ptr == 0) return error.MissingQatParameter;
            tape.ffn.expert_adapter = expert;
        }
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
        // An unselected expert has exactly zero gradient for this chat.
        if (self.expert) |expert| {
            @memset(&tape.ffn.expert_routes, 0);
            for ([_]Buffer{ expert.gradients.a, expert.gradients.b }) |dst| try tape.math.zeroF32(self.model.ctx, dst, @intCast(dst.len / 4));
        }
        var binding = SeedBinding{ .trainer = self, .tape = tape, .batch = result.batch, .grad = tape.get(.feature_grad) };
        const plan = if (self.head.joint_plan) |*plan| plan else return error.UnsupportedFeatureAdjoint;
        return result.suffix.backward(plan, if (self.reference != null) .bf16_values_f32 else .f32, &binding);
    }

    const SeedBinding = struct {
        trainer: *Trainer,
        tape: *graph.Tape,
        batch: frozen.Batch,
        grad: Buffer,

        pub fn zeroPrefix(self: *@This(), count: u32) !void {
            try self.tape.math.zeroF32(self.trainer.model.ctx, self.grad, count);
        }
        pub fn readoutVjp(self: *@This(), suffix: training.SupervisedSuffix, mode: training.regions.ReadoutMode) !f64 {
            return self.trainer.head.seedLiveGradient(self.batch, mode, try suffix.view(f32, self.grad));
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
        const all = self.parameters.gradient;
        const tail = if (self.expert) |e| e.gradients.a.len + e.gradients.b.len else 0;
        const measured = try self.head.gradientNorms(try all.borrowRange(0, all.len - tail));
        const norm = measured.extra;
        const expert_norm = if (tail != 0) (try self.head.gradientNorms(try all.borrowRange(all.len - tail, tail))).extra else 0;
        const total = @sqrt(measured.head * measured.head + norm * norm + expert_norm * expert_norm);
        return .{ .loss = loss, .gradient_norm = total, .attention_gradient_norm = norm, .expert_gradient_norm = expert_norm };
    }

    pub fn train(self: *Trainer, tokens: []const u32, targets: []const u32, step: u32, rate: f64) !Step {
        if (step == 0 or step > 16777216 or !frozen.validLearningRate(rate)) return error.InvalidOptimizerState;
        var region = UpdateRegion{ .trainer = self, .examples = &.{.{ .inputs = tokens, .targets = targets }}, .step = step, .rate = rate };
        const result = try training.Update.single(&region);
        return .{ .loss = result.loss, .gradient_norm = result.gradient_norm, .attention_gradient_norm = region.attention_gradient_norm, .expert_gradient_norm = region.expert_gradient_norm };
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
    expert_gradient_norm: f64 = 0,
    expert_routes: [256]u64 = @splat(0),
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
        const loss = try self.trainer.localBackward(e.inputs, e.targets);
        if (self.trainer.expert != null) {
            for (&self.expert_routes, self.trainer.tape.?.ffn.expert_routes) |*total, n| total.* += n;
        }
        return loss;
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
        self.expert_gradient_norm = result.expert_gradient_norm;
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
