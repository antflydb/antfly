// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A native Inkling 2 SFT step over all stored attention projections and the
//! vocabulary head. Each stored factor has one optimizer state on CUDA.
const std = @import("std");
const decoder = @import("../architectures/inkling2_decoder_cuda.zig");
const graph = @import("../architectures/inkling2_training_cuda.zig");
const attention = @import("../architectures/inkling2_attention_weights.zig");
const checkpoint = @import("../architectures/inkling2_checkpoint.zig");
const frozen = @import("frozen_head_lora_cuda.zig");
const cuda = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Buffer = cuda.DeviceBuffer;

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

    pub fn init(allocator: std.mem.Allocator, model: *decoder.Decoder, head: *frozen.Trainer, seed: u64) !Trainer {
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
        return .{
            .allocator = allocator,
            .model = model,
            .head = head,
            .parameters = params,
            .bindings = bindings,
            .partial = partial,
            .norm = norm,
            .host = try cuda.HostBuffer.alloc(ctx, 4),
        };
    }

    pub fn deinit(self: *Trainer) void {
        if (self.tape) |*tape| tape.deinit();
        const ctx = self.model.ctx;
        ctx.synchronize() catch {};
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
        var batch = try self.forward(tokens, targets);
        defer batch.deinit(self.model.ctx);
        return self.head.evaluate(batch);
    }

    /// Materialize both the vocabulary and all tied attention gradients.
    pub fn backward(self: *Trainer, tokens: []const u32, targets: []const u32) !Step {
        const ctx = self.model.ctx;
        var batch = try self.forward(tokens, targets);
        defer batch.deinit(ctx);
        const tape = &self.tape.?;
        const bytes = @as(usize, tape.width) * 4;
        const skip = tokens.len - targets.len;
        const grad = tape.get(.feature_grad);
        if (skip != 0) try tape.math.zeroF32(ctx, grad, @intCast(skip * tape.width));
        const loss = try self.head.seedTrainingGradient(batch, try grad.borrowRange(skip * bytes, targets.len * bytes));
        try self.model.trainingGraphVjp(tape);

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
        if (step == 0 or step > 16777216 or !std.math.isFinite(rate) or rate <= 0) return error.InvalidOptimizerState;
        const result = try self.backward(tokens, targets);
        const ctx = self.model.ctx;
        try self.parameters.update(ctx, &self.head.math, step, rate);
        try self.head.update(step, rate);
        try ctx.synchronize();
        return result;
    }
};
