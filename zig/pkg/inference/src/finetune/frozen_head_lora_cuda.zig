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

//! LoRA training on a frozen BF16 or precomputed vocabulary projection. Each batch contains
//! only features for supervised tokens. A, B and optimizer state stay on CUDA.
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const Loss = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const AdamW = @import("../ops/cuda/adamw_f32.zig").Module;
const TrainingMath = @import("../ops/cuda/training_math.zig").Module;
const Buffer = cuda.DeviceBuffer;
const linear_lora = @import("../ops/cuda/linear_lora_f32.zig");

pub const Batch = struct {
    projected: Buffer = .{},
    bf16: Buffer = .{},
    f32: Buffer = .{},
    targets: Buffer = .{},
    rows: u32,

    pub fn init(ctx: *Context, loss: *Loss, features: Buffer, targets: []const u32, width: u32, vocab: u32) !Batch {
        const rows = std.math.cast(u32, targets.len) orelse return error.InvalidShape;
        const count = try std.math.mul(u32, rows, width);
        if (count == 0) return error.InvalidShape;
        for (targets) |target| if (target >= vocab) return error.InvalidTrainingTarget;
        var batch: Batch = .{ .rows = rows };
        errdefer batch.deinit(ctx);
        batch.bf16 = try Buffer.alloc(ctx, @as(usize, count) * 2);
        batch.f32 = try Buffer.alloc(ctx, @as(usize, count) * 4);
        batch.targets = try Buffer.alloc(ctx, targets.len * 4);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try batch.bf16.copyFromDevice(ctx, features, batch.bf16.len);
        try loss.convertBf16(ctx, batch.f32, batch.bf16, count);
        try batch.targets.copyFromHost(ctx, std.mem.sliceAsBytes(targets));
        try ctx.synchronize();
        return batch;
    }

    pub fn deinit(self: *Batch, ctx: *Context) void {
        self.projected.free(ctx);
        self.targets.free(ctx);
        self.f32.free(ctx);
        self.bf16.free(ctx);
    }
};

pub fn validLearningRate(rate: f64) bool {
    const device_rate: f32 = @floatCast(rate);
    return std.math.isFinite(device_rate) and device_rate > 0;
}

pub const Parameter = struct {
    values: Buffer = .{},
    gradient: Buffer = .{},
    first_moment: Buffer = .{},
    second_moment: Buffer = .{},

    pub fn init(allocator: std.mem.Allocator, ctx: *Context, count: usize, values: ?[]const f32) !Parameter {
        var p: Parameter = .{};
        errdefer p.deinit(ctx);
        p.values = try Buffer.alloc(ctx, count * 4);
        p.gradient = try Buffer.alloc(ctx, count * 4);
        p.first_moment = try Buffer.alloc(ctx, count * 4);
        p.second_moment = try Buffer.alloc(ctx, count * 4);
        const zeros = try allocator.alloc(f32, count);
        defer allocator.free(zeros);
        @memset(zeros, 0);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try p.values.copyFromHost(ctx, std.mem.sliceAsBytes(values orelse zeros));
        try p.first_moment.copyFromHost(ctx, std.mem.sliceAsBytes(zeros));
        try p.second_moment.copyFromHost(ctx, std.mem.sliceAsBytes(zeros));
        try ctx.synchronize();
        return p;
    }

    pub fn deinit(self: *Parameter, ctx: *Context) void {
        self.second_moment.free(ctx);
        self.first_moment.free(ctx);
        self.gradient.free(ctx);
        self.values.free(ctx);
    }

    pub fn update(self: Parameter, ctx: *Context, optimizer: *AdamW, step: u32, rate: f64) !void {
        try optimizer.update(ctx, .{ self.values, self.gradient, self.first_moment, self.second_moment }, step, @floatCast(rate), .{ .weight_decay = 0 });
    }
};

const parallel = @import("../ops/cuda/data_parallel.zig");
pub const Projection = union(enum) { softcapped_bf16: f32, uncapped_f32 };
pub const Trainer = struct {
    world: parallel.World = .{},
    group: ?*parallel.Group = null,
    ctx: *Context,
    blas: *Blas,
    loss: Loss = .{},
    math: TrainingMath,
    optimizer: AdamW = .{},
    head: ?Buffer,
    hidden: u32,
    vocab: u32,
    rank: u32,
    max_rows: u32,
    projection: Projection,
    a: Parameter = .{},
    b: Parameter = .{},
    workspace: Buffer = .{},
    base_logits: Buffer = .{},
    delta: Buffer = .{},
    rank_rows: Buffer = .{},
    rank_gradient: Buffer = .{},
    loss_rows: Buffer = .{},
    norm_partial: Buffer = .{},
    norms: Buffer = .{},
    host: cuda.HostBuffer = .{},

    pub fn init(
        allocator: std.mem.Allocator,
        ctx: *Context,
        blas: *Blas,
        head: ?Buffer,
        hidden: u32,
        vocab: u32,
        rank: u32,
        max_rows: u32,
        cap: f32,
        seed: u64,
    ) !Trainer {
        return initWithProjection(allocator, ctx, blas, head, hidden, vocab, rank, max_rows, .{ .softcapped_bf16 = cap }, seed);
    }

    pub fn initWithProjection(
        allocator: std.mem.Allocator,
        ctx: *Context,
        blas: *Blas,
        head: ?Buffer,
        hidden: u32,
        vocab: u32,
        rank: u32,
        max_rows: u32,
        projection: Projection,
        seed: u64,
    ) !Trainer {
        if (hidden == 0 or vocab == 0 or rank == 0 or max_rows == 0 or
            (projection == .softcapped_bf16 and (!std.math.isFinite(projection.softcapped_bf16) or projection.softcapped_bf16 <= 0))) return error.InvalidShape;
        const a_count = try std.math.mul(usize, rank, hidden);
        const b_count = try std.math.mul(usize, rank, vocab);
        if (@max(a_count, b_count) > std.math.maxInt(i32)) return error.InvalidShape;
        const logits_bytes = try std.math.mul(usize, @as(usize, max_rows) * vocab, 4);
        // An uncapped head consumes the decoder's original F32 features and widened BF16 weights.
        const element_bytes: usize = if (projection == .softcapped_bf16) 2 else 4;
        const head_bytes = try std.math.mul(usize, @as(usize, hidden) * vocab, element_bytes);
        const rank_bytes = try std.math.mul(usize, @as(usize, max_rows) * rank, 4);
        if (head) |weight| {
            _ = switch (projection) {
                .softcapped_bf16 => try cuda.validateRegion(weight, head_bytes, 2),
                .uncapped_f32 => try cuda.validateRegion(weight, head_bytes, 4),
            };
        } else if (projection == .uncapped_f32) return error.InvalidShape;
        var self: Trainer = .{
            .ctx = ctx,
            .blas = blas,
            .math = try TrainingMath.init(ctx),
            .head = head,
            .hidden = hidden,
            .vocab = vocab,
            .rank = rank,
            .max_rows = max_rows,
            .projection = projection,
        };
        errdefer self.deinit();
        const initial = try allocator.alloc(f32, a_count);
        defer allocator.free(initial);
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        const bound = 1.0 / @sqrt(@as(f32, @floatFromInt(hidden)));
        for (initial) |*value| value.* = (2 * random.float(f32) - 1) * bound;
        self.a = try Parameter.init(allocator, ctx, a_count, initial);
        self.b = try Parameter.init(allocator, ctx, b_count, null);
        self.workspace = try Buffer.alloc(ctx, 8 * 1024 * 1024);
        self.base_logits = try Buffer.alloc(ctx, logits_bytes);
        self.delta = try Buffer.alloc(ctx, logits_bytes);
        self.rank_rows = try Buffer.alloc(ctx, rank_bytes);
        self.rank_gradient = try Buffer.alloc(ctx, self.rank_rows.len);
        self.loss_rows = try Buffer.alloc(ctx, @as(usize, max_rows) * 4);
        self.norm_partial = try Buffer.alloc(ctx, ((@max(a_count, b_count) - 1) / 65536 + 1) * 4);
        self.norms = try Buffer.alloc(ctx, 8);
        self.host = try cuda.HostBuffer.alloc(ctx, @max(self.loss_rows.len, self.norms.len));
        return self;
    }

    pub fn deinit(self: *Trainer) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for ([_]*Buffer{ &self.norms, &self.norm_partial, &self.loss_rows, &self.rank_gradient, &self.rank_rows, &self.delta, &self.base_logits, &self.workspace }) |allocation|
            allocation.free(self.ctx);
        self.host.free(self.ctx);
        self.b.deinit(self.ctx);
        self.a.deinit(self.ctx);
        self.optimizer.deinit(self.ctx);
        self.math.deinit(self.ctx);
        self.loss.deinit(self.ctx);
    }

    pub fn evaluate(self: *Trainer, batch: Batch) !f64 {
        if (batch.rows == 0 or batch.rows > self.max_rows) return error.InvalidShape;
        const base = if (self.head) |weight| blk: {
            if (batch.projected.len != 0) return error.InvalidShape;
            if (self.projection == .uncapped_f32)
                try self.blas.matmulF32WeightF32OutWithWorkspace(self.ctx, self.base_logits, batch.f32, weight, self.workspace, batch.rows, self.hidden, self.vocab)
            else
                try self.blas.matmulBf16WeightF32Out(self.ctx, self.base_logits, batch.bf16, weight, self.workspace, batch.rows, self.hidden, self.vocab);
            break :blk self.base_logits;
        } else batch.projected;
        try self.blas.matmulF32WeightF32OutWithWorkspace(self.ctx, self.rank_rows, batch.f32, self.a.values, self.workspace, batch.rows, self.hidden, self.rank);
        try self.blas.matmulF32WeightF32OutWithWorkspace(self.ctx, self.delta, self.rank_rows, self.b.values, self.workspace, batch.rows, self.rank, self.vocab);
        switch (self.projection) {
            .uncapped_f32 => try self.loss.lossAndVjp(self.ctx, self.delta, self.loss_rows, base, batch.targets, batch.rows, self.vocab, 1, .uncapped),
            .softcapped_bf16 => |cap| {
                const wide = self.blas.training_classic_bf16 != null and self.vocab >= 65536 and std.math.isFinite(1.0 / cap);
                try self.loss.lossAndVjp(self.ctx, self.delta, self.loss_rows, base, batch.targets, batch.rows, self.vocab, cap, if (wide) .wide_log_softmax else .fused);
            },
        }
        const host = self.host.bytes()[0 .. @as(usize, batch.rows) * 4];
        try self.loss_rows.copyToHost(self.ctx, host);
        try self.ctx.synchronize();
        var total: f64 = 0;
        for (std.mem.bytesAsSlice(f32, host)) |nll| {
            if (!std.math.isFinite(nll)) return error.NonFiniteTrainingLoss;
            total += nll;
        }
        return total / @as(f64, @floatFromInt(batch.rows));
    }

    fn adapterAdjoint(self: *const Trainer, batch: Batch) linear_lora.Adjoint {
        return .{
            .shape = .{ .rows = batch.rows, .input_width = self.hidden, .output_width = self.vocab, .rank = self.rank },
            .state = .{ .input = batch.f32, .rank_values = self.rank_rows, .a = self.a.values, .b = self.b.values },
            .upstream = self.delta,
            .rank_gradient = self.rank_gradient,
            .workspace = self.workspace,
        };
    }

    /// Seed the decoder backward pass with the feature cotangent of the
    /// supervised vocabulary loss. The frozen BF16 contraction reads rounded
    /// logit gradients and accumulates to F32. The LoRA branch stays F32.
    pub fn seedFeatureGradient(self: *Trainer, batch: Batch, output: Buffer) !f64 {
        return self.featureAdjoint(batch, output, false);
    }

    pub fn seedTrainingGradient(self: *Trainer, batch: Batch, output: Buffer) !f64 {
        return self.featureAdjoint(batch, output, true);
    }

    fn featureAdjoint(self: *Trainer, batch: Batch, output: Buffer, train_head: bool) !f64 {
        if (self.projection == .uncapped_f32 or self.head == null) return error.UnsupportedFeatureAdjoint;
        const count = try std.math.mul(u32, batch.rows, self.hidden);
        const logit_count = try std.math.mul(u32, batch.rows, self.vocab);
        try cuda.validateRegions(3, .{ batch.bf16, batch.f32, output }, .{
            @as(usize, count) * 2, @as(usize, count) * 4, @as(usize, count) * 4,
        }, .{ 2, 4, 4 }, 2);
        const loss = try self.evaluate(batch);
        const rounded = try self.base_logits.borrowRange(0, @as(usize, logit_count) * 2);
        var adapter = try Buffer.alloc(self.ctx, @as(usize, count) * 4);
        defer adapter.free(self.ctx);
        errdefer self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try self.loss.convertF32(self.ctx, rounded, self.delta, logit_count);
        _ = try self.blas.matmulBf16WeightInputGradientF32OutWithTuning(
            self.ctx,
            output,
            rounded,
            self.head orelse return error.FrozenProjection,
            self.workspace,
            batch.rows,
            self.hidden,
            self.vocab,
            .{},
        );
        var backward = self.adapterAdjoint(batch);
        backward.input = adapter;
        if (train_head) backward.weights = .{ .a = self.a.gradient, .b = self.b.gradient };
        try linear_lora.backward(self.ctx, self.blas, backward);
        try self.loss.accumulateF32(self.ctx, output, adapter, count);
        try self.ctx.synchronize();
        return loss;
    }

    pub fn train(self: *Trainer, batch: Batch, step: u32, rate: f64) !struct { loss: f64, gradient_norm: f64 } {
        if (step == 0 or step > 16777216 or !validLearningRate(rate)) return error.InvalidOptimizerState;
        const loss = try self.evaluate(batch);
        var backward = self.adapterAdjoint(batch);
        backward.weights = .{ .a = self.a.gradient, .b = self.b.gradient };
        try linear_lora.backward(self.ctx, self.blas, backward);
        if (self.group) |group| try group.average([_]Buffer{ self.a.gradient, self.b.gradient });
        const norm = try self.gradientNorm();
        try self.update(step, rate);
        try self.ctx.synchronize();
        return .{ .loss = loss, .gradient_norm = norm };
    }

    pub fn gradientNorm(self: *Trainer) !f64 {
        for ([_]Parameter{ self.a, self.b }, 0..) |p, i| {
            const count = p.gradient.len / 4;
            const chunks = (count - 1) / 65536 + 1;
            try self.math.launchNorm(self.ctx, .chunks, self.norm_partial, p.gradient, count);
            try self.math.launchNorm(self.ctx, .finish, try self.norms.borrowRange(i * 4, 4), self.norm_partial, chunks);
        }
        const host = self.host.bytes()[0..8];
        try self.norms.copyToHost(self.ctx, host);
        try self.ctx.synchronize();
        const norms = std.mem.bytesAsSlice(f32, host);
        const norm = @sqrt(@as(f64, norms[0]) * norms[0] + @as(f64, norms[1]) * norms[1]);
        if (!std.math.isFinite(norm)) return error.NonFiniteTrainingGradient;
        return norm;
    }

    pub fn update(self: *Trainer, step: u32, rate: f64) !void {
        try self.a.update(self.ctx, &self.optimizer, step, rate);
        try self.b.update(self.ctx, &self.optimizer, step, rate);
    }

    pub fn verifyState(self: *Trainer) !void {
        if (self.group) |group| try group.verifyState(self.ctx, [_]Buffer{
            self.a.values, self.a.first_moment, self.a.second_moment,
            self.b.values, self.b.first_moment, self.b.second_moment,
        });
    }

    pub fn weights(self: *const Trainer) [2]Buffer {
        return .{ self.a.values, self.b.values };
    }

    pub fn replaceWeights(self: *Trainer, weights_a: []const u8, weights_b: []const u8) !void {
        if (weights_a.len != self.a.values.len or weights_b.len != self.b.values.len) return error.InvalidShape;
        errdefer self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try self.a.values.copyFromHost(self.ctx, weights_a);
        try self.b.values.copyFromHost(self.ctx, weights_b);
        try self.ctx.synchronize();
    }
};
