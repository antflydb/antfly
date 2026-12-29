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
const slots = @import("cuda_adam_slots.zig");
const TrainingMath = @import("../ops/cuda/training_math.zig").Module;
const Buffer = cuda.DeviceBuffer;
const linear_lora = @import("../ops/cuda/linear_lora_f32.zig");

pub const Batch = struct {
    projected: Buffer = .{},
    bf16: Buffer = .{},
    f32: Buffer = .{},
    targets: Buffer = .{},
    rows: u32,

    fn checkedRows(targets: []const u32, width: u32, vocab: u32) !u32 {
        const rows = std.math.cast(u32, targets.len) orelse return error.InvalidShape;
        const count = try std.math.mul(u32, rows, width);
        if (count == 0) return error.InvalidShape;
        for (targets) |target| if (target >= vocab) return error.InvalidTrainingTarget;
        return rows;
    }

    /// The caller retains all three regions until the readout VJP finishes.
    /// No feature copy or device allocation when a tape is already live.
    pub fn borrow(ctx: *Context, loss: *Loss, features: Buffer, targets: []const u32, width: u32, vocab: u32, widened: Buffer, indices: Buffer) !Batch {
        const rows = try checkedRows(targets, width, vocab);
        const count = rows * width;
        const sizes = [3]usize{ @as(usize, count) * 2, @as(usize, count) * 4, targets.len * 4 };
        try cuda.validateRegions(3, .{ features, widened, indices }, sizes, .{ 2, 4, 4 }, 1);
        const batch = Batch{
            .rows = rows,
            .bf16 = try features.borrowRange(0, sizes[0]),
            .f32 = try widened.borrowRange(0, sizes[1]),
            .targets = try indices.borrowRange(0, sizes[2]),
        };
        try batch.prepare(ctx, loss, targets, count);
        return batch;
    }

    pub fn init(ctx: *Context, loss: *Loss, features: Buffer, targets: []const u32, width: u32, vocab: u32) !Batch {
        const rows = try checkedRows(targets, width, vocab);
        const count = rows * width;
        var batch: Batch = .{ .rows = rows };
        errdefer batch.deinit(ctx);
        batch.bf16 = try Buffer.alloc(ctx, @as(usize, count) * 2);
        batch.f32 = try Buffer.alloc(ctx, @as(usize, count) * 4);
        batch.targets = try Buffer.alloc(ctx, targets.len * 4);
        try batch.bf16.copyFromDevice(ctx, features, batch.bf16.len);
        try batch.prepare(ctx, loss, targets, count);
        return batch;
    }

    fn prepare(batch: Batch, ctx: *Context, loss: *Loss, targets: []const u32, count: u32) !void {
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try loss.convertBf16(ctx, batch.f32, batch.bf16, count);
        try batch.targets.copyFromHost(ctx, std.mem.sliceAsBytes(targets));
        try ctx.synchronize();
    }

    pub fn deinit(self: *Batch, ctx: *Context) void {
        self.projected.free(ctx);
        self.targets.free(ctx);
        self.f32.free(ctx);
        self.bf16.free(ctx);
    }
};

pub const Parameter = slots.Parameter;
pub const validLearningRate = slots.validLearningRate;

const parallel = @import("../ops/cuda/data_parallel.zig");
pub const Projection = union(enum) { softcapped_bf16: f32, uncapped_f32 };
pub const Trainer = struct {
    world: parallel.World = .{},
    group: ?*parallel.Group = null,
    ctx: *Context,
    blas: *Blas,
    loss: Loss = .{},
    math: TrainingMath,
    plans: std.EnumArray(regions.ReadoutMode, ?regions.Program(regions.Readout)) = .initFill(null),
    head_plan: graph.adapters.Plan,
    joint_plan: ?graph.adapters.Plan = null,
    cached_weights: ?regions.Program(regions.Readout) = null,
    norm_plan: @import("../ops/cuda/training_math.zig").NormPlan = .{},
    optimizer: slots.Update,
    head: ?Buffer,
    // For a merged BF16 operand dX is entirely the frozen-projection VJP.
    // Preserve the rank activation and dA/dB for the identity STE.
    merged_head: ?Buffer = null,
    hidden: u32,
    vocab: u32,
    rank: u32,
    max_rows: u32,
    projection: Projection,
    a: Parameter = .{},
    b: Parameter = .{},
    workspace: Buffer = .{},
    split_k: linear_lora.SplitK = .{},
    base_logits: Buffer = .{},
    delta: Buffer = .{},
    rank_rows: Buffer = .{},
    rank_gradient: Buffer = .{},
    loss_rows: Buffer = .{},
    scratch: Buffer = .{},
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
        const head_plan = try graph.adapters.Plan.compile(allocator, .features, .{ .head = true });
        var self: Trainer = .{
            .head_plan = head_plan,
            .ctx = ctx,
            .blas = blas,
            .optimizer = try slots.Update.init(allocator),
            .math = try TrainingMath.init(ctx),
            .norm_plan = .{ .enabled = @import("antfly_platform").env.getenvBoolDefault("ANTFLY_CUDA_TRAIN_NORM_REPLAY", false) },
            .head = head,
            .hidden = hidden,
            .vocab = vocab,
            .rank = rank,
            .max_rows = max_rows,
            .projection = projection,
        };
        errdefer self.deinit();
        const rule = graph.LowRank{
            .linear = .{ .rows = max_rows, .inputs = hidden, .outputs = vocab },
            .rank = rank,
        };
        self.plans.set(.score, try regions.readout(allocator, .score, head == null, rule));
        self.plans.set(head_plan.readout, try head_plan.lowerReadout(allocator, head == null, rule));
        if (head != null) {
            for ([_]bool{ false, true }) |train_head| {
                const live = try graph.adapters.Plan.compile(allocator, .text, .{ .decoder = true, .head = train_head });
                if (train_head) self.joint_plan = live;
                self.plans.set(live.readout, try live.lowerReadout(allocator, false, rule));
            }
        }
        const initial = try allocator.alloc(f32, a_count);
        defer allocator.free(initial);
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        const bound = 1.0 / @sqrt(@as(f32, @floatFromInt(hidden)));
        for (initial) |*value| value.* = (2 * random.float(f32) - 1) * bound;
        self.a = try Parameter.init(allocator, ctx, a_count, initial);
        self.b = try Parameter.init(allocator, ctx, b_count, null);
        const Slot = enum { workspace, rank_rows, rank_gradient, delta, base, loss, ones };
        const plan = try cuda.WorkspaceLayout(Slot).initAligned(.init(.{
            .workspace = 8 * 1024 * 1024,
            .ones = if (projection == .uncapped_f32 and linear_lora.SplitK.eligible(ctx, vocab, rank)) linear_lora.SplitK.bytes else 0,
            .rank_rows = rank_bytes,
            .rank_gradient = rank_bytes,
            .delta = logits_bytes,
            .base = if (head != null) logits_bytes else 0,
            .loss = @as(usize, max_rows) * 4,
        }), 16);
        self.scratch = try Buffer.alloc(ctx, plan.bytes);
        const views = try plan.bindNamed(self.scratch);
        self.workspace = views.get(.workspace);
        if (views.get(.ones).len != 0) self.split_k = try linear_lora.SplitK.init(ctx, views.get(.ones));
        self.rank_rows = views.get(.rank_rows);
        self.rank_gradient = views.get(.rank_gradient);
        self.delta = views.get(.delta);
        self.base_logits = views.get(.base);
        self.loss_rows = views.get(.loss);
        self.host = try cuda.HostBuffer.alloc(ctx, @max(self.loss_rows.len, 3 * @sizeOf(f32)));
        return self;
    }

    pub fn deinit(self: *Trainer) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.norm_plan.deinit(self.ctx);
        self.scratch.free(self.ctx);
        self.host.free(self.ctx);
        self.b.deinit(self.ctx);
        self.a.deinit(self.ctx);
        self.optimizer.deinit(self.ctx);
        self.math.deinit(self.ctx);
        self.loss.deinit(self.ctx);
    }

    pub fn evaluate(self: *Trainer, batch: Batch) !f64 {
        return self.runReadout(batch, .score, .{});
    }

    fn readLoss(self: *Trainer, rows: u32, delta: Buffer, base: Buffer, targets: Buffer) !f64 {
        switch (self.projection) {
            .uncapped_f32 => try self.loss.lossAndVjp(self.ctx, delta, self.loss_rows, base, targets, rows, self.vocab, 1, .uncapped),
            .softcapped_bf16 => |cap| {
                const wide = self.blas.training_classic_bf16 != null and self.vocab >= 65536 and std.math.isFinite(1.0 / cap);
                try self.loss.lossAndVjp(self.ctx, delta, self.loss_rows, base, targets, rows, self.vocab, cap, if (wide) .wide_log_softmax else .fused);
            },
        }
        const host = self.host.bytes()[0 .. @as(usize, rows) * 4];
        try self.loss_rows.copyToHost(self.ctx, host);
        try self.ctx.synchronize();
        var total: f64 = 0;
        for (std.mem.bytesAsSlice(f32, host)) |nll| {
            if (!std.math.isFinite(nll)) return error.NonFiniteTrainingLoss;
            total += nll;
        }
        return total / @as(f64, @floatFromInt(rows));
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
    /// supervised vocabulary loss. Only the softcapped BF16 projection
    /// rounds its seed. The uncapped projection and LoRA branch stay F32.
    pub fn seedLiveGradient(self: *Trainer, batch: Batch, mode: regions.ReadoutMode, output: Buffer) !f64 {
        if (mode != .joint and mode != .features) return error.UnsupportedFeatureAdjoint;
        return self.runReadout(batch, mode, output);
    }

    pub fn seedFeatureGradient(self: *Trainer, batch: Batch, output: Buffer) !f64 {
        return self.seedLiveGradient(batch, .features, output);
    }

    pub fn seedTrainingGradient(self: *Trainer, batch: Batch, output: Buffer) !f64 {
        return self.seedLiveGradient(batch, .joint, output);
    }

    fn runReadout(self: *Trainer, batch: Batch, mode: regions.ReadoutMode, output: Buffer) !f64 {
        if (batch.rows == 0 or batch.rows > self.max_rows) return error.InvalidShape;
        const use_cache = self.head != null and batch.projected.len != 0;
        if (use_cache and (mode != .weights or self.merged_head != null or self.cached_weights == null or
            batch.projected.ptr != self.base_logits.ptr)) return error.InvalidShape;
        const program = if (use_cache) &self.cached_weights.? else if (self.plans.getPtrConst(mode).*) |*plan| plan else return error.UnsupportedFeatureAdjoint;
        const features = mode == .features or mode == .joint;
        const count = if (features) try std.math.mul(u32, batch.rows, self.hidden) else 0;
        const logit_count = if (features) try std.math.mul(u32, batch.rows, self.vocab) else 0;
        var overflow: Buffer = .{};
        defer overflow.free(self.ctx);
        var backward = self.adapterAdjoint(batch);
        if (features) {
            try cuda.validateRegions(3, .{ batch.bf16, batch.f32, output }, .{
                if (self.projection == .softcapped_bf16) @as(usize, count) * 2 else 0, @as(usize, count) * 4, @as(usize, count) * 4,
            }, .{ 2, 4, 4 }, 2);
            // The rounded frozen gradient dies before the adapter input VJP.
            const bytes = @as(usize, count) * 4;
            if (bytes > self.base_logits.len) overflow = try Buffer.alloc(self.ctx, bytes);
            backward.input = if (overflow.len != 0) overflow else try self.base_logits.borrowRange(0, bytes);
        }
        if (mode == .weights or mode == .joint) backward.weights = .{ .a = self.a.gradient, .b = self.b.gradient };
        const rule = if (mode != .score) try linear_lora.validate(backward) else null;
        const lowering = linear_lora.Lowering{ .split_k = self.split_k, .ctx = self.ctx, .blas = self.blas, .workspace = self.workspace };
        const reg = std.EnumArray(regions.Readout, Buffer).init(.{
            .x = batch.f32,
            .frozen = self.merged_head orelse self.head orelse .{},
            .a = self.a.values,
            .b = self.b.values,
            .labels = batch.targets,
            .policy = .{},
            .cached = batch.projected,
            .base = self.base_logits,
            .rank = self.rank_rows,
            .delta = self.delta,
            .seed = self.delta,
            .frozen_dx = output,
            .dz = self.rank_gradient,
            .db = self.b.gradient,
            .da = self.a.gradient,
            .dx = backward.input,
            .combined = output,
        });
        var loss: ?f64 = null;
        errdefer self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for (program.steps()) |step| {
            const dst = reg.get(step.dst);
            const lhs = reg.get(step.args[0]);
            const rhs = reg.get(step.args[1]);
            switch (step.op) {
                .frozen_projection => if (self.projection == .uncapped_f32)
                    try self.blas.matmulF32WeightF32OutWithWorkspace(self.ctx, dst, lhs, rhs, self.workspace, batch.rows, self.hidden, self.vocab)
                else
                    try self.blas.matmulBf16WeightF32Out(self.ctx, dst, batch.bf16, rhs, self.workspace, batch.rows, self.hidden, self.vocab),
                .linear => {
                    const inner = step.dst == .rank;
                    if (!inner and self.merged_head != null) {
                        try self.loss.zeroF32(self.ctx, dst, try std.math.mul(u32, batch.rows, self.vocab));
                        continue;
                    }
                    try self.blas.matmulF32WeightF32OutWithWorkspace(self.ctx, dst, lhs, rhs, self.workspace, batch.rows, if (inner) self.hidden else self.rank, if (inner) self.rank else self.vocab);
                },
                .vocabulary_loss_vjp => loss = try self.readLoss(batch.rows, lhs, rhs, reg.get(step.args[2])),
                .frozen_projection_vjp => if (self.projection == .uncapped_f32) {
                    // dX = dLogits @ W, in the same precision as the forward.
                    const dense = graph.Linear{ .rows = batch.rows, .inputs = self.hidden, .outputs = self.vocab };
                    try lowering.contract(.dx, dense.inputGradient(), dst, lhs, rhs);
                } else {
                    const rounded = try self.base_logits.borrowRange(0, @as(usize, logit_count) * 2);
                    try self.loss.convertF32(self.ctx, rounded, lhs, logit_count);
                    _ = try self.blas.matmulBf16WeightInputGradientF32OutWithTuning(self.ctx, dst, rounded, rhs, self.workspace, batch.rows, self.hidden, self.vocab, .{});
                },
                .linear_input_vjp, .linear_weight_vjp => switch (step.dst) {
                    inline .dz, .db, .da, .dx => |name| {
                        if (name == .dx and self.merged_head != null) continue;
                        const target = comptime std.meta.stringToEnum(graph.LowRank.Target, @tagName(name)).?;
                        try lowering.contract(target, rule.?.product(target), dst, lhs, rhs);
                    },
                    else => unreachable,
                },
                .accumulate => if (self.merged_head == null) try self.loss.accumulateF32(self.ctx, lhs, rhs, count),
                else => unreachable,
            }
        }
        if (features) try self.ctx.synchronize();
        return loss orelse error.InvalidTrainingGraph;
    }

    pub fn train(self: *Trainer, batch: Batch, step: u32, rate: f64) !struct { loss: f64, gradient_norm: f64 } {
        if (step == 0 or step > 16777216 or !validLearningRate(rate)) return error.InvalidOptimizerState;
        var region = HeadUpdate{ .trainer = self, .batch = batch, .step = step, .rate = rate };
        const result = try graph.Update.single(&region);
        return .{ .loss = result.loss, .gradient_norm = result.gradient_norm };
    }

    pub fn gradientNorm(self: *Trainer) !f64 {
        const norms = try self.gradientNorms(null);
        return norms.head;
    }

    /// GEMM workspace is idle during reduction. Combine all device scalars
    /// into one readback while retaining the original head-first FP64 norm.
    pub fn gradientNorms(self: *Trainer, extra: ?Buffer) !struct { head: f64, extra: f64 } {
        const bytes: usize = if (extra != null) 12 else 8;
        const gradients = [_]Buffer{ self.a.gradient, self.b.gradient, extra orelse .{} };
        const results = try self.norm_plan.run(&self.math, self.ctx, gradients[0 .. bytes / 4], self.workspace);
        const host = self.host.bytes()[0..bytes];
        try results.copyToHost(self.ctx, host);
        try self.ctx.synchronize();
        const norms = std.mem.bytesAsSlice(f32, host);
        for (norms) |value| if (!std.math.isFinite(value)) return error.NonFiniteTrainingGradient;
        return .{ .head = @sqrt(@as(f64, norms[0]) * norms[0] + @as(f64, norms[1]) * norms[1]), .extra = if (extra != null) norms[2] else 0 };
    }

    pub fn update(self: *Trainer, step: u32, rate: f64) !void {
        try self.optimizer.run(self.ctx, 2, .{ self.a, self.b }, step, rate, null, 1);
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

const regions = graph.regions;
const graph = @import("ml").graph.training;

const HeadUpdate = struct {
    trainer: *Trainer,
    batch: Batch,
    step: u32,
    rate: f64,

    pub fn lossAndVjp(self: *@This(), _: usize) !f64 {
        return self.trainer.runReadout(self.batch, self.trainer.head_plan.readout, .{});
    }
    pub fn reduce(self: *@This(), comptime op: graph.Reduction) !void {
        if (op != .mean) @compileError("expected mean of independent gradients");
        const t = self.trainer;
        if (t.group) |group| try group.average([_]Buffer{ t.a.gradient, t.b.gradient });
    }
    pub fn norm(self: *@This()) !f64 {
        return self.trainer.gradientNorm();
    }
    pub fn apply(self: *@This()) !void {
        try self.trainer.update(self.step, self.rate);
        try self.trainer.ctx.synchronize();
    }
};

/// Reuse immutable F32 vocabulary projections across shuffled updates. The
/// caller supplies stable training row IDs, never evaluation IDs. Full and
/// short batches get separate slots because cuBLASLt can round them differently.
/// Neither the values nor their validity bits are checkpoint state.
pub const ProjectionCache = struct {
    table: Buffer = .{},
    valid: []bool = &.{},
    row_count: usize = 0,
    hits: usize = 0,

    pub fn init(a: std.mem.Allocator, trainer: *Trainer, rows: usize, budget: usize) !ProjectionCache {
        if (budget == 0 or rows == 0 or trainer.world.size != 1 or trainer.projection != .uncapped_f32 or
            trainer.head == null or trainer.merged_head != null) return .{};
        if (trainer.cached_weights != null) return error.InvalidShape;
        const stride = @as(usize, trainer.vocab) * @sizeOf(f32);
        if (rows > budget / stride) return .{};
        const available = (try trainer.ctx.memoryInfo()).free_bytes;
        const capacity = @min(budget, available / 2) / stride;
        if (rows > capacity) return .{};
        // Prefer full batches if a second table would exceed the budget.
        const slots_needed = if (rows % trainer.max_rows != 0 and rows <= capacity / 2) rows * 2 else rows;
        const bytes = slots_needed * stride;
        var table = Buffer.alloc(trainer.ctx, bytes) catch |err| switch (err) {
            error.CudaMemoryLimitExceeded => return .{},
            else => return err,
        };
        errdefer table.free(trainer.ctx);
        const valid = a.alloc(bool, slots_needed) catch {
            table.free(trainer.ctx);
            return .{};
        };
        errdefer a.free(valid);
        @memset(valid, false);
        trainer.cached_weights = try trainer.head_plan.lowerReadout(a, true, .{
            .linear = .{ .rows = trainer.max_rows, .inputs = trainer.hidden, .outputs = trainer.vocab },
            .rank = trainer.rank,
        });
        return .{ .table = table, .valid = valid, .row_count = rows };
    }

    pub fn deinit(self: *ProjectionCache, a: std.mem.Allocator, trainer: *Trainer) void {
        if (self.table.len == 0) return;
        trainer.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.table.free(trainer.ctx);
        a.free(self.valid);
        trainer.cached_weights = null;
        self.* = .{};
    }

    fn offset(self: ProjectionCache, trainer: *const Trainer, n: usize) ?usize {
        if (n == 0 or self.row_count == 0) return null;
        if (n == trainer.max_rows) return 0;
        if (self.valid.len > self.row_count and n == self.row_count % trainer.max_rows) return self.row_count;
        return null;
    }

    /// The frozen projection remains live after a score or weight-only VJP.
    /// Missing row/shape pairs are filled by the first batch that needs them.
    pub fn remember(self: *ProjectionCache, trainer: *Trainer, ids: []const usize) !void {
        const start = self.offset(trainer, ids.len) orelse return;
        const stride = @as(usize, trainer.vocab) * @sizeOf(f32);
        try trainer.ctx.makeCurrent();
        for (ids, 0..) |id, i| {
            if (id >= self.row_count) return error.InvalidShape;
            if (self.valid[start + id]) continue;
            const dst = try self.table.borrowRange((start + id) * stride, stride);
            try dst.copyFromCurrentDevice(trainer.ctx, try trainer.base_logits.borrowRange(i * stride, stride), stride);
            self.valid[start + id] = true;
        }
    }

    /// Return a borrowed view in the existing projection scratch. All copies
    /// and consumers use the trainer stream, including on a cache miss.
    pub fn gather(self: *ProjectionCache, trainer: *Trainer, ids: []const usize) !Buffer {
        const start = self.offset(trainer, ids.len) orelse return .{};
        for (ids) |id| {
            if (id >= self.row_count) return error.InvalidShape;
            if (!self.valid[start + id]) return .{};
        }
        const stride = @as(usize, trainer.vocab) * @sizeOf(f32);
        try trainer.ctx.makeCurrent();
        for (ids, 0..) |id, i| {
            const dst = try trainer.base_logits.borrowRange(i * stride, stride);
            try dst.copyFromCurrentDevice(trainer.ctx, try self.table.borrowRange((start + id) * stride, stride), stride);
        }
        self.hits += 1;
        return trainer.base_logits;
    }
};
