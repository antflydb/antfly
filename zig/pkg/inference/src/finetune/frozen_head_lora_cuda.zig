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
    base_logits: Buffer = .{},
    delta: Buffer = .{},
    rank_rows: Buffer = .{},
    rank_gradient: Buffer = .{},
    loss_rows: Buffer = .{},
    scratch: Buffer = .{},
    host: cuda.HostBuffer = .{},
    /// The planned optimizer step (`enablePlan`): null keeps the direct one.
    planned: ?*Planned = null,
    /// Clip the gradient norm of each planned update to this bound (0: no
    /// clipping), on the device (`training_controls.Config.clipScale`).
    max_grad_norm: f32 = 0,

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
            .optimizer = try slots.Update.init(allocator),
            .math = try TrainingMath.init(ctx),
            .norm_plan = .{ .enabled = false },
            .head = head,
            .hidden = hidden,
            .vocab = vocab,
            .rank = rank,
            .max_rows = max_rows,
            .projection = projection,
        };
        errdefer self.deinit();
        for (std.meta.tags(regions.ReadoutMode)) |mode| {
            if ((mode == .features or mode == .joint) and (head == null or projection == .uncapped_f32)) continue;
            self.plans.set(mode, try regions.readout(allocator, mode, head == null, .{
                .linear = .{ .rows = max_rows, .inputs = hidden, .outputs = vocab },
                .rank = rank,
            }));
        }
        const initial = try allocator.alloc(f32, a_count);
        defer allocator.free(initial);
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        const bound = 1.0 / @sqrt(@as(f32, @floatFromInt(hidden)));
        for (initial) |*value| value.* = (2 * random.float(f32) - 1) * bound;
        self.a = try Parameter.init(allocator, ctx, a_count, initial);
        self.b = try Parameter.init(allocator, ctx, b_count, null);
        const Slot = enum { workspace, rank_rows, rank_gradient, delta, base, loss };
        const plan = try cuda.WorkspaceLayout(Slot).initAligned(.init(.{
            .workspace = 8 * 1024 * 1024,
            .rank_rows = rank_bytes,
            .rank_gradient = rank_bytes,
            .delta = logits_bytes,
            .base = if (head != null) logits_bytes else 0,
            .loss = @as(usize, max_rows) * 4,
        }), 16);
        self.scratch = try Buffer.alloc(ctx, plan.bytes);
        const views = try plan.bindNamed(self.scratch);
        self.workspace = views.get(.workspace);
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
        if (self.planned) |planned| planned.destroy();
        self.planned = null;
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
        if (self.planned) |planned| return (try planned.run(self, batch, .score, .{}, 0, 0)).loss;
        return self.runReadout(batch, .score, .{});
    }

    fn lossSchedule(self: *const Trainer) ops.TrainingLossSchedule {
        return switch (self.projection) {
            .uncapped_f32 => .uncapped,
            .softcapped_bf16 => |cap| if (self.blas.training_classic_bf16 != null and self.vocab >= 65536 and std.math.isFinite(1.0 / cap)) .wide_log_softmax else .fused,
        };
    }

    fn readLoss(self: *Trainer, rows: u32, delta: Buffer, base: Buffer, targets: Buffer) !f64 {
        const cap: f32 = switch (self.projection) {
            .uncapped_f32 => 1,
            .softcapped_bf16 => |value| value,
        };
        try self.loss.lossAndVjp(self.ctx, delta, self.loss_rows, base, targets, rows, self.vocab, cap, switch (self.lossSchedule()) {
            .uncapped => .uncapped,
            .fused => .fused,
            .wide_log_softmax => .wide_log_softmax,
        });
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
    /// supervised vocabulary loss. The frozen BF16 contraction reads rounded
    /// logit gradients and accumulates to F32. The LoRA branch stays F32.
    pub fn seedFeatureGradient(self: *Trainer, batch: Batch, output: Buffer) !f64 {
        if (self.planned) |planned| return (try planned.run(self, batch, .features, output, 0, 0)).loss;
        return self.runReadout(batch, .features, output);
    }

    pub fn seedTrainingGradient(self: *Trainer, batch: Batch, output: Buffer) !f64 {
        if (self.planned) |planned| return (try planned.run(self, batch, .joint, output, 0, 0)).loss;
        return self.runReadout(batch, .joint, output);
    }

    fn runReadout(self: *Trainer, batch: Batch, mode: regions.ReadoutMode, output: Buffer) !f64 {
        const program = if (self.plans.getPtrConst(mode).*) |*plan| plan else return error.UnsupportedFeatureAdjoint;
        if (batch.rows == 0 or batch.rows > self.max_rows or (self.head != null and batch.projected.len != 0)) return error.InvalidShape;
        const features = mode == .features or mode == .joint;
        const count = if (features) try std.math.mul(u32, batch.rows, self.hidden) else 0;
        const logit_count = if (features) try std.math.mul(u32, batch.rows, self.vocab) else 0;
        var overflow: Buffer = .{};
        defer overflow.free(self.ctx);
        var backward = self.adapterAdjoint(batch);
        if (features) {
            try cuda.validateRegions(3, .{ batch.bf16, batch.f32, output }, .{
                @as(usize, count) * 2, @as(usize, count) * 4, @as(usize, count) * 4,
            }, .{ 2, 4, 4 }, 2);
            // The rounded frozen gradient dies before the adapter input VJP.
            const bytes = @as(usize, count) * 4;
            if (bytes > self.base_logits.len) overflow = try Buffer.alloc(self.ctx, bytes);
            backward.input = if (overflow.len != 0) overflow else try self.base_logits.borrowRange(0, bytes);
        }
        if (mode == .weights or mode == .joint) backward.weights = .{ .a = self.a.gradient, .b = self.b.gradient };
        const rule = if (mode != .score) try linear_lora.validate(backward) else null;
        const lowering = linear_lora.Lowering{ .ctx = self.ctx, .blas = self.blas, .workspace = self.workspace };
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
                .frozen_projection_vjp => {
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

    /// Run each later `train` as one planned step over `compute`, whose
    /// context must be this trainer's: parameters, moments, gradients and
    /// scratch stay plan-pinned across steps, the step count, gradient norms
    /// and finite checks stay on the device, and the one host read is the
    /// step's losses and norms at its end, so CUDA relaunches its frames.
    /// Scoring and the feature and joint readouts run on the same plan.
    pub fn enablePlan(self: *Trainer, allocator: std.mem.Allocator, compute: *CudaCompute) !void {
        if (&compute.ctx != self.ctx) return error.InvalidTrainingBackend;
        if (self.planned != null) return;
        self.planned = try Planned.create(allocator, self, compute);
    }

    pub fn train(self: *Trainer, batch: Batch, step: u32, rate: f64) !struct { loss: f64, gradient_norm: f64 } {
        if (step == 0 or step > 16777216 or !validLearningRate(rate)) return error.InvalidOptimizerState;
        if (self.planned) |planned| {
            const result = try planned.run(self, batch, .weights, .{}, step, @floatCast(rate));
            return .{ .loss = result.loss, .gradient_norm = result.gradient_norm };
        }
        var region = HeadUpdate{ .trainer = self, .batch = batch, .step = step, .rate = rate };
        defer if (region.window) |*w| w.deinit(self.ctx);
        const result = if (self.max_grad_norm > 0) try (graph.Update{}).execute(&region) else try graph.Update.single(&region);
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
const ops = @import("../ops/ops.zig");
const CudaCompute = cuda_readout.CudaCompute;
const cuda_readout = @import("../ops/cuda/cuda_compute.zig");
const plan_mod = @import("../plan/root.zig");

/// The frozen-readout step on plans: every kernel of `Trainer.train` is a
/// `ComputeBackend` entry launching the trainer's own modules, recorded by a
/// `PlanCompute` and relaunched as frames once recorded.
const Planned = struct {
    allocator: std.mem.Allocator,
    compute: *CudaCompute,
    eager: ops.ComputeBackend,
    plan: *plan_mod.PlanCompute,
    /// Plan-pinned tensors of the wrapped backend and their wraps.
    raw: std.EnumArray(Pin, ?ops.CT) = .initFill(null),
    wrapped: std.EnumArray(Pin, ?ops.CT) = .initFill(null),
    /// [norm a, norm b, loss rows...] F32, then three u32 state words.
    status: Buffer = .{},
    /// The device's applied-step count, mirrored: a `train` whose step is
    /// not the next one (a resumed run) rewrites the device count first.
    device_step: u32 = 0,
    /// Batch operands wrapped once per device range and kept for the plan's
    /// life, so a step allocates nothing for its inputs.
    operands: std.AutoHashMapUnmanaged([2]usize, Operand) = .empty,

    const Pin = enum { a, b, da, db, ma, mb, va, vb, workspace, partial, base, rank, delta, dz, frozen, state, status, norms, losses };

    fn create(allocator: std.mem.Allocator, t: *Trainer, compute: *CudaCompute) !*Planned {
        const self = try allocator.create(Planned);
        errdefer allocator.destroy(self);
        self.* = .{ .allocator = allocator, .compute = compute, .eager = compute.computeBackend(), .plan = undefined };
        const status_floats = 2 + @as(usize, t.max_rows);
        self.status = try Buffer.alloc(t.ctx, status_floats * 4 + 16);
        errdefer self.status.free(t.ctx);
        self.plan = try plan_mod.PlanCompute.create(allocator, self.eager, plan_mod.optionsFor(&self.eager));
        errdefer self.plan.destroy();
        errdefer self.releasePins();
        const state = try self.status.borrowRange(status_floats * 4, 16);
        try state.copyFromHost(t.ctx, std.mem.sliceAsBytes(&[_]u32{ 0, 0, 0, 0 }));
        try t.ctx.synchronize();
        const views = std.EnumArray(Pin, Buffer).init(.{
            .a = t.a.values,
            .b = t.b.values,
            .da = t.a.gradient,
            .db = t.b.gradient,
            .ma = t.a.first_moment,
            .mb = t.b.first_moment,
            .va = t.a.second_moment,
            .vb = t.b.second_moment,
            .workspace = t.workspace,
            .partial = try t.workspace.borrowRange(256, t.workspace.len - 256),
            .base = t.base_logits,
            .rank = t.rank_rows,
            .delta = t.delta,
            .dz = t.rank_gradient,
            .frozen = t.head orelse .{},
            .state = state,
            .status = try self.status.borrowRange(0, status_floats * 4),
            .norms = try self.status.borrowRange(0, 8),
            .losses = try self.status.borrowRange(8, @as(usize, t.max_rows) * 4),
        });
        for (std.meta.tags(Pin)) |slot| {
            const view = views.get(slot);
            if (view.len == 0) continue;
            const raw = try compute.borrowDeviceBytes(view.ptr, view.len);
            self.raw.set(slot, raw);
            self.wrapped.set(slot, try self.plan.adopt(raw));
        }
        cuda_readout.bindTrainingReadout(compute, .{ .blas = t.blas, .loss = &t.loss, .math = &t.math, .adamw = &t.optimizer.module });
        return self;
    }

    fn releasePins(self: *Planned) void {
        const cb = self.plan.backend();
        var it = self.operands.valueIterator();
        while (it.next()) |value| {
            if (value.wrapped) |w| cb.free(w);
            if (value.raw) |r| self.eager.free(r);
        }
        self.operands.deinit(self.allocator);
        self.operands = .empty;
        for (std.meta.tags(Pin)) |slot| {
            if (self.wrapped.get(slot)) |w| cb.free(w);
            if (self.raw.get(slot)) |r| self.eager.free(r);
        }
        self.wrapped = .initFill(null);
        self.raw = .initFill(null);
    }

    fn destroy(self: *Planned) void {
        cuda_readout.bindTrainingReadout(self.compute, null);
        self.releasePins();
        self.plan.destroy();
        self.status.free(&self.compute.ctx);
        self.allocator.destroy(self);
    }

    fn pin(self: *const Planned, p: Pin) !ops.CT {
        return self.wrapped.get(p) orelse error.InvalidShape;
    }

    /// One step's batch operand: named by its device range, so the same
    /// batch buffers read the same in every step that uses them.
    const Operand = struct {
        raw: ?ops.CT = null,
        wrapped: ?ops.CT = null,
    };

    fn operand(self: *Planned, region: Buffer) !Operand {
        if (region.len == 0) return .{};
        const slot = try self.operands.getOrPut(self.allocator, .{ region.ptr, region.len });
        if (slot.found_existing) return slot.value_ptr.*;
        errdefer _ = self.operands.remove(.{ region.ptr, region.len });
        const raw = try self.compute.borrowDeviceBytes(region.ptr, region.len);
        errdefer self.eager.free(raw);
        var role = std.hash.Wyhash.init(0x7374657062617463);
        role.update(std.mem.asBytes(&region.ptr));
        role.update(std.mem.asBytes(&region.len));
        slot.value_ptr.* = .{ .raw = raw, .wrapped = try self.plan.adoptAs(raw, role.final()) };
        return slot.value_ptr.*;
    }

    /// One readout of `mode` on the plan. `.weights` ends with the gradient
    /// norms and the gated, device-stepped AdamW (averaged over a
    /// data-parallel group first, clipped when `max_grad_norm` is set); the
    /// others write only the loss rows and, for features and joint, the
    /// feature cotangent `output`. One host read of the status at the end.
    fn run(self: *Planned, t: *Trainer, batch: Batch, mode: regions.ReadoutMode, output: Buffer, step_number: u32, rate: f32) !struct { loss: f64, gradient_norm: f64 } {
        const program = if (t.plans.getPtrConst(mode).*) |*p| p else return error.UnsupportedFeatureAdjoint;
        if (batch.rows == 0 or batch.rows > t.max_rows or (t.head != null and batch.projected.len != 0)) return error.InvalidShape;
        const features = mode == .features or mode == .joint;
        const count: usize = if (features) try std.math.mul(u32, batch.rows, t.hidden) else 0;
        if (features) {
            try cuda.validateRegions(3, .{ batch.bf16, batch.f32, output }, .{ count * 2, count * 4, count * 4 }, .{ 2, 4, 4 }, 2);
            // The adapter input VJP and the rounded frozen gradient share the
            // dead frozen logits.
            if (count * 4 > t.base_logits.len) return error.InvalidShape;
        }
        const update = mode == .weights;
        if (update and step_number != self.device_step + 1) {
            // A resumed or restarted schedule: the device count follows it.
            const state = try self.status.borrowRange((2 + @as(usize, t.max_rows)) * 4, 16);
            try state.copyFromHost(t.ctx, std.mem.sliceAsBytes(&[_]u32{ step_number - 1, 0, 0, 0 }));
            try t.ctx.synchronize();
            self.device_step = step_number - 1;
        }
        var adjoint = t.adapterAdjoint(batch);
        if (mode == .weights or mode == .joint) adjoint.weights = .{ .a = t.a.gradient, .b = t.b.gradient };
        if (features) adjoint.input = try t.base_logits.borrowRange(0, count * 4);
        const rule = if (mode != .score) try linear_lora.validate(adjoint) else null;
        const x = try self.operand(batch.f32);
        const x16 = try self.operand(batch.bf16);
        const labels = try self.operand(batch.targets);
        const cached = try self.operand(batch.projected);
        const merged: Operand = if (t.merged_head) |head| try self.operand(head) else .{};
        const out: Operand = if (features) try self.operand(try output.borrowRange(0, count * 4)) else .{};
        cuda_readout.bindTrainingReadout(self.compute, .{ .blas = t.blas, .loss = &t.loss, .math = &t.math, .adamw = &t.optimizer.module, .group = t.group });
        var key = std.hash.Wyhash.init(0x6672687374657031);
        for ([_]usize{
            @backingInt(mode),                   batch.rows,                    batch.f32.ptr,                       batch.bf16.ptr,
            batch.targets.ptr,                   batch.projected.ptr,           if (t.merged_head) |h| h.ptr else 0, @as(u32, @bitCast(rate)),
            @as(u32, @bitCast(t.max_grad_norm)), @intFromBool(t.group != null), if (features) output.ptr else 0,
        }) |value|
            key.update(std.mem.asBytes(&value));
        const cb = self.plan.backend();
        const rows: usize = batch.rows;
        const base = self.wrapped.get(.base);
        const reg = std.EnumArray(regions.Readout, ?ops.CT).init(.{
            .x = x.wrapped,
            .frozen = if (merged.wrapped) |m| m else self.wrapped.get(.frozen),
            .a = try self.pin(.a),
            .b = try self.pin(.b),
            .labels = labels.wrapped,
            .policy = null,
            .cached = cached.wrapped,
            .base = base,
            .rank = try self.pin(.rank),
            .delta = try self.pin(.delta),
            .seed = try self.pin(.delta),
            .frozen_dx = out.wrapped,
            .dz = try self.pin(.dz),
            .db = try self.pin(.db),
            .da = try self.pin(.da),
            .dx = if (features) base else null,
            .combined = out.wrapped,
        });
        self.plan.begin(key.final());
        var ended = false;
        errdefer if (!ended) self.plan.end() catch {};
        const workspace = try self.pin(.workspace);
        for (program.steps()) |instruction| {
            const dst = reg.get(instruction.dst);
            const lhs = reg.get(instruction.args[0]);
            const rhs = reg.get(instruction.args[1]);
            switch (instruction.op) {
                .frozen_projection => try cb.trainingGemmF32(&.{
                    .output = dst.?,
                    .lhs = if (t.projection == .uncapped_f32) lhs.? else x16.wrapped.?,
                    .rhs = rhs.?,
                    .workspace = workspace,
                    .kind = if (t.projection == .uncapped_f32) .weight_f32 else .weight_bf16,
                    .m = rows,
                    .k = t.hidden,
                    .n = t.vocab,
                }),
                .linear => {
                    const inner = instruction.dst == .rank;
                    if (!inner and t.merged_head != null) {
                        try cb.trainingGemmF32(&.{ .output = dst.?, .lhs = dst.?, .rhs = dst.?, .workspace = workspace, .kind = .zero, .m = rows, .n = t.vocab, .k = 0 });
                        continue;
                    }
                    try cb.trainingGemmF32(&.{ .output = dst.?, .lhs = lhs.?, .rhs = rhs.?, .workspace = workspace, .kind = .weight_f32, .m = rows, .k = if (inner) t.hidden else t.rank, .n = if (inner) t.rank else t.vocab });
                },
                .vocabulary_loss_vjp => try cb.trainingVocabularyLossF32(&.{
                    .seed = lhs.?,
                    .losses = try self.pin(.losses),
                    .base = rhs.?,
                    .targets = reg.get(instruction.args[2]).?,
                    .rows = rows,
                    .width = t.vocab,
                    .cap = switch (t.projection) {
                        .uncapped_f32 => 1,
                        .softcapped_bf16 => |cap| cap,
                    },
                    .schedule = t.lossSchedule(),
                }),
                .frozen_projection_vjp => try cb.trainingGemmF32(&.{ .output = dst.?, .lhs = lhs.?, .rhs = rhs.?, .workspace = workspace, .scratch = base.?, .kind = .input_gradient_bf16, .m = rows, .k = t.hidden, .n = t.vocab }),
                .linear_input_vjp, .linear_weight_vjp => switch (instruction.dst) {
                    inline .dz, .db, .da, .dx => |name| {
                        if (name == .dx and t.merged_head != null) continue;
                        const target = comptime std.meta.stringToEnum(graph.LowRank.Target, @tagName(name)).?;
                        const product = rule.?.product(target);
                        try cb.trainingGemmF32(&.{ .output = dst.?, .lhs = lhs.?, .rhs = rhs.?, .workspace = workspace, .kind = .contract, .m = product.m, .n = product.n, .k = product.k, .transpose_left = product.transpose_left });
                    },
                    else => return error.InvalidTrainingGraph,
                },
                .accumulate => if (t.merged_head == null) try cb.trainingGemmF32(&.{ .output = dst.?, .lhs = reg.get(instruction.args[1]).?, .rhs = dst.?, .workspace = workspace, .kind = .accumulate, .m = rows, .n = t.hidden, .k = 0 }),
                else => return error.InvalidTrainingGraph,
            }
        }
        if (update) {
            const gradients = [_]ops.CT{ try self.pin(.da), try self.pin(.db) };
            if (t.group != null) try cb.trainingAllReduceF32(&.{ .tensors = &gradients });
            try cb.trainingNormsF32(&.{ .gradients = &gradients, .results = try self.pin(.norms), .workspace = try self.pin(.partial) });
            try cb.trainingAdamWStepF32(&.{
                .weights = &.{ try self.pin(.a), try self.pin(.b) },
                .grads = &gradients,
                .m = &.{ try self.pin(.ma), try self.pin(.mb) },
                .v = &.{ try self.pin(.va), try self.pin(.vb) },
                .state = try self.pin(.state),
                .checks = try self.pin(.status),
                .check_count = 2 + rows,
                .rate = rate,
                .norm_count = if (t.max_grad_norm > 0) 2 else 0,
                .max_norm = t.max_grad_norm,
            });
        }
        const host = try cb.toFloat32(try self.pin(.status), self.allocator);
        defer self.allocator.free(host);
        ended = true;
        try self.plan.end();
        const losses = host[2 .. 2 + rows];
        var total: f64 = 0;
        var finite = true;
        for (losses) |nll| {
            if (!std.math.isFinite(nll)) finite = false;
            total += nll;
        }
        // A non-finite check skipped the update on the device: the slots are
        // unchanged and the step count did not advance.
        if (!finite) return error.NonFiniteTrainingLoss;
        if (!update) return .{ .loss = total / @as(f64, @floatFromInt(rows)), .gradient_norm = 0 };
        if (!std.math.isFinite(host[0]) or !std.math.isFinite(host[1])) return error.NonFiniteTrainingGradient;
        self.device_step = step_number;
        return .{
            .loss = total / @as(f64, @floatFromInt(rows)),
            .gradient_norm = @sqrt(@as(f64, host[0]) * host[0] + @as(f64, host[1]) * host[1]),
        };
    }
};

const HeadUpdate = struct {
    trainer: *Trainer,
    batch: Batch,
    step: u32,
    rate: f64,
    scale: f32 = 1,
    window: ?@import("cuda_gradient_window.zig").Window(2) = null,

    pub fn lossAndVjp(self: *@This(), _: usize) !f64 {
        return self.trainer.runReadout(self.batch, .weights, .{});
    }
    pub fn reduce(self: *@This(), comptime op: graph.Reduction) !void {
        if (op != .mean) @compileError("expected mean of independent gradients");
        const t = self.trainer;
        if (t.group) |group| try group.average([_]Buffer{ t.a.gradient, t.b.gradient });
    }
    pub fn norm(self: *@This()) !f64 {
        return self.trainer.gradientNorm();
    }
    pub fn accumulate(_: *@This(), _: usize, _: usize) !void {}
    /// The host clip: `training_controls.Config.clipScale`, then an in-place
    /// gradient scale before the update.
    pub fn clip(self: *@This(), gradient_norm: f64) !f32 {
        const t = self.trainer;
        self.scale = try (@import("training_controls.zig").Config{ .max_grad_norm = t.max_grad_norm }).clipScale(gradient_norm);
        self.window = try @import("cuda_gradient_window.zig").Window(2).init(std.heap.page_allocator, t.ctx, .{ t.a.gradient, t.b.gradient }, false, true);
        return self.scale;
    }
    pub fn apply(self: *@This()) !void {
        const t = self.trainer;
        if (self.window) |*w| {
            try t.optimizer.run(t.ctx, 2, .{ t.a, t.b }, self.step, self.rate, w, self.scale);
        } else try t.update(self.step, self.rate);
        try self.trainer.ctx.synchronize();
    }
};
