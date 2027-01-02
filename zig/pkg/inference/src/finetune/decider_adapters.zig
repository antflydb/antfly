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

//! Train the last Decider feed-forward block on the exact readout positions.
//! Everything before this boundary is frozen, so each prompt's residual can
//! be cached across optimizer steps. All subsequent operations are on tape.
const std = @import("std");
const ml = @import("ml").graph;
const ops = @import("../ops/ops.zig");
const tracing = @import("../graph/tracing_compute.zig");
const seeded = @import("../graph/seeded_training.zig");
const Input = @import("../graph/interpreter.zig").RuntimeInput;
const controller = @import("seeded_gradient_trainer.zig");
const checkpoint = @import("safetensors_checkpoint.zig");
const train = @import("decider_training.zig");
const decider = @import("../models/decider.zig");
const TailShape = @import("../architectures/session_factory.zig").DeciderTailShape;
const Staging = @import("checkpoint_publication.zig").OwnedStagingDir;
const LoRALayer = @import("lora_adapter_set.zig").LoRALayer;
const A = std.mem.Allocator;
const CT = ops.CT;
const ReductionDevice = @import("../ops/resident_program_ops.zig").CudaReduction.Device;

const Tail = struct {
    shape: TailShape,
    reduction: ReductionDevice,
    projections: []const []const u8,
    pre_norm: []const u8,
    final_norm: []const u8,
    options: u32,
    frozen: std.StringHashMap(CT),

    fn init(a: A, cb: *ops.ComputeBackend, head: *const decider.Head, shape: TailShape, options: u32, reduction: ReductionDevice) !Tail {
        const prefix = "language_model";
        const layer = try std.fmt.allocPrint(a, "{s}.layers.{d}", .{ prefix, shape.layer });
        const suffixes: []const []const u8 = &.{ "gate_proj", "up_proj", "down_proj" };
        const names = try a.alloc([]const u8, suffixes.len);
        for (suffixes, names) |suffix, *name| name.* = try std.fmt.allocPrint(a, "{s}.mlp.{s}.weight", .{ layer, suffix });
        var tail = Tail{
            .shape = shape,
            .reduction = reduction,
            .options = options,
            .projections = names,
            .pre_norm = try std.fmt.allocPrint(a, "{s}.post_attention_layernorm.weight", .{layer}),
            .final_norm = try std.fmt.allocPrint(a, "{s}.norm.weight", .{prefix}),
            .frozen = std.StringHashMap(CT).init(a),
        };
        errdefer tail.deinit(cb);
        for (names, 0..) |name, i| {
            const dim = tail.dimensions(i);
            try tail.bindFrozen(cb, name, &.{ @intCast(dim[1]), @intCast(dim[0]) }, false);
        }
        for ([_][]const u8{ tail.pre_norm, tail.final_norm }) |name| try tail.bindFrozen(cb, name, &.{@intCast(shape.hidden)}, true);
        const readout = try upload(cb, head.readout[0 .. options * shape.hidden], &.{ @intCast(options), @intCast(shape.hidden) });
        errdefer cb.free(readout);
        try tail.frozen.put("readout", readout);
        return tail;
    }

    fn bindFrozen(self: *Tail, cb: *ops.ComputeBackend, name: []const u8, dims: []const i32, plus_one: bool) !void {
        const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
        const value = try @import("../ops/cuda/resident_structured.zig").frozenWeightF32(compute, name, dims, plus_one);
        errdefer cb.free(value);
        try self.frozen.put(name, value);
    }

    fn deinit(self: *Tail, cb: *ops.ComputeBackend) void {
        var it = self.frozen.valueIterator();
        while (it.next()) |v| cb.free(v.*);
        self.frozen.deinit();
    }

    fn dimensions(self: Tail, i: usize) [2]u32 {
        const s = self.shape;
        if (i + 1 == self.projections.len) return .{ s.intermediate, s.hidden };
        return .{ s.hidden, s.intermediate };
    }

    const Decision = struct {
        tail: *const Tail,
        rows: u32,

        fn norm(d: Decision, cb: *const ops.ComputeBackend, x: CT, name: []const u8) !CT {
            const w = try cb.getWeight(name);
            defer cb.free(w);
            const shape = d.tail.shape;
            return cb.rmsNorm(x, w, shape.hidden, shape.eps);
        }

        pub fn forward(d: Decision, cb: *const ops.ComputeBackend) !CT {
            const t = d.tail;
            const x = try tracing.TracingCompute.namedRuntimeInput(cb, "residual", ml.Shape.init(.f32, &.{ d.rows, t.shape.hidden }));
            defer cb.free(x);
            const normed = try d.norm(cb, x, t.pre_norm);
            defer cb.free(normed);
            var args: [4]CT = undefined;
            args[0] = normed;
            var bound: usize = 1;
            defer for (args[1..bound]) |w| cb.free(w);
            for (t.projections) |name| {
                args[bound] = try cb.getWeight(name);
                bound += 1;
            }
            const mlp = @import("../graph/training.zig").GatedMlp{
                .rows = d.rows,
                .hidden = t.shape.hidden,
                .intermediate = t.shape.intermediate,
                .layout = .swiglu,
            };
            const down = try mlp.forward(cb, args[0..bound]);
            defer cb.free(down);
            const sum = try cb.add(x, down);
            defer cb.free(sum);
            const hidden = try d.norm(cb, sum, t.final_norm);
            defer cb.free(hidden);
            const readout = try cb.getWeight("readout");
            defer cb.free(readout);
            return cb.linearNoBias(hidden, readout, d.rows, t.shape.hidden, t.options);
        }
    };

    fn graph(self: Tail, a: A, rows: u32, cfg: train.Config) !ml.lora.LoRAResult {
        var weights: [6]tracing.WeightShape = undefined;
        if (self.projections.len != 3) return error.InvalidShape;
        for (self.projections, 0..) |name, i| {
            const dim = self.dimensions(i);
            weights[i] = .{ .name = name, .shape = ml.Shape.init(.f32, &.{ dim[1], dim[0] }) };
        }
        const offset = self.projections.len;
        weights[offset] = .{ .name = self.pre_norm, .shape = ml.Shape.init(.f32, &.{self.shape.hidden}) };
        weights[offset + 1] = .{ .name = self.final_norm, .shape = ml.Shape.init(.f32, &.{self.shape.hidden}) };
        weights[offset + 2] = .{ .name = "readout", .shape = ml.Shape.init(.f32, &.{ self.options, self.shape.hidden }) };
        var tracer = try tracing.TracingCompute.initWithWeights(a, weights[0 .. offset + 3]);
        defer tracer.deinit();
        _ = try tracer.bindRuntimeInputShape("residual", ml.Shape.init(.f32, &.{ rows, self.shape.hidden }));
        _ = try tracer.captureTraining(rows, null, Decision{ .tail = &self, .rows = rows }, .forward);
        const graph_ = tracer.getGraphMut();
        // Preserve the CUDA training module's forward and backward
        // activation kernels through graph lowering.
        for (graph_.nodes.items) |*node| switch (node.op) {
            .fused_gelu_exact, .fused_silu => node.vjp_alternate = ml.null_node,
            else => {},
        };
        return ml.lora.injectLoRA(a, graph_, .{ .target_patterns = self.projections, .strict_target_patterns = true, .rank = cfg.rank, .alpha = cfg.alpha });
    }
};

fn upload(cb: *const ops.ComputeBackend, values: []const f32, shape: []const i32) !CT {
    return cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = values, .shape = shape } }, .{});
}

/// The step's backend: a `PlanCompute` over the CUDA backend. The trainer,
/// the seeded sessions and the device transaction issue every resident
/// entry through it; the frozen tail made on the CUDA backend is taken as
/// operands (`adopt_foreign`). Each batch is one forward of the plan.
pub const Planned = struct {
    plan: *plan_mod.PlanCompute,
    cb: ops.ComputeBackend,

    pub fn init(a: A, raw: *const ops.ComputeBackend) !Planned {
        var options = plan_mod.optionsFor(raw);
        options.adopt_foreign = true;
        options.earlier_by_order = true;
        // The host reads the logits and the transaction's norms mid-step,
        // so the segments run unframed, allocating from the backend as the
        // direct step does.
        options.frames = false;
        options.device_arena = false;
        const plan = try plan_mod.PlanCompute.create(a, raw.*, options);
        return .{ .plan = plan, .cb = plan.backend() };
    }

    pub fn deinit(self: *Planned) void {
        self.plan.destroy();
        self.* = undefined;
    }

    pub fn begin(self: *Planned, rows: usize, update: bool) void {
        var key = std.hash.Wyhash.init(0x6465636964657231);
        key.update(std.mem.asBytes(&rows));
        key.update(&.{@intFromBool(update)});
        self.plan.beginHostInputs(key.final());
    }
};
const plan_mod = @import("../plan/root.zig");

fn startTrainer(a: A, cb: *const ops.ComputeBackend, tail: Tail, cfg: train.Config, execution: seeded.Execution) !controller.Trainer {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var params: std.ArrayList(controller.Parameter) = .empty;
    for (tail.projections, 0..) |name, i| {
        const dim = tail.dimensions(i);
        const layer = try LoRALayer.init(tmp, tail.shape.layer, name, dim[0], dim[1], cfg.rank);
        const a_dims = try tmp.dupe(i32, &.{ @intCast(cfg.rank), @intCast(dim[0]) });
        const b_dims = try tmp.dupe(i32, &.{ @intCast(dim[1]), @intCast(cfg.rank) });
        try params.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "{s}.lora_A", .{name}), .values = layer.A, .dimensions = a_dims, .group = 0 });
        try params.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "{s}.lora_B", .{name}), .values = layer.B, .dimensions = b_dims, .group = 0 });
    }
    // Keep the configured learning rate and Adam bias corrections in FP64.
    // The transaction also validates the FP32 projection of the same group.
    const optimizer = ml.optimizers.AdamWConfig64{ .weight_decay = 0 };
    const schedule = ml.optimizers.LearningRateSchedule64{ .constant = cfg.learning_rate };
    return controller.Trainer.init(a, cb, params.items, .{
        .groups = &.{.{
            .optimizer = optimizer.cast(f32),
            .schedule = schedule.cast(f32),
            .pytorch_fused = .{ .optimizer = optimizer, .schedule = schedule },
        }},
        .max_grad_norm = 0,
        .execution = execution,
    });
}

fn saveSnapshot(a: A, cb: *const ops.ComputeBackend, trainer: *controller.Trainer, dir: []const u8, file: []const u8, gradients: []const controller.ResidentGradient) !void {
    try trainer.ensureHostState(null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var tensors: std.ArrayList(checkpoint.NamedTensor) = .empty;
    for (trainer.owner.regular_params.items) |slot| {
        const shape = try tmp.alloc(usize, slot.dims.len);
        for (slot.dims, shape) |dim, *out| out.* = @intCast(dim);
        try tensors.append(tmp, .{ .name = slot.name, .shape = shape, .data = slot.weights });
        for (gradients) |g| if (std.mem.eql(u8, g.name, slot.name)) {
            try tensors.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "grad.{s}", .{g.name}), .shape = shape, .data = try cb.toFloat32(g.value.tensor, tmp) });
        };
    }
    try checkpoint.save(a, try std.fs.path.join(tmp, &.{ dir, file }), tensors.items);
}

const BatchPlan = struct {
    adapted: ml.lora.LoRAResult,
    session: seeded.Session,

    fn init(a: A, tail: Tail, cfg: train.Config, rows: u32, execution: seeded.Execution) !BatchPlan {
        var adapted = try tail.graph(a, rows, cfg);
        errdefer adapted.deinit();
        const graph = &adapted.graph;
        const output = graph.outputs.items[0];
        var builder = ml.Builder.init(graph);
        const seed = try builder.parameter("decision_gradient", graph.node(output).output_shape);
        var wrt: std.ArrayList(ml.NodeId) = .empty;
        defer wrt.deinit(a);
        for (adapted.adapter.adapters.items) |adapter| try wrt.appendSlice(a, &.{ adapter.lora_a_id, adapter.lora_b_id });
        const session = try seeded.Session.init(a, graph, &.{.{ .output = output, .cotangent = seed }}, wrt.items, .{ .execution = execution, .gradient = .{ .require_all_gradients = true }, .resident = .{ .program = .{ .instruction = .{ .cuda_reduction = tail.reduction, .cuda_row_warp_order = .descending } } } });
        return .{ .adapted = adapted, .session = session };
    }

    fn deinit(self: *BatchPlan) void {
        self.session.deinit();
        self.adapted.deinit();
    }
};

const Plans = std.AutoHashMap(usize, BatchPlan);

/// One batch on `step`'s backend: one forward of the plan when planned.
fn batch(a: A, step: Step, tail: Tail, plan: *BatchPlan, trainer: *controller.Trainer, residual: []const f32, labels: []const train.Label, temperature: f64, update: bool, capture: ?[]const u8) !train.Metrics {
    const planned = step.planned orelse return batchOn(a, step.cb, tail, plan, trainer, residual, labels, temperature, update, capture);
    planned.begin(labels.len, update);
    const metrics = batchOn(a, step.cb, tail, plan, trainer, residual, labels, temperature, update, capture) catch |err| {
        planned.plan.abandon();
        return err;
    };
    try planned.plan.end();
    return metrics;
}

/// Where a step runs. The trainers always pass `planned`; a step without
/// one issues its calls on the backend directly and exists only as the
/// parity tests' reference.
pub const Step = struct {
    cb: *const ops.ComputeBackend,
    planned: ?*Planned = null,
    pub fn execution(self: Step) seeded.Execution {
        const metal = self.cb.kind() == .metal;
        if (self.planned != null) return if (metal) .planned_metal else .planned_cuda;
        return if (metal) .resident_metal else .resident_cuda;
    }
};

fn batchOn(a: A, cb: *const ops.ComputeBackend, tail: Tail, plan: *BatchPlan, trainer: *controller.Trainer, residual: []const f32, labels: []const train.Label, temperature: f64, update: bool, capture: ?[]const u8) !train.Metrics {
    const graph = &plan.adapted.graph;
    const x = try upload(cb, residual, &.{ @intCast(labels.len), @intCast(tail.shape.hidden) });
    defer cb.free(x);
    var inputs: std.ArrayList(Input) = .empty;
    defer inputs.deinit(a);
    for (graph.parameters.items) |id| {
        const name = graph.parameterName(graph.node(id));
        if (tail.frozen.get(name)) |v| try inputs.append(a, .{ .node_id = id, .value = v }) else if (std.mem.eql(u8, name, "residual")) try inputs.append(a, .{ .node_id = id, .value = x });
    }
    const identity = trainer.identity();
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    digest.update(std.mem.sliceAsBytes(residual));
    const step = seeded.StepIdentity{ .optimizer_step = identity.optimizer_step, .microbatch = identity.microbatch_step, .binding = digest.finalResult() };
    var binding = try trainer.bind(graph, null);
    var bound = true;
    defer if (bound) binding.deinit();
    try inputs.appendSlice(a, binding.inputs);
    var tape = try plan.session.forward(cb, inputs.items, step, null);
    defer tape.deinit();
    const logits = try cb.toFloat32(try tape.logits(0), a);
    defer a.free(logits);
    const gradient = try a.alloc(f32, logits.len);
    defer a.free(gradient);
    const metrics = try train.objective(logits, tail.options, labels, temperature, if (update) gradient else null);
    if (!update) return metrics;
    var decisions: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(gradient), &decisions, .{});
    try tape.sealDecisions(decisions);
    const dy = try upload(cb, gradient, &.{ @intCast(labels.len), @intCast(tail.options) });
    defer cb.free(dy);
    var back = try tape.backward(step, decisions, @floatCast(metrics.nll), &.{dy}, null);
    defer back.deinit(cb);
    binding.deinit();
    bound = false;
    const grads = try a.alloc(controller.ResidentGradient, back.parameter_ids.len);
    defer a.free(grads);
    for (grads, back.parameter_ids, back.gradients.outputs) |*g, id, value| g.* = .{ .name = graph.parameterName(graph.node(id)), .value = .{ .tensor = value } };
    const result = try trainer.submitResident(identity, @floatCast(metrics.nll), grads, null);
    try plan.session.advanceParameterEpoch();
    if (!result.optimizer_stepped) return error.MissingDeciderOptimizerUpdate;
    if (capture) |dir| {
        var buf: [64]u8 = undefined;
        try saveSnapshot(a, cb, trainer, dir, try std.fmt.bufPrint(&buf, "step-{d}.safetensors", .{result.identity.optimizer_step}), grads);
    }
    return metrics;
}

fn epoch(a: A, step: Step, tail: Tail, cfg: train.Config, plans: *Plans, trainer: *controller.Trainer, dataset: train.Dataset, temperature: f64, losses: ?*std.ArrayList(f64), dir: ?[]const u8) !train.Metrics {
    var total = train.Metrics{ .nll = 0, .correct = 0, .rows = 0 };
    while (total.rows < dataset.labels.items.len) {
        const end = @min(total.rows + cfg.batch_size, dataset.labels.items.len);
        const rows = end - total.rows;
        const plan = try plans.getOrPut(rows);
        if (!plan.found_existing) plan.value_ptr.* = BatchPlan.init(a, tail, cfg, @intCast(rows), step.execution()) catch |err| {
            _ = plans.remove(rows);
            return err;
        };
        const m = try batch(a, step, tail, plan.value_ptr, trainer, dataset.hidden.items[total.rows * tail.shape.hidden .. end * tail.shape.hidden], dataset.labels.items[total.rows..end], temperature, losses != null, dir);
        total.nll += m.nll * @as(f64, @floatFromInt(m.rows));
        total.correct += m.correct;
        total.rows = end;
        if (losses) |list| try list.append(a, m.nll);
    }
    total.nll /= @floatFromInt(total.rows);
    return total;
}

pub fn trainAdapters(a: A, io: std.Io, cfg: train.Config, collective: ?*@import("../ops/cuda/data_parallel.zig").Group, cb: *ops.ComputeBackend, shape: TailShape, head: *const decider.Head, training: train.Dataset, eval: train.Dataset) !void {
    if (cfg.rank > @min(shape.hidden, shape.intermediate)) return error.InvalidDeciderAdapterConfig;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try compute.enableResidentTrainingBlas();
    try compute.enableResidentTrainingMath();
    var tail = try Tail.init(tmp, cb, head, shape, @intCast(@max(training.optionCount(), eval.optionCount())), compute.training_math.?.reductionDevice());
    defer tail.deinit(cb);
    var plans = Plans.init(a);
    defer {
        var it = plans.valueIterator();
        while (it.next()) |plan| plan.deinit();
        plans.deinit();
    }
    // Every batch is one forward of a plan over the CUDA backend; the
    // frozen tail made on the backend is adopted as foreign operands.
    var planned = try Planned.init(a, cb);
    defer planned.deinit();
    const step = Step{ .cb = &planned.cb, .planned = &planned };
    var trainer = try startTrainer(a, step.cb, tail, cfg, step.execution());
    defer trainer.deinit();
    trainer.collective = collective;
    var stage = try Staging.create(a, io, cfg.output_dir, "training");
    defer stage.deinit();
    const temperature = head.config.temperature;
    const initial_train = try train.globalMetrics(collective, &compute.ctx, try epoch(a, step, tail, cfg, &plans, &trainer, training, temperature, null, null));
    const initial_eval = try epoch(a, step, tail, cfg, &plans, &trainer, eval, temperature, null, null);
    if (cfg.capture_trajectory) {
        try saveSnapshot(a, step.cb, &trainer, stage.path, "initial.safetensors", &.{});
        try checkpoint.save(a, try std.fs.path.join(tmp, &.{ stage.path, "features.safetensors" }), &.{
            .{ .name = "train", .shape = &.{ training.labels.items.len, shape.hidden }, .data = training.hidden.items },
            .{ .name = "eval", .shape = &.{ eval.labels.items.len, shape.hidden }, .data = eval.hidden.items },
        });
    }
    var losses: std.ArrayList(f64) = .empty;
    defer losses.deinit(a);
    const update_window = try @import("cuda_training_window.zig").Window.begin(&compute.ctx);
    for (0..cfg.epochs) |_| _ = try epoch(a, step, tail, cfg, &plans, &trainer, training, temperature, &losses, if (cfg.capture_trajectory) stage.path else null);
    try update_window.finish(&compute.ctx, losses.items.len);
    if (collective) |group| {
        try group.agree(&compute.ctx, try trainer.stateFingerprint(training.digest, null));
        if (group.world.size > 1) {
            const values = try tmp.alloc(f32, losses.items.len);
            for (values, losses.items) |*v, loss| v.* = @floatCast(loss);
            try group.hostReduce(&compute.ctx, values, .sum);
            for (losses.items, values) |*loss, v| loss.* = @as(f64, v) / @as(f64, @floatFromInt(group.world.size));
        }
    }
    const final_train = try train.globalMetrics(collective, &compute.ctx, try epoch(a, step, tail, cfg, &plans, &trainer, training, temperature, null, null));
    if (collective) |group| if (group.world.rank != 0) return;
    try saveSnapshot(a, step.cb, &trainer, stage.path, "adapter_model.safetensors", &.{});
    const final_eval = try epoch(a, step, tail, cfg, &plans, &trainer, eval, temperature, null, null);
    const report = try std.json.Stringify.valueAlloc(tmp, .{ .backend = "cuda", .method = cfg.method, .world_size = if (collective) |group| group.world.size else @as(usize, 1), .training_metrics = "global", .target_weights = tail.projections, .teacher_weight = cfg.teacher_weight, .rank = cfg.rank, .alpha = cfg.alpha, .projection_dtype = if (cfg.method == .lora and compute.strict_f32_weights) "f32" else "f16", .quantization = if (cfg.method == .qlora) "nf4-block64" else "none", .updates = trainer.identity().optimizer_step, .step_nll = losses.items, .initial_train = initial_train, .initial_eval = initial_eval, .final_train = final_train, .final_eval = final_eval }, .{ .whitespace = .indent_2 });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fs.path.join(tmp, &.{ stage.path, "report.json" }), .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("Decider CUDA {s}, {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ @tagName(cfg.method), losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "plan compute decision capture retains seeded CUDA gradients for the gated decoder" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    {
        var tail = Tail{
            .shape = .{ .layer = 1, .hidden = 16, .intermediate = 32, .eps = 1e-5 },
            .projections = &.{ "mlp.gate_proj.weight", "mlp.up_proj.weight", "mlp.down_proj.weight" },
            .pre_norm = "pre.weight",
            .final_norm = "final.weight",
            .options = 3,
            .reduction = .{ .multiprocessors = 84, .max_threads_per_multiprocessor = 1536 },
            .frozen = std.StringHashMap(CT).init(a),
        };
        defer tail.frozen.deinit();
        const cfg = train.Config{ .model_dir = "", .output_dir = "", .train_file = "", .eval_file = "", .method = .lora, .rank = 4 };
        for ([_]u32{ 1, 4 }) |rows| {
            var plan = try BatchPlan.init(a, tail, cfg, rows, .planned_cuda);
            defer plan.deinit();
            try std.testing.expectEqual(tail.projections.len * 2, plan.session.gradient_parameters.len);
            const g = &plan.adapted.graph;
            try std.testing.expect(g.node(g.outputs.items[0]).output_shape.eq(ml.Shape.init(.f32, &.{ rows, 3 })));
            try std.testing.expect(plan.session.resident != null);
        }
    }
}

/// One arm of the parity test below: `steps` updates over alternating
/// batches of 4 and 3 rows from a fixed start. Returns the step losses
/// and the final adapter weights, in parameter order.
fn parityArm(a: A, raw: *const ops.ComputeBackend, tail: Tail, cfg: train.Config, planned_arm: bool, steps: usize, losses: []f64, weights: *std.ArrayList(f32)) !void {
    var planned: ?Planned = if (planned_arm) try Planned.init(a, raw) else null;
    defer if (planned) |*p| p.deinit();
    const step = if (planned) |*p| Step{ .cb = &p.cb, .planned = p } else Step{ .cb = raw };
    var plans = Plans.init(a);
    defer {
        var it = plans.valueIterator();
        while (it.next()) |plan| plan.deinit();
        plans.deinit();
    }
    var trainer = try startTrainer(a, step.cb, tail, cfg, step.execution());
    defer trainer.deinit();
    var residual: [4 * 16]f32 = undefined;
    var labels: [4]train.Label = undefined;
    for (0..steps) |index| {
        const rows: usize = if (index % 2 == 0) 4 else 3;
        for (residual[0 .. rows * 16], 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i * 7 + index * 13 + 1))) * 0.8;
        for (labels[0..rows], 0..) |*label, row| label.* = .{ .options = 3, .target = (row + index) % 3 };
        const slot = try plans.getOrPut(rows);
        if (!slot.found_existing) slot.value_ptr.* = BatchPlan.init(a, tail, cfg, @intCast(rows), step.execution()) catch |err| {
            _ = plans.remove(rows);
            return err;
        };
        const metrics = try batch(a, step, tail, slot.value_ptr, &trainer, residual[0 .. rows * 16], labels[0..rows], 1.0, true, null);
        losses[index] = metrics.nll;
    }
    try trainer.ensureHostState(null);
    for (trainer.owner.regular_params.items) |param| try weights.appendSlice(a, param.weights);
    if (planned) |*p| {
        try std.testing.expect(p.plan.usedUnsupported() == null);
        std.debug.print("Decider planned arm: {d} forwards, {d} nodes, {d} eager calls\n", .{ p.plan.stats.forwards, p.plan.stats.nodes, p.plan.stats.eager_calls });
    }
}

test "Decider CUDA adapters planned step matches the resident step bit for bit" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    try device.backend.enableResidentTrainingBlas();
    try device.backend.enableResidentTrainingMath();
    const raw = device.backend.computeBackend();
    var tail = Tail{
        .shape = .{ .layer = 1, .hidden = 16, .intermediate = 32, .eps = 1e-5 },
        .projections = &.{ "mlp.gate_proj.weight", "mlp.up_proj.weight", "mlp.down_proj.weight" },
        .pre_norm = "pre.weight",
        .final_norm = "final.weight",
        .options = 3,
        .reduction = device.backend.training_math.?.reductionDevice(),
        .frozen = std.StringHashMap(CT).init(a),
    };
    defer {
        var it = tail.frozen.valueIterator();
        while (it.next()) |v| raw.free(v.*);
        tail.frozen.deinit();
    }
    var values: [32 * 16]f32 = undefined;
    for (tail.projections, 0..) |name, i| {
        const dim = tail.dimensions(i);
        const count = dim[0] * dim[1];
        for (values[0..count], 0..) |*w, j| w.* = @cos(@as(f32, @floatFromInt(j * 3 + i * 101 + 5))) * 0.25;
        try tail.frozen.put(name, try upload(&raw, values[0..count], &.{ @intCast(dim[1]), @intCast(dim[0]) }));
    }
    for ([_][]const u8{ tail.pre_norm, tail.final_norm }, 0..) |name, i| {
        for (values[0..16], 0..) |*w, j| w.* = 1 + 0.05 * @sin(@as(f32, @floatFromInt(j + i * 17)));
        try tail.frozen.put(name, try upload(&raw, values[0..16], &.{16}));
    }
    for (values[0 .. 3 * 16], 0..) |*w, j| w.* = @sin(@as(f32, @floatFromInt(j * 5 + 2))) * 0.5;
    try tail.frozen.put("readout", try upload(&raw, values[0 .. 3 * 16], &.{ 3, 16 }));
    const cfg = train.Config{ .model_dir = "", .output_dir = "", .train_file = "", .eval_file = "", .method = .lora, .rank = 4, .learning_rate = 0.01 };
    const steps = 12;
    var losses: [2][steps]f64 = undefined;
    var weights = [2]std.ArrayList(f32){ .empty, .empty };
    defer for (&weights) |*w| w.deinit(a);
    for (0..2) |arm| try parityArm(a, &raw, tail, cfg, arm == 1, steps, &losses[arm], &weights[arm]);
    for (losses[0], losses[1]) |resident, planned| try std.testing.expectEqual(@as(u64, @bitCast(resident)), @as(u64, @bitCast(planned)));
    try std.testing.expect(losses[0][steps - 1] != losses[0][steps - 3]);
    try std.testing.expectEqual(weights[0].items.len, weights[1].items.len);
    for (weights[0].items, weights[1].items) |resident, planned| try std.testing.expectEqual(@as(u32, @bitCast(resident)), @as(u32, @bitCast(planned)));
}

const built_architectures = @import("../architectures/built.zig");
