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

//! Train the last GLiDE feed-forward block on the exact readout positions.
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
const qat = @import("qat.zig");
const train = @import("glide_training.zig");
const glide = @import("../models/glide.zig");
const TailShape = @import("../architectures/session_factory.zig").GlideTailShape;
const Staging = @import("checkpoint_publication.zig").OwnedStagingDir;
const LoRALayer = @import("lora_adapter_set.zig").LoRALayer;
const A = std.mem.Allocator;
const CT = ops.CT;
const ReductionDevice = @import("../ops/resident_program_ops.zig").CudaReduction.Device;

const Tail = struct {
    schedule: ?qat.GraphSchedule = null,
    precision: qat.Precision = .f16,
    alpha: f32 = 1,
    rank: usize = 1,
    shape: TailShape,
    reduction: ReductionDevice,
    encoder: bool,
    projections: []const []const u8,
    pre_norm: []const u8,
    final_norm: []const u8,
    options: u32,
    frozen: std.StringHashMap(CT),

    fn init(a: A, cb: *ops.ComputeBackend, head: *const glide.Head, shape: TailShape, options: u32, reduction: ReductionDevice) !Tail {
        const encoder = head.config.backbone == .encoder;
        const prefix = if (encoder) "model" else "model.language_model";
        const layer = try std.fmt.allocPrint(a, "{s}.layers.{d}", .{ prefix, shape.layer });
        const suffixes: []const []const u8 = if (encoder) &.{ "Wi", "Wo" } else &.{ "gate_proj", "up_proj", "down_proj" };
        const names = try a.alloc([]const u8, suffixes.len);
        for (suffixes, names) |suffix, *name| name.* = try std.fmt.allocPrint(a, "{s}.mlp.{s}.weight", .{ layer, suffix });
        var tail = Tail{
            .shape = shape,
            .reduction = reduction,
            .encoder = encoder,
            .options = options,
            .projections = names,
            .pre_norm = try std.fmt.allocPrint(a, "{s}.{s}.weight", .{ layer, if (encoder) "mlp_norm" else "post_attention_layernorm" }),
            .final_norm = if (encoder) "model.final_norm.weight" else "model.language_model.norm.weight",
            .frozen = std.StringHashMap(CT).init(a),
        };
        errdefer tail.deinit(cb);
        for (names, 0..) |name, i| {
            const dim = tail.dimensions(i);
            try tail.bindFrozen(cb, name, &.{ @intCast(dim[1]), @intCast(dim[0]) }, false);
        }
        for ([_][]const u8{ tail.pre_norm, tail.final_norm }) |name| try tail.bindFrozen(cb, name, &.{@intCast(shape.hidden)}, !encoder);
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
        return .{ s.hidden, if (self.encoder) 2 * s.intermediate else s.intermediate };
    }

    const Decision = struct {
        tail: *const Tail,
        rows: u32,

        fn norm(d: Decision, cb: *const ops.ComputeBackend, x: CT, name: []const u8) !CT {
            const w = try cb.getWeight(name);
            defer cb.free(w);
            const shape = d.tail.shape;
            if (!d.tail.encoder) return cb.rmsNorm(x, w, shape.hidden, shape.eps);
            const zero = try cb.fromFloat32Shape(&.{0}, &.{});
            defer cb.free(zero);
            return cb.layerNorm(x, w, zero, shape.hidden, shape.eps);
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
                .layout = if (t.encoder) .packed_geglu else .swiglu,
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
        if (self.projections.len != @as(usize, if (self.encoder) 2 else 3)) return error.InvalidShape;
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

fn upload(cb: *ops.ComputeBackend, values: []const f32, shape: []const i32) !CT {
    return cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = values, .shape = shape } }, .{});
}

fn startTrainer(a: A, cb: *ops.ComputeBackend, tail: Tail, cfg: train.Config) !controller.Trainer {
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
        .execution = .resident_cuda,
    });
}

fn saveSnapshot(a: A, cb: *ops.ComputeBackend, trainer: *controller.Trainer, dir: []const u8, file: []const u8, gradients: []const controller.ResidentGradient) !void {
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

    fn init(a: A, tail: Tail, cfg: train.Config, rows: u32) !BatchPlan {
        var adapted = try tail.graph(a, rows, cfg);
        errdefer adapted.deinit();
        const graph = &adapted.graph;
        const output = graph.outputs.items[0];
        var builder = ml.Builder.init(graph);
        const seed = try builder.parameter("decision_gradient", graph.node(output).output_shape);
        var wrt: std.ArrayList(ml.NodeId) = .empty;
        defer wrt.deinit(a);
        for (adapted.adapter.adapters.items) |adapter| try wrt.appendSlice(a, &.{ adapter.lora_a_id, adapter.lora_b_id });
        const session = try seeded.Session.init(a, graph, &.{.{ .output = output, .cotangent = seed }}, wrt.items, .{ .execution = .resident_cuda, .gradient = .{ .require_all_gradients = true }, .resident = .{ .program = .{ .instruction = .{ .cuda_reduction = tail.reduction, .cuda_row_warp_order = if (tail.encoder) .ascending else .descending } } } });
        return .{ .adapted = adapted, .session = session };
    }

    fn deinit(self: *BatchPlan) void {
        self.session.deinit();
        self.adapted.deinit();
    }
};

const Plans = std.AutoHashMap(usize, BatchPlan);

fn batch(a: A, cb: *ops.ComputeBackend, tail: Tail, plan: *BatchPlan, trainer: *controller.Trainer, residual: []const f32, labels: []const train.Label, temperature: f64, update: bool, capture: ?[]const u8) !train.Metrics {
    const graph = &plan.adapted.graph;
    const x = try upload(cb, residual, &.{ @intCast(labels.len), @intCast(tail.shape.hidden) });
    defer cb.free(x);
    var inputs: std.ArrayList(Input) = .empty;
    defer inputs.deinit(a);
    var simulated: [3]?CT = @splat(null);
    defer for (simulated) |entry| {
        if (entry) |v| cb.free(v);
    };
    if (tail.schedule) |q| if (!update or q.active(trainer.identity().optimizer_step)) {
        for (tail.projections, 0..) |name, i| {
            const dim = tail.dimensions(i);
            const slots = trainer.owner.regular_params.items;
            simulated[i] = try qat.mergedOperand(a, cb, tail.frozen.get(name).?, slots[2 * i].device.?.weight, slots[2 * i + 1].device.?.weight, .{ .name = name, .rows = dim[1], .cols = dim[0], .rank = tail.rank, .alpha = tail.alpha }, q.format, tail.precision, true);
        }
    };
    for (graph.parameters.items) |id| {
        const name = graph.parameterName(graph.node(id));
        if (tail.frozen.get(name)) |v| {
            var weight = v;
            if (simulated[0] != null) for (tail.projections, 0..) |target, i| {
                if (std.mem.eql(u8, target, name)) weight = simulated[i].?;
            };
            try inputs.append(a, .{ .node_id = id, .value = weight });
        } else if (std.mem.eql(u8, name, "residual")) try inputs.append(a, .{ .node_id = id, .value = x });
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
    if (!result.optimizer_stepped) return error.MissingGlideOptimizerUpdate;
    if (capture) |dir| {
        var buf: [64]u8 = undefined;
        try saveSnapshot(a, cb, trainer, dir, try std.fmt.bufPrint(&buf, "step-{d}.safetensors", .{result.identity.optimizer_step}), grads);
    }
    return metrics;
}

fn epoch(a: A, cb: *ops.ComputeBackend, tail: Tail, cfg: train.Config, plans: *Plans, trainer: *controller.Trainer, dataset: train.Dataset, temperature: f64, losses: ?*std.ArrayList(f64), dir: ?[]const u8) !train.Metrics {
    var total = train.Metrics{ .nll = 0, .correct = 0, .rows = 0 };
    while (total.rows < dataset.labels.items.len) {
        const end = @min(total.rows + cfg.batch_size, dataset.labels.items.len);
        const rows = end - total.rows;
        const plan = try plans.getOrPut(rows);
        if (!plan.found_existing) plan.value_ptr.* = BatchPlan.init(a, tail, cfg, @intCast(rows)) catch |err| {
            _ = plans.remove(rows);
            return err;
        };
        const m = try batch(a, cb, tail, plan.value_ptr, trainer, dataset.hidden.items[total.rows * tail.shape.hidden .. end * tail.shape.hidden], dataset.labels.items[total.rows..end], temperature, losses != null, dir);
        total.nll += m.nll * @as(f64, @floatFromInt(m.rows));
        total.correct += m.correct;
        total.rows = end;
        if (losses) |list| try list.append(a, m.nll);
    }
    total.nll /= @floatFromInt(total.rows);
    return total;
}

pub fn trainAdapters(a: A, io: std.Io, cfg: train.Config, collective: ?*@import("../ops/cuda/data_parallel.zig").Group, cb: *ops.ComputeBackend, shape: TailShape, head: *const glide.Head, training: train.Dataset, eval: train.Dataset) !void {
    if (cfg.rank > @min(shape.hidden, shape.intermediate)) return error.InvalidGlideAdapterConfig;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try compute.enableResidentTrainingBlas();
    try compute.enableResidentTrainingMath();
    var tail = try Tail.init(tmp, cb, head, shape, @intCast(@max(training.optionCount(), eval.optionCount())), compute.training_math.?.reductionDevice());
    defer tail.deinit(cb);
    if (cfg.qat) |q| {
        if (shape.hidden % q.format.width() != 0 or shape.intermediate % q.format.width() != 0) return error.InvalidQatShape;
        try q.check(cfg.epochs * try std.math.divCeil(usize, training.labels.items.len, cfg.batch_size));
        tail.schedule = q;
        tail.precision = if (compute.strict_f32_weights) .f32 else .f16;
        tail.rank = cfg.rank;
        tail.alpha = cfg.alpha;
    }
    var plans = Plans.init(a);
    defer {
        var it = plans.valueIterator();
        while (it.next()) |plan| plan.deinit();
        plans.deinit();
    }
    var trainer = try startTrainer(a, cb, tail, cfg);
    defer trainer.deinit();
    trainer.collective = collective;
    var stage = try Staging.create(a, io, cfg.output_dir, "training");
    defer stage.deinit();
    const temperature = head.config.temperature;
    const initial_train = try train.globalMetrics(collective, &compute.ctx, try epoch(a, cb, tail, cfg, &plans, &trainer, training, temperature, null, null));
    const initial_eval = try epoch(a, cb, tail, cfg, &plans, &trainer, eval, temperature, null, null);
    if (cfg.capture_trajectory) {
        try saveSnapshot(a, cb, &trainer, stage.path, "initial.safetensors", &.{});
        try checkpoint.save(a, try std.fs.path.join(tmp, &.{ stage.path, "features.safetensors" }), &.{
            .{ .name = "train", .shape = &.{ training.labels.items.len, shape.hidden }, .data = training.hidden.items },
            .{ .name = "eval", .shape = &.{ eval.labels.items.len, shape.hidden }, .data = eval.hidden.items },
        });
    }
    var losses: std.ArrayList(f64) = .empty;
    defer losses.deinit(a);
    const update_window = try @import("cuda_training_window.zig").Window.begin(&compute.ctx);
    for (0..cfg.epochs) |_| _ = try epoch(a, cb, tail, cfg, &plans, &trainer, training, temperature, &losses, if (cfg.capture_trajectory) stage.path else null);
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
    const final_train = try train.globalMetrics(collective, &compute.ctx, try epoch(a, cb, tail, cfg, &plans, &trainer, training, temperature, null, null));
    if (collective) |group| if (group.world.rank != 0) return;
    try saveSnapshot(a, cb, &trainer, stage.path, "adapter_model.safetensors", &.{});
    const final_eval = try epoch(a, cb, tail, cfg, &plans, &trainer, eval, temperature, null, null);
    const report = try std.json.Stringify.valueAlloc(tmp, .{ .backend = "cuda", .method = cfg.method, .qat = cfg.qat, .qat_updates = if (cfg.qat) |q| q.count(losses.items.len) else 0, .world_size = if (collective) |group| group.world.size else @as(usize, 1), .training_metrics = "global", .backbone = head.config.backbone, .target_weights = tail.projections, .rank = cfg.rank, .alpha = cfg.alpha, .projection_dtype = if (cfg.method == .lora and compute.strict_f32_weights) "f32" else "f16", .quantization = if (cfg.method == .qlora) "nf4-block64" else "none", .updates = trainer.identity().optimizer_step, .step_nll = losses.items, .initial_train = initial_train, .initial_eval = initial_eval, .final_train = final_train, .final_eval = final_eval }, .{ .whitespace = .indent_2 });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fs.path.join(tmp, &.{ stage.path, "report.json" }), .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("GLiDE CUDA {s}, {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ @tagName(cfg.method), losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "plan compute decision capture retains seeded CUDA gradients for encoder and gated decoder" {
    const a = std.testing.allocator;
    for ([_]bool{ true, false }) |encoder| {
        var tail = Tail{
            .shape = .{ .layer = 1, .hidden = 16, .intermediate = 32, .eps = 1e-5 },
            .encoder = encoder,
            .projections = if (encoder) &.{ "mlp.Wi.weight", "mlp.Wo.weight" } else &.{ "mlp.gate_proj.weight", "mlp.up_proj.weight", "mlp.down_proj.weight" },
            .pre_norm = "pre.weight",
            .final_norm = "final.weight",
            .options = 3,
            .reduction = .{ .multiprocessors = 84, .max_threads_per_multiprocessor = 1536 },
            .frozen = std.StringHashMap(CT).init(a),
        };
        defer tail.frozen.deinit();
        const cfg = train.Config{ .model_dir = "", .output_dir = "", .train_file = "", .eval_file = "", .method = .lora, .rank = 4 };
        for ([_]u32{ 1, 4 }) |rows| {
            var plan = try BatchPlan.init(a, tail, cfg, rows);
            defer plan.deinit();
            try std.testing.expectEqual(tail.projections.len * 2, plan.session.gradient_parameters.len);
            const g = &plan.adapted.graph;
            try std.testing.expect(g.node(g.outputs.items[0]).output_shape.eq(ml.Shape.init(.f32, &.{ rows, 3 })));
            try std.testing.expect(plan.session.resident != null);
        }
    }
}
