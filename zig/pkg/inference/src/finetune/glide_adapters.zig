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
const train = @import("glide_training.zig");
const glide = @import("../models/glide.zig");
const TailShape = @import("../architectures/session_factory.zig").GlideTailShape;
const Staging = @import("checkpoint_publication.zig").OwnedStagingDir;
const LoRALayer = @import("lora_adapter_set.zig").LoRALayer;
const A = std.mem.Allocator;
const CT = ops.CT;
const ReductionDevice = @import("../ops/resident_program_ops.zig").CudaReduction.Device;

const Tail = struct {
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
        const prefix = if (encoder) "model" else if (head.config.joint) "language_model" else "model.language_model";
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
            .final_norm = if (encoder) "model.final_norm.weight" else try std.fmt.allocPrint(a, "{s}.norm.weight", .{prefix}),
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
    prefix: ?seeded.FrozenPrefix,

    fn graph(self: *BatchPlan) *ml.Graph {
        return if (self.prefix) |*frozen| &frozen.remaining.graph else &self.adapted.graph;
    }

    fn init(a: A, cb: *const ops.ComputeBackend, tail: Tail, cfg: train.Config, rows: u32, cache_bytes: usize) !BatchPlan {
        var adapted = try tail.graph(a, rows, cfg);
        errdefer adapted.deinit();
        var wrt: std.ArrayList(ml.NodeId) = .empty;
        defer wrt.deinit(a);
        for (adapted.adapter.adapters.items) |adapter| try wrt.appendSlice(a, &.{ adapter.lora_a_id, adapter.lora_b_id });
        const options = seeded.Options{ .execution = .resident_cuda, .gradient = .{ .require_all_gradients = true }, .resident = .{ .program = .{ .instruction = .{ .cuda_reduction = tail.reduction, .cuda_row_warp_order = if (tail.encoder) .ascending else .descending } } } };
        var prefix: ?seeded.FrozenPrefix = null;
        errdefer if (prefix) |*frozen| frozen.deinit();
        var g = &adapted.graph;
        if (cache_bytes != 0) {
            // Only the original input projections see frozen activations.
            // The down projection consumes the adapted product on every step.
            var cuts: std.ArrayList(ml.NodeId) = .empty;
            defer cuts.deinit(a);
            for (g.nodes.items, 0..) |node, id| {
                if (node.op != .fused_linear_no_bias) continue;
                const weight = g.node(node.inputs[1]);
                if (weight.op != .parameter) continue;
                for (tail.projections[0 .. tail.projections.len - 1]) |name| {
                    if (std.mem.eql(u8, g.parameterName(weight), name)) try cuts.append(a, @intCast(id));
                }
            }
            if (cuts.items.len != tail.projections.len - 1) return error.InvalidTrainingCut;
            prefix = try seeded.FrozenPrefix.init(a, cb, g, cuts.items, wrt.items, options.resident.program, cache_bytes);
            for (wrt.items) |*id| id.* = prefix.?.remaining.id_map[id.*];
            g = &prefix.?.remaining.graph;
        }
        const output = g.outputs.items[0];
        var builder = ml.Builder.init(g);
        const seed = try builder.parameter("decision_gradient", g.node(output).output_shape);
        const session = try seeded.Session.init(a, g, &.{.{ .output = output, .cotangent = seed }}, wrt.items, options);
        return .{ .adapted = adapted, .session = session, .prefix = prefix };
    }

    fn deinit(self: *BatchPlan) void {
        self.session.deinit();
        if (self.prefix) |*frozen| frozen.deinit();
        self.adapted.deinit();
    }
};

const Batches = @import("cuda_masked_cross_entropy.zig").Batches;
const PlanKey = struct { rows: usize, cache_bytes: usize };
const Plans = std.AutoHashMap(PlanKey, BatchPlan);

fn batch(a: A, cb: *ops.ComputeBackend, tail: Tail, plan: *BatchPlan, trainer: *controller.Trainer, residual: []const f32, labels: []const train.Label, temperature: f64, batches: ?*Batches, start: usize, capture: ?[]const u8) !train.Metrics {
    const graph = plan.graph();
    const original = &plan.adapted.graph;
    const prepared = if (batches) |b| try b.get(start) else null;
    const x = if (prepared) |p| p.x else try upload(cb, residual, &.{ @intCast(labels.len), @intCast(tail.shape.hidden) });
    defer if (prepared) |p| p.deinit(cb) else cb.free(x);
    var inputs: std.ArrayList(Input) = .empty;
    defer inputs.deinit(a);
    for (original.parameters.items) |id| {
        const name = original.parameterName(original.node(id));
        if (tail.frozen.get(name)) |v| try inputs.append(a, .{ .node_id = id, .value = v }) else if (std.mem.eql(u8, name, "residual")) try inputs.append(a, .{ .node_id = id, .value = x });
    }
    const identity = trainer.identity();
    var fingerprint: [32]u8 = undefined;
    if (prepared) |p| fingerprint = p.identity.features else std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(residual), &fingerprint, .{});
    const step = seeded.StepIdentity{ .optimizer_step = identity.optimizer_step, .microbatch = identity.microbatch_step, .binding = fingerprint };
    if (plan.prefix) |*frozen| try frozen.bind(fingerprint, &inputs);
    var binding = try trainer.bind(graph, null);
    var bound = true;
    defer if (bound) binding.deinit();
    try inputs.appendSlice(a, binding.inputs);
    var tape = try plan.session.forward(cb, inputs.items, step, null);
    defer tape.deinit();
    const logits = try tape.logits(0);
    const p = prepared orelse {
        const scores = try cb.toFloat32(logits, a);
        defer a.free(scores);
        return train.objective(scores, tail.options, labels, temperature, null);
    };
    const loss = try batches.?.lossAndVjp(p, logits);
    try tape.sealDecisions(p.identity.targets);
    var back = try tape.backward(step, p.identity.targets, @floatCast(loss), &.{p.dy}, null);
    defer back.deinit(cb);
    binding.deinit();
    bound = false;
    const grads = try a.alloc(controller.ResidentGradient, back.parameter_ids.len);
    defer a.free(grads);
    for (grads, back.parameter_ids, back.gradients.outputs) |*g, id, value| g.* = .{ .name = graph.parameterName(graph.node(id)), .value = .{ .tensor = value } };
    const result = try trainer.submitResident(identity, @floatCast(loss), grads, null);
    try plan.session.advanceParameterEpoch();
    if (!result.optimizer_stepped) return error.MissingGlideOptimizerUpdate;
    if (capture) |dir| {
        var buf: [64]u8 = undefined;
        try saveSnapshot(a, cb, trainer, dir, try std.fmt.bufPrint(&buf, "step-{d}.safetensors", .{result.identity.optimizer_step}), grads);
    }
    return .{ .nll = loss, .rows = p.rows, .correct = 0 };
}

fn epoch(a: A, cb: *ops.ComputeBackend, tail: Tail, cfg: train.Config, plans: *Plans, trainer: *controller.Trainer, dataset: train.Dataset, temperature: f64, updates: ?struct { batches: *Batches, losses: *std.ArrayList(f64) }, dir: ?[]const u8) !train.Metrics {
    var total = train.Metrics{ .nll = 0, .correct = 0, .rows = 0 };
    while (total.rows < dataset.labels.items.len) {
        const end = @min(total.rows + cfg.batch_size, dataset.labels.items.len);
        const rows = end - total.rows;
        const row_bytes = @as(usize, tail.shape.intermediate) * 2 * @sizeOf(f32);
        const eligible = updates != null and cfg.epochs > 1 and dataset.labels.items.len <= Batches.cache_limit / row_bytes;
        const cache_rows = if (rows == cfg.batch_size) dataset.labels.items.len / rows * rows else rows;
        const key = PlanKey{ .rows = rows, .cache_bytes = if (eligible) cache_rows * row_bytes else 0 };
        const plan = try plans.getOrPut(key);
        if (!plan.found_existing) plan.value_ptr.* = BatchPlan.init(a, cb, tail, cfg, @intCast(rows), key.cache_bytes) catch |err| {
            _ = plans.remove(key);
            return err;
        };
        const m = try batch(a, cb, tail, plan.value_ptr, trainer, dataset.hidden.items[total.rows * tail.shape.hidden .. end * tail.shape.hidden], dataset.labels.items[total.rows..end], temperature, if (updates) |u| u.batches else null, total.rows, dir);
        total.nll += m.nll * @as(f64, @floatFromInt(m.rows));
        total.correct += m.correct;
        total.rows = end;
        if (updates) |u| try u.losses.append(a, m.nll);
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
    var batches = try Batches.init(a, cb, training.hidden.items, training.labels.items, tail.options, cfg.batch_size, temperature, Batches.cache_limit);
    defer batches.deinit();
    const update_window = try @import("cuda_training_window.zig").Window.begin(&compute.ctx);
    for (0..cfg.epochs) |_| _ = try epoch(a, cb, tail, cfg, &plans, &trainer, training, temperature, .{ .batches = &batches, .losses = &losses }, if (cfg.capture_trajectory) stage.path else null);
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
    const report = try std.json.Stringify.valueAlloc(tmp, .{ .backend = "cuda", .method = cfg.method, .world_size = if (collective) |group| group.world.size else @as(usize, 1), .training_metrics = "global", .feature_batch_rows = cfg.feature_batch_rows, .backbone = head.config.backbone, .target_weights = tail.projections, .joint = head.config.joint, .decision_hidden_size = head.hidden_size, .teacher_weight = cfg.teacher_weight, .rank = cfg.rank, .alpha = cfg.alpha, .projection_dtype = if (cfg.method == .lora and compute.strict_f32_weights) "f32" else "f16", .quantization = if (cfg.method == .qlora) "nf4-block64" else "none", .updates = trainer.identity().optimizer_step, .step_nll = losses.items, .initial_train = initial_train, .initial_eval = initial_eval, .final_train = final_train, .final_eval = final_eval }, .{ .whitespace = .indent_2 });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fs.path.join(tmp, &.{ stage.path, "report.json" }), .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("{s} CUDA {s}, {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ if (head.config.joint) "Decider" else "GLiDE", @tagName(cfg.method), losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "GLiDE CUDA plan compute decision capture retains seeded CUDA gradients for encoder and gated decoder" {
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
        // Only graph planning is exercised here. A cache entry would need
        // a live CUDA backend, whereas building the cut requires no device.
        const cb: ops.ComputeBackend = undefined;
        for ([_]u32{ 1, 4 }) |rows| {
            for ([_]usize{ 0, Batches.cache_limit }) |budget| {
                var plan = try BatchPlan.init(a, &cb, tail, cfg, rows, budget);
                defer plan.deinit();
                try std.testing.expectEqual(tail.projections.len * 2, plan.session.gradient_parameters.len);
                const g = plan.graph();
                try std.testing.expect(g.node(g.outputs.items[0]).output_shape.eq(ml.Shape.init(.f32, &.{ rows, 3 })));
                try std.testing.expect(plan.session.resident != null);
                if (plan.prefix) |*prefix| {
                    try std.testing.expectEqual(tail.projections.len - 1, prefix.parameters.len);
                    try std.testing.expectEqual(rows * 2 * 32 * 4, prefix.prefix.admission.capture_bytes);
                    for (prefix.parameters) |id| try std.testing.expect(g.node(id).op == .parameter);
                }
            }
        }
    }
}
