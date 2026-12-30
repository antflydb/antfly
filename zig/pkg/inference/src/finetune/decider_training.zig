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

//! CUDA decision training and distribution distillation for Perplexity Decider.
const std = @import("std");
const prompt = @import("../pipelines/decider_prompt.zig");
const decider_images = @import("../pipelines/decider_images.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const decider = @import("../models/decider.zig");
const factory = @import("../architectures/session_factory.zig");
const Session = @import("../backends/session.zig").Session;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const hf = @import("inference_hf_tokenizer");
const ops = @import("../ops/ops.zig");
const Shape = @import("../ops/resident_program_ops.zig").Shape;
const controller = @import("seeded_gradient_trainer.zig");
const checkpoint = @import("safetensors_checkpoint.zig");
const parallel = @import("../ops/cuda/data_parallel.zig");
const Staging = @import("checkpoint_publication.zig").OwnedStagingDir;
const A = std.mem.Allocator;
const platform = @import("antfly_platform");

pub const max_split_bytes = 64 << 20;

pub const Config = struct {
    model_dir: []const u8,
    train_file: []const u8,
    eval_file: []const u8,
    output_dir: []const u8,
    method: enum { readout, lora, qlora } = .readout,
    target: enum { decision, vision } = .decision,
    vision_layers: enum { last, all } = .last,
    vision_modules: []const []const u8 = &.{},
    /// Optional activation cache per GPU, separate from decoder replay workspace.
    vision_cache_mib: u32 = 0,
    /// Score the complete training split before and after vision LoRA.
    /// Held-out evaluation and optimizer losses are always computed.
    vision_train_metrics: bool = true,
    /// Use the deployment forward for held-out Decider vision metrics only.
    vision_eval: enum { training, inference } = .training,
    /// Opt in to BF16 projections and cotangents for joint vision LoRA.
    vision_precision: enum { default, bf16 } = .default,
    /// The automatic BF16 plan selects compact tapes on qualified hardware.
    vision_schedule: @import("../models/cuda_weights.zig").VisionSchedule = .auto,
    rank: u32 = 8,
    alpha: f32 = 16,
    epochs: u32 = 3,
    batch_size: u32 = 8,
    /// Frozen backbone requests per forward, independent of optimizer rows.
    /// Use one to reproduce single-request Decider feature extraction.
    feature_batch_rows: u32 = max_feature_rows,
    learning_rate: f64 = 0.0001,
    capture_trajectory: bool = false,
    /// Teacher fraction for Decider questions that also have a gold label.
    teacher_weight: f64 = 0.5,

    fn validate(self: Config) !void {
        if (!std.math.isFinite(self.teacher_weight) or self.teacher_weight < 0 or self.teacher_weight > 1) return error.InvalidTeacherWeight;
        if (self.feature_batch_rows == 0 or self.feature_batch_rows > max_feature_rows) return error.InvalidDeciderTrainingConfig;
        const rate: f32 = @floatCast(self.learning_rate);
        if (self.epochs == 0 or self.batch_size == 0 or !std.math.isFinite(rate) or rate <= 0 or self.output_dir.len == 0) return error.InvalidDeciderTrainingConfig;
        if (self.method != .readout and (self.rank == 0 or !std.math.isFinite(self.alpha) or self.alpha <= 0)) return error.InvalidDeciderAdapterConfig;
        if (self.target == .vision and self.method != .lora) return error.VisionTargetRequiresLora;
        if (self.vision_precision != .bf16 and self.vision_schedule != .auto) return error.IncompatibleDeciderPrecision;
        if (self.vision_precision == .bf16) {
            if (self.target != .vision) return error.VisionSettingsRequireVisionTarget;
            // The serving session uses FP16 decoder projections. Evaluating
            // on this session would silently use the training weights instead.
            if (self.vision_eval == .inference) return error.IncompatibleDeciderPrecision;
        }
        if (self.target == .vision) try @import("decider_vision.zig").validateModules(self.vision_modules);
        if (self.target != .vision and (self.vision_layers == .all or self.vision_modules.len != 0 or self.vision_cache_mib != 0 or !self.vision_train_metrics or self.vision_eval != .training)) return error.VisionSettingsRequireVisionTarget;
    }
};

const classification = @import("cuda_masked_cross_entropy.zig");
pub const Label = classification.Label;
pub const Dataset = struct {
    global_options: usize = 0,
    digest: [32]u8 = @splat(0),
    hidden: std.ArrayList(f32) = .empty,
    labels: std.ArrayList(Label) = .empty,
    batch_ends: std.ArrayList(usize) = .empty,

    pub fn optionCount(self: Dataset) usize {
        var options: usize = self.global_options;
        for (self.labels.items) |label| options = @max(options, label.options);
        return options;
    }

    pub fn deinit(self: *Dataset, a: A) void {
        for (self.labels.items) |label| a.free(label.distribution);
        self.hidden.deinit(a);
        self.labels.deinit(a);
        self.batch_ends.deinit(a);
    }
};
pub const Digests = std.AutoHashMap([32]u8, void);

// Bound the padded backbone work independently of the optimizer batch. Keep
// dataset order so every gradient sees the same examples as the serial path.
const max_feature_rows = 32;
pub const FeatureBatch = struct {
    rows: std.ArrayList([]const i32) = .empty,
    longest: usize = 0,
    markers: usize = 1,
    last_ffn_input: bool,

    pub fn deinit(self: *FeatureBatch, a: A) void {
        self.clear(a);
        self.rows.deinit(a);
    }

    pub fn needsFlush(self: FeatureBatch, max_rows: usize, len: usize, markers: usize) bool {
        const n = self.rows.items.len;
        return n > 0 and (self.markers != markers or n >= @min(max_rows, max_feature_rows) or
            @max(len, self.longest) > 4096 / (n + 1));
    }

    fn clear(self: *FeatureBatch, a: A) void {
        for (self.rows.items) |row| a.free(row);
        self.rows.clearRetainingCapacity();
        self.longest = 0;
    }

    pub fn flush(self: *FeatureBatch, a: A, session: Session, cb: *ops.ComputeBackend, head: *const decider.Head, pad: i64, result: *Dataset) !void {
        if (self.rows.items.len == 0) return;
        // Serving orders equal-work microbatches by ascending length. Match
        // its packed row offsets, then restore the optimizer's dataset order.
        var order_storage: [max_feature_rows]usize = undefined;
        const order = order_storage[0..self.rows.items.len];
        for (order, 0..) |*row, i| row.* = i;
        std.mem.sort(usize, order, self.rows.items, struct {
            fn less(rows: []const []const i32, l: usize, r: usize) bool {
                return rows[l].len < rows[r].len;
            }
        }.less);
        var sorted: [max_feature_rows][]const i32 = undefined;
        for (order, 0..) |row, i| sorted[i] = self.rows.items[row];
        const hidden = try factory.deciderTrainingFeatureRows(session, cb, a, sorted[0..order.len], pad, &.{}, self.last_ffn_input);
        defer a.free(hidden);
        const stride = self.markers * head.hidden_size;
        if (hidden.len != order.len * stride) return error.InvalidDeciderFeatureShape;
        const dest = try result.hidden.addManyAsSlice(a, hidden.len);
        for (order, 0..) |row, i|
            @memcpy(dest[row * stride ..][0..stride], hidden[i * stride ..][0..stride]);
        try result.batch_ends.append(a, result.hidden.items.len / head.hidden_size);
        self.clear(a);
    }
};

pub const PreparedExample = struct {
    tokens: []i32,
    media: decider_images.Media,
    digest: [32]u8,

    pub fn deinit(self: *PreparedExample, a: A) void {
        a.free(self.tokens);
        self.media.deinit();
    }
};

pub fn exampleDigest(tokens: []const i32, images: []const Tensor) [32]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    if (images.len > 0) {
        hash.update("decider-training-images-v1");
        hash.update(std.mem.asBytes(&tokens.len));
    }
    hash.update(std.mem.sliceAsBytes(tokens));
    // The same text can describe different images. Hash the ordered inputs
    // seen by the network, so aliases and equivalent encodings still overlap.
    for (images) |image| {
        hash.update(std.mem.sliceAsBytes(image.shape));
        hash.update(image.data);
    }
    return hash.finalResult();
}

fn features(a: A, io: std.Io, file: []const u8, session: Session, cb: *ops.ComputeBackend, tok: Tokenizer, head: *const decider.Head, train_ids: *Digests, training: bool, world: parallel.World, max_batch_rows: usize, last_ffn_input: bool, teacher_weight: f64) !Dataset {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, file, a, .limited(max_split_bytes));
    defer a.free(bytes);
    return @import("decider_features.zig").features(a, io, file, bytes, session, cb, tok, head, train_ids, training, world, max_batch_rows, last_ffn_input, teacher_weight);
}

pub const Metrics = struct { nll: f64, correct: usize, rows: usize };

pub fn globalMetrics(group: ?*parallel.Group, ctx: anytype, local: Metrics) !Metrics {
    const active = group orelse return local;
    if (active.world.size == 1) return local;
    var values = [_]f32{ @floatCast(local.nll), @floatFromInt(local.correct) };
    try active.hostReduce(ctx, &values, .sum);
    return .{ .nll = @as(f64, values[0]) / @as(f64, @floatFromInt(active.world.size)), .correct = @intFromFloat(values[1]), .rows = local.rows * active.world.size };
}

/// Stable cross-entropy over each prompt's active options. The small logit
/// seed is mean-reduced over examples and includes d(logit/T)/d(logit).
pub fn objective(logits: []const f32, width: usize, labels: []const Label, temperature: f64, seed: ?[]f32) !Metrics {
    if (width == 0 or width > decider.max_options or logits.len != labels.len * width or labels.len == 0 or !std.math.isFinite(temperature) or temperature <= 0) return error.InvalidDeciderObjective;
    if (seed) |g| {
        if (g.len != logits.len) return error.InvalidDeciderObjective;
        @memset(g, 0);
    }
    const count: f64 = @floatFromInt(labels.len);
    var loss: f64 = 0;
    var correct: usize = 0;
    for (labels, 0..) |label, row| {
        try label.validate(width);
        const scores = logits[row * width ..][0..label.options];
        var probs: [decider.max_options]f64 = undefined;
        for (scores) |v| if (!std.math.isFinite(v)) return error.NonFiniteTrainingUpdate;
        try decider.optionProbabilities(scores, label.options, temperature, probs[0..label.options]);
        const best = std.mem.indexOfMax(f32, scores);
        correct += @intFromBool(best == label.target);
        // log(p_max) stays finite even if the target probability underflows.
        const soft = label.distribution;
        if (soft.len == 0) {
            loss += (@as(f64, scores[best]) - scores[label.target]) / temperature - @log(probs[best]);
        } else {
            var gap: f64 = 0;
            for (soft, scores) |p, score| gap += p * (@as(f64, scores[best]) - score);
            loss += gap / temperature - @log(probs[best]);
        }
        if (seed) |g| for (probs[0..label.options], 0..) |p, i| {
            const target: f64 = if (soft.len != 0) soft[i] else if (i == label.target) 1 else 0;
            g[row * width + i] = @floatCast((p - target) / (temperature * count));
        };
    }
    return .{ .nll = loss / count, .correct = correct, .rows = labels.len };
}

fn evaluate(head: *const decider.Head, dataset: Dataset) !Metrics {
    var scores: [decider.max_options]f32 = undefined;
    var total = Metrics{ .rows = 0, .correct = 0, .nll = 0 };
    for (dataset.labels.items, 0..) |label, row| {
        const logits = scores[0..label.options];
        try head.applyOptions(dataset.hidden.items[row * head.hidden_size ..][0..head.hidden_size], 1, label.options, logits);
        const metric = try objective(logits, label.options, &.{label}, head.config.temperature, null);
        total.nll += metric.nll;
        total.correct += metric.correct;
        total.rows += 1;
    }
    total.nll /= @floatFromInt(total.rows);
    return total;
}

fn update(a: A, cb: *ops.ComputeBackend, trainer: *controller.Trainer, batches: *classification.Batches, start: usize, head: *const decider.Head, capture: ?[]const u8) !f64 {
    const batch = try batches.get(start);
    defer batch.deinit(cb);
    const rows: i32 = @intCast(batch.rows);
    const width: i32 = @intCast(head.hidden_size);
    const slot = &trainer.owner.regular_params.items[0];
    const options: i32 = @intCast(batches.width);
    const logits = try cb.primDotGeneral(batch.x, slot.device.?.weight, &.{ rows, width }, &.{ options, width }, &.{1}, &.{1}, &.{}, &.{});
    defer cb.free(logits);
    const loss = try batches.lossAndVjp(batch, logits);
    // Contract the batch axis in dLogits and X. The resident instruction
    // returns an optimizer-owned CUDA tensor without a gradient readback.
    const dw = try cb.residentTrainingInstruction(&.{
        .op = .{ .dot_general = .{ .num_contracting = 1 } },
        .inputs = .{ Shape.init(.f32, &.{ rows, options }), Shape.init(.f32, &.{ rows, width }), .{}, .{} },
        .output = Shape.init(.f32, &.{ options, width }),
        .num_inputs = 2,
    }, &.{ batch.dy, batch.x }, .{});
    defer cb.free(dw);
    const result = try trainer.submitResident(trainer.identity(), @floatCast(loss), &.{.{ .name = "weight", .value = .{ .tensor = dw } }}, null);
    if (!result.optimizer_stepped) return error.MissingDeciderOptimizerUpdate;
    if (capture) |dir| {
        const path = try std.fmt.allocPrint(a, "{s}/step-{d}.safetensors", .{ dir, result.identity.optimizer_step });
        defer a.free(path);
        const grad = try cb.toFloat32(dw, a);
        defer a.free(grad);
        try trainer.ensureHostState(null);
        const full_gradient = try a.alloc(f32, head.readout.len);
        defer a.free(full_gradient);
        @memcpy(full_gradient[0..grad.len], grad);
        @memset(full_gradient[grad.len..], 0);
        const full_weights = try a.dupe(f32, head.readout);
        defer a.free(full_weights);
        @memcpy(full_weights[0..slot.weights.len], slot.weights);
        const shape = &.{ decider.max_options, head.hidden_size };
        try checkpoint.save(a, path, &.{ .{ .name = "gradient", .shape = shape, .data = full_gradient }, .{ .name = "weight", .shape = shape, .data = full_weights } });
    }
    return loss;
}

pub const exportTeacher = @import("decider_features.zig").exportTeacher;

pub fn loadTokenizer(a: A, io: std.Io, model_dir: []const u8, config: *const decider.DecisionConfig) !Tokenizer {
    const path = try std.fs.path.join(a, &.{ model_dir, "tokenizer.json" });
    defer a.free(path);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(64 * 1024 * 1024));
    defer a.free(bytes);
    const tokenizer = try hf.HfTokenizer.loadFromBytes(a, bytes);
    const tok = tokenizer.tokenizer();
    errdefer tok.deinitTokenizer();
    try prompt.validateJointTokenizer(a, tok, config);
    return tok;
}

pub fn run(a: A, io: std.Io, cfg: Config) !void {
    if (!@import("build_options").enable_cuda) return error.CudaNotBuilt;
    try cfg.validate();
    const world = try parallel.World.load();
    if (world.size > 1 and cfg.capture_trajectory) return error.DistributedTrajectoryUnsupported;
    if (cfg.batch_size % world.size != 0) return error.TrainingBatchNotDivisibleByWorldSize;
    var local = cfg;
    local.batch_size = @intCast(cfg.batch_size / world.size);
    var embedding = @import("../models/cuda_weights.zig").DeferredEmbedding{};
    defer embedding.deinit();
    var session = if (cfg.vision_precision == .bf16)
        try factory.createDeciderBf16TrainingSession(a, io, cfg.model_dir, cfg.vision_schedule, if (cfg.vision_eval == .training) &embedding else null)
    else
        try factory.createDeciderTrainingSession(a, cfg.model_dir, cfg.method == .qlora);
    defer session.close();
    const head = factory.getDeciderHead(session) orelse return error.ExpectedDeciderModel;
    var cb = try factory.getComputeBackend(session, a);
    defer cb.deinit();
    if (cb.kind() != .cuda) return error.ExpectedCudaBackend;
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try compute.ctx.makeCurrent();
    var group = try parallel.Group.init(world, compute.ctx.stream);
    defer if (group) |*active| active.deinit();
    const collective: ?*parallel.Group = if (group) |*active| active else null;
    const cwd = std.Io.Dir.cwd();
    const tok = try loadTokenizer(a, io, cfg.model_dir, &head.config);
    defer tok.deinitTokenizer();
    if (cfg.target == .vision) return @import("decider_vision.zig").run(a, io, local, collective, session, &cb, tok, head, &embedding);
    const trace_timing = platform.env.getenvBoolDefault("ANTFLY_DECIDER_TRAIN_TIMING", false);
    const features_start = if (trace_timing) platform.time.monotonicNs() else 0;
    var train_ids = Digests.init(a);
    defer train_ids.deinit();
    var train = try features(a, io, cfg.train_file, session, &cb, tok, head, &train_ids, true, world, cfg.feature_batch_rows, cfg.method != .readout, cfg.teacher_weight);
    defer train.deinit(a);
    if (collective) |active| {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(&train.digest);
        hash.update(std.mem.sliceAsBytes(head.readout));
        try active.agree(&compute.ctx, hash.finalResult());
    }
    var eval = try features(a, io, cfg.eval_file, session, &cb, tok, head, &train_ids, false, .{}, cfg.feature_batch_rows, cfg.method != .readout, 0);
    defer eval.deinit(a);

    if (cfg.method != .readout) return @import("decider_adapters.zig").trainAdapters(a, io, local, collective, &cb, try factory.deciderTailShape(session), head, train, eval);
    const features_end = if (trace_timing) platform.time.monotonicNs() else 0;
    const initial_train = try globalMetrics(collective, &compute.ctx, try evaluate(head, train));
    const initial_eval = try evaluate(head, eval);
    // With zero weight decay and fresh Adam moments, rows outside every
    // training example's option mask stay bit-identical to the checkpoint.
    // Keep one fixed prefix for the whole job so moment updates for previously
    // active rows still execute when a later batch offers fewer choices.
    const active_options = train.optionCount();
    const active_weights = head.readout[0 .. active_options * head.hidden_size];
    const dims = [_]i32{ @intCast(active_options), @intCast(head.hidden_size) };
    var trainer = try controller.Trainer.init(a, &cb, &.{.{ .name = "weight", .values = active_weights, .dimensions = &dims, .group = 0 }}, .{
        .groups = &.{.{ .optimizer = .{ .weight_decay = 0 }, .schedule = .{ .constant = @floatCast(cfg.learning_rate) } }},
        .max_grad_norm = 0,
        .execution = .resident_cuda,
    });
    defer trainer.deinit();
    trainer.collective = collective;
    var stage = try Staging.create(a, io, cfg.output_dir, "training");
    defer stage.deinit();
    var losses: std.ArrayList(f64) = .empty;
    defer losses.deinit(a);
    var batches = try classification.Batches.init(a, &cb, train.hidden.items, train.labels.items, active_options, local.batch_size, head.config.temperature, classification.Batches.cache_limit);
    defer batches.deinit();
    if (trace_timing) try cb.synchronize();
    const updates_start = if (trace_timing) platform.time.monotonicNs() else 0;
    for (0..cfg.epochs) |_| {
        var i: usize = 0;
        while (i < train.labels.items.len) {
            const end = @min(i + local.batch_size, train.labels.items.len);
            const loss = try update(a, &cb, &trainer, &batches, i, head, if (cfg.capture_trajectory) stage.path else null);
            try losses.append(a, if (collective) |active| try active.meanLoss(&compute.ctx, loss) else loss);
            i = end;
        }
    }
    if (trace_timing) {
        try cb.synchronize();
        std.debug.print("decider_training_timing feature_ns={d} update_ns={d} updates={d}\n", .{
            features_end - features_start, platform.time.monotonicNs() - updates_start, losses.items.len,
        });
    }
    try trainer.ensureHostState(null);
    if (collective) |active| try active.agree(&compute.ctx, try trainer.stateFingerprint(train.digest, null));
    const path = try std.fs.path.join(a, &.{ stage.path, decider.readout_file });
    defer a.free(path);
    const trained = try a.dupe(f32, head.readout);
    defer a.free(trained);
    @memcpy(trained[0..active_weights.len], trainer.owner.regular_params.items[0].weights);
    var result_head = head.*;
    result_head.readout = trained;
    const final_train = try globalMetrics(collective, &compute.ctx, try evaluate(&result_head, train));
    if (world.rank != 0) return;
    try checkpoint.save(a, path, &.{.{ .name = "weight", .shape = &.{ decider.max_options, head.hidden_size }, .data = trained }});
    const decision_path = try std.fs.path.join(a, &.{ cfg.model_dir, decider.decision_config_file });
    defer a.free(decision_path);
    const decision = try cwd.readFileAlloc(io, decision_path, a, .limited(1024 * 1024));
    defer a.free(decision);
    const bytes = try cwd.readFileAlloc(io, path, a, .limited(64 * 1024 * 1024));
    defer a.free(bytes);
    const sidecar = try std.fs.path.join(a, &.{ cfg.model_dir, decider.joint_config_file });
    defer a.free(sidecar);
    const joint = try cwd.readFileAlloc(io, sidecar, a, .limited(1 << 16));
    defer a.free(joint);
    const reloaded = try decider.loadHeadSidecars(a, decision, joint, bytes, head.hidden_size);
    defer a.destroy(reloaded);
    defer reloaded.deinit();
    if (!std.mem.eql(f32, reloaded.readout, trained)) return error.DeciderReadoutReloadMismatch;
    const final_eval = try evaluate(reloaded, eval);
    if (cfg.capture_trajectory) {
        const feature_path = try std.fs.path.join(a, &.{ stage.path, "features.safetensors" });
        defer a.free(feature_path);
        // Keep an independent reference extraction for the strict reload
        // check: FP16 GEMMs can round differently between runs of a shape.
        var single = try features(a, io, cfg.eval_file, session, &cb, tok, head, &train_ids, false, .{}, 1, false, 0);
        defer single.deinit(a);
        try checkpoint.save(a, feature_path, &.{
            .{ .name = "train", .shape = &.{ train.labels.items.len, head.hidden_size }, .data = train.hidden.items },
            .{ .name = "eval", .shape = &.{ eval.labels.items.len, head.hidden_size }, .data = eval.hidden.items },
            .{ .name = "eval_single", .shape = &.{ single.labels.items.len, head.hidden_size }, .data = single.hidden.items },
        });
    }
    const report = try std.json.Stringify.valueAlloc(a, .{ .backend = "cuda", .trainable = "readout.weight", .joint = true, .teacher_weight = cfg.teacher_weight, .world_size = world.size, .training_metrics = "global", .feature_batch_rows = cfg.feature_batch_rows, .backbone = "decoder", .updates = trainer.identity().optimizer_step, .step_nll = losses.items, .eval_feature_batch_ends = eval.batch_ends.items, .initial_train = initial_train, .initial_eval = initial_eval, .final_train = final_train, .final_eval = final_eval }, .{ .whitespace = .indent_2 });
    defer a.free(report);
    const report_path = try std.fs.path.join(a, &.{ stage.path, "report.json" });
    defer a.free(report_path);
    try cwd.writeFile(io, .{ .sub_path = report_path, .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("{s} CUDA readout: {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ "Decider", losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "Decider CUDA validates the teacher fraction before loading weights" {
    try built_architectures.skipUnless(.gpt);
    var cfg = Config{ .model_dir = "", .train_file = "", .eval_file = "", .output_dir = "output" };
    for ([_]f64{ -0.1, 1.1, std.math.nan(f64), std.math.inf(f64) }) |bad| {
        cfg.teacher_weight = bad;
        try std.testing.expectError(error.InvalidTeacherWeight, cfg.validate());
    }
    for ([_]f64{ 0, 0.5, 1 }) |good| {
        cfg.teacher_weight = good;
        try cfg.validate();
    }
}

test "Decider CUDA frozen feature batch size must fit the row ordering workspace" {
    try built_architectures.skipUnless(.gpt);
    var cfg = Config{ .model_dir = "", .train_file = "", .eval_file = "", .output_dir = "output", .feature_batch_rows = 1 };
    try cfg.validate();
    cfg.feature_batch_rows = 0;
    try std.testing.expectError(error.InvalidDeciderTrainingConfig, cfg.validate());
    cfg.feature_batch_rows = max_feature_rows + 1;
    try std.testing.expectError(error.InvalidDeciderTrainingConfig, cfg.validate());
}

test "Decider CUDA rejects incompatible vision training settings before loading weights" {
    try built_architectures.skipUnless(.gpt);
    var cfg = Config{ .model_dir = "", .train_file = "", .eval_file = "", .output_dir = "output", .target = .vision };
    try std.testing.expectError(error.VisionTargetRequiresLora, cfg.validate());
    cfg.method = .qlora;
    try std.testing.expectError(error.VisionTargetRequiresLora, cfg.validate());
    cfg.target = .decision;
    cfg.vision_layers = .all;
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
    cfg.vision_layers = .last;
    cfg.vision_cache_mib = 128;
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
    cfg.vision_cache_mib = 0;
    try std.testing.expect(cfg.vision_train_metrics);
    cfg.vision_train_metrics = false;
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
    cfg.vision_train_metrics = true;
    cfg.vision_eval = .inference;
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
    cfg.target = .vision;
    cfg.method = .lora;
    try cfg.validate();
    cfg.vision_schedule = .wide;
    try std.testing.expectError(error.IncompatibleDeciderPrecision, cfg.validate());
    cfg.vision_precision = .bf16;
    try std.testing.expectError(error.IncompatibleDeciderPrecision, cfg.validate());
    cfg.vision_eval = .training;
    try cfg.validate();
    cfg.vision_schedule = .replay;
    try cfg.validate();
    cfg.vision_schedule = .auto;
    cfg.target = .decision;
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
    cfg.vision_precision = .default;
    cfg.vision_modules = &.{"attn.qkv"};
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
}

test "Decider CUDA readout objective scales and masks the gradient for each row" {
    try built_architectures.skipUnless(.gpt);
    const width = decider.max_options;
    var scores: [2 * width]f32 = @splat(10000);
    scores[0..2].* = .{ 0, 0 };
    scores[width..][0..3].* = .{ 1000, -1000, 1000 };
    var seed: [2 * width]f32 = undefined;
    const metrics = try objective(&scores, width, &.{ .{ .options = 2, .target = 1 }, .{ .options = 3, .target = 1 } }, 2, &seed);
    try std.testing.expectApproxEqAbs(500 + @log(@as(f64, 2)), metrics.nll, 1e-10);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, -0.125 }, seed[0..2]);
    try std.testing.expectEqualSlices(f32, &.{ 0.125, -0.25, 0.125 }, seed[width..][0..3]);
    try std.testing.expect(std.mem.allEqual(f32, seed[2..width], 0));
    try std.testing.expect(std.mem.allEqual(f32, seed[width + 3 ..], 0));
}

test "Decider CUDA training split identity is the token digest" {
    try built_architectures.skipUnless(.gpt);
    const ids = [_]i32{ 3, 9, 12 };
    var expected: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(&ids), &expected, .{});
    try std.testing.expectEqual(expected, exampleDigest(&ids, &.{}));
}

const built_architectures = @import("../architectures/built.zig");
