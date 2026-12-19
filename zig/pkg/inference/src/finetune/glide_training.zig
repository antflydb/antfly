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

//! Supervised CUDA decision training for GLiDE readouts and backbone adapters.
const std = @import("std");
const glide = @import("../models/glide.zig");
const prompt = @import("../pipelines/glide_prompt.zig");
const factory = @import("../architectures/session_factory.zig");
const glide_images = @import("../pipelines/glide_images.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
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

pub const Config = struct {
    model_dir: []const u8,
    train_file: []const u8,
    eval_file: []const u8,
    output_dir: []const u8,
    method: enum { readout, lora, qlora } = .readout,
    target: enum { decision, vision } = .decision,
    vision_layers: enum { last, all } = .last,
    vision_modules: []const []const u8 = &.{},
    rank: u32 = 8,
    alpha: f32 = 16,
    epochs: u32 = 3,
    batch_size: u32 = 8,
    learning_rate: f64 = 0.0001,
    capture_trajectory: bool = false,
    qat: ?@import("qat.zig").GraphSchedule = null,

    fn validate(self: Config) !void {
        if (self.qat != null and self.method == .qlora) return error.UnsupportedQatRecipe;
        const rate: f32 = @floatCast(self.learning_rate);
        if (self.epochs == 0 or self.batch_size == 0 or !std.math.isFinite(rate) or rate <= 0 or self.output_dir.len == 0) return error.InvalidGlideTrainingConfig;
        if (self.method != .readout and (self.rank == 0 or !std.math.isFinite(self.alpha) or self.alpha <= 0)) return error.InvalidGlideAdapterConfig;
        if (self.target == .vision and self.method != .lora) return error.VisionTargetRequiresLora;
        if (self.target == .vision) try @import("glide_vision.zig").validateModules(self.vision_modules);
        if (self.target != .vision and (self.vision_layers == .all or self.vision_modules.len != 0)) return error.VisionSettingsRequireVisionTarget;
    }
};

pub const Record = struct {
    text: []const u8 = "",
    image_paths: []const []const u8 = &.{},
    instruction: []const u8,
    options: []const prompt.Option,
    target: usize,
};
pub const Label = struct { options: usize, target: usize };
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

    fn deinit(self: *Dataset, a: A) void {
        self.hidden.deinit(a);
        self.labels.deinit(a);
        self.batch_ends.deinit(a);
    }
};
pub const Digests = std.AutoHashMap([32]u8, void);

// Bound the padded backbone work independently of the optimizer batch. Keep
// dataset order so every gradient sees the same examples as the serial path.
const feature_batch_rows = 32;
const FeatureBatch = struct {
    rows: std.ArrayList([]const i32) = .empty,
    longest: usize = 0,
    last_ffn_input: bool,

    fn clear(self: *FeatureBatch, a: A) void {
        for (self.rows.items) |row| a.free(row);
        self.rows.clearRetainingCapacity();
        self.longest = 0;
    }

    fn flush(self: *FeatureBatch, a: A, session: Session, cb: *ops.ComputeBackend, head: *const glide.Head, pad: i64, result: *Dataset) !void {
        if (self.rows.items.len == 0) return;
        // Serving orders equal-work microbatches by ascending length. Match
        // its packed row offsets, then restore the optimizer's dataset order.
        var order_storage: [feature_batch_rows]usize = undefined;
        const order = order_storage[0..self.rows.items.len];
        for (order, 0..) |*row, i| row.* = i;
        std.mem.sort(usize, order, self.rows.items, struct {
            fn less(rows: []const []const i32, l: usize, r: usize) bool {
                return rows[l].len < rows[r].len;
            }
        }.less);
        var sorted: [feature_batch_rows][]const i32 = undefined;
        for (order, 0..) |row, i| sorted[i] = self.rows.items[row];
        const hidden = try factory.glideTrainingFeatureRows(session, cb, a, sorted[0..order.len], pad, &.{}, self.last_ffn_input);
        defer a.free(hidden);
        if (hidden.len != order.len * head.hidden_size) return error.InvalidGlideFeatureShape;
        const dest = try result.hidden.addManyAsSlice(a, hidden.len);
        for (order, 0..) |row, i|
            @memcpy(dest[row * head.hidden_size ..][0..head.hidden_size], hidden[i * head.hidden_size ..][0..head.hidden_size]);
        try result.batch_ends.append(a, result.hidden.items.len / head.hidden_size);
        self.clear(a);
    }
};

pub const PreparedExample = struct {
    tokens: []i32,
    media: glide_images.Media,
    digest: [32]u8,

    pub fn deinit(self: *PreparedExample, a: A) void {
        a.free(self.tokens);
        self.media.deinit();
    }
};

fn exampleDigest(tokens: []const i32, images: []const Tensor) [32]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    if (images.len > 0) {
        hash.update("glide-training-images-v1");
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

/// The arena owns request metadata. The caller releases tokens and patch
/// tensors through deinit before resetting the arena.
pub fn prepareExample(arena: A, scratch: A, io: std.Io, file: []const u8, session: Session, tok: Tokenizer, head: *const glide.Head, r: Record) !PreparedExample {
    if ((r.text.len == 0 and r.image_paths.len == 0) or r.instruction.len == 0 or r.options.len < 2 or r.options.len > glide.max_options or r.target >= r.options.len) return error.InvalidGlideTrainingExample;
    for (r.options, 0..) |option, index| {
        if (option.key.len == 0) return error.InvalidGlideTrainingExample;
        for (r.options[0..index]) |previous| if (std.mem.eql(u8, previous.key, option.key)) return error.DuplicateGlideOption;
    }
    if (r.image_paths.len != 0 and !head.config.midloop) return error.UnsupportedGlideImages;
    var state = r.text;
    var media = try glide_images.prepareFiles(arena, scratch, io, session, factory.getGptConfig(session), file, r.image_paths, &state);
    errdefer media.deinit();
    const rendered = try prompt.render(scratch, head.config.codes, state, .{ .kind = .choice, .name = "", .instructions = r.instruction, .options = r.options });
    defer scratch.free(rendered);
    const tokens = try prompt.encode(scratch, tok, &head.config, rendered);
    return .{ .tokens = tokens, .media = media, .digest = exampleDigest(tokens, media.tensors) };
}

fn features(a: A, io: std.Io, file: []const u8, session: Session, cb: *ops.ComputeBackend, tok: Tokenizer, head: *const glide.Head, train_ids: *Digests, training: bool, world: parallel.World, max_batch_rows: usize, last_ffn_input: bool) !Dataset {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, file, a, .limited(64 * 1024 * 1024));
    defer a.free(bytes);
    var result: Dataset = .{};
    errdefer result.deinit(a);
    const pad = @max(tok.specialTokens().pad_id, 0);
    var batch: FeatureBatch = .{ .last_ffn_input = last_ffn_input };
    defer {
        batch.clear(a);
        batch.rows.deinit(a);
    }
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var index: usize = 0;
    var lines = std.mem.tokenizeAny(u8, bytes, "\r\n");
    while (lines.next()) |line| {
        const parsed = try std.json.parseFromSlice(Record, a, line, .{});
        defer parsed.deinit();
        const r = parsed.value;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var example = try prepareExample(arena.allocator(), a, io, file, session, tok, head, r);
        defer example.deinit(a);
        if (training) try train_ids.put(example.digest, {}) else if (train_ids.contains(example.digest)) return error.OverlappingGlideTrainingSplit;
        if (world.size > 1) {
            hash.update(&example.digest);
            hash.update(std.mem.asBytes(&r.target));
        }
        result.global_options = @max(result.global_options, r.options.len);
        const owned = world.owns(index);
        index += 1;
        if (!owned) continue;
        try result.labels.append(a, .{ .options = r.options.len, .target = r.target });
        if (example.media.count > 0) {
            // Each image row owns distinct patches. Flush ordinary text first so
            // cached features and labels retain their original dataset order.
            try batch.flush(a, session, cb, head, pad, &result);
            const hidden = try factory.glideTrainingFeatureRows(session, cb, a, &.{example.tokens}, pad, example.media.tensors, last_ffn_input);
            defer a.free(hidden);
            if (hidden.len != head.hidden_size) return error.InvalidGlideFeatureShape;
            try result.hidden.appendSlice(a, hidden);
            try result.batch_ends.append(a, result.hidden.items.len / head.hidden_size);
            continue;
        }
        const tokens = example.tokens;
        const next_width = @max(tokens.len, batch.longest);
        if (batch.rows.items.len >= max_batch_rows or next_width > 4096 / (batch.rows.items.len + 1))
            try batch.flush(a, session, cb, head, pad, &result);
        try batch.rows.append(a, tokens);
        example.tokens = &.{}; // The pending text batch owns these tokens.
        batch.longest = @max(batch.longest, tokens.len);
    }
    try batch.flush(a, session, cb, head, pad, &result);
    result.digest = hash.finalResult();
    if (index % world.size != 0) return error.TrainingBatchNotDivisibleByWorldSize;
    if (result.labels.items.len == 0) return error.EmptyGlideTrainingSplit;
    return result;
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
    if (width == 0 or width > glide.max_options or logits.len != labels.len * width or labels.len == 0 or !std.math.isFinite(temperature) or temperature <= 0) return error.InvalidGlideObjective;
    if (seed) |g| {
        if (g.len != logits.len) return error.InvalidGlideObjective;
        @memset(g, 0);
    }
    const count: f64 = @floatFromInt(labels.len);
    var loss: f64 = 0;
    var correct: usize = 0;
    for (labels, 0..) |label, row| {
        if (label.options < 2 or label.options > width or label.target >= label.options) return error.InvalidGlideObjective;
        const scores = logits[row * width ..][0..label.options];
        var probs: [glide.max_options]f64 = undefined;
        for (scores) |v| if (!std.math.isFinite(v)) return error.NonFiniteTrainingUpdate;
        try glide.optionProbabilities(scores, label.options, temperature, probs[0..label.options]);
        const best = std.mem.indexOfMax(f32, scores);
        correct += @intFromBool(best == label.target);
        // log(p_max) stays finite even if the target probability underflows.
        loss += (@as(f64, scores[best]) - scores[label.target]) / temperature - @log(probs[best]);
        if (seed) |g| for (probs[0..label.options], 0..) |p, i| {
            const target: f64 = if (i == label.target) 1 else 0;
            g[row * width + i] = @floatCast((p - target) / (temperature * count));
        };
    }
    return .{ .nll = loss / count, .correct = correct, .rows = labels.len };
}

fn evaluate(head: *const glide.Head, dataset: Dataset) !Metrics {
    var scores: [glide.max_options]f32 = undefined;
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

fn update(a: A, cb: *ops.ComputeBackend, trainer: *controller.Trainer, hidden: []const f32, labels: []const Label, head: *const glide.Head, capture: ?[]const u8, simulate: ?@import("qat.zig").Format) !f64 {
    const rows: i32 = @intCast(labels.len);
    const width: i32 = @intCast(head.hidden_size);
    const slot = &trainer.owner.regular_params.items[0];
    const options: i32 = @intCast(slot.weights.len / head.hidden_size);
    const x = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = hidden, .shape = &.{ rows, width } } }, .{});
    defer cb.free(x);
    const operand = if (simulate) |format| blk: {
        const data = try cb.toFloat32(slot.device.?.weight, a);
        defer a.free(data);
        try format.simulate(data, .f32, null);
        break :blk try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = data, .shape = &.{ options, width } } }, .{});
    } else slot.device.?.weight;
    defer if (simulate != null) cb.free(operand);
    const logits = try cb.primDotGeneral(x, operand, &.{ rows, width }, &.{ options, width }, &.{1}, &.{1}, &.{}, &.{});
    defer cb.free(logits);
    const values = try cb.toFloat32(logits, a);
    defer a.free(values);
    const seed = try a.alloc(f32, values.len);
    defer a.free(seed);
    const m = try objective(values, @intCast(options), labels, head.config.temperature, seed);
    const dy = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = seed, .shape = &.{ rows, options } } }, .{});
    defer cb.free(dy);
    // Contract the batch axis in dLogits and X. The resident instruction
    // returns an optimizer-owned CUDA tensor without a gradient readback.
    const dw = try cb.residentTrainingInstruction(&.{
        .op = .{ .dot_general = .{ .num_contracting = 1 } },
        .inputs = .{ Shape.init(.f32, &.{ rows, options }), Shape.init(.f32, &.{ rows, width }), .{}, .{} },
        .output = Shape.init(.f32, &.{ options, width }),
        .num_inputs = 2,
    }, &.{ dy, x }, .{});
    defer cb.free(dw);
    const result = try trainer.submitResident(trainer.identity(), @floatCast(m.nll), &.{.{ .name = "weight", .value = .{ .tensor = dw } }}, null);
    if (!result.optimizer_stepped) return error.MissingGlideOptimizerUpdate;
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
        const shape = &.{ glide.max_options, head.hidden_size };
        try checkpoint.save(a, path, &.{ .{ .name = "gradient", .shape = shape, .data = full_gradient }, .{ .name = "weight", .shape = shape, .data = full_weights } });
    }
    return m.nll;
}

fn simulatedReadout(a: A, master: []const f32, format: @import("qat.zig").Format) ![]f32 {
    const values = try a.dupe(f32, master);
    errdefer a.free(values);
    try format.simulate(values, .f32, null);
    return values;
}

test "QAT GLiDE readout baseline quantizes all rows without changing the master" {
    var master: [64]f32 = undefined;
    for (&master, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i)) / 37;
    const original = master;
    const values = try simulatedReadout(std.testing.allocator, &master, .q8_0);
    defer std.testing.allocator.free(values);
    try std.testing.expectEqualSlices(f32, &original, &master);
    try std.testing.expect(!std.mem.eql(f32, master[0..32], values[0..32]));
    try std.testing.expect(!std.mem.eql(f32, master[32..], values[32..]));
}

pub fn run(a: A, io: std.Io, cfg: Config) !void {
    if (!@import("build_options").enable_cuda) return error.CudaNotBuilt;
    try cfg.validate();
    if (cfg.qat != null and cfg.target == .vision) try @import("glide_vision.zig").preflightQat(a, io, cfg);
    const world = try parallel.World.load();
    if (world.size > 1 and cfg.capture_trajectory) return error.DistributedTrajectoryUnsupported;
    if (cfg.batch_size % world.size != 0) return error.TrainingBatchNotDivisibleByWorldSize;
    var local = cfg;
    local.batch_size = @intCast(cfg.batch_size / world.size);
    var session = if (cfg.method == .qlora) try factory.createGlideNf4TrainingSession(a, cfg.model_dir) else try factory.createCudaSession(a, cfg.model_dir);
    defer session.close();
    const head = factory.getGlideHead(session) orelse return error.ExpectedGlideModel;
    var cb = try factory.getComputeBackend(session, a);
    defer cb.deinit();
    if (cb.kind() != .cuda) return error.ExpectedCudaBackend;
    const compute: *@import("../ops/cuda/cuda_compute.zig").CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try compute.ctx.makeCurrent();
    var group = try parallel.Group.init(world, compute.ctx.stream);
    defer if (group) |*active| active.deinit();
    const collective: ?*parallel.Group = if (group) |*active| active else null;
    if (collective) |active| {
        const config = try std.json.Stringify.valueAlloc(a, cfg.qat, .{});
        defer a.free(config);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(config, &digest, .{});
        try active.agree(&compute.ctx, digest);
    }
    const cwd = std.Io.Dir.cwd();
    const tokenizer_path = try std.fs.path.join(a, &.{ cfg.model_dir, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try cwd.readFileAlloc(io, tokenizer_path, a, .limited(64 * 1024 * 1024));
    defer a.free(tokenizer_bytes);
    const tokenizer = try hf.HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    const tok = tokenizer.tokenizer();
    defer tok.deinitTokenizer();
    if (cfg.target == .vision) return @import("glide_vision.zig").run(a, io, local, collective, session, &cb, tok, head);
    const trace_timing = platform.env.getenvBoolDefault("ANTFLY_GLIDE_TRAIN_TIMING", false);
    const features_start = if (trace_timing) platform.time.monotonicNs() else 0;
    var train_ids = Digests.init(a);
    defer train_ids.deinit();
    var train = try features(a, io, cfg.train_file, session, &cb, tok, head, &train_ids, true, world, feature_batch_rows, cfg.method != .readout);
    defer train.deinit(a);
    if (collective) |active| {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(&train.digest);
        hash.update(std.mem.sliceAsBytes(head.readout));
        try active.agree(&compute.ctx, hash.finalResult());
    }
    var eval = try features(a, io, cfg.eval_file, session, &cb, tok, head, &train_ids, false, .{}, feature_batch_rows, cfg.method != .readout);
    defer eval.deinit(a);

    if (cfg.method != .readout) return @import("glide_adapters.zig").trainAdapters(a, io, local, collective, &cb, try factory.glideTailShape(session), head, train, eval);
    const features_end = if (trace_timing) platform.time.monotonicNs() else 0;
    // With zero weight decay and fresh Adam moments, rows outside every
    // training example's option mask stay bit-identical to the checkpoint.
    // Keep one fixed prefix for the whole job so moment updates for previously
    // active rows still execute when a later batch offers fewer choices.
    if (cfg.qat) |q| {
        if (head.hidden_size % q.format.width() != 0) return error.InvalidQatShape;
        try q.check(cfg.epochs * try std.math.divCeil(usize, train.labels.items.len, local.batch_size));
    }
    // Score PTQ and delayed QAT against the same deployment format as the export.
    const baseline = if (cfg.qat) |q| try simulatedReadout(a, head.readout, q.format) else null;
    defer if (baseline) |weights| a.free(weights);
    var initial_head = head.*;
    if (baseline) |weights| initial_head.readout = weights;
    const initial_train = try globalMetrics(collective, &compute.ctx, try evaluate(&initial_head, train));
    const initial_eval = try evaluate(&initial_head, eval);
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
    if (trace_timing) try cb.synchronize();
    const updates_start = if (trace_timing) platform.time.monotonicNs() else 0;
    for (0..cfg.epochs) |_| {
        var i: usize = 0;
        while (i < train.labels.items.len) {
            const end = @min(i + local.batch_size, train.labels.items.len);
            const loss = try update(a, &cb, &trainer, train.hidden.items[i * head.hidden_size .. end * head.hidden_size], train.labels.items[i..end], head, if (cfg.capture_trajectory) stage.path else null, if (cfg.qat) |q| (if (q.active(trainer.identity().optimizer_step)) q.format else null) else null);
            try losses.append(a, if (collective) |active| try active.meanLoss(&compute.ctx, loss) else loss);
            i = end;
        }
    }
    if (trace_timing) {
        try cb.synchronize();
        std.debug.print("glide_training_timing feature_ns={d} update_ns={d} updates={d}\n", .{
            features_end - features_start, platform.time.monotonicNs() - updates_start, losses.items.len,
        });
    }
    try trainer.ensureHostState(null);
    if (collective) |active| try active.agree(&compute.ctx, try trainer.stateFingerprint(train.digest, null));
    const path = try std.fs.path.join(a, &.{ stage.path, glide.readout_file });
    defer a.free(path);
    const trained = try a.dupe(f32, head.readout);
    defer a.free(trained);
    @memcpy(trained[0..active_weights.len], trainer.owner.regular_params.items[0].weights);
    if (cfg.qat != null) {
        const master_path = try std.fs.path.join(a, &.{ stage.path, "readout_master.safetensors" });
        defer a.free(master_path);
        if (world.rank == 0) try checkpoint.save(a, master_path, &.{.{ .name = "weight", .shape = &.{ glide.max_options, head.hidden_size }, .data = trained }});
        // The full readout is one deployment tensor, including unused rows.
        try cfg.qat.?.format.simulate(trained, .f32, null);
    }
    var result_head = head.*;
    result_head.readout = trained;
    const final_train = try globalMetrics(collective, &compute.ctx, try evaluate(&result_head, train));
    if (world.rank != 0) return;
    try checkpoint.save(a, path, &.{.{ .name = "weight", .shape = &.{ glide.max_options, head.hidden_size }, .data = trained }});
    const decision_path = try std.fs.path.join(a, &.{ cfg.model_dir, glide.decision_config_file });
    defer a.free(decision_path);
    const decision = try cwd.readFileAlloc(io, decision_path, a, .limited(1024 * 1024));
    defer a.free(decision);
    const bytes = try cwd.readFileAlloc(io, path, a, .limited(64 * 1024 * 1024));
    defer a.free(bytes);
    const reloaded = try glide.loadHeadBytes(a, decision, bytes, head.hidden_size);
    defer a.destroy(reloaded);
    defer reloaded.deinit();
    if (!std.mem.eql(f32, reloaded.readout, trained)) return error.GlideReadoutReloadMismatch;
    const final_eval = try evaluate(reloaded, eval);
    if (cfg.capture_trajectory) {
        const feature_path = try std.fs.path.join(a, &.{ stage.path, "features.safetensors" });
        defer a.free(feature_path);
        // Serving exposes both individual decisions and packed requests. Keep
        // an independent single-row reference for the strict reload check:
        // FP16 GEMMs can round differently when the packed row count changes.
        var single = try features(a, io, cfg.eval_file, session, &cb, tok, head, &train_ids, false, .{}, 1, false);
        defer single.deinit(a);
        try checkpoint.save(a, feature_path, &.{
            .{ .name = "train", .shape = &.{ train.labels.items.len, head.hidden_size }, .data = train.hidden.items },
            .{ .name = "eval", .shape = &.{ eval.labels.items.len, head.hidden_size }, .data = eval.hidden.items },
            .{ .name = "eval_single", .shape = &.{ single.labels.items.len, head.hidden_size }, .data = single.hidden.items },
        });
    }
    const report = try std.json.Stringify.valueAlloc(a, .{ .backend = "cuda", .trainable = "readout.weight", .qat = cfg.qat, .qat_updates = if (cfg.qat) |q| q.count(losses.items.len) else 0, .world_size = world.size, .training_metrics = "global", .backbone = head.config.backbone, .updates = trainer.identity().optimizer_step, .step_nll = losses.items, .eval_feature_batch_ends = eval.batch_ends.items, .initial_train = initial_train, .initial_eval = initial_eval, .final_train = final_train, .final_eval = final_eval }, .{ .whitespace = .indent_2 });
    defer a.free(report);
    const report_path = try std.fs.path.join(a, &.{ stage.path, "report.json" });
    defer a.free(report_path);
    try cwd.writeFile(io, .{ .sub_path = report_path, .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("GLiDE CUDA readout: {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "GLiDE CUDA rejects incompatible vision training settings before loading weights" {
    var cfg = Config{ .model_dir = "", .train_file = "", .eval_file = "", .output_dir = "output", .target = .vision };
    try std.testing.expectError(error.VisionTargetRequiresLora, cfg.validate());
    cfg.method = .qlora;
    try std.testing.expectError(error.VisionTargetRequiresLora, cfg.validate());
    cfg.target = .decision;
    cfg.vision_layers = .all;
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
    cfg.vision_layers = .last;
    cfg.vision_modules = &.{"attn.qkv"};
    try std.testing.expectError(error.VisionSettingsRequireVisionTarget, cfg.validate());
}

test "GLiDE CUDA readout objective scales and masks the gradient for each row" {
    const width = glide.max_options;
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

test "GLiDE CUDA training split identity includes ordered image pixels and preserves text identity" {
    const a = std.testing.allocator;
    const ids = [_]i32{ 3, 9, 12 };
    var red = try Tensor.initFloat32(a, "image_patches.0", &.{ 1, 1, 3 }, &.{ 1, 0, 0 });
    defer red.deinit();
    var blue = try Tensor.initFloat32(a, "image_patches.1", &.{ 1, 1, 3 }, &.{ 0, 0, 1 });
    defer blue.deinit();
    var old_text_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(&ids), &old_text_digest, .{});
    try std.testing.expectEqual(old_text_digest, exampleDigest(&ids, &.{}));
    const red_blue = exampleDigest(&ids, &.{ red, blue });
    try std.testing.expect(!std.mem.eql(u8, &red_blue, &exampleDigest(&ids, &.{ blue, red })));
    try std.testing.expect(!std.mem.eql(u8, &exampleDigest(&ids, &.{red}), &exampleDigest(&ids, &.{blue})));
    try std.testing.expectEqual(red_blue, exampleDigest(&ids, &.{ red.borrowedView("other-name"), blue }));
}
