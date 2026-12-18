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
const Session = @import("../backends/session.zig").Session;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const hf = @import("inference_hf_tokenizer");
const ops = @import("../ops/ops.zig");
const Shape = @import("../ops/resident_program_ops.zig").Shape;
const controller = @import("seeded_gradient_trainer.zig");
const checkpoint = @import("safetensors_checkpoint.zig");
const Staging = @import("embedding_gemma2_fs.zig").OwnedStagingDir;
const A = std.mem.Allocator;
const platform = @import("antfly_platform");

pub const Config = struct {
    model_dir: []const u8,
    train_file: []const u8,
    eval_file: []const u8,
    output_dir: []const u8,
    method: enum { readout, lora, qlora } = .readout,
    rank: u32 = 8,
    alpha: f32 = 16,
    epochs: u32 = 3,
    batch_size: u32 = 8,
    learning_rate: f64 = 0.0001,
    capture_trajectory: bool = false,
};

const Record = struct {
    text: []const u8,
    instruction: []const u8,
    options: []const prompt.Option,
    target: usize,
};
pub const Label = struct { options: usize, target: usize };
pub const Dataset = struct {
    hidden: std.ArrayList(f32) = .empty,
    labels: std.ArrayList(Label) = .empty,
    batch_ends: std.ArrayList(usize) = .empty,

    pub fn optionCount(self: Dataset) usize {
        var options: usize = 0;
        for (self.labels.items) |label| options = @max(options, label.options);
        return options;
    }

    fn deinit(self: *Dataset, a: A) void {
        self.hidden.deinit(a);
        self.labels.deinit(a);
        self.batch_ends.deinit(a);
    }
};
const Digests = std.AutoHashMap([32]u8, void);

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
        const extract = if (self.last_ffn_input) &factory.glideTrainingFfnInputs else &factory.glideTrainingFeatures;
        const hidden = try extract(session, cb, a, sorted[0..order.len], pad);
        defer a.free(hidden);
        if (hidden.len != order.len * head.hidden_size) return error.InvalidGlideFeatureShape;
        const dest = try result.hidden.addManyAsSlice(a, hidden.len);
        for (order, 0..) |row, i|
            @memcpy(dest[row * head.hidden_size ..][0..head.hidden_size], hidden[i * head.hidden_size ..][0..head.hidden_size]);
        try result.batch_ends.append(a, result.hidden.items.len / head.hidden_size);
        self.clear(a);
    }
};

// Borrow complete records from the reader. Only records crossing a buffer
// boundary need scratch space. The returned slice expires on the next call.
fn nextLine(a: A, reader: *std.Io.Reader, scratch: *std.ArrayList(u8), max_bytes: usize) !?[]const u8 {
    scratch.clearRetainingCapacity();
    while (true) {
        const bytes = reader.peekGreedy(1) catch |err| switch (err) {
            error.EndOfStream => return if (scratch.items.len == 0) null else scratch.items,
            else => return err,
        };
        const end = std.mem.findAny(u8, bytes, "\r\n") orelse bytes.len;
        if (end > max_bytes - scratch.items.len) return error.LineTooLong;
        const delimited = end < bytes.len;
        reader.toss(end + @as(usize, @intFromBool(delimited)));
        if (delimited and scratch.items.len == 0) {
            if (end == 0) continue;
            return bytes[0..end];
        }
        try scratch.appendSlice(a, bytes[0..end]);
        if (delimited) return scratch.items;
    }
}

fn features(a: A, io: std.Io, file: []const u8, session: Session, cb: *ops.ComputeBackend, tok: Tokenizer, head: *const glide.Head, train_ids: *Digests, training: bool, max_batch_rows: usize, last_ffn_input: bool) !Dataset {
    const input = try std.Io.Dir.cwd().openFile(io, file, .{});
    defer input.close(io);
    var buffer: [64 * 1024]u8 = undefined;
    var reader = input.readerStreaming(io, &buffer);
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(a);
    var result: Dataset = .{};
    errdefer result.deinit(a);
    const pad = @max(tok.specialTokens().pad_id, 0);
    var batch: FeatureBatch = .{ .last_ffn_input = last_ffn_input };
    defer {
        batch.clear(a);
        batch.rows.deinit(a);
    }
    while (try nextLine(a, &reader.interface, &scratch, 64 * 1024 * 1024)) |line| {
        const parsed = try std.json.parseFromSlice(Record, a, line, .{});
        defer parsed.deinit();
        const r = parsed.value;
        if (r.text.len == 0 or r.instruction.len == 0 or r.options.len < 2 or r.options.len > glide.max_options or r.target >= r.options.len) return error.InvalidGlideTrainingExample;
        for (r.options, 0..) |option, index| {
            if (option.key.len == 0) return error.InvalidGlideTrainingExample;
            for (r.options[0..index]) |previous| if (std.mem.eql(u8, previous.key, option.key)) return error.DuplicateGlideOption;
        }
        const rendered = try prompt.render(a, head.config.codes, r.text, .{ .kind = .choice, .name = "", .instructions = r.instruction, .options = r.options });
        defer a.free(rendered);
        const tokens = try prompt.encode(a, tok, &head.config, rendered);
        // A successful append transfers the tokens to the pending batch.
        var owned = true;
        defer if (owned) a.free(tokens);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(std.mem.sliceAsBytes(tokens), &digest, .{});
        if (training) try train_ids.put(digest, {}) else if (train_ids.contains(digest)) return error.OverlappingGlideTrainingSplit;
        const next_width = @max(tokens.len, batch.longest);
        if (batch.rows.items.len >= max_batch_rows or next_width > 4096 / (batch.rows.items.len + 1))
            try batch.flush(a, session, cb, head, pad, &result);
        try batch.rows.append(a, tokens);
        owned = false;
        batch.longest = @max(batch.longest, tokens.len);
        try result.labels.append(a, .{ .options = r.options.len, .target = r.target });
    }
    try batch.flush(a, session, cb, head, pad, &result);
    if (result.labels.items.len == 0) return error.EmptyGlideTrainingSplit;
    return result;
}

pub const Metrics = struct { nll: f64, correct: usize, rows: usize };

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

fn update(a: A, cb: *ops.ComputeBackend, trainer: *controller.Trainer, hidden: []const f32, labels: []const Label, head: *const glide.Head, capture: ?[]const u8) !f64 {
    const rows: i32 = @intCast(labels.len);
    const width: i32 = @intCast(head.hidden_size);
    const slot = &trainer.owner.regular_params.items[0];
    const options: i32 = @intCast(slot.weights.len / head.hidden_size);
    const x = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = hidden, .shape = &.{ rows, width } } }, .{});
    defer cb.free(x);
    const logits = try cb.primDotGeneral(x, slot.device.?.weight, &.{ rows, width }, &.{ options, width }, &.{1}, &.{1}, &.{}, &.{});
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

pub fn run(a: A, io: std.Io, cfg: Config) !void {
    if (!@import("build_options").enable_cuda) return error.CudaNotBuilt;
    const rate_f32: f32 = @floatCast(cfg.learning_rate);
    if (cfg.epochs == 0 or cfg.batch_size == 0 or !std.math.isFinite(rate_f32) or rate_f32 <= 0 or cfg.output_dir.len == 0) return error.InvalidGlideTrainingConfig;
    if (cfg.method != .readout and (cfg.rank == 0 or !std.math.isFinite(cfg.alpha) or cfg.alpha <= 0)) return error.InvalidGlideAdapterConfig;
    var session = if (cfg.method == .qlora) try factory.createGlideNf4TrainingSession(a, cfg.model_dir) else try factory.createCudaSession(a, cfg.model_dir);
    defer session.close();
    const head = factory.getGlideHead(session) orelse return error.ExpectedGlideModel;
    var cb = try factory.getComputeBackend(session, a);
    defer cb.deinit();
    if (cb.kind() != .cuda) return error.ExpectedCudaBackend;
    const cwd = std.Io.Dir.cwd();
    const tokenizer_path = try std.fs.path.join(a, &.{ cfg.model_dir, "tokenizer.json" });
    defer a.free(tokenizer_path);
    const tokenizer_bytes = try cwd.readFileAlloc(io, tokenizer_path, a, .limited(64 * 1024 * 1024));
    defer a.free(tokenizer_bytes);
    const tokenizer = try hf.HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    const tok = tokenizer.tokenizer();
    defer tok.deinitTokenizer();
    const trace_timing = platform.env.getenvBoolDefault("ANTFLY_GLIDE_TRAIN_TIMING", false);
    const features_start = if (trace_timing) platform.time.monotonicNs() else 0;
    var train_ids = Digests.init(a);
    defer train_ids.deinit();
    var train = try features(a, io, cfg.train_file, session, &cb, tok, head, &train_ids, true, feature_batch_rows, cfg.method != .readout);
    defer train.deinit(a);
    var eval = try features(a, io, cfg.eval_file, session, &cb, tok, head, &train_ids, false, feature_batch_rows, cfg.method != .readout);
    defer eval.deinit(a);

    if (cfg.method != .readout) return @import("glide_adapters.zig").trainAdapters(a, io, cfg, &cb, try factory.glideTailShape(session), head, train, eval);
    const features_end = if (trace_timing) platform.time.monotonicNs() else 0;
    const initial_train = try evaluate(head, train);
    const initial_eval = try evaluate(head, eval);
    // With zero weight decay and fresh Adam moments, rows outside every
    // training example's option mask stay bit-identical to the checkpoint.
    // Keep one fixed prefix for the whole job so moment updates for previously
    // active rows still execute when a later batch offers fewer choices.
    const active_options = train.optionCount();
    const active_weights = head.readout[0 .. active_options * head.hidden_size];
    const dims = [_]i32{ @intCast(active_options), @intCast(head.hidden_size) };
    var trainer = try controller.Trainer.init(a, &cb, &.{.{ .name = "weight", .values = active_weights, .dimensions = &dims, .group = 0 }}, .{
        .groups = &.{.{ .optimizer = .{ .weight_decay = 0 }, .schedule = .{ .constant = rate_f32 } }},
        .max_grad_norm = 0,
        .execution = .resident_cuda,
    });
    defer trainer.deinit();
    var stage = try Staging.create(a, io, cfg.output_dir, "training");
    defer stage.deinit();
    var losses: std.ArrayList(f64) = .empty;
    defer losses.deinit(a);
    if (trace_timing) try cb.synchronize();
    const updates_start = if (trace_timing) platform.time.monotonicNs() else 0;
    for (0..cfg.epochs) |_| {
        var i: usize = 0;
        while (i < train.labels.items.len) {
            const end = @min(i + cfg.batch_size, train.labels.items.len);
            const loss = try update(a, &cb, &trainer, train.hidden.items[i * head.hidden_size .. end * head.hidden_size], train.labels.items[i..end], head, if (cfg.capture_trajectory) stage.path else null);
            try losses.append(a, loss);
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
    const path = try std.fs.path.join(a, &.{ stage.path, glide.readout_file });
    defer a.free(path);
    const trained = try a.dupe(f32, head.readout);
    defer a.free(trained);
    @memcpy(trained[0..active_weights.len], trainer.owner.regular_params.items[0].weights);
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
    const final_train = try evaluate(reloaded, train);
    const final_eval = try evaluate(reloaded, eval);
    if (cfg.capture_trajectory) {
        const feature_path = try std.fs.path.join(a, &.{ stage.path, "features.safetensors" });
        defer a.free(feature_path);
        // Serving exposes both individual decisions and packed requests. Keep
        // an independent single-row reference for the strict reload check:
        // FP16 GEMMs can round differently when the packed row count changes.
        var single = try features(a, io, cfg.eval_file, session, &cb, tok, head, &train_ids, false, 1, false);
        defer single.deinit(a);
        try checkpoint.save(a, feature_path, &.{
            .{ .name = "train", .shape = &.{ train.labels.items.len, head.hidden_size }, .data = train.hidden.items },
            .{ .name = "eval", .shape = &.{ eval.labels.items.len, head.hidden_size }, .data = eval.hidden.items },
            .{ .name = "eval_single", .shape = &.{ single.labels.items.len, head.hidden_size }, .data = single.hidden.items },
        });
    }
    const report = try std.json.Stringify.valueAlloc(a, .{ .backend = "cuda", .trainable = "readout.weight", .backbone = head.config.backbone, .updates = trainer.identity().optimizer_step, .step_nll = losses.items, .eval_feature_batch_ends = eval.batch_ends.items, .initial_train = initial_train, .initial_eval = initial_eval, .final_train = final_train, .final_eval = final_eval }, .{ .whitespace = .indent_2 });
    defer a.free(report);
    const report_path = try std.fs.path.join(a, &.{ stage.path, "report.json" });
    defer a.free(report_path);
    try cwd.writeFile(io, .{ .sub_path = report_path, .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("GLiDE CUDA readout: {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "GLiDE CUDA training streams splits in order with a per-record limit" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "data", .data = "\n1234567\r\n\rabc\rd\n\n7654321" });
    const file = try tmp.dir.openFile(io, "data", .{});
    defer file.close(io);
    var buffer: [3]u8 = undefined;
    var reader = file.readerStreaming(io, &buffer);
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(a);
    for ([_][]const u8{ "1234567", "abc", "d", "7654321" }) |expected| {
        try std.testing.expectEqualStrings(expected, (try nextLine(a, &reader.interface, &scratch, 7)).?);
    }
    try std.testing.expect(try nextLine(a, &reader.interface, &scratch, 7) == null);
    var oversized = std.Io.Reader.fixed("12345678\n");
    try std.testing.expectError(error.LineTooLong, nextLine(a, &oversized, &scratch, 7));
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
