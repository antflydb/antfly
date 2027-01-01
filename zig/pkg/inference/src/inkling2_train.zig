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

//! Text SFT for Inkling 2 attention and vocabulary LoRA on the frozen packed base.
const std = @import("std");
const parallel = @import("ops/cuda/data_parallel.zig");
const platform = @import("antfly_platform");
const HfTokenizer = @import("inference_hf_tokenizer").HfTokenizer;
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const decoder = @import("architectures/inkling2_decoder_cuda.zig");
const files = @import("util/c_file.zig");
const training = @import("finetune/frozen_head_lora_cuda.zig");
const state = @import("finetune/inkling2_training_state.zig");
const full = @import("finetune/inkling2_lora_cuda.zig");
const attention = @import("architectures/inkling2_attention_weights.zig");
const controls = @import("finetune/training_controls.zig");
const GradientWindow = full.GradientWindow;
const checkpoint_io = @import("finetune/cuda_lora_checkpoint.zig");
const saveAndVerify = checkpoint_io.saveAndVerify;
const writeResult = @import("finetune/cuda_lora_checkpoint.zig").writeResult;
const cuda = @import("ops/cuda/buffer.zig");
const Loss = @import("ops/cuda/softcapped_cross_entropy.zig").Module;
const Context = @import("ops/cuda/context.zig").CudaContext;

const Allocator = std.mem.Allocator;
const examples_io = @import("finetune/inkling2_examples.zig");
const Example = examples_io.Example;
const readExamples = examples_io.readExamples;
const Options = struct {
    model_dir: []const u8,
    dataset: []const u8,
    output_dir: []const u8,
    evaluation: ?[]const u8 = null,
    rank: u32 = 8,
    steps: u32 = 8,
    max_tokens: u32 = 2048,
    rate: f64 = 0.001,
    seed: u64 = 7,
    qat: ?@import("finetune/qat_codec.zig").Schedule = null,
    expert: ?full.ExpertTarget = null,
    require_expert_activity: bool = false,
    save_state: bool = false,
    capture_trajectory: ?[]const u8 = null,
    resume_state: ?[]const u8 = null,
    dataset_format: enum { chat, token_fixture } = .chat,
    arithmetic: full.Arithmetic = .fast,
    targets: enum { head, all } = .head,
    controls: controls.Config = .{},
    distributed_eval: bool = false,
    scoring: enum { full, validation } = .full,
    metrics_dir: ?[]const u8 = null,
    more: bool = false,
};

fn options(args: *std.process.Args.Iterator, model_dir: []const u8) !Options {
    var opts: Options = .{
        .model_dir = model_dir,
        .dataset = args.next() orelse return error.InvalidArguments,
        .output_dir = args.next() orelse return error.InvalidArguments,
    };
    while (args.next()) |name| {
        if (std.mem.eql(u8, name, "--ptq-q8-0") or std.mem.eql(u8, name, "--ptq-q4-k")) {
            if (opts.qat != null) return error.InvalidArguments;
            opts.qat = .{ .format = if (std.mem.eql(u8, name, "--ptq-q8-0")) .q8_0 else .q4_k, .mode = .ptq };
            continue;
        }
        if (std.mem.eql(u8, name, "--require-expert-activity")) {
            opts.require_expert_activity = true;
            continue;
        }
        if (std.mem.eql(u8, name, "--save-state")) {
            opts.save_state = true;
            continue;
        }
        if (std.mem.eql(u8, name, "--next")) {
            opts.more = true;
            break;
        }
        if (std.mem.eql(u8, name, "--distributed-eval")) {
            opts.distributed_eval = true;
            continue;
        }
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, name, "--qat-expert")) {
            if (opts.expert != null) return error.InvalidArguments;
            opts.expert = try full.ExpertTarget.parse(value);
        } else if (std.mem.eql(u8, name, "--qat-q8-0-start") or std.mem.eql(u8, name, "--qat-q4-k-start")) {
            if (opts.qat != null) return error.InvalidArguments;
            opts.qat = .{ .format = if (std.mem.eql(u8, name, "--qat-q8-0-start")) .q8_0 else .q4_k, .start_step = try std.fmt.parseInt(u32, value, 10) };
        } else if (std.mem.eql(u8, name, "--eval-every")) {
            opts.controls.eval_every = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--patience")) {
            opts.controls.patience = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--min-delta")) {
            opts.controls.min_delta = try std.fmt.parseFloat(f32, value);
        } else if (std.mem.eql(u8, name, "--max-grad-norm")) {
            opts.controls.max_grad_norm = try std.fmt.parseFloat(f32, value);
        } else if (std.mem.eql(u8, name, "--warmup-steps")) {
            opts.controls.warmup_steps = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--decay-end-step")) {
            opts.controls.decay_end_step = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--accumulation-steps")) {
            opts.controls.accumulation_steps = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--metrics-dir")) {
            opts.metrics_dir = value;
        } else if (std.mem.eql(u8, name, "--scoring")) {
            opts.scoring = std.meta.stringToEnum(@TypeOf(opts.scoring), value) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, name, "--capture-trajectory")) {
            opts.capture_trajectory = value;
        } else if (std.mem.eql(u8, name, "--resume-state")) {
            opts.resume_state = value;
        } else if (std.mem.eql(u8, name, "--eval-dataset")) {
            opts.evaluation = value;
        } else if (std.mem.eql(u8, name, "--rank")) {
            opts.rank = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--steps")) {
            opts.steps = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--max-tokens")) {
            opts.max_tokens = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, name, "--learning-rate")) {
            opts.rate = try std.fmt.parseFloat(f64, value);
        } else if (std.mem.eql(u8, name, "--seed")) {
            opts.seed = try std.fmt.parseInt(u64, value, 10);
        } else if (std.mem.eql(u8, name, "--dataset-format")) {
            opts.dataset_format = std.meta.stringToEnum(@TypeOf(opts.dataset_format), value) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, name, "--arithmetic")) {
            opts.arithmetic = std.meta.stringToEnum(full.Arithmetic, value) orelse return error.InvalidArguments;
        } else if (std.mem.eql(u8, name, "--targets")) {
            opts.targets = std.meta.stringToEnum(@TypeOf(opts.targets), value) orelse return error.InvalidArguments;
        } else return error.InvalidArguments;
    }
    if (opts.rank == 0 or opts.steps == 0 or opts.steps > 16777216 or opts.max_tokens < 2 or
        (opts.arithmetic != .fast and opts.targets != .all) or
        ((opts.save_state or opts.resume_state != null) and opts.targets != .all) or
        (opts.capture_trajectory != null and opts.dataset_format != .token_fixture) or
        (opts.dataset_format == .token_fixture and (opts.targets != .all or opts.steps < 2 or opts.resume_state != null)) or
        !training.validLearningRate(opts.rate)) return error.InvalidArguments;
    if (opts.qat) |schedule| {
        if (opts.targets != .all or opts.arithmetic != .fast) return error.UnsupportedQatTarget;
        try schedule.check(opts.steps);
    }
    if (opts.require_expert_activity and opts.expert == null) return error.InvalidArguments;
    if (opts.expert != null and (opts.qat == null or opts.qat.?.mode != .qat or opts.qat.?.start_step != 0 or opts.dataset_format != .chat)) return error.UnsupportedQatTarget;
    try opts.controls.validate(opts.steps, opts.evaluation != null);
    if (opts.scoring == .validation and opts.evaluation == null) return error.MissingEvaluationDataset;
    if ((opts.targets != .all or opts.dataset_format != .chat) and
        (!std.meta.eql(opts.controls, controls.Config{}) or opts.metrics_dir != null or
            opts.distributed_eval or opts.scoring != .full or opts.more)) return error.UnsupportedTrainingControls;
    return opts;
}

fn cacheBatch(allocator: Allocator, model: *decoder.Decoder, loss: *Loss, example: Example) !training.Batch {
    const ctx = model.ctx;
    const inputs = example.inputs;
    const first = inputs.len - example.targets.len;
    const targets = example.targets;
    const fast = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
    const chunk: u32 = @intCast(@min(inputs.len, decoder.trainingPrefillRows(inputs.len, fast)));
    const width = model.text.hidden_size;
    const row_bytes = @as(usize, width) * 2;

    var req: decoder.Request = undefined;
    try req.initWithPrefill(allocator, model, @intCast(inputs.len), chunk);
    defer req.deinit() catch @panic("unable to drain CUDA feature capture");
    req.use_dense = fast;
    req.use_native_prefill = chunk >= decoder.native_prefill_min_rows;
    req.training_prefill_prefix = true;
    try req.appendTokens(inputs[0..first]);
    var features = try cuda.DeviceBuffer.alloc(ctx, targets.len * row_bytes);
    defer features.free(ctx);
    var offset: usize = 0;
    while (offset < targets.len) {
        const count = @min(targets.len - offset, decoder.trainingRowsAtPosition(req.position(), chunk));
        const dest = try features.borrowRange(offset * row_bytes, count * row_bytes);
        try req.appendTrainingFeatures(inputs[first + offset ..][0..count], dest);
        offset += count;
    }
    return training.Batch.init(ctx, loss, features, targets, width, model.text.unpadded_vocab_size);
}

fn maxRows(examples: []const Example) u32 {
    var rows: u32 = 0;
    for (examples) |example| rows = @max(rows, @as(u32, @intCast(example.targets.len)));
    return rows;
}

fn evaluate(trainer: *training.Trainer, batches: []const training.Batch) !?f64 {
    if (batches.len == 0) return null;
    var sum: f64 = 0;
    var rows: f64 = 0;
    for (batches) |batch| {
        const count: f64 = @floatFromInt(batch.rows);
        sum += count * try trainer.evaluate(batch);
        rows += count;
    }
    return sum / rows;
}

fn evaluateFull(trainer: *full.Trainer, examples: []const Example, distributed: bool) !?f64 {
    if (examples.len == 0) return null;
    const world = trainer.head.world;
    var sum: f64 = 0;
    var count: usize = 0;
    var start: usize = 0;
    while (start < examples.len) {
        const n = @min(256, examples.len - start);
        var losses: [256]f64 = @splat(0);
        const chunk = examples[start..][0..n];
        for (chunk, 0..) |example, i| {
            if (distributed and (start + i) % world.size != world.rank) continue;
            losses[i] = try trainer.evaluate(example.inputs, example.targets);
        }
        if (distributed and world.size > 1) try trainer.head.group.?.gatherScores(trainer.model.ctx, losses[0..n]);
        for (chunk, losses[0..n]) |example, loss| {
            if (!std.math.isFinite(loss)) return error.NonFiniteEvaluationLoss;
            sum += loss * @as(f64, @floatFromInt(example.targets.len));
            count += example.targets.len;
        }
        start += n;
    }
    return sum / @as(f64, @floatFromInt(count));
}

const Scores = struct { train: ?f64, eval: ?f64 };

fn score(trainer: *full.Trainer, opts: Options, train: []const Example, eval: []const Example) !Scores {
    return .{
        .train = if (opts.scoring == .full) try evaluateFull(trainer, train, opts.distributed_eval) else null,
        .eval = try evaluateFull(trainer, eval, opts.distributed_eval),
    };
}

const Qualification = struct {
    io: std.Io,
    source: std.Io.Dir,
    active_lora: bool,
    initial: [3][]const u8 = undefined,
    captured: [5][]const u8 = undefined,

    const initial_names = [_][]const u8{ "attention_initial.f32", "head_a_initial.f32", "head_b_initial.f32" };
    const captured_names = [_][]const u8{ "attention_gradient.f32", "attention_updated.f32", "head_a_gradient.f32", "head_b_gradient.f32", "features.bf16" };

    fn open(a: Allocator, io: std.Io, opts: Options) !Qualification {
        var source = try std.Io.Dir.cwd().openDir(io, opts.dataset, .{});
        errdefer source.close(io);
        const data = try source.readFileAlloc(io, "native.json", a, .limited(8192));
        defer a.free(data);
        const parsed = try std.json.parseFromSlice(struct { rank: u32, active_lora: bool }, a, data, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        if (parsed.value.rank != opts.rank) return error.InvalidInkling2QualificationFixture;
        return .{ .io = io, .source = source, .active_lora = parsed.value.active_lora };
    }

    fn readTokens(self: Qualification, a: Allocator, name: []const u8, max_tokens: u32, vocab: u32) ![]const u32 {
        const bytes = try self.source.readFileAlloc(self.io, name, a, .limited(@as(usize, max_tokens) * 4 + 1));
        defer a.free(bytes);
        if (bytes.len == 0 or bytes.len % 4 != 0) return error.InvalidInkling2QualificationFixture;
        const tokens = try a.alloc(u32, bytes.len / 4);
        errdefer a.free(tokens);
        for (tokens, 0..) |*token, i| {
            token.* = std.mem.readInt(u32, bytes[4 * i ..][0..4], .little);
            if (token.* >= vocab) return error.InvalidInkling2Token;
        }
        return tokens;
    }

    fn examples(self: Qualification, a: Allocator, opts: Options, vocab: u32) ![]const Example {
        const inputs = try self.readTokens(a, "tokens.u32", opts.max_tokens - 1, vocab);
        const targets = try self.readTokens(a, "targets.u32", opts.max_tokens - 1, vocab);
        if (targets.len > inputs.len) return error.InvalidInkling2QualificationFixture;
        const set = try a.alloc(Example, 1);
        set[0] = .{ .inputs = inputs, .targets = targets };
        return set;
    }

    fn initialize(self: *Qualification, a: Allocator, trainer: *full.Trainer) !void {
        const head = trainer.head;
        const ctx = trainer.model.ctx;
        for (initial_names, [_]cuda.DeviceBuffer{ trainer.parameters.values, head.a.values, head.b.values }, &self.initial) |name, dest, *saved| {
            const bytes = try self.source.readFileAlloc(self.io, name, a, .limited(dest.len + 1));
            if (bytes.len != dest.len) return error.InvalidInkling2QualificationFixture;
            var i: usize = 0;
            while (i < bytes.len) : (i += 4) {
                const value: f32 = @bitCast(std.mem.readInt(u32, bytes[i..][0..4], .little));
                if (!std.math.isFinite(value)) return error.NonFiniteTrainingWeights;
            }
            try dest.copyFromHost(ctx, bytes);
            try ctx.synchronize();
            saved.* = bytes;
        }
    }

    fn capture(self: *Qualification, a: Allocator, trainer: *full.Trainer) !void {
        const ctx = trainer.model.ctx;
        const head = trainer.head;
        const buffers = [_]cuda.DeviceBuffer{
            trainer.parameters.gradient, trainer.parameters.values, head.a.gradient, head.b.gradient, trainer.tape.?.features,
        };
        for (buffers, &self.captured) |device, *result| {
            var pinned = try cuda.HostBuffer.alloc(ctx, device.len);
            defer pinned.free(ctx);
            try device.copyToHost(ctx, pinned.bytes());
            try ctx.synchronize();
            result.* = try a.dupe(u8, pinned.constBytes());
        }
    }

    fn publish(self: Qualification, a: Allocator, opts: Options, example: Example, losses: []const f64, timings: []const f64, peak: usize, heldout: []const Example, initial_eval: ?f64, final_eval: ?f64) !void {
        var out = try std.Io.Dir.cwd().openDir(self.io, opts.output_dir, .{});
        defer out.close(self.io);
        try out.writeFile(self.io, .{ .sub_path = "tokens.u32", .data = std.mem.sliceAsBytes(example.inputs) });
        try out.writeFile(self.io, .{ .sub_path = "targets.u32", .data = std.mem.sliceAsBytes(example.targets) });
        for (initial_names, self.initial) |name, data|
            try out.writeFile(self.io, .{ .sub_path = name, .data = data });
        for (captured_names, self.captured) |name, data|
            try out.writeFile(self.io, .{ .sub_path = name, .data = data });
        if (heldout.len > 0) {
            const eval_tokens = try std.json.Stringify.valueAlloc(a, heldout, .{});
            defer a.free(eval_tokens);
            try out.writeFile(self.io, .{ .sub_path = "heldout_tokens.json", .data = eval_tokens });
        }
        const summary = try std.json.Stringify.valueAlloc(a, .{
            .rank = opts.rank,
            .active_lora = self.active_lora,
            .learning_rate = opts.rate,
            .heldout_nll_before = initial_eval,
            .heldout_nll_after = final_eval,
            .arithmetic = opts.arithmetic,
            .loss = losses,
            .steps_s = timings,
            .peak_bytes = peak,
        }, .{ .whitespace = .indent_2 });
        defer a.free(summary);
        try out.writeFile(self.io, .{ .sub_path = "native.json", .data = summary });
    }
};

fn trainingDigest(a: Allocator, opts: Options, source: *const checkpoint.Checkpoint, trainer: *full.Trainer, examples: []const Example, eval: []const Example, base_hash: *?state.Hasher) !state.Digest {
    var hash = state.Hasher.init(.{});
    if (base_hash.*) |cached| {
        hash = cached;
    } else {
        const config = try std.json.Stringify.valueAlloc(a, source.config.value, .{});
        defer a.free(config);
        state.hashInt(&hash, u64, config.len);
        trainer.head.world.bind(&hash);
        hash.update(config);
        state.hashInt(&hash, u64, source.reader.file_bytes.len);
        files.MmapRegion.adviseBytesSequential(source.reader.file_bytes);
        hash.update(source.reader.file_bytes);
        base_hash.* = hash;
    }
    state.hashInt(&hash, u64, opts.seed);
    state.hashInt(&hash, u32, opts.rank);
    state.hashInt(&hash, u64, @bitCast(opts.rate));
    state.hashInt(&hash, u8, @backingInt(opts.arithmetic));
    // Exact resume binds the optimizer snapshot to the decoder's backward arithmetic.
    hash.update("fused-adamw-f32-v1");
    if (opts.arithmetic == .reference) hash.update("reference-adjoint-v5-bounded-gqa-clamp");
    state.hashInt(&hash, u32, trainer.head.max_rows);
    if (opts.qat) |schedule| {
        hash.update(if (schedule.format == .q8_0) "merged-bf16-q8_0-v1" else "merged-bf16-q4_k-v1");
        hash.update(&.{@backingInt(schedule.mode)});
        state.hashInt(&hash, u64, schedule.start_step);
    }
    if (opts.expert) |expert| {
        hash.update("packed-expert-ste-v1");
        state.hashInt(&hash, u32, expert.layer);
        state.hashInt(&hash, u32, expert.id);
        hash.update(@tagName(expert.projection));
    }
    const device = trainer.model.ctx.info;
    state.hashInt(&hash, i32, device.driver_version);
    state.hashInt(&hash, i32, device.compute_major);
    state.hashInt(&hash, i32, device.compute_minor);
    state.hashInt(&hash, u64, trainer.model.blas.version orelse 0);
    state.hashInt(&hash, u32, if (trainer.reference) |schedule| schedule.bf16_blas.version else 0);
    if (!std.meta.eql(opts.controls, controls.Config{})) {
        hash.update("optimizer-controls-v1");
        const encoded = try std.json.Stringify.valueAlloc(a, opts.controls, .{});
        defer a.free(encoded);
        hash.update(encoded);
    }
    if (opts.controls.eval_every > 0) hashExamples(&hash, eval);
    hashExamples(&hash, examples);
    var digest: state.Digest = undefined;
    hash.final(&digest);
    return digest;
}

fn hashExamples(hash: *state.Hasher, examples: []const Example) void {
    state.hashInt(hash, u64, examples.len);
    for (examples) |example| {
        for ([_][]const u32{ example.inputs, example.targets }) |tokens| {
            state.hashInt(hash, u64, tokens.len);
            for (tokens) |token| state.hashInt(hash, u32, token);
        }
    }
}

fn captureTrajectoryStep(io: std.Io, dir: std.Io.Dir, trainer: *full.Trainer, step: usize) !void {
    const ctx = trainer.model.ctx;
    const head = trainer.head;
    const names = [_][]const u8{ "attention_gradient", "attention_weights", "head_a_gradient", "head_b_gradient", "head_a_weights", "head_b_weights" };
    for (names, [_]cuda.DeviceBuffer{
        trainer.parameters.gradient, trainer.parameters.values, head.a.gradient, head.b.gradient, head.a.values, head.b.values,
    }) |name, device| {
        var host = try cuda.HostBuffer.alloc(ctx, device.len);
        defer host.free(ctx);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try device.copyToHost(ctx, host.bytes());
        try ctx.synchronize();
        var buffer: [96]u8 = undefined;
        try dir.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&buffer, "step-{d}-{s}.f32", .{ step, name }), .data = host.constBytes() });
    }
}

const Phases = struct {
    runtime_init: f64 = 0,
    model_load: f64 = 0,
    digest_restore: f64 = 0,
    initial_scoring: f64 = 0,
    updates: f64 = 0,
    periodic_validation: f64 = 0,
    best_exports: f64 = 0,
    final_scoring: f64 = 0,
    export_reload: f64 = 0,
    reload_scoring: f64 = 0,
    state_save: f64 = 0,
};

const now = platform.time.monotonicNs;
fn elapsed(start: u64) f64 {
    return @as(f64, @floatFromInt(now() - start)) / 1e9;
}

const Metrics = controls.Metrics;

const Validation = struct { step: u32, nll: f64, improved: bool, bad_count: u32 };

fn trainFull(fingerprint: ?[64]u8, a: Allocator, io: std.Io, opts: Options, model: *decoder.Decoder, source: *const checkpoint.Checkpoint, head: *training.Trainer, train: []const Example, eval: []const Example, qualification: ?*Qualification, base_hash: *?state.Hasher, startup: Phases) !void {
    var trainer = try full.Trainer.initWithExpert(a, model, head, opts.seed, opts.arithmetic, opts.expert);
    defer trainer.deinit();
    var trace_output: ?std.Io.Dir = null;
    defer if (trace_output) |dir| dir.close(io);
    if (opts.capture_trajectory) |path| {
        try std.Io.Dir.cwd().createDir(io, path, .default_dir);
        trace_output = try std.Io.Dir.cwd().openDir(io, path, .{});
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    if (qualification) |capture| try capture.initialize(arena.allocator(), &trainer);
    const world = head.world;
    const ctx = model.ctx;
    const config = opts.controls;
    var phases = startup;
    var tick = now();
    const digest = if (head.group != null or opts.save_state or opts.resume_state != null)
        try trainingDigest(a, opts, source, &trainer, train, eval, base_hash)
    else
        null;
    var monitor = controls.Monitor.init(config);
    var activity: ?state.ExpertActivity = if (opts.expert != null) .{} else null;
    const completed = if (opts.resume_state) |path| try state.restoreState(a, io, path, config, opts.steps, &trainer, digest.?, &monitor, &activity) else 0;
    if (head.group) |group| {
        var hash = state.Hasher.init(.{});
        hash.update(&digest.?);
        hash.update(std.mem.asBytes(&completed));
        // Launch settings must agree across workers, but may change on resume.
        hash.update(std.mem.asBytes(&opts.steps));
        hash.update(&.{ @intFromBool(opts.distributed_eval), @backingInt(opts.scoring), @intFromBool(opts.more) });
        if (monitor.best_step != 0) hash.update(&monitor.snapshot());
        if (activity) |stats| {
            hash.update(&stats.snapshot());
            hash.update(&.{@intFromBool(opts.require_expert_activity)});
        }
        if (opts.distributed_eval and config.eval_every == 0) hashExamples(&hash, eval);
        var identity: state.Digest = undefined;
        hash.final(&identity);
        try group.agree(ctx, identity);
        if (completed != 0) try group.verifyState(ctx, state.slots(&trainer));
    }
    phases.digest_restore += elapsed(tick);
    var window = try GradientWindow.init(a, ctx, trainer.gradients(), config.accumulation_steps > 1, config.max_grad_norm > 0);
    defer window.deinit(ctx);
    const metrics = try Metrics.open(a, io, opts.metrics_dir, world.rank);
    defer if (metrics.file) |file| file.close(io);
    var publication = if (world.rank == 0 and opts.qat != null) try checkpoint_io.QatOutput.init(a, io, opts.output_dir) else null;
    defer if (publication) |*output| output.deinit();
    const output_dir = if (publication) |output| output.stage.path else opts.output_dir;
    if (world.rank == 0 and publication == null) try std.Io.Dir.cwd().createDir(io, output_dir, .default_dir);
    tick = now();
    var quantized = if (opts.qat != null) try full.Quantized.init(arena.allocator(), &trainer, opts.qat.?) else null;
    defer if (quantized) |*q| q.deinit(&trainer);
    // Score the deployment objective, even while optimizer steps are still floating point.
    if (quantized) |*q| try q.bind(&trainer, true);
    const initial = try score(&trainer, opts, train, eval);
    phases.initial_scoring = elapsed(tick);
    var validations: std.ArrayList(Validation) = .empty;
    defer validations.deinit(a);
    const timings = try arena.allocator().alloc(f64, opts.steps - completed);
    const losses = try arena.allocator().alloc(f64, opts.steps - completed);
    var finished = completed;
    while (finished < opts.steps) {
        const index = finished - completed;
        const step = finished + 1;
        const rate = config.rate(opts.rate, step);
        var region = full.UpdateRegion{ .trainer = &trainer, .examples = train, .config = config, .window = &window, .step = step, .rate = rate };
        const start = now();
        if (quantized) |*q| try q.bind(&trainer, opts.qat.?.active(finished));
        const result = try region.execute();
        const scale = result.scale;
        const local_loss = result.loss;
        const input_tokens = region.input_tokens;
        const supervised = region.supervised;
        timings[index] = elapsed(start);
        phases.updates += timings[index];
        const global_loss = if (head.group) |group| try group.meanLoss(ctx, local_loss) else local_loss;
        if (!std.math.isFinite(global_loss)) return error.NonFiniteTrainingLoss;
        losses[index] = global_loss;
        finished = step;
        if (trace_output) |dir| try captureTrajectoryStep(io, dir, &trainer, step);
        if (index == 0) if (qualification) |capture| try capture.capture(arena.allocator(), &trainer);
        std.debug.print("step {d} loss={d:.6} grad_norm={d:.6} attention_grad_norm={d:.6} input_tokens={d} supervised_tokens={d} seconds={d:.4}\n", .{ step, global_loss, result.gradient_norm, region.attention_gradient_norm, input_tokens, supervised, timings[index] });
        if (opts.expert) |target| {
            var busiest: usize = 0;
            for (region.expert_routes, 0..) |n, i| {
                if (n > region.expert_routes[busiest]) busiest = i;
            }
            if (region.expert_routes[busiest] == 0) return error.MissingExpertRoutes;
            var routes = region.expert_routes[target.id];
            // The gradient norm is already global. Gather each worker's exact
            // route count once per accumulated update, including idle ranks.
            if (world.size > 1) {
                var offset: usize = 0;
                var total: u64 = 0;
                while (offset < world.size) : (offset += 256) {
                    var counts: [256]f64 = @splat(0);
                    const n = @min(counts.len, world.size - offset);
                    if (world.rank >= offset and world.rank < offset + n) counts[world.rank - offset] = @floatFromInt(routes);
                    try head.group.?.gatherScores(ctx, counts[0..n]);
                    for (counts[0..n]) |count| total += @intFromFloat(count);
                }
                routes = total;
            }
            try activity.?.observe(routes, region.expert_gradient_norm);
            std.debug.print("expert step={d} routes={d} grad_norm={e} busiest_id={d} busiest_routes={d}\n", .{ step, region.expert_routes[target.id], region.expert_gradient_norm, busiest, region.expert_routes[busiest] });
        }
        try metrics.log(.{
            .event = "update",
            .rank = world.rank,
            .step = step,
            .first_row = config.row(step - 1, 0, world.size, world.rank, train.len),
            .row_stride = world.size,
            .conversations = config.accumulation_steps,
            .local_loss = local_loss,
            .global_loss = global_loss,
            .learning_rate = rate,
            .grad_norm = result.gradient_norm,
            .attention_grad_norm = region.attention_gradient_norm,
            .expert_grad_norm = region.expert_gradient_norm,
            .local_expert_routes = if (opts.expert) |target| region.expert_routes[target.id] else 0,
            .clip_scale = scale,
            .input_tokens = input_tokens,
            .supervised_tokens = supervised,
            .seconds = timings[index],
        });

        if (!config.due(step)) continue;
        tick = now();
        if (quantized) |*q| try q.bind(&trainer, true);
        const nll = (try evaluateFull(&trainer, eval, opts.distributed_eval)).?;
        const improved = try monitor.observe(step, nll);
        if (head.group) |group| {
            var hash = state.Hasher.init(.{});
            hash.update(&monitor.snapshot());
            hash.update(std.mem.asBytes(&improved));
            try group.agree(ctx, state.finish(hash));
        }
        const point = Validation{ .step = step, .nll = nll, .improved = improved, .bad_count = monitor.stop.bad_count };
        try validations.append(a, point);
        phases.periodic_validation += elapsed(tick);
        try metrics.log(.{ .event = "validation", .rank = world.rank, .result = point });
        if (improved) {
            tick = now();
            if (head.group) |group| try group.verifyState(ctx, state.slots(&trainer));
            if (world.rank == 0) {
                const path = try std.fmt.allocPrint(a, "{s}/best-step-{d}", .{ output_dir, step });
                defer a.free(path);
                try saveAndVerify(a, io, path, opts.model_dir, head, &trainer);
                if (quantized) |*q| try q.save(a, io, path);
                try writeResult(a, io, path, .{ .expert_activity = activity, .qat_expert = opts.expert, .qat = opts.qat, .qat_updates = if (opts.qat) |schedule| schedule.count(step) else 0, .base_checkpoint_blake3 = &fingerprint.?, .steps = step, .eval_nll_after = nll });
                if (opts.save_state) try state.saveState(a, io, path, &trainer, step, digest.?, monitor, activity);
            }
            phases.best_exports += elapsed(tick);
        }
        if (monitor.stop.stopped) break;
    }
    if (activity) |stats| {
        if (stats.active_updates == 0 and world.rank == 0)
            std.log.warn("selected expert received {d} routed tokens and no nonzero gradients since step {d}", .{ stats.routed_tokens, stats.tracked_from_step });
        try stats.check(opts.require_expert_activity);
    }
    if (head.group) |group| try group.verifyState(ctx, state.slots(&trainer));
    if (world.rank != 0 and !opts.distributed_eval) return;
    tick = now();
    if (quantized) |*q| try q.bind(&trainer, true);
    // Reuse a validation collected at the exact same optimizer boundary.
    const final = if (config.due(finished)) Scores{
        .train = if (opts.scoring == .full) try evaluateFull(&trainer, train, opts.distributed_eval) else null,
        .eval = validations.items[validations.items.len - 1].nll,
    } else try score(&trainer, opts, train, eval);
    phases.final_scoring = elapsed(tick);
    tick = now();
    if (world.rank == 0) try checkpoint_io.saveInto(a, io, output_dir, opts.model_dir, head, &trainer);
    if (quantized) |*q| {
        // Rebuild from reloaded factors before checking the score.
        try q.bind(&trainer, true);
        if (world.rank == 0) try q.save(a, io, output_dir);
    }
    phases.export_reload = elapsed(tick);
    tick = now();
    if (!std.meta.eql(final, try score(&trainer, opts, train, eval))) return error.AdapterRoundTripMismatch;
    phases.reload_scoring = elapsed(tick);
    if (world.rank != 0) return;
    tick = now();
    if (opts.save_state) try state.saveState(a, io, output_dir, &trainer, finished, digest.?, monitor, activity);
    phases.state_save = elapsed(tick);
    const updates = finished - completed;
    const best_dir = if (monitor.best_step > completed)
        try std.fmt.allocPrint(arena.allocator(), "best-step-{d}", .{monitor.best_step})
    else
        null;
    if (qualification) |capture| {
        var staged = opts;
        staged.output_dir = output_dir;
        try capture.publish(a, staged, train[0], losses, timings, ctx.device_allocations.snapshot().physical_peak, eval, initial.eval, final.eval);
    }
    try writeResult(a, io, output_dir, .{
        .expert_activity = activity,
        .base_checkpoint_blake3 = &fingerprint.?,
        .targets = checkpoint.layer_count * attention.lora_projection_weights.len + 1 + @as(usize, @intFromBool(opts.expert != null)),
        .qat_expert = opts.expert,
        .decoder_visits = checkpoint.visit_count,
        .device = ctx.info.nameSlice(),
        .steps = finished,
        .qat = opts.qat,
        .qat_updates = if (opts.qat) |schedule| schedule.count(finished) else 0,
        .requested_steps = opts.steps,
        .resumed_steps = completed,
        .training_state = if (opts.save_state) state.file_name else null,
        .rank = opts.rank,
        .world_size = world.size,
        .global_batch_size = world.size * config.accumulation_steps,
        .arithmetic = opts.arithmetic,
        .seed = opts.seed,
        .learning_rate = opts.rate,
        .controls = config,
        .distributed_eval = opts.distributed_eval,
        .scoring = opts.scoring,
        .train_examples = train.len,
        .eval_examples = eval.len,
        .train_nll_before = initial.train,
        .train_nll_after = final.train,
        .eval_nll_before = initial.eval,
        .eval_nll_after = final.eval,
        .validations = validations.items,
        .stopped_early = monitor.stop.stopped,
        .best_step = if (monitor.best_step == 0) null else @as(?u32, monitor.best_step),
        .best_eval_nll = monitor.best_nll,
        .best_checkpoint = best_dir,
        .best_from_previous_run = monitor.best_step > 0 and monitor.best_step <= completed,
        .phase_seconds = phases,
        .step_seconds = timings[0..updates],
        .step_losses = losses[0..updates],
        .device_peak_bytes = ctx.device_allocations.snapshot().physical_peak,
        .adapter_reload_exact = true,
    });
    if (publication) |*output| try output.publish(opts.save_state);
}

pub fn main(init: std.process.Init) !void {
    const a = std.heap.c_allocator;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const model_dir = args.next() orelse "--help";
    if (std.mem.eql(u8, model_dir, "merge-adapter")) {
        const base = args.next() orelse return error.InvalidArguments;
        const adapter = args.next() orelse return error.InvalidArguments;
        const output = args.next() orelse return error.InvalidArguments;
        if (args.next() != null) return error.InvalidArguments;
        return @import("finetune/lora_merge.zig").runCuda(init.io, base, adapter, output, .inkling2);
    }
    if (std.mem.eql(u8, model_dir, "--help")) {
        std.debug.print("usage: antfly-inference-inkling2-train-cuda merge-adapter MODEL ADAPTER OUTPUT_DIR\n       antfly-inference-inkling2-train-cuda MODEL DATASET.jsonl OUTPUT_DIR [--targets head|all] [--arithmetic fast|reference] [--dataset-format chat|token_fixture] [--capture-trajectory DIR] [--save-state] [--resume-state FILE] [--eval-dataset EVAL.jsonl] [--rank N] [--steps N] [--max-tokens N] [--learning-rate RATE] [--seed N]\n--steps is the total optimizer step count, including any restored steps. --save-state writes training_state.safetensors.\nAll-target chat controls: [--eval-every N] [--patience N] [--min-delta LOSS] [--distributed-eval] [--scoring full|validation] [--max-grad-norm N] [--warmup-steps N] [--decay-end-step N] [--accumulation-steps N] [--metrics-dir DIR] [--qat-q8-0-start N | --ptq-q8-0 | --qat-q4-k-start N | --ptq-q4-k] [--qat-expert LAYER:ID:gate_up|down [--require-expert-activity]] [--next DATASET OUTPUT_DIR ...]\n", .{});
        return;
    }
    var opts = try options(&args, model_dir);
    const world = try parallel.World.load();
    if (world.size > 1 and (opts.capture_trajectory != null or opts.dataset_format == .token_fixture)) return error.DistributedTrajectoryUnsupported;
    const path = try std.fs.path.join(a, &.{ opts.model_dir, "tokenizer.json" });
    defer a.free(path);
    const tokenizer_bytes = try files.readFileMax(a, path, 64 * 1024 * 1024);
    defer a.free(tokenizer_bytes);
    const hf = try HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer hf.deinitSelf();

    var source = try checkpoint.Checkpoint.open(a, opts.model_dir);
    defer source.deinit();
    const text = source.config.value.text_config;
    const runtime_start = now();
    // The readout head runs on plans over this compute; the resident decoder
    // shares its context.
    const compute = try @import("ops/cuda/cuda_compute.zig").CudaCompute.create(a);
    var compute_backend = compute.computeBackend();
    defer compute_backend.deinit();
    const ctx = &compute.ctx;

    var group = try parallel.Group.init(world, ctx.stream);
    defer if (group) |*active| active.deinit();

    var runtime_seconds = elapsed(runtime_start);
    var resident: ?decoder.Decoder = null;
    defer if (resident) |*active| active.deinit();

    var base_hash: ?state.Hasher = null;
    var fingerprint: ?[64]u8 = null;
    while (true) {
        if (opts.expert) |target| try target.validate(text, opts.qat.?.format);
        if (opts.max_tokens > text.model_max_length) return error.InvalidInkling2TrainingLength;
        if (opts.targets == .all and opts.max_tokens > decoder.max_prefill_chunk_rows + 1) return error.InvalidInkling2TrainingLength;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var qualification: ?Qualification = if (opts.dataset_format == .token_fixture) try Qualification.open(a, init.io, opts) else null;
        defer if (qualification) |capture| capture.source.close(init.io);
        const train = if (qualification) |capture|
            try capture.examples(arena.allocator(), opts, text.unpadded_vocab_size)
        else
            try readExamples(arena.allocator(), a, hf.tokenizer(), opts.dataset, opts.max_tokens, text.unpadded_vocab_size);
        const eval = if (opts.evaluation) |file| try readExamples(arena.allocator(), a, hf.tokenizer(), file, opts.max_tokens, text.unpadded_vocab_size) else &.{};

        if (train.len < world.size) return error.InsufficientTrainingExamples;
        var phases = Phases{ .runtime_init = runtime_seconds };
        if (resident == null) {
            const start = now();
            const fast = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
            resident = try decoder.Decoder.load(a, ctx, &source, .{
                .retain_raw_head = true,
                .pack_attention_weights = fast and opts.targets == .head,
                .training_graph = opts.targets == .all,
            });
            try ctx.synchronize();
            phases.model_load = elapsed(start);
        }
        const model = &resident.?;
        var trainer = try training.Trainer.init(a, ctx, &model.blas, try model.trainingHead(), text.hidden_size, text.unpadded_vocab_size, opts.rank, @max(maxRows(train), maxRows(eval)), text.final_logit_softcapping, opts.seed);
        defer trainer.deinit();
        try trainer.enablePlan(a, compute);
        trainer.world = world;
        if (group) |*active| trainer.group = active;
        const hash_start = now();
        // A merge binds only the immutable model. Distributed resume also
        // binds world size before the model bytes in the original digest.
        if (world.rank == 0 and fingerprint == null) {
            const prefix = try state.checkpointHash(a, &source);
            fingerprint = state.checkpointHex(prefix);
            if (world.size == 1) base_hash = prefix;
        }
        phases.digest_restore = elapsed(hash_start);
        if (opts.targets == .head) return trainHead(fingerprint, a, init.io, opts, ctx, model, &trainer, train, eval);
        try trainFull(fingerprint, a, init.io, opts, model, &source, &trainer, train, eval, if (qualification) |*capture| capture else null, &base_hash, phases);
        if (!opts.more) return;
        if (group) |*active| try active.agree(ctx, @splat(0));
        opts = try options(&args, model_dir);
        if (opts.targets != .all or opts.dataset_format != .chat) return error.UnsupportedTrainingControls;
        runtime_seconds = 0;
    }
}

fn trainHead(fingerprint: ?[64]u8, a: Allocator, io: std.Io, opts: Options, ctx: *Context, model: *decoder.Decoder, trainer: *training.Trainer, train: []const Example, eval: []const Example) !void {
    const world = trainer.world;
    if (trainer.group) |active| {
        var hash = state.Hasher.init(.{});
        for (train) |example| {
            state.hashInt(&hash, u64, example.inputs.len);
            hash.update(std.mem.sliceAsBytes(example.inputs));
            state.hashInt(&hash, u64, example.targets.len);
            hash.update(std.mem.sliceAsBytes(example.targets));
        }
        var identity: state.Digest = undefined;
        hash.final(&identity);
        try active.agree(ctx, identity);
    }
    const batches = try a.alloc(training.Batch, train.len + eval.len);
    defer a.free(batches);
    var initialized: usize = 0;
    defer for (batches[0..initialized]) |*batch| batch.deinit(ctx);
    var feature_loss: Loss = .{};
    defer feature_loss.deinit(ctx);
    var max_input_tokens: usize = 0;
    const started = platform.time.monotonicNs();
    for ([_][]const Example{ train, eval }) |set| for (set) |example| {
        max_input_tokens = @max(max_input_tokens, example.inputs.len);
        batches[initialized] = try cacheBatch(a, model, &feature_loss, example);
        initialized += 1;
    };
    const feature_seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - started)) / 1e9;

    const training_batches = batches[0..train.len];
    const heldout = batches[train.len..];
    const initial_train = (try evaluate(trainer, training_batches)).?;
    const initial_eval = try evaluate(trainer, heldout);
    for (0..opts.steps) |i| {
        const tick = platform.time.monotonicNs();
        const batch = training_batches[(i * world.size + world.rank) % training_batches.len];
        const step = try trainer.train(batch, @intCast(i + 1), opts.rate);
        const seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - tick)) / 1e9;
        std.debug.print("step {d} loss={d:.6} grad_norm={d:.6} supervised_tokens={d} seconds={d:.4}\n", .{ i + 1, if (trainer.group) |g| try g.meanLoss(ctx, step.loss) else step.loss, step.gradient_norm, batch.rows, seconds });
    }
    try trainer.verifyState();
    if (world.rank != 0) return;
    const final_train = (try evaluate(trainer, training_batches)).?;
    const final_eval = try evaluate(trainer, heldout);
    try saveAndVerify(a, io, opts.output_dir, opts.model_dir, trainer, null);
    if (final_train != (try evaluate(trainer, training_batches)).? or final_eval != try evaluate(trainer, heldout))
        return error.AdapterRoundTripMismatch;

    try writeResult(a, io, opts.output_dir, .{
        .base_checkpoint_blake3 = &fingerprint.?,
        .target = "lm_head",
        .device = ctx.info.nameSlice(),
        .steps = opts.steps,
        .rank = opts.rank,
        .seed = opts.seed,
        .learning_rate = opts.rate,
        .max_input_tokens = max_input_tokens,
        .train_examples = train.len,
        .eval_examples = eval.len,
        .train_nll_before = initial_train,
        .train_nll_after = final_train,
        .eval_nll_before = initial_eval,
        .eval_nll_after = final_eval,
        .feature_capture_seconds = feature_seconds,
        .device_peak_bytes = ctx.device_allocations.snapshot().physical_peak,
        .adapter_reload_exact = true,
    });
}
