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
const platform = @import("antfly_platform");
const HfTokenizer = @import("inference_hf_tokenizer").HfTokenizer;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const checkpoint = @import("architectures/inkling2_checkpoint.zig");
const decoder = @import("architectures/inkling2_decoder_cuda.zig");
const chat = @import("architectures/inkling2_chat.zig");
const Message = @import("pipelines/generation.zig").Message;
const files = @import("util/c_file.zig");
const training = @import("finetune/frozen_head_lora_cuda.zig");
const state = @import("finetune/inkling2_training_state.zig");
const full = @import("finetune/inkling2_lora_cuda.zig");
const attention = @import("architectures/inkling2_attention_weights.zig");
const safetensors = @import("models/safetensors.zig");
const writer = @import("finetune/safetensors_checkpoint.zig");
const cuda = @import("ops/cuda/buffer.zig");
const Loss = @import("ops/cuda/softcapped_cross_entropy.zig").Module;
const Context = @import("ops/cuda/context.zig").CudaContext;

const Allocator = std.mem.Allocator;
const Example = struct { inputs: []const u32, targets: []const u32 };
const JsonExample = struct { messages: []const struct { role: []const u8, content: []const u8 } };
const head_names = [_][]const u8{
    "base_model.model.lm_head.lora_A.weight",
    "base_model.model.lm_head.lora_B.weight",
};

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
    save_state: bool = false,
    capture_trajectory: ?[]const u8 = null,
    resume_state: ?[]const u8 = null,
    dataset_format: enum { chat, token_fixture } = .chat,
    arithmetic: full.Arithmetic = .fast,
    targets: enum { head, all } = .head,
};

fn options(args: *std.process.Args.Iterator, model_dir: []const u8) !Options {
    var opts: Options = .{
        .model_dir = model_dir,
        .dataset = args.next() orelse return error.InvalidArguments,
        .output_dir = args.next() orelse return error.InvalidArguments,
    };
    while (args.next()) |name| {
        if (std.mem.eql(u8, name, "--save-state")) {
            opts.save_state = true;
            continue;
        }
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, name, "--capture-trajectory")) {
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
    return opts;
}

fn prepareExample(allocator: Allocator, scratch: Allocator, tok: Tokenizer, line: []const u8, max_tokens: u32, vocab: u32) !Example {
    const parsed = try std.json.parseFromSlice(JsonExample, scratch, line, .{});
    defer parsed.deinit();
    const turns = parsed.value.messages;
    if (turns.len < 2 or !std.mem.eql(u8, turns[turns.len - 1].role, "assistant") or turns[turns.len - 1].content.len == 0)
        return error.InvalidTrainingConversation;
    const messages = try scratch.alloc(Message, turns.len - 1);
    defer scratch.free(messages);
    for (messages, turns[0 .. turns.len - 1]) |*dest, turn| dest.* = .{ .role = turn.role, .content = turn.content };
    const prompt = try chat.Prompt.init(scratch, tok, messages, .{}, false);
    defer prompt.deinit(scratch);
    const reply = try std.fmt.allocPrint(scratch, "{s}<|end_message|><|content_model_end_sampling|>", .{turns[turns.len - 1].content});
    defer scratch.free(reply);
    const completion = try tok.encode(scratch, reply);
    defer scratch.free(completion);
    if (prompt.suffix.len == 0 or completion.len == 0 or completion.len + prompt.suffix.len > max_tokens)
        return error.InvalidInkling2TrainingLength;

    const tokens = try allocator.alloc(u32, prompt.suffix.len + completion.len);
    errdefer allocator.free(tokens);
    for ([_][]const i32{ prompt.suffix, completion }, [_]usize{ 0, prompt.suffix.len }) |part, start| {
        for (part, tokens[start..][0..part.len]) |token, *dest| {
            if (token < 0 or token >= vocab) return error.InvalidInkling2Token;
            dest.* = @intCast(token);
        }
    }
    return .{ .inputs = tokens[0 .. tokens.len - 1], .targets = tokens[prompt.suffix.len..] };
}

fn readExamples(allocator: Allocator, scratch: Allocator, tok: Tokenizer, path: []const u8, max_tokens: u32, vocab: u32) ![]const Example {
    const text = try files.readFileMax(scratch, path, 64 * 1024 * 1024);
    defer scratch.free(text);
    var examples: std.ArrayList(Example) = .empty;
    var lines = std.mem.splitScalar(u8, text, '\n');
    var line_no: usize = 0;
    while (lines.next()) |line| {
        line_no += 1;
        const trimmed = std.mem.trim(u8, line, " \t\r");
        if (trimmed.len == 0) continue;
        const example = prepareExample(allocator, scratch, tok, trimmed, max_tokens, vocab) catch |err| {
            std.log.err("{s}:{d}: {s}", .{ path, line_no, @errorName(err) });
            return err;
        };
        try examples.append(allocator, example);
    }
    if (examples.items.len == 0) return error.EmptyTrainingDataset;
    return examples.toOwnedSlice(allocator);
}

fn cacheBatch(allocator: Allocator, model: *decoder.Decoder, loss: *Loss, example: Example) !training.Batch {
    const ctx = model.ctx;
    const inputs = example.inputs;
    const first = inputs.len - example.targets.len;
    const targets = example.targets;
    const fast = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
    const chunk: u32 = @intCast(@min(inputs.len, decoder.preferredPrefillRows(inputs.len, fast)));
    const width = model.text.hidden_size;
    const row_bytes = @as(usize, width) * 2;

    var req: decoder.Request = undefined;
    try req.initWithPrefill(allocator, model, @intCast(inputs.len), chunk);
    defer req.deinit() catch @panic("unable to drain CUDA feature capture");
    req.use_dense = fast;
    req.use_native_prefill = chunk >= decoder.native_prefill_min_rows;
    try req.appendTokens(inputs[0..first]);
    var features = try cuda.DeviceBuffer.alloc(ctx, targets.len * row_bytes);
    defer features.free(ctx);
    var offset: usize = 0;
    while (offset < targets.len) {
        const count = @min(targets.len - offset, decoder.prefillRowsAtPosition(req.position(), chunk));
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

fn saveAndVerify(
    a: Allocator,
    io: std.Io,
    out: []const u8,
    model_dir: []const u8,
    trainer: *training.Trainer,
    full_trainer: ?*full.Trainer,
) !void {
    const tensor_name = "adapter_model.safetensors";
    const config_name = "adapter_config.json";
    const cwd = std.Io.Dir.cwd();
    try cwd.createDir(io, out, .default_dir);
    errdefer cwd.deleteDir(io, out) catch {};
    var dir = try cwd.openDir(io, out, .{});
    defer dir.close(io);
    errdefer {
        dir.deleteFile(io, config_name) catch {};
        dir.deleteFile(io, tensor_name) catch {};
    }
    const path = try std.fs.path.join(a, &.{ out, tensor_name });
    defer a.free(path);

    const weights = trainer.weights();
    const head_bytes = weights[0].len + weights[1].len;
    const attention_bytes = if (full_trainer) |active| active.parameters.values.len else 0;
    var host = try cuda.HostBuffer.alloc(trainer.ctx, head_bytes + attention_bytes);
    defer host.free(trainer.ctx);
    errdefer trainer.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    const a_bytes = host.bytes()[0..weights[0].len];
    const b_bytes = host.bytes()[weights[0].len..head_bytes];
    try weights[0].copyToHost(trainer.ctx, a_bytes);
    try weights[1].copyToHost(trainer.ctx, b_bytes);
    const attn_bytes = host.bytes()[head_bytes..];
    if (full_trainer) |active| try active.parameters.values.copyToHost(trainer.ctx, attn_bytes);
    try trainer.ctx.synchronize();
    const a_values = std.mem.bytesAsSlice(f32, @as([]align(4) u8, @alignCast(a_bytes)));
    const b_values = std.mem.bytesAsSlice(f32, @as([]align(4) u8, @alignCast(b_bytes)));
    for ([_][]const f32{ a_values, b_values }) |values|
        for (values) |v| {
            if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
        };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var tensors: std.ArrayList(writer.NamedTensor) = .empty;
    var modules: std.ArrayList([]const u8) = .empty;
    try tensors.appendSlice(scratch, &.{
        .{ .name = head_names[0], .data = a_values, .shape = &.{ trainer.rank, trainer.hidden } },
        .{ .name = head_names[1], .data = b_values, .shape = &.{ trainer.vocab, trainer.rank } },
    });
    try modules.append(scratch, "lm_head");
    if (full_trainer) |active| {
        const text = active.model.text;
        var offset: usize = 0;
        for (active.bindings, 0..) |layer, index| {
            for (layer, attention.lora_projection_weights) |factor, kind| {
                const projection = switch (kind) {
                    .q => "q_proj",
                    .k => "k_proj",
                    .v => "v_proj",
                    .out => "o_proj",
                    else => unreachable,
                };
                const module = try std.fmt.allocPrint(scratch, "model.language_model.layers.{d}.self_attn.{s}.linear", .{ index, projection });
                try modules.append(scratch, module);
                const width = full.widths(text, kind);
                for ([_]cuda.DeviceBuffer{ factor.a, factor.b }, [_]u8{ 'A', 'B' }, [_][2]usize{ .{ trainer.rank, width[0] }, .{ width[1], trainer.rank } }) |device, suffix, shape| {
                    const bytes = attn_bytes[offset..][0..device.len];
                    const values = std.mem.bytesAsSlice(f32, @as([]align(4) u8, @alignCast(bytes)));
                    for (values) |v| if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
                    try tensors.append(scratch, .{
                        .name = try std.fmt.allocPrint(scratch, "base_model.model.{s}.lora_{c}.weight", .{ module, suffix }),
                        .data = values,
                        .shape = try scratch.dupe(usize, &shape),
                    });
                    offset += device.len;
                }
            }
        }
        std.debug.assert(offset == attn_bytes.len);
    }
    try writer.saveControlled(a, path, tensors.items, null, true);

    // The SafeTensors reader borrows the file through both uploads.
    const actual_path = try cwd.realPathFileAlloc(io, path, a);
    defer a.free(actual_path);
    var reader = try safetensors.MMapReader.openFileAbsolute(a, actual_path);
    defer reader.deinit();
    for (tensors.items) |tensor| {
        if (!std.mem.eql(u8, std.mem.sliceAsBytes(tensor.data), try reader.rawTensorBytes(tensor.name))) return error.AdapterRoundTripMismatch;
    }
    const restored_a = try reader.rawTensorBytes(head_names[0]);
    const restored_b = try reader.rawTensorBytes(head_names[1]);
    try trainer.replaceWeights(restored_a, restored_b);
    if (full_trainer) |active| {
        errdefer trainer.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        var offset: usize = 0;
        for (tensors.items[2..]) |tensor| {
            const bytes = try reader.rawTensorBytes(tensor.name);
            const destination = try active.parameters.values.borrowRange(offset, bytes.len);
            try destination.copyFromHost(trainer.ctx, bytes);
            offset += bytes.len;
        }
        try trainer.ctx.synchronize();
    }

    const config = try std.json.Stringify.valueAlloc(a, .{
        .base_model_name_or_path = model_dir,
        .peft_type = "LORA",
        .task_type = "CAUSAL_LM",
        .inference_mode = true,
        .r = trainer.rank,
        .lora_alpha = trainer.rank,
        .lora_dropout = 0.0,
        .bias = "none",
        .target_modules = modules.items,
    }, .{ .whitespace = .indent_2 });
    defer a.free(config);
    try dir.writeFile(io, .{ .sub_path = config_name, .data = config });
}

fn writeResult(a: Allocator, io: std.Io, path: []const u8, summary: anytype) !void {
    const result = try std.json.Stringify.valueAlloc(a, summary, .{ .whitespace = .indent_2 });
    defer a.free(result);
    var out = try std.Io.Dir.cwd().openDir(io, path, .{});
    defer out.close(io);
    try out.writeFile(io, .{ .sub_path = "result.json", .data = result });
    std.debug.print("{s}\n", .{result});
}

fn evaluateFull(trainer: *full.Trainer, examples: []const Example) !?f64 {
    if (examples.len == 0) return null;
    var sum: f64 = 0;
    var count: usize = 0;
    for (examples) |example| {
        const targets = example.targets;
        const loss = try trainer.evaluate(example.inputs, targets);
        sum += loss * @as(f64, @floatFromInt(targets.len));
        count += targets.len;
    }
    return sum / @as(f64, @floatFromInt(count));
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

fn trainingDigest(a: Allocator, opts: Options, source: *const checkpoint.Checkpoint, trainer: *full.Trainer, examples: []const Example) !state.Digest {
    var hash = state.Hasher.init(.{});
    const config = try std.json.Stringify.valueAlloc(a, source.config.value, .{});
    defer a.free(config);
    state.hashInt(&hash, u64, config.len);
    hash.update(config);
    state.hashInt(&hash, u64, source.reader.file_bytes.len);
    files.MmapRegion.adviseBytesSequential(source.reader.file_bytes);
    hash.update(source.reader.file_bytes);
    state.hashInt(&hash, u64, opts.seed);
    state.hashInt(&hash, u32, opts.rank);
    state.hashInt(&hash, u64, @bitCast(opts.rate));
    state.hashInt(&hash, u8, @backingInt(opts.arithmetic));
    // Exact resume binds the optimizer snapshot to the decoder's backward arithmetic.
    hash.update("fused-adamw-f32-v1");
    if (opts.arithmetic == .reference) hash.update("reference-adjoint-v5-bounded-gqa-clamp");
    state.hashInt(&hash, u32, trainer.head.max_rows);
    const device = trainer.model.ctx.info;
    state.hashInt(&hash, i32, device.driver_version);
    state.hashInt(&hash, i32, device.compute_major);
    state.hashInt(&hash, i32, device.compute_minor);
    state.hashInt(&hash, u64, trainer.model.blas.version orelse 0);
    state.hashInt(&hash, u32, if (trainer.reference) |schedule| schedule.bf16_blas.version else 0);
    state.hashInt(&hash, u64, examples.len);
    for (examples) |example| {
        for ([_][]const u32{ example.inputs, example.targets }) |tokens| {
            state.hashInt(&hash, u64, tokens.len);
            for (tokens) |token| state.hashInt(&hash, u32, token);
        }
    }
    var digest: state.Digest = undefined;
    hash.final(&digest);
    return digest;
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

fn trainFull(a: Allocator, io: std.Io, opts: Options, model: *decoder.Decoder, source: *const checkpoint.Checkpoint, head: *training.Trainer, train: []const Example, eval: []const Example, qualification: ?*Qualification) !void {
    var trainer = try full.Trainer.initWithArithmetic(a, model, head, opts.seed, opts.arithmetic);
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
    const digest = if (opts.save_state or opts.resume_state != null) try trainingDigest(a, opts, source, &trainer, train) else null;
    const completed = if (opts.resume_state) |path| try state.restore(a, io, path, &trainer, opts.steps, digest.?) else 0;
    const initial_train = (try evaluateFull(&trainer, train)).?;
    const initial_eval = try evaluateFull(&trainer, eval);
    const timings = try arena.allocator().alloc(f64, opts.steps - completed);
    const losses = try arena.allocator().alloc(f64, opts.steps - completed);
    for (timings, 0..) |*time, index| {
        const i = completed + index;
        const example = train[i % train.len];
        const inputs = example.inputs;
        const targets = example.targets;
        const tick = platform.time.monotonicNs();
        const step = try trainer.train(inputs, targets, @intCast(i + 1), opts.rate);
        time.* = @as(f64, @floatFromInt(platform.time.monotonicNs() - tick)) / 1e9;
        losses[index] = step.loss;
        if (trace_output) |dir| try captureTrajectoryStep(io, dir, &trainer, i + 1);
        if (i == 0) if (qualification) |capture| try capture.capture(arena.allocator(), &trainer);
        std.debug.print("step {d} loss={d:.6} grad_norm={d:.6} attention_grad_norm={d:.6} input_tokens={d} supervised_tokens={d} seconds={d:.4}\n", .{ i + 1, step.loss, step.gradient_norm, step.attention_gradient_norm, inputs.len, targets.len, time.* });
    }
    const final_train = (try evaluateFull(&trainer, train)).?;
    const final_eval = try evaluateFull(&trainer, eval);
    try saveAndVerify(a, io, opts.output_dir, opts.model_dir, head, &trainer);
    if (final_train != (try evaluateFull(&trainer, train)).? or final_eval != try evaluateFull(&trainer, eval))
        return error.AdapterRoundTripMismatch;
    if (opts.save_state) try state.save(a, io, opts.output_dir, &trainer, opts.steps, digest.?);
    if (qualification) |capture| try capture.publish(a, opts, train[0], losses, timings, model.ctx.device_allocations.snapshot().physical_peak, eval, initial_eval, final_eval);
    try writeResult(a, io, opts.output_dir, .{
        .targets = checkpoint.layer_count * attention.lora_projection_weights.len + 1,
        .decoder_visits = checkpoint.visit_count,
        .device = model.ctx.info.nameSlice(),
        .steps = opts.steps,
        .resumed_steps = completed,
        .training_state = if (opts.save_state) state.file_name else null,
        .rank = opts.rank,
        .arithmetic = opts.arithmetic,
        .seed = opts.seed,
        .learning_rate = opts.rate,
        .train_examples = train.len,
        .eval_examples = eval.len,
        .train_nll_before = initial_train,
        .train_nll_after = final_train,
        .eval_nll_before = initial_eval,
        .eval_nll_after = final_eval,
        .step_seconds = timings,
        .step_losses = losses,
        .device_peak_bytes = model.ctx.device_allocations.snapshot().physical_peak,
        .adapter_reload_exact = true,
    });
}

pub fn main(init: std.process.Init) !void {
    const a = std.heap.c_allocator;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const model_dir = args.next() orelse "--help";
    if (std.mem.eql(u8, model_dir, "--help")) {
        std.debug.print("usage: antfly-inference-inkling2-train-cuda MODEL DATASET.jsonl OUTPUT_DIR [--targets head|all] [--arithmetic fast|reference] [--dataset-format chat|token_fixture] [--capture-trajectory DIR] [--save-state] [--resume-state FILE] [--eval-dataset EVAL.jsonl] [--rank N] [--steps N] [--max-tokens N] [--learning-rate RATE] [--seed N]\n--steps is the total optimizer step count, including any restored steps. --save-state writes training_state.safetensors.\n", .{});
        return;
    }
    const opts = try options(&args, model_dir);
    const path = try std.fs.path.join(a, &.{ opts.model_dir, "tokenizer.json" });
    defer a.free(path);
    const tokenizer_bytes = try files.readFileMax(a, path, 64 * 1024 * 1024);
    defer a.free(tokenizer_bytes);
    const hf = try HfTokenizer.loadFromBytes(a, tokenizer_bytes);
    defer hf.deinitSelf();

    var source = try checkpoint.Checkpoint.open(a, opts.model_dir);
    defer source.deinit();
    const text = source.config.value.text_config;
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

    var ctx = try Context.initDefault();
    defer ctx.deinit();
    const fast = ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
    var model = try decoder.Decoder.load(a, &ctx, &source, .{
        .retain_raw_head = true,
        .pack_attention_weights = fast and opts.targets == .head,
        .training_graph = opts.targets == .all,
    });
    defer model.deinit();
    var trainer = try training.Trainer.init(a, &ctx, &model.blas, try model.trainingHead(), text.hidden_size, text.unpadded_vocab_size, opts.rank, @max(maxRows(train), maxRows(eval)), text.final_logit_softcapping, opts.seed);
    defer trainer.deinit();
    if (opts.targets == .all) return trainFull(a, init.io, opts, &model, &source, &trainer, train, eval, if (qualification) |*capture| capture else null);

    const batches = try a.alloc(training.Batch, train.len + eval.len);
    defer a.free(batches);
    var initialized: usize = 0;
    defer for (batches[0..initialized]) |*batch| batch.deinit(&ctx);
    var feature_loss: Loss = .{};
    defer feature_loss.deinit(&ctx);
    var max_input_tokens: usize = 0;
    const started = platform.time.monotonicNs();
    for ([_][]const Example{ train, eval }) |set| for (set) |example| {
        max_input_tokens = @max(max_input_tokens, example.inputs.len);
        batches[initialized] = try cacheBatch(a, &model, &feature_loss, example);
        initialized += 1;
    };
    const feature_seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - started)) / 1e9;

    const training_batches = batches[0..train.len];
    const heldout = batches[train.len..];
    const initial_train = (try evaluate(&trainer, training_batches)).?;
    const initial_eval = try evaluate(&trainer, heldout);
    for (0..opts.steps) |i| {
        const tick = platform.time.monotonicNs();
        const batch = training_batches[i % training_batches.len];
        const step = try trainer.train(batch, @intCast(i + 1), opts.rate);
        const seconds = @as(f64, @floatFromInt(platform.time.monotonicNs() - tick)) / 1e9;
        std.debug.print("step {d} loss={d:.6} grad_norm={d:.6} supervised_tokens={d} seconds={d:.4}\n", .{ i + 1, step.loss, step.gradient_norm, batch.rows, seconds });
    }
    const final_train = (try evaluate(&trainer, training_batches)).?;
    const final_eval = try evaluate(&trainer, heldout);
    try saveAndVerify(a, init.io, opts.output_dir, opts.model_dir, &trainer, null);
    if (final_train != (try evaluate(&trainer, training_batches)).? or final_eval != try evaluate(&trainer, heldout))
        return error.AdapterRoundTripMismatch;

    try writeResult(a, init.io, opts.output_dir, .{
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
