// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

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
const full = @import("finetune/inkling2_lora_cuda.zig");
const attention = @import("architectures/inkling2_attention_weights.zig");
const safetensors = @import("models/safetensors.zig");
const writer = @import("finetune/safetensors_checkpoint.zig");
const cuda = @import("ops/cuda/buffer.zig");
const Loss = @import("ops/cuda/softcapped_cross_entropy.zig").Module;
const Context = @import("ops/cuda/context.zig").CudaContext;

const Allocator = std.mem.Allocator;
const Example = struct { tokens: []const u32, completion_start: usize };
const JsonExample = struct { messages: []const struct { role: []const u8, content: []const u8 } };
const adapter_names = [_][]const u8{
    "base_model.model.model.llm.unembed.lora_A.weight",
    "base_model.model.model.llm.unembed.lora_B.weight",
};
const peft_head_names = [_][]const u8{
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
    targets: enum { head, all } = .head,
};

fn options(args: *std.process.Args.Iterator, model_dir: []const u8) !Options {
    var opts: Options = .{
        .model_dir = model_dir,
        .dataset = args.next() orelse return error.InvalidArguments,
        .output_dir = args.next() orelse return error.InvalidArguments,
    };
    while (args.next()) |name| {
        const value = args.next() orelse return error.InvalidArguments;
        if (std.mem.eql(u8, name, "--eval-dataset")) {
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
        } else if (std.mem.eql(u8, name, "--targets")) {
            opts.targets = std.meta.stringToEnum(@TypeOf(opts.targets), value) orelse return error.InvalidArguments;
        } else return error.InvalidArguments;
    }
    if (opts.rank == 0 or opts.steps == 0 or opts.steps > 16777216 or opts.max_tokens < 2 or
        !std.math.isFinite(opts.rate) or opts.rate <= 0) return error.InvalidArguments;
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
    return .{ .tokens = tokens, .completion_start = prompt.suffix.len };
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
    const inputs = example.tokens[0 .. example.tokens.len - 1];
    const first = example.completion_start - 1;
    const targets = example.tokens[example.completion_start..];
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
    for (examples) |example| rows = @max(rows, @as(u32, @intCast(example.tokens.len - example.completion_start)));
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
    padded_vocab: u32,
    full_trainer: ?*full.Trainer,
) !void {
    const target = if (full_trainer != null) "lm_head" else "model.llm.unembed";
    const head_names = if (full_trainer != null) peft_head_names else adapter_names;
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
    const a_count = weights[0].len / 4;
    const vocab = if (full_trainer != null) trainer.vocab else padded_vocab;
    const b_count = @as(usize, vocab) * trainer.rank;
    const head_bytes = (a_count + b_count) * 4;
    const attention_bytes = if (full_trainer) |active| active.parameters.values.len else 0;
    var host = try cuda.HostBuffer.alloc(trainer.ctx, head_bytes + attention_bytes);
    defer host.free(trainer.ctx);
    errdefer trainer.ctx.synchronize() catch {};
    const a_bytes = host.bytes()[0..weights[0].len];
    const b_bytes = host.bytes()[weights[0].len..head_bytes];
    @memset(b_bytes[weights[1].len..], 0);
    try weights[0].copyToHost(trainer.ctx, a_bytes);
    try weights[1].copyToHost(trainer.ctx, b_bytes[0..weights[1].len]);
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
        .{ .name = head_names[1], .data = b_values, .shape = &.{ vocab, trainer.rank } },
    });
    try modules.append(scratch, target);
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
    try trainer.replaceWeights(restored_a, restored_b[0..weights[1].len]);
    if (full_trainer) |active| {
        errdefer trainer.ctx.synchronize() catch {};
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
        const targets = example.tokens[example.completion_start..];
        const loss = try trainer.evaluate(example.tokens[0 .. example.tokens.len - 1], targets);
        sum += loss * @as(f64, @floatFromInt(targets.len));
        count += targets.len;
    }
    return sum / @as(f64, @floatFromInt(count));
}

fn trainFull(a: Allocator, io: std.Io, opts: Options, model: *decoder.Decoder, head: *training.Trainer, train: []const Example, eval: []const Example) !void {
    var trainer = try full.Trainer.init(a, model, head, opts.seed);
    defer trainer.deinit();
    const initial_train = (try evaluateFull(&trainer, train)).?;
    const initial_eval = try evaluateFull(&trainer, eval);
    const timings = try a.alloc(f64, opts.steps);
    defer a.free(timings);
    for (timings, 0..) |*time, i| {
        const example = train[i % train.len];
        const inputs = example.tokens[0 .. example.tokens.len - 1];
        const targets = example.tokens[example.completion_start..];
        const tick = platform.time.monotonicNs();
        const step = try trainer.train(inputs, targets, @intCast(i + 1), opts.rate);
        time.* = @as(f64, @floatFromInt(platform.time.monotonicNs() - tick)) / 1e9;
        std.debug.print("step {d} loss={d:.6} grad_norm={d:.6} attention_grad_norm={d:.6} input_tokens={d} supervised_tokens={d} seconds={d:.4}\n", .{ i + 1, step.loss, step.gradient_norm, step.attention_gradient_norm, inputs.len, targets.len, time.* });
    }
    const final_train = (try evaluateFull(&trainer, train)).?;
    const final_eval = try evaluateFull(&trainer, eval);
    try saveAndVerify(a, io, opts.output_dir, opts.model_dir, head, model.text.vocab_size, &trainer);
    if (final_train != (try evaluateFull(&trainer, train)).? or final_eval != try evaluateFull(&trainer, eval))
        return error.AdapterRoundTripMismatch;
    try writeResult(a, io, opts.output_dir, .{
        .targets = checkpoint.layer_count * attention.lora_projection_weights.len + 1,
        .decoder_visits = checkpoint.visit_count,
        .device = model.ctx.info.nameSlice(),
        .steps = opts.steps,
        .rank = opts.rank,
        .seed = opts.seed,
        .learning_rate = opts.rate,
        .train_examples = train.len,
        .eval_examples = eval.len,
        .train_nll_before = initial_train,
        .train_nll_after = final_train,
        .eval_nll_before = initial_eval,
        .eval_nll_after = final_eval,
        .step_seconds = timings,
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
        std.debug.print("usage: antfly-inference-inkling2-train-cuda MODEL DATASET.jsonl OUTPUT_DIR [--targets head|all] [--eval-dataset EVAL.jsonl] [--rank N] [--steps N] [--max-tokens N] [--learning-rate RATE] [--seed N]\n", .{});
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
    const train = try readExamples(arena.allocator(), a, hf.tokenizer(), opts.dataset, opts.max_tokens, text.unpadded_vocab_size);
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
    if (opts.targets == .all) return trainFull(a, init.io, opts, &model, &trainer, train, eval);

    const batches = try a.alloc(training.Batch, train.len + eval.len);
    defer a.free(batches);
    var initialized: usize = 0;
    defer for (batches[0..initialized]) |*batch| batch.deinit(&ctx);
    var feature_loss: Loss = .{};
    defer feature_loss.deinit(&ctx);
    var max_input_tokens: usize = 0;
    const started = platform.time.monotonicNs();
    for ([_][]const Example{ train, eval }) |set| for (set) |example| {
        max_input_tokens = @max(max_input_tokens, example.tokens.len - 1);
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
    try saveAndVerify(a, init.io, opts.output_dir, opts.model_dir, &trainer, text.vocab_size, null);
    if (final_train != (try evaluate(&trainer, training_batches)).? or final_eval != try evaluate(&trainer, heldout))
        return error.AdapterRoundTripMismatch;

    try writeResult(a, init.io, opts.output_dir, .{
        .target = "model.llm.unembed",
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
