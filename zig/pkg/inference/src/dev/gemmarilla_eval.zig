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

//! Compare the released reader and optional checkpoints on identical inputs.
//! Only the released reader can construct the evidence target.
const std = @import("std");
const direct = @import("direct.zig");
const Example = @import("gemmarilla.zig").Example;
const service = @import("../server/gemmarilla_service.zig");
const trainer = @import("../finetune/gemmarilla.zig");
const metrics = @import("../finetune/gemmarilla_eval.zig");
const file = @import("../util/c_file.zig");
const width = @import("../models/gemmarilla_projection.zig").input;
const A = std.mem.Allocator;
const max_manifest = 128 * 1024 * 1024;

const Options = struct {
    projection: ?[]const u8 = null,
    full: ?[]const u8 = null,
    control: ?[]const u8 = null,
    paired: bool = false,
    decoder: ?[]const u8 = null,
    limit: usize = 64,
    head: ?[]const u8 = null,
    encoder: ?[]const u8 = null,
    prompts: ?[]const u8 = null,
    task: ?[]const u8 = null,

    fn parse(args: []const []const u8) !Options {
        var out = Options{};

        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            const key = args[i];
            if (std.mem.eql(u8, key, "--counterfactuals")) {
                out.paired = true;
                continue;
            }
            i += 1;
            if (i == args.len) return error.MissingArgument;
            const value = args[i];
            if (std.mem.eql(u8, key, "--projection")) {
                out.projection = value;
            } else if (std.mem.eql(u8, key, "--full-reader")) {
                out.full = value;
            } else if (std.mem.eql(u8, key, "--control-reader")) {
                out.control = value;
            } else if (std.mem.eql(u8, key, "--decoder")) {
                out.decoder = value;
            } else if (std.mem.eql(u8, key, "--span-head")) {
                out.head = value;
            } else if (std.mem.eql(u8, key, "--encoder")) {
                out.encoder = value;
            } else if (std.mem.eql(u8, key, "--prompts")) {
                out.prompts = value;
            } else if (std.mem.eql(u8, key, "--task")) {
                out.task = value;
            } else if (std.mem.eql(u8, key, "--max-tokens")) {
                out.limit = try std.fmt.parseInt(usize, value, 10);
            } else return error.InvalidArguments;
        }
        if (out.head != null or out.encoder != null or out.prompts != null or out.task != null) {
            if (out.head == null or out.encoder == null or out.prompts == null or out.task == null or out.full == null or out.decoder == null) return error.IncompleteHybridEvaluation;
            if (out.projection != null or out.control != null) return error.InvalidArguments;
        }
        if (out.paired and out.decoder == null) return error.MissingDecoder;
        if (out.limit == 0 or out.limit > 512) return error.InvalidMaxTokens;
        return out;
    }
};

fn indexTraining(a: A, split: *metrics.Split, path: []const u8) !usize {
    const data = try file.readFileMax(a, path, max_manifest);
    defer a.free(data);
    var lines = std.mem.tokenizeScalar(u8, data, '\n');
    var count: usize = 0;
    while (lines.next()) |line| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const item = try std.json.parseFromSliceLeaky(Example, tmp, line, .{});
        const rows = try item.readVectors(tmp);
        try trainer.validateRows(.general, rows);
        try split.addTraining(a, rows, item.prompt_ids);
        count += 1;
    }
    if (count == 0) return error.EmptyTrainingSet;
    return count;
}

fn reference(tmp: A, tok: @import("inference_tokenizer").Tokenizer, item: Example) ![]const u8 {
    if (item.prompt_ids.len == 0 or item.prompt_ids.len > 512 or item.answer_ids.len == 0 or item.answer_ids.len > 128) return error.InvalidTrainingSequence;
    for (item.answer_ids, 0..) |id, i| {
        if (id == 258880 or ((id == 1 or id == 50 or id == 106) and i + 1 != item.answer_ids.len)) return error.InvalidAnswerToken;
    }
    const text = try service.decodeAnswer(tmp, tok, item.answer_ids);
    if (text.len == 0) return error.EmptyReferenceAnswer;
    return text;
}

const Model = struct {
    label: enum { released, projection, control, full },
    weights: *service.Weights,
    summary: metrics.Summary = .{},
    pairs: metrics.PairSummary = .{},
};

fn emit(a: A, io: std.Io, value: anytype) !void {
    const json = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(json);
    try std.Io.File.stdout().writeStreamingAll(io, json);
    try std.Io.File.stdout().writeStreamingAll(io, "\n");
}

pub fn evaluate(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    if (args.rest.len < 2) return error.MissingEvaluationSplit;
    const opts = try Options.parse(args.rest[2..]);
    var split = metrics.Split{};
    defer split.deinit(a);
    const training_examples = try indexTraining(a, &split, args.rest[0]);
    const data = try file.readFileMax(a, args.rest[1], max_manifest);
    defer a.free(data);

    if (opts.head != null) {
        if (comptime !@import("../architectures/built.zig").has(.embedding_gemma2)) return error.ArchitectureNotBuilt;
        return evaluateHybrid(a, io, args.model, opts, data, &split, training_examples);
    }

    var models: [4]Model = undefined;
    const base = try service.Weights.create(io, args.model, true);
    models[0] = .{ .label = .released, .weights = base };
    var count: usize = 1;
    defer for (models[0..count]) |model| model.weights.destroy();
    if (base.reader == .qwen) return error.ExpectedGemmarilla;
    if (opts.projection) |path| {
        models[count] = .{ .label = .projection, .weights = try service.Weights.createWithAdapter(io, args.model, true, path, null) };
        count += 1;
    }
    if (opts.control) |path| {
        models[count] = .{ .label = .control, .weights = try service.Weights.createWithAdapter(io, args.model, true, null, path) };
        count += 1;
    }
    if (opts.full) |path| {
        models[count] = .{ .label = .full, .weights = try service.Weights.createWithAdapter(io, args.model, true, null, path) };
        count += 1;
    }

    var decoder: ?service.PooledDecoder = null;
    defer if (decoder) |*d| d.deinit();
    var lines = std.mem.tokenizeScalar(u8, data, '\n');
    var examples: usize = 0;
    while (true) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const group = try @import("gemmarilla.zig").readGroup(tmp, &lines, if (opts.paired) 0 else null) orelse break;
        var references: [2][]const u8 = undefined;
        var guesses: [models.len][2][]const u8 = undefined;
        var margins: [models.len][2]f32 = undefined;
        for (group, 0..) |sample, index| {
            examples += 1;
            errdefer std.debug.print("held-out example {d} failed\n", .{examples});
            const item = sample.item;
            const rows = sample.rows;
            try trainer.validateRows(base.reader, rows);
            try split.check(a, rows, item.prompt_ids);
            const q = rows[0..width];
            const target = if (item.evidence.len != 0) try base.reader.read(&base.plan_cache, &base.cb, tmp, try trainer.evidenceRows(tmp, rows, item.evidence), q) else null;
            const gold = if (item.prompt_ids.len != 0 or item.answer_ids.len != 0) blk: {
                if (decoder == null) decoder = try service.PooledDecoder.init(opts.decoder orelse return error.MissingDecoder, true);
                break :blk try reference(tmp, decoder.?.tok, item);
            } else null;
            if (target == null and gold == null) return error.UnlabeledEvaluationExample;
            var baseline: metrics.Result = undefined;
            for (models[0..count], 0..) |*model, i| {
                const w = model.weights;
                const predicted = try w.reader.read(&w.plan_cache, &w.cb, tmp, rows[width..], q);
                var result = metrics.Result{};
                if (target) |memory| result.evidence_mse = metrics.mse(predicted, memory);
                if (gold) |text| {
                    var comparison = if (sample.rival) |r| service.PooledDecoder.Comparison{
                        .prefix = item.answer_ids[0..r.position],
                        .expected = item.answer_ids[r.position],
                        .alternative = r.token,
                    } else null;
                    const generated = try decoder.?.generate(tmp, item.prompt_ids, predicted, opts.limit, if (comparison) |*probe| probe else null);
                    if (comparison) |probe| {
                        margins[i][index] = probe.margin;
                        result.logit_margin = probe.margin;
                    }
                    references[index] = text;
                    guesses[i][index] = generated;
                    result.answer = try metrics.score(tmp, generated, text);
                }
                if (i == 0) baseline = result;
                model.summary.add(result, baseline);
                try emit(tmp, io, .{ .kind = "example", .index = examples, .model = model.label, .scores = result });
            }
        }
        if (opts.paired) for (models[0..count], 0..) |*model, i| try model.pairs.add(tmp, references, guesses[i], margins[i]);
    }
    if (examples == 0) return error.EmptyEvaluationSet;
    for (models[0..count]) |model| {
        try emit(a, io, .{ .kind = "summary", .model = model.label, .reader = base.reader, .training_examples = training_examples, .examples = examples, .shared_passage_examples = split.shared_passage_examples, .max_tokens = opts.limit, .metrics = model.summary, .counterfactuals = if (opts.paired) model.pairs else null });
    }
}

const Arm = struct {
    model: enum { released, full },
    hybrid: bool,
    weights: *service.Weights,
    summary: metrics.Summary = .{},
    gate: metrics.GateSummary = .{},
    timings: std.ArrayList(f64) = .empty,
    both_correct: usize = 0,
};

const Observation = struct {
    answer: metrics.Answer,
    proposal: ?metrics.Proposal,
    latency_ms: f64,
    generated_tokens: usize,
};

fn observe(a: A, io: std.Io, svc: *service.Service, arm: Arm, request: service.Request, limit: usize, item: Example, gold: []const u8) !Observation {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const start = std.Io.Clock.awake.now(io);
    const result = try svc.inferForEvaluation(io, tmp, request, limit, arm.weights, arm.hybrid);
    const ms = direct.elapsedMs(io, start);
    if (result.evidence == null or !result.evidence.?.open) {
        if (!std.mem.eql(i64, result.prompt_ids.?, item.prompt_ids)) return error.EvaluationPromptMismatch;
    }
    return .{
        .latency_ms = ms,
        .generated_tokens = result.generated_ids.?.len,
        .answer = try metrics.score(tmp, result.answer, gold),
        .proposal = if (result.evidence) |ev| .{
            .span = try metrics.score(tmp, ev.span_text, gold),
            .document = ev.document,
            .document_hit = if (item.evidence.len == 0) null else std.mem.indexOfScalar(usize, item.evidence, ev.document) != null,
            .window_supported = @import("../pipelines/gemmarilla_span.zig").supported(ev.window_text, gold),
            .open = ev.open,
            .margin = ev.margin,
        } else null,
    };
}

fn evaluateHybrid(a: A, io: std.Io, model: []const u8, opts: Options, data: []const u8, split: *metrics.Split, training_examples: usize) !void {
    const svc = try service.Service.create(io, .{
        .cuda = true,
        .encoder = opts.encoder.?,
        .head = opts.head.?,
        .generation = .{ .weights = model, .decoder = opts.decoder.?, .prompts = opts.prompts.?, .task = opts.task.? },
    });
    defer svc.destroy();
    const full = try service.Weights.createWithAdapter(io, model, true, null, opts.full.?);
    defer full.destroy();
    const qa = &svc.qa.?;
    const limit = @min(opts.limit, qa.prompt.max_new_tokens);
    var arms = [_]Arm{
        .{ .model = .released, .hybrid = false, .weights = qa.weights },
        .{ .model = .released, .hybrid = true, .weights = qa.weights },
        .{ .model = .full, .hybrid = false, .weights = full },
        .{ .model = .full, .hybrid = true, .weights = full },
    };
    defer for (&arms) |*arm| arm.timings.deinit(a);
    var lines = std.mem.tokenizeScalar(u8, data, '\n');
    var count: usize = 0;
    while (true) {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const group = try @import("gemmarilla.zig").readGroup(tmp, &lines, if (opts.paired) 0 else null) orelse break;
        var first: [arms.len]bool = undefined;
        var first_gold: []const u8 = undefined;
        for (group, 0..) |sample, index| {
            errdefer std.debug.print("hybrid example {d} failed\n", .{count + 1});
            const item = sample.item;
            const docs = item.documents orelse return error.MissingDocument;
            const request = service.Request{ .question = item.question orelse return error.MissingQuestion, .documents = docs };
            try trainer.validateRows(qa.weights.reader, sample.rows);
            if (docs.len != sample.rows.len / width - 1) return error.BadDocumentCount;
            if (index == 1) for (docs, group[0].item.documents.?) |doc, other| {
                if (!std.mem.eql(u8, doc, other)) return error.CounterfactualDocumentMismatch;
            };
            if (item.evidence.len != 0) _ = try trainer.evidenceRows(tmp, sample.rows, item.evidence);
            try split.check(a, sample.rows, item.prompt_ids);
            const gold = try reference(tmp, qa.tok, item);
            if (index == 0) {
                first_gold = gold;
            } else if ((try metrics.score(tmp, gold, first_gold)).exact) return error.IdenticalCounterfactualAnswers;
            // Warm all four paths, then rotate the first arm across questions.
            if (count == 0) for (arms) |arm| {
                _ = try observe(a, io, svc, arm, request, limit, item, gold);
            };
            var scores: [arms.len]Observation = undefined;
            for (0..arms.len) |offset| {
                const i = (count + offset) % arms.len;
                scores[i] = try observe(a, io, svc, arms[i], request, limit, item, gold);
            }
            for (&arms, scores, 0..) |*arm, score, i| {
                const baseline = scores[if (arm.hybrid) i - 1 else i];
                arm.summary.add(.{ .answer = score.answer }, .{ .answer = baseline.answer });
                if (score.proposal) |p| arm.gate.add(p, score.answer);
                try arm.timings.append(a, score.latency_ms);
                if (index == 0) first[i] = score.answer.exact else arm.both_correct += @intFromBool(first[i] and score.answer.exact);
                try emit(tmp, io, .{ .kind = "example", .index = count + 1, .model = arm.model, .hybrid = arm.hybrid, .scores = score });
            }
            count += 1;
        }
    }
    if (count == 0) return error.EmptyEvaluationSet;
    for (arms) |arm| {
        try emit(a, io, .{
            .kind = "summary",
            .model = arm.model,
            .hybrid = arm.hybrid,
            .reader = qa.weights.reader,
            .training_examples = training_examples,
            .examples = count,
            .shared_passage_examples = split.shared_passage_examples,
            .max_tokens = limit,
            .metrics = arm.summary,
            .head_sha256 = if (arm.hybrid) svc.loaded.?.config.weights_sha256 else null,
            .threshold = if (arm.hybrid) svc.loaded.?.spec.gate_threshold else null,
            .gate = if (arm.hybrid) arm.gate else null,
            .latency = metrics.Latency.summarize(arm.timings.items),
            .counterfactuals = if (opts.paired) .{ .pairs = count / 2, .both_correct = arm.both_correct } else null,
        });
    }
}
