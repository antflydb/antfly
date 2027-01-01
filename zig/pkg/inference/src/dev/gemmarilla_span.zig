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

//! CUDA span readout tuning and evidence verification with the serving encoder.
const std = @import("std");
const direct = @import("direct.zig");
const service = @import("../server/gemmarilla_service.zig");
const train = @import("../finetune/gemmarilla_span.zig");
const Full = @import("../finetune/gemmarilla_span_full.zig").Full;
const span = @import("../pipelines/memorilla_span.zig");
const support = @import("../pipelines/gemmarilla_verifier.zig");
const neural = @import("../pipelines/gemmarilla_reranker.zig");
const trainer = @import("../finetune/gemmarilla_reranker.zig");
const checkpoint = @import("../finetune/safetensors_checkpoint.zig");
const candidates = @import("../pipelines/gemmarilla_candidates.zig");
const copy = @import("../pipelines/gemmarilla_span.zig");
const file = @import("../util/c_file.zig");
const digest = @import("../models/memorilla.zig").digest;
const A = std.mem.Allocator;

const Options = struct {
    encoder: []const u8 = "",
    lr: f32 = 0.0005,
    full: bool = false,
    epochs: usize = 1,
    verified: bool = false,
    top_k: ?usize = null,
    neural_ranker: bool = false,
    rank_epochs: ?usize = null,
    rank_lr: ?f32 = null,

    warmup: ?usize = null,
    min_support: f64 = 0.5,

    fn parse(args: []const []const u8, mode: enum { head, verifier, evaluation }) !Options {
        const training = mode == .head;
        var opts = Options{};
        var explicit_lr = false;
        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            const key = args[i];
            if (training and std.mem.eql(u8, key, "--neural-reranker")) {
                opts.neural_ranker = true;
                continue;
            }
            if (training and std.mem.eql(u8, key, "--full-head")) {
                opts.full = true;
                continue;
            }
            if (mode == .evaluation and std.mem.eql(u8, key, "--verified")) {
                opts.verified = true;
                continue;
            }
            i += 1;
            if (i == args.len) return error.MissingArgument;
            if (std.mem.eql(u8, key, "--encoder")) {
                opts.encoder = args[i];
            } else if (mode == .evaluation and std.mem.eql(u8, key, "--warmup")) {
                opts.warmup = try std.fmt.parseInt(usize, args[i], 10);
            } else if (mode == .verifier and std.mem.eql(u8, key, "--min-support")) {
                opts.min_support = try std.fmt.parseFloat(f64, args[i]);
                if (!(opts.min_support > 0 and opts.min_support < 1)) return error.InvalidSpanThreshold;
            } else if (mode != .verifier and std.mem.eql(u8, key, "--top-k")) {
                const k = try std.fmt.parseInt(usize, args[i], 10);
                if (k == 0 or k > candidates.limit) return error.InvalidSpanTopK;
                opts.top_k = k;
            } else if (training and std.mem.eql(u8, key, "--rank-epochs")) {
                opts.rank_epochs = try std.fmt.parseInt(usize, args[i], 10);
            } else if (training and std.mem.eql(u8, key, "--rank-lr")) {
                opts.rank_lr = try std.fmt.parseFloat(f32, args[i]);
            } else if (training and std.mem.eql(u8, key, "--lr")) {
                explicit_lr = true;
                opts.lr = try std.fmt.parseFloat(f32, args[i]);
            } else if (training and std.mem.eql(u8, key, "--epochs")) {
                opts.epochs = try std.fmt.parseInt(usize, args[i], 10);
            } else return error.InvalidArguments;
        }
        if (opts.neural_ranker and opts.top_k == null) return error.MissingSpanTopK;
        if (!opts.neural_ranker and (opts.rank_epochs != null or opts.rank_lr != null)) return error.MissingNeuralReranker;
        if (opts.rank_epochs == 0) return error.InvalidRankEpochs;
        if (opts.rank_lr) |lr| if (!std.math.isFinite(lr) or lr <= 0) return error.InvalidLearningRate;
        if (opts.full and !explicit_lr) opts.lr = 0.00001;
        if (opts.encoder.len == 0) return error.MissingEncoder;
        if (!std.math.isFinite(opts.lr) or opts.lr <= 0) return error.InvalidLearningRate;
        return opts;
    }
};

const Split = enum { train, calibration, verification, evaluation };
const Questions = std.StringHashMapUnmanaged(Split);

fn read(a: A, questions: *Questions, path: []const u8, split: Split) ![]const train.Example {
    const data = try file.readFileMax(a, path, 64 * 1024 * 1024);
    var lines = std.mem.tokenizeScalar(u8, data, '\n');
    var examples: std.ArrayList(train.Example) = .empty;
    while (lines.next()) |line| {
        errdefer std.debug.print("{t} record {d} failed\n", .{ split, examples.items.len + 1 });
        var example = try std.json.parseFromSliceLeaky(train.Example, a, line, .{});
        example.question = std.mem.trim(u8, example.question, " \r\n\t");
        try example.validate();
        if (example.conflict and split != .evaluation and split != .verification) return error.ConflictIsEvaluationOnly;
        const slot = try questions.getOrPut(a, try std.ascii.allocLowerString(a, example.question));
        if (slot.found_existing and slot.value_ptr.* != split) return error.TrainingQuestionOverlap;
        slot.value_ptr.* = split;
        try examples.append(a, example);
    }
    if (examples.items.len == 0) return error.EmptyDataset;
    return examples.items;
}

const Mode = union(enum) {
    readout: *train.Readout,
    full: *Full,
    rank: *train.RankTraining,
    calibrate: struct { samples: ?*std.ArrayList(train.Sample) = null, evidence: ?*trainer.EvidenceSet = null, model: ?candidates.Reranker, network: ?neural.Network },
};

fn pass(a: A, svc: *service.Service, mode: Mode, examples: []const train.Example, lr: f32) !f64 {
    const loaded = &svc.loaded.?;
    const cfg = @import("../architectures/session_factory.zig").getEmbeddingGemma2Config(svc.enc.session).?;
    var loss: f64 = 0;
    for (examples, 0..) |example, index| {
        errdefer std.debug.print("span record {d} failed\n", .{index + 1});
        if (mode == .rank and example.gold == null) continue;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const texts = try std.mem.concat(tmp, []const u8, &.{ &.{example.question}, example.documents });
        const vectors = try svc.trainingVectors(tmp, texts);
        const input = try copy.prepareInputs(tmp, &svc.enc.plan_cache, loaded, &svc.sp, &svc.enc.cb, cfg, texts, vectors);
        const bounds = try span.docBounds(tmp, input.counts);
        switch (mode) {
            .rank => |set| {
                var scores = try loaded.device.?.forwardWithContext(&svc.enc.plan_cache, tmp, &loaded.head, input.features, input.counts, set.hidden != null);
                defer scores.deinit();
                const pool = try candidates.extract(tmp, &svc.sp, texts, vectors, input, bounds, scores, set.top_k, null);
                try set.add(a, example, pool, scores.context);
            },
            .calibrate => |cal| {
                var scores = try loaded.device.?.forwardWithContext(&svc.enc.plan_cache, tmp, &loaded.head, input.features, input.counts, cal.network != null or cal.evidence != null);
                defer scores.deinit();
                if (cal.model) |model| {
                    const proposals = try candidates.extract(tmp, &svc.sp, texts, vectors, input, bounds, scores, model.top_k, model);
                    const pool = if (cal.network) |net| try net.rerank(&svc.enc.plan_cache, tmp, scores.context.?, proposals) else proposals;
                    if (cal.evidence) |set| {
                        try set.add(a, example, try support.prepare(tmp, set.hidden, scores.context.?, pool));
                        continue;
                    }
                    for (0..bounds.len) |i| {
                        const p = pool.winner(i) orelse continue;
                        try cal.samples.?.append(a, .{ .x = p.support(), .positive = example.matches(p.document, p.offset, p.answer) });
                    }
                    continue;
                }
                for (0..bounds.len) |i| {
                    const c = try copy.candidate(tmp, &svc.sp, texts, vectors, input.ranking, input.ids, bounds, scores.start, scores.end, i);
                    if (!c.valid) continue;
                    try cal.samples.?.append(a, .{ .x = c.features, .positive = example.matches(input.ranking[i], c.offset, c.answer) });
                }
            },
            .full => |model| {
                const target = try train.targets(tmp, &svc.sp, example, input, bounds);
                loss += try model.update(input.features, input.counts, target, lr);
            },
            .readout => |model| {
                const target = try train.targets(tmp, &svc.sp, example, input, bounds);
                const states = try loaded.device.?.states(&svc.enc.plan_cache, tmp, &loaded.head, input.features, input.counts);
                defer svc.enc.cb.free(states);
                var tape = try model.forward(states, input.ids.len + 1, input.features);
                defer tape.deinit();
                var scores = try model.predict(tmp, &tape, input.ids.len + 1);
                defer scores.deinit();
                loss += try model.update(tmp, &tape, scores, target, lr);
            },
        }
    }
    return loss / @as(f64, @floatFromInt(examples.len));
}

fn write(io: std.Io, dir: std.Io.Dir, name: []const u8, bytes: []const u8) !void {
    const out = try dir.createFile(io, name, .{ .exclusive = true });
    defer out.close(io);
    try out.writeStreamingAll(io, bytes);
}

fn pack(a: A, loaded: *const copy.Loaded, mode: Mode) ![]u8 {
    const path = try std.fs.path.join(a, &.{ loaded.path, "span-head.safetensors" });
    const bytes = try file.readFileMax(a, path, 40 * 1024 * 1024);
    if (!std.mem.eql(u8, &digest(bytes), loaded.config.weights_sha256)) return error.BadGemmarillaSpanDigest;
    // Preserve the original validated SafeTensors header and all frozen tensors.
    var reader = try @import("../models/safetensors.zig").MMapReader.fromBorrowedBytesLimited(a, bytes, 1024 * 1024);
    defer reader.deinit();
    const model = switch (mode) {
        .full => |model| {
            try model.pack(&reader);
            return bytes;
        },
        .readout => |model| model,
        .rank, .calibrate => unreachable,
    };
    var tensor = try reader.readTensor("out.weight");
    defer tensor.deinit();
    const weight = try model.cb.toFloat32(model.weight.value, a);
    if (tensor.owns_data or tensor.data.len != weight.len * 4) return error.InvalidSpanHeadTensor;
    for (weight) |w| if (!std.math.isFinite(w)) return error.NonfiniteGradient;
    @memcpy(tensor.data, std.mem.sliceAsBytes(weight));
    return bytes;
}

fn save(scratch: A, a: A, io: std.Io, output: []const u8, loaded: *const copy.Loaded, bytes: []const u8, samples: []const train.Sample, model: ?candidates.Reranker, contextual: ?neural.Weights) !void {
    const hash = digest(bytes);
    var verifier = try train.fit(scratch, samples, &hash);
    if (model) |m| {
        verifier.schema = "antfly.gemmarilla.evidence.v2";
        verifier.reranker = m;
    }
    if (contextual != null) verifier.schema = "antfly.gemmarilla.evidence.v3";
    try saveBundle(a, io, output, loaded, bytes, verifier, contextual, null);
}

fn writeNetwork(a: A, output: []const u8, filename: []const u8, w: neural.Weights) ![]const u8 {
    const path = try std.fs.path.join(a, &.{ output, filename });
    try checkpoint.saveControlled(a, path, &.{
        .{ .name = "input.weight", .shape = &.{ neural.units, w.width }, .data = w.input },
        .{ .name = "input.bias", .shape = &.{neural.units}, .data = w.bias },
        .{ .name = "output.weight", .shape = &.{ 1, neural.units }, .data = w.output },
    }, null, true);
    return a.dupe(u8, &digest(try file.readFileMax(a, path, neural.max_bytes)));
}

fn saveBundle(a: A, io: std.Io, output: []const u8, loaded: *const copy.Loaded, bytes: []const u8, initial: copy.Verifier, contextual: ?neural.Weights, evidence: ?neural.Weights) !void {
    var verifier = initial;
    var config = loaded.config;
    config.weights_sha256 = verifier.head_sha256;
    const cwd = std.Io.Dir.cwd();
    try cwd.createDir(io, output, .default_dir);
    errdefer cwd.deleteTree(io, output) catch {};
    var dir = try cwd.openDir(io, output, .{});
    defer dir.close(io);
    try write(io, dir, "span-head.safetensors", bytes);
    if (contextual) |w| verifier.neural_sha256 = try writeNetwork(a, output, neural.filename, w);
    if (evidence) |w| verifier.verification_sha256 = try writeNetwork(a, output, support.filename, w);
    try write(io, dir, "verifier.json", try std.json.Stringify.valueAlloc(a, verifier, .{ .emit_null_optional_fields = false }));
    try write(io, dir, "span.json", try std.json.Stringify.valueAlloc(a, config, .{}));
    var checked = try copy.Loaded.load(a, output, .verified);
    defer checked.deinit();
    if (!std.mem.eql(u8, &checked.head.sha256, &loaded.head.sha256)) return error.InvalidSpanHeadTensor;
}

pub fn tune(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    if (comptime !@import("../architectures/built.zig").has(.embedding_gemma2)) return error.ArchitectureNotBuilt;
    if (args.rest.len < 3) return error.MissingDatasetOrOutput;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const opts = try Options.parse(args.rest[3..], .head);
    var questions = Questions.empty;
    const training = try read(tmp, &questions, args.rest[0], .train);
    const calibration = try read(tmp, &questions, args.rest[1], .calibration);
    const svc = try service.Service.createSpanTrainer(io, opts.encoder, args.model);
    defer svc.destroy();
    const loaded = &svc.loaded.?;
    const bytes = blk: {
        var full = if (opts.full) try Full.init(a, &svc.enc.cb, &loaded.head) else null;
        defer if (full) |*m| m.deinit();
        var readout = if (!opts.full) try train.Readout.init(a, &svc.enc.cb, &loaded.head) else null;
        defer if (readout) |*m| m.deinit();
        const mode = if (full) |*m| Mode{ .full = m } else Mode{ .readout = &readout.? };
        for (0..opts.epochs) |epoch| {
            const loss = try pass(a, svc, mode, training, opts.lr);
            std.debug.print("epoch={d} steps={d} mean_loss={d:.6}\n", .{ epoch + 1, if (full) |m| m.step else readout.?.step, loss });
        }
        break :blk try pack(tmp, loaded, mode);
    };
    // Rebuild the serving forward from the actual serialized tensors before
    // fitting the verifier. No stale projections or training graph are used.
    const trained = try span.Head.fromBytes(tmp, bytes, loaded.spec);
    loaded.device.?.deinit();
    loaded.device = null;
    loaded.head.deinit();
    loaded.head = trained;
    try loaded.prepare(a, &svc.enc.cb);
    var contextual: ?neural.Weights = null;
    const model = if (opts.top_k) |k| blk: {
        var set = train.RankTraining{ .top_k = k, .hidden = if (opts.neural_ranker) loaded.head.hidden else null };
        defer set.deinit(a);
        _ = try pass(a, svc, .{ .rank = &set }, training, opts.lr);
        std.debug.print("rank_queries={d} rank_candidates={d} top_k={d}\n", .{ set.groups.items.len, set.rows.items.len, k });
        const linear = try set.fitRanker(a);
        if (opts.neural_ranker) contextual = try trainer.fit(a, tmp, &svc.enc.cb, &set, linear, opts.rank_epochs orelse 12, opts.rank_lr orelse 0.001);
        break :blk linear;
    } else null;
    const network = if (contextual) |w| try neural.Network.init(&svc.enc.cb, w) else null;
    defer if (network) |net| net.deinit();
    var samples: std.ArrayList(train.Sample) = .empty;
    defer samples.deinit(a);
    _ = try pass(a, svc, .{ .calibrate = .{ .samples = &samples, .model = model, .network = network } }, calibration, opts.lr);
    try save(a, tmp, io, args.rest[2], loaded, bytes, samples.items, model, contextual);
    std.debug.print("verifier_candidates={d} output={s}\n", .{ samples.items.len, args.rest[2] });
}

pub fn tuneVerifier(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    if (comptime !@import("../architectures/built.zig").has(.embedding_gemma2)) return error.ArchitectureNotBuilt;
    if (args.rest.len < 3) return error.MissingDatasetOrOutput;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const opts = try Options.parse(args.rest[3..], .verifier);
    var questions = Questions.empty;
    _ = try read(tmp, &questions, args.rest[0], .train);
    const examples = try read(tmp, &questions, args.rest[1], .verification);
    const svc = try service.Service.create(io, .{ .encoder = opts.encoder, .cuda = true, .head = args.model, .policy = .verified });
    defer svc.destroy();
    const loaded = &svc.loaded.?;
    var verifier = loaded.verifier.?;
    const model = verifier.reranker orelse return error.MissingSpanReranker;
    var set = trainer.EvidenceSet{ .hidden = loaded.head.hidden };
    defer set.deinit(a);
    _ = try pass(a, svc, .{ .calibrate = .{ .evidence = &set, .model = model, .network = loaded.network } }, examples, 0);
    const weights = try set.fitVerifier(a, tmp, &svc.enc.cb);
    verifier.schema = "antfly.gemmarilla.evidence.v4";
    verifier.linear_threshold = verifier.linear_threshold orelse verifier.threshold;
    verifier.threshold = @log(opts.min_support / (1 - opts.min_support));
    const path = try std.fs.path.join(tmp, &.{ args.model, "span-head.safetensors" });
    const bytes = try file.readFileMax(tmp, path, 40 * 1024 * 1024);
    if (!std.mem.eql(u8, &digest(bytes), verifier.head_sha256)) return error.BadGemmarillaSpanDigest;
    try saveBundle(tmp, io, args.rest[2], loaded, bytes, verifier, loaded.contextual, weights);
}

fn latency(values: []f64) struct { p50_ms: f64, p95_ms: f64 } {
    std.mem.sort(f64, values, {}, std.sort.asc(f64));
    return .{ .p50_ms = values[(values.len - 1) / 2], .p95_ms = values[(values.len * 95 - 1) / 100] };
}

pub fn evaluate(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    if (comptime !@import("../architectures/built.zig").has(.embedding_gemma2)) return error.ArchitectureNotBuilt;
    if (args.rest.len < 3) return error.MissingEvaluationSplit;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const opts = try Options.parse(args.rest[3..], .evaluation);
    var questions = Questions.empty;
    _ = try read(tmp, &questions, args.rest[0], .train);
    _ = try read(tmp, &questions, args.rest[1], .verification);
    const held = try read(tmp, &questions, args.rest[2], .evaluation);
    const svc = if (opts.verified)
        try service.Service.create(io, .{ .encoder = opts.encoder, .cuda = true, .head = args.model, .policy = .verified })
    else
        try service.Service.createSpanTrainer(io, opts.encoder, args.model);
    defer svc.destroy();
    const reranker = if (svc.loaded.?.verifier) |v| v.reranker else null;
    const k = opts.top_k orelse if (reranker) |r| r.top_k else 0;
    if (reranker) |r| if (r.top_k != k) return error.InvalidSpanTopK;
    const samples = if (opts.warmup != null) try tmp.alloc(f64, held.len) else null;
    for (0..opts.warmup orelse 0) |i| {
        var row = std.heap.ArenaAllocator.init(a);
        defer row.deinit();
        const example = held[i % held.len];
        _ = try svc.evaluateSpan(io, row.allocator(), .{ .question = example.question, .documents = example.documents }, null);
    }
    var oracle = train.Oracle{};
    var stats = train.Summary{};
    for (held, 0..) |example, i| {
        errdefer std.debug.print("span evaluation record {d} failed\n", .{i + 1});
        var row = std.heap.ArenaAllocator.init(a);
        defer row.deinit();
        const alloc = row.allocator();
        var timing = candidates.Timing{};
        var pool = candidates.Pool{ .top_k = k, .timing = if (samples != null) &timing else null };
        const started = std.Io.Clock.awake.now(io);
        const result = try svc.evaluateSpan(io, alloc, .{ .question = example.question, .documents = example.documents }, if (k > 0 or samples != null) &pool else null);
        if (samples) |times| {
            timing.total_ms = direct.elapsedMs(io, started);
            times[i] = timing.total_ms;
        }
        const ev = result.evidence.?;
        const tokens = try svc.sp.encode(alloc, example.documents[ev.document]);
        const ids = try alloc.alloc(i32, tokens.len);
        for (tokens, ids) |t, *id| id.* = t.id;
        const prefix = try svc.sp.decode(alloc, ids[0..ev.token_start]);
        const literal = try svc.sp.decode(alloc, ids[ev.token_start..ev.token_end]);
        const offset = prefix.len + literal.len - std.mem.trimStart(u8, literal, " \r\n\t").len;
        const exact = example.matches(ev.document, offset, ev.span_text);
        stats.add(example, exact, ev.open);
        const Proposal = struct { document: usize, rank: usize, start: usize, end: usize, margin: f64, rerank_score: ?f64 };
        var proposals: std.ArrayList(Proposal) = .empty;
        for (pool.docs) |doc| {
            for (doc) |p| try proposals.append(alloc, .{ .document = p.document, .rank = p.rank, .start = p.offset, .end = p.offset + p.answer.len, .margin = p.best.score - p.best.null_score, .rerank_score = p.rerank_score });
        }
        const json = try std.json.Stringify.valueAlloc(alloc, .{ .index = i + 1, .document = ev.document, .exact = exact, .open = ev.open, .margin = ev.margin, .verification = ev.verification, .timing = if (samples != null) timing else null, .oracle_rank = if (k > 0) oracle.add(example, pool) else null, .candidates = proposals.items }, .{});
        try std.Io.File.stdout().writeStreamingAll(io, json);
        try std.Io.File.stdout().writeStreamingAll(io, "\n");
    }
    var recall: [candidates.limit]?f64 = @splat(null);
    if (oracle.answerable > 0) {
        for (oracle.hits[0..k], recall[0..k]) |hits, *rate| rate.* = @as(f64, @floatFromInt(hits)) / @as(f64, @floatFromInt(oracle.answerable));
    }
    const summary = try std.json.Stringify.valueAlloc(tmp, .{ .policy = svc.policy, .head = svc.loaded.?.config.weights_sha256, .metrics = stats, .latency = if (samples) |times| latency(times) else null, .oracle = if (k == 0) null else .{
        .top_k = k,
        .answerable = oracle.answerable,
        .retrieved = oracle.retrieved,
        .raw_exact = oracle.raw_exact,
        .hits_at_k = oracle.hits[0..k],
        .recall_at_k = recall[0..k],
        .reranked = reranker != null,
        .neural_sha256 = if (svc.loaded.?.verifier) |v| v.neural_sha256 else null,
        .verification_sha256 = if (svc.loaded.?.verifier) |v| v.verification_sha256 else null,
    } }, .{});
    try std.Io.File.stdout().writeStreamingAll(io, summary);
    try std.Io.File.stdout().writeStreamingAll(io, "\n");
}
