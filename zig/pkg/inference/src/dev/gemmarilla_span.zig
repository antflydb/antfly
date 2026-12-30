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
const span = @import("../pipelines/memorilla_span.zig");
const copy = @import("../pipelines/gemmarilla_span.zig");
const file = @import("../util/c_file.zig");
const digest = @import("../models/memorilla.zig").digest;
const A = std.mem.Allocator;

const Options = struct {
    encoder: []const u8 = "",
    lr: f32 = 0.0005,
    epochs: usize = 1,
    verified: bool = false,

    fn parse(args: []const []const u8, training: bool) !Options {
        var opts = Options{};
        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            const key = args[i];
            if (!training and std.mem.eql(u8, key, "--verified")) {
                opts.verified = true;
                continue;
            }
            i += 1;
            if (i == args.len) return error.MissingArgument;
            if (std.mem.eql(u8, key, "--encoder")) {
                opts.encoder = args[i];
            } else if (training and std.mem.eql(u8, key, "--lr")) {
                opts.lr = try std.fmt.parseFloat(f32, args[i]);
            } else if (training and std.mem.eql(u8, key, "--epochs")) {
                opts.epochs = try std.fmt.parseInt(usize, args[i], 10);
            } else return error.InvalidArguments;
        }
        if (opts.encoder.len == 0) return error.MissingEncoder;
        if (!std.math.isFinite(opts.lr) or opts.lr <= 0) return error.InvalidLearningRate;
        return opts;
    }
};

const Split = enum { train, calibration, evaluation };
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
        if (example.conflict and split != .evaluation) return error.ConflictIsEvaluationOnly;
        const slot = try questions.getOrPut(a, try std.ascii.allocLowerString(a, example.question));
        if (slot.found_existing and slot.value_ptr.* != split) return error.TrainingQuestionOverlap;
        slot.value_ptr.* = split;
        try examples.append(a, example);
    }
    if (examples.items.len == 0) return error.EmptyDataset;
    return examples.items;
}

fn pass(a: A, svc: *service.Service, model: *train.Readout, examples: []const train.Example, lr: f32, samples: ?*std.ArrayList(train.Sample)) !f64 {
    const loaded = &svc.loaded.?;
    const cfg = @import("../architectures/session_factory.zig").getEmbeddingGemma2Config(svc.enc.session).?;
    var loss: f64 = 0;
    for (examples, 0..) |example, index| {
        errdefer std.debug.print("span record {d} failed\n", .{index + 1});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const texts = try std.mem.concat(tmp, []const u8, &.{ &.{example.question}, example.documents });
        const vectors = try svc.trainingVectors(tmp, texts);
        const input = try copy.prepareInputs(tmp, loaded, &svc.sp, &svc.enc.cb, cfg, texts, vectors);
        const bounds = try span.docBounds(tmp, input.counts);
        const states = try loaded.device.?.states(tmp, &loaded.head, input.features, input.counts);
        defer svc.enc.cb.free(states);
        var scores = try model.predict(tmp, states, input.ids.len + 1);
        defer scores.deinit();
        if (samples) |set| {
            for (0..bounds.len) |i| {
                const c = try copy.candidate(tmp, &svc.sp, texts, vectors, input.ranking, input.ids, bounds, scores.start, scores.end, i);
                if (!c.valid) continue;
                try set.append(a, .{ .x = c.features, .positive = example.matches(input.ranking[i], c.offset, c.answer) });
            }
        } else {
            const target = try train.targets(tmp, &svc.sp, example, input, bounds);
            loss += try model.update(tmp, states, scores, target, lr);
        }
    }
    return loss / @as(f64, @floatFromInt(examples.len));
}

fn write(io: std.Io, dir: std.Io.Dir, name: []const u8, bytes: []const u8) !void {
    const out = try dir.createFile(io, name, .{ .exclusive = true });
    defer out.close(io);
    try out.writeStreamingAll(io, bytes);
}

fn save(a: A, io: std.Io, output: []const u8, loaded: *const copy.Loaded, model: train.Readout, samples: []const train.Sample) !void {
    const path = try std.fs.path.join(a, &.{ loaded.path, "span-head.safetensors" });
    const bytes = try file.readFileMax(a, path, 40 * 1024 * 1024);
    if (!std.mem.eql(u8, &digest(bytes), loaded.config.weights_sha256)) return error.BadGemmarillaSpanDigest;
    // Preserve the original validated SafeTensors header and all frozen tensors.
    var reader = try @import("../models/safetensors.zig").MMapReader.fromBorrowedBytesLimited(a, bytes, 1024 * 1024);
    defer reader.deinit();
    var tensor = try reader.readTensor("out.weight");
    defer tensor.deinit();
    const weight = try model.cb.toFloat32(model.weight.value, a);
    if (tensor.owns_data or tensor.data.len != weight.len * 4) return error.InvalidSpanHeadTensor;
    for (weight) |w| if (!std.math.isFinite(w)) return error.NonfiniteGradient;
    @memcpy(tensor.data, std.mem.sliceAsBytes(weight));
    var config = loaded.config;
    const hash = digest(bytes);
    config.weights_sha256 = &hash;
    const verifier = try train.fit(samples, &hash);
    const cwd = std.Io.Dir.cwd();
    try cwd.createDir(io, output, .default_dir);
    errdefer cwd.deleteTree(io, output) catch {};
    var dir = try cwd.openDir(io, output, .{});
    defer dir.close(io);
    try write(io, dir, "span-head.safetensors", bytes);
    try write(io, dir, "verifier.json", try std.json.Stringify.valueAlloc(a, verifier, .{}));
    try write(io, dir, "span.json", try std.json.Stringify.valueAlloc(a, config, .{}));
    var checked = try copy.Loaded.load(a, output, .verified);
    defer checked.deinit();
    if (!std.mem.eql(f32, checked.head.out_w, weight)) return error.InvalidSpanHeadTensor;
}

pub fn tune(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    if (comptime !@import("../architectures/built.zig").has(.embedding_gemma2)) return error.ArchitectureNotBuilt;
    if (args.rest.len < 3) return error.MissingDatasetOrOutput;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const opts = try Options.parse(args.rest[3..], true);
    var questions = Questions.empty;
    const training = try read(tmp, &questions, args.rest[0], .train);
    const calibration = try read(tmp, &questions, args.rest[1], .calibration);
    const svc = try service.Service.createSpanTrainer(io, opts.encoder, args.model);
    defer svc.destroy();
    var model = try train.Readout.init(&svc.enc.cb, &svc.loaded.?.head);
    defer model.deinit();
    for (0..opts.epochs) |epoch| {
        const loss = try pass(a, svc, &model, training, opts.lr, null);
        std.debug.print("epoch={d} steps={d} mean_loss={d:.6}\n", .{ epoch + 1, model.step, loss });
    }
    var samples: std.ArrayList(train.Sample) = .empty;
    defer samples.deinit(a);
    _ = try pass(a, svc, &model, calibration, opts.lr, &samples);
    try save(tmp, io, args.rest[2], &svc.loaded.?, model, samples.items);
    std.debug.print("verifier_candidates={d} output={s}\n", .{ samples.items.len, args.rest[2] });
}

pub fn evaluate(a: A, io: std.Io, args: direct.Args) !void {
    if (comptime !@import("build_options").enable_cuda) return error.CudaNotEnabled;
    if (comptime !@import("../architectures/built.zig").has(.embedding_gemma2)) return error.ArchitectureNotBuilt;
    if (args.rest.len < 3) return error.MissingEvaluationSplit;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const opts = try Options.parse(args.rest[3..], false);
    var questions = Questions.empty;
    _ = try read(tmp, &questions, args.rest[0], .train);
    _ = try read(tmp, &questions, args.rest[1], .calibration);
    const held = try read(tmp, &questions, args.rest[2], .evaluation);
    const svc = if (opts.verified)
        try service.Service.create(io, .{ .encoder = opts.encoder, .cuda = true, .head = args.model, .policy = .verified })
    else
        try service.Service.createSpanTrainer(io, opts.encoder, args.model);
    defer svc.destroy();
    var stats = train.Summary{};
    for (held, 0..) |example, i| {
        errdefer std.debug.print("span evaluation record {d} failed\n", .{i + 1});
        var row = std.heap.ArenaAllocator.init(a);
        defer row.deinit();
        const alloc = row.allocator();
        const result = try svc.infer(io, alloc, .{ .question = example.question, .documents = example.documents }, null, .{}, .{ .io = io, .native_call_policy = .in_process }, null);
        const ev = result.evidence.?;
        const tokens = try svc.sp.encode(alloc, example.documents[ev.document]);
        const ids = try alloc.alloc(i32, tokens.len);
        for (tokens, ids) |t, *id| id.* = t.id;
        const prefix = try svc.sp.decode(alloc, ids[0..ev.token_start]);
        const literal = try svc.sp.decode(alloc, ids[ev.token_start..ev.token_end]);
        const offset = prefix.len + literal.len - std.mem.trimStart(u8, literal, " \r\n\t").len;
        const exact = example.matches(ev.document, offset, ev.span_text);
        stats.add(example, exact, ev.open);
        const json = try std.json.Stringify.valueAlloc(alloc, .{ .index = i + 1, .document = ev.document, .exact = exact, .open = ev.open, .margin = ev.margin, .verification = ev.verification }, .{});
        try std.Io.File.stdout().writeStreamingAll(io, json);
        try std.Io.File.stdout().writeStreamingAll(io, "\n");
    }
    const summary = try std.json.Stringify.valueAlloc(tmp, .{ .policy = svc.policy, .head = svc.loaded.?.config.weights_sha256, .metrics = stats }, .{});
    try std.Io.File.stdout().writeStreamingAll(io, summary);
    try std.Io.File.stdout().writeStreamingAll(io, "\n");
}
