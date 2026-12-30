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

//! Perplexity's joint state is the unit of encoding. Individual marker
//! rows are the unit of supervision, optimizer batching and sharding.
const std = @import("std");
const decider_images = @import("../pipelines/decider_images.zig");
const train = @import("decider_training.zig");
const decider = @import("../models/decider.zig");
const pipeline = @import("../pipelines/decider.zig");
const prompt = @import("../pipelines/decider_prompt.zig");
const factory = @import("../architectures/session_factory.zig");
const A = std.mem.Allocator;
const Session = @import("../backends/session.zig").Session;
const Tokenizer = @import("inference_tokenizer").Tokenizer;

const Question = struct {
    kind: prompt.Kind = .choice,
    instruction: []const u8,
    options: []const prompt.Option,
    target: ?usize = null,
    teacher_probs: ?[]const f64 = null,

    /// Accept probabilities in API option order. Convert once to the
    /// checkpoint's false/true order for predicates, including hard labels.
    fn label(q: Question, arena: A, weight: f64) !train.Label {
        const n = q.options.len;
        const hard = if (q.target) |i| if (q.kind == .noul) 1 - i else i else null;
        const teacher = q.teacher_probs orelse return .{ .options = n, .target = hard orelse return error.MissingDecisionTarget };
        if (teacher.len != n) return error.InvalidTeacherDistribution;
        var sum: f64 = 0;
        for (teacher) |p| {
            if (!std.math.isFinite(p) or p < 0 or p > 1) return error.InvalidTeacherDistribution;
            sum += p;
        }
        if (@abs(sum - 1) > 1e-5) return error.InvalidTeacherDistribution;
        if (hard != null and weight == 0) return .{ .options = n, .target = hard.? };
        const blend = if (hard == null) 1.0 else weight;
        const dist = try arena.alloc(f64, n);
        for (dist, 0..) |*p, i| {
            p.* = blend * (teacher[if (q.kind == .noul) 1 - i else i] / sum);
            if (hard == i) p.* += 1 - blend;
        }
        return .{ .options = n, .target = hard orelse std.mem.indexOfMax(f64, dist), .distribution = dist };
    }
};

pub const Record = struct {
    text: []const u8 = "",
    questions: []Question,
    image_paths: []const []const u8 = &.{},

    /// Decider rows describe one choice. Parse the two schemas strictly so a
    /// mixed row cannot silently discard a question or its target. Normalize
    /// before rendering, hashing, sharding, and writing teacher predictions.
    pub fn parse(arena: A, line: []const u8) !Record {
        return std.json.parseFromSliceLeaky(Record, arena, line, .{}) catch |err| switch (err) {
            error.UnknownField => {
                const row = try std.json.parseFromSliceLeaky(struct { text: []const u8 = "", image_paths: []const []const u8 = &.{}, instruction: []const u8, options: []const prompt.Option, target: usize }, arena, line, .{});
                const questions = try arena.alloc(Question, 1);
                questions[0] = .{ .instruction = row.instruction, .options = row.options, .target = row.target };
                return .{ .text = row.text, .image_paths = row.image_paths, .questions = questions };
            },
            else => return err,
        };
    }

    fn prepare(r: Record, arena: A, scratch: A, io: std.Io, file: []const u8, session: Session, tok: Tokenizer, config: *const decider.DecisionConfig) !struct { pipeline.Plan, []prompt.Question, decider_images.Media } {
        const questions = try r.prompts(arena);
        var media = try decider_images.prepareFiles(arena, scratch, io, session, factory.getGptConfig(session), file, r.image_paths);
        errdefer media.deinit();
        const plan = try pipeline.prepare(arena, scratch, session, tok, config, &.{r.text}, questions, null, .{ .split_joint = false, .images = media.rows });
        return .{ plan, questions, media };
    }

    pub fn labels(r: Record, a: A, weight: f64) ![]train.Label {
        const result = try a.alloc(train.Label, r.questions.len);
        for (r.questions, result) |q, *out| out.* = try q.label(a, weight);
        return result;
    }

    /// Retain one unsplit state for the vision forward and its reverse pass.
    pub fn visionExample(r: Record, arena: A, scratch: A, io: std.Io, file: []const u8, session: Session, tok: Tokenizer, head: *const decider.Head) !train.PreparedExample {
        var plan, _, var media = try r.prepare(arena, scratch, io, file, session, tok, &head.config);
        defer plan.deinit();
        errdefer media.deinit();
        const tokens = try scratch.dupe(i32, plan.prepared[0].ids);
        return .{ .tokens = tokens, .media = media, .digest = train.exampleDigest(tokens, media.tensors) };
    }

    fn prompts(r: Record, arena: A) ![]prompt.Question {
        if ((r.text.len == 0 and r.image_paths.len == 0) or r.questions.len == 0) return error.InvalidDeciderTrainingExample;
        const result = try arena.alloc(prompt.Question, r.questions.len);
        for (r.questions, result) |q, *out| {
            if (q.instruction.len == 0 or q.options.len < 2 or q.options.len > decider.max_options or
                (q.target != null and q.target.? >= q.options.len)) return error.InvalidDeciderTrainingExample;
            for (q.options, 0..) |opt, i| {
                if (opt.key.len == 0) return error.InvalidDeciderTrainingExample;
                for (q.options[0..i]) |prev| if (std.mem.eql(u8, prev.key, opt.key)) return error.DuplicateDeciderOption;
            }
            if (q.kind == .noul) {
                if (q.options.len != prompt.predicate_options.len) return error.InvalidDeciderQuestion;
                for (q.options, prompt.predicate_options) |option, expected| {
                    if (!std.mem.eql(u8, option.key, expected.key)) return error.InvalidDeciderQuestion;
                    if (!std.mem.eql(u8, option.description, expected.description)) return error.UnsupportedPredicateDescription;
                }
            }
            out.* = .{ .kind = q.kind, .name = "", .instructions = q.instruction, .options = q.options };
        }
        return result;
    }
};

pub fn features(a: A, io: std.Io, file: []const u8, bytes: []const u8, session: Session, cb: *@import("../ops/ops.zig").ComputeBackend, tok: Tokenizer, head: *const decider.Head, train_ids: *train.Digests, training: bool, world: @import("../ops/cuda/data_parallel.zig").World, max_batch_rows: usize, last_ffn_input: bool, teacher_weight: f64) !train.Dataset {
    var result: train.Dataset = .{};
    errdefer result.deinit(a);
    const pad = @max(tok.specialTokens().pad_id, 0);
    var batch: train.FeatureBatch = .{ .last_ffn_input = last_ffn_input };
    defer batch.deinit(a);
    var index: usize = 0;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var lines = std.mem.tokenizeAny(u8, bytes, "\r\n");
    while (lines.next()) |line| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        const r = try Record.parse(tmp, line);
        var plan, const questions, var media = try r.prepare(tmp, a, io, file, session, tok, &head.config);
        defer media.deinit();
        defer plan.deinit();
        const ids = plan.prepared[0].ids;
        const digest = train.exampleDigest(ids, media.tensors);
        if (training) try train_ids.put(digest, {}) else if (train_ids.contains(digest)) return error.OverlappingDeciderTrainingSplit;
        hash.update(&digest);
        const start = index;
        const before = result.labels.items.len;
        for (r.questions) |q| {
            const label = try q.label(tmp, if (training) teacher_weight else 0);
            hash.update(std.mem.asBytes(&label.options));
            hash.update(std.mem.asBytes(&label.target));
            hash.update(std.mem.sliceAsBytes(label.distribution));
            result.global_options = @max(result.global_options, label.options);
            if (world.owns(index)) {
                try result.labels.ensureUnusedCapacity(a, 1);
                result.labels.appendAssumeCapacity(.{ .options = label.options, .target = label.target, .distribution = try a.dupe(f64, label.distribution) });
            }
            index += 1;
        }
        if (before == result.labels.items.len) continue;
        // A packed row must carry the same number of markers as its peers.
        // A rank owning only part of a request still gathers individual labels.
        if (media.count != 0) try batch.flush(a, session, cb, head, pad, &result);
        if (world.size == 1 and media.count == 0) {
            if (batch.needsFlush(max_batch_rows, ids.len, questions.len))
                try batch.flush(a, session, cb, head, pad, &result);
            try batch.rows.ensureUnusedCapacity(a, 1);
            batch.rows.appendAssumeCapacity(try a.dupe(i32, ids));
            batch.longest = @max(batch.longest, ids.len);
            batch.markers = questions.len;
            continue;
        }
        const hidden = try factory.deciderTrainingFeatureRows(session, cb, a, &.{ids}, pad, media.tensors, last_ffn_input);
        defer a.free(hidden);
        if (hidden.len != questions.len * head.hidden_size) return error.InvalidDeciderFeatureShape;
        for (0..questions.len) |i| {
            if (world.owns(start + i)) try result.hidden.appendSlice(a, hidden[i * head.hidden_size ..][0..head.hidden_size]);
        }
        try result.batch_ends.append(a, result.labels.items.len);
    }
    try batch.flush(a, session, cb, head, pad, &result);
    if (index % world.size != 0) return error.TrainingBatchNotDivisibleByWorldSize;
    if (result.labels.items.len == 0) return error.EmptyDeciderTrainingSplit;
    result.digest = hash.finalResult();
    return result;
}

/// Score one complete state at a time. The resulting JSONL can train a
/// different checkpoint after the teacher has released its device memory.
pub fn exportTeacher(a: A, io: std.Io, model: []const u8, input: []const u8, output: []const u8) !void {
    if (!@import("build_options").enable_cuda) return error.CudaNotBuilt;
    var stage = try @import("checkpoint_publication.zig").OwnedStagingDir.forNewOutput(a, io, output);
    defer stage.deinit();
    const cwd = std.Io.Dir.cwd();
    const bytes = try cwd.readFileAlloc(io, input, a, .limited(train.max_split_bytes));
    defer a.free(bytes);
    var session = try factory.createCudaSession(a, model);
    defer session.close();
    const head = factory.getDeciderHead(session) orelse return error.ExpectedDeciderModel;
    const tok = try train.loadTokenizer(a, io, model, &head.config);
    defer tok.deinitTokenizer();
    const path = try std.fs.path.join(a, &.{ stage.path, "teacher.jsonl" });
    defer a.free(path);
    var count: usize = 0;
    var written: usize = 0;
    {
        const file = try cwd.createFile(io, path, .{ .exclusive = true });
        defer file.close(io);
        var lines = std.mem.tokenizeAny(u8, bytes, "\r\n");
        while (lines.next()) |line| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const tmp = arena.allocator();
            const r = try Record.parse(tmp, line);
            var plan, const questions, var media = try r.prepare(tmp, a, io, input, session, tok, &head.config);
            defer media.deinit();
            defer plan.deinit();
            decider.trace.begin();
            const result = try pipeline.run(tmp, a, session, &plan, &head.config, questions, null, .{});
            for (r.questions, result.probabilities) |*q, probs| q.teacher_probs = probs;
            // The teacher split lives in another directory. Preserve the
            // exact assets even when input paths were relative to the source.
            const record = if (r.image_paths.len == 0)
                try std.json.Stringify.valueAlloc(tmp, .{ .text = r.text, .questions = r.questions }, .{})
            else blk: {
                const paths = try tmp.alloc([]const u8, r.image_paths.len);
                for (r.image_paths, paths) |source, *dest| {
                    const resolved = if (std.fs.path.isAbsolute(source)) source else try std.fs.path.join(tmp, &.{ std.fs.path.dirname(input) orelse ".", source });
                    dest.* = try cwd.realPathFileAlloc(io, resolved, tmp);
                }
                break :blk try std.json.Stringify.valueAlloc(tmp, Record{ .text = r.text, .questions = r.questions, .image_paths = paths }, .{});
            };
            written += record.len + 1;
            if (written > train.max_split_bytes) return error.FileTooBig;
            try file.writeStreamingAll(io, record);
            try file.writeStreamingAll(io, "\n");
            count += questions.len;
        }
    }
    if (count == 0) return error.EmptyDeciderTrainingSplit;
    try stage.publish(output);
    std.debug.print("Exported {d} teacher decisions to {s}/teacher.jsonl\n", .{ count, output });
}

test "Decider CUDA predicate training and typed serving render identical joint prompts" {
    try built_architectures.skipUnless(.gpt);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const request = try @import("antfly_decisions").parse(a,
        \\{"model":"decider","input":"Help!","questions":[{"name":"urgent","type":"predicate","instructions":"Escalate?"}]}
    );
    const record = try std.json.parseFromSliceLeaky(Record, a,
        \\{"text":"Help!","questions":[{"kind":"noul","instruction":"Escalate?","options":[{"key":"true","description":"Yes"},{"key":"false","description":"No"}],"target":0}]}
    , .{});
    const codes = &.{ "A", "B" };
    var serving: std.ArrayList(u8) = .empty;
    var training: std.ArrayList(u8) = .empty;
    try prompt.renderJoint(a, &serving, codes, request.items[0].input, try prompt.questionsFromPublic(a, request));
    try prompt.renderJoint(a, &training, codes, record.text, try record.prompts(a));
    try std.testing.expectEqualStrings(serving.items, training.items);
    var options = prompt.predicate_options;
    record.questions[0].options = &options;
    for (&options) |*option| {
        const previous = option.description;
        option.description = "Custom";
        try std.testing.expectError(error.UnsupportedPredicateDescription, record.prompts(a));
        option.description = previous;
    }
}

test "Decider CUDA joint distillation preserves public ordering and mixes only labeled questions" {
    try built_architectures.skipUnless(.gpt);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var q = Question{
        .kind = .noul,
        .instruction = "urgent?",
        .options = &.{ .{ .key = "true", .description = "Yes" }, .{ .key = "false", .description = "No" } },
        .teacher_probs = &.{ 0.75, 0.25 },
    };
    const soft = try q.label(a, 0);
    try std.testing.expectEqualSlices(f64, &.{ 0.25, 0.75 }, soft.distribution);
    try std.testing.expectEqual(1, soft.target);
    q.target = 1;
    const mixed = try q.label(a, 0.5);
    try std.testing.expectEqualSlices(f64, &.{ 0.625, 0.375 }, mixed.distribution);
    try std.testing.expectEqual(0, mixed.target);
    const hard = try q.label(a, 0);
    try std.testing.expectEqual(0, hard.distribution.len);
    try std.testing.expectEqual(0, hard.target);
    for ([_][]const f64{ &.{1}, &.{ 0, 0 }, &.{ -1, 2 }, &.{ std.math.nan(f64), 0 } }) |bad| {
        q.teacher_probs = bad;
        try std.testing.expectError(error.InvalidTeacherDistribution, q.label(a, 1));
    }
    q.teacher_probs = null;
    q.target = null;
    try std.testing.expectError(error.MissingDecisionTarget, q.label(a, 1));
}

test "Decider CUDA soft targets match finite differences and ignore masked logits" {
    try built_architectures.skipUnless(.gpt);
    const labels = [_]train.Label{
        .{ .options = 3, .target = 2, .distribution = &.{ 0.25, 0.125, 0.625 } },
        .{ .options = 2, .target = 0 },
    };
    var logits = [_]f32{ 1, -1, 0, 0.5, 1, 10000 };
    var seed: [6]f32 = undefined;
    _ = try train.objective(&logits, 3, &labels, 2, &seed);
    for (&logits, seed) |*x, grad| {
        const v = x.*;
        x.* = v + 0.03125;
        const hi = try train.objective(&logits, 3, &labels, 2, null);
        x.* = v - 0.03125;
        const lo = try train.objective(&logits, 3, &labels, 2, null);
        x.* = v;
        try std.testing.expectApproxEqAbs((hi.nll - lo.nll) / 0.0625, @as(f64, grad), 2e-6);
    }
    try std.testing.expectEqual(0, seed[5]);
    const extreme = try train.objective(&.{ 1000, -1000 }, 2, &.{.{ .options = 2, .target = 0, .distribution = &.{ 0.75, 0.25 } }}, 1, null);
    try std.testing.expectEqual(500, extreme.nll);
}

test "Decider CUDA joint feature batches respect marker count, row and padding limits" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var batch: train.FeatureBatch = .{ .last_ffn_input = true, .markers = 2 };
    defer batch.deinit(a);
    try std.testing.expect(!batch.needsFlush(32, 8192, 2));
    try batch.rows.ensureUnusedCapacity(a, 1);
    batch.rows.appendAssumeCapacity(try a.alloc(i32, 17));
    batch.longest = 17;
    try std.testing.expect(!batch.needsFlush(32, 2048, 2));
    try std.testing.expect(batch.needsFlush(32, 2049, 2));
    try std.testing.expect(batch.needsFlush(32, 17, 1));
    try std.testing.expect(batch.needsFlush(1, 17, 2));
}

test "Decider CUDA joint image spans precede the escaped state and preserve every marker" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var text: std.ArrayList(u8) = .empty;
    defer text.deinit(a);
    const q = prompt.Question{ .kind = .noul, .name = "", .instructions = "Ready?", .options = &prompt.predicate_options };
    try prompt.renderJointImages(a, &text, &.{ "A", "B" }, "<|image_pad|><|fim_suffix|>", &.{ q, q }, &.{ 2, 1 });
    try std.testing.expect(std.mem.indexOf(u8, text.items, "user\n<|vision_start|><|image_pad|><|image_pad|><|vision_end|><|vision_start|><|image_pad|><|vision_end|>State:\n＜|image_pad|＞＜|fim_suffix|＞") != null);
    try std.testing.expectEqual(2, std.mem.count(u8, text.items, decider.marker));
}

test "Decider CUDA flat rows and single-question Decider rows share prompts, media and labels" {
    try built_architectures.skipUnless(.gpt);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const choice =
        \\ "instruction":"Which?","options":[{"key":"b","description":"Bee"},{"key":"a","description":"Aye"}],"target":0
    ;
    inline for (.{
        \\"text":"Hello"
        ,
        \\"image_paths":["b.png","a.png"]
        ,
        \\"text":"Hello","image_paths":["a.png"]
    }) |state| {
        const flat = try Record.parse(a, "{" ++ state ++ "," ++ choice ++ "}");
        const joint = try Record.parse(a, "{" ++ state ++ ",\"questions\":[{" ++ choice ++ "}]}");
        try std.testing.expectEqualDeep(joint, flat);
        const questions = try flat.prompts(a);
        try std.testing.expectEqual(prompt.Kind.choice, questions[0].kind);
        try std.testing.expectEqualStrings("b", questions[0].options[0].key);
        const labels = try flat.labels(a, 1);
        try std.testing.expectEqual(1, labels.len);
        try std.testing.expectEqual(0, labels[0].target);
        // Teacher export fills in probabilities in place.
        flat.questions[0].teacher_probs = &.{ 0.25, 0.75 };
        try std.testing.expectEqualSlices(f64, &.{ 0.25, 0.75 }, (try flat.labels(a, 1))[0].distribution);
    }
}

test "Decider CUDA migration rejects mixed schemas and invalid flat supervision" {
    try built_architectures.skipUnless(.gpt);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const prefix =
        \\{"text":"hello","instruction":"Which?","options":[{"key":"a","description":"A"},{"key":"b","description":"B"}]
    ;
    try std.testing.expectError(error.UnknownField, Record.parse(a, prefix ++ ",\"target\":0,\"questions\":[]}"));
    try std.testing.expectError(error.UnknownField, Record.parse(a, prefix ++ ",\"target\":0,\"extra\":null}"));
    try std.testing.expectError(error.MissingField, Record.parse(a, prefix ++ "}"));
    try std.testing.expectError(error.DuplicateField, Record.parse(a, prefix ++ ",\"target\":0,\"target\":1}"));
    const bad = try Record.parse(a, prefix ++ ",\"target\":2}");
    try std.testing.expectError(error.InvalidDeciderTrainingExample, bad.prompts(a));
}

const built_architectures = @import("../architectures/built.zig");
