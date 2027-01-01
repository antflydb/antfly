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

//! Paired, read-only Gemmarilla evaluation. A split is defined by content,
//! independent of vector file names and labels.
const std = @import("std");
const A = std.mem.Allocator;
const Sha = std.crypto.hash.sha2.Sha256;
const Hash = [32]u8;
const width = @import("../models/gemmarilla_projection.zig").input;

fn hash(bytes: []const u8) Hash {
    var out: Hash = undefined;
    Sha.hash(bytes, &out, .{});
    return out;
}

pub const Split = struct {
    const Set = std.AutoHashMapUnmanaged(Hash, void);
    questions: Set = .empty,
    prompts: Set = .empty,
    passages: Set = .empty,
    held: Set = .empty,
    shared_passage_examples: usize = 0,

    pub fn deinit(self: *Split, a: A) void {
        self.questions.deinit(a);
        self.prompts.deinit(a);
        self.passages.deinit(a);
        self.held.deinit(a);
    }

    /// Rows have already passed the training vector shape and finite checks.
    pub fn addTraining(self: *Split, a: A, rows: []const f32, prompt: []const i64) !void {
        try self.questions.put(a, hash(std.mem.sliceAsBytes(rows[0..width])), {});
        if (prompt.len != 0) try self.prompts.put(a, hash(std.mem.sliceAsBytes(prompt)), {});
        var docs = std.mem.window(f32, rows[width..], width, width);
        while (docs.next()) |doc| try self.passages.put(a, hash(std.mem.sliceAsBytes(doc)), {});
    }

    pub fn check(self: *Split, a: A, rows: []const f32, prompt: []const i64) !void {
        if (self.questions.contains(hash(std.mem.sliceAsBytes(rows[0..width]))) or
            (prompt.len != 0 and self.prompts.contains(hash(std.mem.sliceAsBytes(prompt))))) return error.TrainingQuestionOverlap;
        if ((try self.held.getOrPut(a, hash(std.mem.sliceAsBytes(rows)))).found_existing) return error.DuplicateEvaluationInput;
        // Multiple questions can legitimately refer to one shared corpus.
        var docs = std.mem.window(f32, rows[width..], width, width);
        while (docs.next()) |doc| if (self.passages.contains(hash(std.mem.sliceAsBytes(doc)))) {
            self.shared_passage_examples += 1;
            break;
        };
    }
};

pub fn mse(predicted: []const f32, target: []const f32) f64 {
    var total: f64 = 0;
    for (predicted, target) |p, t| {
        const difference = @as(f64, p) - t;
        total += difference * difference;
    }
    return total / @as(f64, @floatFromInt(target.len));
}

fn normalize(a: A, text: []const u8) ![]const u8 {
    const buffer = try a.alloc(u8, text.len);
    defer a.free(buffer);
    var n: usize = 0;
    for (text) |c| {
        if (std.ascii.isPunctuation(c)) continue;
        buffer[n] = std.ascii.toLower(c);
        n += 1;
    }
    var words = std.mem.tokenizeAny(u8, buffer[0..n], " \r\n\t");
    var used: usize = 0;
    while (words.next()) |word| {
        if (std.mem.eql(u8, word, "a") or std.mem.eql(u8, word, "an") or std.mem.eql(u8, word, "the")) continue;
        if (used != 0) {
            buffer[used] = ' ';
            used += 1;
        }
        std.mem.copyForwards(u8, buffer[used..][0..word.len], word);
        used += word.len;
    }
    // Do not turn an article-only reference (e.g. a multiple-choice letter)
    // into a correct abstention.
    if (used == 0) return std.ascii.allocLowerString(a, std.mem.trim(u8, text, " \r\n\t"));
    return a.dupe(u8, buffer[0..used]);
}

pub const Answer = struct { exact: bool, f1: f64 };

pub fn score(a: A, generated: []const u8, reference: []const u8) !Answer {
    const gold = try normalize(a, reference);
    defer a.free(gold);
    if (gold.len == 0) return error.EmptyReferenceAnswer;
    const guess = try normalize(a, generated);
    defer a.free(guess);
    var remaining: std.StringHashMapUnmanaged(usize) = .empty;
    defer remaining.deinit(a);
    var count: usize = 0;
    var matches: usize = 0;
    var labels = std.mem.tokenizeScalar(u8, gold, ' ');
    while (labels.next()) |label| {
        count += 1;
        const slot = try remaining.getOrPut(a, label);
        if (!slot.found_existing) slot.value_ptr.* = 0;
        slot.value_ptr.* += 1;
    }
    var tokens = std.mem.tokenizeScalar(u8, guess, ' ');
    while (tokens.next()) |token| {
        count += 1;
        const left = remaining.getPtr(token) orelse continue;
        if (left.* == 0) continue;
        matches += 1;
        left.* -= 1;
    }
    return .{ .exact = std.mem.eql(u8, gold, guess), .f1 = @as(f64, @floatFromInt(2 * matches)) / @as(f64, @floatFromInt(count)) };
}

pub const Result = struct { evidence_mse: ?f64 = null, answer: ?Answer = null, logit_margin: ?f32 = null };

pub const Summary = struct {
    evidence_examples: usize = 0,
    mean_mse: ?f64 = null,
    lower_mse: usize = 0,
    higher_mse: usize = 0,
    answer_examples: usize = 0,
    exact_match: ?f64 = null,
    mean_f1: ?f64 = null,
    fixed: usize = 0,
    regressed: usize = 0,

    fn mean(previous: ?f64, x: f64, n: usize) f64 {
        const old = previous orelse 0;
        return old + (x - old) / @as(f64, @floatFromInt(n));
    }

    pub fn add(self: *Summary, result: Result, baseline: Result) void {
        if (result.evidence_mse) |x| {
            self.evidence_examples += 1;
            self.mean_mse = mean(self.mean_mse, x, self.evidence_examples);
            self.lower_mse += @intFromBool(x < baseline.evidence_mse.?);
            self.higher_mse += @intFromBool(x > baseline.evidence_mse.?);
        }
        if (result.answer) |answer| {
            self.answer_examples += 1;
            self.mean_f1 = mean(self.mean_f1, answer.f1, self.answer_examples);
            self.exact_match = mean(self.exact_match, @floatFromInt(@intFromBool(answer.exact)), self.answer_examples);
            self.fixed += @intFromBool(answer.exact and !baseline.answer.?.exact);
            self.regressed += @intFromBool(!answer.exact and baseline.answer.?.exact);
        }
    }
};

test "Gemmarilla evaluation rejects train overlap and duplicate inputs while counting shared passages" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    var split = Split{};
    defer split.deinit(a);
    var rows: [width * 2]f32 = @splat(1);
    try split.addTraining(a, &rows, &.{3});
    rows[width] = 2;
    try std.testing.expectError(error.TrainingQuestionOverlap, split.check(a, &rows, &.{}));
    rows[0] = 3;
    try std.testing.expectError(error.TrainingQuestionOverlap, split.check(a, &rows, &.{3}));
    rows[width] = 1;
    try split.check(a, &rows, &.{4});
    try std.testing.expectError(error.DuplicateEvaluationInput, split.check(a, &rows, &.{4}));
    try std.testing.expectEqual(1, split.shared_passage_examples);
}

test "Gemmarilla evaluation normalizes answers and limits repeated token credit" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    try std.testing.expect((try score(a, "The  Golden, Gate!", "golden gate")).exact);
    try std.testing.expectEqual(0.5, (try score(a, "red red", "red blue")).f1);
    try std.testing.expectEqual(0, (try score(a, "", "A")).f1);
    try std.testing.expectError(error.EmptyReferenceAnswer, score(a, "anything", " "));
}

test "Gemmarilla evaluation separates metric denominators and counts paired regressions" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const yes = Result{ .answer = .{ .exact = true, .f1 = 1 } };
    const no = Result{ .answer = .{ .exact = false, .f1 = 0 } };
    var summary = Summary{};
    summary.add(no, yes);
    summary.add(yes, no);
    summary.add(.{ .evidence_mse = mse(&.{ 1, 3 }, &.{ 1, 1 }) }, .{ .evidence_mse = 3 });
    try std.testing.expectEqual(1, summary.fixed);
    try std.testing.expectEqual(1, summary.regressed);
    try std.testing.expectEqual(0.5, summary.exact_match.?);
    try std.testing.expectEqual(2, summary.mean_mse.?);
    try std.testing.expectEqual(1, summary.lower_mse);
}

/// Both questions refer to the same ordered passage collection. Use the
/// same normalization as individual EM, including for identical outputs.
pub const PairSummary = struct {
    pairs: usize = 0,
    both_correct: usize = 0,
    one_correct: usize = 0,
    neither_correct: usize = 0,
    same_prediction: usize = 0,
    swapped: usize = 0,
    preferred_answers: usize = 0,
    tied_answers: usize = 0,
    both_preferred: usize = 0,
    mean_ranking_loss: f64 = 0,

    pub fn add(self: *PairSummary, a: A, gold: [2][]const u8, generated: [2][]const u8, margins: [2]f32) !void {
        const first = try normalize(a, gold[0]);
        defer a.free(first);
        const second = try normalize(a, gold[1]);
        defer a.free(second);
        if (std.mem.eql(u8, first, second)) return error.IdenticalCounterfactualAnswers;
        const x = try normalize(a, generated[0]);
        defer a.free(x);
        const y = try normalize(a, generated[1]);
        defer a.free(y);
        const left = std.mem.eql(u8, x, first);
        const right = std.mem.eql(u8, y, second);
        // softplus(-margin), evaluated stably even at extreme logits.
        for (margins, 0..) |gap, i| {
            const m: f64 = gap;
            const loss = @max(-m, 0) + std.math.log1p(@exp(-@abs(m)));
            self.mean_ranking_loss += (loss - self.mean_ranking_loss) / @as(f64, @floatFromInt(self.pairs * 2 + i + 1));
            self.preferred_answers += @intFromBool(m > 0);
            self.tied_answers += @intFromBool(m == 0);
        }
        self.both_preferred += @intFromBool(margins[0] > 0 and margins[1] > 0);
        self.pairs += 1;
        self.both_correct += @intFromBool(left and right);
        self.one_correct += @intFromBool(left != right);
        self.neither_correct += @intFromBool(!left and !right);
        self.same_prediction += @intFromBool(std.mem.eql(u8, x, y));
        self.swapped += @intFromBool(std.mem.eql(u8, x, second) and std.mem.eql(u8, y, first));
    }
};

test "Gemmarilla counterfactual scoring separates correct pairs, repeated guesses and swaps" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    var stats = PairSummary{};
    const gold = [2][]const u8{ "Rome", "Riga" };
    try stats.add(a, gold, .{ "Rome!", "RIGA" }, .{ 1000, 1000 });
    try stats.add(a, gold, .{ "Rome", "rome" }, .{ -1000, -1000 });
    try stats.add(a, gold, .{ "Riga", "Rome" }, .{ 0, 0 });
    try stats.add(a, gold, .{ "", "" }, .{ 0, 0 });
    try std.testing.expectError(error.IdenticalCounterfactualAnswers, stats.add(a, .{ "Rome", "rome!" }, gold, .{ 0, 0 }));
    try std.testing.expectApproxEqAbs(250 + 0.5 * @log(@as(f64, 2)), stats.mean_ranking_loss, 1e-10);
    try std.testing.expectEqualDeep(PairSummary{ .pairs = 4, .both_correct = 1, .one_correct = 1, .neither_correct = 2, .same_prediction = 2, .swapped = 1, .preferred_answers = 2, .tied_answers = 4, .both_preferred = 1, .mean_ranking_loss = stats.mean_ranking_loss }, stats);
}

/// Score the raw proposal even for a closed gate. Count literal support
/// separately from normalized span accuracy and final answer accuracy.
pub const Proposal = struct {
    span: Answer,
    document: usize,
    document_hit: ?bool,
    window_supported: bool,
    open: bool,
    margin: f64,
};

pub const GateSummary = struct {
    proposals: usize = 0,
    labeled_documents: usize = 0,
    document_hits: usize = 0,
    span_exact: usize = 0,
    mean_span_f1: f64 = 0,
    opened: usize = 0,
    opened_exact: usize = 0,
    opened_supported: usize = 0,
    answered_supported: usize = 0,

    pub fn add(self: *GateSummary, p: Proposal, answer: Answer) void {
        self.proposals += 1;
        if (p.document_hit) |hit| {
            self.labeled_documents += 1;
            self.document_hits += @intFromBool(hit);
        }
        self.span_exact += @intFromBool(p.span.exact);
        self.mean_span_f1 = Summary.mean(self.mean_span_f1, p.span.f1, self.proposals);
        if (!p.open) return;
        self.opened += 1;
        self.opened_exact += @intFromBool(p.span.exact);
        self.opened_supported += @intFromBool(p.window_supported);
        self.answered_supported += @intFromBool(p.window_supported and answer.exact);
    }
};

pub const Latency = struct {
    mean_ms: f64,
    p50_ms: f64,
    p95_ms: f64,

    pub fn summarize(samples: []f64) Latency {
        std.debug.assert(samples.len != 0);
        std.mem.sort(f64, samples, {}, std.sort.asc(f64));
        var total: f64 = 0;
        for (samples) |ms| total += ms;
        return .{
            .mean_ms = total / @as(f64, @floatFromInt(samples.len)),
            .p50_ms = samples[(samples.len - 1) / 2],
            .p95_ms = samples[(samples.len * 95 - 1) / 100],
        };
    }
};

test "Gemmarilla hybrid counts closed proposals, window support and final answers separately" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const yes = Answer{ .exact = true, .f1 = 1 };
    const no = Answer{ .exact = false, .f1 = 0 };
    var stats = GateSummary{};
    var p = Proposal{ .span = yes, .document = 0, .document_hit = true, .window_supported = true, .open = false, .margin = -2 };
    stats.add(p, yes);
    p.open = true;
    stats.add(p, no);
    p.span = no;
    p.document_hit = null;
    stats.add(p, yes);
    p.window_supported = false;
    stats.add(p, yes);
    try std.testing.expectEqualDeep(GateSummary{ .proposals = 4, .labeled_documents = 2, .document_hits = 2, .span_exact = 2, .mean_span_f1 = 0.5, .opened = 3, .opened_exact = 1, .opened_supported = 2, .answered_supported = 1 }, stats);
    var ms = [_]f64{ 4, 1, 3, 2 };
    try std.testing.expectEqualDeep(Latency{ .mean_ms = 2.5, .p50_ms = 2, .p95_ms = 4 }, Latency.summarize(&ms));
}
