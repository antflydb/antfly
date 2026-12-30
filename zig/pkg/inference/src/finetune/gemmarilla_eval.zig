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

pub const Result = struct { evidence_mse: ?f64 = null, answer: ?Answer = null };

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
