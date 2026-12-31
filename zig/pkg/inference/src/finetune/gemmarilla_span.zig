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

//! Fit the two boundary classifiers with the encoder and contextual span
//! features frozen. Calibrate evidence on proposals from the updated head.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const train = @import("gemmarilla.zig");
const Recorded = @import("gemmarilla_readout.zig").Readout;
const Tape = @import("../graph/seeded_training.zig").Tape;
const span = @import("../pipelines/memorilla_span.zig");
const copy = @import("../pipelines/gemmarilla_span.zig");
const A = std.mem.Allocator;

pub const Label = struct { document: usize, start: usize, end: usize };
pub const Example = struct {
    question: []const u8,
    documents: []const []const u8,
    gold: ?Label,
    conflict: bool = false,

    pub fn validate(self: Example) !void {
        if (self.documents.len == 0 or self.documents.len > 4096 or std.mem.trim(u8, self.question, " \r\n\t").len == 0 or
            std.mem.indexOf(u8, self.question, "<|") != null or std.mem.indexOf(u8, self.question, "|>") != null) return error.InvalidMemorillaInput;
        for (self.documents) |d| if (d.len == 0) return error.InvalidMemorillaInput;
        if (self.gold) |g| {
            if (self.conflict or g.document >= self.documents.len or g.start >= g.end or g.end > self.documents[g.document].len) return error.InvalidSpanLabel;
            const text = self.documents[g.document][g.start..g.end];
            if (std.mem.trim(u8, text, " \r\n\t").len != text.len or !std.unicode.utf8ValidateSlice(text)) return error.InvalidSpanLabel;
        }
    }

    pub fn matches(self: Example, document: usize, offset: usize, value: []const u8) bool {
        const g = self.gold orelse return false;
        return document == g.document and offset == g.start and std.mem.eql(u8, value, self.documents[g.document][g.start..g.end]);
    }
};

/// Labels are half-open UTF-8 byte ranges in the original document.
/// Row zero is the learned null token. Require exact serving-time decoding.
pub fn targets(a: A, sp: anytype, example: Example, inputs: copy.Prepared, bounds: []const span.Bound) ![2]usize {
    const g = example.gold orelse return .{ 0, 0 };
    const which = std.mem.indexOfScalar(usize, inputs.ranking[0..bounds.len], g.document) orelse return error.GoldOutsideTopTwo;
    const b = bounds[which];
    const doc = example.documents[g.document];
    var offset: usize = 0;
    var first: ?usize = null;
    var i = b.lo;
    while (i < b.hi) : (i += 1) {
        const begin = i;
        var piece = try sp.decode(a, inputs.ids[begin .. i + 1]);
        // A Unicode scalar can be represented by up to four byte tokens.
        // Decoding an incomplete prefix produces a replacement character.
        while (!std.mem.startsWith(u8, doc[offset..], piece)) {
            if (i + 1 >= b.hi or i - begin >= 3) return error.NonLiteralSpan;
            i += 1;
            piece = try sp.decode(a, inputs.ids[begin .. i + 1]);
        }
        offset += piece.len;
        if (offset <= g.start) continue;
        if (first == null) first = begin;
        if (offset < g.end) continue;
        const lo = first.?;
        if (i - lo >= 30) return error.SpanLabelTooLong;
        const literal = try sp.decode(a, inputs.ids[lo .. i + 1]);
        const before = try sp.decode(a, inputs.ids[b.lo..lo]);
        const value = std.mem.trim(u8, literal, " \r\n\t");
        const at = before.len + literal.len - std.mem.trimStart(u8, literal, " \r\n\t").len;
        if (!example.matches(g.document, at, value)) return error.UnalignedSpanLabel;
        return .{ lo + 1, i + 1 };
    }
    return error.UnalignedSpanLabel;
}

// Independent start/end cross-entropy over all document positions plus null.
// The per-column bias cancels from softmax and therefore stays frozen.
pub fn lossGradient(scores: span.Logits, target: [2]usize, dy: []f32) !f64 {
    if (scores.start.len != scores.end.len or dy.len != scores.start.len * 2) return error.InvalidMemorillaStates;
    var loss: f64 = 0;
    for ([_][]const f32{ scores.start, scores.end }, target, 0..) |column, expected, j| {
        if (expected >= column.len) return error.InvalidSpanLabel;
        const max: f64 = std.mem.max(f32, column);
        var sum: f64 = 0;
        for (column) |x| sum += @exp(x - max);
        loss += (max - column[expected] + @log(sum)) * 0.5;
        for (column, 0..) |x, i| dy[i * 2 + j] = @floatCast((@exp(x - max) / sum - @as(f64, @floatFromInt(@intFromBool(i == expected)))) * 0.5);
    }
    if (!std.math.isFinite(loss)) return error.NonfiniteLoss;
    return loss;
}

pub const Readout = struct {
    cb: *const ops.ComputeBackend,
    weight: train.Param,
    bias: ops.CT,
    readout: Recorded,
    step: u32 = 0,

    pub fn init(a: A, cb: *const ops.ComputeBackend, head: *const span.Head) !Readout {
        const readout = try Recorded.init(a, cb, .boundary, head.hidden, 2);
        const weight = try train.parameterState(a, cb, head.out_w, &.{ 2, @intCast(head.hidden) });
        errdefer weight.deinit(cb);
        return .{ .cb = cb, .weight = weight, .bias = try train.upload(cb, head.out_b, &.{2}), .readout = readout };
    }

    pub fn deinit(self: *Readout) void {
        self.readout.deinit();
        self.weight.deinit(self.cb);
        self.cb.free(self.bias);
    }

    pub fn forward(self: *Readout, states: ops.CT, rows: usize, features: []const f32) !Tape {
        return self.readout.forward(rows, states, self.weight.value, self.bias, null, features, self.step);
    }

    pub fn predict(self: *const Readout, a: A, tape: *const Tape, rows: usize) !span.Logits {
        const host = try self.cb.toFloat32(try tape.logits(0), a);
        defer a.free(host);
        return span.Logits.fromInterleaved(a, host, rows);
    }

    pub fn update(self: *Readout, a: A, tape: *Tape, scores: span.Logits, target: [2]usize, lr: f32) !f64 {
        const rows = scores.start.len;
        const grad = try a.alloc(f32, rows * 2);
        defer a.free(grad);
        const loss = try lossGradient(scores, target, grad);
        const dy = try train.upload(self.cb, grad, &.{ @intCast(rows), 2 });
        defer self.cb.free(dy);
        _ = try self.readout.update(tape, std.mem.asBytes(&target), &.{self.weight}, &self.step, .{ .dy = dy, .loss = @floatCast(loss), .scale = 1 }, lr);
        return loss;
    }
};

pub const Sample = struct { x: [9]f64, positive: bool };

/// Standardized, L2-regularized logistic regression. Fold the feature
/// normalization into the serving coefficients, with zero log-odds cutoff.
pub fn fit(a: A, samples: []const Sample, hash: []const u8) !copy.Verifier {
    var means: [9]f64 = @splat(0);
    var scales: [9]f64 = @splat(0);
    var positive: usize = 0;
    const n: f64 = @floatFromInt(samples.len);
    for (samples) |s| {
        positive += @intFromBool(s.positive);
        for (&means, s.x) |*m, x| m.* += x / n;
    }
    if (positive == 0 or positive == samples.len) return error.VerifierNeedsBothClasses;
    for (samples) |s| {
        for (&scales, means, s.x) |*v, m, x| v.* += (x - m) * (x - m) / n;
    }
    for (&scales) |*v| v.* = 1 / @sqrt(@max(1e-6, v.*));
    var model = copy.Verifier{ .schema = "antfly.gemmarilla.evidence.v1", .head_sha256 = hash, .weights = @splat(0), .intercept = 0, .threshold = 0 };
    const labels = try a.alloc(bool, samples.len);
    defer a.free(labels);
    const features = try a.alloc(f32, samples.len * means.len);
    defer a.free(features);
    for (samples, labels, 0..) |sample, *label, i| {
        label.* = sample.positive;
        for (sample.x, means, scales, features[i * means.len ..][0..means.len]) |x, m, scale, *v| v.* = @floatCast((x - m) * scale);
    }
    const Binary = struct {
        labels: []const bool,
        pub fn gradient(self: @This(), scores: []f32) !f64 {
            return @import("gemmarilla_reranker.zig").binaryGradient(scores, self.labels);
        }
    };
    try @import("gemmarilla_readout.zig").calibrate(a, features, &model.weights, &model.intercept, Binary{ .labels = labels }, .{
        .steps = 300,
        .rate = 0.25,
        .regularization = 0.01,
        .examples = samples.len,
    });
    for (&model.weights, means, scales) |*w, m, scale| {
        w.* *= scale;
        model.intercept -= m * w.*;
    }
    for (samples) |s| _ = try model.score(s.x);
    return model;
}

pub const Summary = struct {
    answerable: usize = 0,
    proposed_exact: usize = 0,
    accepted_exact: usize = 0,
    accepted_wrong: usize = 0,
    missing: usize = 0,
    missing_open: usize = 0,
    conflicting: usize = 0,
    conflicting_open: usize = 0,

    pub fn add(self: *Summary, example: Example, exact: bool, open: bool) void {
        if (example.gold != null) {
            self.answerable += 1;
            self.proposed_exact += @intFromBool(exact);
            self.accepted_exact += @intFromBool(open and exact);
            self.accepted_wrong += @intFromBool(open and !exact);
        } else if (example.conflict) {
            self.conflicting += 1;
            self.conflicting_open += @intFromBool(open);
        } else {
            self.missing += 1;
            self.missing_open += @intFromBool(open);
        }
    }
};

test "Gemmarilla span labels follow ranked documents and include only complete tokens" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const Mock = struct {
        fn decode(_: @This(), _: A, ids: []const i32) ![]const u8 {
            if (ids.len == 0) return "";
            return if (ids[0] == 2) "In" else " Rome";
        }
    };
    const input = copy.Prepared{ .ranking = .{ 1, 0 }, .counts = &.{ 1, 2 }, .ids = &.{ 1, 2, 3 }, .continues = &.{}, .features = &.{} };
    const a = std.testing.allocator;
    const bounds = try span.docBounds(a, input.counts);
    defer a.free(bounds);
    var ex = Example{ .question = "Where?", .documents = &.{ "In Rome", "Here", "Other" }, .gold = .{ .document = 0, .start = 3, .end = 7 } };
    try ex.validate();
    try std.testing.expectEqual([2]usize{ 3, 3 }, try targets(a, Mock{}, ex, input, bounds));
    ex.gold.?.start += 1;
    try std.testing.expectError(error.UnalignedSpanLabel, targets(a, Mock{}, ex, input, bounds));
    ex.gold.?.document = 2;
    try std.testing.expectError(error.InvalidSpanLabel, ex.validate());
    ex.gold.?.end = 5;
    try std.testing.expectError(error.GoldOutsideTopTwo, targets(a, Mock{}, ex, input, bounds));
    ex.gold = null;
    try std.testing.expectEqual([2]usize{ 0, 0 }, try targets(a, Mock{}, ex, input, bounds));
}

test "Gemmarilla span loss differentiates null and document rows with independent boundaries" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    var scores = try span.Logits.fromInterleaved(a, &.{ 0, 0, 0, 0 }, 2);
    defer scores.deinit();
    var dy: [4]f32 = undefined;
    try std.testing.expectApproxEqAbs(@log(@as(f64, 2)), try lossGradient(scores, .{ 1, 0 }, &dy), 1e-10);
    try std.testing.expectEqual([4]f32{ 0.25, -0.25, -0.25, 0.25 }, dy);
    scores.start[1] = 1000;
    scores.end[0] = 1000;
    try std.testing.expectEqual(@as(f64, 0), try lossGradient(scores, .{ 1, 0 }, &dy));
    try std.testing.expectError(error.InvalidSpanLabel, lossGradient(scores, .{ 2, 0 }, &dy));
}

test "Gemmarilla verifier learns supported candidates and rejects single class calibration" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    var positive = Sample{ .x = @splat(1), .positive = true };
    positive.x[1] = 0.95;
    const negative = Sample{ .x = @splat(1), .positive = false };
    try std.testing.expectError(error.VerifierNeedsBothClasses, fit(std.testing.allocator, &.{positive}, "head"));
    const model = try fit(std.testing.allocator, &.{ negative, positive }, "head");
    try std.testing.expect((try model.score(positive.x)) > model.threshold);
    try std.testing.expect((try model.score(negative.x)) < model.threshold);
}

test "Gemmarilla span CUDA readout learns a document row over null" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var gpu = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer gpu.deinit();
    const cb = gpu.computeBackend();
    const x = try cb.fromFloat32Shape(&.{ 1, 0, 0, 1 }, &.{ 2, 2 });
    defer cb.free(x);
    const weight = try train.zeroParam(a, &cb, 4, &.{ 2, 2 });
    const bias = try train.upload(&cb, &.{ 0, 0 }, &.{2});
    var model = Readout{ .cb = &cb, .weight = weight, .bias = bias, .readout = try Recorded.init(a, &cb, .boundary, 2, 2) };
    defer model.deinit();
    const features = [_]f32{ 1, 0, 0, 1 };
    var tape = try model.forward(x, 2, &features);
    defer tape.deinit();
    try std.testing.expectError(error.TrainingTapeStillLive, model.forward(x, 3, &features));
    var scores = try model.predict(a, &tape, 2);
    defer scores.deinit();
    const initial = try model.update(a, &tape, scores, .{ 1, 1 }, 0.01);
    var next = try model.forward(x, 2, &features);
    defer next.deinit();
    try std.testing.expectEqual(1, next.epoch);
    var updated = try model.predict(a, &next, 2);
    defer updated.deinit();
    var dy: [4]f32 = undefined;
    try std.testing.expect((try lossGradient(updated, .{ 1, 1 }, &dy)) < initial);
    try std.testing.expect(updated.start[1] > updated.start[0] and updated.end[1] > updated.end[0]);
    next.deinit();
    const longer = [_]f32{ 0, 1, 1, 0, 0, 1 };
    const y = try cb.fromFloat32Shape(&longer, &.{ 3, 2 });
    defer cb.free(y);
    var longer_tape = try model.forward(y, 3, &longer);
    defer longer_tape.deinit();
    var rebound = try model.predict(a, &longer_tape, 3);
    defer rebound.deinit();
    try std.testing.expectApproxEqAbs(updated.start[1], rebound.start[0], 1e-6);
    try std.testing.expectApproxEqAbs(updated.start[0], rebound.start[1], 1e-6);
    try std.testing.expectEqual(1, model.step);
}

test "Gemmarilla span labels preserve UTF-8 byte fallback and abstention counts" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const Mock = struct {
        fn decode(_: @This(), _: A, ids: []const i32) ![]const u8 {
            return switch (ids.len) {
                0 => "",
                1 => "�",
                else => "é",
            };
        }
    };
    const input = copy.Prepared{ .ranking = .{ 0, 0 }, .counts = &.{2}, .ids = &.{ 1, 2 }, .continues = &.{}, .features = &.{} };
    var ex = Example{ .question = "What?", .documents = &.{"é"}, .gold = .{ .document = 0, .start = 0, .end = 2 } };
    try ex.validate();
    try std.testing.expectEqual([2]usize{ 1, 2 }, try targets(std.testing.allocator, Mock{}, ex, input, &.{.{ .lo = 0, .hi = 2 }}));
    var stats = Summary{};
    stats.add(ex, true, false);
    stats.add(ex, false, true);
    ex.gold = null;
    stats.add(ex, false, true);
    ex.conflict = true;
    stats.add(ex, false, false);
    try std.testing.expectEqualDeep(Summary{ .answerable = 2, .proposed_exact = 1, .accepted_wrong = 1, .missing = 1, .missing_open = 1, .conflicting = 1 }, stats);
}

const candidates = @import("../pipelines/gemmarilla_candidates.zig");
const Features = candidates.Features;

pub const RankTraining = struct {
    pub const Group = struct { first: usize, end: usize, gold: usize };
    top_k: usize,
    hidden: ?usize = null,
    inputs: std.ArrayList(f32) = .empty,
    rows: std.ArrayList(Features) = .empty,
    groups: std.ArrayList(Group) = .empty,

    pub fn deinit(self: *RankTraining, a: A) void {
        self.inputs.deinit(a);
        self.rows.deinit(a);
        self.groups.deinit(a);
    }

    /// The ranker sees only naturally proposed candidates, including hard
    /// negatives in the right passage. Never inject a label into the pool.
    pub fn add(self: *RankTraining, a: A, example: Example, pool: candidates.Pool, states: ?[]const f32) !void {
        const first = self.rows.items.len;
        var gold: ?usize = null;
        for (pool.docs) |doc| {
            for (doc) |p| {
                if (example.matches(p.document, p.offset, p.answer)) gold = self.rows.items.len;
                try self.rows.append(a, p.features);
            }
        }
        if (gold == null or self.rows.items.len - first < 2) {
            self.rows.shrinkRetainingCapacity(first);
            return;
        }
        if (self.hidden) |h| {
            const dest = try self.inputs.addManyAsSlice(a, (self.rows.items.len - first) * 3 * h);
            try @import("../pipelines/gemmarilla_reranker.zig").poolInputs(dest, h, states orelse return error.InvalidMemorillaStates, pool);
        }
        try self.groups.append(a, .{ .first = first, .end = self.rows.items.len, .gold = gold.? });
    }

    /// Listwise cross-entropy. Centering cancels inside each query softmax.
    /// Fold the inverse standard deviations into the exported weights.
    pub fn fitRanker(self: *RankTraining, a: A) !candidates.Reranker {
        if (self.groups.items.len == 0) return error.NoRankableSpanLabels;
        const n: f64 = @floatFromInt(self.rows.items.len);
        var means: Features = @splat(0);
        var scale: Features = @splat(0);
        for (self.rows.items) |row| {
            for (&means, row) |*m, x| m.* += x / n;
        }
        for (self.rows.items) |row| {
            for (&scale, means, row) |*s, m, x| s.* += (x - m) * (x - m) / n;
        }
        for (&scale) |*s| s.* = 1 / @sqrt(@max(1e-6, s.*));
        var weights: Features = @splat(0);
        const features = try a.alloc(f32, self.rows.items.len * weights.len);
        defer a.free(features);
        for (self.rows.items, 0..) |row, i| {
            for (row, scale, features[i * weights.len ..][0..weights.len]) |x, s, *v| v.* = @floatCast(x * s);
        }
        const Listwise = struct {
            groups: []const Group,
            pub fn gradient(objective: @This(), scores: []f32) !f64 {
                const prior: [2 * candidates.limit]f64 = @splat(0);
                var loss: f64 = 0;
                for (objective.groups) |g| {
                    const list = scores[g.first..g.end];
                    loss += try @import("gemmarilla_reranker.zig").gradient(prior[0..list.len], list, g.gold - g.first);
                }
                return loss;
            }
        };
        try @import("gemmarilla_readout.zig").calibrate(a, features, &weights, null, Listwise{ .groups = self.groups.items }, .{
            .steps = 200,
            .rate = 0.1,
            .regularization = 0.03,
            .examples = self.groups.items.len,
        });
        for (&weights, scale) |*w, s| w.* *= s;
        const ranker = candidates.Reranker{ .top_k = self.top_k, .weights = weights };
        try ranker.validate();
        return ranker;
    }
};

pub const Oracle = struct {
    answerable: usize = 0,
    retrieved: usize = 0,
    raw_exact: usize = 0,
    hits: [candidates.limit]usize = @splat(0),

    /// Rank is one-based within the labeled document, before reranking.
    pub fn add(self: *Oracle, example: Example, pool: candidates.Pool) ?usize {
        const label = example.gold orelse return null;
        self.answerable += 1;
        var found: ?usize = null;
        var raw: ?candidates.Proposal = null;
        for (pool.docs, pool.documents) |doc, index| {
            if (index == label.document) self.retrieved += 1;
            for (doc) |p| {
                if (raw == null or p.best.score > raw.?.best.score) raw = p;
                if (example.matches(p.document, p.offset, p.answer)) found = p.rank;
            }
        }
        if (raw) |p| self.raw_exact += @intFromBool(example.matches(p.document, p.offset, p.answer));
        if (found) |rank| {
            for (self.hits[rank - 1 .. pool.top_k]) |*count| count.* += 1;
        }
        return found;
    }
};

test "Gemmarilla top K spans preserve occurrence, passage, UTF-8 and score ties" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const Mock = struct {
        pub fn decode(_: @This(), _: A, ids: []const i32) ![]const u8 {
            return switch (ids[0]) {
                1 => "Ada",
                2 => " ",
                3 => if (ids.len == 1) "�" else "é",
                5 => " 12",
                6 => ",345",
                else => unreachable,
            };
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input = copy.Prepared{ .ranking = .{ 1, 0 }, .counts = &.{ 3, 4 }, .ids = &.{ 1, 2, 1, 3, 4, 5, 6 }, .continues = &.{}, .features = &.{} };
    const texts = [_][]const u8{ "Who?", "é 12,345", "Ada Ada" };
    const vectors: [3 * 768]f32 = @splat(0);
    const bounds = try span.docBounds(a, input.counts);
    var scores = try span.Logits.fromInterleaved(a, &.{ 2, 1, 3, 1, 1, 1, 3, 1, 1, 2, 9, 2, 2, 9, 1, 1 }, 8);
    defer scores.deinit();
    const pool = try candidates.extract(a, Mock{}, &texts, &vectors, input, bounds, scores, 4, null);
    try std.testing.expectEqual(3, pool.docs[0].len);
    try std.testing.expectEqualStrings("Ada", pool.docs[0][0].answer);
    try std.testing.expectEqualStrings("Ada Ada", pool.docs[0][1].answer);
    try std.testing.expectEqual(4, pool.docs[0][2].offset);
    try std.testing.expectEqual(3, pool.docs[1].len);
    try std.testing.expectEqualStrings("é", pool.docs[1][0].answer);
    try std.testing.expectEqualStrings("12,345", pool.docs[1][1].answer);
    try std.testing.expectEqual(3, pool.docs[1][1].offset);
    var oracle = Oracle{};
    var example = Example{ .question = texts[0], .documents = texts[1..], .gold = .{ .document = 1, .start = 4, .end = 7 } };
    try std.testing.expectEqual(@as(?usize, 3), oracle.add(example, pool));
    example.gold = null;
    try std.testing.expectEqual(@as(?usize, null), oracle.add(example, pool));
    try std.testing.expectEqual(1, oracle.answerable);
    try std.testing.expectEqual(1, oracle.retrieved);
    try std.testing.expectEqual(0, oracle.raw_exact);
    try std.testing.expectEqualSlices(usize, &.{ 0, 0, 1, 1 }, oracle.hits[0..4]);
    const one = try candidates.extract(a, Mock{}, &texts, &vectors, input, bounds, scores, 1, null);
    try std.testing.expectEqual(1, one.docs[0].len);
    try std.testing.expectEqual(1, one.docs[1].len);
    try std.testing.expectError(error.InvalidSpanTopK, candidates.extract(a, Mock{}, &texts, &vectors, input, bounds, scores, 0, null));
    try std.testing.expectError(error.InvalidSpanTopK, candidates.extract(a, Mock{}, &texts, &vectors, input, bounds, scores, 33, null));
}

test "Gemmarilla listwise reranking learns second choice and checks conflicts across passages only" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    var set = RankTraining{ .top_k = 2 };
    defer set.deinit(a);
    const wrong = candidates.Proposal{ .document = 0, .rank = 1, .offset = 0, .answer = "Ada", .best = .{ .start = 0, .end = 0, .score = 5, .null_score = 0 }, .features = @splat(0) };
    var right = wrong;
    right.rank = 2;
    right.offset = 4;
    right.answer = "Bob";
    right.features[4] = 1;
    right.best = .{ .start = 1, .end = 1, .score = 2, .null_score = 0 };
    var doc = [_]candidates.Proposal{ wrong, right };
    var pool = candidates.Pool{ .top_k = 2, .docs = .{ &doc, &.{} } };
    var example = Example{ .question = "Who?", .documents = &.{"Ada Bob Zoe"}, .gold = .{ .document = 0, .start = 8, .end = 11 } };
    try set.add(a, example, pool, null);
    try std.testing.expectError(error.NoRankableSpanLabels, set.fitRanker(std.testing.allocator));
    example.gold = .{ .document = 0, .start = 4, .end = 7 };
    try set.add(a, example, pool, null);
    const ranker = try set.fitRanker(std.testing.allocator);
    for (&doc) |*p| p.rerank_score = try ranker.score(p.features);
    const verifier = copy.Verifier{ .schema = "antfly.gemmarilla.evidence.v2", .head_sha256 = "head", .weights = @splat(0), .intercept = 1, .threshold = 0, .reranker = ranker };
    const choice = (try copy.verifyPool(verifier, pool)).?;
    try std.testing.expectEqualStrings("Bob", choice.answer);
    try std.testing.expectEqual(.supported, choice.check.decision);
    var other = doc[0];
    other.document = 1;
    pool.docs[1] = &.{other};
    try std.testing.expectEqual(.conflict, (try copy.verifyPool(verifier, pool)).?.check.decision);
    try std.testing.expect((try copy.verifyPool(verifier, .{ .top_k = 2 })) == null);
}
