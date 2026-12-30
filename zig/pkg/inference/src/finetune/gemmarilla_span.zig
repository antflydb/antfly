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
    hidden: usize,
    step: u32 = 0,

    pub fn init(cb: *const ops.ComputeBackend, head: *const span.Head) !Readout {
        if (cb.kind() != .cuda) return error.CudaRequired;
        const shape = [_]i32{ 2, @intCast(head.hidden) };
        const w = try train.zeroParam(cb, head.out_w.len, &shape);
        errdefer w.deinit(cb);
        const initial = try cb.fromFloat32Shape(head.out_w, &shape);
        defer cb.free(initial);
        try cb.trainingAccumulateF32(w.value, initial, w.count, 1, true);
        return .{ .cb = cb, .weight = w, .bias = try cb.fromFloat32Shape(head.out_b, &.{2}), .hidden = head.hidden };
    }

    pub fn deinit(self: Readout) void {
        self.weight.deinit(self.cb);
        self.cb.free(self.bias);
    }

    pub fn predict(self: Readout, a: A, states: ops.CT, rows: usize) !span.Logits {
        const scores = try self.cb.linear(states, self.weight.value, self.bias, rows, self.hidden, 2);
        defer self.cb.free(scores);
        const host = try self.cb.toFloat32(scores, a);
        defer a.free(host);
        return span.Logits.fromInterleaved(a, host, rows);
    }

    pub fn update(self: *Readout, a: A, x: ops.CT, scores: span.Logits, target: [2]usize, lr: f32) !f64 {
        const rows = scores.start.len;
        const grad = try a.alloc(f32, rows * 2);
        defer a.free(grad);
        const loss = try lossGradient(scores, target, grad);
        const dy = try self.cb.fromFloat32Shape(grad, &.{ @intCast(rows), 2 });
        defer self.cb.free(dy);
        const dw = try self.cb.primDotGeneral(dy, x, &.{ @intCast(rows), 2 }, &.{ @intCast(rows), @intCast(self.hidden) }, &.{0}, &.{0}, &.{}, &.{});
        defer self.cb.free(dw);
        _ = try train.updateParams(self.cb, &.{self.weight}, &.{dw}, &self.step, 1, lr);
        return loss;
    }
};

pub const Sample = struct { x: [9]f64, positive: bool };

/// Standardized, L2-regularized logistic regression. Fold the feature
/// normalization into the serving coefficients, with zero log-odds cutoff.
pub fn fit(samples: []const Sample, hash: []const u8) !copy.Verifier {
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
    for (0..300) |_| {
        var dw: [9]f64 = @splat(0);
        var db: f64 = 0;
        for (samples) |s| {
            var z = model.intercept;
            for (s.x, means, scales, model.weights) |x, m, scale, w| z += (x - m) * scale * w;
            const delta = 1 / (1 + @exp(-z)) - @as(f64, @floatFromInt(@intFromBool(s.positive)));
            db += delta;
            for (&dw, s.x, means, scales) |*g, x, m, scale| g.* += delta * (x - m) * scale;
        }
        model.intercept -= 0.25 * db / n;
        for (&model.weights, dw) |*w, g| w.* -= 0.25 * (g / n + 0.01 * w.*);
    }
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
    try std.testing.expectError(error.VerifierNeedsBothClasses, fit(&.{positive}, "head"));
    const model = try fit(&.{ negative, positive }, "head");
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
    const weight = try train.zeroParam(&cb, 4, &.{ 2, 2 });
    defer weight.deinit(&cb);
    const bias = try cb.fromFloat32Shape(&.{ 0, 0 }, &.{2});
    defer cb.free(bias);
    var model = Readout{ .cb = &cb, .weight = weight, .bias = bias, .hidden = 2 };
    var scores = try model.predict(a, x, 2);
    defer scores.deinit();
    const initial = try model.update(a, x, scores, .{ 1, 1 }, 0.01);
    var updated = try model.predict(a, x, 2);
    defer updated.deinit();
    var dy: [4]f32 = undefined;
    try std.testing.expect((try lossGradient(updated, .{ 1, 1 }, &dy)) < initial);
    try std.testing.expect(updated.start[1] > updated.start[0] and updated.end[1] > updated.end[0]);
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
