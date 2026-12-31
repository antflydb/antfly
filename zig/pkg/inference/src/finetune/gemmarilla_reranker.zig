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

//! Train a small residual scorer over frozen contextual span states.
//! Batches always contain complete candidate lists, with one loss per query.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const train = @import("gemmarilla.zig");
const RankTraining = @import("gemmarilla_span.zig").RankTraining;
const net = @import("../pipelines/gemmarilla_reranker.zig");
const candidates = @import("../pipelines/gemmarilla_candidates.zig");
const units = net.units;
const CB = ops.ComputeBackend;
const CT = ops.CT;
const A = std.mem.Allocator;

fn initialize(a: A, cb: *const CB, width: usize) !train.Param {
    const values = try a.alloc(f32, units * width);
    defer a.free(values);
    var prng = std.Random.DefaultPrng.init(901);
    const scale = @sqrt(3 / @as(f32, @floatFromInt(width)));
    for (values) |*x| x.* = (prng.random().float(f32) * 2 - 1) * scale;
    const dims = [_]i32{ units, @intCast(width) };
    const param = try train.zeroParam(cb, values.len, &dims);
    errdefer param.deinit(cb);
    const initial = try cb.fromFloat32Shape(values, &dims);
    defer cb.free(initial);
    try cb.trainingAccumulateF32(param.value, initial, values.len, 1, true);
    return param;
}

/// The fixed linear ranker supplies a logit prior. Overwrite the neural
/// corrections with d(loss)/d(correction), one softmax per question.
fn gradient(prior: []const f64, deltas: []f32, gold: usize) !f64 {
    if (gold >= prior.len or prior.len != deltas.len) return error.InvalidSpanLabel;
    var peak = -std.math.inf(f64);
    for (prior, deltas) |z, d| peak = @max(peak, z + d);
    var total: f64 = 0;
    for (prior, deltas) |z, d| total += @exp(z + d - peak);
    const loss = peak - (prior[gold] + deltas[gold]) + @log(total);
    if (!std.math.isFinite(loss)) return error.NonfiniteGradient;
    for (prior, deltas, 0..) |z, *d, i| {
        const probability = @exp(z + d.* - peak) / total;
        d.* = @floatCast(if (i == gold) probability - 1 else probability);
    }
    return loss;
}

const Trainer = struct {
    network: net.Network,
    params: [3]train.Param,
    step: u32 = 0,

    fn init(a: A, cb: *const CB, width: usize) !Trainer {
        if (cb.kind() != .cuda) return error.CudaRequired;
        const input = try initialize(a, cb, width);
        errdefer input.deinit(cb);
        const bias = try train.zeroParam(cb, units, &.{units});
        errdefer bias.deinit(cb);
        // Start exactly at the linear baseline.
        const output = try train.zeroParam(cb, units, &.{ 1, units });
        return .{
            .network = .{ .cb = cb, .width = width, .input = input.value, .bias = bias.value, .output = output.value },
            .params = .{ input, bias, output },
        };
    }

    fn deinit(self: Trainer) void {
        for (self.params) |p| p.deinit(self.network.cb);
    }

    fn update(self: *Trainer, x: CT, activation: CT, grad: []const f32, queries: usize, lr: f32) !void {
        const cb = self.network.cb;
        const n: i64 = @intCast(grad.len);
        const dy = try cb.fromFloat32Shape(grad, &.{ @intCast(n), 1 });
        defer cb.free(dy);
        const dw2 = try cb.primDotGeneral(dy, activation, &.{ n, 1 }, &.{ n, units }, &.{0}, &.{0}, &.{}, &.{});
        defer cb.free(dw2);
        const dh = try cb.primDotGeneral(dy, self.network.output, &.{ n, 1 }, &.{ 1, units }, &.{1}, &.{0}, &.{}, &.{});
        defer cb.free(dh);
        // d tanh(z) = 1 - tanh(z)^2.
        const square = try cb.multiply(activation, activation);
        defer cb.free(square);
        const product = try cb.multiply(dh, square);
        defer cb.free(product);
        const dz = try cb.primSubtract(dh, product);
        defer cb.free(dz);
        const dw1 = try cb.primDotGeneral(dz, x, &.{ n, units }, &.{ n, @intCast(self.network.width) }, &.{0}, &.{0}, &.{}, &.{});
        defer cb.free(dw1);
        const db = try cb.primReduceSum(dz, &.{0}, &.{ n, units });
        defer cb.free(db);
        _ = try train.updateParams(cb, &self.params, &.{ dw1, db, dw2 }, &self.step, 1 / @as(f32, @floatFromInt(queries)), lr);
    }

    fn batch(self: *Trainer, a: A, inputs: []const f32, prior: []const f64, groups: []const RankTraining.Group, lr: f32) !f64 {
        const cb = self.network.cb;
        const width = self.network.width;
        const first = groups[0].first;
        const end = groups[groups.len - 1].end;
        const rows = end - first;
        const x = try cb.fromFloat32Shape(inputs[first * width .. end * width], &.{ @intCast(rows), @intCast(width) });
        defer cb.free(x);
        const activation = try self.network.activate(x, rows);
        defer cb.free(activation);
        const grad = try self.network.predict(a, activation, rows);
        defer a.free(grad);
        var loss: f64 = 0;
        for (groups) |g| {
            loss += try gradient(prior[g.first..g.end], grad[g.first - first .. g.end - first], g.gold - g.first);
        }
        try self.update(x, activation, grad, groups.len, lr);
        return loss;
    }

    fn exportWeights(self: Trainer, arena: A) !net.Weights {
        const m = self.network;
        return .{ .width = m.width, .input = try m.cb.toFloat32(m.input, arena), .bias = try m.cb.toFloat32(m.bias, arena), .output = try m.cb.toFloat32(m.output, arena) };
    }
};

pub fn fit(a: A, arena: A, cb: *const CB, set: *const RankTraining, linear: candidates.Reranker, epochs: usize, lr: f32) !net.Weights {
    const h = set.hidden orelse return error.InvalidSpanReranker;
    if (epochs == 0 or !std.math.isFinite(lr) or lr <= 0 or set.groups.items.len == 0 or set.inputs.items.len != set.rows.items.len * 3 * h) return error.InvalidSpanReranker;
    var trainer = try Trainer.init(a, cb, h * 3);
    defer trainer.deinit();
    const prior = try a.alloc(f64, set.rows.items.len);
    defer a.free(prior);
    for (set.rows.items, prior) |row, *z| z.* = try linear.score(row);
    for (0..epochs) |epoch| {
        var loss: f64 = 0;
        var batches = std.mem.window(RankTraining.Group, set.groups.items, 16, 16);
        while (batches.next()) |groups| loss += try trainer.batch(a, set.inputs.items, prior, groups, lr);
        std.debug.print("rank_epoch={d} steps={d} listwise_loss={d:.6}\n", .{ epoch + 1, trainer.step, loss / @as(f64, @floatFromInt(set.groups.items.len)) });
    }
    return trainer.exportWeights(arena);
}

fn sample(lo: usize, hi: usize) candidates.Proposal {
    return .{
        .best = .{ .start = lo, .end = hi, .score = 0, .null_score = 0 },
        .answer = "X",
        .offset = 0,
        .document = 0,
        .rank = 1,
        .features = @splat(0),
        .rerank_score = 0,
    };
}

test "Gemmarilla neural pooling skips null and includes both boundaries across passages" {
    const pool = candidates.Pool{ .top_k = 2, .docs = .{ &.{sample(0, 1)}, &.{sample(2, 2)} } };
    const states = [_]f32{ 99, 99, 1, 2, 3, 6, 7, 8 };
    var x: [12]f32 = undefined;
    try net.poolInputs(&x, 2, &states, pool);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 6, 2, 4, 7, 8, 7, 8, 7, 8 }, &x);
    try std.testing.expectError(error.InvalidMemorillaStates, net.poolInputs(&x, 2, states[0..6], pool));
    try std.testing.expectError(error.BadSpanRerankerDigest, net.Weights.parse(std.testing.allocator, "invalid", "bad", 512));
}

test "Gemmarilla neural listwise derivative includes the fixed prior and stays stable" {
    const prior = [_]f64{ 1001, 1000, 999 };
    var delta = [_]f32{ -1, 0, 1 };
    const loss = try gradient(&prior, &delta, 2);
    try std.testing.expectApproxEqAbs(@log(@as(f64, 3)), loss, 1e-8);
    try std.testing.expectApproxEqAbs(@as(f32, 1.0 / 3.0), delta[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, -2.0 / 3.0), delta[2], 1e-6);
    try std.testing.expectError(error.InvalidSpanLabel, gradient(&prior, &delta, 3));
}

test "Gemmarilla neural CUDA update learns a lower ranked span and preserves serving scores" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var gpu = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer gpu.deinit();
    const cb = gpu.computeBackend();
    var t = try Trainer.init(a, &cb, 6);
    defer t.deinit();
    const before = try t.exportWeights(tmp);
    var first = sample(0, 0);
    first.rerank_score = 0.2;
    var other = sample(1, 1);
    other.rank = 2;
    const pool = candidates.Pool{ .top_k = 2, .docs = .{ &.{ first, other }, &.{} } };
    const states = [_]f32{ 0, 0, 1, 2, -1, -1 };
    var x: [12]f32 = undefined;
    try net.poolInputs(&x, 2, &states, pool);
    var cache = @import("../plan/root.zig").Cache.init(a, .{});
    defer cache.deinit();
    const initial = try t.network.rerank(&cache, tmp, &states, pool);
    try std.testing.expectEqual(1, initial.winner(0).?.rank);
    var loss: f64 = 0;
    for (0..8) |_| loss = try t.batch(a, &x, &.{ 0.2, 0 }, &.{.{ .first = 0, .end = 2, .gold = 1 }}, 0.01);
    try std.testing.expect(loss < 0.5);
    const after = try t.exportWeights(tmp);
    try std.testing.expect(!std.mem.eql(f32, before.input, after.input));
    try std.testing.expect(!std.mem.eql(f32, before.bias, after.bias));
    try std.testing.expect(!std.mem.eql(f32, before.output, after.output));
    const reloaded = try net.Network.init(&cb, after);
    defer reloaded.deinit();
    const predicted = try t.network.rerank(&cache, tmp, &states, pool);
    const served = try reloaded.rerank(&cache, tmp, &states, pool);
    try std.testing.expectEqual(2, served.winner(0).?.rank);
    for (predicted.docs[0], served.docs[0]) |p, s| try std.testing.expectApproxEqAbs(p.rerank_score.?, s.rerank_score.?, 1e-5);
}

pub const EvidenceSet = struct {
    hidden: usize,
    rows: std.ArrayList(f32) = .empty,
    labels: std.ArrayList(bool) = .empty,

    pub fn deinit(self: *EvidenceSet, a: A) void {
        self.rows.deinit(a);
        self.labels.deinit(a);
    }

    pub fn add(self: *EvidenceSet, a: A, example: @import("gemmarilla_span.zig").Example, inputs: @import("../pipelines/gemmarilla_verifier.zig").Inputs) !void {
        try self.rows.appendSlice(a, inputs.values);
        for (inputs.winners) |winner| {
            const p = winner orelse continue;
            try self.labels.append(a, example.matches(p.document, p.offset, p.answer));
        }
    }

    /// Independent binary targets, unlike the ranker's one-of-many loss.
    /// Both passage winners can be unsupported. Do not rebalance classes
    /// or force one passage to win when the evidence is missing.
    pub fn fitVerifier(self: *const EvidenceSet, a: A, arena: A, cb: *const CB) !net.Weights {
        const width = 3 * self.hidden + @import("../pipelines/gemmarilla_verifier.zig").extra;
        if (self.rows.items.len != width * self.labels.items.len) return error.InvalidSpanVerifier;
        const positives = std.mem.countScalar(bool, self.labels.items, true);
        if (positives == 0 or positives == self.labels.items.len) return error.VerifierNeedsBothClasses;
        var trainer = try Trainer.init(a, cb, width);
        defer trainer.deinit();
        std.debug.print("verification_candidates={d} positives={d}\n", .{ self.labels.items.len, positives });
        for (0..24) |epoch| {
            var loss: f64 = 0;
            var batches = std.mem.window(bool, self.labels.items, 32, 32);
            var start: usize = 0;
            while (batches.next()) |labels| {
                const rows = self.rows.items[start * width ..][0 .. labels.len * width];
                start += labels.len;
                const x = try cb.fromFloat32Shape(rows, &.{ @intCast(labels.len), @intCast(width) });
                defer cb.free(x);
                const act = try trainer.network.activate(x, labels.len);
                defer cb.free(act);
                const grad = try trainer.network.predict(a, act, labels.len);
                defer a.free(grad);
                loss += try binaryGradient(grad, labels);
                try trainer.update(x, act, grad, labels.len, 0.002);
            }
            if (epoch == 0 or epoch == 23) std.debug.print("verification_epoch={d} loss={d:.6}\n", .{ epoch + 1, loss / @as(f64, @floatFromInt(self.labels.items.len)) });
        }
        return trainer.exportWeights(arena);
    }
};

fn binaryGradient(logits: []f32, labels: []const bool) !f64 {
    if (logits.len != labels.len) return error.InvalidSpanLabel;
    var loss: f64 = 0;
    for (logits, labels) |*v, positive| {
        const z: f64 = v.*;
        if (!std.math.isFinite(z)) return error.NonfiniteGradient;
        const y: f64 = @floatFromInt(@intFromBool(positive));
        const e = @exp(-@abs(z));
        loss += @max(z, 0) - y * z + @log(1 + e);
        const p = if (z >= 0) 1 / (1 + e) else e / (1 + e);
        v.* = @floatCast(p - y);
    }
    return loss;
}

test "Gemmarilla verifier binary loss treats missing evidence independently and stays finite" {
    var x = [_]f32{ 0, 0, 1000, -1000 };
    const loss = try binaryGradient(&x, &.{ false, true, false, true });
    try std.testing.expectApproxEqAbs(@as(f64, 2000) + 2 * @log(@as(f64, 2)), loss, 1e-8);
    try std.testing.expectEqualSlices(f32, &.{ 0.5, -0.5, 1, -1 }, &x);
    try std.testing.expectError(error.InvalidSpanLabel, binaryGradient(&x, &.{}));
    x[0] = std.math.nan(f32);
    try std.testing.expectError(error.NonfiniteGradient, binaryGradient(x[0..1], &.{false}));
}

test "Gemmarilla contextual verifier aligns scores with passage winners and preserves abstention" {
    const copy = @import("../pipelines/gemmarilla_span.zig");
    const support = @import("../pipelines/gemmarilla_verifier.zig");
    const a = std.testing.allocator;
    var first = sample(0, 0);
    first.rerank_score = 2;
    var second = sample(1, 1);
    second.document = 1;
    second.answer = "Y";
    second.rerank_score = 3;
    var alternative = second;
    alternative.rank = 2;
    alternative.rerank_score = 1;
    const pool = candidates.Pool{ .top_k = 2, .docs = .{ &.{first}, &.{ second, alternative } } };
    const states = [_]f32{ 99, 99, 1, 2, 3, 4 };
    const batch = try support.prepare(a, 2, &states, pool);
    defer a.free(batch.values);
    const width = 6 + support.extra;
    try std.testing.expectEqual(2 * width, batch.values.len);
    try std.testing.expectEqual(@as(f32, 0.05), batch.values[0]);
    try std.testing.expectEqual(@as(f32, 0.2), batch.values[width + 1]);
    try std.testing.expectEqual(@as(f32, 0.5), batch.values[width + 6 + 19]);
    var set = EvidenceSet{ .hidden = 2 };
    defer set.deinit(a);
    try set.add(a, .{ .question = "Which?", .documents = &.{ "X", "Y" }, .gold = .{ .document = 1, .start = 0, .end = 1 } }, batch);
    try set.add(a, .{ .question = "Missing?", .documents = &.{ "X", "Y" }, .gold = null }, batch);
    try std.testing.expectEqualSlices(bool, &.{ false, true, false, false }, set.labels.items);
    const v = copy.Verifier{ .schema = "antfly.gemmarilla.evidence.v4", .head_sha256 = "head", .weights = @splat(0), .intercept = -1, .threshold = 0, .linear_threshold = 0, .verification_sha256 = "network", .reranker = .{ .top_k = 2, .weights = @splat(0) } };
    try std.testing.expectError(error.InvalidSpanVerifier, copy.verifyPool(v, pool));
    try std.testing.expectError(error.InvalidSpanVerifier, copy.verifyScores(v, pool, &.{1}));
    try std.testing.expectError(error.InvalidSpanVerifier, copy.verifyScores(v, pool, &.{ 1, std.math.nan(f32) }));
    try std.testing.expectEqual(.conflict, (try copy.verifyScores(v, pool, &.{ 1, 1 })).?.check.decision);
    var strict = v;
    strict.threshold = 2;
    try std.testing.expectEqual(.conflict, (try copy.verifyScores(strict, pool, &.{ 1, 3 })).?.check.decision);
    try std.testing.expectEqual(.supported, (try copy.verifyScores(strict, pool, &.{ -1, 3 })).?.check.decision);
    strict.linear_threshold = -2;
    try std.testing.expectEqual(.conflict, (try copy.verifyScores(strict, pool, &.{ -1, 3 })).?.check.decision);
    var matching = first;
    matching.answer = second.answer;
    try std.testing.expectEqual(.supported, (try copy.verifyScores(strict, .{ .top_k = 2, .docs = .{ &.{matching}, &.{second} } }, &.{ -1, 3 })).?.check.decision);
    const uncertain = (try copy.verifyScores(v, pool, &.{ 1, -1 })).?;
    try std.testing.expectEqual(.insufficient, uncertain.check.decision);
    try std.testing.expectEqualStrings("Y", uncertain.answer);
    const sparse = candidates.Pool{ .top_k = 2, .docs = .{ &.{}, &.{second} } };
    const only = try support.prepare(a, 2, &states, sparse);
    defer a.free(only.values);
    try std.testing.expectEqual(width, only.values.len);
    try std.testing.expectEqual(1, only.winners[1].?.document);
    try std.testing.expectEqual(.supported, (try copy.verifyScores(v, sparse, &.{1})).?.check.decision);
    try std.testing.expect((try copy.verifyScores(v, .{ .top_k = 2 }, &.{})) == null);
}

test "Gemmarilla CUDA verifier learns independent support for two fixed passage winners" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    if (!@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var gpu = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(a);
    defer gpu.deinit();
    const cb = gpu.computeBackend();
    var set = EvidenceSet{ .hidden = 2 };
    defer set.deinit(a);
    try std.testing.expectError(error.VerifierNeedsBothClasses, set.fitVerifier(a, arena.allocator(), &cb));
    const width = 6 + @import("../pipelines/gemmarilla_verifier.zig").extra;
    for (0..33) |i| {
        const positive = i % 2 == 0;
        var row: [width]f32 = @splat(0);
        row[0] = if (positive) 2 else -2;
        try set.rows.appendSlice(a, &row);
        try set.labels.append(a, positive);
    }
    const weights = try set.fitVerifier(a, arena.allocator(), &cb);
    const network = try net.Network.init(&cb, weights);
    defer network.deinit();
    var cache = @import("../plan/root.zig").Cache.init(a, .{});
    defer cache.deinit();
    const scores = try network.forward(&cache, a, set.rows.items[0 .. width * 2]);
    defer a.free(scores);
    try std.testing.expect(scores[0] > 0 and scores[1] < 0);
}
