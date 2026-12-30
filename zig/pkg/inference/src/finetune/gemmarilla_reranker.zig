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
    const initial = try t.network.rerank(tmp, &states, pool);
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
    const predicted = try t.network.rerank(tmp, &states, pool);
    const served = try reloaded.rerank(tmp, &states, pool);
    try std.testing.expectEqual(2, served.winner(0).?.rank);
    for (predicted.docs[0], served.docs[0]) |p, s| try std.testing.expectApproxEqAbs(p.rerank_score.?, s.rerank_score.?, 1e-5);
}
