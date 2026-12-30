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

//! Teacher-forced answer loss. Only input embeddings require derivatives.
//! Gemma's per-layer embedding lookup uses pad IDs at the replaced rows.
const std = @import("std");
const ml = @import("ml");
const gpt = @import("../architectures/gpt.zig");
const gemma = @import("../architectures/gemma_graph.zig");
const training = @import("../graph/training.zig");
const ops = @import("../ops/ops.zig");
const p = @import("../models/gemmarilla_projection.zig");
const reader = @import("../pipelines/gemmarilla.zig");
const Gradient = @import("gemmarilla.zig").Gradient;
const A = std.mem.Allocator;
const CB = ops.ComputeBackend;
const Shape = ml.graph.Shape;

/// The other answer is a valid alternative under teacher forcing only up
/// to the first differing token. Later positions see a different prefix.
pub const Rival = struct {
    position: usize,
    token: i64,
    weight: f32,
};

fn stop(id: i64) bool {
    return id == 1 or id == 50 or id == 106;
}

fn content(ids: []const i64) ![]const i64 {
    if (ids.len == 0 or ids.len > 128) return error.InvalidCounterfactualAnswer;
    const words = if (stop(ids[ids.len - 1])) ids[0 .. ids.len - 1] else ids;
    if (words.len == 0) return error.InvalidCounterfactualAnswer;
    for (words) |id| if (id < 0 or id >= 262144 or stop(id) or id == 258880) return error.InvalidCounterfactualAnswer;
    return words;
}

fn rivals(one: []const i64, two: []const i64, weight: f32) ![2]Rival {
    if (!std.math.isFinite(weight) or weight < 0) return error.InvalidCounterfactualWeight;
    if (std.mem.eql(i64, try content(one), try content(two))) return error.IdenticalCounterfactualAnswers;
    for (0..@min(one.len, two.len)) |i| {
        if (one[i] != two[i]) return .{
            .{ .position = i, .token = two[i], .weight = weight },
            .{ .position = i, .token = one[i], .weight = weight },
        };
    }
    // A strict prefix needs an explicit stop ID to score the shorter answer.
    return error.MissingCounterfactualStop;
}

pub const Member = struct {
    rows: []const f32,
    prompt: []const i64,
    answer: []const i64,
};

pub fn validatePair(a: A, members: [2]Member, weight: f32) ![2]Rival {
    for (members) |m| {
        try @import("gemmarilla.zig").validateRows(.general, m.rows);
        if (m.prompt.len > 512) return error.InvalidTrainingSequence;
        for (m.prompt) |id| if (id < 0 or id >= 262144) return error.InvalidSoftPromptToken;
        const ids = try reader.promptIdentities(a, m.prompt);
        a.free(ids);
    }
    const x = members[0];
    const y = members[1];
    if (x.rows.len < 3 * p.input or !std.mem.eql(f32, x.rows[p.input..], y.rows[p.input..])) return error.CounterfactualDocumentMismatch;
    if (std.mem.eql(f32, x.rows[0..p.input], y.rows[0..p.input]) or std.mem.eql(i64, x.prompt, y.prompt)) return error.IdenticalCounterfactualQuestion;
    return rivals(x.answer, y.answer, weight);
}

fn answerLoss(b: *ml.graph.Builder, logits: ml.graph.NodeId, targets: ml.graph.NodeId, answer: []const i64, vocab: usize, rival: ?Rival) !ml.graph.NodeId {
    const ce = try b.crossEntropyLoss(logits, targets);
    const other = rival orelse return ce;
    if (other.weight == 0) return ce;
    if (other.position >= answer.len or other.token < 0 or other.token >= vocab or other.token == answer[other.position] or !std.math.isFinite(other.weight) or other.weight < 0) return error.InvalidCounterfactualAnswer;
    const flat = try b.reshape(logits, Shape.init(.f32, &.{ 1, @intCast(answer.len * vocab) }));
    const start: i64 = @intCast(other.position * vocab);
    const correct = start + answer[other.position];
    const wrong = start + other.token;
    const pair = try b.concat(try b.sliceLastDim(flat, correct, correct + 1), try b.sliceLastDim(flat, wrong, wrong + 1), 1);
    const rank_loss = try b.crossEntropyLoss(pair, try b.tensorConst(&.{ 1, 0 }, Shape.init(.f32, &.{ 1, 2 })));
    return b.add(ce, try b.mul(rank_loss, try b.scalarConst(.f32, other.weight)));
}

pub fn gradient(a: A, cb: *const CB, cfg: gpt.Config, rc: *const CB, prediction: ops.CT, prompt: []const i64, answer: []const i64, rival: ?Rival) !Gradient {
    if (cfg.family != .gemma or !cfg.hasPle() or cfg.hidden_size != p.output or cfg.vocab_size != 262144 or cfg.usesMoe() or !cfg.weight_tying or cfg.gemma4_mtp_assistant) return error.UnsupportedGemmarillaDecoder;
    if (prompt.len == 0 or answer.len == 0 or answer.len > 128 or prompt.len > 512 or prompt.len + answer.len > cfg.max_position_embeddings) return error.InvalidTrainingSequence;
    for (prompt) |id| if (id < 0 or id >= cfg.vocab_size) return error.InvalidSoftPromptToken;
    for (answer) |id| if (id < 0 or id >= cfg.vocab_size or id == 258880) return error.InvalidAnswerToken;
    const identities = try reader.promptIdentities(a, prompt);
    defer a.free(identities);
    const offset = std.mem.indexOfScalar(i64, prompt, 258880).? * p.output;
    const ids = try std.mem.concat(a, i64, &.{ identities, answer[0 .. answer.len - 1] });
    defer a.free(ids);
    const n: u32 = @intCast(ids.len);
    const count: u32 = @intCast(answer.len);
    const w = try gpt.getEmbeddingWeight(cb, cfg);
    defer cb.free(w);
    const text = try gpt.lookupScaledTokenEmbeddings(cb, a, cfg, w, ids, n, p.output);
    defer cb.free(text);
    const rows = try cb.toFloat32(text, a);
    defer a.free(rows);
    const memory = try rc.toFloat32(prediction, a);
    defer a.free(memory);
    @memcpy(rows[offset..][0..memory.len], memory);

    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const input = try b.parameter("__input_embeddings", Shape.init(.f32, &.{ 1, n, p.output }));
    const id_values = try a.alloc(f32, n);
    defer a.free(id_values);
    for (ids, id_values) |id, *v| v.* = @floatFromInt(id);
    const id_node = try b.tensorConst(id_values, Shape.init(.f32, &.{ 1, n }));
    const scales = try a.alloc(f32, cfg.num_hidden_layers);
    defer a.free(scales);
    for (scales, 0..) |*scale, layer| {
        const value = try gpt.getLayerOutputScaleWeight(cb, cfg, layer) orelse return error.MissingLayerOutputScale;
        defer cb.free(value);
        const host = try cb.toFloat32(value, a);
        defer a.free(host);
        if (host.len != 1 or !std.math.isFinite(host[0])) return error.InvalidLayerOutputScale;
        scale.* = host[0];
    }
    const fwd = try gemma.buildForwardGraphWithOptions(&b, cfg, 1, n, .{ .input_ids = id_node, .input_embeddings = input, .rope_cos = ml.graph.null_node, .rope_sin = ml.graph.null_node }, .{ .layer_output_scales = scales });
    const hidden = try b.reshape(fwd.output_node, Shape.init(.f32, &.{ n, p.output }));
    // Only project positions predicting an answer token.
    const selected = try b.transpose(try b.sliceLastDim(try b.transpose(hidden, &.{ 1, 0 }), n - count, n), &.{ 1, 0 });
    const head = try b.parameter("__head", Shape.init(.f32, &.{ cfg.vocab_size, p.output }));
    var logits = try b.linearNoBias(selected, head, count, p.output, cfg.vocab_size);
    if (cfg.final_logit_softcapping > 0) {
        const cap = try b.scalarConst(.f32, cfg.final_logit_softcapping);
        logits = try b.mul(try b.tanhOp(try b.div(logits, cap)), cap);
    }
    const targets = try a.alloc(f32, answer.len * cfg.vocab_size);
    defer a.free(targets);
    @memset(targets, 0);
    for (answer, 0..) |id, j| targets[j * cfg.vocab_size + @as(usize, @intCast(id))] = 1;
    const loss = try answerLoss(&b, logits, try b.tensorConst(targets, Shape.init(.f32, &.{ count, cfg.vocab_size })), answer, cfg.vocab_size, rival);
    try graph.markOutput(loss);
    const x = try cb.fromFloat32Shape(rows, &.{ 1, @intCast(n), p.output });
    defer cb.free(x);
    var inputs: std.AutoHashMapUnmanaged(ml.graph.NodeId, ops.CT) = .empty;
    defer inputs.deinit(a);
    try inputs.put(a, input, x);
    try inputs.put(a, head, w);
    var result = try training.trainStep(a, &graph, loss, cb, inputs, .{ .trainable_params = &.{"__input_embeddings"} });
    defer result.deinit();
    const dx = result.gradients.get("__input_embeddings") orelse return error.MissingInputGradient;
    if (dx.len != rows.len) return error.InvalidInputGradient;
    return .{ .loss = result.loss, .scale = 1, .dy = try rc.fromFloat32Shape(dx[offset..][0..memory.len], &.{ p.slots, p.output }) };
}

test "Gemmarilla counterfactual answers diverge after a shared prefix and respect stop tokens" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const pair = try rivals(&.{ 8, 9, 106 }, &.{ 8, 10, 106 }, 1);
    try std.testing.expectEqual(1, pair[0].position);
    try std.testing.expectEqual(10, pair[0].token);
    try std.testing.expectEqual(9, pair[1].token);
    const prefix = try rivals(&.{ 8, 106 }, &.{ 8, 9, 106 }, 1);
    try std.testing.expectEqual(106, prefix[1].token);
    try std.testing.expectError(error.MissingCounterfactualStop, rivals(&.{8}, &.{ 8, 9 }, 1));
    try std.testing.expectError(error.IdenticalCounterfactualAnswers, rivals(&.{ 8, 106 }, &.{ 8, 1 }, 1));
    try std.testing.expectError(error.InvalidCounterfactualAnswer, rivals(&.{ 8, 106, 9 }, &.{10}, 1));
    try std.testing.expectError(error.InvalidCounterfactualAnswer, rivals(&.{ 8, 262144 }, &.{10}, 1));
    try std.testing.expectError(error.InvalidCounterfactualWeight, rivals(&.{8}, &.{10}, std.math.nan(f32)));
}

test "Gemmarilla counterfactual gradient adds a binary preference only at the first differing token" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    const native = @import("../ops/native_compute.zig");
    var store = native.WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    var compute = native.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const shape = Shape.init(.f32, &.{ 2, 4 });
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const logits = try b.parameter("logits", shape);
    const targets = try b.tensorConst(&.{ 1, 0, 0, 0, 0, 0, 1, 0 }, shape);
    const pair = try rivals(&.{ 0, 2 }, &.{ 0, 3 }, 0.5);
    const loss = try answerLoss(&b, logits, targets, &.{ 0, 2 }, 4, pair[0]);
    try graph.markOutput(loss);
    const x = try cb.fromFloat32Shape(&.{ 0, 0, 0, 0, 0, 0, 0, 0 }, &.{ 2, 4 });
    defer cb.free(x);
    var inputs: std.AutoHashMapUnmanaged(ml.graph.NodeId, ops.CT) = .empty;
    defer inputs.deinit(a);
    try inputs.put(a, logits, x);
    var result = try training.trainStep(a, &graph, loss, &cb, inputs, .{ .trainable_params = &.{"logits"} });
    defer result.deinit();
    try std.testing.expectApproxEqAbs(@log(@as(f32, 4)) + 0.5 * @log(@as(f32, 2)), result.loss, 1e-5);
    const expected = [_]f32{ -0.375, 0.125, 0.125, 0.125, 0.125, 0.125, -0.625, 0.375 };
    for (expected, result.gradients.get("logits").?) |want, actual| try std.testing.expectApproxEqAbs(want, actual, 1e-5);
}

test "Gemmarilla counterfactual pair requires the same ordered passages and two questions" {
    try @import("../architectures/built.zig").skipUnless(.gpt);
    const a = std.testing.allocator;
    const markers: [16]i64 = @splat(258880);
    const one = markers ++ [_]i64{7};
    const two = markers ++ [_]i64{8};
    const x: [3 * p.input]f32 = @splat(1);
    var y = x;
    var members = [2]Member{ .{ .rows = &x, .prompt = &one, .answer = &.{ 9, 106 } }, .{ .rows = &y, .prompt = &two, .answer = &.{ 10, 106 } } };
    try std.testing.expectError(error.IdenticalCounterfactualQuestion, validatePair(a, members, 1));
    y[0] = 2;
    const pair = try validatePair(a, members, 0);
    try std.testing.expectEqual(10, pair[0].token);
    members[1].prompt = &one;
    try std.testing.expectError(error.IdenticalCounterfactualQuestion, validatePair(a, members, 1));
    members[1].prompt = &two;
    y[p.input] = 3;
    try std.testing.expectError(error.CounterfactualDocumentMismatch, validatePair(a, members, 1));
}
