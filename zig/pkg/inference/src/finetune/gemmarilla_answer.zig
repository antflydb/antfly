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
const plans = @import("../plan/root.zig");
const Id = ml.graph.NodeId;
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

fn answerLoss(b: *ml.graph.Builder, logits: Id, targets: Id, count: u32, vocab: u32, indices: ?Id, weight: f32) !Id {
    const ce = try b.crossEntropyLoss(logits, targets);
    const select = indices orelse return ce;
    const flat = try b.reshape(logits, Shape.init(.f32, &.{ @as(i64, count) * vocab, 1 }));
    const pair = try b.reshape(try b.gather(flat, select, Shape.init(.f32, &.{ 2, 1 })), Shape.init(.f32, &.{ 1, 2 }));
    const rank_loss = try b.crossEntropyLoss(pair, try b.tensorConst(&.{ 1, 0 }, Shape.init(.f32, &.{ 1, 2 })));
    return b.add(ce, try b.mul(rank_loss, try b.scalarConst(.f32, weight)));
}

fn pairIndices(answer: []const i64, vocab: u32, other: Rival) ![2]i32 {
    if (other.position >= answer.len or other.token < 0 or other.token >= vocab or other.token == answer[other.position] or !std.math.isFinite(other.weight) or other.weight < 0) return error.InvalidCounterfactualAnswer;
    // Use integer offsets even for long answers whose flattened indices
    // exceed the last consecutively representable F32 integer.
    const first: i64 = @intCast(other.position * vocab);
    return .{ @intCast(first + answer[other.position]), @intCast(first + other.token) };
}

const Prompt = struct {
    a: A,
    cfg: gpt.Config,
    weights: ops.CT,
    ids: []const i64,
    memory: []const f32,
    start: usize,

    pub fn run(self: Prompt, cb: *const CB) !ops.CT {
        const plan = plans.PlanCompute.fromBackend(cb).?;
        const w = try plan.adopt(self.weights);
        defer cb.free(w);
        const text = try gpt.lookupScaledTokenEmbeddings(cb, self.a, self.cfg, w, self.ids, self.ids.len, p.output);
        defer cb.free(text);
        const rows = try cb.fromFloat32Shape(self.memory, &.{ p.slots, p.output });
        defer cb.free(rows);
        return @import("../pipelines/memorilla_generation.zig").spliceRows(cb, self.a, text, rows, self.ids.len, self.start, p.slots, p.output);
    }
};

const Layout = struct { n: u32, count: u32, weight: f32 };

const DecoderPlan = struct {
    layout: Layout,
    input: Id,
    ids: Id,
    head: Id,
    targets: Id,
    indices: ?Id,
    session: training.CompiledTrainSession,

    fn init(a: A, cb: *const CB, cfg: gpt.Config, layout: Layout) !DecoderPlan {
        const n = layout.n;
        const count = layout.count;
        var graph = ml.graph.Graph.init(a);
        defer graph.deinit();
        var b = ml.graph.Builder.init(&graph);
        const input = try b.parameter("__input_embeddings", Shape.init(.f32, &.{ n, p.output }));
        const id_node = try b.parameter("__prompt_ids", Shape.init(.f32, &.{ 1, n }));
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
        const fwd = try gemma.buildForwardGraphWithOptions(&b, cfg, 1, n, .{ .input_ids = id_node, .input_embeddings = try b.reshape(input, Shape.init(.f32, &.{ 1, n, p.output })), .rope_cos = ml.graph.null_node, .rope_sin = ml.graph.null_node }, .{ .layer_output_scales = scales });
        const hidden = try b.reshape(fwd.output_node, Shape.init(.f32, &.{ n, p.output }));
        // Only project positions predicting an answer token.
        const selected = try b.transpose(try b.sliceLastDim(try b.transpose(hidden, &.{ 1, 0 }), n - count, n), &.{ 1, 0 });
        const head = try b.parameter("__head", Shape.init(.f32, &.{ cfg.vocab_size, p.output }));
        var logits = try b.linearNoBias(selected, head, count, p.output, cfg.vocab_size);
        if (cfg.final_logit_softcapping > 0) {
            const cap = try b.scalarConst(.f32, cfg.final_logit_softcapping);
            logits = try b.mul(try b.tanhOp(try b.div(logits, cap)), cap);
        }
        const targets = try b.parameter("__targets", Shape.init(.f32, &.{ count, cfg.vocab_size }));
        const indices = if (layout.weight != 0) try b.parameter("__pair_indices", Shape.init(.i32, &.{2})) else null;
        const loss = try answerLoss(&b, logits, targets, count, cfg.vocab_size, indices, layout.weight);
        try graph.markOutput(loss);
        const session = try training.CompiledTrainSession.init(a, &graph, loss, .{ .trainable_params = &.{"__input_embeddings"} });
        return .{ .layout = layout, .input = input, .ids = id_node, .head = head, .targets = targets, .indices = indices, .session = session };
    }
};

/// Own one compiled graph per active shape. IDs, targets and both competing
/// logits are runtime bindings. Destroy the session before the frozen decoder.
pub const Objective = struct {
    a: A,
    cb: *const CB,
    cfg: gpt.Config,
    prompts: plans.Cache,
    plan: ?DecoderPlan = null,

    pub fn init(a: A, cb: *const CB, cfg: gpt.Config) !Objective {
        if (cb.kind() != .cuda) return error.CudaRequired;
        return .{ .a = a, .cb = cb, .cfg = cfg, .prompts = .init(a, .fromEnv()) };
    }

    pub fn deinit(self: *Objective) void {
        if (self.plan) |*plan| plan.session.deinit();
        self.prompts.deinit();
    }

    pub fn gradient(self: *Objective, rc: *const CB, prediction: ops.CT, prompt: []const i64, answer: []const i64, rival: ?Rival) !Gradient {
        const a = self.a;
        const cb = self.cb;
        const cfg = self.cfg;
        if (cfg.family != .gemma or !cfg.hasPle() or cfg.hidden_size != p.output or cfg.vocab_size != 262144 or cfg.usesMoe() or !cfg.weight_tying or cfg.gemma4_mtp_assistant) return error.UnsupportedGemmarillaDecoder;
        if (prompt.len == 0 or answer.len == 0 or answer.len > 128 or prompt.len > 512 or prompt.len + answer.len > cfg.max_position_embeddings) return error.InvalidTrainingSequence;
        for (prompt) |id| if (id < 0 or id >= cfg.vocab_size) return error.InvalidSoftPromptToken;
        for (answer) |id| if (id < 0 or id >= cfg.vocab_size or id == 258880) return error.InvalidAnswerToken;
        const identities = try reader.promptIdentities(a, prompt);
        defer a.free(identities);
        const start = std.mem.indexOfScalar(i64, prompt, 258880).?;
        const ids = try std.mem.concat(a, i64, &.{ identities, answer[0 .. answer.len - 1] });
        defer a.free(ids);
        const n: u32 = @intCast(ids.len);
        const count: u32 = @intCast(answer.len);
        const layout = Layout{ .n = n, .count = count, .weight = if (rival) |r| r.weight else 0 };
        const indices = if (rival) |r| try pairIndices(answer, cfg.vocab_size, r) else null;
        if (self.plan) |*plan| {
            if (!std.meta.eql(plan.layout, layout)) {
                plan.session.deinit();
                self.plan = null;
            }
        }
        if (self.plan == null) self.plan = try DecoderPlan.init(a, cb, cfg, layout);
        const plan = &self.plan.?;
        const w = try gpt.getEmbeddingWeight(cb, cfg);
        defer cb.free(w);
        const memory = try rc.toFloat32(prediction, a);
        defer a.free(memory);
        if (memory.len != p.slots * p.output) return error.InvalidInputShape;
        const key = plans.key("gemmarilla:answer", &.{ n, start });
        const x = try plans.runDetached(a, cb.*, &self.prompts, key, .hidden, Prompt, Prompt{ .a = a, .cfg = cfg, .weights = w, .ids = ids, .memory = memory, .start = start }) orelse return error.PlanUnsupportedOp;
        defer cb.free(x);
        const id_values = try a.alloc(f32, n);
        defer a.free(id_values);
        for (ids, id_values) |id, *v| v.* = @floatFromInt(id);
        const id_tensor = try cb.fromFloat32Shape(id_values, &.{ 1, @intCast(n) });
        defer cb.free(id_tensor);
        const targets = try a.alloc(f32, answer.len * cfg.vocab_size);
        defer a.free(targets);
        @memset(targets, 0);
        for (answer, 0..) |id, j| targets[j * cfg.vocab_size + @as(usize, @intCast(id))] = 1;
        const labels = try cb.fromFloat32Shape(targets, &.{ @intCast(count), @intCast(cfg.vocab_size) });
        defer cb.free(labels);
        const selection = if (plan.indices != null) (try cb.fromInt32Shape(&indices.?, &.{2})) orelse return error.UnsupportedProgramTransport else null;
        defer if (selection) |v| cb.free(v);
        var inputs: std.AutoHashMapUnmanaged(Id, ops.CT) = .empty;
        defer inputs.deinit(a);
        try inputs.put(a, plan.input, x);
        try inputs.put(a, plan.head, w);
        try inputs.put(a, plan.ids, id_tensor);
        try inputs.put(a, plan.targets, labels);
        if (selection) |v| try inputs.put(a, plan.indices.?, v);

        var result = try plan.session.executeDeviceGradientsStrictCuda(cb, inputs);
        defer result.deinit();
        const dx = result.device_gradients.get("__input_embeddings") orelse return error.MissingInputGradient;
        const slice = try cb.sliceRows2D(a, dx, start, p.slots, p.output);
        defer cb.free(slice);
        const values = try cb.toFloat32(slice, a);
        defer a.free(values);
        if (values.len != memory.len) return error.InvalidInputGradient;
        return .{ .loss = result.loss, .scale = 1, .dy = try rc.fromFloat32Shape(values, &.{ p.slots, p.output }) };
    }
};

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
    const targets = try b.parameter("labels", shape);
    const selection = try b.parameter("indices", Shape.init(.f32, &.{2}));
    const pair = try rivals(&.{ 0, 2 }, &.{ 0, 3 }, 0.5);
    const loss = try answerLoss(&b, logits, targets, 2, 4, selection, pair[0].weight);
    try graph.markOutput(loss);
    var session = try training.CompiledTrainSession.init(a, &graph, loss, .{ .trainable_params = &.{"logits"} });
    defer session.deinit();
    const x = try cb.fromFloat32Shape(&.{ 0, 0, 0, 0, 0, 0, 0, 0 }, &.{ 2, 4 });
    defer cb.free(x);
    var inputs: std.AutoHashMapUnmanaged(Id, ops.CT) = .empty;
    defer inputs.deinit(a);
    try inputs.put(a, logits, x);
    for (pair, 0..) |rival, i| {
        const offsets = try pairIndices(&.{ 0, @intCast(2 + i) }, 4, rival);
        const indices = try cb.fromFloat32Shape(&.{ @floatFromInt(offsets[0]), @floatFromInt(offsets[1]) }, &.{2});
        defer cb.free(indices);
        var values: [8]f32 = @splat(0);
        values[0] = 1;
        values[6 + i] = 1;
        const labels = try cb.fromFloat32Shape(&values, &.{ 2, 4 });
        defer cb.free(labels);
        try inputs.put(a, targets, labels);
        try inputs.put(a, selection, indices);
        var result = try session.execute(&cb, inputs);
        defer result.deinit();
        try std.testing.expectApproxEqAbs(@log(@as(f32, 4)) + 0.5 * @log(@as(f32, 2)), result.loss, 1e-5);
        var expected = [_]f32{ -0.375, 0.125, 0.125, 0.125, 0.125, 0.125, 0.375, 0.375 };
        expected[6 + i] = -0.625;
        for (expected, result.gradients.get("logits").?) |want, actual| try std.testing.expectApproxEqAbs(want, actual, 1e-5);
    }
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
