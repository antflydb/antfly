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

pub fn gradient(a: A, cb: *const CB, cfg: gpt.Config, rc: *const CB, prediction: ops.CT, prompt: []const i64, answer: []const i64) !Gradient {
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
    const loss = try b.crossEntropyLoss(logits, try b.tensorConst(targets, Shape.init(.f32, &.{ count, cfg.vocab_size })));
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
