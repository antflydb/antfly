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

//! Full-sequence text adapter training. Each visit is rematerialized once on
//! the reverse pass. The residual stack holds immutable versions so restoring
//! the prelude does not discard gradients from either prior-pass block.
const std = @import("std");
const tape = @import("../finetune/sequence_metal_tape.zig");
const metal = @import("../backends/metal_runtime.zig");
const decoder = @import("inkling2_decoder_metal.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const weights = @import("inkling2_attention_weights.zig");
const ir = @import("ml").graph.training.regions;
pub const Forward = ir.Program(ir.Visit);
const T = tape.Tape;
pub const V = tape.Value;
const Tensor = tape.Tensor;
const Config = checkpoint.TextConfig;
const Layer = decoder.Layer;
pub const Factors = struct { a: V, b: V, scale: f32 = 1 };
pub const Parameters = struct {
    program: *const Forward,
    attention: [checkpoint.layer_count][4]?Factors = @splat(@splat(null)),
    head: ?Factors = null,
};
fn frozen(v: *const Tensor) V {
    return .{ .v = v };
}

fn adapt(t: *T, x: V, w: *const Tensor, p: ?Factors, rows: u32, rounded: bool) !V {
    var out = try t.linearWithOrder(x, frozen(w), rows, 1, rounded);
    if (p) |factors| out = try t.pair(.add, if (rounded) try t.rounded(out) else out, try t.linear(try t.linear(x, factors.a, rows, 1), factors.b, rows, factors.scale));
    return if (rounded) t.rounded(out) else out;
}
fn project(t: *T, x: V, layer: *const Layer, kind: weights.Weight, p: ?Factors, rows: u32) !V {
    return adapt(t, x, layer.attention.get(kind) orelse return error.MissingWeight, p, rows, true);
}
fn rms(t: *T, x: V, gamma: ?*const Tensor, c: Config, round: bool) !V {
    return t.norm(x, gamma, .{ .width = c.hidden_size, .epsilon = c.rms_norm_eps, .flags = (if (gamma != null) @as(u32, 2) else 0) | (if (round) @as(u32, 4) else 0) });
}
const MixSources = struct {
    normalized: V,
    depth: u32,
    reads: T.BankGradients,

    fn init(t: *T, values: []const V, c: Config, rows: u32, queries: u32) !MixSources {
        const stacked = try t.concat(rows, values);
        const normalized = try rms(t, stacked, null, c, false);
        return .{ .normalized = normalized, .reads = try t.bankGradients(normalized, rows, @intCast(values.len), queries, 1 / @sqrt(@as(f32, @floatFromInt(c.hidden_size)))), .depth = @intCast(values.len) };
    }

    fn read(s: MixSources, t: *T, index: usize, query: *const Tensor, c: Config, rows: u32) !V {
        const scale = 1 / @sqrt(@as(f32, @floatFromInt(c.hidden_size)));
        const many = s.reads.queries != null;
        var scores = try t.linear(if (many) frozen(s.normalized.v) else s.normalized, frozen(query), rows * s.depth, scale);
        if (s.reads.queries) |keys| {
            try t.copy(false, query, keys, 1, c.hidden_size, @intCast(keys.elemCount()), @as(u32, @intCast(index)) * c.hidden_size, false, false);
            scores.g = s.reads.scores[index];
        }
        return t.weighted(s.reads.values[index], try t.softmax(scores, s.depth), rows, s.depth);
    }
};
fn mix(t: *T, values: []const V, query: *const Tensor, c: Config, rows: u32) !V {
    return (try MixSources.init(t, values, c, rows, 1)).read(t, 0, query, c, rows);
}
const Inputs = struct {
    stack: [6]V = undefined,
    bank: [2]V = undefined,
    depth: usize = 0,
    fn current(s: Inputs) V {
        return s.stack[s.depth];
    }
};
fn control(t: *T, sources: MixSources, layer: *const Layer, stream: checkpoint.ControllerStream, dest: V, gamma: *const Tensor, c: Config, rows: u32) !V {
    const i = @backingInt(stream);
    const message = try sources.read(t, i, &layer.controller_query_rows[i].?, c, rows);
    const ctrl = &layer.controllers[i].?;
    const pair = try t.concat(rows, &.{ try rms(t, dest, null, c, true), try rms(t, message, null, c, true) });
    const rank = try t.rounded(try t.linearWithOrder(pair, frozen(&ctrl.down), rows, 1, true));
    const gates = try t.controllerGates(rank, &ctrl.gates, rows, c.hidden_size);
    const gain = gates[0];
    const forget = gates[1];
    const mixed = try t.pair(.add, try t.pair(.forget_gate, dest, forget), try t.pair(.tanh_gate, message, gain));
    return rms(t, mixed, gamma, c, true);
}
const Attention = struct { output: V, messages: ?MixSources };
fn stackAttention(t: *T, s: Inputs, layer: *const Layer, op: checkpoint.Visit, params: [4]?Factors, c: Config, rows: u32) !Attention {
    const local = layer.attention.local;
    const looped = op.pass != 0;
    // Each bank is normalized once for all its queries. In reverse, their
    // FP32 contributions meet before the gradient crosses the BF16 bank.
    const attention_sources = if (op.weight_layer != 0) try MixSources.init(t, s.stack[0 .. s.depth + 1], c, rows, if (local) 1 else 3) else null;
    const message_sources = if (looped) try MixSources.init(t, &s.bank, c, rows, 4) else null;
    var src: [3]V = undefined;
    var dest: V = undefined;
    var common_norm: V = undefined;
    const separate_local_casts = local and !looped and op.weight_layer >= c.loop_config.core_start and op.weight_layer < c.loop_config.core_end;
    for ([_]checkpoint.ControllerStream{ .attn, .k, .v }, [_]checkpoint.ResidualWeight{ .q_norm, .k_norm, .v_norm }, 0..) |stream, norm, i| {
        if (local and !looped and i != 0) {
            src[i] = if (separate_local_casts) try t.rounded(common_norm) else src[0];
            continue;
        }
        const gamma = layer.weight(if (local) .q_norm else norm);
        if (op.weight_layer == 0) {
            src[i] = try rms(t, s.current(), gamma, c, true);
            continue;
        }
        if (!local or i == 0) dest = try attention_sources.?.read(t, i, &layer.attention_queries[i].?, c, rows);
        src[i] = if (looped) try control(t, message_sources.?, layer, stream, dest, gamma, c, rows) else if (separate_local_casts) blk: {
            common_norm = try rms(t, dest, gamma, c, false);
            break :blk try t.rounded(common_norm);
        } else try rms(t, dest, gamma, c, true);
    }
    // Match the forward dependency order so shared BF16 input gradients
    // accumulate gate, sink, relative, value, key and query contributions in reverse.
    const qraw = try project(t, src[0], layer, .q, params[0], rows);
    var shape: tape.Shape = .{ .width = c.head_dim, .heads = c.num_attention_heads, .stride = if (local) 0 else c.log_scaling_n_floor, .alpha = c.log_scaling_alpha, .epsilon = c.rms_norm_eps, .clip = c.qk_l2_clip_threshold, .flags = 5 | 16 };
    const q = try t.norm(qraw, layer.attention.get(.q_scale), shape);
    const divisor: f32 = if (local) @sqrt(@as(f32, 5)) else 3.0;
    const kv_norm_flags: u32 = 16 | (if (local and rows > 1 and rows <= 128) @as(u32, 12) else 4);
    const kraw = try project(t, src[1], layer, .k, params[1], rows);
    const kd = if (local) null else try project(t, src[1], layer, .k_dynamic, null, rows);
    const kc = try t.causalTaps(kraw, layer.attention.get(.k_taps).?, kd, rows, c.num_key_value_heads, divisor);
    const k = try t.norm(kc, null, .{ .width = c.head_dim, .epsilon = c.rms_norm_eps, .clip = c.qk_l2_clip_threshold, .flags = kv_norm_flags });
    const vraw = try project(t, src[2], layer, .v, params[2], rows);
    const vd = if (local) null else try project(t, src[2], layer, .v_dynamic, null, rows);
    const vc = try t.causalTaps(vraw, layer.attention.get(.v_taps).?, vd, rows, c.num_key_value_heads, divisor);
    const v = try t.norm(vc, null, .{ .width = c.head_dim, .epsilon = c.rms_norm_eps, .flags = kv_norm_flags });
    const rraw = try project(t, src[0], layer, .r, null, rows);
    shape.width = c.d_rel;
    shape.flags = 5;
    shape.clip = c.rel_l2_clip_threshold;
    const relative = try project(t, try t.norm(rraw, layer.attention.get(.r_scale), shape), layer, .relative_basis, null, rows * c.num_attention_heads);
    const sink = try project(t, src[0], layer, .sink, null, rows);
    const gate = try project(t, src[0], layer, .gate, null, rows);
    const heads = try t.attention(q, k, v, relative, sink, gate, .{ .rows = rows, .heads = c.num_attention_heads, .groups = c.num_key_value_heads, .width = c.head_dim, .depth = c.rel_extent, .stride = if (local) c.sliding_window_size else 0, .scale = 1 / @sqrt(@as(f32, @floatFromInt(c.head_dim))) });
    const attn = try project(t, heads, layer, .out, params[3], rows);
    return .{ .output = attn, .messages = message_sources };
}

// The same optimized program drives the original visit and rematerialization.
// Metal records the lowered primitives on the tape to preserve BF16 cast order.
fn visit(program: *const Forward, t: *T, s: Inputs, layer: *const Layer, op: checkpoint.Visit, params: [4]?Factors, c: Config, rows: u32, saved_expert: ?*tape.ExpertState) !V {
    var attention: Attention = undefined;
    var partial: V = undefined;
    var x: V = undefined;
    var ffn: V = undefined;
    for (program.steps()) |step| switch (step.op) {
        .stack_attention => attention = try stackAttention(t, s, layer, op, params, c, rows),
        .stack_mixer => {
            const boundary = op.weight_layer % c.n_layers_per_attn_res_block == 0;
            const a = try t.causalTaps(attention.output, layer.weight(.attn_taps), null, rows, 1, @sqrt(@as(f32, 5)));
            partial = if (boundary) a else try t.pair(.add, s.current(), a);
            var blocks = s.stack;
            const depth = s.depth + @intFromBool(boundary);
            blocks[depth] = partial;
            const mixed = try mix(t, blocks[0 .. depth + 1], layer.weight(.mlp_query), c, rows);
            const norm = layer.weight(.mlp_norm);
            x = if (attention.messages) |messages| try control(t, messages, layer, .mlp, mixed, norm, c, rows) else try rms(t, mixed, norm, c, true);
        },
        .routed_experts => {
            const experts = &layer.experts;
            ffn = try t.routedSaved(x, experts.geometry(c, rows), &experts.router_weight, &experts.router_bias, experts.gate_up.bind(), experts.down.bind(), saved_expert);
        },
        .stencil_residual => {
            const e = try t.causalTaps(ffn, layer.weight(.mlp_taps), null, rows, 1, @sqrt(@as(f32, 5)));
            return t.rounded(try t.pair(.add, partial, e));
        },
        else => unreachable,
    };
    unreachable;
}
fn finish(rt: *tape.Runtime) !void {
    try metal.submitFrame(rt);
    try metal.waitFrame(rt);
}
fn save(t: *T, x: V, grad: bool) !V {
    const v = try t.tensor(.f32, x.len());
    try t.copy(false, x.v, v, 1, x.len(), x.len(), 0, false, false);
    const g = if (grad) try t.tensor(.f32, x.len()) else null;
    if (g) |out| try t.zero(out);
    return .{ .v = v, .g = g };
}
pub fn prefixRows(prefix: usize) u32 {
    return @intCast(@max(1, @min(decoder.preferredPrefillRows(), prefix)));
}
const Readout = struct { features: *Tensor, logits: *Tensor };
/// Evaluate causal input rows together during teacher forcing. Save each
/// visit before the request recycles the residual for the next layer.
fn sequenceReadout(checkpoints: *T, model: *decoder.Decoder, tokens: []const u32, supervised: u32, capture: ?[]Tensor, expert_trace: ?[]tape.ExpertState) !Readout {
    const width = model.text.hidden_size;
    const vocab = model.text.unpadded_vocab_size;
    const prefix = tokens.len - supervised;
    const chunk = prefixRows(tokens.len);
    const plan = try decoder.RequestPlan.initPrefill(model, @intCast(tokens.len), chunk);
    var req: decoder.Request = undefined;
    try req.initWithPlan(std.heap.c_allocator, model, try plan.withPrefillTail(model, @intCast(tokens.len % chunk)));
    defer req.deinit();
    req.teacher_forced = true;
    req.visit_trace = capture;
    req.expert_trace = expert_trace;
    const features = try checkpoints.tensor(.i16, supervised * width);
    const staging = try checkpoints.tensor(.i16, chunk * width);
    var i: usize = 0;
    while (i < tokens.len) {
        const n = @min(tokens.len - i, chunk);
        req.trace_start = @intCast(i);
        const batch: []const i32 = @ptrCast(tokens[i..][0..n]);
        if (i + n <= prefix) {
            try req.appendTokens(batch);
        } else {
            var all = try staging.retainedView(0, n * width * 2, &.{@intCast(n * width)});
            defer all.deinit();
            try req.appendTrainingFeatures(batch, &all);
            const first = @max(prefix, i);
            const elements: i32 = @intCast((i + n - first) * width);
            const bytes = @as(usize, @intCast(elements)) * 2;
            var source = try all.retainedView((first - i) * width * 2, bytes, &.{elements});
            defer source.deinit();
            var destination = try features.retainedView((first - prefix) * width * 2, bytes, &.{elements});
            defer destination.deinit();
            try source.copyInto(&destination);
        }
        i += n;
    }
    const logits = try checkpoints.tensor(.f32, supervised * vocab);
    const rt = model.runtime;
    try metal.beginFrame(rt);
    errdefer metal.cancelFrame(rt) catch {};
    if (model.endpoints.adapter) |*f| {
        try checkpoints.applyAdapter(features, &model.endpoints.weights[4], &f.a, &f.b, logits, supervised, supervised, f.scale, 0, true, null);
    } else {
        const head: metal.DenseBf16Projection = .{ .rows = supervised, .input_width = width, .output_width = vocab, .ordered_dot = true };
        try head.encode(rt, features, &model.endpoints.weights[4], logits);
    }
    try finish(rt);
    return .{ .features = features, .logits = logits };
}
pub fn captureSequenceResiduals(model: *decoder.Decoder, tokens: []const u32, supervised: u32, capture: []Tensor, experts: ?[]tape.ExpertState) !void {
    var buffers = T.init(model.runtime, false);
    defer buffers.deinit();
    _ = try sequenceReadout(&buffers, model, tokens, supervised, capture, experts);
}
pub fn run(model: *decoder.Decoder, p: *const Parameters, tokens: []const u32, targets: []const u32, training: bool, per_token: ?[]f32, replay_trace: ?[]Tensor) !f64 {
    if (per_token) |out| if (out.len != targets.len) return error.InvalidShape;
    const rt = model.runtime;
    const c = model.text;
    const rows = std.math.cast(u32, tokens.len) orelse return error.InvalidShape;
    const supervised = std.math.cast(u32, targets.len) orelse return error.InvalidShape;
    if (supervised == 0 or supervised > rows or rows > c.model_max_length) return error.InvalidTrainingLength;
    // All tensor lengths use the runtime's signed 32-bit extent.
    if (@as(u64, rows) * (rows + @as(u64, 1)) * c.num_attention_heads > std.math.maxInt(i32) or
        @as(u64, rows) * c.num_experts_per_tok * @max(c.hidden_size, 2 * c.intermediate_size) > std.math.maxInt(i32) or
        @as(u64, supervised) * c.unpadded_vocab_size > std.math.maxInt(i32)) return error.InvalidTrainingLength;
    var checkpoints = T.init(rt, training);
    defer checkpoints.deinit();
    var snapshots: [checkpoint.visit_count]Tensor = undefined;
    var allocated: usize = 0;
    defer for (snapshots[0..allocated]) |*tensor| tensor.deinit();
    if (training) for (&snapshots) |*tensor| {
        tensor.* = try Tensor.deviceAllocateTyped(std.heap.c_allocator, rt, .f32, .private, &.{@intCast(rows * c.hidden_size)});
        allocated += 1;
    };
    // Expert selection is discontinuous. The reverse pass must use the inputs,
    // expert IDs and normalized weights that the deployed forward actually used.
    var experts: [checkpoint.visit_count]tape.ExpertState = undefined;
    var expert_count: usize = 0;
    defer for (experts[0..expert_count]) |*state| {
        state.input.deinit();
        state.ids.deinit();
        state.weights.deinit();
    };
    if (training) for (&experts) |*state| {
        state.input = try Tensor.deviceAllocateTyped(std.heap.c_allocator, rt, .i16, .private, &.{@intCast(rows * c.hidden_size)});
        errdefer state.input.deinit();
        state.ids = try Tensor.deviceAllocateTyped(std.heap.c_allocator, rt, .i32, .shared, &.{@intCast(rows * c.num_experts_per_tok)});
        errdefer state.ids.deinit();
        state.weights = try Tensor.deviceAllocateTyped(std.heap.c_allocator, rt, .f32, .private, &.{@intCast(rows * c.num_experts_per_tok)});
        expert_count += 1;
    };
    const authoritative = if (replay_trace == null) try sequenceReadout(&checkpoints, model, tokens, supervised, if (training) &snapshots else null, if (training) &experts else null) else null;
    const need_residual = training or replay_trace != null;
    var state: Inputs = .{};
    if (need_residual) {
        try metal.beginFrame(rt);
        errdefer metal.cancelFrame(rt) catch {};
        const input = try checkpoints.tensor(.i16, rows * c.hidden_size);
        try model.endpoints.embedRows(rt, @ptrCast(tokens), input);
        state.stack[0] = frozen(try checkpoints.cast(input, .f32));
        try finish(rt);
    }
    const plan = try checkpoint.trainingPlan(&model.schedule, c);
    var prelude: Inputs = undefined;
    var records: [checkpoint.visit_count]struct {
        before: Inputs,
        out: V,
        published: ?[6]V,
    } = undefined;
    if (training) try metal.beginFrame(rt);
    errdefer if (training and metal.hasActiveFrame(rt)) metal.cancelFrame(rt) catch {};
    if (need_residual) for (model.schedule, 0..) |op, i| {
        const step = plan.steps[i];
        switch (step.action) {
            .none => {},
            .save => prelude = state,
            .restore => {
                const messages = [2]V{ state.stack[step.bank_slot], state.current() };
                state = prelude;
                state.bank = messages;
            },
        }
        var t = T.init(rt, false);
        defer t.deinit();
        if (!training) try metal.beginFrame(rt);
        errdefer if (!training) metal.cancelFrame(rt) catch {};
        const y = if (training) blk: {
            const grad = try checkpoints.tensor(.f32, rows * c.hidden_size);
            try checkpoints.zero(grad);
            break :blk V{ .v = &snapshots[i], .g = grad, .bf16 = true };
        } else blk: {
            const output = try visit(p.program, &t, state, &model.layers[op.weight_layer], op, p.attention[op.weight_layer], c, rows, null);
            const value = try save(&checkpoints, output, false);
            try t.copy(false, value.v, &replay_trace.?[i], rows, c.hidden_size, c.hidden_size, 0, false, false);
            break :blk value;
        };
        records[i] = .{ .before = state, .out = y, .published = null };
        if (step.publishes()) {
            if (training) {
                // The outer block concatenation is one BF16 autograd node.
                // All later reads of this version accumulate before it splits
                // its cotangent between the previous bank and this hidden state.
                for (state.stack[0 .. state.depth + 1]) |*block| {
                    if (block.g == null) continue;
                    block.g = try checkpoints.tensor(.f32, block.len());
                    try checkpoints.zero(block.g.?);
                }
                records[i].published = state.stack;
            }
            state.depth += 1;
        }
        state.stack[state.depth] = y;
        if (!training) try finish(rt);
    };
    if (training) try finish(rt);
    const loss = blk: {
        var t = T.init(rt, training);
        defer t.deinit();
        try metal.beginFrame(rt);
        errdefer metal.cancelFrame(rt) catch {};
        const logits: V = if (need_residual) head: {
            const mixed = try mix(&t, state.stack[0 .. state.depth + 1], &model.endpoints.weights[2], c, rows);
            const all = try rms(&t, mixed, &model.endpoints.weights[3], c, true);
            const last = try t.slice(all, 1, supervised * c.hidden_size, (rows - supervised) * c.hidden_size);
            const actual = if (authoritative) |r| V{ .v = try t.cast(r.features, .f32), .g = last.g, .bf16 = true } else last;
            const approx = try adapt(&t, actual, &model.endpoints.weights[4], p.head, supervised, false);
            break :head .{ .v = if (authoritative) |r| r.logits else approx.v, .g = approx.g };
        } else frozen(authoritative.?.logits);
        const labels = try Tensor.deviceAllocateTyped(std.heap.c_allocator, rt, .i32, .shared, &.{@intCast(supervised)});
        var target = labels;
        defer target.deinit();
        try target.uploadBytes(std.mem.sliceAsBytes(targets));
        const losses = try t.tensor(.f32, supervised);
        const dy = logits.g orelse try t.tensor(.f32, logits.len());
        try metal.softcappedSparseNllVjp(rt, supervised, c.unpadded_vocab_size, c.final_logit_softcapping, logits.v, &target, dy, losses);
        if (training) try t.backward();
        try finish(rt);
        const host = try std.heap.c_allocator.alloc(f32, supervised);
        defer std.heap.c_allocator.free(host);
        try losses.downloadF32Into(host);
        if (per_token) |out| @memcpy(out, host);
        var sum: f64 = 0;
        for (host) |v| sum += v;
        if (!std.math.isFinite(sum)) return error.NonFiniteTrainingLoss;
        break :blk sum / @as(f64, @floatFromInt(supervised));
    };
    if (training) {
        // The Metal tape always adds into zero-initialized gradient
        // slots, including the first reverse visit to a tied layer.
        var adjoint = checkpoint.Visit.Adjoint{ .pending = &model.schedule };
        while (try adjoint.next()) |instruction| {
            const idx = instruction.ordinal;
            const op = instruction.visit;
            const rec = records[idx];
            var t = T.init(rt, true);
            defer t.deinit();
            try metal.beginFrame(rt);
            errdefer metal.cancelFrame(rt) catch {};
            if (rec.published) |published| {
                for (rec.before.stack[0 .. rec.before.depth + 1], published[0 .. rec.before.depth + 1]) |parent, child| {
                    if (parent.g) |gradient| try t.accumulateBf16(child.g.?, gradient, parent.len());
                }
            }
            const out = try visit(p.program, &t, rec.before, &model.layers[op.weight_layer], op, p.attention[op.weight_layer], c, rows, &experts[idx]);
            try t.copy(false, rec.out.g.?, out.g.?, 1, out.len(), out.len(), 0, false, false);
            try t.backward();
            try finish(rt);
        }
    }
    return loss;
}
