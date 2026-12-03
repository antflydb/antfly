// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Full-sequence text adapter training. Each visit is rematerialized once on
//! the reverse pass. The residual stack holds immutable versions so restoring
//! the prelude does not discard gradients from either prior-pass block.
const std = @import("std");
const tape = @import("../finetune/sequence_metal_tape.zig");
const metal = @import("../backends/metal_runtime.zig");
const decoder = @import("inkling2_decoder_metal.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const weights = @import("inkling2_attention_weights.zig");
const T = tape.Tape;
pub const V = tape.Value;
const Tensor = tape.Tensor;
const Config = checkpoint.TextConfig;
const Layer = decoder.Layer;
pub const Factors = struct { a: V, b: V, scale: f32 = 1 };
pub const Parameters = struct {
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
fn mix(t: *T, values: []const V, query: *const Tensor, c: Config, rows: u32) !V {
    const depth: u32 = @intCast(values.len);
    const all = try t.concat(rows, values);
    const norm = try rms(t, all, null, c, false);
    const scores = try t.linear(norm, frozen(query), rows * depth, 1 / @sqrt(@as(f32, @floatFromInt(c.hidden_size))));
    return t.weighted(norm, try t.softmax(scores, depth), rows, depth);
}
const Inputs = struct {
    stack: [6]V = undefined,
    bank: [2]V = undefined,
    depth: usize = 0,
    fn current(s: Inputs) V {
        return s.stack[s.depth];
    }
};
fn control(t: *T, s: Inputs, layer: *const Layer, stream: checkpoint.ControllerStream, dest: V, gamma: *const Tensor, c: Config, rows: u32) !V {
    const i = @backingInt(stream);
    const message = try mix(t, &s.bank, &layer.controller_query_rows[i].?, c, rows);
    const ctrl = &layer.controllers[i].?;
    const pair = try t.concat(rows, &.{ try rms(t, dest, null, c, true), try rms(t, message, null, c, true) });
    const rank = try t.rounded(try t.linear(pair, frozen(&ctrl.down), rows, 1));
    const gates = try t.linear(rank, frozen(&ctrl.gates), rows, 1);
    const gain = try t.slice(gates, rows, c.hidden_size, 0);
    const forget = try t.slice(gates, rows, c.hidden_size, c.hidden_size);
    return rms(t, try t.pair(.add, try t.pair(.forget_gate, dest, forget), try t.pair(.tanh_gate, message, gain)), gamma, c, true);
}
fn visit(t: *T, s: Inputs, layer: *const Layer, op: checkpoint.Visit, params: [4]?Factors, c: Config, rows: u32, saved_expert: ?*tape.ExpertState) !V {
    const local = layer.attention.local;
    const looped = op.pass != 0;
    const boundary = op.weight_layer % c.n_layers_per_attn_res_block == 0;
    var src: [3]V = undefined;
    var dest: V = undefined;
    for ([_]checkpoint.ControllerStream{ .attn, .k, .v }, [_]checkpoint.ResidualWeight{ .q_norm, .k_norm, .v_norm }, 0..) |stream, norm, i| {
        if (local and !looped and i != 0) {
            src[i] = src[0];
            continue;
        }
        const gamma = layer.weight(if (local) .q_norm else norm);
        if (op.weight_layer == 0) {
            src[i] = try rms(t, s.current(), gamma, c, true);
            continue;
        }
        if (!local or i == 0) dest = try mix(t, s.stack[0 .. s.depth + 1], &layer.attention_queries[i].?, c, rows);
        src[i] = if (looped) try control(t, s, layer, stream, dest, gamma, c, rows) else try rms(t, dest, gamma, c, true);
    }
    const qraw = try project(t, src[0], layer, .q, params[0], rows);
    const kraw = try project(t, src[1], layer, .k, params[1], rows);
    const vraw = try project(t, src[2], layer, .v, params[2], rows);
    const rraw = try project(t, src[0], layer, .r, null, rows);
    const gate = try project(t, src[0], layer, .gate, null, rows);
    const sink = try project(t, src[0], layer, .sink, null, rows);
    var shape: tape.Shape = .{ .width = c.head_dim, .heads = c.num_attention_heads, .stride = if (local) 0 else c.log_scaling_n_floor, .alpha = c.log_scaling_alpha, .epsilon = c.rms_norm_eps, .clip = c.qk_l2_clip_threshold, .flags = 5 };
    const q = try t.norm(qraw, layer.attention.get(.q_scale), shape);
    shape.width = c.d_rel;
    shape.clip = c.rel_l2_clip_threshold;
    const relative = try project(t, try t.norm(rraw, layer.attention.get(.r_scale), shape), layer, .relative_basis, null, rows * c.num_attention_heads);
    const scale: f32 = if (local) 1 / @sqrt(@as(f32, 5)) else 1.0 / 3.0;
    const kd = if (local) null else try project(t, src[1], layer, .k_dynamic, null, rows);
    const vd = if (local) null else try project(t, src[2], layer, .v_dynamic, null, rows);
    const kc = try t.causalTaps(kraw, layer.attention.get(.k_taps).?, kd, rows, c.num_key_value_heads, scale);
    const vc = try t.causalTaps(vraw, layer.attention.get(.v_taps).?, vd, rows, c.num_key_value_heads, scale);
    const k = try t.norm(kc, null, .{ .width = c.head_dim, .epsilon = c.rms_norm_eps, .clip = c.qk_l2_clip_threshold, .flags = 4 });
    const v = try t.norm(vc, null, .{ .width = c.head_dim, .epsilon = c.rms_norm_eps, .flags = 4 });
    const heads = try t.attention(q, k, v, relative, sink, gate, .{ .rows = rows, .heads = c.num_attention_heads, .groups = c.num_key_value_heads, .width = c.head_dim, .depth = c.rel_extent, .stride = if (local) c.sliding_window_size else 0, .scale = 1 / @sqrt(@as(f32, @floatFromInt(c.head_dim))) });
    const attn = try project(t, heads, layer, .out, params[3], rows);
    const a = try t.causalTaps(attn, layer.weight(.attn_taps), null, rows, 1, 1 / @sqrt(@as(f32, 5)));
    const partial = if (boundary) a else try t.pair(.add, s.current(), a);
    var blocks = s.stack;
    const depth = s.depth + @intFromBool(boundary);
    blocks[depth] = partial;
    const mixed = try mix(t, blocks[0 .. depth + 1], layer.weight(.mlp_query), c, rows);
    const norm = layer.weight(.mlp_norm);
    const x = if (looped) try control(t, s, layer, .mlp, mixed, norm, c, rows) else try rms(t, mixed, norm, c, true);
    const experts = &layer.experts;
    const ffn = try t.routedSaved(x, experts.geometry(c, rows), &experts.router_weight, &experts.router_bias, experts.gate_up.bind(), experts.down.bind(), saved_expert);
    const e = try t.causalTaps(ffn, layer.weight(.mlp_taps), null, rows, 1, 1 / @sqrt(@as(f32, 5)));
    return t.rounded(try t.pair(.add, partial, e));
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
/// Match the serving prefix and teacher-forced decode schedule. Capture decoder
/// residuals before they are recycled so reverse replay begins at the exact
/// forward activation from every visit, including both earlier loop passes.
pub fn prefixRows(prefix: usize) u32 {
    return @intCast(@max(1, @min(decoder.preferredPrefillRows(), prefix)));
}
const Readout = struct { features: *Tensor, logits: *Tensor };
fn pagedReadout(checkpoints: *T, model: *decoder.Decoder, tokens: []const u32, supervised: u32, capture: ?[]Tensor, expert_trace: ?[]tape.ExpertState) !Readout {
    const width = model.text.hidden_size;
    const vocab = model.text.unpadded_vocab_size;
    const prefix = tokens.len - supervised;
    const chunk = prefixRows(prefix);
    var req: decoder.Request = undefined;
    try req.initWithPlan(std.heap.c_allocator, model, try decoder.RequestPlan.initPrefill(model, @intCast(tokens.len), chunk));
    defer req.deinit();
    req.visit_trace = capture;
    req.expert_trace = expert_trace;
    var i: usize = 0;
    while (i < prefix) {
        const n: usize = if (prefix - i >= chunk) chunk else 1;
        req.trace_start = @intCast(i);
        try req.appendTokens(@ptrCast(tokens[i..][0..n]));
        i += n;
    }
    const features = try checkpoints.tensor(.i16, supervised * width);
    for (0..supervised) |j| {
        var row = try features.retainedView(j * width * 2, width * 2, &.{@intCast(width)});
        defer row.deinit();
        req.trace_start = @intCast(prefix + j);
        try req.appendTrainingFeatures(@ptrCast(tokens[prefix + j ..][0..1]), &row);
    }
    const logits = try checkpoints.tensor(.f32, supervised * vocab);
    const rt = model.runtime;
    try metal.beginFrame(rt);
    errdefer metal.cancelFrame(rt) catch {};
    for (0..supervised) |j| {
        var x = try features.retainedView(j * width * 2, width * 2, &.{@intCast(width)});
        defer x.deinit();
        var y = try logits.retainedView(j * vocab * 4, vocab * 4, &.{@intCast(vocab)});
        defer y.deinit();
        if (model.endpoints.adapter) |*f| {
            try f.apply(rt, &x, &model.endpoints.weights[4], &y, 1, 1, 0);
        } else {
            const head: metal.DenseBf16Projection = .{ .rows = 1, .input_width = width, .output_width = vocab };
            try head.encode(rt, &x, &model.endpoints.weights[4], &y);
        }
    }
    try finish(rt);
    return .{ .features = features, .logits = logits };
}
pub fn capturePagedResiduals(model: *decoder.Decoder, tokens: []const u32, supervised: u32, capture: []Tensor, experts: ?[]tape.ExpertState) !void {
    var buffers = T.init(model.runtime, false);
    defer buffers.deinit();
    _ = try pagedReadout(&buffers, model, tokens, supervised, capture, experts);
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
    const authoritative = if (replay_trace == null) try pagedReadout(&checkpoints, model, tokens, supervised, if (training) &snapshots else null, if (training) &experts else null) else null;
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
    var saved: usize = 0;
    var records: [checkpoint.visit_count]struct { before: Inputs, out: V } = undefined;
    if (training) try metal.beginFrame(rt);
    errdefer if (training and metal.hasActiveFrame(rt)) metal.cancelFrame(rt) catch {};
    if (need_residual) for (model.schedule, 0..) |op, i| {
        switch (op.preludeAction(c.loop_config.core_start)) {
            .none => {},
            .save => saved = state.depth,
            .restore => {
                state.bank = .{ state.stack[saved + 1], state.stack[saved + 2] };
                state.depth = saved;
            },
        }
        var t = T.init(rt, false);
        defer t.deinit();
        if (!training) try metal.beginFrame(rt);
        errdefer if (!training) metal.cancelFrame(rt) catch {};
        const y = if (training) blk: {
            const grad = try checkpoints.tensor(.f32, rows * c.hidden_size);
            try checkpoints.zero(grad);
            break :blk V{ .v = &snapshots[i], .g = grad };
        } else blk: {
            const output = try visit(&t, state, &model.layers[op.weight_layer], op, p.attention[op.weight_layer], c, rows, null);
            const value = try save(&checkpoints, output, false);
            try t.copy(false, value.v, &replay_trace.?[i], rows, c.hidden_size, c.hidden_size, 0, false, false);
            break :blk value;
        };
        records[i] = .{ .before = state, .out = y };
        state.depth += @intFromBool(op.weight_layer % c.n_layers_per_attn_res_block == 0);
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
            const all = try rms(&t, try mix(&t, state.stack[0 .. state.depth + 1], &model.endpoints.weights[2], c, rows), &model.endpoints.weights[3], c, true);
            const last = try t.slice(all, 1, supervised * c.hidden_size, (rows - supervised) * c.hidden_size);
            const actual = if (authoritative) |r| V{ .v = try t.cast(r.features, .f32), .g = last.g } else last;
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
        var idx: usize = model.schedule.len;
        while (idx > 0) {
            idx -= 1;
            const op = model.schedule[idx];
            const rec = records[idx];
            var t = T.init(rt, true);
            defer t.deinit();
            try metal.beginFrame(rt);
            errdefer metal.cancelFrame(rt) catch {};
            const out = try visit(&t, rec.before, &model.layers[op.weight_layer], op, p.attention[op.weight_layer], c, rows, &experts[idx]);
            try t.copy(false, rec.out.g.?, out.g.?, 1, out.len(), out.len(), 0, false, false);
            try t.backward();
            try finish(rt);
        }
    }
    return loss;
}
