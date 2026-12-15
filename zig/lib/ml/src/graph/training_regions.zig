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

//! Post-autodiff regions. Parameters name immutable bindings (including
//! geometry, packing and precision policy) for one execution. A tuple
//! produced by a fused kernel is a single logical value, with all fields
//! live through its last consumer. Only the device lowering owns storage.
const std = @import("std");
const Graph = @import("graph.zig").Graph;
const Builder = @import("builder.zig").Builder;
const node = @import("node.zig");
const Shape = @import("shape.zig").Shape;
const memory = @import("passes/memory.zig");
const Pipeline = @import("passes/pipeline.zig").Pipeline;
const Allocator = std.mem.Allocator;

pub const Op = enum {
    expand_block_scaled,
    project_bf16,
    project_input_vjp,
    softcap_gate,
    softcap_gate_vjp,
    relative_query_vjp,
    relative_kv_vjp,
    rotary_heads,
    rotary_heads_vjp,
    attention_scores,
    scaled_softmax,
    scaled_softmax_vjp,
    attention_dv,
    attention_dp,
    attention_dq,
    attention_dk,
    depthwise_l2,
    delta_gates,
    delta_scan,
    gated_rms,
    gated_rms_vjp,
    delta_scan_vjp,
    delta_gates_vjp,
    depthwise_l2_vjp,
    rms,
    rms_vjp,
    mixer,
    mixer_vjp,
    residual,
    linear,
    linear_input_vjp,
    silu_product,
    silu_product_vjp,
    gate_input_vjp,
    up_input_vjp,
    affine_norm,
    affine_norm_vjp,
    dense,
    dense_vjp,
    activation,
    activation_vjp,
    packed_attention,
    packed_attention_vjp,

    frozen_projection,
    vocabulary_loss_vjp,
    frozen_projection_vjp,
    linear_weight_vjp,
    accumulate,

    adapter_projection,
    normalized_heads,
    masked_attention,
    post_norm_add,
    gelu_product,
    conditioned_residual,
    layer_scale,
    layer_scale_vjp,
    conditioned_residual_vjp,
    post_norm_add_vjp,
    adapter_projection_vjp,
    masked_attention_vjp,
    normalized_heads_vjp,
    rounded_sum,
    pre_norm_add_vjp,
    adapter_down_vjp,
    gelu_product_vjp,

    stack_attention,
    stack_mixer,
    routed_experts,
    stencil_residual,
    stencil_residual_vjp,
    routed_experts_vjp,
    stack_mixer_vjp,
    stencil_vjp,
    stack_attention_vjp,
    stack_sources_vjp,
    controller_bank_vjp,

    fn arity(op: Op) u8 {
        return switch (op) {
            .expand_block_scaled => 1,
            .affine_norm_vjp,
            .dense_vjp,
            .activation_vjp,
            .packed_attention_vjp,
            .rms_vjp,
            .mixer_vjp,
            .silu_product_vjp,
            .softcap_gate_vjp,
            .scaled_softmax_vjp,
            .delta_gates,
            .gated_rms,
            .stack_mixer,
            .stencil_residual_vjp,
            .routed_experts_vjp,
            .stack_attention_vjp,
            .controller_bank_vjp,
            .post_norm_add,
            .conditioned_residual,
            .post_norm_add_vjp,
            .adapter_projection_vjp,
            => 3,
            .delta_scan_vjp,
            .gated_rms_vjp,
            .delta_gates_vjp,
            .depthwise_l2_vjp,
            .stencil_residual,
            .stack_mixer_vjp,
            .stack_sources_vjp,
            .normalized_heads,
            .conditioned_residual_vjp,
            .normalized_heads_vjp,
            .pre_norm_add_vjp,
            .adapter_down_vjp,
            .vocabulary_loss_vjp,
            => 4,
            else => 2,
        };
    }
};

/// Append to an ordinary ML graph. The caller binds each immutable
/// descriptor (including the selected expert) as a separate parameter.
pub fn append(g: *Graph, op: Op, args: []const node.NodeId, shape: Shape) !node.NodeId {
    if (args.len != op.arity()) return error.InvalidTrainingArity;
    var inst = node.Node{ .op = .{ .fused_training = op }, .output_shape = shape, .num_inputs = op.arity() };
    for (args, 0..) |src, i| {
        if (src >= g.nodeCount()) return error.UnboundTrainingInput;
        inst.inputs[i] = src;
    }
    return g.addNode(inst);
}

/// Lower optimized nodes to named registers. The original graph and all
/// optimizer allocations can be released before any device work starts.
pub fn Program(comptime V: type) type {
    return struct {
        const capacity = std.meta.tags(V).len;
        pub const Step = struct {
            op: Op,
            dst: V,
            args: [4]V,
            /// Last reads of owned physical values. Excludes borrowed
            /// bindings, exported tape, and storage transferred in place.
            retire: [4]bool = @splat(false),
        };
        storage: [capacity]Step = undefined,
        len: usize = 0,

        /// Check the partial order required by a reusable workspace after
        /// optimization. Other independent operations may move freely.
        fn requireOrder(self: *const @This(), chain: []const V) !void {
            var index: usize = 0;
            for (self.steps()) |step| {
                if (index < chain.len and step.dst == chain[index]) index += 1;
            }
            if (index != chain.len) return error.UnsafeWorkspaceOrder;
        }

        pub fn steps(self: *const @This()) []const Step {
            return self.storage[0..self.len];
        }
    };
}

fn Region(comptime V: type) type {
    return struct {
        const Self = @This();
        graph: Graph,
        ids: std.EnumArray(V, node.NodeId) = .initFill(node.null_node),

        fn input(self: *Self, name: V, shape: Shape) !void {
            var b = Builder.init(&self.graph);
            self.ids.set(name, try b.parameter(@tagName(name), shape));
        }

        fn emit(self: *Self, dst: V, op: Op, args: []const V, shape: Shape) !void {
            if (args.len != op.arity()) return error.InvalidTrainingArity;
            var ids: [4]node.NodeId = undefined;
            for (args, 0..) |arg, i| ids[i] = self.ids.get(arg);
            self.ids.set(dst, try append(&self.graph, op, ids[0..args.len], shape));
        }

        fn compile(self: *Self, roots: []const V) !Program(V) {
            if (roots.len == 0) return error.MissingTrainingOutput;
            for (roots) |root| {
                const id = self.ids.get(root);
                if (id == node.null_node) return error.MissingTrainingOutput;
                try self.graph.markOutput(id);
            }
            // The CUDA kernels already implement the numeric fusions.
            // Preserve topological order and only merge pure expressions.
            const pipeline = Pipeline{ .passes = &.{ .dce, .cse } };
            var result = try pipeline.run(self.graph.allocator, &self.graph);
            defer result.deinit();
            const last = try memory.computeLastUse(self.graph.allocator, &result.graph, .{ .validate_schedule = true });
            defer self.graph.allocator.free(last);
            var out = Program(V){};
            var names: [std.meta.tags(V).len]?V = @splat(null);
            var it = self.ids.iterator();
            while (it.next()) |entry| {
                const old = entry.value.*;
                if (old == node.null_node) continue;
                const id = result.id_map[old];
                if (id == node.null_node) continue;
                if (id >= names.len) return error.InvalidTrainingGraph;
                if (names[id] == null or old < self.ids.get(names[id].?)) names[id] = entry.key;
            }
            for (result.graph.nodes.items, 0..) |*n, id| {
                if (n.op == .parameter) continue;
                if (n.op != .fused_training or id >= names.len) return error.InvalidTrainingGraph;
                // These kernels overwrite their input. A rewrite must never
                // clobber a saved output or a still-live sibling consumer.
                const destructive: ?usize = switch (n.op.fused_training) {
                    .accumulate, .rounded_sum, .layer_scale, .vocabulary_loss_vjp, .scaled_softmax, .scaled_softmax_vjp => 0,
                    .depthwise_l2_vjp => 3,
                    else => null,
                };
                if (destructive) |index| {
                    const src = n.inputs[index];
                    if (result.graph.node(src).op == .parameter or last[src] != id) return error.LiveTrainingInput;
                }
                const dst = names[id] orelse return error.UnboundTrainingInput;
                var step = Program(V).Step{ .op = n.op.fused_training, .dst = dst, .args = @splat(dst) };
                for (n.getInputs(), 0..) |src, i| {
                    if (src >= id) return error.InvalidTrainingGraph;
                    step.args[i] = names[src] orelse return error.UnboundTrainingInput;
                    if (last[src] != id or result.graph.node(src).op == .parameter) continue;
                    if (destructive) |index| if (src == n.inputs[index]) continue;
                    step.retire[i] = std.mem.indexOfScalar(node.NodeId, n.getInputs()[0..i], src) == null;
                }
                out.storage[out.len] = step;
                out.len += 1;
            }
            return out;
        }
    };
}

const matrix = Shape.init(.f32, &.{ -1, -1 });
const bf = Shape.init(.bf16, &.{ -1, -1 });
const binding = Shape.init(.u8, &.{-1});
const bundle = Shape.init(.f32, &.{-1});

pub const Block = enum {
    x,
    dy,
    input_norm,
    mix,
    post_norm,
    gate_weight,
    up_weight,
    down_weight,
    u,
    mixed,
    res,
    y,
    gate,
    up,
    product,
    down,
    output,
    dproduct,
    branches,
    dgate,
    dup,
    dff,
    dpost,
    dr,
    dmix,
    dinput,
    dx,
};

/// Frozen pre-norm block with a replayable mixer and SwiGLU MLP. The
/// forward and input VJP share a prefix. Reverse mode needs both pre-gate
/// values, but neither the product nor the final down projection.
pub fn gatedBlock(a: Allocator, backward: bool) !Program(Block) {
    var r = Region(Block){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.x, matrix);
    try r.input(.dy, matrix);
    for ([_]Block{ .input_norm, .mix, .post_norm, .gate_weight, .up_weight, .down_weight }) |w| try r.input(w, binding);
    try r.emit(.u, .rms, &.{ .x, .input_norm }, matrix);
    try r.emit(.mixed, .mixer, &.{ .u, .mix }, matrix);
    try r.emit(.res, .residual, &.{ .x, .mixed }, matrix);
    try r.emit(.y, .rms, &.{ .res, .post_norm }, matrix);
    try r.emit(.gate, .linear, &.{ .y, .gate_weight }, matrix);
    try r.emit(.up, .linear, &.{ .y, .up_weight }, matrix);
    try r.emit(.product, .silu_product, &.{ .gate, .up }, matrix);
    try r.emit(.down, .linear, &.{ .product, .down_weight }, matrix);
    try r.emit(.output, .residual, &.{ .res, .down }, matrix);
    try r.emit(.dproduct, .linear_input_vjp, &.{ .dy, .down_weight }, matrix);
    try r.emit(.branches, .silu_product_vjp, &.{ .gate, .up, .dproduct }, bundle);
    try r.emit(.dgate, .gate_input_vjp, &.{ .branches, .gate_weight }, matrix);
    try r.emit(.dup, .up_input_vjp, &.{ .branches, .up_weight }, matrix);
    try r.emit(.dff, .residual, &.{ .dgate, .dup }, matrix);
    try r.emit(.dpost, .rms_vjp, &.{ .res, .post_norm, .dff }, matrix);
    try r.emit(.dr, .residual, &.{ .dy, .dpost }, matrix);
    try r.emit(.dmix, .mixer_vjp, &.{ .u, .mix, .dr }, matrix);
    try r.emit(.dinput, .rms_vjp, &.{ .x, .input_norm, .dmix }, matrix);
    try r.emit(.dx, .residual, &.{ .dr, .dinput }, matrix);
    return r.compile(if (backward) &.{.dx} else &.{.output});
}

pub const Expert = enum { x, dy, gate_bank, down_bank, caps, gate, z, act, down, y, down_replay, da, dz, gate_replay, dx };

/// A bank binding includes the expert index, layout, format and scales.
/// Forward and reverse are recorded independently. CSE joins their reads.
pub fn expert(a: Allocator, backward: bool) !Program(Expert) {
    var r = Region(Expert){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.x, bf);
    try r.input(.dy, bf);
    try r.input(.gate_bank, binding);
    try r.input(.down_bank, binding);
    try r.input(.caps, Shape.init(.f32, &.{2}));
    const FF = @import("training.zig").FeedForward;
    const Recorder = struct {
        region: *Region(Expert),

        pub fn linear(self: @This(), comptime layer: FF.Layer, x: Expert) !Expert {
            const first = layer == .expand;
            const w: Expert = if (first) .gate else .down;
            const y: Expert = if (first) .z else .y;
            try self.region.emit(w, .expand_block_scaled, &.{if (first) .gate_bank else .down_bank}, bf);
            try self.region.emit(y, .project_bf16, &.{ x, w }, bf);
            return y;
        }

        pub fn linearVjp(self: @This(), comptime layer: FF.Layer, _: Expert, dy: Expert) !Expert {
            const first = layer == .expand;
            const w: Expert = if (first) .gate_replay else .down_replay;
            const dx: Expert = if (first) .dx else .da;
            try self.region.emit(w, .expand_block_scaled, &.{if (first) .gate_bank else .down_bank}, bf);
            try self.region.emit(dx, .project_input_vjp, &.{ dy, w }, matrix);
            return dx;
        }

        pub fn activation(self: @This(), x: Expert) !Expert {
            try self.region.emit(.act, .softcap_gate, &.{ x, .caps }, bf);
            return .act;
        }

        pub fn activationVjp(self: @This(), x: Expert, dy: Expert) !Expert {
            try self.region.emit(.dz, .softcap_gate_vjp, &.{ x, dy, .caps }, bf);
            return .dz;
        }
    };
    _ = try FF.run(.routed_backward, Recorder{ .region = &r }, Expert.x, .dy);
    // Router gradients read the projected expert output as well as dx.
    return r.compile(if (backward) &.{ .y, .dx } else &.{.y});
}

pub const Relative = enum { tape, upstream, query, kv };

/// Query VJP publishes the gated cotangent and row center for K/V.
pub fn relative(a: Allocator, need_kv: bool) !Program(Relative) {
    var r = Region(Relative){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.tape, binding);
    try r.input(.upstream, matrix);
    try r.emit(.query, .relative_query_vjp, &.{ .tape, .upstream }, bundle);
    try r.emit(.kv, .relative_kv_vjp, &.{ .tape, .query }, bundle);
    return r.compile(if (need_kv) &.{ .query, .kv } else &.{.query});
}

pub const Delta = enum { mixed, conv, a, b, decay, z, norm, dy, qkv, gates, scan, y, dout, dscan, dgates, dx };

pub fn delta(a: Allocator, backward: bool) !Program(Delta) {
    var r = Region(Delta){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Delta{ .mixed, .conv, .a, .b, .z, .dy }) |x| try r.input(x, matrix);
    try r.input(.decay, binding); // log decay and bias
    try r.input(.norm, binding); // RMS weight and epsilon
    try r.emit(.qkv, .depthwise_l2, &.{ .mixed, .conv }, matrix);
    try r.emit(.gates, .delta_gates, &.{ .a, .b, .decay }, matrix);
    try r.emit(.scan, .delta_scan, &.{ .qkv, .gates }, bundle);
    try r.emit(.y, .gated_rms, &.{ .scan, .z, .norm }, matrix);
    try r.emit(.dout, .gated_rms_vjp, &.{ .scan, .z, .norm, .dy }, bundle);
    // dscan carries the saved residual along with the QKV and gate adjoints.
    try r.emit(.dscan, .delta_scan_vjp, &.{ .qkv, .gates, .scan, .dout }, bundle);
    try r.emit(.dgates, .delta_gates_vjp, &.{ .a, .decay, .gates, .dscan }, bundle);
    try r.emit(.dx, .depthwise_l2_vjp, &.{ .mixed, .conv, .qkv, .dscan }, matrix);
    return r.compile(if (backward) &.{ .dx, .dout, .dgates } else &.{.y});
}

pub const Heads = enum {
    q_layout,
    k_layout,
    v_layout,
    context_layout,
    raw_q,
    raw_k,
    raw_v,
    q,
    k,
    v,
    score,
    p,
    dy,
    dc,
    dv,
    dp,
    ds,
    dq,
    dk,
    out_q,
    out_k,
    out_v,
};

/// Layout bindings include position IDs, axis split, head replication,
/// rotary width and base. The reverse region takes a saved forward tape.
pub fn heads(a: Allocator, backward: bool) !Program(Heads) {
    var r = Region(Heads){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Heads{ .q_layout, .k_layout, .v_layout, .context_layout }) |x| try r.input(x, binding);
    const batched = Shape.init(.f32, &.{ -1, -1, -1 });
    if (!backward) {
        for ([_]Heads{ .raw_q, .raw_k, .raw_v }) |x| try r.input(x, matrix);
        try r.emit(.q, .rotary_heads, &.{ .raw_q, .q_layout }, batched);
        try r.emit(.k, .rotary_heads, &.{ .raw_k, .k_layout }, batched);
        try r.emit(.v, .rotary_heads, &.{ .raw_v, .v_layout }, batched);
        try r.emit(.score, .attention_scores, &.{ .q, .k }, batched);
        try r.emit(.p, .scaled_softmax, &.{ .score, .q_layout }, batched);
        return r.compile(&.{ .q, .k, .v, .p });
    }
    for ([_]Heads{ .q, .k, .v, .p }) |x| try r.input(x, batched);
    try r.input(.dy, matrix);
    try r.emit(.dc, .rotary_heads, &.{ .dy, .context_layout }, batched);
    try r.emit(.dv, .attention_dv, &.{ .p, .dc }, batched);
    try r.emit(.dp, .attention_dp, &.{ .dc, .v }, batched);
    try r.emit(.ds, .scaled_softmax_vjp, &.{ .dp, .p, .q_layout }, batched);
    try r.emit(.dq, .attention_dq, &.{ .ds, .k }, batched);
    try r.emit(.dk, .attention_dk, &.{ .ds, .q }, batched);
    try r.emit(.out_q, .rotary_heads_vjp, &.{ .dq, .q_layout }, matrix);
    try r.emit(.out_k, .rotary_heads_vjp, &.{ .dk, .k_layout }, matrix);
    try r.emit(.out_v, .rotary_heads_vjp, &.{ .dv, .v_layout }, matrix);
    return r.compile(&.{ .out_q, .out_k, .out_v });
}

test "resident graph CSE remaps both expert adjoints and DCE drops the reverse graph" {
    const a = std.testing.allocator;
    const forward = try expert(a, false);
    const backward = try expert(a, true);
    try std.testing.expectEqual(5, forward.len);
    try std.testing.expectEqual(8, backward.len);
    try std.testing.expectEqual(Expert.down, backward.steps()[5].args[1]);
    try std.testing.expectEqual(Expert.gate, backward.steps()[7].args[1]);
    try std.testing.expectEqual(Expert.y, forward.steps()[4].dst);
    for (forward.steps(), backward.steps()[0..5]) |left, right| {
        try std.testing.expectEqual(left.op, right.op);
        try std.testing.expectEqual(left.dst, right.dst);
        try std.testing.expectEqualDeep(left.args, right.args);
    }
    try std.testing.expect(forward.steps()[1].retire[1]);
    try std.testing.expect(!backward.steps()[1].retire[1]);
}

test "resident graph prunes unsought outputs and retains saved adjoint dependencies" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(1, (try relative(a, false)).len);
    const full = try relative(a, true);
    try std.testing.expectEqual(Relative.query, full.steps()[1].args[1]);
    try std.testing.expectEqual(4, (try delta(a, false)).len);
    const reverse = try delta(a, true);
    try std.testing.expectEqual(7, reverse.len);
    try std.testing.expectEqual(Delta.dout, reverse.steps()[3].dst);
    try std.testing.expectEqual(Delta.scan, reverse.steps()[4].args[2]);
    try std.testing.expectEqual(5, (try heads(a, false)).len);
    try std.testing.expectEqual(9, (try heads(a, true)).len);
}

test "resident graph rejects overwriting a live score and malformed inputs" {
    var r = Region(Heads){ .graph = Graph.init(std.testing.allocator) };
    defer r.graph.deinit();
    try r.input(.q, matrix);
    try r.input(.k, matrix);
    try r.input(.q_layout, binding);
    try std.testing.expectError(error.InvalidTrainingArity, r.emit(.score, .attention_scores, &.{.q}, matrix));
    try std.testing.expectError(error.UnboundTrainingInput, r.emit(.score, .attention_scores, &.{ .q, .v }, matrix));
    try r.emit(.score, .attention_scores, &.{ .q, .k }, matrix);
    try r.emit(.p, .scaled_softmax, &.{ .score, .q_layout }, matrix);
    try std.testing.expectError(error.LiveTrainingInput, r.compile(&.{ .p, .score }));
}

test "resident graph default pipeline respects result shapes and distinct layout bindings" {
    const a = std.testing.allocator;
    var g = Graph.init(a);
    defer g.deinit();
    var b = Builder.init(&g);
    const x = try b.parameter("x", matrix);
    const q = try b.parameter("q_layout", binding);
    const k = try b.parameter("k_layout", binding);
    const first = try append(&g, .rotary_heads, &.{ x, q }, matrix);
    const second = try append(&g, .rotary_heads, &.{ x, q }, matrix);
    const other = try append(&g, .rotary_heads, &.{ x, k }, matrix);
    const bounded = try append(&g, .rotary_heads, &.{ x, q }, Shape.initBounded(.f32, &.{ -1, -1 }, 0, 512));
    for ([_]node.NodeId{ first, second, other, bounded }) |id| try g.markOutput(id);
    var result = try Pipeline.default.run(a, &g);
    defer result.deinit();
    try std.testing.expectEqual(1, result.stats.num_cse);
    try std.testing.expectEqual(result.id_map[first], result.id_map[second]);
    try std.testing.expect(result.id_map[first] != result.id_map[other]);
    try std.testing.expect(result.id_map[first] != result.id_map[bounded]);
}

test "block plan retires every temporary once including shared adjoints" {
    inline for (.{ false, true }) |backward| {
        const program = try gatedBlock(std.testing.allocator, backward);
        var live = std.EnumSet(Block).initMany(&.{ .x, .input_norm, .mix, .post_norm, .gate_weight, .up_weight, .down_weight });
        if (backward) live.insert(.dy);
        const borrowed = live;
        for (program.steps()) |step| {
            for (step.args[0..step.op.arity()]) |arg| try std.testing.expect(live.contains(arg));
            try std.testing.expect(!live.contains(step.dst));
            if (backward) try std.testing.expect(step.dst != .product and step.dst != .down);
            live.insert(step.dst);
            for (step.args, step.retire) |arg, retire| if (retire) {
                try std.testing.expect(live.contains(arg) and !borrowed.contains(arg));
                live.remove(arg);
            };
        }
        try std.testing.expect(live.contains(if (backward) .dx else .output));
        try std.testing.expectEqual(borrowed.count() + 1, live.count());
    }
}

test "physical releases skip transferred storage and duplicate operands" {
    const program = try heads(std.testing.allocator, true);
    try std.testing.expect(!program.steps()[3].retire[0]); // dp becomes ds
    try std.testing.expect(program.steps()[5].retire[0]);
    var r = Region(Block){ .graph = Graph.init(std.testing.allocator) };
    defer r.graph.deinit();
    try r.input(.x, matrix);
    try r.emit(.u, .residual, &.{ .x, .x }, matrix);
    try r.emit(.output, .residual, &.{ .u, .u }, matrix);
    const twice = try r.compile(&.{.output});
    try std.testing.expectEqualDeep([4]bool{ true, false, false, false }, twice.steps()[1].retire);
}

pub const Vision = enum {
    x,
    dy,
    pre,
    qkv,
    layout,
    output,
    post,
    expand,
    activation,
    project,
    u,
    z,
    context,
    branch,
    residual,
    input,
    hidden,
    activated,
    projected,
    y,
    dactivation,
    dhidden,
    dinput,
    dpost,
    dr,
    dcontext,
    dz,
    du,
    dpre,
    dx,
};

/// Pre-norm image block or its patch merger. Dense VJPs publish the weight
/// gradient for their own unique projection binding alongside the input VJP.
/// The attention value includes its saved heads and probabilities.
pub fn vision(a: Allocator, merger: bool, backward: bool) !Program(Vision) {
    var r = Region(Vision){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.x, matrix);
    try r.input(.dy, matrix);
    for ([_]Vision{ .pre, .qkv, .layout, .output, .post, .expand, .activation, .project }) |w| try r.input(w, binding);
    if (!merger) {
        try r.emit(.u, .affine_norm, &.{ .x, .pre }, matrix);
        try r.emit(.z, .dense, &.{ .u, .qkv }, matrix);
        try r.emit(.context, .packed_attention, &.{ .z, .layout }, bundle);
        try r.emit(.branch, .dense, &.{ .context, .output }, matrix);
        try r.emit(.residual, .residual, &.{ .x, .branch }, matrix);
    }
    const x: Vision = if (merger) .x else .residual;
    try r.emit(.input, .affine_norm, &.{ x, .post }, matrix);
    try r.emit(.hidden, .dense, &.{ .input, .expand }, matrix);
    try r.emit(.activated, .activation, &.{ .hidden, .activation }, matrix);
    try r.emit(.projected, .dense, &.{ .activated, .project }, matrix);
    if (!merger) try r.emit(.y, .residual, &.{ x, .projected }, matrix);
    try r.emit(.dactivation, .dense_vjp, &.{ .activated, .project, .dy }, matrix);
    try r.emit(.dhidden, .activation_vjp, &.{ .hidden, .activation, .dactivation }, matrix);
    try r.emit(.dinput, .dense_vjp, &.{ .input, .expand, .dhidden }, matrix);
    try r.emit(.dpost, .affine_norm_vjp, &.{ x, .post, .dinput }, matrix);
    if (merger) return r.compile(if (backward) &.{.dpost} else &.{.projected});
    try r.emit(.dr, .residual, &.{ .dy, .dpost }, matrix);
    try r.emit(.dcontext, .dense_vjp, &.{ .context, .output, .dr }, matrix);
    try r.emit(.dz, .packed_attention_vjp, &.{ .context, .layout, .dcontext }, matrix);
    try r.emit(.du, .dense_vjp, &.{ .u, .qkv, .dz }, matrix);
    try r.emit(.dpre, .affine_norm_vjp, &.{ .x, .pre, .du }, matrix);
    try r.emit(.dx, .residual, &.{ .dr, .dpre }, matrix);
    return r.compile(if (backward) &.{.dx} else &.{.y});
}

test "vision replay keeps all weight derivatives and drops the redundant output path" {
    for ([_]bool{ false, true }) |merger| {
        const forward = try vision(std.testing.allocator, merger, false);
        const reverse = try vision(std.testing.allocator, merger, true);
        try std.testing.expectEqual(@as(usize, if (merger) 4 else 10), forward.len);
        var gradients = std.EnumSet(Vision).initMany(&.{});
        for (reverse.steps()) |s| {
            try std.testing.expect(s.dst != .projected and s.dst != .y);
            if (s.op == .dense_vjp) {
                try std.testing.expect(!gradients.contains(s.args[1]));
                gradients.insert(s.args[1]);
            }
            if (s.dst == .dcontext) try std.testing.expect(!s.retire[0]);
            if (s.dst == .dz) try std.testing.expect(s.retire[0]);
        }
        try std.testing.expectEqual(@as(usize, if (merger) 2 else 4), gradients.count());
    }
}

pub const Readout = enum { x, frozen, a, b, labels, policy, cached, base, rank, delta, seed, frozen_dx, dz, db, da, dx, combined };
pub const ReadoutMode = enum { score, weights, features, joint };

/// A loss node owns both scalar rows and dlogits, reusing the dead additive
/// logit buffer. The ordinary low-rank rule records all four contractions.
/// Choosing roots specializes evaluation, head training and decoder seeding.
pub fn readout(a: Allocator, mode: ReadoutMode, cached: bool, rule: @import("training.zig").LowRank) !Program(Readout) {
    if (cached and (mode == .features or mode == .joint)) return error.UnsupportedFeatureAdjoint;
    var r = Region(Readout){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Readout{ .x, .a, .b, .cached }) |v| try r.input(v, matrix);
    for ([_]Readout{ .frozen, .labels, .policy }) |v| try r.input(v, binding);
    try r.emit(.base, .frozen_projection, &.{ .x, .frozen }, matrix);
    try r.emit(.rank, .linear, &.{ .x, .a }, matrix);
    try r.emit(.delta, .linear, &.{ .rank, .b }, matrix);
    try r.emit(.seed, .vocabulary_loss_vjp, &.{ .delta, if (cached) .cached else .base, .labels, .policy }, bundle);
    try r.emit(.frozen_dx, .frozen_projection_vjp, &.{ .seed, .frozen }, matrix);

    const training = @import("training.zig");
    const Recorder = struct {
        region: *Region(Readout),
        pub fn contract(self: @This(), comptime target: training.LowRank.Target, _: training.Linear.Product, dst: Readout, left: Readout, right: Readout) !void {
            const op: Op = switch (target) {
                .da, .db => .linear_weight_vjp,
                .dx, .dz => .linear_input_vjp,
            };
            try self.region.emit(dst, op, &.{ left, right }, matrix);
        }
    };
    try rule.backward(.rank_first, .{
        .x = Readout.x,
        .z = Readout.rank,
        .a = Readout.a,
        .b = Readout.b,
        .dy = Readout.seed,
        .dz = Readout.dz,
        .weights = @as(?struct { a: Readout, b: Readout }, .{ .a = .da, .b = .db }),
        .dx = @as(?Readout, .dx),
    }, Recorder{ .region = &r });
    try r.emit(.combined, .accumulate, &.{ .frozen_dx, .dx }, matrix);
    const plan = try r.compile(switch (mode) {
        .score => &.{.seed},
        .features => &.{ .seed, .combined },
        .weights => &.{ .seed, .da, .db },
        .joint => &.{ .seed, .da, .db, .combined },
    });
    // Frozen logits share storage with the rounded loss and the adapter
    // input gradient. A legal topological reorder could violate that lease.
    if (mode == .joint or mode == .features) try plan.requireOrder(&.{ .seed, .frozen_dx, .dx, .combined });
    return plan;
}

test "readout plans specialize cached logits, scoring and each gradient selection" {
    const a = std.testing.allocator;
    const rule = @import("training.zig").LowRank{ .linear = .{ .rows = 7, .inputs = 8, .outputs = 16 }, .rank = 2 };
    try std.testing.expectError(error.UnsupportedFeatureAdjoint, readout(a, .features, true, rule));
    for (std.meta.tags(ReadoutMode)) |mode| {
        const plan = try readout(a, mode, false, rule);
        var ids = std.EnumSet(Readout).initMany(&.{});
        for (plan.steps()) |s| {
            if (s.dst == .seed) try std.testing.expect(!s.retire[0]);
            if (s.dst == .dx) try std.testing.expect(ids.contains(.frozen_dx));
            ids.insert(s.dst);
        }
        const weights = mode == .weights or mode == .joint;
        const features = mode == .features or mode == .joint;
        try std.testing.expectEqual(weights, ids.contains(.da));
        try std.testing.expectEqual(weights, ids.contains(.db));
        try std.testing.expectEqual(features, ids.contains(.combined));
        try std.testing.expectEqual(features, ids.contains(.frozen_dx));
        try std.testing.expectEqual(mode != .score, ids.contains(.dz));
        if (!features) {
            const precomputed = try readout(a, mode, true, rule);
            try std.testing.expectEqual(plan.len - 1, precomputed.len);
            try std.testing.expectEqual(Readout.cached, precomputed.steps()[2].args[1]);
        }
    }
}

pub const Encoder = enum {
    x,
    dy,
    side,
    mask,
    layer,
    saved,
    q_weight,
    k_weight,
    v_weight,
    o_weight,
    gate_weight,
    up_weight,
    down_weight,
    normed,
    q,
    k,
    v,
    normalized,
    context,
    projected,
    mixed,
    hidden,
    gate,
    up,
    active,
    down,
    branch,
    conditioned,
    output,
    scaled,
    tail,
    down_input,
    split,
    gate_input,
    up_input,
    merged,
    mlp,
    attn,
    dcontext,
    heads,
    pre,
    dq,
    dk,
    dv,
    kv,
    qkv,
    dx,
};

/// Bidirectional encoder with a per-layer conditioning branch. Forward
/// publishes the tape. Reverse consumes that immutable tape, rematerializing
/// the value projection and the conditioning input inside bounded kernels.
pub fn encoder(a: Allocator, backward: bool) !Program(Encoder) {
    var r = Region(Encoder){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Encoder{ .layer, .mask, .saved, .q_weight, .k_weight, .v_weight, .o_weight, .gate_weight, .up_weight, .down_weight }) |v| try r.input(v, binding);
    try r.input(.x, bf);
    try r.input(.side, bf);
    try r.input(.dy, matrix);
    try r.emit(.normed, .rms, &.{ .x, .layer }, bf);
    try r.emit(.q, .adapter_projection, &.{ .normed, .q_weight }, bf);
    try r.emit(.k, .adapter_projection, &.{ .normed, .k_weight }, bf);
    try r.emit(.v, .adapter_projection, &.{ .normed, .v_weight }, bf);
    try r.emit(.normalized, .normalized_heads, &.{ .q, .k, .v, .layer }, bundle);
    try r.emit(.context, .masked_attention, &.{ .normalized, .mask }, bundle);
    try r.emit(.projected, .adapter_projection, &.{ .context, .o_weight }, bf);
    try r.emit(.mixed, .post_norm_add, &.{ .x, .projected, .layer }, bf);
    try r.emit(.hidden, .rms, &.{ .mixed, .layer }, bf);
    try r.emit(.gate, .adapter_projection, &.{ .hidden, .gate_weight }, bf);
    try r.emit(.up, .adapter_projection, &.{ .hidden, .up_weight }, bf);
    try r.emit(.active, .gelu_product, &.{ .gate, .up }, bf);
    try r.emit(.down, .adapter_projection, &.{ .active, .down_weight }, bf);
    try r.emit(.branch, .post_norm_add, &.{ .mixed, .down, .layer }, bf);
    try r.emit(.conditioned, .conditioned_residual, &.{ .branch, .side, .layer }, bf);
    try r.emit(.output, .layer_scale, &.{ .conditioned, .layer }, bf);

    try r.emit(.scaled, .layer_scale_vjp, &.{ .dy, .layer }, matrix);
    try r.emit(.tail, .conditioned_residual_vjp, &.{ .scaled, .side, .saved, .layer }, matrix);
    try r.emit(.down_input, .adapter_down_vjp, &.{ .tail, .saved, .down_weight, .layer }, bundle);
    try r.emit(.split, .gelu_product_vjp, &.{ .down_input, .saved }, bundle);
    try r.emit(.gate_input, .adapter_projection_vjp, &.{ .split, .saved, .gate_weight }, bundle);
    try r.emit(.up_input, .adapter_projection_vjp, &.{ .split, .saved, .up_weight }, bundle);
    try r.emit(.merged, .rounded_sum, &.{ .gate_input, .up_input }, matrix);
    try r.emit(.mlp, .pre_norm_add_vjp, &.{ .merged, .down_input, .saved, .layer }, matrix);
    try r.emit(.attn, .post_norm_add_vjp, &.{ .mlp, .saved, .layer }, bundle);
    try r.emit(.dcontext, .adapter_projection_vjp, &.{ .attn, .saved, .o_weight }, bundle);
    try r.emit(.heads, .masked_attention_vjp, &.{ .dcontext, .saved }, bundle);
    try r.emit(.pre, .normalized_heads_vjp, &.{ .heads, .saved, .mask, .layer }, bundle);
    try r.emit(.dq, .adapter_projection_vjp, &.{ .pre, .saved, .q_weight }, bundle);
    try r.emit(.dk, .adapter_projection_vjp, &.{ .pre, .saved, .k_weight }, bundle);
    try r.emit(.dv, .adapter_projection_vjp, &.{ .pre, .saved, .v_weight }, bundle);
    // Preserve both BF16 rounding boundaries before applying the norm VJP.
    try r.emit(.kv, .rounded_sum, &.{ .dk, .dv }, matrix);
    try r.emit(.qkv, .rounded_sum, &.{ .dq, .kv }, matrix);
    try r.emit(.dx, .pre_norm_add_vjp, &.{ .qkv, .attn, .saved, .layer }, matrix);
    const plan = try r.compile(if (backward) &.{.dx} else &.{.output});
    // Projection scratch overlaps input cotangents already consumed by
    // earlier projections. Preserve these anti-dependencies explicitly.
    if (backward) {
        try plan.requireOrder(&.{ .gate_input, .up_input });
        try plan.requireOrder(&.{ .dq, .dk, .dv });
    }
    return plan;
}

test "encoder separates replay and reverse, preserves independent adapters and rounded sums" {
    const f = try encoder(std.testing.allocator, false);
    const b = try encoder(std.testing.allocator, true);
    var projections: usize = 0;
    for (f.steps()) |s| {
        if (s.op == .adapter_projection) projections += 1;
        try std.testing.expect(s.op != .adapter_projection_vjp);
    }
    try std.testing.expectEqual(7, projections);
    try std.testing.expectEqual(Encoder.output, f.steps()[f.len - 1].dst);
    try std.testing.expectEqual(Encoder.scaled, b.steps()[0].dst);
    try std.testing.expectError(error.UnsafeWorkspaceOrder, b.requireOrder(&.{ .dv, .dq }));
    try std.testing.expectError(error.UnsafeWorkspaceOrder, f.requireOrder(&.{ .output, .dx }));
    try std.testing.expect(!b.steps()[b.len - 3].retire[0]);
    try std.testing.expectEqualSlices(Encoder, &.{ .dk, .dv }, b.steps()[b.len - 3].args[0..2]);
    try std.testing.expectEqualSlices(Encoder, &.{ .dq, .kv }, b.steps()[b.len - 2].args[0..2]);
    try std.testing.expectEqual(Encoder.dx, b.steps()[b.len - 1].dst);
}

pub const Visit = enum {
    stack,
    layer,
    saved,
    dy,
    attention,
    mixed,
    experts,
    residual,
    stencil,
    routed,
    mix,
    projection,
    partials,
    sources,
    bank,
};
pub const VisitMode = enum { forward, first, shared, revisit };

/// Stack versions and tied parameter identity are selected by ResidualPlan
/// and TiedVjp. Each step returns a tuple including any saved activations,
/// partials and updated adjoint planes. Revisited layers alone read the bank.
pub fn routedVisit(a: Allocator, mode: VisitMode) !Program(Visit) {
    var r = Region(Visit){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Visit{ .stack, .layer, .saved }) |v| try r.input(v, binding);
    try r.input(.dy, matrix);
    try r.emit(.attention, .stack_attention, &.{ .stack, .layer }, bundle);
    try r.emit(.mixed, .stack_mixer, &.{ .attention, .stack, .layer }, bundle);
    try r.emit(.experts, .routed_experts, &.{ .mixed, .layer }, bf);
    try r.emit(.residual, .stencil_residual, &.{ .experts, .mixed, .stack, .layer }, bundle);

    try r.emit(.stencil, .stencil_residual_vjp, &.{ .dy, .stack, .layer }, bundle);
    try r.emit(.routed, .routed_experts_vjp, &.{ .stencil, .saved, .layer }, matrix);
    try r.emit(.mix, .stack_mixer_vjp, &.{ .routed, .stencil, .saved, .layer }, bundle);
    try r.emit(.projection, .stencil_vjp, &.{ .mix, .layer }, matrix);
    try r.emit(.partials, .stack_attention_vjp, &.{ .projection, .saved, .layer }, bundle);
    try r.emit(.sources, .stack_sources_vjp, &.{ .partials, .mix, .stack, .layer }, bundle);
    try r.emit(.bank, .controller_bank_vjp, &.{ .sources, .stack, .layer }, bundle);
    return r.compile(switch (mode) {
        .forward => &.{.residual},
        .first => &.{.partials},
        .shared => &.{ .partials, .sources },
        .revisit => &.{ .partials, .sources, .bank },
    });
}

test "routed visits retain adapter partials and prune unused stack and bank cotangents" {
    for (std.meta.tags(VisitMode), [_]Visit{ .residual, .partials, .sources, .bank }, [_]usize{ 4, 5, 6, 7 }) |mode, last, len| {
        const plan = try routedVisit(std.testing.allocator, mode);
        try std.testing.expectEqual(len, plan.len);
        try std.testing.expectEqual(last, plan.steps()[plan.len - 1].dst);
        if (mode != .forward) {
            try std.testing.expectEqual(Visit.partials, plan.steps()[4].dst);
            try std.testing.expectEqual(Visit.stencil, plan.steps()[2].args[1]);
        }
    }
}
