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
    pack_heads,
    unpack_heads,
    widen_bf16,
    narrow_bf16,
    attention_context,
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

    matrix_product,
    add_low_rank_bf16,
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
    controller_pair,
    controller_gates,
    controller_blend,
    controller_blend_vjp,
    controller_pair_vjp,
    controller_message_vjp,

    prefix_normalize,
    row_view,
    contrastive_loss_vjp,
    prefix_normalize_vjp,

    gradient_copy,
    gradient_sum,
    gradient_scale,
    adamw_f32,
    zeros_like,

    fn arity(op: Op) u8 {
        return switch (op) {
            .zeros_like, .expand_block_scaled, .gradient_copy, .widen_bf16, .narrow_bf16 => 1,
            .contrastive_loss_vjp, .prefix_normalize_vjp, .adamw_f32 => 4,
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
            .add_low_rank_bf16,
            .controller_gates,
            .controller_blend,
            .controller_pair_vjp,
            .post_norm_add,
            .conditioned_residual,
            .post_norm_add_vjp,
            .adapter_projection_vjp,
            => 3,
            .controller_blend_vjp,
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
            // A row slice borrows the normalized matrix. Keep its owner
            // live through both contractions and never release a view as
            // an independent allocation.
            var aliases: [std.meta.tags(V).len]node.NodeId = @splat(node.null_node);
            if (last.len > aliases.len) return error.InvalidTrainingGraph;
            for (result.graph.nodes.items, 0..) |*n, id| {
                if (n.op == .fused_training and n.op.fused_training == .row_view) aliases[id] = n.inputs[0];
            }
            try memory.computeAliasLastUseInto(last, last, aliases[0..last.len], &.{}, .{ .propagation = .sources });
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
                    .add_low_rank_bf16, .accumulate, .rounded_sum, .layer_scale, .vocabulary_loss_vjp, .scaled_softmax, .scaled_softmax_vjp => 0,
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
                    if (last[src] != id or aliases[src] != node.null_node or result.graph.node(src).op == .parameter) continue;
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
    return gatedBlockPlan(a, backward, false);
}

/// A retained forward publishes the residual and both pre-gate values.
/// The reverse program borrows them instead of replaying the mixer and MLP.
pub fn gatedBlockPlan(a: Allocator, backward: bool, retained: bool) !Program(Block) {
    return checkpointedBlock(a, backward, if (retained) .full else .none);
}

pub const BlockCheckpoint = enum { none, residual, full };

/// Keeping the post-mixer residual removes the mixer from the reverse
/// prefix while still regenerating the MLP inputs from that residual.
pub fn checkpointedBlock(a: Allocator, backward: bool, checkpoint: BlockCheckpoint) !Program(Block) {
    var r = Region(Block){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.x, matrix);
    try r.input(.dy, matrix);
    for ([_]Block{ .input_norm, .mix, .post_norm, .gate_weight, .up_weight, .down_weight }) |w| try r.input(w, binding);
    try r.emit(.u, .rms, &.{ .x, .input_norm }, matrix);
    if (backward and checkpoint != .none) {
        try r.input(.res, matrix);
    } else {
        try r.emit(.mixed, .mixer, &.{ .u, .mix }, matrix);
        try r.emit(.res, .residual, &.{ .x, .mixed }, matrix);
    }
    if (backward and checkpoint == .full) {
        try r.input(.gate, matrix);
        try r.input(.up, matrix);
    } else {
        try r.emit(.y, .rms, &.{ .res, .post_norm }, matrix);
        try r.emit(.gate, .linear, &.{ .y, .gate_weight }, matrix);
        try r.emit(.up, .linear, &.{ .y, .up_weight }, matrix);
    }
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
    if (backward) return r.compile(&.{.dx});
    return r.compile(switch (checkpoint) {
        .none => &.{.output},
        .residual => &.{ .output, .res },
        .full => &.{ .output, .res, .gate, .up },
    });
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
    return deltaRegion(a, backward, true);
}

/// Split the same region at the raw scan output when the caller owns the
/// subsequent normalization. The VJP consumes the retained forward values.
pub const DeltaCore = struct {
    program: Program(Delta),
    split: usize,

    pub fn forward(self: *const DeltaCore) []const Program(Delta).Step {
        return self.program.steps()[0..self.split];
    }
    pub fn backward(self: *const DeltaCore) []const Program(Delta).Step {
        return self.program.steps()[self.split..];
    }
};

pub fn deltaCore(a: Allocator) !DeltaCore {
    const plan = try deltaRegion(a, true, false);
    for (plan.steps(), 0..) |step, i| {
        if (step.dst == .scan) return .{ .program = plan, .split = i + 1 };
    }
    return error.MissingTrainingOutput;
}

test "raw delta core splits before the adjoints and never replays the scan" {
    const plan = try deltaCore(std.testing.allocator);
    try std.testing.expectEqual(3, plan.forward().len);
    try std.testing.expectEqual(3, plan.backward().len);
    try std.testing.expectEqual(Delta.scan, plan.forward()[2].dst);
    try std.testing.expectEqual(Delta.dscan, plan.backward()[0].dst);
    try std.testing.expectEqual(Delta.dy, plan.backward()[0].args[3]);
}

fn deltaRegion(a: Allocator, backward: bool, gated: bool) !Program(Delta) {
    var r = Region(Delta){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Delta{ .mixed, .conv, .a, .b, .z, .dy }) |x| try r.input(x, matrix);
    try r.input(.decay, binding); // log decay and bias
    try r.input(.norm, binding); // RMS weight and epsilon
    try r.emit(.qkv, .depthwise_l2, &.{ .mixed, .conv }, matrix);
    try r.emit(.gates, .delta_gates, &.{ .a, .b, .decay }, matrix);
    try r.emit(.scan, .delta_scan, &.{ .qkv, .gates }, bundle);
    if (gated) try r.emit(.y, .gated_rms, &.{ .scan, .z, .norm }, matrix);
    if (gated) try r.emit(.dout, .gated_rms_vjp, &.{ .scan, .z, .norm, .dy }, bundle);
    // dscan carries the saved residual along with the QKV and gate adjoints.
    try r.emit(.dscan, .delta_scan_vjp, &.{ .qkv, .gates, .scan, if (gated) .dout else .dy }, bundle);
    try r.emit(.dgates, .delta_gates_vjp, &.{ .a, .decay, .gates, .dscan }, bundle);
    try r.emit(.dx, .depthwise_l2_vjp, &.{ .mixed, .conv, .qkv, .dscan }, matrix);
    if (!gated) return r.compile(&.{ .scan, .dx, .dgates });
    return r.compile(if (backward) &.{ .dx, .dout, .dgates } else &.{.y});
}

/// Layout bindings specify head replication, reduction, masking and
/// scaling. Forward retains FP32 probabilities while PV reads BF16.
/// Backward repacks Q and K after the last read of the context gradient.
pub const PackedHeads = enum {
    q_layout,
    kv_layout,
    mask,
    raw_q,
    raw_k,
    raw_v,
    dy,
    q,
    k,
    v,
    score,
    wide_score,
    probabilities,
    p,
    context,
    output,
    dc,
    dv,
    dp,
    wide_dp,
    wide_ds,
    ds,
    dk,
    dq,
    out_v,
    out_k,
    out_q,
};

pub fn packedHeads(a: Allocator, backward: bool) !Program(PackedHeads) {
    var r = Region(PackedHeads){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]PackedHeads{ .q_layout, .kv_layout }) |x| try r.input(x, binding);
    for ([_]PackedHeads{ .raw_q, .raw_k, .raw_v }) |x| try r.input(x, bf);
    const packed_shape = Shape.init(.bf16, &.{ -1, -1, -1 });
    const wide = Shape.init(.f32, &.{ -1, -1, -1 });
    if (!backward) {
        try r.input(.mask, binding);
        try r.emit(.q, .pack_heads, &.{ .raw_q, .q_layout }, packed_shape);
        try r.emit(.k, .pack_heads, &.{ .raw_k, .kv_layout }, packed_shape);
        try r.emit(.v, .pack_heads, &.{ .raw_v, .kv_layout }, packed_shape);
        try r.emit(.score, .attention_scores, &.{ .q, .k }, packed_shape);
        try r.emit(.wide_score, .widen_bf16, &.{.score}, wide);
        try r.emit(.probabilities, .scaled_softmax, &.{ .wide_score, .mask }, wide);
        try r.emit(.p, .narrow_bf16, &.{.probabilities}, packed_shape);
        try r.emit(.context, .attention_context, &.{ .p, .v }, packed_shape);
        try r.emit(.output, .unpack_heads, &.{ .context, .q_layout }, bf);
        const plan = try r.compile(&.{ .output, .probabilities });
        // Reuse K for context, Q for output and score for P.
        try plan.requireOrder(&.{ .score, .wide_score, .p, .context, .output });
        return plan;
    }
    try r.input(.dy, matrix);
    try r.input(.probabilities, wide);
    try r.emit(.dc, .pack_heads, &.{ .dy, .q_layout }, packed_shape);
    try r.emit(.v, .pack_heads, &.{ .raw_v, .kv_layout }, packed_shape);
    try r.emit(.p, .narrow_bf16, &.{.probabilities}, packed_shape);
    try r.emit(.dv, .attention_dv, &.{ .p, .dc }, packed_shape);
    try r.emit(.out_v, .unpack_heads, &.{ .dv, .kv_layout }, matrix);
    try r.emit(.dp, .attention_dp, &.{ .dc, .v }, packed_shape);
    try r.emit(.wide_dp, .widen_bf16, &.{.dp}, wide);
    try r.emit(.wide_ds, .scaled_softmax_vjp, &.{ .wide_dp, .probabilities, .q_layout }, wide);
    try r.emit(.ds, .narrow_bf16, &.{.wide_ds}, packed_shape);
    try r.emit(.k, .pack_heads, &.{ .raw_k, .kv_layout }, packed_shape);
    try r.emit(.q, .pack_heads, &.{ .raw_q, .q_layout }, packed_shape);
    try r.emit(.dk, .attention_dk, &.{ .ds, .q }, packed_shape);
    try r.emit(.out_k, .unpack_heads, &.{ .dk, .kv_layout }, matrix);
    try r.emit(.dq, .attention_dq, &.{ .ds, .k }, packed_shape);
    try r.emit(.out_q, .unpack_heads, &.{ .dq, .q_layout }, matrix);
    const plan = try r.compile(&.{ .out_q, .out_k, .out_v });
    // P/dP/dS, dC/K, Q/dQ and dV/dK/output Q each share storage.
    try plan.requireOrder(&.{ .dv, .dp, .wide_dp, .ds });
    try plan.requireOrder(&.{ .dp, .k });
    try plan.requireOrder(&.{ .out_v, .dk, .out_k, .dq, .out_q });
    return plan;
}

test "packed heads keep the wide tape and release repeated heads before workspace reuse" {
    const f = try packedHeads(std.testing.allocator, false);
    const b = try packedHeads(std.testing.allocator, true);
    try std.testing.expectEqual(9, f.len);
    try std.testing.expectEqual(15, b.len);
    try std.testing.expect(!f.steps()[6].retire[0]);
    try std.testing.expectEqual(PackedHeads.probabilities, b.steps()[7].args[1]);
    try std.testing.expect(b.steps()[5].retire[0]); // dC
    try std.testing.expect(b.steps()[11].retire[1]); // Q
    try std.testing.expectError(error.UnsafeWorkspaceOrder, b.requireOrder(&.{ .dq, .dk }));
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
    for (std.enums.values(BlockCheckpoint)) |mode| for ([_]bool{ false, true }) |backward| {
        const program = try checkpointedBlock(std.testing.allocator, backward, mode);
        var live = std.EnumSet(Block).initMany(&.{ .x, .input_norm, .mix, .post_norm, .gate_weight, .up_weight, .down_weight });
        const saved: []const Block = switch (mode) {
            .none => &.{},
            .residual => &.{.res},
            .full => &.{ .res, .gate, .up },
        };
        if (backward) for (saved) |input| live.insert(input);
        if (backward) live.insert(.dy);
        const borrowed = live;
        for (program.steps()) |step| {
            for (step.args[0..step.op.arity()]) |arg| try std.testing.expect(live.contains(arg));
            try std.testing.expect(!live.contains(step.dst));
            if (backward) try std.testing.expect(step.dst != .product and step.dst != .down);
            if (backward and mode != .none) try std.testing.expect(step.op != .mixer);
            if (backward and mode == .full) try std.testing.expect(step.op != .linear);
            live.insert(step.dst);
            for (step.args, step.retire) |arg, retire| if (retire) {
                try std.testing.expect(live.contains(arg) and !borrowed.contains(arg));
                live.remove(arg);
            };
        }
        try std.testing.expect(live.contains(if (backward) .dx else .output));
        for (saved) |input| try std.testing.expect(live.contains(input));
        const extra: usize = if (!backward) saved.len else 0;
        try std.testing.expectEqual(borrowed.count() + 1 + extra, live.count());
    };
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

/// Adapters materialized as a dense weight before the forward. The
/// optimizer receives separate FP32 gradients after all uses of W have
/// contributed to dW. Scaling each product after contraction preserves
/// the rounding order of the resident implementation.
pub const DenseAdapter = enum { base, left, right, scale, dw, adjustment, effective, da, scaled_a, db, scaled_b };

pub fn denseAdapter(a: Allocator, backward: bool) !Program(DenseAdapter) {
    var r = Region(DenseAdapter){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]DenseAdapter{ .left, .right, .dw }) |v| try r.input(v, matrix);
    try r.input(.base, binding);
    try r.input(.scale, binding);
    try r.emit(.adjustment, .matrix_product, &.{ .right, .left }, matrix);
    // Round to BF16 values in the FP32 product allocation.
    try r.emit(.effective, .add_low_rank_bf16, &.{ .adjustment, .base, .scale }, matrix);
    try r.emit(.da, .linear_weight_vjp, &.{ .right, .dw }, matrix);
    try r.emit(.scaled_a, .gradient_scale, &.{ .da, .scale }, matrix);
    try r.emit(.db, .linear, &.{ .dw, .left }, matrix);
    try r.emit(.scaled_b, .gradient_scale, &.{ .db, .scale }, matrix);
    return r.compile(if (backward) &.{ .scaled_a, .scaled_b } else &.{.effective});
}

test "materialized low rank adapter only contracts live factors in the required orientation" {
    const a = std.testing.allocator;
    const fwd = try denseAdapter(a, false);
    const vjp = try denseAdapter(a, true);
    try std.testing.expectEqual(2, fwd.len);
    try std.testing.expectEqual(4, vjp.len);
    try fwd.requireOrder(&.{ .adjustment, .effective });
    try vjp.requireOrder(&.{ .da, .scaled_a, .db, .scaled_b });
    try std.testing.expect(!fwd.steps()[1].retire[0]);
    try std.testing.expect(vjp.steps()[1].retire[0] and vjp.steps()[3].retire[0]);
    try std.testing.expectEqualSlices(DenseAdapter, &.{ .right, .left }, fwd.steps()[0].args[0..2]);
    try std.testing.expectEqualSlices(DenseAdapter, &.{ .right, .dw }, vjp.steps()[0].args[0..2]);
    try std.testing.expectEqualSlices(DenseAdapter, &.{ .dw, .left }, vjp.steps()[2].args[0..2]);
}

pub const Readout = enum { x, frozen, a, b, labels, policy, cached, base, rank, delta, seed, frozen_dx, dz, db, da, dx, combined };
pub const ReadoutMode = enum { score, weights, features, joint };

/// A frozen vocabulary projection still contributes an input VJP. Its
/// additive logits are a zero binding, overwritten with the mean loss seed.
pub fn frozenReadout(a: Allocator) !Program(Readout) {
    return frozenReadoutPlan(a, true);
}

/// Evaluation retains the loss but does not seed the preceding decoder.
pub fn frozenReadoutPlan(a: Allocator, backward: bool) !Program(Readout) {
    var r = Region(Readout){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.x, matrix);
    for ([_]Readout{ .frozen, .labels, .policy }) |v| try r.input(v, binding);
    try r.emit(.base, .frozen_projection, &.{ .x, .frozen }, matrix);
    try r.emit(.delta, .zeros_like, &.{.base}, matrix);
    try r.emit(.seed, .vocabulary_loss_vjp, &.{ .delta, .base, .labels, .policy }, bundle);
    if (!backward) return r.compile(&.{.seed});
    try r.emit(.frozen_dx, .frozen_projection_vjp, &.{ .seed, .frozen }, matrix);
    const plan = try r.compile(&.{ .seed, .frozen_dx });
    try plan.requireOrder(&.{ .base, .delta, .seed, .frozen_dx });
    return plan;
}

test "frozen vocabulary VJP keeps the seed and omits all adapter products" {
    const plan = try frozenReadout(std.testing.allocator);
    try std.testing.expectEqual(4, plan.steps().len);
    try std.testing.expectEqual(Readout.frozen_dx, plan.steps()[3].dst);
    const eval = try frozenReadoutPlan(std.testing.allocator, false);
    try std.testing.expectEqual(3, eval.steps().len);
    try std.testing.expectEqual(Readout.seed, eval.steps()[2].dst);
}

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
    const training = @import("training.zig");
    const Recorder = struct {
        region: *Region(Readout),
        pub fn project(self: @This(), _: training.Linear, dst: Readout, left: Readout, right: Readout) !void {
            try self.region.emit(dst, .linear, &.{ left, right }, matrix);
        }
        pub fn contract(self: @This(), comptime target: training.LowRank.Target, _: training.Linear.Product, dst: Readout, left: Readout, right: Readout) !void {
            const op: Op = switch (target) {
                .da, .db => .linear_weight_vjp,
                .dx, .dz => .linear_input_vjp,
            };
            try self.region.emit(dst, op, &.{ left, right }, matrix);
        }
    };
    try rule.forward(.{ .x = Readout.x, .a = Readout.a, .b = Readout.b, .z = Readout.rank, .delta = Readout.delta }, Recorder{ .region = &r });
    try r.emit(.seed, .vocabulary_loss_vjp, &.{ .delta, if (cached) .cached else .base, .labels, .policy }, bundle);
    try r.emit(.frozen_dx, .frozen_projection_vjp, &.{ .seed, .frozen }, matrix);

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

/// Lower to backends exposing one LoRA forward and one paired adapter
/// adjoint. Match the actual operands, not just the number of products.
/// Reject cached logits and feature gradients rather than silently losing
/// a requested output. Rows are dynamic at execution.
pub const FusedReadout = struct {
    pub const Stage = enum { frozen, adapter, loss, backward };
    stages: [4]Stage = undefined,
    len: usize = 0,

    pub fn steps(self: *const FusedReadout) []const Stage {
        return self.stages[0..self.len];
    }

    pub fn lower(plan: *const Program(Readout)) !FusedReadout {
        var out = FusedReadout{};
        var seen = std.EnumSet(Readout).initMany(&.{});
        for (plan.steps()) |step| {
            if (seen.contains(step.dst)) return error.UnsupportedReadoutFusion;
            const inputs: []const Readout = switch (step.dst) {
                .base => &.{ .x, .frozen },
                .rank => &.{ .x, .a },
                .delta => &.{ .rank, .b },
                .seed => &.{ .delta, .base, .labels, .policy },
                .dz => &.{ .seed, .b },
                .da => &.{ .dz, .x },
                .db => &.{ .seed, .rank },
                else => return error.UnsupportedReadoutFusion,
            };
            const op: Op = switch (step.dst) {
                .base => .frozen_projection,
                .rank, .delta => .linear,
                .seed => .vocabulary_loss_vjp,
                .dz => .linear_input_vjp,
                .da, .db => .linear_weight_vjp,
                else => unreachable,
            };
            if (step.op != op or !std.mem.eql(Readout, inputs, step.args[0..op.arity()])) return error.UnsupportedReadoutFusion;
            seen.insert(step.dst);
            const stage: Stage = switch (step.dst) {
                .base => .frozen,
                .delta => if (seen.contains(.base) and seen.contains(.rank)) .adapter else return error.UnsupportedReadoutFusion,
                .seed => if (seen.contains(.delta)) .loss else return error.UnsupportedReadoutFusion,
                .da, .db, .dz => blk: {
                    if (!seen.contains(.seed)) return error.UnsupportedReadoutFusion;
                    if (!seen.contains(.da) or !seen.contains(.db) or !seen.contains(.dz)) continue;
                    break :blk .backward;
                },
                .rank => continue,
                else => unreachable,
            };
            out.stages[out.len] = stage;
            out.len += 1;
        }
        if (!seen.contains(.seed) or (seen.count() != 4 and seen.count() != 7)) return error.UnsupportedReadoutFusion;
        return out;
    }
};

test "paired readout kernels consume exactly the score or both weight gradients" {
    const a = std.testing.allocator;
    const rule = @import("training.zig").LowRank{ .linear = .{ .rows = 1, .inputs = 8, .outputs = 16 }, .rank = 2 };
    const score = try FusedReadout.lower(&try readout(a, .score, false, rule));
    try std.testing.expectEqualSlices(FusedReadout.Stage, &.{ .frozen, .adapter, .loss }, score.steps());
    var plan = try readout(a, .weights, false, rule);
    const weights = try FusedReadout.lower(&plan);
    try std.testing.expectEqualSlices(FusedReadout.Stage, &.{ .frozen, .adapter, .loss, .backward }, weights.steps());
    plan.storage[1].args[1] = .b;
    try std.testing.expectError(error.UnsupportedReadoutFusion, FusedReadout.lower(&plan));
    try std.testing.expectError(error.UnsupportedReadoutFusion, FusedReadout.lower(&try readout(a, .joint, false, rule)));
    try std.testing.expectError(error.UnsupportedReadoutFusion, FusedReadout.lower(&try readout(a, .score, true, rule)));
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

/// A two-source controller. The bank binding carries the stream query,
/// and the normalization binding includes an optional prior destination
/// adjoint. The pair update publishes destination and message together.
pub const Controller = enum {
    input,
    bank,
    down,
    gain,
    forget,
    norm,
    dy,
    pair,
    hidden,
    gates,
    output,
    direct,
    d_gain,
    d_forget,
    sum,
    rank_grad,
    pair_grad,
    sources,
    bank_grad,
};
pub const ControllerMode = enum { forward, separate, grouped };

pub fn controller(a: Allocator, mode: ControllerMode) !Program(Controller) {
    var r = Region(Controller){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    for ([_]Controller{ .input, .bank, .norm, .dy }) |v| try r.input(v, binding);
    for ([_]Controller{ .down, .gain, .forget }) |v| try r.input(v, bf);
    try r.emit(.pair, .controller_pair, &.{ .input, .bank }, bundle);
    try r.emit(.hidden, .project_bf16, &.{ .pair, .down }, bf);
    try r.emit(.gates, .controller_gates, &.{ .hidden, .gain, .forget }, bundle);
    try r.emit(.output, .controller_blend, &.{ .pair, .gates, .norm }, bf);

    try r.emit(.direct, .controller_blend_vjp, &.{ .pair, .gates, .norm, .dy }, bundle);
    try r.emit(.d_gain, .project_input_vjp, &.{ .direct, .gain }, matrix);
    try r.emit(.d_forget, .project_input_vjp, &.{ .direct, .forget }, matrix);
    try r.emit(.sum, .accumulate, &.{ .d_gain, .d_forget }, matrix);
    try r.emit(.rank_grad, .narrow_bf16, &.{.sum}, bf);
    try r.emit(.pair_grad, .project_input_vjp, &.{ .rank_grad, .down }, matrix);
    try r.emit(.sources, .controller_pair_vjp, &.{ .direct, .pair, .pair_grad }, bundle);
    try r.emit(.bank_grad, .controller_message_vjp, &.{ .sources, .bank }, bundle);
    const program = try r.compile(switch (mode) {
        .forward => &.{.output},
        .separate => &.{ .sources, .bank_grad },
        .grouped => &.{.sources},
    });
    // The two projections share a conversion scratch. The classic BF16
    // schedule recycles the packed pair after the last down projection.
    if (mode != .forward) try program.requireOrder(&.{ .hidden, .direct, .d_gain, .d_forget, .sum, .rank_grad, .pair_grad, .sources });
    return program;
}

test "controller gradients preserve lane identity and prune deferred bank publication" {
    const a = std.testing.allocator;
    const fwd = try controller(a, .forward);
    const separate = try controller(a, .separate);
    const grouped = try controller(a, .grouped);
    try std.testing.expectEqual(4, fwd.len);
    try std.testing.expectEqual(Controller.output, fwd.steps()[3].dst);
    try std.testing.expectEqual(10, grouped.len);
    try std.testing.expectEqual(11, separate.len);
    for (separate.steps()[0..grouped.len], grouped.steps()) |x, y| {
        try std.testing.expectEqual(x.dst, y.dst);
        try std.testing.expectEqualDeep(x.args, y.args);
    }
    try std.testing.expectEqual(Controller.gain, grouped.steps()[4].args[1]);
    try std.testing.expectEqual(Controller.forget, grouped.steps()[5].args[1]);
    try std.testing.expectEqual(Controller.sources, grouped.steps()[9].dst);
    try std.testing.expectEqual(Controller.bank_grad, separate.steps()[10].dst);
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

/// One resident parameter slot. Each graph describes fresh logical
/// results. The lowering can update the first operand in place only after
/// verifying last use and exclusive storage. Moments are an ordered pair.
pub const Slot = enum { gradient, partial, factor, weights, moments, policy, saved, sum, mean, scaled, next };
pub const SlotPhase = enum { first, middle, last, clipped_update, update };

pub fn slotProgram(a: Allocator, phase: SlotPhase) !Program(Slot) {
    var r = Region(Slot){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.gradient, bundle);
    try r.input(.partial, bundle);
    try r.input(.factor, binding);
    try r.input(.weights, bundle);
    try r.input(.moments, bundle);
    try r.input(.policy, binding);
    // Preserve operand order and the destination on the final fold.
    try r.emit(.saved, .gradient_copy, &.{.gradient}, bundle);
    const final = phase == .last;
    try r.emit(.sum, .gradient_sum, if (final) &.{ .gradient, .partial } else &.{ .partial, .gradient }, bundle);
    try r.emit(.mean, .gradient_scale, &.{ .sum, .factor }, bundle);
    try r.emit(.scaled, .gradient_scale, &.{ .gradient, .factor }, bundle);
    try r.emit(.next, .adamw_f32, &.{ .weights, if (phase == .clipped_update) .scaled else .gradient, .moments, .policy }, bundle);
    const root: Slot = switch (phase) {
        .first => .saved,
        .middle => .sum,
        .last => .mean,
        .clipped_update, .update => .next,
    };
    const plan = try r.compile(&.{root});
    if (final) {
        try plan.requireOrder(&.{ .sum, .mean });
        if (!plan.steps()[1].retire[0]) return error.LiveTrainingInput;
    }
    if (phase == .clipped_update) {
        try plan.requireOrder(&.{ .scaled, .next });
        if (!plan.steps()[1].retire[1]) return error.LiveTrainingInput;
    }
    return plan;
}

/// Select the graph for a rank-local microbatch. The last result stays
/// in the caller's gradient for grouped reduction and clipping.
pub fn foldPhase(micro: usize, count: u32) !?SlotPhase {
    if (micro >= count) return error.InvalidMicrobatch;
    if (count == 1) return null;
    return if (micro == 0) .first else if (micro + 1 == count) .last else .middle;
}

test "resident FP32 slot prunes unused phases and keeps the final rounding boundary" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.InvalidMicrobatch, foldPhase(0, 0));
    try std.testing.expectError(error.InvalidMicrobatch, foldPhase(2, 2));
    try std.testing.expect(try foldPhase(0, 1) == null);
    for ([_]SlotPhase{ .first, .middle, .last }, 0..) |phase, i| try std.testing.expectEqual(phase, (try foldPhase(i, 3)).?);
    for (std.meta.tags(SlotPhase)) |phase| {
        const plan = try slotProgram(a, phase);
        const ops = plan.steps();
        try std.testing.expectEqual(if (phase == .last or phase == .clipped_update) @as(usize, 2) else 1, ops.len);
        switch (phase) {
            .first => try std.testing.expectEqual(Op.gradient_copy, ops[0].op),
            .middle => try std.testing.expectEqualSlices(Slot, &.{ .partial, .gradient }, ops[0].args[0..2]),
            .last => {
                try std.testing.expectEqualSlices(Slot, &.{ .gradient, .partial }, ops[0].args[0..2]);
                try std.testing.expectEqualSlices(Slot, &.{ .sum, .factor }, ops[1].args[0..2]);
                try std.testing.expect(ops[1].retire[0]);
            },
            .clipped_update => {
                try std.testing.expectEqualSlices(Slot, &.{ .gradient, .factor }, ops[0].args[0..2]);
                try std.testing.expectEqualSlices(Slot, &.{ .weights, .scaled, .moments, .policy }, &ops[1].args);
                try std.testing.expect(ops[1].retire[1]);
            },
            .update => try std.testing.expectEqualSlices(Slot, &.{ .weights, .gradient, .moments, .policy }, &ops[0].args),
        }
    }
}

pub const Retrieval = enum { embeddings, width, query_range, candidate_range, mask, targets, policy, normalized, queries, candidates, logits, loss, dq, dc, grad };

/// One prefix width of a weighted contrastive objective. The loss tuple
/// publishes row losses and a shared coefficient matrix. The two cotangents
/// are adjacent views of the same matrix for the normalization adjoint.
pub fn retrieval(a: Allocator, backward: bool) !Program(Retrieval) {
    var r = Region(Retrieval){ .graph = Graph.init(a) };
    defer r.graph.deinit();
    try r.input(.embeddings, matrix);
    for ([_]Retrieval{ .width, .query_range, .candidate_range, .mask, .targets, .policy }) |v| try r.input(v, binding);
    try r.emit(.normalized, .prefix_normalize, &.{ .embeddings, .width }, matrix);
    try r.emit(.queries, .row_view, &.{ .normalized, .query_range }, matrix);
    try r.emit(.candidates, .row_view, &.{ .normalized, .candidate_range }, matrix);
    try r.emit(.logits, .linear, &.{ .queries, .candidates }, matrix);
    try r.emit(.loss, .contrastive_loss_vjp, &.{ .logits, .mask, .targets, .policy }, bundle);
    try r.emit(.dq, .linear_input_vjp, &.{ .loss, .candidates }, matrix);
    try r.emit(.dc, .linear_weight_vjp, &.{ .loss, .queries }, matrix);
    try r.emit(.grad, .prefix_normalize_vjp, &.{ .dq, .dc, .embeddings, .width }, matrix);
    const plan = try r.compile(if (backward) &.{ .loss, .grad } else &.{.loss});
    // Logits share the packed gradient storage on device.
    for (plan.steps()) |step| if (step.dst == .loss and !step.retire[0]) return error.UnsafeWorkspaceOrder;
    return plan;
}

test "contrastive objective separates query and candidate views and shares coefficients" {
    const a = std.testing.allocator;
    const scores = try retrieval(a, false);
    const both = try retrieval(a, true);
    try std.testing.expectEqual(5, scores.len);
    try std.testing.expectEqual(8, both.len);
    try std.testing.expectEqualSlices(Retrieval, &.{ .queries, .candidates }, both.steps()[3].args[0..2]);
    try std.testing.expectEqualSlices(Retrieval, &.{ .loss, .candidates }, both.steps()[5].args[0..2]);
    try std.testing.expectEqualSlices(Retrieval, &.{ .loss, .queries }, both.steps()[6].args[0..2]);
    try std.testing.expect(!both.steps()[2].retire[0]);
    try std.testing.expect(!both.steps()[5].retire[1]);
    try std.testing.expect(!both.steps()[6].retire[1]);
    try std.testing.expect(both.steps()[4].retire[0]);
    try std.testing.expectEqual(Retrieval.grad, both.steps()[7].dst);
}
