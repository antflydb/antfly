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

    fn arity(op: Op) u8 {
        return switch (op) {
            .expand_block_scaled => 1,
            .softcap_gate_vjp, .scaled_softmax_vjp, .delta_gates, .gated_rms => 3,
            .delta_scan_vjp, .gated_rms_vjp, .delta_gates_vjp, .depthwise_l2_vjp => 4,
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
        const Step = struct { op: Op, dst: V, args: [4]V };
        storage: [capacity]Step = undefined,
        len: usize = 0,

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
                    .scaled_softmax, .scaled_softmax_vjp => 0,
                    .depthwise_l2_vjp => 3,
                    else => null,
                };
                if (destructive) |index| {
                    const src = n.inputs[index];
                    if (result.graph.node(src).op == .parameter or last[src] != id) return error.LiveTrainingInput;
                }
                const dst = names[id] orelse return error.UnboundTrainingInput;
                var args: [4]V = @splat(dst);
                for (n.getInputs(), 0..) |src, i| {
                    if (src >= id) return error.InvalidTrainingGraph;
                    args[i] = names[src] orelse return error.UnboundTrainingInput;
                }
                out.storage[out.len] = .{ .op = n.op.fused_training, .dst = dst, .args = args };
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
    for (forward.steps(), backward.steps()[0..5]) |left, right| try std.testing.expectEqualDeep(left, right);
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
