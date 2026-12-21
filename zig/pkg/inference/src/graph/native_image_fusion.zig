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

//! Final native inference rewrites. Preserve binding and output IDs. Only
//! bypass single-use intermediates, then recompute execution liveness.
const std = @import("std");
const graph = @import("ml").graph;
const Graph = graph.Graph;
const Shape = graph.Shape;
const Node = graph.Node;
const Id = graph.NodeId;
const nil = graph.null_node;

fn image(s: Shape) bool {
    if (s.rank() != 4 or s.dtype != .f32) return false;
    for (s.dims[0..4]) |dim| if (dim <= 0) return false;
    return true;
}

fn matches(s: Shape, target: Shape) bool {
    return image(s) and std.mem.eql(i64, s.dims[0..4], target.dims[0..4]);
}

fn channel(g: *const Graph, id: Id, shape: Shape, batched: bool) ?Id {
    const n = g.node(id);
    if (n.op != .broadcast_in_dim or n.num_inputs != 1 or !matches(n.output_shape, shape)) return null;
    const bc = n.op.broadcast_in_dim;
    if (bc.num_axes != 4 or !matches(bc.target_shape, shape) or !std.mem.eql(u8, bc.broadcast_axes[0..4], &.{ 0, 1, 2, 3 })) return null;
    const source = n.inputs[0];
    if (source >= id) return null;
    const s = g.node(source).output_shape;
    if (!image(s) or s.dim(1) != shape.dim(1) or s.dim(2) != 1 or s.dim(3) != 1) return null;
    if (s.dim(0) != 1 and !(batched and s.dim(0) == shape.dim(0))) return null;
    return source;
}

fn convolution(g: *const Graph, uses: []const u32, id: Id, shape: Shape) ?Node {
    const n = g.node(id);
    if (uses[id] != 1 or !matches(n.output_shape, shape)) return null;
    const attrs: graph.node.ConvPostAttrs = switch (n.op) {
        .fused_conv2d => |c| .{ .conv = c },
        .fused_conv2d_post => |p| if (p.activation == .none) p else return null,
        else => return null,
    };
    const c = attrs.conv;
    if (c.groups != 1 and !(c.groups == c.in_channels and c.groups == c.out_channels)) return null;
    if (n.num_inputs != (if (attrs.offset == .none) @as(u8, 3) else 4) or shape.dim(0) != c.batch or shape.dim(1) != c.out_channels) return null;
    if (!matches(g.node(n.inputs[0]).output_shape, Shape.init(.f32, &.{ c.batch, c.in_channels, c.height, c.width }))) return null;
    if (g.node(n.inputs[1]).output_shape.dtype != .f32 or g.node(n.inputs[2]).output_shape.dtype != .f32) return null;
    return .{ .op = .{ .fused_conv2d_post = attrs }, .inputs = n.inputs, .num_inputs = n.num_inputs, .output_shape = shape };
}

// Preserve each rounding in ((x - mean) * inv_std) * scale + bias.
// Reuse the now private arithmetic nodes to pack four tiny vectors. This
// keeps runtime parameters live, without rewriting or caching their values.
fn normalization(g: *Graph, uses: []const u32, add: Node) ?Node {
    const shape = add.output_shape;
    var vectors: [4]Id = undefined;
    var chain: [3]Id = undefined;
    vectors[3] = channel(g, add.inputs[1], shape, false) orelse return null;
    var id = add.inputs[0];
    for (0..3) |step| {
        const k = 2 - step;
        const n = g.node(id);
        if (uses[id] != 1 or n.num_inputs != 2 or !matches(n.output_shape, shape)) return null;
        if (if (k == 0) n.op != .sub else n.op != .mul) return null;
        chain[k] = id;
        vectors[k] = channel(g, n.inputs[1], shape, false) orelse return null;
        id = n.inputs[0];
    }
    var result = convolution(g, uses, id, shape) orelse return null;
    if (result.num_inputs != 3) return null;
    for (chain, 0..) |slot, k| {
        // The inverse standard deviation may have been scheduled after
        // subtraction. Never create a forward edge in a prepared program.
        if (vectors[k + 1] >= slot or (k == 0 and vectors[0] >= slot)) return null;
    }
    for (chain, 0..) |slot, k| {
        g.nodeMut(slot).* = .{
            .op = .{ .concat_prim = .{ .axis = 0 } },
            .inputs = .{ if (k == 0) vectors[0] else chain[k - 1], vectors[k + 1], nil, nil },
            .num_inputs = 2,
            .output_shape = Shape.init(.f32, &.{ @intCast(k + 2), shape.dim(1), 1, 1 }),
        };
    }
    result.op.fused_conv2d_post.offset = .normalization;
    result.inputs[3] = chain[2];
    result.num_inputs = 4;
    return result;
}

fn rewrite(g: *Graph, uses: []const u32, n: Node) ?Node {
    const s = n.output_shape;
    if (!image(s)) return null;
    if (n.num_inputs == 1) {
        switch (n.op) {
            .fused_relu, .fused_gelu_exact, .fused_hard_activation => {},
            else => return null,
        }
        var result = convolution(g, uses, n.inputs[0], s) orelse return null;
        result.op.fused_conv2d_post.activation = switch (n.op) {
            .fused_relu => .relu,
            .fused_gelu_exact => .gelu_exact,
            .fused_hard_activation => |hard| .{ .hard = hard },
            else => unreachable,
        };
        return result;
    }
    if (n.op != .add or n.num_inputs != 2) return null;
    for (0..2) |side| {
        const left = n.inputs[side];
        const right = n.inputs[1 - side];
        if (convolution(g, uses, left, s)) |conv| {
            if (conv.num_inputs != 3) continue;
            const bias = channel(g, right, s, false) orelse continue;
            var result = conv;
            result.inputs[3] = bias;
            result.num_inputs = 4;
            result.op.fused_conv2d_post.offset = if (side == 0) .add_last else .add_first;
            return result;
        }
        const mul = g.node(left);
        if (mul.op != .mul or mul.num_inputs != 2 or uses[left] != 1 or !matches(mul.output_shape, s) or !matches(g.node(right).output_shape, s)) continue;
        for (0..2) |factor| {
            if (mul.inputs[1 - factor] != right) continue;
            const gate = channel(g, mul.inputs[factor], s, true) orelse continue;
            return .{ .op = .{ .fused_channel_residual = .{ .gate_first = factor == 0, .product_first = side == 0 } }, .inputs = .{ right, gate, nil, nil }, .num_inputs = 2, .output_shape = s };
        }
    }
    return normalization(g, uses, n);
}

pub fn run(a: std.mem.Allocator, g: *Graph) !bool {
    // Avoid analysis allocations for non-vision graphs.
    for (g.nodes.items) |n| {
        if (n.op == .fused_conv2d or (n.op == .mul and image(n.output_shape))) break;
    } else return false;
    const reachable = try graph.passes.dce.computeReachable(a, g);
    defer a.free(reachable);
    const uses = try a.alloc(u32, g.nodeCount());
    defer a.free(uses);
    @memset(uses, 0);
    for (g.outputs.items) |out| uses[out] += 1;
    for (g.nodes.items, reachable) |*n, live| {
        if (!live) continue;
        for (n.getInputs()) |edge| if (edge != nil) {
            uses[edge] += 1;
        };
    }
    var changed = false;
    for (g.nodes.items, reachable) |*n, live| {
        if (!live) continue;
        if (rewrite(g, uses, n.*)) |result| {
            n.* = result;
            changed = true;
        }
    }
    return changed;
}

fn testBroadcast(g: *Graph, source: Id, s: Shape) !Id {
    return g.addNode(.{ .op = .{ .broadcast_in_dim = .{ .target_shape = s, .num_axes = 4, .broadcast_axes = .{ 0, 1, 2, 3, 0, 0, 0, 0 } } }, .inputs = .{ source, nil, nil, nil }, .num_inputs = 1, .output_shape = s });
}

test "native detector rewrites preserve shared and exported intermediates and reject wrong axes" {
    const a = std.testing.allocator;
    for (0..7) |mode| {
        var g = Graph.init(a);
        defer g.deinit();
        var b = graph.Builder.init(&g);
        const shape = Shape.init(.f32, &.{ 1, 2, 3, 5 });
        const x = try b.parameter("input", shape);
        const w = try b.parameter("weights", Shape.init(.f32, &.{ 2, 2, 1, 1 }));
        const bias = try b.parameter("bias", Shape.init(.f32, &.{2}));
        const scale = try b.parameter("scale", Shape.init(.f32, &.{ 1, 2, 1, 1 }));
        const gate = try testBroadcast(&g, scale, shape);
        if (mode == 2) g.nodeMut(gate).op.broadcast_in_dim.broadcast_axes[1] = 2;
        const conv = try g.addNode(.{ .op = .{ .fused_conv2d = .{ .batch = 1, .in_channels = 2, .out_channels = 2, .width = 5, .height = 3, .kernel_h = 1, .kernel_w = 1, .stride_h = 1, .stride_w = 1, .padding_h = 0, .padding_w = 0, .groups = 1 } }, .inputs = .{ x, w, bias, nil }, .num_inputs = 3, .output_shape = shape });
        if (mode == 1) try g.markOutput(conv);
        const product = try b.mul(gate, x);
        if (mode == 3) try g.markOutput(product);
        const residual = try b.add(x, product);
        try g.markOutput(residual);
        const add = if (mode >= 4) blk: {
            const centered = try b.sub(conv, gate);
            if (mode == 6) try g.markOutput(centered);
            break :blk try b.add(try b.mul(try b.mul(centered, gate), gate), gate);
        } else try b.add(gate, conv);
        if (mode == 5) try g.markOutput(add);
        const act = try g.addNode(.{ .op = .fused_gelu_exact, .inputs = .{ add, nil, nil, nil }, .num_inputs = 1, .output_shape = shape });
        try g.markOutput(act);
        _ = try run(a, &g);
        try std.testing.expectEqual(mode != 2 and mode != 3, g.node(residual).op == .fused_channel_residual);
        try std.testing.expectEqual(mode == 0 or mode == 3 or mode == 4, g.node(act).op == .fused_conv2d_post);
        if (mode == 4 or mode == 5) try std.testing.expect(g.node(add).op.fused_conv2d_post.offset == .normalization);
        if (mode == 6) try std.testing.expect(g.node(add).op == .add);
    }
}
