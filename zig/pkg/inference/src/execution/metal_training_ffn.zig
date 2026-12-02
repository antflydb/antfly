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

const std = @import("std");
const ml = @import("ml");
const Id = ml.graph.NodeId;
const none = ml.graph.null_node;

pub const Plan = struct {
    kind: enum { projection, forward, backward },
    entry: Id,
    covered: [8]Id = @splat(none),
    count: u8 = 0,
    operands: [6]Id = @splat(none),
    operand_count: u8,
    planes: [5]Id = @splat(none),
    rows: usize,
    hidden: usize,
    wide: usize,
    first_k: usize = 0,
    second_k: usize = 0,
    axes: [3]u32 = @splat(0),
    activation: u32 = 0,
    exact: bool = false,

    pub fn covers(p: Plan, id: Id) bool {
        return std.mem.indexOfScalar(Id, p.covered[0..p.count], id) != null;
    }
    fn add(p: *Plan, id: Id) void {
        if (id == none or p.covers(id)) return;
        p.covered[p.count] = id;
        p.count += 1;
    }

    fn dot(p: *Plan, g: *const ml.graph.Graph, id: Id, n: usize) ?struct { lhs: Id, rhs: Id, k: usize } {
        const node = g.node(id);
        const output = node.output_shape;
        if (node.op != .dot_general or node.num_inputs != 2 or output.dtype != .f32 or
            output.rank() != 2 or output.dim(0) != p.rows or output.dim(1) <= 0) return null;
        const attrs = node.op.dot_general;
        if (attrs.num_batch != 0 or attrs.num_contracting != 1 or attrs.lhs_contracting[0] != 1 or attrs.rhs_contracting[0] > 1) return null;
        const lhs = g.node(node.inputs[0]).output_shape;
        const rhs = g.node(node.inputs[1]);
        if (lhs.rank() != 2 or lhs.dtype != .f32 or lhs.dim(1) <= 0 or lhs.dim(0) != p.rows or rhs.output_shape.rank() != 2 or rhs.output_shape.dtype != .f32) return null;
        const axis = attrs.rhs_contracting[0];
        if (rhs.output_shape.dim(@intCast(axis)) != lhs.dim(1) or rhs.output_shape.dim(@intCast(1 - axis)) != output.dim(1)) return null;
        p.axes[n] = axis;
        var rhs_id = node.inputs[1];
        if (rhs.op == .transpose and rhs.op.transpose.num_axes == 2 and std.mem.eql(u8, rhs.op.transpose.perm[0..2], &.{ 1, 0 })) {
            p.add(rhs_id);
            rhs_id = rhs.inputs[0];
            p.axes[n] = 1 - axis;
        }
        return .{ .lhs = node.inputs[0], .rhs = rhs_id, .k = @intCast(lhs.dim(1)) };
    }
    pub fn backward(g: *const ml.graph.Graph, ffn: anytype) ?Plan {
        var p = Plan{ .kind = .backward, .entry = ffn.first_dot_id, .rows = ffn.rows, .hidden = ffn.hidden_size, .wide = ffn.intermediate_size, .exact = ffn.exact, .operand_count = 6 };
        p.planes = .{ ffn.first_dot_id, ffn.second_branch_dot_id, ffn.upstream_add_id, ffn.gelu_backward_id, ffn.output_dot_id };
        for (p.planes) |id| p.add(id);
        const a = p.dot(g, ffn.first_dot_id, 0) orelse return null;
        const b = p.dot(g, ffn.second_branch_dot_id, 1) orelse return null;
        const out = p.dot(g, ffn.output_dot_id, 2) orelse return null;
        p.operands = .{ a.lhs, a.rhs, b.lhs, b.rhs, g.node(ffn.gelu_backward_id).inputs[0], out.rhs };
        p.first_k = a.k;
        p.second_k = b.k;
        return p;
    }
    pub fn projection(g: *const ml.graph.Graph, dot_id: Id, add_id: Id, input: Id, weight: Id, bias: Id) ?Plan {
        const sum = g.node(add_id);
        if ((sum.op != .add and sum.op != .fused_elem_add) or sum.num_inputs != 2 or
            !((sum.inputs[0] == dot_id and sum.inputs[1] == bias) or (sum.inputs[1] == dot_id and sum.inputs[0] == bias))) return null;
        const shape = sum.output_shape;
        const offset = g.node(bias).output_shape;
        if (offset.dtype != .f32 or offset.rank() != 1 or shape.rank() != 2 or offset.dim(0) != shape.dim(1)) return null;
        if (shape.dtype != .f32 or shape.dim(0) <= 0 or shape.dim(1) <= 0 or
            !shape.eq(g.node(dot_id).output_shape)) return null;
        var p = Plan{ .kind = .projection, .entry = dot_id, .rows = @intCast(shape.dim(0)), .wide = @intCast(shape.dim(1)), .hidden = @intCast(shape.dim(1)), .operand_count = 3 };
        p.add(dot_id);
        p.add(add_id);
        const linear = p.dot(g, dot_id, 0) orelse return null;
        if (linear.lhs != input or linear.rhs != weight or p.axes[0] != 1) return null;
        p.first_k = linear.k;
        p.planes[0] = add_id;
        p.operands[0..3].* = .{ input, weight, bias };
        return p;
    }
    pub fn forward(g: *const ml.graph.Graph, ffn: anytype) ?Plan {
        if (ffn.first_lora != null or ffn.second_lora != null or ffn.activation_aux_id != none) return null;
        var p = Plan{ .kind = .forward, .entry = ffn.first_dot_id, .rows = ffn.rows, .hidden = ffn.output_size, .wide = ffn.intermediate_size, .activation = @backingInt(ffn.activation), .operand_count = 5 };
        for ([_]Id{ ffn.first_dot_id, ffn.first_add_id, ffn.gelu_id, ffn.output_dot_id, ffn.output_add_id }) |id| p.add(id);
        const a = p.dot(g, ffn.first_dot_id, 0) orelse return null;
        const b = p.dot(g, ffn.output_dot_id, 1) orelse return null;
        if (a.rhs != ffn.first_weight_id or b.rhs != ffn.second_weight_id or p.axes[0] != 1 or p.axes[1] != 1) return null;
        p.planes = .{ ffn.first_add_id, ffn.gelu_id, ffn.output_add_id, none, none };
        p.operands = .{ ffn.input_id, ffn.first_weight_id, ffn.first_bias_id, ffn.second_weight_id, ffn.second_bias_id, none };
        p.first_k = ffn.hidden_size;
        return p;
    }
};
