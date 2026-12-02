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
    entry: Id,
    covered: [9]Id = @splat(none),
    count: u8 = 0,
    operands: [12]Id = @splat(none),
    operand_count: u8 = 0,
    // dAfterA, dA, dB, dA.T, dB.T, optional transposed B.
    planes: [6]Id = @splat(none),
    rows: usize,
    rank: usize,
    input_width: usize,
    output_width: usize,
    b_only: bool,
    rhs_transposed: bool = false,
    elided: usize = 0,
    marks: [8]Id = @splat(none),
    pub fn covers(self: Plan, id: Id) bool {
        return std.mem.indexOfScalar(Id, self.covered[0..self.count], id) != null;
    }
    fn add(self: *Plan, id: Id) void {
        if (id != none and !self.covers(id)) {
            self.covered[self.count] = id;
            self.count += 1;
        }
    }
    fn dependency(self: *Plan, id: Id) void {
        if (id == none or self.covers(id) or std.mem.indexOfScalar(Id, self.operands[0..self.operand_count], id) != null) return;
        self.operands[self.operand_count] = id;
        self.operand_count += 1;
    }
    fn matrix(g: *const ml.graph.Graph, id: Id, rows: usize, cols: usize) bool {
        if (id == none or id >= g.nodeCount()) return false;
        const shape = g.node(id).output_shape;
        return shape.dtype == .f32 and shape.rank() == 2 and shape.dim(0) == rows and shape.dim(1) == cols;
    }
    pub fn fromPattern(g: *const ml.graph.Graph, f: anytype, pre_skipped: []const bool, private_rhs: bool, private_inner: bool) ?Plan {
        const full = comptime @hasField(@TypeOf(f), "grad_a_id");
        const adapter = comptime @hasField(@TypeOf(f), "rhs_source_id");
        var p = Plan{ .entry = f.d_after_a_id, .rows = f.rows, .rank = f.rank, .input_width = if (full) f.in_dim else 0, .output_width = f.out_dim, .b_only = !full };
        const original = if (adapter) f.rhs_source_id else f.lora_b_id;
        const rhs = if (adapter) f.rhs_transpose_id else f.b_transpose_id;
        const rhs_parent = g.node(rhs).inputs[0];
        // The actual graph may transpose B twice. Count the operations even for
        // square B: matching extents alone cannot establish the correct layout.
        const odd = rhs_parent == original;
        if (!odd and (g.node(rhs_parent).op != .transpose or g.node(rhs_parent).inputs[0] != original)) return null;
        p.planes[0] = f.d_after_a_id;
        p.add(f.d_after_a_id);
        if (full) {
            p.operands[0..4].* = .{ f.input_id, f.after_a_id, original, f.output_grad_id };
            p.operand_count = 4;
            p.planes[1..5].* = .{ f.grad_a_id, f.grad_b_id, f.grad_a_dot_id, f.grad_b_dot_id };
            p.marks[0..7].* = .{ f.grad_a_dot_id, f.grad_a_id, f.grad_b_dot_id, f.grad_b_id, f.input_transpose_id, f.after_a_transpose_id, rhs };
        } else {
            p.operands[0..3].* = .{ f.after_a_id, original, f.output_grad_id };
            p.operand_count = 3;
            p.planes[2] = f.grad_b_dot_id;
            p.marks[0..3].* = .{ f.grad_b_dot_id, f.after_a_transpose_id, rhs };
        }
        for (p.planes[0..5]) |id| p.add(id);
        for (p.marks) |id| {
            if (id == none) continue;
            p.elided += 1;
            if (g.node(id).op != .transpose or pre_skipped[id]) p.add(id);
        }
        if (private_rhs) p.add(rhs);
        if (!odd and private_inner and p.covers(rhs)) p.add(rhs_parent);
        if (odd) {
            if (p.covers(rhs)) {
                p.rhs_transposed = true;
                p.planes[5] = rhs;
            } else p.operands[if (full) @as(usize, 2) else 1] = rhs;
        }
        const b = p.operands[if (full) @as(usize, 2) else 1];
        if (!matrix(g, b, if (p.rhs_transposed) p.rank else p.output_width, if (p.rhs_transposed) p.output_width else p.rank) or
            !matrix(g, f.after_a_id, p.rows, p.rank) or !matrix(g, f.output_grad_id, p.rows, p.output_width) or
            (full and !matrix(g, f.input_id, p.rows, p.input_width))) return null;
        for (p.covered[0..p.count]) |id| for (g.node(id).getInputs()) |source| p.dependency(source);
        return p;
    }
    pub fn planeShape(p: Plan, i: usize) [2]usize {
        return switch (i) {
            0 => .{ p.rows, p.rank },
            1 => .{ p.rank, p.input_width },
            2 => if (p.b_only) .{ p.rank, p.output_width } else .{ p.output_width, p.rank },
            3 => .{ p.input_width, p.rank },
            4 => .{ p.rank, p.output_width },
            5 => .{ p.output_width, p.rank },
            else => unreachable,
        };
    }
    pub fn required(p: Plan, index: usize, escapes: bool) bool {
        return index <= 2 or (index == 5 and p.rhs_transposed) or escapes;
    }
};
