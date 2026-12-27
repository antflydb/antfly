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

//! Device-independent kernel identity and operand geometry. Descriptors carry
//! semantics and representation requirements; each target retains its schedules.
const std = @import("std");
const ml = @import("ml");
const CT = @import("../graph/backend_contracts.zig").CT;

/// Exact MAX span for synchronous matrix work. The caller supplies selected
/// role cardinality; model interpretation and execution policy remain adapters.
pub const NativeMatrixScratchGeometry = struct {
    bytes: usize = 0,
    matrix_roles: usize = 0,
};

pub const Unary = enum { negate, sqrt, rsqrt, exp, log, sin, cos, tanh, erf, abs, gelu, gelu_exact, relu, silu };
pub const Binary = enum { add, subtract, multiply, divide };
pub const ScalarProduct = struct {
    source_id: ml.graph.NodeId,
    scalar_id: ml.graph.NodeId,
    scale: f32,

    pub fn match(graph: *const ml.graph.Graph, id: ml.graph.NodeId, shape: ml.graph.Shape) ?ScalarProduct {
        if (id >= graph.nodeCount()) return null;
        const node = graph.node(id);
        if ((node.op != .mul and node.op != .fused_elem_multiply) or node.num_inputs < 2 or !node.output_shape.eq(shape)) return null;
        for (node.inputs[0..2], 0..) |scalar, index| {
            const scale = scalarConstantF32(graph, scalar) orelse continue;
            return .{ .source_id = node.inputs[1 - index], .scalar_id = scalar, .scale = scale };
        }
        return null;
    }
};

pub const F32ScaledAdd = struct {
    product: ml.graph.NodeId,
    source: ml.graph.NodeId,
    addend: ml.graph.NodeId,
    scalar: ml.graph.NodeId,
    scale: f32,
    rhs_product: ?ScalarProduct = null,

    pub fn match(graph: *const ml.graph.Graph, inputs: []const ml.graph.NodeId, shape: ml.graph.Shape, deferred: [2]bool) ?F32ScaledAdd {
        if (inputs.len != 2 or shape.dtype != .f32) return null;
        if (deferred[0] and deferred[1]) {
            const lhs = ScalarProduct.match(graph, inputs[0], shape) orelse return null;
            const rhs = ScalarProduct.match(graph, inputs[1], shape) orelse return null;
            if (lhs.source_id >= graph.nodeCount() or rhs.source_id >= graph.nodeCount()) return null;
            if (!graph.node(lhs.source_id).output_shape.eq(shape) or !graph.node(rhs.source_id).output_shape.eq(shape)) return null;
            return .{ .product = inputs[0], .source = lhs.source_id, .addend = rhs.source_id, .scalar = lhs.scalar_id, .scale = lhs.scale, .rhs_product = rhs };
        }
        for (inputs, 0..) |id, index| {
            if (!deferred[index] or deferred[1 - index]) continue;
            const mul = ScalarProduct.match(graph, id, shape) orelse continue;
            const addend = inputs[1 - index];
            if (addend >= graph.nodeCount() or !graph.node(addend).output_shape.eq(shape)) continue;
            if (mul.source_id < graph.nodeCount() and graph.node(mul.source_id).output_shape.eq(shape)) {
                return .{ .product = id, .source = mul.source_id, .addend = addend, .scalar = mul.scalar_id, .scale = mul.scale };
            }
        }
        return null;
    }
};

pub const F32Product = struct { node: ml.graph.NodeId, lhs_id: ml.graph.NodeId, rhs_id: ml.graph.NodeId };

pub const F32ProductAdd = union(enum) {
    single: struct { product: F32Product, addend: ml.graph.NodeId },
    pair: [2]F32Product,

    /// The caller supplies which products it has proved safe to elide. The
    /// original add order determines the order of the two-product kernel.
    pub fn match(graph: *const ml.graph.Graph, inputs: []const ml.graph.NodeId, shape: ml.graph.Shape, deferred: [2]bool) ?F32ProductAdd {
        if (inputs.len != 2) return null;
        const left = if (deferred[0]) sameShapeF32Product(graph, inputs[0], shape) else null;
        const right = if (deferred[1]) sameShapeF32Product(graph, inputs[1], shape) else null;
        if (left) |product| {
            if (right) |other| return .{ .pair = .{ product, other } };
            return .{ .single = .{ .product = product, .addend = inputs[1] } };
        }
        if (right) |product| return .{ .single = .{ .product = product, .addend = inputs[0] } };
        return null;
    }
};

/// Dense product geometry for the elementwise multiply-add schedules. Scalar
/// constants and nested products are handled by their separate schedules.
pub fn sameShapeF32Product(graph: *const ml.graph.Graph, node_id: ml.graph.NodeId, output_shape: ml.graph.Shape) ?F32Product {
    if (node_id == ml.graph.null_node or node_id >= graph.nodeCount()) return null;
    const node = graph.node(node_id);
    switch (node.op) {
        .mul, .fused_elem_multiply => {},
        else => return null,
    }
    if (!ml.graph.Shape.eq(node.output_shape, output_shape)) return null;
    if (node.output_shape.dtype != .f32 or node.num_inputs < 2) return null;
    const lhs_id = node.inputs[0];
    const rhs_id = node.inputs[1];
    if (lhs_id == ml.graph.null_node or rhs_id == ml.graph.null_node or lhs_id >= graph.nodeCount() or rhs_id >= graph.nodeCount()) return null;
    if (scalarConstantF32(graph, lhs_id) != null or scalarConstantF32(graph, rhs_id) != null) return null;
    if (!ml.graph.Shape.eq(graph.node(lhs_id).output_shape, output_shape)) return null;
    if (!ml.graph.Shape.eq(graph.node(rhs_id).output_shape, output_shape)) return null;
    if (isSameShapeElementwiseMul(graph, lhs_id, output_shape)) return null;
    if (isSameShapeElementwiseMul(graph, rhs_id, output_shape)) return null;
    return .{ .node = node_id, .lhs_id = lhs_id, .rhs_id = rhs_id };
}

fn isSameShapeElementwiseMul(graph: *const ml.graph.Graph, node_id: ml.graph.NodeId, output_shape: ml.graph.Shape) bool {
    if (node_id == ml.graph.null_node or node_id >= graph.nodeCount()) return false;
    const node = graph.node(node_id);
    switch (node.op) {
        .mul, .fused_elem_multiply => {},
        else => return false,
    }
    return ml.graph.Shape.eq(node.output_shape, output_shape);
}

pub fn scalarConstantF32(graph: *const ml.graph.Graph, node_id: ml.graph.NodeId) ?f32 {
    if (node_id == ml.graph.null_node or node_id >= graph.nodeCount()) return null;
    const node = graph.node(node_id);
    const attrs = switch (node.op) {
        .constant => |constant_attrs| constant_attrs,
        else => return null,
    };
    if (node.output_shape.dtype != .f32 or node.output_shape.rank() != 0 or attrs.data_len != 1) return null;
    const values = graph.constantDataAs(f32, attrs.data_offset, attrs.data_len);
    if (values.len != 1) return null;
    return values[0];
}

pub const Linear = struct {
    rows: u32,
    in_dim: u32,
    out_dim: u32,
    bias: bool,

    /// Logical dimensions shared with native launch adapters. Empty-tensor
    /// policy and storage/codec byte extents remain the caller's contract.
    pub fn init(rows: usize, in_dim: usize, out_dim: usize, bias: bool) error{DimensionOverflow}!Linear {
        return .{
            .rows = std.math.cast(u32, rows) orelse return error.DimensionOverflow,
            .in_dim = std.math.cast(u32, in_dim) orelse return error.DimensionOverflow,
            .out_dim = std.math.cast(u32, out_dim) orelse return error.DimensionOverflow,
            .bias = bias,
        };
    }
};
pub const Norm = struct { kind: enum { layer, rms }, dim: u32, eps: f32 };
pub const Softmax = struct { width: u32, logarithmic: bool };
pub const Rope = struct {
    seq_len: usize,
    head_dim: usize,
    rope_dim: usize,
    theta: f32,
    freq_scale: f32,
    position_offset: usize,
    consecutive_pairs: bool,
    total_chunks: usize,
    chunks_per_token: usize,

    pub inline fn init(shape: ?[]const i64, elements: usize, seq_len: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, position_offset: usize, consecutive_pairs: bool) error{InvalidRoPEInput}!Rope {
        if (seq_len == 0 or head_dim == 0 or rope_dim == 0 or rope_dim > head_dim or rope_dim % 2 != 0 or elements % head_dim != 0) return error.InvalidRoPEInput;
        const chunks = elements / head_dim;
        if (chunks % seq_len != 0) return error.InvalidRoPEInput;
        const per_token = kernel_geometry.ropeChunksPerToken(shape, chunks, seq_len, head_dim);
        if (per_token == 0) return error.InvalidRoPEInput;
        const result = Rope{ .seq_len = seq_len, .head_dim = head_dim, .rope_dim = rope_dim, .theta = theta, .freq_scale = freq_scale, .position_offset = position_offset, .consecutive_pairs = consecutive_pairs, .total_chunks = chunks, .chunks_per_token = per_token };
        return result.withPosition(position_offset);
    }
    pub inline fn withPosition(self: Rope, offset: usize) error{InvalidRoPEInput}!Rope {
        if (self.seq_len == 0) return error.InvalidRoPEInput;
        if (offset > std.math.maxInt(usize) - (self.seq_len - 1)) return error.InvalidRoPEInput;
        var result = self;
        result.position_offset = offset;
        return result;
    }
    pub inline fn valid(self: Rope, shape: []const i64, elements: usize) bool {
        const expected = init(shape, elements, self.seq_len, self.head_dim, self.rope_dim, self.theta, self.freq_scale, self.position_offset, self.consecutive_pairs) catch return false;
        return expected.total_chunks == self.total_chunks and expected.chunks_per_token == self.chunks_per_token;
    }
    pub inline fn positionAt(self: Rope, chunk: usize) usize {
        return self.position_offset + ((chunk / self.chunks_per_token) % self.seq_len);
    }
};

pub const kernel_geometry = @import("kernel_geometry.zig");
pub const ReductionMode = kernel_geometry.ReductionMode;
pub const ReductionGeometry = kernel_geometry.ReductionGeometry;
pub const Dot = kernel_geometry.BatchedDotGeneralPlan;
pub const Reduction = struct { mode: ReductionMode, geometry: ReductionGeometry };
pub const Layout = struct {
    axes: [8]u32,
    input_rank: u8,
    output_rank: u8,

    pub fn transpose(input: []const i64, output: []const i64, permutation: []const u8) !Layout {
        var resolved: [8]i64 = undefined;
        try kernel_geometry.transposeShape(input, permutation, &resolved);
        if (!std.mem.eql(i64, resolved[0..input.len], output)) return error.InvalidShape;
        var result = Layout{ .axes = @splat(0), .input_rank = @intCast(input.len), .output_rank = @intCast(output.len) };
        for (permutation, 0..) |axis, i| result.axes[i] = axis;
        return result;
    }
};

/// Convert admitted descriptor dimensions at the native API boundary. Keep
/// only logical shapes in descriptors; no cached copy of every target's wires.
pub inline fn nativeDimensions(comptime T: type, shape: ml.graph.Shape) [8]T {
    var dimensions: [8]T = @splat(1);
    for (shape.dims[0..shape.rank()], 0..) |dim, axis| dimensions[axis] = @intCast(dim);
    return dimensions;
}
/// Only normalized logical coordinates are retained; target wire arrays and
/// coalesced affine maps are derived by the actual native consumer.
pub const Slice = struct {
    starts: [8]u32 = @splat(0),
    steps: [8]u32 = @splat(1),

    pub fn init(input: []const i64, output: []const i64, starts: []const i64, limits: []const i64, steps: []const i64) !Slice {
        if (input.len > 8 or output.len != input.len or starts.len != input.len or limits.len != input.len or steps.len != input.len) return error.InvalidShape;
        var result = Slice{};
        for (input, 0..) |dim, axis| {
            if (dim <= 0 or steps[axis] > std.math.maxInt(u32)) return error.InvalidShape;
            const map = try kernel_geometry.SliceAxis.init(true, dim, starts[axis], limits[axis], steps[axis], false);
            if (map.size != output[axis] or map.size <= 0) return error.InvalidShape;
            result.starts[axis] = std.math.cast(u32, map.start) orelse return error.InvalidShape;
            result.steps[axis] = std.math.cast(u32, map.stride) orelse return error.InvalidShape;
        }
        return result;
    }

    pub fn plan(self: Slice, input: ml.graph.Shape, output: ml.graph.Shape) !@import("slice_plan.zig").Plan {
        if (input.rank() != output.rank()) return error.InvalidShape;
        var starts: [8]i64 = undefined;
        var limits: [8]i64 = undefined;
        var steps: [8]i64 = undefined;
        const rank = input.rank();
        for (0..rank) |axis| {
            if (self.steps[axis] == 0 or output.dims[axis] <= 0) return error.InvalidShape;
            starts[axis] = self.starts[axis];
            steps[axis] = self.steps[axis];
            limits[axis] = try std.math.add(i64, starts[axis], try std.math.add(i64, try std.math.mul(i64, output.dims[axis] - 1, steps[axis]), 1));
        }
        return @import("slice_plan.zig").Plan.init(input.dims[0..rank], starts[0..rank], limits[0..rank], steps[0..rank], input.dims[0..rank]);
    }
};
pub const Gather = struct {
    axis: u8,
    geometry: kernel_geometry.GatherAxis,

    pub fn matchesOutput(self: Gather, input: ml.graph.Shape, indices: ml.graph.Shape, output: ml.graph.Shape) bool {
        const input_dims = input.dims[0..input.rank()];
        const output_dims = output.dims[0..output.rank()];
        var expected: [8]i64 = undefined;
        if (kernel_geometry.gatherShape(input_dims, indices.dims[0..indices.rank()], self.axis, &expected)) |rank| {
            if (std.mem.eql(i64, expected[0..rank], output_dims)) return true;
        } else |_| {}
        // Older graphs explicitly publish a flattened singleton index.
        if (indices.rank() <= 1 or indices.numElements() != 1) return false;
        const rank = kernel_geometry.gatherShape(input_dims, &.{1}, self.axis, &expected) catch return false;
        return std.mem.eql(i64, expected[0..rank], output_dims);
    }
};
/// Rank-two input plus a column bias, independent of add operand order.
fn columnBiasMatrix(output: ml.graph.Shape, inputs: []const ml.graph.Shape) ?usize {
    if (output.dtype != .f32 or output.rank() != 2 or inputs.len != 2) return null;
    for (0..2) |matrix| {
        const bias = inputs[1 - matrix];
        if (inputs[matrix].eq(output) and bias.dtype == .f32 and bias.rank() == 1 and bias.dim(0) == output.dim(1)) return matrix;
    }
    return null;
}

pub const MatrixColumnBias = struct {
    matrix: ml.graph.NodeId,
    bias: ml.graph.NodeId,
    matrix_shape: ml.graph.Shape,

    pub fn match(graph: *const ml.graph.Graph, id: ml.graph.NodeId) ?MatrixColumnBias {
        if (id >= graph.nodeCount()) return null;
        const node = graph.node(id);
        if (node.op != .add or node.num_inputs != 2) return null;
        const lhs = node.inputs[0];
        const rhs = node.inputs[1];
        if (lhs >= graph.nodeCount() or rhs >= graph.nodeCount()) return null;
        const lhs_shape = graph.node(lhs).output_shape;
        const rhs_shape = graph.node(rhs).output_shape;
        if (lhs_shape.rank() == 2 and rhs_shape.rank() == 1 and lhs_shape.dims[1] == rhs_shape.dims[0])
            return .{ .matrix = lhs, .bias = rhs, .matrix_shape = lhs_shape };
        if (rhs_shape.rank() == 2 and lhs_shape.rank() == 1 and rhs_shape.dims[1] == lhs_shape.dims[0])
            return .{ .matrix = rhs, .bias = lhs, .matrix_shape = rhs_shape };
        return null;
    }
};

/// The generated F32 kernel adds the bias only for valid gathered rows.
pub const GatherAddBias = struct {
    producer: ml.graph.NodeId,
    inputs: [3]ml.graph.NodeId,
    rows: usize,
    cols: usize,
    index_count: usize,
    output_shape: ml.graph.Shape,

    pub fn match(graph: *const ml.graph.Graph, id: ml.graph.NodeId) ?GatherAddBias {
        if (id >= graph.nodeCount()) return null;
        const node = graph.node(id);
        if (node.op != .gather or node.num_inputs != 2 or node.op.gather.axis != 0) return null;
        const descriptor = lower(graph, id) orelse return null;
        const biased = MatrixColumnBias.match(graph, node.inputs[0]) orelse return null;
        const shape = biased.matrix_shape;
        if (shape.dtype != .f32 or graph.node(biased.bias).output_shape.dtype != .f32 or
            !descriptor.input_shapes[0].eq(shape) or descriptor.input_shapes[1].dtype != .f32 or
            descriptor.output_shape.dtype != .f32 or shape.dims[0] <= 0 or shape.dims[0] > std.math.maxInt(i32) or shape.dims[1] <= 0 or
            (shape.numElements() orelse return null) > std.math.maxInt(u32)) return null;
        const count = std.math.cast(u32, descriptor.input_shapes[1].numElements() orelse return null) orelse return null;
        if (count == 0) return null;
        return .{
            .producer = node.inputs[0],
            .inputs = .{ biased.matrix, biased.bias, node.inputs[1] },
            .rows = @intCast(shape.dims[0]),
            .cols = @intCast(shape.dims[1]),
            .index_count = count,
            .output_shape = descriptor.output_shape,
        };
    }
};
/// Cold, value-only geometry authored only by the complete Native decoder.
/// Generic lower() deliberately never constructs this operation: ordinary
/// causal attention must preserve its original target route.
pub const PagedAttention = struct {
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    layer_index: u32,
    pub fn valid(self: PagedAttention, descriptor: *const Descriptor) bool {
        if (self.num_heads == 0 or self.num_kv_heads == 0 or self.head_dim == 0 or self.num_heads % self.num_kv_heads != 0 or descriptor.input_count != 3) return false;
        const q = std.math.cast(i64, std.math.mul(usize, self.num_heads, self.head_dim) catch return false) orelse return false;
        const kv = std.math.cast(i64, std.math.mul(usize, self.num_kv_heads, self.head_dim) catch return false) orelse return false;
        if (descriptor.output_shape.dtype != .f32 or descriptor.output_shape.numElements() != q) return false;
        for (descriptor.input_shapes, 0..) |shape, index| {
            if (shape.dtype != .f32 or shape.numElements() != (if (index == 0) q else kv)) return false;
        }
        return true;
    }
};

/// Authored single-query dense attention over an exact live prefix of cold
/// capacity planes. Generic graph lowering never invents this operation.
pub const DenseAttentionPrefix = struct {
    num_heads: u32,
    head_dim: u32,
    max_key_rows: u32,
    /// The runtime binds the live extent but cannot supply a key mask.
    all_keys_visible: bool = false,

    pub fn valid(self: @This(), descriptor: *const Descriptor) bool {
        return self.validWithKvDType(descriptor, .f32);
    }

    /// Half key and value planes (a cross-attention cache kept at half the
    /// bytes) with F32 queries and output; K and V share one dtype.
    pub fn validWithKvDType(self: @This(), descriptor: *const Descriptor, kv_dtype: ml.graph.DType) bool {
        if (kv_dtype != .f32 and kv_dtype != .f16) return false;
        if (self.num_heads == 0 or self.head_dim == 0 or self.max_key_rows == 0 or descriptor.input_count != 3) return false;
        const width = std.math.mul(i64, self.num_heads, self.head_dim) catch return false;
        if (descriptor.output_shape.dtype != .f32 or descriptor.output_shape.rank() != 2 or descriptor.output_shape.dims[0] != 1 or descriptor.output_shape.dims[1] != width) return false;
        for (descriptor.input_shapes[0..3], 0..) |shape, index| {
            if (shape.numElements() == null or shape.dtype != (if (index == 0) .f32 else kv_dtype) or shape.rank() != 2 or shape.dims[0] != (if (index == 0) @as(i64, 1) else @as(i64, self.max_key_rows)) or shape.dims[1] != width) return false;
            const count = std.math.cast(usize, shape.numElements().?) orelse return false;
            _ = std.math.mul(usize, count, @sizeOf(f32)) catch return false;
        }
        _ = std.math.mul(usize, self.max_key_rows, @sizeOf(f32)) catch return false;
        return true;
    }
};

/// Authored exact static multi-query attention. Initial causal rows are
/// fresh Q/K/V, never a live-prefix reinterpretation or padded capacity plane.
pub const DenseAttentionRows = struct {
    pub const Kind = enum { causal, cross };
    kind: Kind,
    query_rows: u32,
    key_rows: u32,
    num_heads: u32,
    head_dim: u32,
    all_keys_visible: bool = false,
    /// Zero retains the authored equal-head contract. Explicit KV heads name
    /// a functional grouped-query program with an exact static key extent.
    num_kv_heads: u32 = 0,
    sliding_window: u32 = 0,

    pub fn isGroupedCausalSuffix(self: @This()) bool {
        return self.kind == .causal and self.num_kv_heads != 0 and self.query_rows < self.key_rows;
    }

    pub fn valid(self: @This(), descriptor: *const Descriptor) bool {
        return self.validWithKvDType(descriptor, .f32);
    }

    pub fn validWithKvDType(self: @This(), descriptor: *const Descriptor, kv_dtype: ml.graph.DType) bool {
        if (kv_dtype != .f32 and (kv_dtype != .f16 or self.kind != .cross)) return false;
        if (self.query_rows == 0 or self.key_rows == 0 or self.num_heads == 0 or self.head_dim == 0 or descriptor.input_count != 3) return false;
        if (self.num_kv_heads == 0) {
            if (self.sliding_window != 0 or (self.kind == .causal and self.query_rows != self.key_rows)) return false;
        } else if (self.kind != .causal or self.num_heads % self.num_kv_heads != 0 or self.query_rows > self.key_rows) return false;
        const width = std.math.mul(i64, self.num_heads, self.head_dim) catch return false;
        if (descriptor.output_shape.dtype != .f32 or descriptor.output_shape.rank() != 2 or descriptor.output_shape.dims[0] != self.query_rows or descriptor.output_shape.dims[1] != width) return false;
        const key_width = std.math.mul(i64, if (self.num_kv_heads == 0) self.num_heads else self.num_kv_heads, self.head_dim) catch return false;
        for (descriptor.input_shapes[0..3], 0..) |shape, i| {
            if (shape.dtype != (if (i == 0) .f32 else kv_dtype) or shape.rank() != 2 or shape.dims[0] != (if (i == 0) self.query_rows else self.key_rows) or shape.dims[1] != (if (i == 0) width else key_width)) return false;
            const count = shape.numElements() orelse return false;
            _ = std.math.mul(usize, std.math.cast(usize, count) orelse return false, shape.dtype.byteSize()) catch return false;
        }
        return true;
    }
};

pub const Operation = union(enum) { transpose: Layout, broadcast: Layout, unary: Unary, binary: Binary, gelu_backward: struct { exact: bool }, add_mul_scalar: ml.graph.node.ScalarResidualAttrs, linear: Linear, norm: Norm, softmax: Softmax, rope: Rope, reduction: Reduction, dot: Dot, concat: kernel_geometry.ConcatAxis, slice: Slice, gather: Gather, paged_attention: PagedAttention, dense_attention_prefix: DenseAttentionPrefix, dense_attention_rows: DenseAttentionRows };

pub const HeadMajorAttention = struct {
    query_rows: u32,
    key_rows: u32,
    batch_heads: u32,
    heads: u32,
    head_dim: u32,
    score_scale: f32,
    key_contract_last: bool,
    bias_strides: [4]u32,
    inputs: [4]ml.graph.NodeId,
    input_shapes: [4]ml.graph.Shape,
    input_count: usize,
    covered: [4]ml.graph.NodeId,
    covered_count: usize,
};

/// Recognize a unit-scale score dot, optional additive bias, row softmax,
/// and value dot. Both dots must agree on head-major batch axes.
pub fn headMajorUnitAttention(graph: *const ml.graph.Graph, output: ml.graph.NodeId) ?HeadMajorAttention {
    const value_dot = lower(graph, output) orelse return null;
    if (value_dot.operation != .dot) return null;
    const pv = value_dot.operation.dot;
    const rank = value_dot.output_shape.rank();
    if (rank != 4 or !pv.lhs_contract_last or pv.rhs_contract_last) return null;
    const dot_node = graph.node(output);
    const prob_id = dot_node.inputs[0];
    const softmax = lower(graph, prob_id) orelse return null;
    if (softmax.operation != .softmax or softmax.operation.softmax.logarithmic) return null;
    const softmax_input = graph.node(prob_id).inputs[0];
    const add = graph.node(softmax_input);
    const biased = add.op == .add or add.op == .fused_elem_add;
    if (biased and (add.num_inputs != 2 or !add.output_shape.eq(softmax.output_shape))) return null;
    if (biased) for (add.getInputs()) |input| {
        if (input == ml.graph.null_node or input >= graph.nodeCount()) return null;
    };
    const score_id = if (biased) score: {
        const a_is_dot = graph.node(add.inputs[0]).op == .dot_general;
        const b_is_dot = graph.node(add.inputs[1]).op == .dot_general;
        if (a_is_dot == b_is_dot) return null;
        break :score add.inputs[@intFromBool(b_is_dot)];
    } else softmax_input;
    const scores = lower(graph, score_id) orelse return null;
    if (scores.operation != .dot or scores.output_shape.rank() != rank or
        !scores.output_shape.eq(softmax.output_shape)) return null;
    const qk = scores.operation.dot;
    if (!qk.lhs_contract_last or qk.batch_count != pv.batch_count or
        qk.m != pv.m or qk.n != pv.k or qk.k != pv.n) return null;
    // These exact leading dimensions are checked by each canonical dot plan.
    for (0..2) |axis| if (scores.output_shape.dims[axis] != value_dot.output_shape.dims[axis]) return null;
    var result = HeadMajorAttention{
        .query_rows = @intCast(qk.m),
        .key_rows = @intCast(qk.n),
        .batch_heads = @intCast(qk.batch_count),
        .heads = @intCast(scores.output_shape.dim(1)),
        .head_dim = @intCast(qk.k),
        .score_scale = 1.0,
        .key_contract_last = qk.rhs_contract_last,
        .bias_strides = @splat(0),
        .inputs = .{ graph.node(score_id).inputs[0], graph.node(score_id).inputs[1], dot_node.inputs[1], ml.graph.null_node },
        .input_shapes = .{ scores.input_shapes[0], scores.input_shapes[1], value_dot.input_shapes[1], ml.graph.Shape.scalar(.f32) },
        .input_count = if (biased) 4 else 3,
        .covered = if (biased) .{ score_id, softmax_input, prob_id, output } else .{ score_id, prob_id, output, ml.graph.null_node },
        .covered_count = if (biased) 4 else 3,
    };
    if (biased) {
        const bias_id = if (score_id == add.inputs[0]) add.inputs[1] else add.inputs[0];
        const bias = graph.node(bias_id).output_shape;
        if (bias.dtype != .f32 or bias.rank() > 4) return null;
        var stride: u32 = 1;
        for (0..bias.rank()) |offset| {
            const bias_axis = bias.rank() - 1 - offset;
            const score_axis = 3 - offset;
            const dim = bias.dims[bias_axis];
            if (dim == 1) continue;
            if (dim <= 0 or dim != scores.output_shape.dims[score_axis]) return null;
            result.bias_strides[score_axis] = stride;
            stride = std.math.mul(u32, stride, @intCast(dim)) catch return null;
        }
        result.inputs[3] = bias_id;
        result.input_shapes[3] = bias;
    }
    return result;
}

/// An F32 row-major projection whose sole consumer can publish its
/// activation directly. The route must prove the covered edges are private.
pub const ProjectionRelu = struct {
    dot: Descriptor,
    inputs: [2]ml.graph.NodeId,
    covered: [3]ml.graph.NodeId,
    count: usize,
};

pub fn projectionRelu(graph: *const ml.graph.Graph, output: ml.graph.NodeId) ?ProjectionRelu {
    const relu_node = graph.node(output);
    if (relu_node.op != .fused_relu or relu_node.num_inputs != 1 or relu_node.output_shape.dtype != .f32) return null;
    const source = relu_node.inputs[0];
    if (source == ml.graph.null_node or source >= graph.nodeCount()) return null;
    const source_node = graph.node(source);
    if (!source_node.output_shape.eq(relu_node.output_shape)) return null;
    const reshaped = source_node.op == .reshape and source_node.num_inputs == 1;
    const dot_id = if (reshaped) source_node.inputs[0] else source;
    if (dot_id == ml.graph.null_node or dot_id >= graph.nodeCount()) return null;
    const dot = lower(graph, dot_id) orelse return null;
    if (dot.operation != .dot or dot.input_shapes[0].rank() != 2 or dot.input_shapes[1].rank() != 2 or
        !dot.operation.dot.lhs_contract_last or dot.operation.dot.rhs_contract_last or
        relu_node.output_shape.numElements() != dot.output_shape.numElements()) return null;
    const node = graph.node(dot_id);
    return .{
        .dot = dot,
        .inputs = .{ node.inputs[0], node.inputs[1] },
        .covered = if (reshaped) .{ dot_id, source, output } else .{ dot_id, output, ml.graph.null_node },
        .count = if (reshaped) 3 else 2,
    };
}

/// Value-only semantics for original independent, fused-pair, and grouped QKV
/// projection heads. It never owns a CT, prepared slot, or execution policy.
pub const ProjectionHead = struct {
    form: enum { independent, pair, grouped_qkv },
    transposed_weights: bool = false,
    count: u8,
    input: ml.graph.NodeId,
    weights: [3]ml.graph.NodeId = @splat(ml.graph.null_node),
    biases: [3]ml.graph.NodeId = @splat(ml.graph.null_node),
    outputs: [3]ml.graph.NodeId = @splat(ml.graph.null_node),
    covered: [6]ml.graph.NodeId = @splat(ml.graph.null_node),
    covered_count: u8 = 0,
    entry: ml.graph.NodeId,
    linears: [3]Descriptor = undefined,

    pub fn hasDistinctF32Sources(head: *const ProjectionHead) bool {
        for (head.linears[0..head.count], 0..) |linear, index| {
            if (linear.output_shape.dtype != .f32 or linear.input_shapes[0].dtype != .f32 or linear.input_shapes[1].dtype != .f32) return false;
            for (head.weights[0..index]) |prior| if (prior == head.weights[index]) return false;
        }
        return true;
    }

    fn append(self: *@This(), node: ml.graph.NodeId) bool {
        if (std.mem.indexOfScalar(ml.graph.NodeId, self.covered[0..self.covered_count], node) != null) return true;
        if (self.covered_count == self.covered.len) return false;
        self.covered[self.covered_count] = node;
        self.covered_count += 1;
        return true;
    }
    fn source(self: *@This(), graph: *const ml.graph.Graph, index: usize, weight: ml.graph.NodeId, output: ml.graph.NodeId, rows: usize, width: usize, columns: usize, strict_shapes: bool) bool {
        const input_shape = graph.node(self.input).output_shape;
        const weight_shape = graph.node(weight).output_shape;
        const output_shape = graph.node(output).output_shape;
        // Legacy grouped execution flattens its activation using explicit
        // rows/in_dim. Preserve that broader structural contract; only a
        // complete assigned head requires exact rank-two physical geometry.
        if (weight_shape.rank() < 2 or weight_shape.dim(0) != columns or weight_shape.dim(1) != width or graph.node(weight).op != .parameter) return false;
        if (strict_shapes and (input_shape.rank() != 2 or weight_shape.rank() != 2 or output_shape.rank() != 2 or
            input_shape.dim(0) != rows or input_shape.dim(1) != width or output_shape.dim(0) != rows or output_shape.dim(1) != columns)) return false;
        const geometry = Linear.init(rows, width, columns, false) catch return false;
        if (rows == 0 or width == 0 or columns == 0) return false;
        self.weights[index] = weight;
        self.outputs[index] = output;
        self.linears[index] = .{ .operation = .{ .linear = geometry }, .output_shape = output_shape, .input_shapes = .{ input_shape, weight_shape, undefined }, .input_count = 2 };
        return true;
    }
};

fn projectionConcatLeaves(graph: *const ml.graph.Graph, node: ml.graph.NodeId, result: *ProjectionHead, leaves: *[3]ml.graph.NodeId, count: *usize) bool {
    const current = graph.node(node);
    if (current.op == .parameter) {
        if (count.* == leaves.len) return false;
        leaves[count.*] = node;
        count.* += 1;
        return true;
    }
    if (current.op != .concat_prim or current.op.concat_prim.axis != 0 or current.getInputs().len != 2 or
        std.mem.indexOfScalar(ml.graph.NodeId, result.covered[0..result.covered_count], node) != null or !result.append(node)) return false;
    return projectionConcatLeaves(graph, current.inputs[0], result, leaves, count) and projectionConcatLeaves(graph, current.inputs[1], result, leaves, count);
}

/// Structural authority shared with the original grouped-QKV compatibility
/// matcher. Execution values, liveness, scheduling and backend policy remain
/// obligations of the receiving owner.
pub const ProjectionSliceSelection = struct {
    strict_shapes: bool = false,
    context: *anyopaque,
    find: *const fn (*anyopaque, ml.graph.NodeId, usize, usize) ?ml.graph.NodeId,
};

/// Infer contiguous widths [Q, KV, KV] from any full-row output slice of
/// the packed projection. The caller proves all three consumers and liveness.
pub fn packedProjectionSplit(graph: *const ml.graph.Graph, producer: ml.graph.NodeId, consumer: ml.graph.NodeId) ?struct { q: usize, kv: usize } {
    if (producer >= graph.nodeCount() or consumer >= graph.nodeCount()) return null;
    const node = graph.node(consumer);
    if (node.op != .slice or node.op.slice.num_axes != 2 or graph.node(producer).output_shape.rank() != 2) return null;
    const total = std.math.cast(usize, graph.node(producer).output_shape.dim(1)) orelse return null;
    const start = std.math.cast(usize, node.op.slice.starts[1]) orelse return null;
    const end = std.math.cast(usize, node.op.slice.limits[1]) orelse return null;
    if (end <= start or end > total or !projectionSliceMatches(graph, consumer, producer, start, end)) return null;
    const kv = if (start == 0) (total - end) / 2 else end - start;
    if (kv == 0 or kv > (total - 1) / 2) return null;
    const q = total - 2 * kv;
    if (start == 0 and end == q or start == q and end == q + kv or start == q + kv and end == total) return .{ .q = q, .kv = kv };
    return null;
}

pub fn projectionSliceMatches(graph: *const ml.graph.Graph, id: ml.graph.NodeId, linear: ml.graph.NodeId, start: usize, end: usize) bool {
    if (id >= graph.nodeCount() or linear >= graph.nodeCount() or graph.node(linear).output_shape.rank() != 2) return false;
    const node = graph.node(id);
    if (node.op != .slice or node.getInputs().len != 1 or node.inputs[0] != linear) return false;
    const slice = node.op.slice;
    const source = graph.node(linear).output_shape;
    const output = node.output_shape;
    if (end <= start or output.rank() != 2 or output.dtype != source.dtype or output.dim(0) != source.dim(0) or output.dim(1) != end - start) return false;
    return slice.num_axes == 2 and slice.starts[0] == 0 and slice.limits[0] == source.dim(0) and
        slice.strides[0] == 1 and slice.strides[1] == 1 and slice.starts[1] == start and slice.limits[1] == end;
}

/// Recheck just the three outputs selected by the partition's tuned schedule.
/// Other regions and unreachable slices do not participate in this projection.
pub fn groupedProjectionForOutputs(graph: *const ml.graph.Graph, linear: ml.graph.NodeId, outputs: [3]ml.graph.NodeId) ?ProjectionHead {
    const Selection = struct {
        graph: *const ml.graph.Graph,
        outputs: [3]ml.graph.NodeId,
        fn find(raw: *anyopaque, producer: ml.graph.NodeId, start: usize, end: usize) ?ml.graph.NodeId {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (self.outputs) |id| if (projectionSliceMatches(self.graph, id, producer, start, end)) return id;
            return null;
        }
    };
    var chosen = Selection{ .graph = graph, .outputs = outputs };
    const head = groupedProjectionHeadWithSelection(graph, linear, .{ .context = &chosen, .find = Selection.find, .strict_shapes = true }) orelse return null;
    if (!std.mem.eql(ml.graph.NodeId, &outputs, &head.outputs)) return null;
    return head;
}

pub fn groupedProjectionHeadWithSelection(graph: *const ml.graph.Graph, linear_id: ml.graph.NodeId, selection: ProjectionSliceSelection) ?ProjectionHead {
    if (linear_id >= graph.nodeCount()) return null;
    const linear = graph.node(linear_id);
    if (linear.op != .fused_linear_no_bias or linear.getInputs().len != 2) return null;
    const attrs = linear.op.fused_linear_no_bias;
    if (linear.output_shape.rank() != 2) return null;
    const rows = std.math.cast(usize, linear.output_shape.dim(0)) orelse return null;
    const total = std.math.cast(usize, linear.output_shape.dim(1)) orelse return null;
    if (rows == 0 or total == 0) return null;
    const strict = selection.strict_shapes;
    if (strict and (attrs.rows != rows or attrs.out_dim != total)) return null;
    var result = ProjectionHead{ .form = .grouped_qkv, .count = 3, .input = linear.inputs[0], .entry = linear_id };
    var leaves: [3]ml.graph.NodeId = undefined;
    var count: usize = 0;
    if (!projectionConcatLeaves(graph, linear.inputs[1], &result, &leaves, &count) or count != 3) return null;
    if (!result.append(linear_id)) return null;
    var cursor: usize = 0;
    for (leaves, 0..) |weight, index| {
        const shape = graph.node(weight).output_shape;
        if (shape.rank() < 2 or shape.dim(0) <= 0) return null;
        const columns = std.math.cast(usize, shape.dim(0)) orelse return null;
        const end = std.math.add(usize, cursor, columns) catch return null;
        const output = selection.find(selection.context, linear_id, cursor, end) orelse return null;
        if (!result.source(graph, index, weight, output, rows, attrs.in_dim, columns, strict) or !result.append(output)) return null;
        cursor = end;
    }
    if (cursor != total or result.linears[1].operation.linear.out_dim != result.linears[2].operation.linear.out_dim) return null;
    return result;
}

/// Original paired producer with both output identities, including embedded
/// decoder stages. This is a structural description, never permission to split
/// its tuned joint schedule into two independent projections.
pub fn pairedProjection(graph: *const ml.graph.Graph, first: ml.graph.NodeId, second_id: ml.graph.NodeId) ?ProjectionHead {
    if (first >= graph.nodeCount() or second_id >= graph.nodeCount()) return null;
    const pair = graph.node(first);
    const second = graph.node(second_id);
    if (pair.op != .fused_linear_no_bias_pair or pair.getInputs().len != 3 or second.op != .fused_to_float32 or second.getInputs().len != 1 or second.inputs[0] != first) return null;
    const attrs = pair.op.fused_linear_no_bias_pair;
    var head = ProjectionHead{ .form = .pair, .count = 2, .input = pair.inputs[0], .entry = first };
    if (!head.source(graph, 0, pair.inputs[1], first, attrs.rows, attrs.in_dim, attrs.out_dim, true) or
        !head.source(graph, 1, pair.inputs[2], second_id, attrs.rows, attrs.in_dim, attrs.out_dim, true) or !head.append(first) or !head.append(second_id)) return null;
    for (head.linears[0..2]) |linear| if (linear.output_shape.dtype != .f32 or linear.input_shapes[0].dtype != .f32 or linear.input_shapes[1].dtype != .f32) return null;
    if (head.weights[0] == head.weights[1]) return null;
    return head;
}

/// Original gated pair with an explicit activation contract. Numerical owners
/// must additionally prove that the three intermediates have no external users.
pub const GatedProjection = struct { head: ProjectionHead, activation: Unary, output: ml.graph.NodeId };

pub fn gatedPairedProjection(graph: *const ml.graph.Graph, first: ml.graph.NodeId, second: ml.graph.NodeId, output: ml.graph.NodeId) ?GatedProjection {
    var head = pairedProjection(graph, first, second) orelse return null;
    if (output >= graph.nodeCount()) return null;
    const product = graph.node(output);
    if (product.op != .fused_elem_multiply or product.num_inputs != 2) return null;
    const activated = if (product.inputs[0] == second) product.inputs[1] else if (product.inputs[1] == second) product.inputs[0] else return null;
    if (activated >= graph.nodeCount()) return null;
    const activation = graph.node(activated);
    if (activation.num_inputs != 1 or activation.inputs[0] != first or !activation.output_shape.eq(product.output_shape) or !activation.output_shape.eq(graph.node(first).output_shape)) return null;
    const kind: Unary = switch (activation.op) {
        .fused_gelu => .gelu,
        .fused_gelu_exact => .gelu_exact,
        .fused_silu => .silu,
        .fused_relu => .relu,
        else => return null,
    };
    if (!head.append(activated) or !head.append(output)) return null;
    return .{ .head = head, .activation = kind, .output = output };
}

/// Gate/up activation followed by a bias-free down projection. This is only
/// geometry; route admission must prove all covered intermediates are private.
pub const GatedDownProjection = struct {
    gated: GatedProjection,
    down: Descriptor,
    weight: ml.graph.NodeId,
    output: ml.graph.NodeId,
};

pub fn gatedDownProjection(graph: *const ml.graph.Graph, first: ml.graph.NodeId, second: ml.graph.NodeId, product: ml.graph.NodeId, output: ml.graph.NodeId) ?GatedDownProjection {
    var gated = gatedPairedProjection(graph, first, second, product) orelse return null;
    if (output >= graph.nodeCount()) return null;
    const node = graph.node(output);
    if (node.op != .fused_linear_no_bias or node.num_inputs != 2 or node.inputs[0] != product) return null;
    const down = lower(graph, output) orelse return null;
    const geometry = switch (down.operation) {
        .linear => |g| g,
        else => return null,
    };
    const pair = gated.head.linears[0].operation.linear;
    if (geometry.bias or geometry.rows != pair.rows or geometry.in_dim != pair.out_dim or
        !down.input_shapes[0].eq(graph.node(product).output_shape) or !gated.head.append(output)) return null;
    return .{ .gated = gated, .down = down, .weight = node.inputs[1], .output = output };
}

/// Head-local F32 normalization followed by rotary position encoding. This
/// describes the original reshape/RMS/reshape/RoPE chain; consumers must prove
/// its intermediate values are private before choosing a fused schedule.
pub const HeadNormRope = struct {
    input: ml.graph.NodeId,
    weight: ml.graph.NodeId,
    covered: [4]ml.graph.NodeId,
    shape: ml.graph.Shape,
    weight_shape: ml.graph.Shape,
    rows: usize,
    width: usize,
    eps: f32,
    rotary: Rope,
};

pub fn headNormRope(graph: *const ml.graph.Graph, output: ml.graph.NodeId) ?HeadNormRope {
    if (output >= graph.nodeCount()) return null;
    const rope = graph.node(output);
    if (rope.op != .fused_rope or rope.num_inputs != 1) return null;
    const restored_id = rope.inputs[0];
    const restored = graph.node(restored_id);
    if (restored.op != .reshape or restored.num_inputs != 1 or !restored.output_shape.eq(rope.output_shape)) return null;
    const norm_id = restored.inputs[0];
    const norm = graph.node(norm_id);
    if (norm.op != .fused_rms_norm or norm.num_inputs != 2) return null;
    const flat_id = norm.inputs[0];
    const flat = graph.node(flat_id);
    if (flat.op != .reshape or flat.num_inputs != 1 or !flat.output_shape.eq(norm.output_shape)) return null;
    const input = graph.node(flat.inputs[0]);
    const shape = rope.output_shape;
    const weight_shape = graph.node(norm.inputs[1]).output_shape;
    if (shape.dtype != .f32 or shape.rank() != 2 or !input.output_shape.eq(shape) or
        flat.output_shape.dtype != .f32 or flat.output_shape.rank() != 2 or
        weight_shape.dtype != .f32 or weight_shape.rank() != 1 or
        shape.dim(0) <= 0 or shape.dim(1) <= 0) return null;
    const descriptor = lower(graph, output) orelse return null;
    const rotary = descriptor.operation.rope;
    const width: usize = @intCast(shape.dim(1));
    const rows: usize = @intCast(shape.dim(0));
    const dim = rotary.head_dim;
    if (width % dim != 0 or rows % rotary.seq_len != 0 or rotary.chunks_per_token != width / dim or
        norm.op.fused_rms_norm.dim != dim or weight_shape.dim(0) != dim or
        flat.output_shape.dim(1) != dim or flat.output_shape.numElements() != shape.numElements()) return null;
    return .{ .input = flat.inputs[0], .weight = norm.inputs[1], .covered = .{ flat_id, norm_id, restored_id, output }, .shape = shape, .weight_shape = weight_shape, .rows = rows, .width = width, .eps = norm.op.fused_rms_norm.eps, .rotary = rotary };
}

/// Independent projections sharing one activation. Outputs may have different
/// widths; every source retains its own projection/rounding contract. Callers
/// prove partition membership and availability, rather than guessing adjacency.
pub fn independentProjections(graph: *const ml.graph.Graph, outputs: []const ml.graph.NodeId) ?ProjectionHead {
    return independentProjectionHead(graph, outputs, false);
}

/// Metal's prepared row kernels bind each optional bias as part of the
/// immutable slot recipe. Callers that only bind weights opt out.
pub fn independentProjectionHead(graph: *const ml.graph.Graph, outputs: []const ml.graph.NodeId, allow_bias: bool) ?ProjectionHead {
    if (outputs.len < 2 or outputs.len > 3) return null;
    var head = ProjectionHead{ .form = .independent, .count = @intCast(outputs.len), .input = ml.graph.null_node, .entry = outputs[0] };
    for (outputs, 0..) |output, index| {
        if (output >= graph.nodeCount()) return null;
        const node = graph.node(output);
        const descriptor = lower(graph, output) orelse return null;
        if (descriptor.operation != .linear or node.getInputs().len != descriptor.input_count) return null;
        if (descriptor.operation.linear.bias) {
            if (!allow_bias or node.getInputs().len != 3) return null;
            const bias = graph.node(node.inputs[2]);
            if (bias.op != .parameter or bias.output_shape.dtype != .f32 or bias.output_shape.rank() != 1 or
                bias.output_shape.dim(0) != descriptor.operation.linear.out_dim) return null;
            head.biases[index] = node.inputs[2];
        } else if (node.getInputs().len != 2) return null;
        if (index == 0) head.input = node.inputs[0] else if (node.inputs[0] != head.input) return null;
        const dims = descriptor.operation.linear;
        if (!head.source(graph, index, node.inputs[1], output, dims.rows, dims.in_dim, dims.out_dim, true) or !head.append(output)) return null;
        head.linears[index] = descriptor;
        if (descriptor.output_shape.dtype != .f32 or descriptor.input_shapes[0].dtype != .f32 or descriptor.input_shapes[1].dtype != .f32) return null;
        if (index != 0 and (dims.rows != head.linears[0].operation.linear.rows or dims.in_dim != head.linears[0].operation.linear.in_dim)) return null;
        for (head.weights[0..index]) |prior| if (prior == head.weights[index]) return null;
        for (outputs[0..index]) |prior| if (prior == output) return null;
    }
    return head;
}

/// A complete one-row head eligible for the pair or QKV region. Slot
/// readiness and precise input bindings are checked by the region owner.
pub fn metalRowProjectionHead(graph: *const ml.graph.Graph) bool {
    const head = independentProjectionHead(graph, graph.outputs.items, true) orelse transposedProjectionHead(graph, graph.outputs.items) orelse return false;
    if (graph.node(head.input).op != .parameter or head.linears[0].operation.linear.rows != 1) return false;
    const ops = head.linears;
    return if (head.count == 2)
        ops[0].operation.linear.out_dim == ops[1].operation.linear.out_dim
    else
        ops[1].operation.linear.out_dim == ops[2].operation.linear.out_dim;
}

/// Complete parameter-fed projection head only. Mixed graphs keep their
/// original executor and schedule; no reachability/placement is guessed here.
pub fn projectionHead(graph: *const ml.graph.Graph) ?ProjectionHead {
    return projectionHeadWithBias(graph, false);
}

pub fn transposedProjectionHead(graph: *const ml.graph.Graph, outputs: []const ml.graph.NodeId) ?ProjectionHead {
    if (outputs.len != 2) return null;
    var head = ProjectionHead{ .form = .independent, .transposed_weights = true, .count = 2, .input = ml.graph.null_node, .entry = outputs[0] };
    for (outputs, 0..) |output, index| {
        if (output >= graph.nodeCount()) return null;
        const node = graph.node(output);
        var projection = output;
        if (node.op == .add or node.op == .fused_elem_add) {
            if (node.num_inputs != 2 or node.inputs[0] >= graph.nodeCount() or node.inputs[1] >= graph.nodeCount()) return null;
            const side: usize = if (graph.node(node.inputs[0]).op == .parameter) 0 else 1;
            const bias = graph.node(node.inputs[side]);
            projection = node.inputs[1 - side];
            if (bias.op != .parameter or bias.output_shape.rank() != 1 or bias.output_shape.dtype != .f32 or
                node.output_shape.rank() != 2 or bias.output_shape.dim(0) != node.output_shape.dim(1) or
                !node.output_shape.eq(graph.node(projection).output_shape)) return null;
            head.biases[index] = node.inputs[side];
        }
        const dot = TransposedRightDot.match(graph, projection) orelse return null;
        const lhs = dot.descriptor.input_shapes[0];
        const weight = dot.descriptor.input_shapes[1];
        if (index == 0) head.input = dot.inputs[0] else if (head.input != dot.inputs[0] or dot.inputs[1] == head.weights[0]) return null;
        if (!head.source(graph, index, dot.inputs[1], output, @intCast(lhs.dim(0)), @intCast(lhs.dim(1)), @intCast(weight.dim(0)), true) or
            !head.append(dot.transpose) or !head.append(projection) or !head.append(output)) return null;
        if (head.biases[index] != ml.graph.null_node) {
            const linear = &head.linears[index];
            linear.operation.linear.bias = true;
            linear.input_count = 3;
            linear.input_shapes[2] = graph.node(head.biases[index]).output_shape;
        }
    }
    if (head.linears[0].operation.linear.out_dim != head.linears[1].operation.linear.out_dim) return null;
    return head;
}

pub fn metalProjectionHead(graph: *const ml.graph.Graph) ?ProjectionHead {
    return projectionHeadWithBias(graph, true);
}

fn projectionHeadWithBias(graph: *const ml.graph.Graph, allow_bias: bool) ?ProjectionHead {
    const outputs = graph.outputs.items;
    if (outputs.len != 2 and outputs.len != 3) return null;
    var result: ?ProjectionHead = null;
    if (outputs.len == 2) {
        result = pairedProjection(graph, outputs[0], outputs[1]);
    } else {
        const first = graph.node(outputs[0]);
        if (first.op == .slice and first.getInputs().len == 1) {
            result = groupedProjectionForOutputs(graph, first.inputs[0], outputs[0..3].*) orelse return null;
        }
    }
    if (result == null) result = independentProjectionHead(graph, outputs, allow_bias);
    if (result == null and allow_bias) result = transposedProjectionHead(graph, outputs);
    if (result == null) return null;
    const head = result.?;
    if (graph.node(head.input).op != .parameter) return null;
    if (!head.hasDistinctF32Sources()) return null;
    for (head.linears[1..head.count]) |linear| {
        if (linear.operation.linear.rows != head.linears[0].operation.linear.rows or linear.operation.linear.in_dim != head.linears[0].operation.linear.in_dim) return null;
    }
    if (head.count == 2 and head.linears[0].operation.linear.out_dim != head.linears[1].operation.linear.out_dim) return null;
    if (head.count == 3 and head.linears[1].operation.linear.out_dim != head.linears[2].operation.linear.out_dim) return null;
    // Every requested output and all its dependencies were checked above.
    // Unreachable nodes, including Builder's training-only VJP alternatives,
    // are not executable work and must not disable the original row route.
    return head;
}

pub const Descriptor = struct {
    operation: Operation,
    output_shape: ml.graph.Shape,
    input_shapes: [3]ml.graph.Shape,
    input_count: u8,
    /// Minimum alignment; target vector/tile schedules may require more.
    alignment: u32 = @alignOf(f32),
    pub fn hasMatchingGradientOperands(self: *const Descriptor) bool {
        return self.input_count == 2 and self.output_shape.dtype == .f32 and
            self.input_shapes[0].eq(self.output_shape) and self.input_shapes[1].eq(self.output_shape);
    }

    pub fn hasFlatBinaryOperands(self: *const Descriptor) bool {
        if (self.input_count != 2) return false;
        for (self.input_shapes[0..2]) |input| {
            if (input.numElements() != 1 and !input.eq(self.output_shape)) return false;
        }
        return true;
    }

    pub fn columnBiasOperand(self: *const Descriptor) ?usize {
        if (self.operation != .binary or self.operation.binary != .add or self.input_count != 2) return null;
        const count = self.output_shape.numElements() orelse return null;
        if (count <= 0 or count > std.math.maxInt(u32)) return null;
        return columnBiasMatrix(self.output_shape, self.input_shapes[0..2]);
    }

    pub fn elements(self: *const Descriptor) usize {
        return @intCast(self.output_shape.numElements().?);
    }
};

/// Canonical dense matrix product with a logical right-hand transpose.
/// Keep the original weight as a region input and contract its last axis.
pub const TransposedRightDot = struct {
    transpose: ml.graph.NodeId,
    inputs: [2]ml.graph.NodeId,
    descriptor: Descriptor,

    pub fn match(graph: *const ml.graph.Graph, id: ml.graph.NodeId) ?TransposedRightDot {
        if (id >= graph.nodeCount()) return null;
        const node = graph.node(id);
        if (node.op != .dot_general or node.num_inputs != 2) return null;
        const attrs = node.op.dot_general;
        if (attrs.num_batch != 0 or attrs.num_contracting != 1 or attrs.lhs_contracting[0] != 1 or attrs.rhs_contracting[0] != 0) return null;
        const transpose_id = node.inputs[1];
        if (transpose_id >= graph.nodeCount() or node.inputs[0] >= graph.nodeCount()) return null;
        if (node.inputs[0] == transpose_id) return null;
        const transpose = graph.node(transpose_id);
        if (transpose.op != .transpose or transpose.num_inputs != 1 or transpose.inputs[0] >= graph.nodeCount()) return null;
        const lhs = graph.node(node.inputs[0]).output_shape;
        const source = graph.node(transpose.inputs[0]).output_shape;
        if (lhs.dtype != .f32 or source.dtype != .f32 or lhs.rank() != 2 or source.rank() != 2) return null;
        if (transpose.op.transpose.num_axes != 0 and transpose.op.transpose.num_axes != 2) return null;
        var permutation: [ml.graph.shape.max_rank]u8 = undefined;
        const perm = @import("../graph/transpose_utils.zig").effectivePerm(transpose.op.transpose, 2, &permutation);
        if (!std.mem.eql(u8, perm, &.{ 1, 0 })) return null;
        const transposed = transpose.output_shape;
        if (transposed.dtype != .f32 or transposed.rank() != 2 or
            transposed.dim(0) != source.dim(1) or transposed.dim(1) != source.dim(0)) return null;
        var descriptor = lower(graph, id) orelse return null;
        descriptor.operation.dot.rhs_contract_last = true;
        descriptor.input_shapes[1] = source;
        return .{ .transpose = transpose_id, .inputs = .{ node.inputs[0], transpose.inputs[0] }, .descriptor = descriptor };
    }
};
/// Per-invocation scratch. Targets expose their own layout inside this region;
/// its physical owner and reuse lifetime belong to the executable plan.
pub const WorkspaceRequirement = struct {
    byte_size: usize = 0,
    alignment: u32 = @alignOf(f32),
    /// Byte-addressed host control scratch, disjoint from device workspace.
    /// The physical plan owns one reusable maximum-sized span per frame.
    host_byte_size: usize = 0,
};
pub const max_auxiliaries = 3;
/// A representation of the output retained for a downstream implementation,
/// or a saved mathematical result. Every plane follows its primary output's
/// physical lifetime; it is never borrowed from per-invocation scratch.
pub const AuxiliaryRole = enum { bf16_mirror, mean, inverse_std };
pub const Auxiliary = struct { role: AuxiliaryRole, shape: ml.graph.Shape };
pub const AuxiliaryRequirements = struct {
    entries: [max_auxiliaries]Auxiliary = undefined,
    count: u8 = 0,
    pub fn items(self: *const AuxiliaryRequirements) []const Auxiliary {
        return self.entries[0..self.count];
    }
};
pub const AuxiliaryBinding = struct { role: AuxiliaryRole, tensor: CT };
pub const ResidualAdd = struct {
    inputs: [2]CT,
    authority: @import("../execution/kernel_route.zig").AssignedOutput,
};

pub const Invocation = struct {
    residual_add: ?*const ResidualAdd = null,
    /// A linear whose only consumer is this elementwise activation
    /// (`DecoderRuntimeActivationKind` code): the backend applies it in the
    /// projection's store, or right after it into the same output.
    epilogue_activation: ?u8 = null,
    /// Actual synchronous DecodeContext, never saved by a descriptor/route.
    attention: ?*const @import("../graph/backend_contracts.zig").AttentionContext = null,
    input_generation: u64 = 0,
    assigned_inputs: ?*const [3]?@import("../execution/kernel_route.zig").AssignedInput = null,
    prepared_route: ?*const @import("../execution/kernel_route.zig").Owned = null,
    prepared_resources: ?*const @import("../execution/kernel_route.zig").Assigned = null,
    assigned_output: ?*const @import("../execution/kernel_route.zig").AssignedOutput = null,
    descriptor: *const Descriptor,
    /// Selected implementation policy stays separate from mathematical identity.
    operator_plan: ?*const @import("../graph/operator_plan.zig").OperatorPlan = null,
    inputs: []const CT,
    /// Null is a legality query. A decline must precede any writes/submission.
    output: ?CT = null,
    workspace: ?CT = null,
    host_workspace: []u8 = &.{},
    auxiliaries: []const AuxiliaryBinding = &.{},
    pub inline fn operatorPlan(self: *const Invocation) ?@import("../graph/operator_plan.zig").OperatorPlan {
        return if (self.operator_plan) |plan| plan.* else null;
    }
};

pub fn unary(op: ml.graph.OpCode) ?Unary {
    return switch (op) {
        .neg => .negate,
        .sqrt => .sqrt,
        .rsqrt => .rsqrt,
        .exp => .exp,
        .log => .log,
        .sin => .sin,
        .cos => .cos,
        .tanh => .tanh,
        .erf => .erf,
        .abs => .abs,
        .fused_gelu => .gelu,
        .fused_gelu_exact => .gelu_exact,
        .fused_relu => .relu,
        .fused_silu => .silu,
        else => null,
    };
}

fn inputShape(graph: *const ml.graph.Graph, id: ml.graph.NodeId, index: usize) ?ml.graph.Shape {
    const node = graph.node(id);
    if (index >= node.num_inputs or node.inputs[index] == ml.graph.null_node or node.inputs[index] >= graph.nodeCount()) return null;
    return graph.node(node.inputs[index]).output_shape;
}

pub fn lower(graph: *const ml.graph.Graph, id: ml.graph.NodeId) ?Descriptor {
    const node = graph.node(id);
    const shape = node.output_shape;
    const count = shape.numElements() orelse return null;
    const integer_layout = (shape.dtype == .i32 or shape.dtype == .i64) and
        (node.op == .slice or node.op == .concat_prim or node.op == .fused_concat or node.op == .gather);
    if ((shape.dtype != .f32 and !integer_layout) or count <= 0 or count > std.math.maxInt(i32)) return null;
    const operation: Operation = switch (node.op) {
        .transpose, .broadcast_in_dim => blk: {
            if (node.num_inputs != 1 or node.inputs[0] == ml.graph.null_node or node.inputs[0] >= graph.nodeCount()) return null;
            const input = graph.node(node.inputs[0]).output_shape;
            if (input.rank() > 8 or shape.rank() == 0 or shape.rank() > 8) return null;
            var layout = Layout{ .axes = @splat(0), .input_rank = input.rank(), .output_rank = shape.rank() };
            var seen: u16 = 0;
            if (node.op == .transpose) {
                const attrs = node.op.transpose;
                if (attrs.num_axes != input.rank() or shape.rank() != input.rank()) return null;
                break :blk .{ .transpose = Layout.transpose(input.dims[0..input.rank()], shape.dims[0..shape.rank()], attrs.perm[0..attrs.num_axes]) catch return null };
            }
            const attrs = node.op.broadcast_in_dim;
            if (attrs.num_axes != input.rank()) return null;
            for (attrs.broadcast_axes[0..attrs.num_axes], 0..) |axis, index| {
                if (axis >= shape.rank()) return null;
                const bit = @as(u16, 1) << @intCast(axis);
                if (seen & bit != 0 or (input.dims[index] != 1 and input.dims[index] != shape.dims[axis])) return null;
                seen |= bit;
                layout.axes[index] = axis;
            }
            break :blk .{ .broadcast = layout };
        },
        .concat_prim, .fused_concat => blk: {
            if (node.num_inputs != 2) return null;
            const lhs = inputShape(graph, id, 0) orelse return null;
            const rhs = inputShape(graph, id, 1) orelse return null;
            if (lhs.dtype != shape.dtype or rhs.dtype != shape.dtype) return null;
            const axis: u32 = switch (node.op) {
                .concat_prim => |attrs| attrs.axis,
                .fused_concat => |attrs| legacy: {
                    if (lhs.rank() != 2 or rhs.rank() != 2 or shape.rank() != 2 or lhs.dims[0] != attrs.total or rhs.dims[0] != attrs.total or
                        lhs.dims[1] != attrs.dim_a or rhs.dims[1] != attrs.dim_b) return null;
                    break :legacy 1;
                },
                else => unreachable,
            };
            var expected: [8]i64 = undefined;
            const geometry = kernel_geometry.ConcatAxis.init(lhs.dims[0..lhs.rank()], rhs.dims[0..rhs.rank()], axis, &expected) catch return null;
            if (!std.mem.eql(i64, expected[0..lhs.rank()], shape.dims[0..shape.rank()]) or (geometry.count() catch return null) != count) return null;
            break :blk .{ .concat = geometry };
        },
        .slice => |attrs| blk: {
            if (node.num_inputs != 1 or attrs.runtime_starts or attrs.runtime_limits) return null;
            const input = inputShape(graph, id, 0) orelse return null;
            if (attrs.num_axes != input.rank() or input.dtype != shape.dtype) return null;
            break :blk .{ .slice = Slice.init(input.dims[0..input.rank()], shape.dims[0..shape.rank()], attrs.starts[0..attrs.num_axes], attrs.limits[0..attrs.num_axes], attrs.strides[0..attrs.num_axes]) catch return null };
        },
        .gather => |attrs| blk: {
            if (node.num_inputs != 2 or attrs.nd or attrs.elements or attrs.batch_dims != 0) return null;
            const input = inputShape(graph, id, 0) orelse return null;
            const indices = inputShape(graph, id, 1) orelse return null;
            if (integer_layout and (input.dtype != shape.dtype or (indices.dtype != .i32 and indices.dtype != .i64))) return null;
            const geometry = kernel_geometry.GatherAxis.init(std.math.maxInt(u32), input.dims[0..input.rank()], attrs.axis) catch return null;
            const index_count = indices.numElements() orelse return null;
            const gather: Gather = .{ .axis = attrs.axis, .geometry = geometry };
            if (!gather.matchesOutput(input, indices, shape)) return null;
            if ((geometry.count(@intCast(index_count)) catch return null) != count) return null;
            break :blk .{ .gather = gather };
        },
        .fused_gelu_backward, .fused_gelu_exact_backward => .{ .gelu_backward = .{ .exact = node.op == .fused_gelu_exact_backward } },
        .add, .fused_elem_add => .{ .binary = .add },
        .sub => .{ .binary = .subtract },
        .mul, .fused_elem_multiply => .{ .binary = .multiply },
        .div => .{ .binary = .divide },
        .fused_add_mul_scalar => |attrs| .{ .add_mul_scalar = attrs },
        .fused_linear, .fused_linear_no_bias => |attrs| blk: {
            if (attrs.rows == 0 or attrs.in_dim == 0 or attrs.out_dim == 0 or (node.op == .fused_linear and attrs.num_projections != 0) or shape.rank() != 2 or shape.dim(0) != attrs.rows or shape.dim(1) != attrs.out_dim) return null;
            kernel_geometry.validateProjectionGroups(&attrs.projection_out_dims, attrs.num_projections, attrs.out_dim) catch return null;
            break :blk .{ .linear = .{ .rows = attrs.rows, .in_dim = attrs.in_dim, .out_dim = attrs.out_dim, .bias = node.op == .fused_linear } };
        },
        .dot_general => |attrs| blk: {
            if (node.num_inputs != 2 or attrs.num_contracting != 1 or attrs.num_batch > attrs.lhs_batch.len) return null;
            for (node.getInputs()) |input| if (input == ml.graph.null_node or input >= graph.nodeCount()) return null;
            const lhs = graph.node(node.inputs[0]).output_shape;
            const rhs = graph.node(node.inputs[1]).output_shape;
            const plan = kernel_geometry.planDenseDotGeneral(lhs.dims[0..lhs.rank()], rhs.dims[0..rhs.rank()], attrs.lhs_contracting[0..1], attrs.rhs_contracting[0..1], attrs.lhs_batch[0..attrs.num_batch], attrs.rhs_batch[0..attrs.num_batch]) catch return null;
            if (shape.rank() != lhs.rank()) return null;
            for (0..lhs.rank() - 2) |axis| if (shape.dims[axis] != lhs.dims[axis]) return null;
            if (shape.dim(shape.rank() - 2) != plan.m or shape.dim(shape.rank() - 1) != plan.n) return null;
            break :blk .{ .dot = plan };
        },
        .reduce_sum, .reduce_max, .reduce_mean => |attrs| blk: {
            if (node.num_inputs != 1 or node.inputs[0] == ml.graph.null_node or node.inputs[0] >= graph.nodeCount()) return null;
            const input_shape = graph.node(node.inputs[0]).output_shape;
            if (attrs.num_axes > attrs.axes.len) return null;
            const geometry = ReductionGeometry.init(input_shape.dims[0..input_shape.rank()], attrs.axes[0..attrs.num_axes]) catch return null;
            if (!std.mem.eql(i64, shape.dims[0..shape.rank()], geometry.output_dims[0..geometry.rank])) return null;
            break :blk .{ .reduction = .{ .mode = switch (node.op) {
                .reduce_sum => .sum,
                .reduce_max => .max,
                else => .mean,
            }, .geometry = geometry } };
        },
        .fused_cross_attention => |attrs| blk: {
            if (!attrs.all_keys_visible or attrs.batch != 1 or node.num_inputs != 3) return null;
            break :blk .{ .dense_attention_rows = .{
                .kind = .cross,
                .query_rows = attrs.dec_seq,
                .key_rows = attrs.enc_seq,
                .num_heads = attrs.num_heads,
                .head_dim = attrs.head_dim,
                .all_keys_visible = true,
            } };
        },
        .fused_gqa_causal_attention => |attrs| blk: {
            if (!attrs.functional_kv or attrs.batch != 1 or node.num_inputs != 3) return null;
            break :blk .{ .dense_attention_rows = .{ .kind = .causal, .query_rows = attrs.seq_len, .key_rows = if (attrs.kv_seq_len == 0) attrs.seq_len else attrs.kv_seq_len, .num_heads = attrs.num_heads, .num_kv_heads = attrs.num_kv_heads, .head_dim = attrs.head_dim, .sliding_window = attrs.sliding_window orelse 0 } };
        },
        .fused_rope => |attrs| .{ .rope = Rope.init(shape.dims[0..shape.rank()], @intCast(count), attrs.seq_len, attrs.head_dim, if (attrs.rope_dim == 0) attrs.head_dim else attrs.rope_dim, attrs.theta, attrs.freq_scale, attrs.position_offset, attrs.consecutive_pairs) catch return null },
        .fused_layer_norm, .fused_rms_norm => |attrs| blk: {
            if (shape.rank() == 0 or attrs.dim == 0 or attrs.dim != shape.dim(shape.rank() - 1)) return null;
            break :blk .{ .norm = .{ .kind = if (node.op == .fused_layer_norm) .layer else .rms, .dim = attrs.dim, .eps = attrs.eps } };
        },
        .fused_softmax, .fused_log_softmax => |attrs| blk: {
            if (shape.rank() == 0 or attrs.dim == 0 or attrs.dim != shape.dim(shape.rank() - 1)) return null;
            break :blk .{ .softmax = .{ .width = attrs.dim, .logarithmic = node.op == .fused_log_softmax } };
        },
        else => .{ .unary = unary(node.op) orelse return null },
    };
    const inputs: u8 = switch (operation) {
        .paged_attention, .dense_attention_prefix, .dense_attention_rows, .add_mul_scalar => 3,
        .unary => 1,
        .binary, .gelu_backward, .dot, .concat, .gather => 2,
        .softmax, .rope, .reduction, .transpose, .broadcast, .slice => 1,
        .norm => |norm| if (norm.kind == .layer) 3 else 2,
        .linear => |linear| if (linear.bias) 3 else 2,
    };
    if (node.num_inputs != inputs) return null;
    var result = Descriptor{ .alignment = @intCast(@max(@as(usize, @alignOf(f32)), shape.dtype.byteSize())), .operation = operation, .output_shape = shape, .input_count = inputs, .input_shapes = undefined };
    for (node.getInputs(), 0..) |input, index| {
        if (input == ml.graph.null_node or input >= graph.nodeCount()) return null;
        const input_shape = graph.node(input).output_shape;
        const input_count = input_shape.numElements() orelse return null;
        const reduced_weight = index == 1 and (operation == .linear or operation == .dot) and
            (input_shape.dtype == .f16 or input_shape.dtype == .bf16);
        const reduced_cross_kv = index != 0 and operation == .dense_attention_rows and
            operation.dense_attention_rows.kind == .cross and input_shape.dtype == .f16;
        const integer_indices = index == 1 and operation == .gather and
            (input_shape.dtype == .i32 or input_shape.dtype == .i64);
        const integer_layout_input = integer_layout and input_shape.dtype == shape.dtype;
        if ((input_shape.dtype != .f32 and !reduced_weight and !reduced_cross_kv and !integer_indices and !integer_layout_input) or input_count <= 0 or input_count > std.math.maxInt(i32)) return null;
        if ((operation == .unary or operation == .softmax or operation == .rope) and input_count != 1 and !std.mem.eql(i64, input_shape.dims[0..input_shape.rank()], shape.dims[0..shape.rank()])) return null;
        if ((operation == .unary or operation == .softmax or operation == .rope) and input_count != count) return null;
        if (operation == .gelu_backward and !input_shape.eq(shape)) return null;
        result.input_shapes[index] = input_shape;
    }
    if (operation == .binary and !result.hasFlatBinaryOperands() and result.columnBiasOperand() == null) return null;
    if (operation == .add_mul_scalar and (result.input_count != 3 or !shape.eq(result.input_shapes[0]) or !shape.eq(result.input_shapes[1]) or result.input_shapes[2].numElements() != 1)) return null;
    if (operation == .dense_attention_rows and !operation.dense_attention_rows.validWithKvDType(&result, result.input_shapes[1].dtype)) return null;
    if (operation == .linear) {
        const linear = operation.linear;
        if (result.input_shapes[0].numElements().? != @as(u64, linear.rows) * linear.in_dim or result.input_shapes[1].numElements().? != @as(u64, linear.out_dim) * linear.in_dim or (linear.bias and result.input_shapes[2].numElements().? != linear.out_dim)) return null;
    }
    if (operation == .norm) {
        const norm = operation.norm;
        if (!std.mem.eql(i64, result.input_shapes[0].dims[0..result.input_shapes[0].rank()], shape.dims[0..shape.rank()]) or result.input_shapes[1].numElements().? != norm.dim or (norm.kind == .layer and result.input_shapes[2].numElements().? != norm.dim)) return null;
    }
    return result;
}

test "shared layout descriptors lower concrete concat slice and gather without wire copies" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const a = try builder.parameter("a", ml.graph.Shape.init(.f32, &.{ 2, 3 }));
    const b = try builder.parameter("b", ml.graph.Shape.init(.f32, &.{ 2, 2 }));
    const joined = try builder.concat(a, b, 1);
    const sliced = try builder.sliceLastDim(a, 1, 3);
    const indices = try builder.parameter("indices", ml.graph.Shape.init(.f32, &.{2}));
    const gathered = try builder.gather(a, indices, ml.graph.Shape.init(.f32, &.{ 2, 3 }));
    try std.testing.expect(lower(&graph, joined).?.operation == .concat);
    const legacy = try graph.addNode(.{ .op = .{ .fused_concat = .{ .total = 2, .dim_a = 3, .dim_b = 2 } }, .output_shape = ml.graph.Shape.init(.f32, &.{ 2, 5 }), .inputs = .{ a, b, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 2 });
    try std.testing.expect(std.meta.eql(lower(&graph, joined).?.operation.concat, lower(&graph, legacy).?.operation.concat));
    try std.testing.expect(@import("../graph/cuda_capabilities.zig").decide(.{ .graph = &graph, .node_id = legacy, .op = graph.node(legacy).op }).can_execute);
    graph.nodeMut(legacy).op.fused_concat.dim_b = 3;
    try std.testing.expect(lower(&graph, legacy) == null);
    try std.testing.expect(!@import("../graph/cuda_capabilities.zig").decide(.{ .graph = &graph, .node_id = legacy, .op = graph.node(legacy).op }).can_execute);
    try std.testing.expect(lower(&graph, sliced).?.operation == .slice);
    try std.testing.expect(lower(&graph, gathered).?.operation == .gather);
    graph.nodeMut(sliced).op.slice.strides[0] = 0;
    try std.testing.expect(lower(&graph, sliced) == null);
    graph.nodeMut(gathered).op.gather.nd = true;
    try std.testing.expect(lower(&graph, gathered) == null);
    // New logical records fit beneath the existing reduction payload.
    try std.testing.expect(@sizeOf(Slice) <= @sizeOf(Reduction));
}

test "shared gather descriptors preserve exact index storage admission" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const values = try builder.parameter("values", ml.graph.Shape.init(.f32, &.{ 3, 4 }));
    inline for (.{ ml.graph.DType.f32, ml.graph.DType.i32, ml.graph.DType.i64 }) |dtype| {
        const indices = try builder.parameter(@tagName(dtype), ml.graph.Shape.init(dtype, &.{2}));
        const gathered = try builder.gather(values, indices, ml.graph.Shape.init(.f32, &.{ 2, 4 }));
        const descriptor = lower(&graph, gathered).?;
        try std.testing.expectEqual(dtype, descriptor.input_shapes[1].dtype);
        try std.testing.expectEqual(@as(usize, 8), descriptor.elements());
    }
    const indices = try builder.parameter("unsupported", ml.graph.Shape.init(.f16, &.{2}));
    const gathered = try builder.gather(values, indices, ml.graph.Shape.init(.f32, &.{ 2, 4 }));
    try std.testing.expect(lower(&graph, gathered) == null);
}

test "ordinary RoPE descriptors lower logical batch positions and reject invalid geometry" {
    const a = std.testing.allocator;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{ 6, 16 });
    const input = try builder.parameter("x", shape);
    const id = try graph.addNode(.{
        .op = .{ .fused_rope = .{ .seq_len = 3, .head_dim = 8, .rope_dim = 4, .theta = 10000, .freq_scale = 0.5, .position_offset = 7 } },
        .output_shape = shape,
        .inputs = .{ input, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node },
        .num_inputs = 1,
    });
    const descriptor = lower(&graph, id).?;
    try std.testing.expectEqual(@as(u8, 1), descriptor.input_count);
    const rope = descriptor.operation.rope;
    try std.testing.expectEqual(@as(usize, 12), rope.total_chunks);
    try std.testing.expectEqual(@as(usize, 2), rope.chunks_per_token);
    for ([_]usize{ 7, 7, 8, 8, 9, 9, 7, 7, 8, 8, 9, 9 }, 0..) |expected, chunk| try std.testing.expectEqual(expected, rope.positionAt(chunk));
    try std.testing.expectError(error.InvalidRoPEInput, rope.withPosition(std.math.maxInt(usize)));
    graph.nodeMut(id).op.fused_rope.head_dim = 0;
    try std.testing.expect(lower(&graph, id) == null);
    graph.nodeMut(id).op.fused_rope.head_dim = 8;
    graph.nodeMut(id).op.fused_rope.rope_dim = 3;
    try std.testing.expect(lower(&graph, id) == null);
    graph.nodeMut(id).op.fused_rope.rope_dim = 4;
    graph.nodeMut(id).num_inputs = 3;
    graph.nodeMut(id).inputs[1] = input;
    graph.nodeMut(id).inputs[2] = input;
    try std.testing.expect(lower(&graph, id) == null);
}

test "semantic projection heads retain optimizer pair and grouped QKV source output identities" {
    const a = std.testing.allocator;
    inline for (.{ @as(usize, 2), @as(usize, 3) }) |count| {
        var graph = ml.graph.Graph.init(a);
        defer graph.deinit();
        var builder = ml.graph.Builder.init(&graph);
        const rows = if (count == 2) 3 else 128;
        const width = if (count == 2) 64 else 128;
        const input = try builder.parameter("x", ml.graph.Shape.init(.f32, &.{ rows, width }));
        for (([_][]const u8{ "q", "k", "v" })[0..count]) |name| {
            const weight = try builder.parameter(name, ml.graph.Shape.init(.f32, &.{ width, width }));
            // Inference import has semantic linears without training-only
            // VJP alternates. The public ONNX fixture covers real conversion;
            // this pure graph test lets the default optimizer form the head.
            const output = try graph.addNode(.{
                .op = .{ .fused_linear_no_bias = .{ .rows = rows, .in_dim = width, .out_dim = width } },
                .output_shape = ml.graph.Shape.init(.f32, &.{ rows, width }),
                .inputs = .{ input, weight, ml.graph.null_node, ml.graph.null_node },
                .num_inputs = 2,
            });
            try graph.markOutput(output);
        }
        var optimized = try ml.graph.passes.pipeline.Pipeline.default.run(a, &graph);
        defer optimized.deinit();
        const head = projectionHead(&optimized.graph) orelse return error.MissingSemanticProjectionHead;
        try std.testing.expectEqual(@as(u8, count), head.count);
        try std.testing.expect(head.form == (if (count == 2) .pair else .grouped_qkv));
        try std.testing.expectEqual(@as(u8, if (count == 2) 2 else 6), head.covered_count);
        try std.testing.expectEqualSlices(ml.graph.NodeId, optimized.graph.outputs.items, head.outputs[0..count]);
        for (head.weights[0..count], head.linears[0..count]) |weight, descriptor| {
            try std.testing.expect(optimized.graph.node(weight).op == .parameter);
            try std.testing.expectEqual(@as(u32, rows), descriptor.operation.linear.rows);
            try std.testing.expectEqual(@as(u32, width), descriptor.operation.linear.in_dim);
            try std.testing.expectEqual(@as(u32, width), descriptor.operation.linear.out_dim);
        }
        // Swapping graph outputs changes public semantics, so the optimized
        // marker/slice form cannot silently reinterpret its projection order.
        std.mem.swap(ml.graph.NodeId, &optimized.graph.outputs.items[0], &optimized.graph.outputs.items[1]);
        try std.testing.expect(projectionHead(&optimized.graph) == null);
        std.mem.swap(ml.graph.NodeId, &optimized.graph.outputs.items[0], &optimized.graph.outputs.items[1]);
        try std.testing.expect(projectionHead(&optimized.graph) != null);
        const dead = try optimized.graph.addNode(.{
            .op = .neg,
            .output_shape = optimized.graph.node(head.input).output_shape,
            .inputs = .{ head.input, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node },
            .num_inputs = 1,
        });
        const with_dead = projectionHead(&optimized.graph) orelse return error.UnreachableNodeDisabledProjectionHead;
        try std.testing.expectEqual(head.covered_count, with_dead.covered_count);
        try std.testing.expectEqualSlices(ml.graph.NodeId, head.outputs[0..head.count], with_dead.outputs[0..with_dead.count]);
        const producer = if (count == 2) head.outputs[0] else optimized.graph.node(head.outputs[0]).inputs[0];
        optimized.graph.nodes.items[producer].inputs[0] = dead;
        try std.testing.expect(projectionHead(&optimized.graph) == null);
        optimized.graph.nodes.items[producer].inputs[0] = head.input;
        if (count == 3) {
            const first_slice = optimized.graph.node(head.outputs[0]);
            const linear = first_slice.inputs[0];
            // A dead, identical slice has no place in the published QKV tuple.
            _ = try optimized.graph.addNode(optimized.graph.node(head.outputs[0]).*);
            try std.testing.expectEqual(head.outputs, projectionHead(&optimized.graph).?.outputs);
            const saved_rows = optimized.graph.nodes.items[linear].op.fused_linear_no_bias.rows;
            optimized.graph.nodes.items[linear].op.fused_linear_no_bias.rows += 1;
            try std.testing.expect(projectionHead(&optimized.graph) == null);
            optimized.graph.nodes.items[linear].op.fused_linear_no_bias.rows = saved_rows;
            const saved = optimized.graph.nodes.items[head.outputs[1]].op.slice.strides[1];
            optimized.graph.nodes.items[head.outputs[1]].op.slice.strides[1] = 2;
            try std.testing.expect(projectionHead(&optimized.graph) == null);
            optimized.graph.nodes.items[head.outputs[1]].op.slice.strides[1] = saved;
            // Broader compatibility receives its own exact scheduling/liveness
            // selection. Reduced dtype does not shrink the old structural path.
            for (optimized.graph.nodes.items) |*node| node.output_shape.dtype = .f16;
            try std.testing.expect(groupedProjectionForOutputs(&optimized.graph, linear, head.outputs) != null);
            try std.testing.expect(projectionHead(&optimized.graph) == null);
        }
    }
}

test "dense prefix cold legality rejects F32 byte extents overflowing address space" {
    const width: i64 = @as(i64, 1) << 62;
    const descriptor = Descriptor{
        .operation = .{ .dense_attention_prefix = .{ .num_heads = @as(u32, 1) << 31, .head_dim = @as(u32, 1) << 31, .max_key_rows = 1 } },
        .input_count = 3,
        .input_shapes = .{ ml.graph.Shape.init(.f32, &.{ 1, width }), ml.graph.Shape.init(.f32, &.{ 1, width }), ml.graph.Shape.init(.f32, &.{ 1, width }) },
        .output_shape = ml.graph.Shape.init(.f32, &.{ 1, width }),
    };
    try std.testing.expect(!descriptor.operation.dense_attention_prefix.valid(&descriptor));
}

test "functional grouped attention descriptor preserves query offsets KV widths and windows" {
    const a = std.testing.allocator;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const query = try builder.parameter("q", ml.graph.Shape.init(.f32, &.{ 1, 8 }));
    const key = try builder.parameter("k", ml.graph.Shape.init(.f32, &.{ 3, 4 }));
    const value = try builder.parameter("v", ml.graph.Shape.init(.f32, &.{ 3, 4 }));
    const attention = try graph.addNode(.{ .op = .{ .fused_gqa_causal_attention = .{ .batch = 1, .seq_len = 1, .kv_seq_len = 3, .functional_kv = true, .num_heads = 2, .num_kv_heads = 1, .head_dim = 4, .sliding_window = 2 } }, .output_shape = ml.graph.Shape.init(.f32, &.{ 1, 8 }), .inputs = .{ query, key, value, ml.graph.null_node }, .num_inputs = 3 });
    const descriptor = lower(&graph, attention) orelse return error.MissingPreparedKernelRoute;
    // A request-backed operation must never acquire this functional route.
    graph.nodeMut(attention).op.fused_gqa_causal_attention.functional_kv = false;
    try std.testing.expect(lower(&graph, attention) == null);
    graph.nodeMut(attention).op.fused_gqa_causal_attention.functional_kv = true;
    try std.testing.expectEqual(@as(u32, 1), descriptor.operation.dense_attention_rows.query_rows);
    try std.testing.expectEqual(@as(u32, 3), descriptor.operation.dense_attention_rows.key_rows);
    try std.testing.expectEqual(@as(u32, 1), descriptor.operation.dense_attention_rows.num_kv_heads);
    try std.testing.expectEqual(@as(u32, 2), descriptor.operation.dense_attention_rows.sliding_window);
    var malformed = descriptor;
    malformed.input_shapes[1] = ml.graph.Shape.init(.f32, &.{ 3, 8 });
    try std.testing.expect(!malformed.operation.dense_attention_rows.valid(&malformed));
    malformed = descriptor;
    malformed.operation.dense_attention_rows.num_kv_heads = 3;
    try std.testing.expect(!malformed.operation.dense_attention_rows.valid(&malformed));
}

test "shared gated projection descriptor distinguishes activation precision and publication geometry" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{ 1, 32 });
    const input = try builder.parameter("x", shape);
    const gate = try builder.parameter("gate", ml.graph.Shape.init(.f32, &.{ 32, 32 }));
    const up = try builder.parameter("up", ml.graph.Shape.init(.f32, &.{ 32, 32 }));
    const pair = try graph.addNode(.{ .op = .{ .fused_linear_no_bias_pair = .{ .rows = 1, .in_dim = 32, .out_dim = 32 } }, .output_shape = shape, .inputs = .{ input, gate, up, ml.graph.null_node }, .num_inputs = 3 });
    const second = try graph.addNode(.{ .op = .{ .fused_to_float32 = {} }, .output_shape = shape, .inputs = .{ pair, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 1 });
    const activated = try builder.silu(pair);
    const product = try builder.elemMultiply(activated, second);
    const selected = gatedPairedProjection(&graph, pair, second, product) orelse return error.MissingGatedProjection;
    try std.testing.expectEqual(Unary.silu, selected.activation);
    try std.testing.expectEqual(@as(u8, 4), selected.head.covered_count);
    try std.testing.expectEqual(product, selected.output);
    graph.nodeMut(activated).op = .{ .fused_gelu_exact = {} };
    try std.testing.expectEqual(Unary.gelu_exact, gatedPairedProjection(&graph, pair, second, product).?.activation);
    graph.nodeMut(activated).op = .{ .fused_gelu = {} };
    try std.testing.expectEqual(Unary.gelu, gatedPairedProjection(&graph, pair, second, product).?.activation);
    graph.nodeMut(product).output_shape = ml.graph.Shape.init(.f32, &.{ 1, 31 });
    try std.testing.expect(gatedPairedProjection(&graph, pair, second, product) == null);
    graph.nodeMut(product).output_shape = shape;
    graph.nodeMut(product).inputs[1] = pair;
    try std.testing.expect(gatedPairedProjection(&graph, pair, second, product) == null);
}

test "shared gated projection descriptor admits unequal down width and rejects malformed geometry" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const input = try builder.parameter("x", ml.graph.Shape.init(.f32, &.{ 3, 32 }));
    const gate = try builder.parameter("gate", ml.graph.Shape.init(.f32, &.{ 64, 32 }));
    const up = try builder.parameter("up", ml.graph.Shape.init(.f32, &.{ 64, 32 }));
    const weight = try builder.parameter("down", ml.graph.Shape.init(.f32, &.{ 16, 64 }));
    const shape = ml.graph.Shape.init(.f32, &.{ 3, 64 });
    const pair = try graph.addNode(.{ .op = .{ .fused_linear_no_bias_pair = .{ .rows = 3, .in_dim = 32, .out_dim = 64 } }, .output_shape = shape, .inputs = .{ input, gate, up, ml.graph.null_node }, .num_inputs = 3 });
    const second = try graph.addNode(.{ .op = .{ .fused_to_float32 = {} }, .output_shape = shape, .inputs = .{ pair, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 1 });
    const activated = try builder.silu(pair);
    const product = try builder.elemMultiply(activated, second);
    const output = try graph.addNode(.{ .op = .{ .fused_linear_no_bias = .{ .rows = 3, .in_dim = 64, .out_dim = 16 } }, .output_shape = ml.graph.Shape.init(.f32, &.{ 3, 16 }), .inputs = .{ product, weight, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 2 });
    const program = gatedDownProjection(&graph, pair, second, product, output) orelse return error.MissingGatedDownProjection;
    try std.testing.expectEqual(@as(u8, 5), program.gated.head.covered_count);
    try std.testing.expectEqual(@as(u32, 16), program.down.operation.linear.out_dim);
    try std.testing.expectEqual(weight, program.weight);
    graph.nodeMut(output).op.fused_linear_no_bias.in_dim = 32;
    try std.testing.expect(gatedDownProjection(&graph, pair, second, product, output) == null);
    graph.nodeMut(output).op.fused_linear_no_bias.in_dim = 64;
    graph.nodeMut(output).inputs[0] = second;
    try std.testing.expect(gatedDownProjection(&graph, pair, second, product, output) == null);
}

test "shared independent projection descriptor preserves unequal widths and rejects duplicate sources" {
    const a = std.testing.allocator;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const input = try builder.parameter("x", ml.graph.Shape.init(.f32, &.{ 3, 32 }));
    var outputs: [3]ml.graph.NodeId = undefined;
    for ([_]usize{ 64, 32, 16 }, [_][]const u8{ "first", "second", "third" }, &outputs) |width, name, *output| {
        const weight = try builder.parameter(name, ml.graph.Shape.init(.f32, &.{ @intCast(width), 32 }));
        output.* = try graph.addNode(.{ .op = .{ .fused_linear_no_bias = .{ .rows = 3, .in_dim = 32, .out_dim = @intCast(width) } }, .output_shape = ml.graph.Shape.init(.f32, &.{ 3, @intCast(width) }), .inputs = .{ input, weight, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 2 });
    }
    const head = independentProjections(&graph, &outputs) orelse return error.MissingIndependentProjection;
    try std.testing.expectEqual(@as(u8, 3), head.count);
    for (head.linears, [_]u32{ 64, 32, 16 }) |linear, width| try std.testing.expectEqual(width, linear.operation.linear.out_dim);
    try std.testing.expect(independentProjections(&graph, &.{ outputs[0], outputs[0] }) == null);
    graph.nodeMut(outputs[2]).output_shape.dtype = .bf16;
    try std.testing.expect(independentProjections(&graph, &outputs) == null);
}

test "shared head normalization rotary descriptor preserves head geometry and precision" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const shape = ml.graph.Shape.init(.f32, &.{ 6, 64 });
    const input = try b.parameter("x", shape);
    const weight = try b.parameter("w", ml.graph.Shape.init(.f32, &.{32}));
    const flat = try b.reshape(input, ml.graph.Shape.init(.f32, &.{ 12, 32 }));
    const norm = try b.rmsNorm(flat, weight, 32, 0.00001);
    const restored = try b.reshape(norm, shape);
    const output = try graph.addNode(.{ .op = .{ .fused_rope = .{ .seq_len = 3, .head_dim = 32, .rope_dim = 16, .theta = 10000, .freq_scale = 0.5, .position_offset = 7 } }, .output_shape = shape, .inputs = .{ restored, ml.graph.null_node, ml.graph.null_node, ml.graph.null_node }, .num_inputs = 1 });
    const selected = headNormRope(&graph, output) orelse return error.MissingHeadNormRope;
    try std.testing.expectEqualSlices(ml.graph.NodeId, &.{ flat, norm, restored, output }, &selected.covered);
    for ([_]usize{ 7, 7, 8, 8, 9, 9, 7, 7, 8, 8, 9, 9 }, 0..) |expected, chunk| try std.testing.expectEqual(expected, selected.rotary.positionAt(chunk));
    graph.nodeMut(norm).op.fused_rms_norm.dim = 64;
    try std.testing.expect(headNormRope(&graph, output) == null);
    graph.nodeMut(norm).op.fused_rms_norm.dim = 32;
    graph.nodeMut(weight).output_shape.dtype = .bf16;
    try std.testing.expect(headNormRope(&graph, output) == null);
    graph.nodeMut(weight).output_shape.dtype = .f32;
    graph.nodeMut(restored).output_shape = ml.graph.Shape.init(.f32, &.{ 3, 128 });
    try std.testing.expect(headNormRope(&graph, output) == null);
}

test "CUDA gather placement preserves singleton tensor indices" {
    const a = std.testing.allocator;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const table = try builder.parameter("table", ml.graph.Shape.init(.f32, &.{ 32, 4 }));
    const indices = try builder.parameter("tokens", ml.graph.Shape.init(.i64, &.{ 1, 1 }));
    const gathered = try builder.gather(table, indices, ml.graph.Shape.init(.f32, &.{ 1, 1, 4 }));
    const descriptor = lower(&graph, gathered).?;
    try std.testing.expectEqual(@as(u8, 3), descriptor.output_shape.rank());
    try std.testing.expect(@import("../graph/cuda_capabilities.zig").decide(.{ .graph = &graph, .node_id = gathered, .op = graph.node(gathered).op }).can_execute);
    graph.nodeMut(gathered).output_shape = ml.graph.Shape.init(.f32, &.{ 1, 4 });
    try std.testing.expect(lower(&graph, gathered) != null);
    graph.nodeMut(gathered).output_shape = ml.graph.Shape.init(.f32, &.{ 4, 1 });
    try std.testing.expect(lower(&graph, gathered) == null);
}

test "projection ReLU recognizes a flattened row-major dot and its output reshape" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const lhs = try builder.parameter("activation", ml.graph.Shape.init(.f32, &.{ 4, 131 }));
    const rhs = try builder.parameter("weight", ml.graph.Shape.init(.f32, &.{ 131, 259 }));
    const dot = try builder.matmul(lhs, rhs);
    const restore = try builder.reshape(dot, ml.graph.Shape.init(.f32, &.{ 2, 2, 259 }));
    const relu = try builder.relu(restore);

    const direct = projectionRelu(&graph, try builder.relu(dot)).?;
    try std.testing.expectEqualSlices(ml.graph.NodeId, &.{ lhs, rhs }, &direct.inputs);
    try std.testing.expectEqual(@as(usize, 2), direct.count);
    const shaped = projectionRelu(&graph, relu).?;
    try std.testing.expectEqualSlices(ml.graph.NodeId, &.{ dot, restore, relu }, shaped.covered[0..shaped.count]);
    try std.testing.expectEqual(@as(usize, 4 * 259), shaped.dot.elements());
}

test "head-major attention preserves independent query rows and broadcast bias" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const query_shape = ml.graph.Shape.init(.f32, &.{ 2, 3, 4, 64 });
    const key_shape = ml.graph.Shape.init(.f32, &.{ 2, 3, 7, 64 });
    const q = try builder.parameter("q", query_shape);
    const k = try builder.parameter("k", key_shape);
    const v = try builder.parameter("v", key_shape);
    const bias = try builder.parameter("bias", ml.graph.Shape.init(.f32, &.{ 1, 3, 1, 7 }));
    const score = try graph.addNode(.{
        .op = .{ .dot_general = .{
            .num_contracting = 1,
            .num_batch = 2,
            .lhs_contracting = .{ 3, 0, 0, 0, 0, 0, 0, 0 },
            .rhs_contracting = .{ 3, 0, 0, 0, 0, 0, 0, 0 },
            .lhs_batch = .{ 0, 1, 0, 0, 0, 0, 0, 0 },
            .rhs_batch = .{ 0, 1, 0, 0, 0, 0, 0, 0 },
        } },
        .output_shape = ml.graph.Shape.init(.f32, &.{ 2, 3, 4, 7 }),
        .inputs = .{ q, k, ml.graph.null_node, ml.graph.null_node },
        .num_inputs = 2,
    });
    const add_id = try graph.addNode(.{
        .op = .{ .add = {} },
        .output_shape = graph.node(score).output_shape,
        .inputs = .{ bias, score, ml.graph.null_node, ml.graph.null_node },
        .num_inputs = 2,
    });
    const probability = try builder.softmax(add_id);
    var attrs = graph.node(score).op.dot_general;
    attrs.rhs_contracting[0] = 2;
    const output = try graph.addNode(.{
        .op = .{ .dot_general = attrs },
        .output_shape = query_shape,
        .inputs = .{ probability, v, ml.graph.null_node, ml.graph.null_node },
        .num_inputs = 2,
    });
    const program = headMajorUnitAttention(&graph, output).?;
    try std.testing.expectEqual(@as(u32, 4), program.query_rows);
    try std.testing.expectEqual(@as(u32, 7), program.key_rows);
    try std.testing.expectEqual(@as(f32, 1), program.score_scale);
    try std.testing.expectEqual([4]u32{ 0, 7, 0, 1 }, program.bias_strides);
    try std.testing.expectEqual([4]ml.graph.NodeId{ q, k, v, bias }, program.inputs);
    try std.testing.expectEqual([4]ml.graph.NodeId{ score, add_id, probability, output }, program.covered);
    try std.testing.expect(program.key_contract_last);

    const transposed = try builder.transpose(k, &.{ 0, 1, 3, 2 });
    var alternate_score = graph.node(score).*;
    alternate_score.inputs[1] = transposed;
    alternate_score.op.dot_general.rhs_contracting[0] = 2;
    const transposed_score = try graph.addNode(alternate_score);
    const transposed_probs = try builder.softmax(transposed_score);
    var alternate_output = graph.node(output).*;
    alternate_output.inputs[0] = transposed_probs;
    const transposed_output = try graph.addNode(alternate_output);
    const transposed_program = headMajorUnitAttention(&graph, transposed_output).?;
    try std.testing.expect(!transposed_program.key_contract_last);
    try std.testing.expectEqual(transposed, transposed_program.inputs[1]);
    try std.testing.expectEqual(program.key_rows, transposed_program.key_rows);
}

test "Metal row projection head preserves optional bias operands" {
    const a = std.testing.allocator;
    var graph = ml.graph.Graph.init(a);
    defer graph.deinit();
    var b = ml.graph.Builder.init(&graph);
    const x = try b.parameter("x", ml.graph.Shape.init(.f32, &.{ 1, 32 }));
    const bias = try b.parameter("bias", ml.graph.Shape.init(.f32, &.{64}));
    const w0 = try b.parameter("w0", ml.graph.Shape.init(.f32, &.{ 64, 32 }));
    const w1 = try b.parameter("w1", ml.graph.Shape.init(.f32, &.{ 64, 32 }));
    const first = try b.linear(x, w0, bias, 1, 32, 64);
    const second = try b.linearNoBias(x, w1, 1, 32, 64);
    try graph.markOutput(first);
    try graph.markOutput(second);
    try std.testing.expect(metalRowProjectionHead(&graph));
    try std.testing.expect(projectionHead(&graph) == null);
    const head = independentProjectionHead(&graph, graph.outputs.items, true) orelse return error.MissingIndependentProjection;
    try std.testing.expect(head.linears[0].operation.linear.bias);
    try std.testing.expectEqualSlices(ml.graph.NodeId, &.{ bias, ml.graph.null_node }, metalProjectionHead(&graph).?.biases[0..2]);
    try std.testing.expect(!head.linears[1].operation.linear.bias);
    graph.nodeMut(bias).output_shape.dtype = .bf16;
    try std.testing.expect(!metalRowProjectionHead(&graph));
}

test "dense right transpose contracts the original weight axis and retains output geometry" {
    var graph = ml.graph.Graph.init(std.testing.allocator);
    defer graph.deinit();
    var builder = ml.graph.Builder.init(&graph);
    const lhs = try builder.parameter("activation", ml.graph.Shape.init(.f32, &.{ 4, 7 }));
    const weights = try builder.parameter("weight", ml.graph.Shape.init(.f32, &.{ 9, 7 }));
    const transpose = try builder.transpose(weights, &.{ 1, 0 });
    const dot = try builder.matmul(lhs, transpose);
    const selected = TransposedRightDot.match(&graph, dot) orelse return error.MissingDotDescriptor;
    try std.testing.expectEqual(transpose, selected.transpose);
    try std.testing.expectEqualSlices(ml.graph.NodeId, &.{ lhs, weights }, &selected.inputs);
    const geometry = selected.descriptor.operation.dot;
    try std.testing.expect(geometry.rhs_contract_last);
    try std.testing.expectEqual(@as(usize, 4), geometry.m);
    try std.testing.expectEqual(@as(usize, 9), geometry.n);
    try std.testing.expectEqual(@as(usize, 7), geometry.k);
    const direct = try builder.parameter("direct", ml.graph.Shape.init(.f32, &.{ 7, 9 }));
    try std.testing.expect(TransposedRightDot.match(&graph, try builder.matmul(lhs, direct)) == null);
}
