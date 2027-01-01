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

//! Strict device-only boundary-head contracts. Missing kernels are errors;
//! implementations must not download an activation or execute host math.
const std = @import("std");
const CT = @import("../graph/backend_contracts.zig").CT;

pub const max_inputs = 10;

/// Full bucket tables are independent of request text and sequence length.
/// Their physical owner binds the model generation, FP32 math policy and
/// encoder configuration; compact request bucket maps are never cached here.
pub const DerivedKey = union(enum) {
    relative_normalized,
    relative_query: u32,
    relative_key: u32,
    /// Generation-owned row concatenation of one encoder layer's immutable
    /// query, key and value matrices. Shape is `[3 * hidden, hidden]`.
    packed_qkv_weight: u32,
};

pub const PackedQkvResult = struct {
    query: CT,
    key: CT,
    value: CT,
};

/// One packed Q/K/V projection (`boundaryPackedQkv`): the input times the
/// generation-owned `[3 * hidden, hidden]` matrix, plus each bias.
pub const PackedQkvCall = struct {
    input: CT,
    packed_weight: CT,
    query_bias: CT,
    key_bias: CT,
    value_bias: CT,
    rows: usize,
    hidden: usize,
};

/// Three separate strict F32 projections of one input (`boundaryQkv`), as
/// the three `linear` requests they replace, in query, key, value order.
pub const QkvCall = struct {
    input: CT,
    query_weight: CT,
    query_bias: CT,
    key_weight: CT,
    key_bias: CT,
    value_weight: CT,
    value_bias: CT,
    rows: usize,
    hidden: usize,
};

pub const FusedFfnRequest = struct {
    input: CT,
    residual: CT,
    first_weight: CT,
    first_bias: CT,
    second_weight: CT,
    second_bias: CT,
    norm_weight: CT,
    norm_bias: CT,
    rows: usize,
    hidden: usize,
    intermediate: usize,
    eps: f32,
};

/// Physical encoder weight representation. Activations and every task head
/// remain FP32; this type never authorizes dequantization or a dense mirror.
pub const WeightPrecision = enum {
    f32,
    f16,
    bf16,
    q8_0,
    q4_0,
    q4_k,

    pub fn byteLen(self: WeightPrecision, rows: usize, columns: usize) !usize {
        if (rows == 0 or columns == 0 or rows > std.math.maxInt(i32) or columns > std.math.maxInt(i32))
            return error.InvalidBoundaryDeviceShape;
        const values = try std.math.mul(usize, rows, columns);
        if (values > std.math.maxInt(i32)) return error.ResourceLimitExceeded;
        const block: usize = switch (self) {
            .f32, .f16, .bf16 => 1,
            .q8_0, .q4_0 => 32,
            .q4_k => 256,
        };
        const size: usize = switch (self) {
            .f32 => 4,
            .f16, .bf16 => 2,
            .q8_0 => 34,
            .q4_0 => 18,
            .q4_k => 144,
        };
        if (columns % block != 0) return error.InvalidGlinerBoundaryQuantizationShape;
        return std.math.mul(usize, values / block, size);
    }
};

pub const Request = union(enum) {
    upload_f32: struct { values: []const f32, shape: []const i32 },
    upload_i32: struct { values: []const i32, shape: []const i32 },
    /// Only weights may originate on the host. Activations require resident
    /// storage; FP16 activation storage is converted by a device kernel.
    resident_f32: struct { input: CT, allow_host_weight: bool = false, source_precision: enum { f32, f16 } = .f32 },
    /// Requires the session's immutable FP32 physical owner. Missing weights,
    /// stale generations or an unprepared owner are errors, never uploads.
    load_f32_weight: struct { name: []const u8, shape: []const i64 },
    load_f32_derived: struct { key: DerivedKey, shape: []const i64 },
    /// Preparation-only publication retains physical storage, never this CT.
    publish_f32_derived: struct { key: DerivedKey, shape: []const i64, input: CT },
    /// Load and retain native checkpoint bytes. The backend verifies exact
    /// shape and physical encoding before preparing any device allocation.
    load_matrix: struct { name: []const u8, rows: usize, columns: usize, precision: WeightPrecision },
    linear: struct { input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize },
    linear_reduced: struct { input: CT, weight: CT, bias: CT, rows: usize, in_dim: usize, out_dim: usize, precision: WeightPrecision },
    embedding_reduced: struct { weight: CT, ids: []const i64, vocabulary: usize, width: usize, precision: WeightPrecision },
    kernel: Kernel,
};

/// The boundary operations as `ComputeBackend` entries (`boundaryUpload`,
/// `boundaryWeight`, `boundaryLinear`, `boundaryEmbedding`, `boundaryKernel`,
/// `relativeBoundaryAttention`). Each call is a request of tensors, plain
/// values and slices, so a forward written against them is recorded and run
/// by `PlanCompute` like any other operator. Each computes exactly what the
/// matching `Request` computes, on the same kernels.
pub const UploadCall = struct {
    /// Exactly one of the two is set.
    float_values: ?[]const f32 = null,
    integer_values: ?[]const i32 = null,
    shape: []const i32,
};

pub const WeightSource = enum(u8) {
    /// A checkpoint tensor, as an F32 device tensor (`resident_f32` over the
    /// session's weight, or `load_f32_weight` with `resident`).
    checkpoint,
    /// The model's immutable prepared owner (`load_f32_weight`).
    resident,
    /// A prepared owner's derived table (`load_f32_derived`).
    derived,
    /// A reduced-precision matrix in its checkpoint encoding (`load_matrix`).
    matrix,
};

pub const WeightCall = struct {
    source: WeightSource,
    name: []const u8 = "",
    shape: []const i64 = &.{},
    derived: DerivedKey = .relative_normalized,
    rows: usize = 0,
    columns: usize = 0,
    precision: WeightPrecision = .f32,
};

/// `input`, an activation another stage produced, as a strict F32 device
/// tensor of its own (`resident_f32`; `half_input` converts F16).
pub const ActivationCall = struct {
    input: CT,
    half_input: bool = false,
};

/// `linear` (F32 `weight`) or `linear_reduced` (`precision` other than F32).
/// Publish a derived table into the model's prepared owner
/// (`boundaryPublishDerived`), during resident preparation only.
pub const PublishCall = struct {
    key: DerivedKey,
    shape: []const i64,
    input: CT,
};

pub const LinearCall = struct {
    input: CT,
    weight: CT,
    bias: CT,
    rows: usize,
    in_dim: usize,
    out_dim: usize,
    precision: WeightPrecision = .f32,
};

pub const EmbeddingCall = struct {
    weight: CT,
    ids: []const i64,
    vocabulary: usize,
    width: usize,
    precision: WeightPrecision,
};

pub const KernelCall = struct {
    kind: Kind,
    inputs: []const ?CT,
    dims: [8]u32 = @splat(0),
    scalars: [4]f32 = @splat(0),

    pub fn kernel(self: *const KernelCall) !Kernel {
        if (self.inputs.len > max_inputs) return error.InvalidBoundaryDeviceShape;
        var result = Kernel{ .kind = self.kind, .dims = self.dims, .scalars = self.scalars };
        for (self.inputs, 0..) |input, i| result.inputs[i] = input;
        _ = try result.layout();
        return result;
    }
};

/// DeBERTa disentangled attention over one request's rows. `query`, `key`
/// and `value` are [batch * sequence, heads * head_dim]; `relative_query`
/// and `relative_key` are [relative_rows, heads * head_dim];
/// `relative_ids` (i32, 2 * sequence - 1) maps a relative offset to its row;
/// `mask` (i32, batch * sequence) is the attention mask.
pub const RelativeAttentionCall = struct {
    query: CT,
    key: CT,
    value: CT,
    relative_query: CT,
    relative_key: CT,
    relative_ids: CT,
    mask: CT,
    batch: usize,
    sequence: usize,
    heads: usize,
    head_dim: usize,
    relative_rows: usize,

    pub fn kernel(self: *const RelativeAttentionCall) !Kernel {
        var result = Kernel{ .kind = .deberta_attention };
        const dims = [_]usize{ self.batch, self.sequence, self.heads, self.head_dim, self.relative_rows };
        for (dims, 0..) |value, i| result.dims[i] = std.math.cast(u32, value) orelse return error.InvalidBoundaryDeviceShape;
        result.inputs[0..7].* = .{ self.query, self.key, self.value, self.relative_query, self.relative_key, self.relative_ids, self.mask };
        _ = try result.layout();
        return result;
    }
};

/// Numeric values form the private Zig/MSL ABI. Keep the implementation in
/// metal_kernels.m in sync, and never pass an unchecked descriptor to Metal.
pub const Kind = enum(u32) {
    bias = 0,
    norm = 1,
    boundary_side = 2,
    concat = 3,
    add = 4,
    mask_rows = 5,
    banded_attention = 6,
    swiglu = 7,
    marginals = 8,
    inside_prefix = 9,
    content_prefix = 10,
    endpoints = 11,
    length_features = 12,
    range_mean = 13,
    shared_sum = 14,
    film = 15,
    gelu = 16,
    shared_score = 17,
    concat_queries = 18,
    cast_half = 19,
    rotary = 20,
    sigmoid = 21,
    explicit_prior = 22,
    explicit_compat = 23,
    explicit_difference = 24,
    explicit_range_mean = 25,
    explicit_base = 26,
    explicit_content = 27,
    explicit_finish = 28,
    gather_i32 = 29,
    deberta_attention = 30,
    relu = 31,
    interval_means = 32,
    relation_gated_score = 33,
    record_attention = 34,
    record_assign = 35,
    /// Generic training routes normalize negative indices; boundary gather's
    /// existing -1 padding sentinel is intentionally a separate operation.
    gather_i32_exact = 36,
    scatter_add_i32 = 37,
    fill_zero = 38,
    scatter_grouped_i32 = 39,
    norm_chunks = 40,
    norm_merge = 41,
    // Laya uses this strict device dispatcher; no host fallback is permitted.
    laya_qkv = 42,
    laya_geglu = 43,
    laya_window = 44,
    laya_type_add = 45,
    laya_action_features = 46,
    laya_decisions = 47,
    laya_exact_gelu = 48,
    laya_logits = 49,
    /// Packed [rows, 3 * hidden] -> [3, rows, hidden], split-half Q/K RoPE.
    packed_qkv_rope = 50,
    /// Centered-variance norm(a+b), optionally followed by its residual sum.
    add_norm_centered = 51,
    /// `fused_rope_table` (ops/rope_table.zig): rows, width, head_dim, inverse.
    rope_table = 52,
    /// `fused_geglu_backward` (ops/geglu.zig): rows, width.
    geglu_backward = 53,
    /// `fused_qkv_rope_table` (ops/rope_table.zig applyQkv): rows, width,
    /// head_dim, inverse.
    qkv_rope_table = 54,
    /// Inverted-dropout mask (ops/dropout_mask.zig): count, seed low, seed
    /// high, drop threshold; scalars[0] is the keep scale.
    dropout_mask = 55,
};

pub const Params = extern struct {
    kind: u32,
    dims: [8]u32 = @splat(0),
    scalars: [4]f32 = @splat(0),
};

pub const Kernel = struct {
    kind: Kind,
    inputs: [max_inputs]?CT = @splat(null),
    dims: [8]u32 = @splat(0),
    scalars: [4]f32 = @splat(0),

    pub fn params(self: Kernel) Params {
        return .{ .kind = @backingInt(self.kind), .dims = self.dims, .scalars = self.scalars };
    }

    pub fn layout(self: Kernel) !Layout {
        return layoutFor(self.kind, self.dims, self.scalars);
    }
};

pub const Layout = struct {
    input_elements: [max_inputs]usize = @splat(0),
    integer_inputs: u16 = 0,
    output_elements: usize = 0,
    work_items: usize = 0,
    simd_groups: bool = false,
};

fn mul(values: []const u32) !usize {
    var result: usize = 1;
    for (values) |v| {
        if (v == 0) return error.InvalidBoundaryDeviceShape;
        result = try std.math.mul(usize, result, v);
    }
    if (result > std.math.maxInt(i32)) return error.ResourceLimitExceeded;
    return result;
}

fn shape(values: []const usize) !usize {
    var result: usize = 1;
    for (values) |v| {
        if (v == 0) return error.InvalidBoundaryDeviceShape;
        result = try std.math.mul(usize, result, v);
    }
    if (result > std.math.maxInt(i32)) return error.ResourceLimitExceeded;
    return result;
}

pub fn layoutFor(kind: Kind, d: [8]u32, scalars: [4]f32) !Layout {
    var r = Layout{};
    for (scalars) |v| if (!std.math.isFinite(v)) return error.InvalidBoundaryDeviceShape;
    switch (kind) {
        .packed_qkv_rope => { // rows, hidden, head_dim; explicit int32 positions
            if (d[2] == 0 or d[1] % d[2] != 0 or d[2] % 2 != 0 or scalars[0] <= 0) return error.InvalidBoundaryDeviceShape;
            r.output_elements = try shape(&.{ d[0], d[1], 3 });
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = d[0];
            r.integer_inputs = 1 << 1;
        },
        .dropout_mask => {
            if (d[0] == 0) return error.InvalidBoundaryDeviceShape;
            r.output_elements = d[0];
        },
        .qkv_rope_table => { // rows, width, head_dim, inverse
            if (d[2] == 0 or d[2] % 2 != 0 or d[1] == 0 or d[1] % d[2] != 0 or d[3] > 1) return error.InvalidBoundaryDeviceShape;
            r.output_elements = try shape(&.{ d[0], d[1], 3 });
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = try shape(&.{ d[0], d[1] / 2 });
            r.input_elements[2] = r.input_elements[1];
        },
        .geglu_backward => { // rows, width: x [rows, 2*width], dout [rows, width]
            r.output_elements = try shape(&.{ d[0], d[1], 2 });
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = try mul(d[0..2]);
        },
        .rope_table => { // rows, width, head_dim, inverse
            if (d[2] == 0 or d[2] % 2 != 0 or d[1] == 0 or d[1] % d[2] != 0 or d[3] > 1) return error.InvalidBoundaryDeviceShape;
            r.output_elements = try mul(d[0..2]);
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = r.output_elements / 2;
            r.input_elements[2] = r.output_elements / 2;
        },
        .add_norm_centered => { // rows, hidden, retain_sum
            if (d[2] > 1 or d[1] > 4096 or scalars[0] <= 0) return error.InvalidBoundaryDeviceShape;
            const elements = try mul(d[0..2]);
            r.input_elements[0] = elements;
            r.input_elements[1] = elements;
            r.input_elements[2] = d[1];
            r.input_elements[3] = d[1];
            r.output_elements = try shape(&.{ elements, @as(usize, d[2]) + 1 });
            r.work_items = try shape(&.{ d[0], 32 });
            r.simd_groups = true;
        },
        .laya_qkv => { // rows,hidden,heads,sequence,part,rotate
            if (d[2] == 0 or d[1] % d[2] != 0 or (d[1] / d[2]) % 2 != 0 or d[3] == 0 or d[4] > 2 or d[5] > 1 or (d[5] == 1 and scalars[0] <= 0)) return error.InvalidBoundaryDeviceShape;
            r.output_elements = try mul(d[0..2]);
            r.input_elements[0] = try shape(&.{ r.output_elements, 3 });
        },
        .laya_geglu => {
            r.output_elements = try mul(d[0..2]);
            r.input_elements[0] = try shape(&.{ r.output_elements, 2 });
        },
        .laya_window => { // heads,sequence,half-window
            r.output_elements = try shape(&.{ d[0], d[1], d[1] });
        },
        .laya_type_add => { // batch,sequence,hidden
            r.output_elements = try mul(d[0..3]);
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = try shape(&.{ 3, d[2] });
            r.input_elements[2] = d[0];
            r.integer_inputs = 1 << 2;
        },
        .laya_action_features => { // batch,sequence,hidden,options
            if (d[3] < 2 or d[3] > 20) return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try mul(d[0..3]);
            r.input_elements[1] = try shape(&.{ d[0], d[3] });
            r.input_elements[2] = r.input_elements[1];
            r.integer_inputs = 1 << 2;
            r.output_elements = try shape(&.{ d[0], @as(usize, d[2]) + 4 });
        },
        .laya_decisions, .laya_logits => { // batch,options,actions
            if (d[1] < 2 or d[1] > 20 or d[2] < 1 or d[2] > 33) return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try mul(d[0..2]);
            r.input_elements[1] = try shape(&.{ d[0], d[2] });
            r.input_elements[2] = r.input_elements[0];
            r.integer_inputs = 1 << 2;
            if (kind == .laya_decisions) {
                r.input_elements[3] = d[0];
                r.integer_inputs |= 1 << 3;
                r.input_elements[4] = 12;
                r.output_elements = try shape(&.{ d[0], @as(usize, d[1]) + 6 });
                r.work_items = d[0];
            } else r.output_elements = try shape(&.{ d[0], @as(usize, d[1]) + d[2] });
        },
        .laya_exact_gelu => {
            r.output_elements = try mul(d[0..1]);
            r.input_elements[0] = r.output_elements;
        },
        .bias, .norm => {
            r.output_elements = try mul(d[0..2]);
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = d[1];
            if (kind == .norm) {
                if (scalars[0] <= 0 or d[1] > 4096) return error.InvalidBoundaryDeviceShape;
                r.input_elements[2] = d[1];
                r.work_items = try shape(&.{ d[0], 32 });
                r.simd_groups = true;
            }
        },
        .boundary_side => { // B,L,H,side. Lengths count body+prefix words.
            if (d[3] > 1 or d[1] == std.math.maxInt(u32)) return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try mul(d[0..3]);
            r.input_elements[1] = d[2];
            r.input_elements[2] = d[2];
            r.input_elements[3] = d[0];
            r.integer_inputs = 1 << 3;
            r.output_elements = try shape(&.{ d[0], @as(usize, d[1]) + 1, d[2] });
        },
        .concat => { // rows,left_dim,right_dim
            r.input_elements[0] = try mul(d[0..2]);
            r.input_elements[1] = try shape(&.{ d[0], d[2] });
            r.output_elements = try shape(&.{ d[0], try std.math.add(usize, d[1], d[2]) });
        },
        .add => {
            r.output_elements = try mul(d[0..1]);
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = r.output_elements;
        },
        .mask_rows, .swiglu => {
            r.output_elements = try mul(d[0..2]);
            r.input_elements[0] = try shape(&.{ r.output_elements, if (kind == .swiglu) @as(usize, 2) else 1 });
            if (kind == .mask_rows) {
                r.input_elements[1] = d[0];
                r.integer_inputs = 1 << 1;
            }
        },
        .banded_attention => { // B,N,heads,head_dim,window
            if (d[3] > 32 or d[4] > 8192) return error.UnsupportedBoundaryDeviceGeometry;
            r.output_elements = try mul(d[0..4]);
            r.input_elements[0] = try shape(&.{ r.output_elements, 3 });
            r.input_elements[1] = d[0];
            r.integer_inputs = 1 << 1;
            r.work_items = try shape(&.{ d[0], d[1], d[2], 32 });
            r.simd_groups = true;
        },
        .marginals => { // B,N,Q,D,is_boundary
            if (d[4] > 1) return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try shape(&.{ d[0], d[1], d[3] });
            r.input_elements[1] = try shape(&.{ d[0], d[2], d[3] });
            r.input_elements[2] = d[0];
            r.input_elements[3] = try shape(&.{ d[0], d[2] });
            r.integer_inputs = (1 << 2) | (1 << 3);
            r.output_elements = try mul(d[0..3]);
        },
        .inside_prefix => { // B,L,Q. Packed [B,Q,L+2]: leading zero, prefix, mean.
            r.input_elements[0] = try mul(d[0..3]);
            r.input_elements[1] = d[0];
            r.input_elements[2] = try shape(&.{ d[0], d[2] });
            r.integer_inputs = (1 << 1) | (1 << 2);
            r.output_elements = try shape(&.{ d[0], @as(usize, d[1]) + 2, d[2] });
            r.work_items = r.input_elements[2];
        },
        .content_prefix => { // B,L,D
            r.input_elements[0] = try mul(d[0..3]);
            r.input_elements[1] = d[0];
            r.integer_inputs = 1 << 1;
            r.output_elements = try shape(&.{ d[0], @as(usize, d[1]) + 1, d[2] });
            r.work_items = try shape(&.{ d[0], d[2] });
        },
        .endpoints, .range_mean => { // B,N,C,D
            r.input_elements[0] = try shape(&.{ d[0], d[1], d[3] });
            r.input_elements[1] = try shape(&.{ d[0], d[2], 2 });
            r.integer_inputs = 1 << 1;
            r.output_elements = try shape(&.{ d[0], d[2], d[3], if (kind == .endpoints) @as(usize, 2) else 1 });
        },
        .length_features => { // B,C
            r.input_elements[0] = try shape(&.{ d[0], d[1], 2 });
            r.input_elements[1] = d[0];
            r.integer_inputs = 3;
            r.output_elements = try shape(&.{ d[0], d[1], 3 });
        },
        .shared_sum => { // B,N,C,D
            r.input_elements[0] = try shape(&.{ d[0], d[1], d[3] });
            r.input_elements[1] = r.input_elements[0];
            r.output_elements = try shape(&.{ d[0], d[2], d[3] });
            r.input_elements[2] = r.output_elements;
            r.input_elements[3] = r.output_elements;
            r.input_elements[4] = try shape(&.{ d[0], d[2], 2 });
            r.integer_inputs = 1 << 4;
        },
        .film => { // B,C,Q,P,query_start,query_count
            if (d[4] > d[2] or d[5] > d[2] - d[4]) return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try shape(&.{ d[0], d[1], d[3] });
            r.input_elements[1] = try shape(&.{ d[0], d[2], d[3], 2 });
            r.output_elements = try shape(&.{ d[0], d[1], d[5], d[3] });
        },
        .gelu, .cast_half, .sigmoid => {
            r.output_elements = try mul(d[0..1]);
            r.input_elements[0] = r.output_elements;
        },
        .shared_score => { // B,N,C,Q,P,query_start,query_count,use_inside
            if (d[5] > d[3] or d[6] > d[3] - d[5] or d[7] > 1) return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try shape(&.{ d[0], d[2], d[4] });
            r.input_elements[1] = try shape(&.{ d[0], d[3], d[4] });
            r.output_elements = try shape(&.{ d[0], d[6], d[2] });
            r.input_elements[2] = r.output_elements;
            r.input_elements[3] = try shape(&.{ d[0], d[3], d[1] });
            r.input_elements[4] = r.input_elements[3];
            r.input_elements[5] = try shape(&.{ d[0], d[3], @as(usize, d[1]) + 1 });
            r.input_elements[6] = try shape(&.{ d[0], d[2], 2 });
            r.input_elements[7] = try shape(&.{ d[0], d[2] });
            r.input_elements[8] = try shape(&.{ d[0], d[3] });
            r.integer_inputs = (1 << 6) | (1 << 7) | (1 << 8);
        },
        .concat_queries => { // B,leftQ,rightQ,C
            r.input_elements[0] = try shape(&.{ d[0], d[1], d[3] });
            r.input_elements[1] = try shape(&.{ d[0], d[2], d[3] });
            r.output_elements = try shape(&.{ d[0], try std.math.add(usize, d[1], d[2]), d[3] });
        },
        .rotary => { // B,N,D, theta in scalars[0]. Consecutive even/odd pairs.
            if (d[2] % 2 != 0 or scalars[0] <= 0) return error.InvalidBoundaryDeviceShape;
            r.output_elements = try mul(d[0..3]);
            r.input_elements[0] = r.output_elements;
        },
        .gather_i32 => { // source_rows,dim,output_rows. -1 maps to a zero row.
            r.input_elements[0] = try mul(d[0..2]);
            r.input_elements[1] = d[2];
            r.integer_inputs = 1 << 1;
            r.output_elements = try shape(&.{ d[2], d[1] });
        },
        .deberta_attention => { // B,S,heads,head_dim,relative_rows
            if (d[3] > 128) return error.UnsupportedBoundaryDeviceGeometry;
            r.output_elements = try mul(d[0..4]);
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = r.output_elements;
            r.input_elements[2] = r.output_elements;
            r.input_elements[3] = try shape(&.{ d[4], d[2], d[3] });
            r.input_elements[4] = r.input_elements[3];
            r.input_elements[5] = try std.math.sub(usize, try shape(&.{ d[1], 2 }), 1);
            r.input_elements[6] = try mul(d[0..2]);
            r.integer_inputs = (1 << 5) | (1 << 6);
            r.work_items = try shape(&.{ d[0], d[1], d[2], 32 });
            r.simd_groups = true;
        },
        .relu => {
            r.output_elements = try mul(d[0..1]);
            r.input_elements[0] = r.output_elements;
        },
        .gather_i32_exact, .scatter_add_i32 => { // rows,columns,index_count
            const input_rows = if (kind == .gather_i32_exact) d[0] else d[2];
            const output_rows = if (kind == .gather_i32_exact) d[2] else d[0];
            r.input_elements[0] = try shape(&.{ input_rows, d[1] });
            r.input_elements[1] = try mul(d[2..3]);
            r.integer_inputs = 1 << 1;
            r.output_elements = try shape(&.{ output_rows, d[1] });
        },
        .fill_zero => r.output_elements = try mul(d[0..1]),
        .scatter_grouped_i32 => { // output_rows,columns,value_rows,unique_rows
            r.input_elements[0] = try shape(&.{ d[2], d[1] });
            r.input_elements[1] = try mul(d[3..4]);
            r.input_elements[2] = try std.math.add(usize, d[3], 1);
            r.input_elements[3] = d[2];
            r.integer_inputs = (1 << 1) | (1 << 2) | (1 << 3);
            r.output_elements = try mul(d[0..2]);
            r.work_items = try shape(&.{ d[3], d[1] });
        },
        .norm_chunks => { // element_count,chunk_size
            if (d[1] != 1024) return error.InvalidBoundaryDeviceShape;
            const chunks = std.math.divCeil(u32, d[0], d[1]) catch return error.InvalidBoundaryDeviceShape;
            r.input_elements[0] = try mul(d[0..1]);
            r.output_elements = try shape(&.{ chunks, 3 });
            r.work_items = try shape(&.{ chunks, 32 });
            r.simd_groups = true;
        },
        .norm_merge => { // chunk_count
            r.input_elements[0] = try shape(&.{ d[0], 3 });
            r.output_elements = 3;
            r.work_items = 32;
            r.simd_groups = true;
        },
        .interval_means => { // intervals,hidden; each interval has start/end rows.
            r.output_elements = try mul(d[0..2]);
            r.input_elements[0] = try shape(&.{ r.output_elements, 2 });
            r.input_elements[1] = d[0];
        },
        .relation_gated_score => { // pairs,hidden
            r.output_elements = try mul(d[0..1]);
            r.input_elements[0] = r.output_elements;
            r.input_elements[1] = try mul(d[0..2]);
            r.input_elements[2] = r.input_elements[1];
            r.input_elements[3] = r.input_elements[1];
            r.input_elements[4] = r.output_elements;
            r.input_elements[5] = r.output_elements;
            r.integer_inputs = 1 << 5;
        },
        .record_attention => { // instances,candidates,record_dim,hidden
            if (d[2] > 256 or d[3] > 768) return error.UnsupportedBoundaryDeviceGeometry;
            r.input_elements[0] = try shape(&.{ d[0], d[2] });
            r.input_elements[1] = try shape(&.{ d[1], d[2] });
            r.input_elements[2] = try shape(&.{ d[1], d[3] });
            r.output_elements = try shape(&.{ d[0], d[3] });
            r.input_elements[3] = r.output_elements;
            r.work_items = try shape(&.{ d[0], 32 });
            r.simd_groups = true;
        },
        .record_assign => { // instances,record_dim,fields,total_candidates (may be zero)
            r.input_elements[0] = try mul(d[0..2]);
            r.input_elements[1] = try shape(&.{ d[2], d[1] });
            // With no candidates the existing null vector is a safe dummy.
            r.input_elements[2] = try shape(&.{ @max(d[3], 1), d[1] });
            r.input_elements[3] = d[1];
            r.input_elements[4] = try shape(&.{@as(usize, d[2]) + 1});
            r.integer_inputs = 1 << 4;
            r.output_elements = try shape(&.{ d[0], try std.math.add(usize, d[2], d[3]) });
        },
        .explicit_prior, .explicit_compat, .explicit_difference, .explicit_range_mean, .explicit_base, .explicit_content, .explicit_finish => {
            // B,N,Q,C,width,flat_offset,flat_count,compat_heads.
            const slots = try shape(&.{ d[0], d[2], d[3] });
            if (d[1] == 0 or d[6] == 0 or d[5] > slots or d[6] > slots - d[5]) return error.InvalidBoundaryDeviceShape;
            const endpoints = try shape(&.{ d[0], d[1], if (kind == .explicit_finish) @as(usize, 1) else d[4] });
            const queries = try shape(&.{ d[0], d[2] });
            const spans = try shape(&.{ slots, 2 });
            r.output_elements = d[6];
            switch (kind) {
                .explicit_prior, .explicit_compat => {
                    if (d[4] % 2 != 0) return error.InvalidBoundaryDeviceShape;
                    r.input_elements[0] = endpoints;
                    r.input_elements[1] = endpoints;
                    r.input_elements[2] = try shape(&.{ queries, d[4] / 2 });
                    r.input_elements[3] = spans;
                    r.input_elements[4] = slots;
                    r.integer_inputs = (1 << 3) | (1 << 4);
                    if (kind == .explicit_compat) {
                        if (d[7] == 0 or d[4] % d[7] != 0) return error.InvalidBoundaryDeviceShape;
                        r.output_elements = try shape(&.{ d[6], d[7] });
                    }
                },
                .explicit_difference, .explicit_range_mean => {
                    r.input_elements[0] = endpoints;
                    if (kind == .explicit_difference) {
                        r.input_elements[1] = endpoints;
                        r.input_elements[2] = spans;
                        r.integer_inputs = 1 << 2;
                        r.output_elements = try shape(&.{ d[6], d[4], 2 });
                    } else {
                        r.input_elements[1] = spans;
                        r.integer_inputs = 1 << 1;
                        r.output_elements = try shape(&.{ d[6], d[4] });
                    }
                },
                .explicit_base => {
                    r.input_elements[0] = d[6];
                    r.input_elements[1] = d[6];
                    r.input_elements[2] = d[6];
                    r.input_elements[3] = try shape(&.{ queries, d[1] });
                    r.input_elements[4] = r.input_elements[3];
                    r.input_elements[5] = spans;
                    r.integer_inputs = 1 << 5;
                },
                .explicit_content => {
                    r.input_elements[0] = d[6];
                    r.input_elements[1] = try shape(&.{ d[6], d[4] });
                    r.input_elements[2] = try shape(&.{ queries, d[4] });
                    r.input_elements[3] = d[6];
                },
                .explicit_finish => {
                    r.input_elements[0] = d[6];
                    r.input_elements[1] = try shape(&.{ queries, @as(usize, d[1]) + 1 });
                    r.input_elements[2] = queries;
                    r.input_elements[3] = try shape(&.{ queries, 3 });
                    r.input_elements[4] = spans;
                    r.input_elements[5] = slots;
                    r.input_elements[6] = d[0];
                    r.integer_inputs = (1 << 4) | (1 << 5) | (1 << 6);
                },
                else => unreachable,
            }
        },
    }
    if (r.work_items == 0) r.work_items = r.output_elements;
    return r;
}

test "boundary device layouts reject overflow and bound attention memory" {
    try built_architectures.skipUnless(.gliner);
    const small = try layoutFor(.banded_attention, .{ 2, 7, 4, 4, 128, 0, 0, 0 }, @splat(0));
    try std.testing.expectEqual(@as(usize, 2 * 7 * 16), small.output_elements);
    const long = try layoutFor(.banded_attention, .{ 1, 8193, 4, 32, 128, 0, 0, 0 }, @splat(0));
    try std.testing.expectEqual(@as(usize, 8193 * 128 * 3), long.input_elements[0]);
    try std.testing.expectEqual(@as(usize, 8193 * 128), long.output_elements);
    try std.testing.expectError(error.ResourceLimitExceeded, layoutFor(.shared_score, .{ 8, 8193, 192, 256, 0xffffffff, 0, 32, 1 }, @splat(0)));
    try std.testing.expectError(error.InvalidBoundaryDeviceShape, layoutFor(.film, .{ 1, 192, 3, 128, 2, 2, 0, 0 }, @splat(0)));
    try std.testing.expectError(error.UnsupportedBoundaryDeviceGeometry, layoutFor(.banded_attention, .{ 1, 7, 4, 64, 128, 0, 0, 0 }, @splat(0)));
    const encoder = try layoutFor(.deberta_attention, .{ 1, 16384, 12, 64, 512, 0, 0, 0 }, @splat(0));
    try std.testing.expectEqual(@as(usize, 16384 * 768), encoder.output_elements);
    try std.testing.expectEqual(@as(usize, 512 * 768), encoder.input_elements[3]);
    try std.testing.expectEqual(@as(usize, 2 * 16384 - 1), encoder.input_elements[5]);
    try std.testing.expectEqual(@as(u16, (1 << 5) | (1 << 6)), encoder.integer_inputs);
    try std.testing.expectError(error.UnsupportedBoundaryDeviceGeometry, layoutFor(.deberta_attention, .{ 1, 7, 4, 129, 512, 0, 0, 0 }, @splat(0)));
    const gather = try layoutFor(.gather_i32, .{ 250112, 768, 4096, 0, 0, 0, 0, 0 }, @splat(0));
    try std.testing.expectEqual(@as(u16, 1 << 1), gather.integer_inputs);
    try std.testing.expectEqual(@as(usize, 4096 * 768), gather.output_elements);
}

test "boundary device precision sizes preserve packed row blocks" {
    try built_architectures.skipUnless(.gliner);
    try std.testing.expectEqual(@as(usize, 256 * 384 * 4), try WeightPrecision.f32.byteLen(384, 256));
    try std.testing.expectEqual(@as(usize, 256 * 384 * 2), try WeightPrecision.f16.byteLen(384, 256));
    try std.testing.expectEqual(@as(usize, 8 * 384 * 34), try WeightPrecision.q8_0.byteLen(384, 256));
    try std.testing.expectEqual(@as(usize, 8 * 384 * 18), try WeightPrecision.q4_0.byteLen(384, 256));
    try std.testing.expectEqual(@as(usize, 384 * 144), try WeightPrecision.q4_k.byteLen(384, 256));
    try std.testing.expectError(error.InvalidGlinerBoundaryQuantizationShape, WeightPrecision.q4_k.byteLen(384, 384));
    try std.testing.expectError(error.InvalidBoundaryDeviceShape, WeightPrecision.f16.byteLen(0, 256));
    try std.testing.expectError(error.ResourceLimitExceeded, WeightPrecision.f32.byteLen(std.math.maxInt(i32), 2));
}

const built_architectures = @import("../architectures/built.zig");
