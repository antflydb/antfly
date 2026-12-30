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
const shape_mod = @import("shape.zig");
const Shape = shape_mod.Shape;
const DType = shape_mod.DType;
const max_rank = shape_mod.max_rank;

pub const NodeId = u32;
pub const null_node: NodeId = std.math.maxInt(NodeId);

// ── Primitive Op Types ─────────────────────────────────────────────────

pub const PrimitiveOp = enum(u8) {
    // Constants & parameters
    parameter,
    constant,

    // Elementwise unary
    neg,
    sqrt,
    rsqrt,
    exp,
    log,
    sin,
    cos,
    tanh,
    erf,
    abs,

    // Elementwise binary
    add,
    mul,
    sub,
    div,

    // Comparison
    less_than,
    where_select,

    // Reduction
    reduce_sum,
    reduce_max,
    reduce_mean,
    argmax,

    // Shape manipulation
    reshape,
    transpose,
    broadcast_in_dim,
    slice,
    concat,
    range,
    shape_of,
    size_of,

    // Data movement
    gather,
    scatter_add,

    // Contraction
    dot_general,

    // Convolution
    conv_general,
    average_pool,

    // Type conversion
    convert_dtype,
};

// ── Fused Op Types (matching ComputeBackend VTable) ────────────────────

pub const FusedOp = enum(u8) {
    linear,
    linear_no_bias,
    linear_no_bias_pair,
    embedding_lookup,
    layer_norm,
    rms_norm,
    gelu,
    relu,
    silu,
    quick_gelu,
    sigmoid,
    tanh_act,
    concat,
    elem_add,
    elem_multiply,
    scaled_dot_product_attention,
    causal_self_attention,
    cross_attention,
    gqa_causal_attention,
    gqa_paged_attention,
    relative_position_bias,
    disentangled_relative_attention,
    windowed_self_attention,
    channel_self_attention,
    rope,
    rope_per_item,
    conv1d,
    conv2d,
    token_grid_conv2d,
    from_float32,
    from_float32_shape,
    to_float32,
    moe_linear_no_bias,
    moe_linear_no_bias_pair,
    moe_scatter_add,
    moe_select_routes,
    take_rows,
    zero_tensor,
};

// ── Op Attributes ──────────────────────────────────────────────────────

pub const ReduceAttrs = struct {
    axes: [max_rank]u8 = @splat(0),
    num_axes: u8 = 0,
};

pub const ArgReduceAttrs = struct {
    axis: u8 = 0,
    keepdims: bool = true,
};

pub const ReshapeAttrs = struct {
    new_shape: Shape,
    /// ONNX Reshape may compute its target from request-dependent shape
    /// arithmetic. In that case input 1 carries the exact target dimensions
    /// and the static new_shape is only an import/planning approximation.
    runtime_shape: bool = false,
    allow_zero: bool = false,
};

pub const TransposeAttrs = struct {
    perm: [max_rank]u8 = @splat(0),
    num_axes: u8 = 0,
};

pub const BroadcastAttrs = struct {
    target_shape: Shape,
    broadcast_axes: [max_rank]u8 = @splat(0),
    num_axes: u8 = 0,
};

pub const SliceAttrs = struct {
    starts: [max_rank]i64 = @splat(0),
    limits: [max_rank]i64 = @splat(0),
    strides: [max_rank]i64 = @splat(1),
    num_axes: u8 = 0,
    /// ONNX Slice can derive starts/limits from runtime shape subgraphs.
    /// When either flag is set, node inputs are [data, starts, limits] and
    /// bound_axes maps those compact input tensors onto the full-rank attrs.
    bound_axes: [max_rank]u8 = @splat(0),
    num_bound_axes: u8 = 0,
    runtime_starts: bool = false,
    runtime_limits: bool = false,
};

pub const ConcatAttrs = struct {
    axis: u8 = 0,
};

pub const ShapeOfAttrs = struct {
    start: u8 = 0,
    end: u8 = 0,
};

pub const TakeRowsAttrs = struct {
    axis: u8 = 0,
};

/// Preserve the source indexing operation's deterministic CUDA reduction.
/// Tensor.gather and advanced row indexing have distinct backward arithmetic.
pub const ScatterReduction = enum { serial_v1, pytorch_gather_v1, pytorch_embedding_v1 };

pub const GatherAttrs = struct {
    axis: u8 = 0,
    elements: bool = false,
    /// ONNX GatherND indexes coordinate tuples rather than one axis.
    nd: bool = false,
    batch_dims: u8 = 0,
    backward_reduction: ScatterReduction = .serial_v1,
    /// Embedding lookup leaves the padding row readable in forward, but
    /// suppresses its weight gradient. Only the embedding profile consumes it.
    backward_padding_index: ?u32 = null,
};

pub const ScatterAddAttrs = struct {
    axis: u8 = 0,
    reduction: ScatterReduction = .serial_v1,
    padding_index: ?u32 = null,
};

pub const DotGeneralAttrs = struct {
    lhs_contracting: [max_rank]u8 = @splat(0),
    rhs_contracting: [max_rank]u8 = @splat(0),
    lhs_batch: [max_rank]u8 = @splat(0),
    rhs_batch: [max_rank]u8 = @splat(0),
    num_contracting: u8 = 0,
    num_batch: u8 = 0,
    /// Explicit target profile: differentiate supported matrix contractions
    /// using storage orientations instead of materializing transposes.
    retain_backward_storage: bool = false,
};

pub const ConvAttrs = struct {
    strides: [4]u32 = @splat(1),
    /// Signed [begin, end] padding for each spatial axis.
    padding: [4][2]i32 = @splat(@splat(0)),
    dilations: [4]u32 = @splat(1),
    output_padding: [4]u32 = @splat(0),
    num_spatial: u8 = 0,
    groups: u32 = 1,
    /// Selects ONNX ConvTranspose weight layout [Cin, Cout/groups, kernel...].
    transposed: bool = false,

    pub fn hasDilation(self: ConvAttrs) bool {
        for (self.dilations[0..self.num_spatial]) |d| if (d > 1) return true;
        return false;
    }
};

/// NCHW sliding-window mean. Ceil-mode pooling is rejected by the importer;
/// unsupported window semantics must not become a global reduction.
pub const AveragePoolAttrs = struct {
    pub const max_spatial = max_rank - 2;

    pub const AutoPad = enum { explicit, valid, same_upper, same_lower };

    kernel: [max_spatial]u32 = @splat(1),
    strides: [max_spatial]u32 = @splat(1),
    dilations: [max_spatial]u32 = @splat(1),
    padding: [max_spatial][2]u32 = @splat(.{ 0, 0 }),
    num_spatial: u8 = 0,
    auto_pad: AutoPad = .explicit,
    maximum: bool = false,
    count_include_pad: bool = false,

    pub fn spatialOutput(self: *const AveragePoolAttrs, axis: usize, input: usize) ?struct { size: usize, pad_before: usize } {
        if (axis >= self.num_spatial or axis >= max_spatial or input == 0) return null;
        const kernel = self.kernel[axis];
        const stride = self.strides[axis];
        const dilation = self.dilations[axis];
        if (kernel == 0 or stride == 0 or dilation == 0) return null;
        const effective = std.math.add(usize, std.math.mul(usize, kernel - 1, dilation) catch return null, 1) catch return null;
        if (self.auto_pad == .same_upper or self.auto_pad == .same_lower) {
            const size = (input - 1) / stride + 1;
            const extent = std.math.add(usize, std.math.mul(usize, size - 1, stride) catch return null, effective) catch return null;
            const total_pad = extent -| input;
            return .{
                .size = size,
                .pad_before = total_pad / 2 + if (self.auto_pad == .same_lower) total_pad % 2 else @as(usize, 0),
            };
        }
        const before = if (self.auto_pad == .explicit) self.padding[axis][0] else 0;
        const after = if (self.auto_pad == .explicit) self.padding[axis][1] else 0;
        const padded = std.math.add(usize, std.math.add(usize, input, before) catch return null, after) catch return null;
        if (padded < effective) return null;
        return .{ .size = (padded - effective) / stride + 1, .pad_before = before };
    }
};

pub const ConvertDTypeAttrs = struct {
    target: DType,
};

pub const ParameterAttrs = struct {
    name_offset: u32,
    name_len: u16,
};

pub const ConstantAttrs = struct {
    data_offset: u32,
    data_len: u32,
};

// Fused op attribute structs
pub const LinearAttrs = struct {
    rows: u32,
    in_dim: u32,
    out_dim: u32,
    /// Keep matrix storage in the explicit fused VJP. Opt in only when the
    /// target supports both dense contraction orientations.
    retain_backward_storage: bool = false,
    /// Optional grouped/GQA hint. When `num_projections > 0`, the
    /// matmul output is the concatenation of `num_projections`
    /// per-projection results along axis 1; their sizes live in
    /// `projection_out_dims[0..num_projections]` and sum to
    /// `out_dim`. Set by `fuseLinearPairs` when it folds Q/K/V (or
    /// any other grouped projection set) into a single matmul on a
    /// concatenated weight. Backends that don't dispatch a grouped
    /// kernel can ignore these — the op semantics are unchanged
    /// (still a regular matmul of `(input × combined_weight)`).
    projection_out_dims: [4]u32 = @splat(0),
    num_projections: u8 = 0,
};

pub const NormAttrs = struct {
    dim: u32,
    eps: f32,
};

/// Inclusive FP32 scan of physical [batch*width,channels]. Reference layout
/// records the original scan axis: reshaping an innermost scan to channels=1
/// must not silently select the outer-axis arithmetic. A single vector uses
/// the pinned deterministic block scan regardless of reference layout.
pub const PrefixScanAttrs = struct {
    batch: u32,
    width: u32,
    channels: u32,
    reference: enum { outer, inner } = .outer,
    reverse: bool = false,

    pub fn elements(self: @This()) !usize {
        if (self.batch == 0 or self.width == 0 or self.channels == 0 or
            (self.reference == .inner and self.channels != 1)) return error.InvalidPrefixScanShape;
        const rows = try std.math.mul(u64, self.batch, self.width);
        const count = try std.math.mul(u64, rows, self.channels);
        if (count > std.math.maxInt(i32)) return error.InvalidPrefixScanShape;
        return @intCast(count);
    }
    pub fn shape(self: @This()) !Shape {
        _ = try self.elements();
        return Shape.init(.f32, &.{ @as(i64, self.batch) * self.width, self.channels });
    }
    pub fn singleVector(self: @This()) bool {
        return self.batch == 1 and self.channels == 1;
    }
    pub fn scratchBytes(self: @This()) !usize {
        _ = try self.elements();
        // PyTorch's deterministic scan admits at most 1024 blocks. Actual
        // launch count also depends on the device's multiprocessor count.
        return if (self.singleVector()) @min((@as(usize, self.width) + 8191) / 8192, 1024) * 4 else 0;
    }
};

/// Detached features of immutable span metadata. Inputs are clamped lengths
/// [batch*capacity,1] and token counts [batch,1]; output columns are log1p,
/// normalized length and rsqrt. This op intentionally has no input gradients.
pub const FrozenSpanFeaturesAttrs = struct {
    batch: u32,
    capacity: u32,

    pub fn rows(self: @This()) !u32 {
        const count = @as(u64, self.batch) * self.capacity;
        if (self.batch == 0 or self.capacity == 0 or count > std.math.maxInt(i32) / 3)
            return error.InvalidFrozenSpanFeaturesShape;
        return @intCast(count);
    }
    pub fn shape(self: @This()) !Shape {
        return Shape.init(.f32, &.{ try self.rows(), 3 });
    }
    pub fn validate(self: @This(), output: Shape, lengths: Shape, counts: Shape) !void {
        const count = try self.rows();
        if (!output.eq(try self.shape()) or !lengths.eq(Shape.init(.f32, &.{ count, 1 })) or
            !counts.eq(Shape.init(.f32, &.{ self.batch, 1 }))) return error.InvalidFrozenSpanFeaturesShape;
    }
};

/// CUDA-compatible boundary attention, FP32 D32 and zero probability dropout.
/// QKV is [B*N,3*H*32], mask is [B,N]. The output packs contiguous
/// [B*N,H*32] followed by saved [B,H,ceil(N/32)*32] log-sum-exp. The saved
/// suffix is auxiliary, nondifferentiable state owned by the ordinary tape.
/// Allowed keys are (valid key AND within window) OR diagonal; window 0 is global.
pub const BoundaryTrainingAttentionAttrs = struct {
    batch: u32,
    seq_len: u32,
    num_heads: u32,
    window: u32 = 0,

    pub const Layout = struct {
        rows: i64,
        hidden: i64,
        output_elements: i64,
        lse_elements: i64,
        bias_columns: i64,
        bias_elements: i64,
        delta_elements: i64,
        workspace_bytes: usize,

        pub fn qkvShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.rows, 3 * self.hidden });
        }
        pub fn savedShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ 1, self.output_elements + self.lse_elements });
        }
        pub fn attendedShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.rows, self.hidden });
        }
        pub fn scratchBytes(self: Layout, backward: bool) !usize {
            const bias = try std.math.mul(usize, @intCast(self.bias_elements), 4);
            if (!backward) return bias;
            return std.math.add(usize, bias, try std.math.add(usize, self.workspace_bytes, std.mem.alignForward(usize, try std.math.mul(usize, @intCast(self.delta_elements), 4), 16)));
        }
    };

    pub fn maskShape(self: @This()) Shape {
        return Shape.init(.f32, &.{ self.batch, self.seq_len });
    }

    pub fn layout(self: @This()) !Layout {
        if (self.batch == 0 or self.seq_len == 0 or self.num_heads == 0 or
            self.batch > 65535 or self.num_heads > 65535 or self.window > std.math.maxInt(i32))
            return error.InvalidBoundaryTrainingAttentionShape;
        const rows = try std.math.mul(i64, self.batch, self.seq_len);
        const hidden = try std.math.mul(i64, self.num_heads, 32);
        const elements = try std.math.mul(i64, rows, hidden);
        const bh = try std.math.mul(i64, self.batch, self.num_heads);
        const lse = try std.math.mul(i64, bh, @divTrunc(@as(i64, self.seq_len) + 31, 32) * 32);
        const bias_columns = @divTrunc(@as(i64, self.seq_len) + 7, 8) * 8;
        const bias = try std.math.mul(i64, rows, bias_columns);
        // Device helpers use signed 32-bit indexing. Check whole physical
        // buffers, including padding, before casting any launch dimensions.
        if (try std.math.mul(i64, elements, 3) > std.math.maxInt(i32) or
            try std.math.add(i64, elements, lse) > std.math.maxInt(i32) or bias > std.math.maxInt(i32))
            return error.InvalidBoundaryTrainingAttentionShape;
        // Pinned CUTLASS D32: one 16-byte lock/counter header and 64*64
        // FP32 values per query tile; no dK/dV accumulation workspace.
        const blocks = @divTrunc(@as(i64, self.seq_len) + 63, 64);
        const workspace = try std.math.mul(i64, try std.math.mul(i64, bh, blocks), 16400);
        return .{ .rows = rows, .hidden = hidden, .output_elements = elements, .lse_elements = lse, .bias_columns = bias_columns, .bias_elements = bias, .delta_elements = try std.math.mul(i64, bh, self.seq_len), .workspace_bytes = std.math.cast(usize, workspace) orelse return error.InvalidBoundaryTrainingAttentionShape };
    }
};

pub const AttentionAttrs = struct {
    batch: u32,
    seq_len: u32,
    kv_seq_len: u32 = 0,
    /// K/V are complete explicit operands, independent of request cache state.
    functional_kv: bool = false,
    num_heads: u32,
    num_kv_heads: u32 = 0,
    head_dim: u32,
    layer_index: u32 = std.math.maxInt(u32),
    skip_kv_write: bool = false,
    /// Null inherits a legacy interpreter context; authored zero means global.
    sliding_window: ?u32 = null,
};

/// Version-1 training attention with replayable probability dropout. This is
/// distinct from inference attention: the query AND key mask use finite
/// -max(f32), so fully masked queries retain uniform softmax probabilities.
///
/// Forward leaves are packed [Q;K;V], packed [Qr;Kr], and physical i32 control.
/// Control contains seed/microbatch/replica low/high u32 bit limbs, B*S token
/// validity entries, and 2*S-1 relative bucket indices. Both relative terms
/// use bucket[q-k+S-1]. Dropout addresses ((b*heads+h)*S+q)*S+k, independently
/// of execution tiling; it affects the PV numerator, not normalization.
pub const DebertaTrainingAttentionAttrs = struct {
    batch: u32,
    seq_len: u32,
    num_heads: u32,
    head_dim: u32,
    relative_rows: u32,
    dropout_probability: f32,
    dropout_stream_id: u64,

    pub const Layout = struct {
        batch_tokens: i64,
        hidden: i64,
        qkv_rows: i64,
        relative_packed_rows: i64,
        gradient_rows: i64,
        control_elements: i64,

        pub fn qkvShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.qkv_rows, self.hidden });
        }
        pub fn relativeShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.relative_packed_rows, self.hidden });
        }
        pub fn controlShape(self: Layout) Shape {
            return Shape.init(.i32, &.{self.control_elements});
        }
        pub fn outputShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.batch_tokens, self.hidden });
        }
        pub fn gradientShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.gradient_rows, self.hidden });
        }
    };

    /// Shape validation only. Each backend must separately admit physical
    /// bytes, scratch, dispatch work and the contents of the control leaf.
    pub fn layout(self: DebertaTrainingAttentionAttrs) !Layout {
        for ([_]u32{ self.batch, self.seq_len, self.num_heads, self.head_dim, self.relative_rows }) |dim|
            if (dim == 0 or dim > std.math.maxInt(i32)) return error.InvalidDebertaTrainingAttentionShape;
        if (!std.math.isFinite(self.dropout_probability) or self.dropout_probability < 0 or self.dropout_probability >= 1)
            return error.InvalidDebertaTrainingAttentionShape;
        const bs = try std.math.mul(i64, self.batch, self.seq_len);
        const hidden = try std.math.mul(i64, self.num_heads, self.head_dim);
        const qkv_rows = try std.math.mul(i64, 3, bs);
        const relative_rows = try std.math.mul(i64, 2, self.relative_rows);
        const gradient_rows = try std.math.add(i64, qkv_rows, relative_rows);
        const relative_indices = try std.math.sub(i64, try std.math.mul(i64, 2, self.seq_len), 1);
        const control_elements = try std.math.add(i64, 6, try std.math.add(i64, bs, relative_indices));
        // Reject element-count overflow before Shape.numElements or VJP
        // slicing can encounter a malformed manually assembled graph.
        _ = try std.math.mul(i64, gradient_rows, hidden);
        return .{ .batch_tokens = bs, .hidden = hidden, .qkv_rows = qkv_rows, .relative_packed_rows = relative_rows, .gradient_rows = gradient_rows, .control_elements = control_elements };
    }
};

/// Version-1 flash-style training attention for Laya's segment (tree) and
/// sliding-window visibility, without materializing a `[tokens, tokens]`
/// score or probability tensor. Unlike `DebertaTrainingAttentionAttrs` there
/// is no disentangled relative-position term; visibility is `ranges` (up to
/// three contiguous key ranges per query, ancestor-segment style, see
/// `laya_tree.Row.visible` and `ops.SegmentAttention`) intersected with an
/// optional logical `window`. A plain dense global or local-window layer is
/// the degenerate case where every query's one range is `[0, seq_len)`.
///
/// Forward leaves are packed `[Q;K;V]` (token-major, `[3*batch*seq_len,
/// num_heads*head_dim]`) and physical i32 control: six seed/microbatch/
/// replica limbs (as `DebertaTrainingAttentionAttrs`), `batch*seq_len`
/// logical positions, then `batch*seq_len*6` range bounds. Dropout addresses
/// `((b*heads+h)*seq_len+q)*seq_len+k`, replayed identically by the backward
/// op, which recomputes scores per tile rather than reading a saved
/// probability tensor.
pub const SegmentTrainingAttentionAttrs = struct {
    batch: u32,
    seq_len: u32,
    num_heads: u32,
    head_dim: u32,
    window: u32 = std.math.maxInt(u32),
    dropout_probability: f32,
    dropout_stream_id: u64,

    pub const Layout = struct {
        batch_tokens: i64,
        hidden: i64,
        qkv_rows: i64,
        control_elements: i64,
        gradient_rows: i64,

        pub fn qkvShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.qkv_rows, self.hidden });
        }
        pub fn controlShape(self: Layout) Shape {
            return Shape.init(.i32, &.{self.control_elements});
        }
        pub fn outputShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.batch_tokens, self.hidden });
        }
        pub fn gradientShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.gradient_rows, self.hidden });
        }
    };

    /// Shape validation only. Each backend must separately admit physical
    /// bytes, scratch, and dispatch work (which is now proportional to the
    /// keys each query can see, not `seq_len^2`).
    pub fn layout(self: SegmentTrainingAttentionAttrs) !Layout {
        for ([_]u32{ self.batch, self.seq_len, self.num_heads, self.head_dim }) |dim|
            if (dim == 0 or dim > std.math.maxInt(i32)) return error.InvalidSegmentTrainingAttentionShape;
        if (!std.math.isFinite(self.dropout_probability) or self.dropout_probability < 0 or self.dropout_probability >= 1)
            return error.InvalidSegmentTrainingAttentionShape;
        const batch_tokens = try std.math.mul(i64, self.batch, self.seq_len);
        const hidden = try std.math.mul(i64, self.num_heads, self.head_dim);
        const qkv_rows = try std.math.mul(i64, 3, batch_tokens);
        const ranges_elements = try std.math.mul(i64, batch_tokens, 6);
        // 6 replay limbs (seed, micro_batch, replica) + 1 `apply_dropout`
        // flag (see `segment_training_attention.zig`'s `ControlView`) +
        // positions + ranges.
        const control_elements = try std.math.add(i64, 7, try std.math.add(i64, batch_tokens, ranges_elements));
        // Reject element-count overflow before Shape.numElements or VJP
        // slicing can encounter a malformed manually assembled graph.
        _ = try std.math.mul(i64, qkv_rows, hidden);
        return .{ .batch_tokens = batch_tokens, .hidden = hidden, .qkv_rows = qkv_rows, .control_elements = control_elements, .gradient_rows = qkv_rows };
    }
};

/// Training attention for the ModernBERT trunk without a materialized score
/// tensor. Query row `i` (of `batch*seq_len`) may see key row `k` only when
/// `k` lies in one of its three half-open ranges and, unless `window` is
/// `maxInt(u32)`, `|position[i] - position[k]| <= window`. Ranges stay inside
/// the query's own batch row, so padding, sliding windows and tree-packed
/// segments share one contract (the inference `SegmentAttention` semantics).
///
/// Forward leaves are packed [Q;K;V] rows after RoPE and a physical i32
/// control of `batch*seq_len*6` range bounds followed by `batch*seq_len`
/// logical positions. A row with no visible key outputs zero. The scale is
/// `1/sqrt(head_dim)`. The backward replays the softmax statistics instead of
/// saving them, and returns the packed [dQ;dK;dV] gradient.
pub const RangeTrainingAttentionAttrs = struct {
    batch: u32,
    seq_len: u32,
    num_heads: u32,
    head_dim: u32,
    window: u32 = std.math.maxInt(u32),

    pub const Layout = struct {
        tokens: i64,
        hidden: i64,
        qkv_rows: i64,
        control_elements: i64,

        pub fn qkvShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.qkv_rows, self.hidden });
        }
        pub fn controlShape(self: Layout) Shape {
            return Shape.init(.i32, &.{self.control_elements});
        }
        pub fn outputShape(self: Layout) Shape {
            return Shape.init(.f32, &.{ self.tokens, self.hidden });
        }
    };

    /// Shape validation only; backends validate the control contents.
    pub fn layout(self: RangeTrainingAttentionAttrs) !Layout {
        for ([_]u32{ self.batch, self.seq_len, self.num_heads, self.head_dim }) |dim|
            if (dim == 0 or dim > std.math.maxInt(i32)) return error.InvalidModernBertTrainingAttentionShape;
        const tokens = try std.math.mul(i64, self.batch, self.seq_len);
        const hidden = try std.math.mul(i64, self.num_heads, self.head_dim);
        const qkv_rows = try std.math.mul(i64, 3, tokens);
        const control_elements = try std.math.mul(i64, 7, tokens);
        if (qkv_rows > std.math.maxInt(i32) or control_elements > std.math.maxInt(i32)) return error.InvalidModernBertTrainingAttentionShape;
        _ = try std.math.mul(i64, qkv_rows, hidden);
        return .{ .tokens = tokens, .hidden = hidden, .qkv_rows = qkv_rows, .control_elements = control_elements };
    }
};

/// Compatibility type for the historical graph operation.
pub const ModernBertTrainingAttentionAttrs = RangeTrainingAttentionAttrs;

pub const RopeAttrs = struct {
    seq_len: u32,
    head_dim: u32,
    rope_dim: u32 = 0, // 0 means same as head_dim
    theta: f32,
    freq_scale: f32,
    position_offset: u32 = 0,
    consecutive_pairs: bool = false,
};

/// Split-half rotary embedding by explicit tables: `x` is `[rows, width]`
/// with `width / head_dim` heads per row, and `cos`/`sin` are
/// `[rows * heads, head_dim / 2]`, one row per (row, head). For pair i,
/// lo = x[..i], hi = x[..i + head_dim/2]:
///   forward: (lo*cos - hi*sin, lo*sin + hi*cos)
///   inverse: (lo*cos + hi*sin, hi*cos - lo*sin), the transpose, which is
///   the VJP of the forward (and vice versa).
/// Segmented token-major inference attention. The fourth operand is immutable
/// i32 visibility metadata: six range endpoints per query, then query and key
/// positions. Q/K/V remain ordinary dynamic tensors.
pub const SegmentAttentionAttrs = struct {
    queries: u32,
    keys: u32,
    num_heads: u32,
    head_dim: u32,
    window: u32 = 0xffffffff,
    /// Zero retains the legacy one-KV-head-per-query-head contract.
    num_kv_heads: u32 = 0,
    /// Unnormalized softmax weights cross BF16 before the value dot; denominator stays F32.
    bf16_probability: bool = false,
    /// Null retains rsqrt(head_dim); an explicit scale avoids activation rescaling.
    score_scale: ?f32 = null,
};

pub const RopeTableAttrs = struct {
    head_dim: u32,
    inverse: bool = false,
};

/// GeGLU over rows of [gate | value], each `width` wide:
/// gelu_exact(gate) * value. The backward takes (x, dout) and returns dx.
pub const GegluAttrs = struct { width: u32 };

pub const Conv1dAttrs = struct {
    batch: u32,
    in_channels: u32,
    out_channels: u32,
    time_steps: u32,
    kernel_size: u32,
    stride: u32,
    padding: u32,
};

pub const HardActivationAttrs = struct {
    swish: bool,
    alpha: f32 = 1,
    beta: f32 = 3,
    // The affine HardSigmoid and ONNX HardSwish have distinct rounding.
    product: enum { none, gate_first, gate_last } = .none,
    before: ?Affine = null,
    after: ?Affine = null,

    pub const Affine = struct { scale: f32, offset: f32, scale_first: bool, offset_first: bool };
};

/// Native inference epilogue. The fourth operand, if present, is either
/// a channel vector or four packed vectors in the original arithmetic order.
pub const ConvPostAttrs = struct {
    conv: Conv2dAttrs,
    offset: enum { none, add_first, add_last, normalization } = .none,
    activation: union(enum) { none, relu, gelu_exact, hard: HardActivationAttrs } = .none,
};

pub const ChannelResidualAttrs = struct {
    gate_first: bool,
    product_first: bool,
};

pub const Conv2dAttrs = struct {
    batch: u32,
    in_channels: u32,
    out_channels: u32,
    height: u32,
    width: u32,
    kernel_h: u32,
    kernel_w: u32,
    stride_h: u32,
    stride_w: u32,
    padding_h: u32,
    padding_w: u32,
    groups: u32,
};

pub const RelativePositionBiasAttrs = struct {
    q_len: u32,
    k_len: u32,
    num_heads: u32,
    num_buckets: u32,
    max_distance: u32,
    bidirectional: bool,
};

pub const CrossAttentionAttrs = struct {
    batch: u32,
    dec_seq: u32,
    enc_seq: u32,
    num_heads: u32,
    head_dim: u32,
    all_keys_visible: bool = false,
};

pub const WindowedAttentionAttrs = struct {
    batch: u32,
    height: u32,
    width: u32,
    dim: u32,
    num_heads: u32,
    window_size: u32,
};

pub const ChannelAttentionAttrs = struct {
    batch: u32,
    seq_len: u32,
    dim: u32,
    groups: u32,
};

pub const MoeLinearAttrs = struct {
    rows: u32,
    in_dim: u32,
    out_dim: u32,
};

pub const MoeScatterAddAttrs = struct {
    rows: u32,
    dim: u32,
};

pub const MoeSelectRoutesAttrs = struct {
    layer_index: u32 = 0,
    rows: u32,
    num_experts: u32,
    top_k: u32,
};

/// Device route selection (`moeSelectRoutesTensor`). Inputs: router
/// logits, then the optional per-expert scale and route bias (a null input
/// when absent). The node's value is the route ids; the interpreter holds
/// the route weights and keeps its inputs alive while the routes are.
pub const MoeSelectRoutesTensorAttrs = struct {
    layer_index: u32 = 0,
    rows: u32,
    num_experts: u32,
    top_k: u32,
    logit_scale: f32 = 1.0,
    route_scale: f32 = 1.0,
    biased_sigmoid: bool = false,
    bf16_logits: bool = false,
};

/// Routed experts (`moeRoutedExperts`) over the routes of a
/// `fused_moe_select_routes_tensor` node and the banks of a
/// `fused_moe_expert_bank` node. Inputs: activations, routes, bank.
pub const MoeRoutedExpertsAttrs = struct {
    layer_index: u32 = 0,
    rows: u32,
    hidden_size: u32,
    inter_size: u32,
    num_experts: u32,
    top_k: u32,
    /// `DecoderRuntimeActivationKind` as its integer.
    activation: u8,
};

pub const EmbeddingAttrs = struct {
    total: u32,
    dim: u32,
};

pub const ConcatFusedAttrs = struct {
    total: u32,
    dim_a: u32,
    dim_b: u32,
};

pub const FusedTakeRowsAttrs = struct {
    rows: u32,
    dim: u32,
};

pub const ArgmaxAttrs = struct {
    rows: u32,
    dim: u32,
};

pub const SoftmaxAttrs = struct {
    dim: u32, // size of last dimension (softmax axis)
    /// Opt in only when the executor supports fused_softmax_backward.
    /// Defaults preserve existing backend differentiation behavior.
    fuse_backward: bool = false,
};

pub const MaskedBceReduction = enum(u8) {
    sum,
    mean,
};

pub const MaskedBceWithLogitsAttrs = struct {
    positive_weight: f32 = 1.0,
    negative_weight: f32 = 1.0,
    eps: f32 = 1e-6,
    reduction: MaskedBceReduction = .mean,
};

/// Two-row projection through a frozen tied language-model head. The backend
/// preserves the resident BF16 projection contract while avoiding a
/// vocabulary-wide output. Only d_hidden is defined by the custom VJP.
pub const SelectedTiedHeadAttrs = struct {
    in_dim: u32,
    vocab_size: u32,
    frozen_weight: bool = false,
};

// ── Node ───────────────────────────────────────────────────────────────

/// Discriminated union of all ops in the graph IR.
/// Zero-initialized full-sequence gated delta rule. Q/K are L2 normalized
/// with epsilon 1e-6; query scaling follows normalization. Recurrence and
/// publication accumulate in F32, independently of projection storage.
pub const GatedDeltaAttrs = struct {
    rows: u32,
    key_heads: u32,
    value_heads: u32,
    key_dim: u32,
    value_dim: u32,
};

pub const ScalarResidualAttrs = struct {
    scale_before_add: bool = false,
    /// An optimizer rewrite of separate F32 nodes preserves both roundings.
    separate_rounding: bool = false,
};

pub const OpCode = union(enum) {
    // Primitives
    parameter: ParameterAttrs,
    constant: ConstantAttrs,
    neg: void,
    sqrt: void,
    rsqrt: void,
    exp: void,
    log: void,
    sin: void,
    cos: void,
    tanh: void,
    erf: void,
    abs: void,
    add: void,
    mul: void,
    sub: void,
    div: void,
    less_than: void,
    where_select: void,
    reduce_sum: ReduceAttrs,
    reduce_max: ReduceAttrs,
    reduce_mean: ReduceAttrs,
    cumulative_sum: struct { axis: u8, exclusive: bool = false, reverse: bool = false },
    argmax: ArgReduceAttrs,
    reshape: ReshapeAttrs,
    transpose: TransposeAttrs,
    broadcast_in_dim: BroadcastAttrs,
    slice: SliceAttrs,
    concat_prim: ConcatAttrs,
    range: void,
    shape_of: ShapeOfAttrs,
    size_of: void,
    gather: GatherAttrs,
    scatter_add: ScatterAddAttrs,
    dot_general: DotGeneralAttrs,
    conv_general: ConvAttrs,
    average_pool: AveragePoolAttrs,
    convert_dtype: ConvertDTypeAttrs,

    // Fused ops (matching ComputeBackend VTable)
    fused_linear: LinearAttrs,
    fused_linear_no_bias: LinearAttrs,
    fused_embedding_lookup: EmbeddingAttrs,
    fused_layer_norm: NormAttrs,
    fused_layer_norm_backward: NormAttrs,
    fused_rms_norm: NormAttrs,
    fused_gelu: void,
    fused_gelu_exact: void,
    fused_gelu_backward: void,
    fused_gelu_exact_backward: void,
    fused_relu: void,
    fused_silu: void,
    fused_silu_backward: void,
    fused_prefix_scan_v1: PrefixScanAttrs,
    frozen_span_features_v1: FrozenSpanFeaturesAttrs,
    fused_quick_gelu: void,
    fused_sigmoid: void,
    /// Inputs: saved sigmoid output and upstream cotangent (FP32).
    fused_sigmoid_backward: void,
    fused_tanh_act: void,
    fused_concat: ConcatFusedAttrs,
    fused_elem_add: void,
    fused_elem_multiply: void,
    /// False: (a + b) * scalar. True: a * scalar + b. These are distinct
    /// arithmetic contracts even when a backend supplies a fused launcher.
    fused_add_mul_scalar: ScalarResidualAttrs,
    fused_boundary_training_attention_v1: BoundaryTrainingAttentionAttrs,
    fused_boundary_training_attention_backward_v1: BoundaryTrainingAttentionAttrs,
    fused_sdpa: AttentionAttrs,
    fused_causal_self_attention: AttentionAttrs,
    fused_cross_attention: CrossAttentionAttrs,
    fused_gqa_causal_attention: AttentionAttrs,
    fused_disentangled_attention: AttentionAttrs,
    fused_disentangled_attention_backward: AttentionAttrs,
    fused_deberta_training_attention_v1: DebertaTrainingAttentionAttrs,
    fused_deberta_training_attention_backward_v1: DebertaTrainingAttentionAttrs,
    fused_modernbert_training_attention_v1: ModernBertTrainingAttentionAttrs,
    fused_modernbert_training_attention_backward_v1: ModernBertTrainingAttentionAttrs,
    fused_segment_training_attention_v1: SegmentTrainingAttentionAttrs,
    fused_segment_training_attention_backward_v1: SegmentTrainingAttentionAttrs,
    fused_relative_position_bias: RelativePositionBiasAttrs,
    fused_rope: RopeAttrs,
    fused_rope_table: RopeTableAttrs,
    /// [rows, 3*width] (Q | K | V) -> planar [3*rows, width] with Q and K
    /// rotated by tables as `fused_rope_table`; `inverse` maps back.
    fused_qkv_rope_table: RopeTableAttrs,
    fused_geglu: GegluAttrs,
    fused_geglu_backward: GegluAttrs,
    fused_conv1d: Conv1dAttrs,
    fused_conv2d: Conv2dAttrs,
    fused_windowed_self_attention: WindowedAttentionAttrs,
    fused_channel_self_attention: ChannelAttentionAttrs,
    fused_linear_no_bias_pair: LinearAttrs,
    fused_moe_linear_no_bias: MoeLinearAttrs,
    fused_moe_linear_no_bias_pair: MoeLinearAttrs,
    fused_moe_scatter_add: MoeScatterAddAttrs,
    fused_moe_select_routes: MoeSelectRoutesAttrs,
    fused_moe_select_routes_tensor: MoeSelectRoutesTensorAttrs,
    /// Gate, up and down expert banks (inputs), held for a routed-experts
    /// node: its inputs stay alive while it does. The value is a placeholder.
    fused_moe_expert_bank: void,
    fused_moe_routed_experts: MoeRoutedExpertsAttrs,
    fused_take_rows: FusedTakeRowsAttrs,
    fused_from_float32: void,
    fused_to_float32: void,
    fused_zero_tensor: LinearAttrs,
    fused_gated_delta: GatedDeltaAttrs,
    fused_eval_tensor: void,
    fused_argmax_last_row: ArgmaxAttrs,
    fused_softmax: SoftmaxAttrs,
    fused_log_softmax: SoftmaxAttrs,
    fused_selected_tied_head_logits: SelectedTiedHeadAttrs,
    fused_selected_tied_head_backward: SelectedTiedHeadAttrs,
    fused_masked_bce_with_logits_loss: MaskedBceWithLogitsAttrs,
    fused_masked_bce_with_logits_backward: MaskedBceWithLogitsAttrs,
    /// Identity in forward execution, with no gradient through its input.
    /// Kept as an intrinsic so lowering cannot lose a PEFT detach boundary.
    stop_gradient: void,

    /// Inputs are the precomputed cotangent * probability and probability.
    /// Output is weighted_cotangent - probability * row_sum(weighted_cotangent).
    fused_softmax_backward: SoftmaxAttrs,
    fused_segment_attention: SegmentAttentionAttrs,
    /// Post-autodiff resident operations. Bind all varying policies as inputs.
    fused_training: @import("training_regions.zig").Op,
    /// Dependency token for a late-bound invocation. A null slot joins
    /// operands of a variable-arity call. The segment owns all payloads.
    fused_backend_call: struct { slot: NodeId, opcode: u32 },

    fused_hard_activation: HardActivationAttrs,
    fused_conv2d_post: ConvPostAttrs,
    fused_channel_residual: ChannelResidualAttrs,

    /// Whether the interpreter keeps borrowed handles of this node's inputs
    /// for its consumers (MoE routes and expert banks), so liveness must
    /// keep those inputs alive while the node is.
    pub fn holdsInputs(self: OpCode) bool {
        return switch (self) {
            .fused_moe_select_routes_tensor, .fused_moe_expert_bank => true,
            else => false,
        };
    }

    pub fn isFused(self: OpCode) bool {
        return switch (self) {
            inline else => |_, tag| {
                const name = @tagName(tag);
                return name.len >= 6 and std.mem.eql(u8, name[0..6], "fused_");
            },
        };
    }

    pub fn isPrimitive(self: OpCode) bool {
        return !self.isFused();
    }
};

/// A single node in the computation graph.
pub const Node = struct {
    op: OpCode,
    output_shape: Shape,

    /// Up to 4 inputs stored inline. Most ML ops take 1-3 inputs.
    inputs: [4]NodeId = @splat(null_node),
    num_inputs: u8 = 0,

    /// Points to the root of a decomposed primitive subgraph that computes
    /// the same result. Used by autograd to differentiate fused ops without
    /// hand-written VJPs (GoMLX's vjpAlternateOutputs pattern).
    vjp_alternate: NodeId = null_node,

    pub fn getInputs(self: *const Node) []const NodeId {
        return self.inputs[0..self.num_inputs];
    }
};

// ── Tests ──────────────────────────────────────────────────────────────

test "OpCode.isFused" {
    const fused = OpCode{ .fused_gelu = {} };
    try std.testing.expect(fused.isFused());
    try std.testing.expect(!fused.isPrimitive());

    const prim = OpCode{ .add = {} };
    try std.testing.expect(!prim.isFused());
    try std.testing.expect(prim.isPrimitive());
}

test "Node inline inputs" {
    const n = Node{
        .op = .{ .add = {} },
        .output_shape = Shape.init(.f32, &.{ 2, 3 }),
        .inputs = .{ 0, 1, null_node, null_node },
        .num_inputs = 2,
    };
    try std.testing.expectEqual(@as(usize, 2), n.getInputs().len);
    try std.testing.expectEqual(@as(NodeId, 0), n.getInputs()[0]);
    try std.testing.expectEqual(@as(NodeId, 1), n.getInputs()[1]);
}
