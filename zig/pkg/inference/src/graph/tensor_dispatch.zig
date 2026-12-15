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

//! Shared tensor instructions for compiled call segments and ML programs.
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const Backend = ops.ComputeBackend;
const Instruction = @import("ml").graph.calls.Instruction;

pub fn linear(cb: *const Backend, x: CT, w: CT, bias: ?CT, rows: usize, inputs: usize, outputs: usize) anyerror!CT {
    if (bias) |b| return cb.linear(x, w, b, rows, inputs, outputs);
    return cb.linearNoBias(x, w, rows, inputs, outputs);
}

pub fn normalize(cb: *const Backend, x: CT, scale: CT, shift: ?CT, dim: usize, eps: f32, donate: bool) anyerror!CT {
    if (shift) |b| {
        if (donate) {
            if (try cb.layerNormConsumeInput(x, scale, b, dim, eps)) |consumed| return consumed;
        }
        return cb.layerNorm(x, scale, b, dim, eps);
    }
    if (donate) {
        if (try cb.rmsNormConsumeInput(x, scale, dim, eps)) |consumed| return consumed;
    }
    return cb.rmsNorm(x, scale, dim, eps);
}

pub fn elementwise(instruction: Instruction, cb: *const Backend, lhs: CT, rhs: ?CT, donate: bool) anyerror!CT {
    switch (instruction) {
        .fused_gelu_exact => return (try cb.geluExact(lhs)) orelse error.UnsupportedPrimitiveOp,
        .sub => return cb.primSubtract(lhs, rhs orelse return error.PlanValueUnavailable),
        .div => return cb.primDivide(lhs, rhs orelse return error.PlanValueUnavailable),
        inline .neg, .sqrt, .rsqrt, .exp, .log, .sin, .cos, .tanh, .erf, .abs, .fused_gelu, .fused_relu, .fused_silu, .fused_quick_gelu, .fused_sigmoid, .fused_tanh_act => |tag| {
            const unary: ops.UnaryConsumeOp = comptime switch (tag) {
                .neg => .negate,
                .tanh => .tanh_prim,
                .fused_gelu => .gelu,
                .fused_relu => .relu,
                .fused_silu => .silu,
                .fused_quick_gelu => .quick_gelu,
                .fused_sigmoid => .sigmoid,
                .fused_tanh_act => .tanh_act,
                else => @field(ops.UnaryConsumeOp, @tagName(tag)),
            };
            if (donate) {
                if (try cb.unaryConsume(unary, lhs)) |consumed| return consumed;
            }
            return switch (unary) {
                .negate => cb.primNegate(lhs),
                .sqrt => cb.primSqrt(lhs),
                .rsqrt => cb.primRsqrt(lhs),
                .exp => cb.primExp(lhs),
                .log => cb.primLog(lhs),
                .sin => cb.primSin(lhs),
                .cos => cb.primCos(lhs),
                .tanh_prim => cb.primTanh(lhs),
                .erf => cb.primErf(lhs),
                .abs => cb.primAbs(lhs),
                .quick_gelu => cb.quickGelu(lhs),
                .gelu => cb.gelu(lhs),
                .silu => cb.silu(lhs),
                .relu => cb.relu(lhs),
                .sigmoid => cb.sigmoid(lhs),
                .tanh_act => cb.tanh_act(lhs),
            };
        },
        .fused_elem_add => {
            const right = rhs orelse return error.PlanValueUnavailable;
            if (donate) {
                if (try cb.addConsumeLeft(lhs, right)) |consumed| return consumed;
            }
            return cb.add(lhs, right);
        },
        .fused_elem_multiply => {
            const right = rhs orelse return error.PlanValueUnavailable;
            if (donate) {
                if (try cb.multiplyConsumeLeft(lhs, right)) |consumed| return consumed;
            }
            return cb.multiply(lhs, right);
        },
        else => return error.UnsupportedPrimitiveOp,
    }
}

pub const Attention = union(enum) {
    dense: []const i64,
    causal,
    grouped: usize,
    paged: struct { context: ops.AttentionContext, kv_heads: usize },
};

const Attrs = @import("ml").graph.node.AttentionAttrs;

/// Extract only the logical attention descriptor. Request pointers, sink
/// tensors and masks are rebound at dispatch, never stored in the ML graph.
pub fn pagedAttrs(ctx: ops.AttentionContext, batch: usize, heads: usize, kv: usize, dim: usize) !Attrs {
    const cast = @import("std").math.cast;
    return .{
        .batch = cast(u32, batch) orelse return error.UnsupportedShape,
        .seq_len = cast(u32, ctx.query_sequence_len) orelse return error.UnsupportedShape,
        .kv_seq_len = cast(u32, ctx.kv_sequence_len) orelse return error.UnsupportedShape,
        .functional_kv = ctx.mode == .dense_causal and ctx.kv_cache == null,
        .num_heads = cast(u32, heads) orelse return error.UnsupportedShape,
        .num_kv_heads = cast(u32, kv) orelse return error.UnsupportedShape,
        .head_dim = cast(u32, dim) orelse return error.UnsupportedShape,
        .layer_index = cast(u32, ctx.layer_index) orelse return error.UnsupportedShape,
        .skip_kv_write = ctx.skip_kv_write,
        .sliding_window = cast(u32, ctx.sliding_window) orelse return error.UnsupportedShape,
    };
}

/// Bind legacy auto-numbered layers and explicit donor layers in the same
/// order. A functional GQA graph owns its K/V, including rectangular inputs.
pub fn causalMode(grouped: bool, attrs: Attrs, request: ?ops.AttentionContext, layer: *usize) Attention {
    const keys = if (attrs.kv_seq_len == 0) attrs.seq_len else attrs.kv_seq_len;
    const base = if (grouped and attrs.functional_kv) null else request;
    if (base == null and (!grouped or ((attrs.sliding_window orelse 0) == 0 and keys == attrs.seq_len)))
        return if (grouped) .{ .grouped = attrs.num_kv_heads } else .causal;
    var context = base orelse ops.AttentionContext{ .total_sequence_len = keys, .query_sequence_len = attrs.seq_len, .kv_sequence_len = keys };
    context.layer_index = if (attrs.layer_index == @import("std").math.maxInt(u32)) layer.* else attrs.layer_index;
    context.skip_kv_write = attrs.skip_kv_write;
    if (grouped) if (attrs.sliding_window) |window| {
        context.sliding_window = window;
    };
    layer.* += 1;
    return .{ .paged = .{ .context = context, .kv_heads = if (grouped) attrs.num_kv_heads else attrs.num_heads } };
}

/// The request and any nested handles must remain live for this call.
pub fn attention(cb: *const Backend, mode: Attention, q: CT, k: CT, v: CT, bias: ?CT, batch: usize, length: usize, heads: usize, dim: usize) !CT {
    return switch (mode) {
        .paged => |p| cb.gqaPagedAttention(q, k, v, bias, p.context, batch, heads, p.kv_heads, dim),
        .dense => |mask| cb.scaledDotProductAttention(q, k, v, mask, bias, batch, length, heads, dim),
        .causal => cb.causalSelfAttention(q, k, v, bias, batch, length, heads, dim),
        .grouped => |kv| cb.gqaCausalAttention(q, k, v, bias, batch, length, heads, kv, dim),
    };
}

pub fn fullAttention(cb: *const Backend, q: CT, k: CT, v: CT, bias: ?CT, batch: usize, length: usize, heads: usize, dim: usize) !?CT {
    return cb.scaledDotProductAttentionFull(q, k, v, bias, batch, length, heads, dim);
}

pub fn rotary(cb: *const Backend, x: CT, length: usize, head: usize, width: usize, theta: f32, scale: f32, offset: usize, pairs: bool) !CT {
    return cb.rope(x, length, head, width, theta, scale, offset, pairs);
}

pub fn embedding(cb: *const Backend, table: CT, ids: []const i64, total: usize, dim: usize) !CT {
    return cb.embeddingLookup(table, ids, total, dim);
}

pub fn embeddingTensor(cb: *const Backend, table: CT, ids: CT, total: usize, dim: usize) !?CT {
    return cb.embeddingLookupTensor(table, ids, total, dim);
}

pub fn convert(cb: *const Backend, value: CT, target: ops.GraphDType) !?CT {
    return cb.tryConvertDType(value, target);
}

/// Shape and precision policy are shared by tracing and call scheduling.
/// The trace owns its serialized visibility data. A call schedule only
/// describes the fourth operand and rebinds it on every invocation.
pub fn segmentAttrs(request: *const ops.SegmentAttention, kv_heads: usize, scale: ?f32, bf16: bool) !@import("ml").graph.node.SegmentAttentionAttrs {
    const math = @import("std").math;
    if (request.ranges.len != try math.mul(usize, request.queries, 6) or request.query_positions.len != request.queries or
        request.key_positions.len != request.keys or request.num_heads == 0 or request.head_dim == 0) return error.InvalidAttentionShape;
    if (scale) |value| {
        if (kv_heads == 0 or request.num_heads % kv_heads != 0 or !math.isFinite(value)) return error.InvalidAttentionShape;
    }
    return .{
        .queries = math.cast(u32, request.queries) orelse return error.InvalidAttentionShape,
        .keys = math.cast(u32, request.keys) orelse return error.InvalidAttentionShape,
        .num_heads = math.cast(u32, request.num_heads) orelse return error.InvalidAttentionShape,
        .head_dim = math.cast(u32, request.head_dim) orelse return error.InvalidAttentionShape,
        .window = request.window,
        .num_kv_heads = math.cast(u32, kv_heads) orelse return error.InvalidAttentionShape,
        .score_scale = scale,
        .bf16_probability = bf16,
    };
}

pub fn segment(cb: *const Backend, q: CT, k: CT, v: CT, request: anytype) anyerror!?CT {
    const run = (if (@TypeOf(request) == *const ops.SegmentAttentionGrouped)
        cb.vtable.segmentAttentionGrouped
    else
        cb.vtable.segmentAttention) orelse return null;
    return run(cb.ptr, q, k, v, request);
}
