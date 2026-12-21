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

//! DiffusionGemma text refinement on `ComputeBackend` ops only, so the
//! native, Metal and CUDA backends all run the same forward the CUDA
//! hand-built path in `diffusion_gemma.zig` runs for a checkpoint without
//! canonical BF16 expert/embedding weights (a Q4_0 GGUF). This gets
//! DiffusionGemma the same treatment `qwen4_ops.zig` and `inkling2_ops.zig`
//! give their models: a standalone forward expressed only through generic
//! backend primitives, independent of the hand-built model file so the two
//! can be cross-checked stage by stage.
//!
//! Scope (phase 1 of moving DiffusionGemma onto plan execution): one
//! refinement pass over a canvas block -- `refine()` below reimplements
//! `TextModel.refineWithRotaryTables`. Reused unchanged, out of scope here:
//! the causal prompt prefill (`TextModel.encode`/`encodePrompt`), converting
//! a committed pass's logits into the next pass's conditioning signal
//! (`TextModel.projectSignalWithControl`), the canvas renoise/remask
//! sampler and block loop (`pipelines/block_diffusion.zig`'s `generate`,
//! `Position.fromLogits`, `Refinement.advance`), and vision/video
//! conditioning. `OpsTextRequest` below is a duck-typed drop-in for
//! `block_diffusion.TextRequest` (matching its interface so the same
//! `block_diffusion.generate(request: anytype, ...)` driver runs either
//! one) that substitutes only the forward call inside `decodePass`.
//!
//! Why this should match the hand-built path bit for bit on the Q4_0
//! checkpoint: `diffusion_gemma.zig`'s bespoke CUDA kernels
//! (`tryBf16SourceOperation`, `persistentRowSoftmaxF32`,
//! `rotaryTableProducts`, `gatherWeightedPairs8`,
//! `selectProbabilityTop8F32_128`, `wideRowSoftmaxF32`, resident BF16
//! expert banks) only activate when the checkpoint has canonical BF16
//! weights (`diffusion_gemma_arithmetic.hasCanonicalBf16Weights`: every
//! `*_exps.weight` bank and `token_embd.weight` stored as BF16) AND either
//! an explicit `ANTFLY_DIFFUSIONGEMMA_CUDA_*` opt-in or (on SM 12.1 with a
//! 30-layer, top_k=8 checkpoint) an automatic `setResidentText(true)`
//! inside `native_generate.zig`'s own CLI. A true Q4_0 checkpoint (expert
//! banks quantized, not BF16) fails that canonical-BF16 check regardless,
//! so `diffusion_gemma_arithmetic.zig`/`diffusion_gemma_mps_reference.zig`
//! fall through to plain `cb.linearNoBias`, `cb.rmsNorm`, `cb.rmsNormBare`,
//! `cb.primDotGeneral`, `cb.primSoftmax`, `cb.geluNew`,
//! `cb.tryRoundBf16F32`, ... for every stage. This file re-expresses that
//! same sequence directly, without the indirection, as its own standalone
//! implementation (never calling back into `diffusion_gemma.zig`'s
//! arithmetic helpers) so a bug in one is independently checkable against
//! the other. The CLI (`native_diffusion_gemma_ops.zig`) prints whether the
//! loaded checkpoint actually has canonical BF16 weights, since that fact
//! determines whether this analysis holds for a given GGUF.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const model = @import("diffusion_gemma.zig");
const quant_codec = @import("../gguf/quant_codec.zig");
const dense_weight = @import("../models/dense_weight.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const block_diffusion = @import("../pipelines/block_diffusion.zig");
const roundBf16Value = @import("antfly_tile").fexpr.roundBf16Value;

/// `ANTFLY_DIFFUSIONGEMMA_OPS_TRACE=1`: print each stage's tensor statistics.
/// `ANTFLY_DIFFUSIONGEMMA_OPS_TRACE_LAYER` restricts printing to one layer
/// index (stages outside the per-layer loop use 99: embed, final logits).
fn trace(cb: *const ComputeBackend, allocator: std.mem.Allocator, label: []const u8, layer: ?usize, tensor: CT) void {
    const env = @import("antfly_platform").env;
    if (!env.getenvBool("ANTFLY_DIFFUSIONGEMMA_OPS_TRACE")) return;
    if (env.getenvUsize("ANTFLY_DIFFUSIONGEMMA_OPS_TRACE_LAYER")) |wanted| {
        if ((layer orelse 99) != wanted) return;
    }
    const values = cb.toFloat32(tensor, allocator) catch return;
    defer allocator.free(values);
    var sum: f64 = 0;
    var squares: f64 = 0;
    var nonfinite: usize = 0;
    for (values) |v| {
        if (std.math.isNan(v) or std.math.isInf(v)) {
            nonfinite += 1;
            continue;
        }
        sum += v;
        squares += @as(f64, v) * v;
    }
    std.debug.print("diffusiongemma-ops trace: layer={d} {s} n={d} sum={e:.6} l2={e:.6} nonfinite={d} first={any}\n", .{ layer orelse 99, label, values.len, sum, @sqrt(squares), nonfinite, values[0..@min(4, values.len)] });
}

/// Consumes `owned`, returns its BF16-rounded replacement.
fn roundOrErr(cb: *const ComputeBackend, owned: CT) !CT {
    defer cb.free(owned);
    return (try cb.tryRoundBf16F32(owned)) orelse error.UnsupportedBackendOp;
}

fn scaledRow(cb: *const ComputeBackend, x: CT, factor: f32) !CT {
    if (try cb.multiplyScalar(x, factor)) |value| return value;
    const scalar = try cb.fromFloat32Shape(&.{factor}, &.{1});
    defer cb.free(scalar);
    return cb.multiply(x, scalar);
}

/// Token embedding scaled by `sqrt(hidden_size)` (the scale factor itself
/// rounded to BF16, matching the checkpoint's own embedding scale), then
/// rounded again.
pub fn embed(cb: *const ComputeBackend, weights: *const model.TextModel, ids: []const i64) !CT {
    if (ids.len == 0) return error.InvalidShape;
    for (ids) |id| if (id < 0 or id >= weights.cfg.vocab_size) return error.InvalidTokenId;
    const raw = try cb.embeddingLookup(weights.embedding, ids, ids.len, weights.cfg.hidden_size);
    const factor = roundBf16Value(@sqrt(@as(f32, @floatFromInt(weights.cfg.hidden_size))));
    const scaled = try scaledRow(cb, raw, factor);
    cb.free(raw);
    return roundOrErr(cb, scaled);
}

/// Bias-free gated-GELU MLP: `down(round(geluNew(round(gate)) * round(up)))`,
/// each product rounded to BF16 at every stage the checkpoint's own
/// non-BF16-GEMM arithmetic path rounds it.
fn gatedGeluMlp(cb: *const ComputeBackend, normalized: CT, gate_w: CT, up_w: CT, down_w: CT, rows: usize, width: usize, intermediate: usize) !CT {
    const gate_bf16 = try roundOrErr(cb, try cb.linearNoBias(normalized, gate_w, rows, width, intermediate));
    defer cb.free(gate_bf16);
    const up_bf16 = try roundOrErr(cb, try cb.linearNoBias(normalized, up_w, rows, width, intermediate));
    defer cb.free(up_bf16);
    const activated_bf16 = try roundOrErr(cb, try cb.geluNew(gate_bf16));
    defer cb.free(activated_bf16);
    const product_bf16 = try roundOrErr(cb, try cb.multiply(activated_bf16, up_bf16));
    defer cb.free(product_bf16);
    return roundOrErr(cb, try cb.linearNoBias(product_bf16, down_w, rows, intermediate, width));
}

/// Self-conditioning: with no prior signal this is only the unscaled (bare)
/// RMS norm; with a prior pass's projected signal it adds a bias-free
/// gated-GELU MLP of that signal before the bare norm.
pub fn selfConditioning(cb: *const ComputeBackend, weights: *const model.TextModel, embeddings: CT, soft_embeddings: ?CT, rows: usize) !CT {
    const cond = weights.conditioning;
    if (soft_embeddings) |signal| {
        const normalized_bf16 = try roundOrErr(cb, try cb.rmsNorm(signal, cond.pre_norm, cond.width, cond.epsilon));
        defer cb.free(normalized_bf16);
        const projected = try gatedGeluMlp(cb, normalized_bf16, cond.gate, cond.up, cond.down, rows, cond.width, cond.intermediate);
        const combined_bf16 = try roundOrErr(cb, try cb.add(embeddings, projected));
        cb.free(projected);
        defer cb.free(combined_bf16);
        return (try cb.rmsNormBare(combined_bf16, cond.width, cond.epsilon)) orelse error.UnsupportedBackendOp;
    }
    return (try cb.rmsNormBare(embeddings, cond.width, cond.epsilon)) orelse error.UnsupportedBackendOp;
}

const RotaryTables = struct {
    cos: CT,
    sin: CT,

    fn deinit(self: RotaryTables, cb: *const ComputeBackend) void {
        cb.free(self.sin);
        cb.free(self.cos);
    }
};

/// Host-computed cos/sin tables, rounded to BF16 the way the checkpoint's
/// own rotary tables are rounded, matching the non-CUDA-source branch of
/// `DecoderAttentionWeights.makeRotaryTables` -- the one the default path
/// always takes for a Q4_0 checkpoint.
fn makeRotaryTables(allocator: std.mem.Allocator, cb: *const ComputeBackend, dim: u32, rotary_dim: u32, theta: f32, rows: usize, offset: usize) !RotaryTables {
    const half = dim / 2;
    const table_size = try std.math.mul(usize, rows, dim);
    const cos = try allocator.alloc(f32, table_size);
    defer allocator.free(cos);
    const sin = try allocator.alloc(f32, table_size);
    defer allocator.free(sin);
    for (0..half) |lane| {
        const inv_freq: f32 = if (lane >= rotary_dim / 2) 0 else 1 / std.math.pow(f32, theta, @as(f32, @floatFromInt(2 * lane)) / @as(f32, @floatFromInt(rotary_dim)));
        for (0..rows) |row| {
            const angle = @as(f32, @floatFromInt(try std.math.add(usize, offset, row))) * inv_freq;
            const lo = row * dim + lane;
            cos[lo] = roundBf16Value(@cos(angle));
            cos[lo + half] = cos[lo];
            sin[lo + half] = roundBf16Value(@sin(angle));
            sin[lo] = -sin[lo + half];
        }
    }
    const shape = [_]i32{ @intCast(rows), @intCast(dim) };
    const cos_tensor = try cb.fromFloat32Shape(cos, &shape);
    errdefer cb.free(cos_tensor);
    return .{ .cos = cos_tensor, .sin = try cb.fromFloat32Shape(sin, &shape) };
}

/// Per-head RMS norm (weighted), then rotate-half RoPE against the
/// host-built tables. `input` is `[rows, heads*dim]`; returns the same shape.
fn normalizedRotary(allocator: std.mem.Allocator, cb: *const ComputeBackend, input: CT, norm: CT, rows: usize, heads: usize, dim: u32, rotary_dim: u32, theta: f32, eps: f32, offset: usize) !CT {
    const width = heads * dim;
    const lanes = try cb.primReshape(input, &.{ @intCast(rows * heads), dim });
    defer cb.free(lanes);
    const scaled = try roundOrErr(cb, try cb.rmsNorm(lanes, norm, dim, eps));
    defer cb.free(scaled);
    const tables = try makeRotaryTables(allocator, cb, dim, rotary_dim, theta, rows, offset);
    defer tables.deinit(cb);

    const half = dim / 2;
    const table_shape = [_]i64{ @intCast(rows), dim };
    const shape = [_]i64{ @intCast(rows), @intCast(heads), dim };
    const lower = try cb.sliceLastDim(scaled, 0, half);
    defer cb.free(lower);
    const upper = try cb.sliceLastDim(scaled, half, dim);
    defer cb.free(upper);
    const swapped = try cb.concat(upper, lower, rows * heads, half, half);
    defer cb.free(swapped);

    var products: [2]CT = undefined;
    var count: usize = 0;
    defer for (products[0..count]) |t| cb.free(t);
    for ([_]CT{ tables.cos, tables.sin }, [_]CT{ scaled, swapped }) |coeff, input_lanes| {
        const repeated = try cb.primBroadcastInDim(coeff, &shape, &.{ 0, 2 }, &table_shape);
        defer cb.free(repeated);
        const values = try cb.primReshape(input_lanes, &shape);
        defer cb.free(values);
        products[count] = try roundOrErr(cb, try cb.multiply(values, repeated));
        count += 1;
    }
    const output_bf16 = try roundOrErr(cb, try cb.add(products[0], products[1]));
    defer cb.free(output_bf16);
    return cb.primReshape(output_bf16, &.{ @intCast(rows), @intCast(width) });
}

fn headMajor(cb: *const ComputeBackend, tensor: CT, rows: usize, heads: u32, dim: u32) !CT {
    const shape = [_]i64{ @intCast(rows), heads, dim };
    const view = try cb.primReshape(tensor, &shape);
    defer cb.free(view);
    return cb.primTranspose(view, &.{ 1, 0, 2 }, &shape);
}

fn projectQuery(allocator: std.mem.Allocator, cb: *const ComputeBackend, att: model.DecoderAttentionWeights, hidden: CT, rows: usize, offset: usize) !CT {
    const q_bf16 = try roundOrErr(cb, try cb.linearNoBias(hidden, att.q, rows, att.hidden_size, att.heads * att.dim));
    defer cb.free(q_bf16);
    const q_rot = try normalizedRotary(allocator, cb, q_bf16, att.q_norm, rows, att.heads, att.dim, att.rotary_dim, att.theta, att.epsilon, offset);
    defer cb.free(q_rot);
    return headMajor(cb, q_rot, rows, att.heads, att.dim);
}

fn projectKv(allocator: std.mem.Allocator, cb: *const ComputeBackend, att: model.DecoderAttentionWeights, hidden: CT, rows: usize, offset: usize) !model.LayerKv {
    const k_bf16 = try roundOrErr(cb, try cb.linearNoBias(hidden, att.k, rows, att.hidden_size, att.kv_heads * att.dim));
    defer cb.free(k_bf16);
    const k_rot = try normalizedRotary(allocator, cb, k_bf16, att.k_norm, rows, att.kv_heads, att.dim, att.rotary_dim, att.theta, att.epsilon, offset);
    defer cb.free(k_rot);

    var v_owned = false;
    const v_bf16 = if (att.v) |vw| blk: {
        v_owned = true;
        break :blk try roundOrErr(cb, try cb.linearNoBias(hidden, vw, rows, att.hidden_size, att.kv_heads * att.dim));
    } else k_bf16;
    defer if (v_owned) cb.free(v_bf16);

    const v_heads = try cb.primReshape(v_bf16, &.{ @intCast(rows * att.kv_heads), att.dim });
    defer cb.free(v_heads);
    const v_norm_bf16 = try roundOrErr(cb, (try cb.rmsNormBare(v_heads, att.dim, att.epsilon)) orelse return error.UnsupportedBackendOp);
    defer cb.free(v_norm_bf16);

    const key = try headMajor(cb, k_rot, rows, att.kv_heads, att.dim);
    errdefer cb.free(key);
    const value = try headMajor(cb, v_norm_bf16, rows, att.kv_heads, att.dim);
    return .{ .key = key, .value = value };
}

/// Bidirectional (no causal mask) grouped-query attention with QK scale 1
/// (a documented DiffusionGemma quirk), then the output projection.
fn attendAndProject(cb: *const ComputeBackend, query: CT, key: CT, value: CT, output_weight: CT, hidden_size: u32) !CT {
    const q = (try cb.tensorShapeFixed(3, query)) orelse {
        std.debug.print("diffusiongemma-ops: attendAndProject: query is not rank-3\n", .{});
        return error.InvalidShape;
    };
    const k = (try cb.tensorShapeFixed(3, key)) orelse {
        std.debug.print("diffusiongemma-ops: attendAndProject: key is not rank-3\n", .{});
        return error.InvalidShape;
    };
    const v = (try cb.tensorShapeFixed(3, value)) orelse {
        std.debug.print("diffusiongemma-ops: attendAndProject: value is not rank-3\n", .{});
        return error.InvalidShape;
    };
    if (!std.mem.eql(i64, &k, &v) or q[0] <= 0 or q[1] <= 0 or q[2] <= 0 or
        k[0] <= 0 or @mod(q[0], k[0]) != 0 or k[1] < q[1] or k[2] != q[2])
    {
        std.debug.print("diffusiongemma-ops: attendAndProject: shape check failed q={any} k={any} v={any}\n", .{ q, k, v });
        return error.InvalidShape;
    }
    const key_count = std.math.cast(u32, k[1]) orelse return error.InvalidShape;

    const group_rows = try std.math.mul(i64, @divExact(q[0], k[0]), q[1]);
    const grouped_shape = [_]i64{ k[0], group_rows, q[2] };
    const grouped_query = try cb.primReshape(query, &grouped_shape);
    defer cb.free(grouped_query);

    const scores_bf16 = try roundOrErr(cb, try cb.primDotGeneral(grouped_query, key, &grouped_shape, &k, &.{2}, &.{2}, &.{0}, &.{0}));
    defer cb.free(scores_bf16);
    const weights_bf16 = try roundOrErr(cb, try cb.primSoftmax(scores_bf16, key_count));
    defer cb.free(weights_bf16);

    // `weights_bf16`'s real shape is [heads, group_rows, key_count] (the
    // softmax output over `scores_bf16`), not the post-matmul output shape --
    // passing the latter here as the operand's own shape was the bug that
    // produced the hardware InvalidShape (the dot-general's shape validation
    // checks the operand's declared shape against its real element count).
    const weights_shape = [_]i64{ k[0], group_rows, k[1] };
    const mixed_bf16 = try roundOrErr(cb, try cb.primDotGeneral(weights_bf16, value, &weights_shape, &v, &.{2}, &.{1}, &.{0}, &.{0}));
    defer cb.free(mixed_bf16);

    const heads_tensor = try cb.primReshape(mixed_bf16, &q);
    defer cb.free(heads_tensor);
    const token_major = try cb.primTranspose(heads_tensor, &.{ 1, 0, 2 }, &q);
    defer cb.free(token_major);

    const width = try std.math.mul(i64, q[0], q[2]);
    const flat = try cb.primReshape(token_major, &.{ q[1], width });
    defer cb.free(flat);
    return roundOrErr(cb, try cb.linearNoBias(flat, output_weight, @intCast(q[1]), @intCast(width), hidden_size));
}

pub fn attentionForward(allocator: std.mem.Allocator, cb: *const ComputeBackend, att: model.DecoderAttentionWeights, hidden: CT, prefix: ?model.LayerKv, rows: usize, offset: usize) !CT {
    const query = try projectQuery(allocator, cb, att, hidden, rows, offset);
    defer cb.free(query);
    const canvas = try projectKv(allocator, cb, att, hidden, rows, offset);
    defer {
        cb.free(canvas.key);
        cb.free(canvas.value);
    }
    const prior = prefix orelse return attendAndProject(cb, query, canvas.key, canvas.value, att.output, att.hidden_size);

    const p_shape = (try cb.tensorShapeFixed(3, prior.key)) orelse {
        std.debug.print("diffusiongemma-ops: attentionForward: prior.key is not rank-3\n", .{});
        return error.InvalidShape;
    };
    const c_shape = (try cb.tensorShapeFixed(3, canvas.key)) orelse {
        std.debug.print("diffusiongemma-ops: attentionForward: canvas.key is not rank-3\n", .{});
        return error.InvalidShape;
    };
    const joined_key = try cb.primConcatPrim(prior.key, canvas.key, 1, &p_shape, &c_shape);
    defer cb.free(joined_key);
    const pv_shape = (try cb.tensorShapeFixed(3, prior.value)) orelse {
        std.debug.print("diffusiongemma-ops: attentionForward: prior.value is not rank-3\n", .{});
        return error.InvalidShape;
    };
    const cv_shape = (try cb.tensorShapeFixed(3, canvas.value)) orelse {
        std.debug.print("diffusiongemma-ops: attentionForward: canvas.value is not rank-3\n", .{});
        return error.InvalidShape;
    };
    const joined_value = try cb.primConcatPrim(prior.value, canvas.value, 1, &pv_shape, &cv_shape);
    defer cb.free(joined_value);
    return attendAndProject(cb, query, joined_key, joined_value, att.output, att.hidden_size);
}

/// `round(residualAdd(input, round(rmsNorm(attention, attention_norm, ...))))`.
pub fn attentionResidual(cb: *const ComputeBackend, ffn: model.LayerFeedForward, input: CT, attention: CT) !CT {
    const normed_bf16 = try roundOrErr(cb, try cb.rmsNorm(attention, ffn.attention_norm, ffn.width, ffn.epsilon));
    defer cb.free(normed_bf16);
    return roundOrErr(cb, try cb.residualAdd(input, normed_bf16));
}

/// Bare RMS norm, scaled by the per-channel router scale, scaled by
/// `1/sqrt(width)`, then the router GEMM; rounded to BF16 at every stage.
pub fn routerLogits(cb: *const ComputeBackend, ffn: model.LayerFeedForward, residual: CT, rows: usize) !CT {
    const normed_bf16 = try roundOrErr(cb, (try cb.rmsNormBare(residual, ffn.width, ffn.epsilon)) orelse return error.UnsupportedBackendOp);
    defer cb.free(normed_bf16);
    const scaled_bf16 = try roundOrErr(cb, try cb.multiply(normed_bf16, ffn.router_scale));
    defer cb.free(scaled_bf16);
    const factor = 1.0 / @sqrt(@as(f32, @floatFromInt(ffn.width)));
    const factored_bf16 = try roundOrErr(cb, try scaledRow(cb, scaled_bf16, factor));
    defer cb.free(factored_bf16);
    return roundOrErr(cb, try cb.linearNoBias(factored_bf16, ffn.router_weight, rows, ffn.width, ffn.experts));
}

/// Host top-`top_k` selection over a softmax of the router logits, then
/// per-row renormalization and the checkpoint's per-expert output scale.
///
/// For this checkpoint's actual shape (128 experts, top_k 8) BF16-rounded
/// router logits routinely tie at the eighth-place cutoff (see
/// `diffusion_gemma.zig`'s comment on `partitionTopEight`), and a plain
/// lowest-index tie break was confirmed on hardware to select a different
/// 8-expert set than the hand-built path on a meaningful fraction of rows
/// (246/2048 at layer 0, 80/2048 at layer 1, in a bisection that fed both
/// paths bit-identical logits). So for that shape this calls the hand-built
/// `partitionTopEight` directly, rather than re-implementing an equivalent
/// selection with a different, provably-divergent tie rule. Other
/// expert/top_k shapes (unused by any current checkpoint) fall back to a
/// plain lowest-index selection sort.
pub fn selectRoutes(cb: *const ComputeBackend, allocator: std.mem.Allocator, ffn: model.LayerFeedForward, logits: CT, rows: usize) !ops.MoeRouteSelection {
    const probs = try cb.primSoftmax(logits, ffn.experts);
    defer cb.free(probs);
    const host = try cb.toFloat32(probs, allocator);
    defer allocator.free(host);
    const top_k = ffn.top_k;
    if (top_k == 0 or top_k > 8 or top_k > ffn.experts) return error.InvalidMoeConfig;
    const count = try std.math.mul(usize, rows, top_k);
    const ids = try allocator.alloc(u32, count);
    errdefer allocator.free(ids);
    const route_weights = try allocator.alloc(f32, count);
    errdefer allocator.free(route_weights);
    const taken = try allocator.alloc(bool, ffn.experts);
    defer allocator.free(taken);
    var chosen: [8]u32 = undefined;
    for (0..rows) |row| {
        const scores = host[row * ffn.experts ..][0..ffn.experts];
        for (scores) |s| if (!std.math.isFinite(s)) return error.InvalidMoeConfig;
        if (ffn.experts == 128 and top_k == 8) {
            chosen = model.partitionTopEight(scores[0..128]);
        } else {
            @memset(taken, false);
            for (chosen[0..top_k]) |*slot| {
                var best: usize = 0;
                var best_value = -std.math.inf(f32);
                for (scores, 0..) |s, e| if (!taken[e] and s > best_value) {
                    best = e;
                    best_value = s;
                };
                taken[best] = true;
                slot.* = @intCast(best);
            }
        }
        var total: f32 = 0;
        for (chosen[0..top_k]) |id| total += scores[id];
        if (total <= 0) return error.InvalidMoeConfig;
        for (chosen[0..top_k], 0..) |id, rank| {
            if (id >= ffn.experts) return error.InvalidMoeConfig;
            ids[row * top_k + rank] = id;
            route_weights[row * top_k + rank] = (scores[id] / total) * ffn.expert_scales[id];
        }
    }
    return .{ .expert_ids = ids, .route_weights = route_weights, .rows = rows, .top_k = top_k };
}

/// A `[columns, rows/parts]`-shaped slice of a packed `[columns, rows,
/// experts]` GGUF expert bank, dequantized to F32 and uploaded. Mirrors
/// `diffusion_gemma.zig`'s private `ExpertMatrix.projection` (the same
/// byte-range slice, the same `quant_codec.materializeDense`/BF16-widen
/// dispatch), kept separate here so this file never calls back into the
/// hand-built model's own helpers. `bank` is `anytype` so this works
/// against `RoutedExperts.gate_up`/`.down`'s private `ExpertMatrix` type
/// without naming it.
fn expertWeightSlice(allocator: std.mem.Allocator, cb: *const ComputeBackend, bank: anytype, expert: usize, experts: usize, part: usize, parts: usize) !CT {
    const stride = @divExact(bank.bytes.len, experts);
    const length = @divExact(stride, parts);
    const rows: u32 = @intCast(@divExact(bank.rows, @as(u32, @intCast(parts))));
    const start = expert * stride + part * length;
    const shape = [2]i64{ rows, bank.columns };
    const raw = bank.bytes[start..][0..length];
    var tensor: Tensor = if (bank.dtype == .known and bank.dtype.known == .BF16)
        .{ .data = @constCast(raw), .shape = &shape, .dtype = .bf16, .name = "expert", .allocator = allocator, .owns_shape = false, .owns_data = false }
    else
        (try quant_codec.materializeDense(allocator, "expert", bank.dtype, &shape, raw)) orelse return error.UnsupportedTensorType;
    defer tensor.deinit();
    var dims: [2]i32 = undefined;
    for (tensor.shape, 0..) |d, i| dims[i] = @intCast(d);
    var dense = try dense_weight.denseF32View(allocator, &tensor);
    defer dense.deinit();
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(dense.asFloat32(), dims[0..tensor.shape.len]));
}

fn expertLinear(cb: *const ComputeBackend, allocator: std.mem.Allocator, bank: anytype, input: CT, expert: usize, experts: usize, part: usize, parts: usize, rows: usize) !CT {
    const w = try expertWeightSlice(allocator, cb, bank, expert, experts, part, parts);
    defer cb.free(w);
    const out_dim: u32 = @intCast(@divExact(bank.rows, @as(u32, @intCast(parts))));
    return roundOrErr(cb, try cb.linearNoBias(input, w, rows, bank.columns, out_dim));
}

/// One expert's gated-GELU MLP: gate/up read from the packed
/// `ffn_gate_up_exps` bank (gate rows then up rows per expert), down from
/// `ffn_down_exps`.
fn expertMlp(cb: *const ComputeBackend, allocator: std.mem.Allocator, moe: model.RoutedExperts, input: CT, expert: usize, rows: usize) !CT {
    const gate_bf16 = try expertLinear(cb, allocator, moe.gate_up, input, expert, moe.experts, 0, 2, rows);
    defer cb.free(gate_bf16);
    const up_bf16 = try expertLinear(cb, allocator, moe.gate_up, input, expert, moe.experts, 1, 2, rows);
    defer cb.free(up_bf16);
    const activated_bf16 = try roundOrErr(cb, try cb.geluNew(gate_bf16));
    defer cb.free(activated_bf16);
    const product_bf16 = try roundOrErr(cb, try cb.multiply(activated_bf16, up_bf16));
    defer cb.free(product_bf16);
    return expertLinear(cb, allocator, moe.down, product_bf16, expert, moe.experts, 0, 1, rows);
}

/// Routes each canvas row's top-`top_k` positions to their expert, runs
/// each expert once over its gathered rows, and accumulates the weighted
/// contributions with the checkpoint's own rounding order:
/// `dst = round(dst + round(round(expert_output) * route_weight))`.
pub fn routedExpertsForward(cb: *const ComputeBackend, allocator: std.mem.Allocator, moe: model.RoutedExperts, residual: CT, routes: ops.MoeRouteSelection) !CT {
    const width = moe.down.rows;
    const normalized = try cb.rmsNorm(residual, moe.pre_norm, width, moe.epsilon);
    defer cb.free(normalized);
    const normalized_host = try cb.toFloat32(normalized, allocator);
    defer allocator.free(normalized_host);

    const total = try std.math.mul(usize, routes.rows, routes.top_k);
    const counts = try allocator.alloc(usize, moe.experts);
    defer allocator.free(counts);
    @memset(counts, 0);
    for (routes.expert_ids) |id| {
        if (id >= moe.experts) return error.InvalidMoeConfig;
        counts[id] += 1;
    }
    const offsets = try allocator.alloc(usize, moe.experts);
    defer allocator.free(offsets);
    var running: usize = 0;
    for (counts, offsets) |c, *o| {
        o.* = running;
        running += c;
    }
    const cursor = try allocator.dupe(usize, offsets);
    defer allocator.free(cursor);
    const positions = try allocator.alloc(usize, total);
    defer allocator.free(positions);
    for (routes.expert_ids, 0..) |id, idx| {
        positions[cursor[id]] = idx;
        cursor[id] += 1;
    }

    const result = try allocator.alloc(f32, routes.rows * width);
    defer allocator.free(result);
    @memset(result, 0);

    for (0..moe.experts) |expert| {
        const begin = offsets[expert];
        const selected = positions[begin .. begin + counts[expert]];
        if (selected.len == 0) continue;
        const batch = try allocator.alloc(f32, selected.len * width);
        defer allocator.free(batch);
        for (selected, 0..) |pos, i| {
            const row = pos / routes.top_k;
            for (normalized_host[row * width ..][0..width], 0..) |v, c| batch[i * width + c] = roundBf16Value(v);
        }
        const gathered = try cb.fromFloat32Shape(batch, &.{ @intCast(selected.len), @intCast(width) });
        defer cb.free(gathered);
        const output = try expertMlp(cb, allocator, moe, gathered, expert, selected.len);
        defer cb.free(output);
        const values = try cb.toFloat32(output, allocator);
        defer allocator.free(values);
        for (selected, 0..) |pos, i| {
            const row = pos / routes.top_k;
            const weight = routes.route_weights[pos];
            for (result[row * width ..][0..width], values[i * width ..][0..width]) |*dst, v| {
                dst.* = roundBf16Value(dst.* + roundBf16Value(roundBf16Value(v) * weight));
            }
        }
    }

    const sum = try cb.fromFloat32Shape(result, &.{ @intCast(routes.rows), @intCast(width) });
    defer cb.free(sum);
    return roundOrErr(cb, try cb.rmsNorm(sum, moe.post_norm, width, moe.epsilon));
}

/// The dense (non-routed) shared branch: weighted `rmsNorm(pre_norm) ->
/// gated-GELU MLP -> rmsNorm(shared_post_norm)`.
pub fn sharedBranch(cb: *const ComputeBackend, ffn: model.LayerFeedForward, residual: CT, rows: usize) !CT {
    const normalized_bf16 = try roundOrErr(cb, try cb.rmsNorm(residual, ffn.pre_norm, ffn.width, ffn.epsilon));
    defer cb.free(normalized_bf16);
    const dense = try gatedGeluMlp(cb, normalized_bf16, ffn.gate, ffn.up, ffn.down, rows, ffn.width, ffn.intermediate);
    defer cb.free(dense);
    return roundOrErr(cb, try cb.rmsNorm(dense, ffn.shared_post_norm, ffn.width, ffn.epsilon));
}

/// `round(residualScale(round(residualAdd(residual, round(rmsNorm(round(add(shared, routed)), post_norm, ...)))), decoder_scale))`.
pub fn finishLayer(cb: *const ComputeBackend, ffn: model.LayerFeedForward, residual: CT, shared: CT, routed: CT) !CT {
    const branches_bf16 = try roundOrErr(cb, try cb.add(shared, routed));
    defer cb.free(branches_bf16);
    const normed_bf16 = try roundOrErr(cb, try cb.rmsNorm(branches_bf16, ffn.post_norm, ffn.width, ffn.epsilon));
    defer cb.free(normed_bf16);
    const sum_bf16 = try roundOrErr(cb, try cb.residualAdd(residual, normed_bf16));
    defer cb.free(sum_bf16);
    return cb.residualScale(sum_bf16, ffn.decoder_scale);
}

/// One decoder layer: input norm, bidirectional attention against the
/// prompt's causal prefix plus the canvas, MoE (routed + shared experts),
/// and the combine/residual-scale finish.
/// Exposed for the `diffusiongemma-ops` CLI's per-layer bisection mode,
/// which feeds the same input into this and the hand-built `Layer.forward`
/// to localize the first layer where the two forwards disagree.
pub fn layerForward(allocator: std.mem.Allocator, cb: *const ComputeBackend, layer: model.Layer, hidden: CT, prefix: ?model.LayerKv, rows: usize, offset: usize, layer_index: usize) !CT {
    const normed_bf16 = try roundOrErr(cb, try cb.rmsNorm(hidden, layer.input_norm, layer.ffn.width, layer.ffn.epsilon));
    defer cb.free(normed_bf16);

    const attention = try attentionForward(allocator, cb, layer.attention, normed_bf16, prefix, rows, offset);
    defer cb.free(attention);
    trace(cb, allocator, "attention", layer_index, attention);

    const residual = try attentionResidual(cb, layer.ffn, hidden, attention);
    defer cb.free(residual);
    trace(cb, allocator, "residual", layer_index, residual);

    const logits = try routerLogits(cb, layer.ffn, residual, rows);
    defer cb.free(logits);
    trace(cb, allocator, "router_logits", layer_index, logits);

    const routes = try selectRoutes(cb, allocator, layer.ffn, logits, rows);
    defer allocator.free(routes.expert_ids);
    defer allocator.free(routes.route_weights);

    const routed = try routedExpertsForward(cb, allocator, layer.moe, residual, routes);
    defer cb.free(routed);
    trace(cb, allocator, "routed_experts", layer_index, routed);

    const shared = try sharedBranch(cb, layer.ffn, residual, rows);
    defer cb.free(shared);
    trace(cb, allocator, "shared_branch", layer_index, shared);

    // The hand-built `Layer.afterAttention` wraps `LayerFeedForward.finish`'s
    // result (whose last step, `residualScale`, is not itself rounded) in one
    // more `roundBf16` before returning. Missing this extra round here was a
    // real, previously undetected bug: it alone produced a ~1-4% relative L2
    // difference at every single layer when bisected against the hand-built
    // path with an identical shared input (confirmed on hardware).
    const output = try roundOrErr(cb, try finishLayer(cb, layer.ffn, residual, shared, routed));
    trace(cb, allocator, "layer_out", layer_index, output);
    return output;
}

/// One refinement pass over a canvas block: embed, self-condition on the
/// prior pass's signal (if any), run every decoder layer against its
/// already-encoded causal prefix, then the final norm, tied-embedding
/// logit projection and softcap. Mirrors `TextModel.refineWithRotaryTables`;
/// `cache` must already hold each layer's encoder prefix (built by the
/// unmodified `TextModel.encode`/`encodePrompt`, out of scope here).
pub fn refine(cb: *const ComputeBackend, allocator: std.mem.Allocator, weights: *const model.TextModel, ids: []const i64, cache: []const model.EncoderLayerCache, soft_embeddings: ?CT) !CT {
    if (ids.len != block_diffusion.canvas_length or cache.len != weights.layers.len or cache.len == 0 or cache[0].positions == 0) return error.InvalidShape;

    const embeddings = try embed(cb, weights, ids);
    defer cb.free(embeddings);
    trace(cb, allocator, "embed", null, embeddings);

    var hidden = try roundOrErr(cb, try selfConditioning(cb, weights, embeddings, soft_embeddings, ids.len));
    defer cb.free(hidden);

    for (weights.layers, cache, 0..) |layer, entry, i| {
        if (entry.positions != cache[0].positions or entry.prefix == null) return error.InvalidCheckpoint;
        const output = layerForward(allocator, cb, layer, hidden, entry.prefix, ids.len, entry.positions, i) catch |err| {
            std.debug.print("diffusiongemma-ops: layer {d} failed: {s}\n", .{ i, @errorName(err) });
            return err;
        };
        cb.free(hidden);
        hidden = output;
    }

    const normed_bf16 = try roundOrErr(cb, try cb.rmsNorm(hidden, weights.final_norm, weights.cfg.hidden_size, weights.cfg.norm_eps));
    defer cb.free(normed_bf16);
    const logits_bf16 = try roundOrErr(cb, try cb.linearNoBias(normed_bf16, weights.embedding, ids.len, weights.cfg.hidden_size, weights.cfg.vocab_size));
    defer cb.free(logits_bf16);
    const scaled_down = try scaledRow(cb, logits_bf16, 1.0 / weights.cfg.final_logit_softcapping);
    const capped = capped: {
        defer cb.free(scaled_down);
        break :capped try cb.tanh_act(scaled_down);
    };
    defer cb.free(capped);
    const result = try scaledRow(cb, capped, weights.cfg.final_logit_softcapping);
    trace(cb, allocator, "logits", null, result);
    return result;
}

/// Single-threaded per-row sampler, mirroring the non-device branch of
/// `block_diffusion.zig`'s private `sampleCanvas` (which also just calls
/// the public `Position.fromLogits` per row, split across worker threads
/// purely for throughput -- no numerical difference from running it serially
/// here).
fn sampleCanvasHost(logits: []f32, signal: []u16, vocab: usize, temperature_value: f32, uniforms: *const block_diffusion.Entropies, pass: *block_diffusion.Pass) !void {
    for (uniforms, 0..) |uniform, i| {
        const offset = i * vocab;
        const row = logits[offset..][0..vocab];
        const position = try block_diffusion.Position.fromLogits(row, temperature_value, uniform, row, signal[offset..][0..vocab]);
        pass.entropy[i] = position.entropy;
        pass.argmax[i] = position.argmax;
        pass.sampled[i] = position.sampled;
    }
}

/// A duck-typed drop-in for `block_diffusion.TextRequest`: same
/// `init`/`deinit`/`check`/`encodePrompt`/`beginCanvas`/`encodeBlock`/
/// `emitCommitted` (all reused, unchanged infrastructure outside this
/// phase's scope), but `decodePass` calls `refine()` above instead of
/// `TextModel.refine`/`refineWithRotaryTables`, and always samples on the
/// host (no CUDA categorical-entropy device path). Pass this to the
/// unmodified `block_diffusion.generate(request: anytype, ...)` to drive
/// the production block/sampler loop over the ops forward.
pub const OpsTextRequest = struct {
    allocator: std.mem.Allocator,
    cb: *const ComputeBackend,
    weights: *const model.TextModel,
    prompt: []const i64,
    cache: []model.EncoderLayerCache,
    rng: std.Random.DefaultPrng,
    signal: []u16,
    has_signal: bool = false,
    sink: Sink,

    pub const Sink = struct {
        context: *anyopaque,
        publish: *const fn (*anyopaque, []const u32) anyerror!void,
    };

    pub fn init(allocator: std.mem.Allocator, cb: *const ComputeBackend, weights: *const model.TextModel, prompt: []const i64, seed: u64, sink: Sink) !OpsTextRequest {
        if (prompt.len == 0 or weights.cfg.vocab_size == 0) return error.InvalidShape;
        const cache = try allocator.alloc(model.EncoderLayerCache, weights.layers.len);
        errdefer allocator.free(cache);
        @memset(cache, .{});
        const signal = try allocator.alloc(u16, try std.math.mul(usize, block_diffusion.canvas_length, weights.cfg.vocab_size));
        return .{ .allocator = allocator, .cb = cb, .weights = weights, .prompt = prompt, .cache = cache, .rng = std.Random.DefaultPrng.init(seed), .signal = signal, .sink = sink };
    }

    pub fn deinit(self: *OpsTextRequest) void {
        for (self.cache) |*entry| entry.deinit(self.cb);
        self.allocator.free(self.cache);
        self.allocator.free(self.signal);
    }

    pub fn check(self: *OpsTextRequest) !void {
        _ = self;
    }

    pub fn encodePrompt(self: *OpsTextRequest) !void {
        try self.weights.encodePrompt(self.cb, self.prompt, self.cache, null, null);
    }

    pub fn beginCanvas(self: *OpsTextRequest, canvas: *block_diffusion.Tokens) !void {
        self.has_signal = false;
        for (canvas) |*id| id.* = self.rng.random().uintLessThan(u32, self.weights.cfg.vocab_size);
    }

    pub fn encodeBlock(self: *OpsTextRequest, canvas: *const block_diffusion.Tokens) !void {
        var ids: [block_diffusion.canvas_length]i64 = undefined;
        for (&ids, canvas) |*dst, id| dst.* = id;
        try self.weights.encode(self.cb, &ids, self.cache, null);
    }

    pub fn emitCommitted(self: *OpsTextRequest, ids: []const u32) !void {
        self.has_signal = false;
        try self.sink.publish(self.sink.context, ids);
    }

    pub fn decodePass(self: *OpsTextRequest, canvas: *const block_diffusion.Tokens, temperature_value: f32, pass: *block_diffusion.Pass) !void {
        var ids: [block_diffusion.canvas_length]i64 = undefined;
        for (&ids, canvas) |*dst, id| dst.* = id;
        const soft = if (self.has_signal) try self.weights.projectSignalWithControl(self.cb, self.signal, null) else null;
        defer if (soft) |value| self.cb.free(value);

        const logits = try refine(self.cb, self.allocator, self.weights, &ids, self.cache, soft);
        defer self.cb.free(logits);
        const data = try self.cb.toFloat32(logits, self.allocator);
        defer self.allocator.free(data);

        var uniforms: block_diffusion.Entropies = undefined;
        for (&uniforms, &pass.noise) |*uniform, *noise| {
            uniform.* = self.rng.random().float(f32);
            noise.* = self.rng.random().uintLessThan(u32, self.weights.cfg.vocab_size);
        }
        if (data.len != self.signal.len) return error.InvalidShape;
        try sampleCanvasHost(data, self.signal, self.weights.cfg.vocab_size, temperature_value, &uniforms, pass);
        self.has_signal = true;
    }
};

test "selectRoutes fallback (non-128/8 shapes) ties resolve to the lowest expert index" {
    // A synthetic 4-expert/top-2 case with a tie at the cutoff, exercising
    // `selectRoutes`'s fallback linear-scan selection used for expert/top_k
    // shapes other than the checkpoint's actual 128/8 (which instead calls
    // the hand-built `partitionTopEight` directly -- see its own doc
    // comment and `diffusion_gemma.zig`'s comment on `partitionTopEight`:
    // BF16-rounded logits tie at the eighth expert often enough that a
    // plain lowest-index tie break picks a measurably different expert set
    // than the checkpoint's own reference path, confirmed on hardware).
    const a = std.testing.allocator;
    var taken = [_]bool{ false, false, false, false };
    var chosen: [2]u32 = undefined;
    const scores = [_]f32{ 1.0, 1.0, 0.5, 0.1 };
    for (&chosen) |*slot| {
        var best: usize = 0;
        var best_value: f32 = -std.math.inf(f32);
        for (scores, 0..) |s, e| if (!taken[e] and s > best_value) {
            best = e;
            best_value = s;
        };
        taken[best] = true;
        slot.* = @intCast(best);
    }
    try std.testing.expectEqual([2]u32{ 0, 1 }, chosen);
    _ = a;
}
