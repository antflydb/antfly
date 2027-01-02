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

//! Per-backend rewrite rules (`compute.Rewrite`): where a backend's fused
//! path goes instead of a backend check in architecture code. The model
//! writes plain operators; the rules a backend registers here replace a
//! matching chain with its fused entry when the plan flushes a segment.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const compute = @import("compute.zig");

const Rewrite = compute.Rewrite;
const Match = compute.Match;

/// The rewrites a plan over `backend` applies.
pub fn forBackend(backend: *const ops.ComputeBackend) []const Rewrite {
    const heads = backend.vtable.rmsNormHeadsRope != null;
    // Metal first: the CUDA plans' outputs with the fused entries are not
    // yet checked against their unfused ones.
    const norm_add = backend.vtable.rmsNormAddTensor != null and backend.kind() == .metal;
    const norm_add_scale = norm_add and backend.vtable.rmsNormAddOutputScaleTensor != null;
    const greedy = backend.vtable.linearNoBiasArgmaxLastRowSuppressTensor != null and backend.kind() == .metal;
    const gated = backend.vtable.linearNoBiasActivationRhsProjection != null and backend.kind() == .metal;
    const norm_add_norm = norm_add and backend.vtable.rmsNormAddRmsNormTensor != null;
    const post_scale = backend.vtable.parallelFfnPostResidual != null and backend.kind() == .metal;
    if (post_scale and gated and greedy and heads and norm_add_scale and norm_add_norm) return &(parallel_ffn_post_scale_rules ++ gated_rhs_projection_rules ++ greedy_head_rules ++ norm_add_norm_rules ++ norm_add_scale_rules ++ norm_add_rules ++ head_norm_rope_rules);
    if (gated and greedy and heads and norm_add_scale and norm_add_norm) return &(gated_rhs_projection_rules ++ greedy_head_rules ++ norm_add_norm_rules ++ norm_add_scale_rules ++ norm_add_rules ++ head_norm_rope_rules);
    if (gated and greedy and heads and norm_add_scale) return &(gated_rhs_projection_rules ++ greedy_head_rules ++ norm_add_scale_rules ++ norm_add_rules ++ head_norm_rope_rules);
    if (greedy and heads and norm_add_scale) return &(greedy_head_rules ++ norm_add_scale_rules ++ norm_add_rules ++ head_norm_rope_rules);
    if (greedy and heads and norm_add) return &(greedy_head_rules ++ norm_add_rules ++ head_norm_rope_rules);
    if (heads and norm_add_scale) return &(norm_add_scale_rules ++ norm_add_rules ++ head_norm_rope_rules);
    if (heads and norm_add) return &(norm_add_rules ++ head_norm_rope_rules);
    if (norm_add_scale) return &(norm_add_scale_rules ++ norm_add_rules);
    if (norm_add) return &norm_add_rules;
    if (heads) return &head_norm_rope_rules;
    return &.{};
}

/// The parallel FFN epilogue followed by the layer's output scale:
/// `parallelFfnPostResidual(...) * s`. A backend that applies the scale in
/// the epilogue's last pass runs both as one kernel; it declines where the
/// scale is not one F32.
const parallel_ffn_post_scale_rules = [_]Rewrite{.{
    .name = "parallel-ffn-post-residual-scale",
    .pattern = &.{
        .{ .op = .parallelFfnPostResidual },
        .{ .op = .multiply, .inputs = &.{.{ .from = 0, .operand = 0 }} },
    },
    .apply = struct {
        fn apply(match: *const Match) anyerror!?ops.CT {
            const post = try match.args(.parallelFfnPostResidual, 0);
            const scale = try match.args(.multiply, 1);
            if (post[1].output_scale != null) return null;
            var request = post[1].*;
            request.output_scale = scale[2];
            return match.backend().parallelFfnPostResidual(&request);
        }
    }.apply,
}};

/// A greedy step's head: the vocabulary projection read only by an argmax.
/// A backend that can choose the token without scoring every row exactly
/// (Metal's Q6_K head screen) runs both as its fused greedy entry; it
/// declines wherever it would score every row anyway.
const greedy_head_rules = [_]Rewrite{.{
    .name = "greedy-head",
    .pattern = &.{
        .{ .op = .linearNoBias },
        .{ .op = .argmaxTokenTensor, .inputs = &.{.{ .from = 0 }} },
    },
    .apply = struct {
        fn apply(match: *const Match) anyerror!?ops.CT {
            const linear = try match.args(.linearNoBias, 0);
            const argmax = try match.args(.argmaxTokenTensor, 1);
            const rows: usize, const in_dim: usize, const out_dim: usize = .{ linear[3], linear[4], linear[5] };
            if (rows != 1 or argmax[2] != out_dim) return null;
            return match.backend().linearNoBiasArgmaxLastRowSuppressTensor(linear[1], linear[2], rows, in_dim, out_dim, argmax[3]);
        }
    }.apply,
}};

/// A gated branch projected back: `(activation(x G^T) * rhs) P^T`, with
/// `rhs` computed elsewhere (a per-layer input, or an up projection). A
/// backend with the fused entry runs the gate with its activation and
/// multiply in the reduction's epilogue and hands the product straight to
/// the projection; it declines formats and shapes it does not serve.
const gated_rhs_projection_rules = [_]Rewrite{.{
    .name = "gated-rhs-projection",
    .pattern = &.{
        .{ .op = .linearNoBias },
        .{ .op = .activationMultiply, .inputs = &.{.{ .from = 0 }} },
        .{ .op = .linearNoBias, .inputs = &.{.{ .from = 1 }} },
    },
    .apply = struct {
        fn apply(match: *const Match) anyerror!?ops.CT {
            const gate = try match.args(.linearNoBias, 0);
            const product = try match.args(.activationMultiply, 1);
            const proj = try match.args(.linearNoBias, 2);
            const rows: usize, const in_dim: usize, const mid_dim: usize = .{ gate[3], gate[4], gate[5] };
            if (proj[3] != rows or proj[4] != mid_dim) return null;
            return match.backend().linearNoBiasActivationRhsProjection(gate[1], gate[2], product[2], proj[2], rows, in_dim, mid_dim, proj[5], product[3]);
        }
    }.apply,
}};

/// A post-normed branch added to the residual stream and the next
/// sublayer's pre-norm of the sum: `h = r + rmsNorm(x, a)`, `n = rmsNorm(h,
/// b)`. `h` stays the residual stream (read after the pattern), so it is an
/// exported result. A backend with the fused entry computes both in one
/// kernel; either the plain chain or a norm-add entry already called by the
/// model matches. Longest chains first.
const norm_add_norm_rules = [_]Rewrite{
    normAddNormRule(1),
    normAddNormRule(0),
    .{
        .name = "rms-norm-add-entry-norm",
        .pattern = &.{
            .{ .op = .rmsNormAddTensor, .exported = true },
            .{ .op = .rmsNorm, .inputs = &.{.{ .from = 0 }} },
        },
        .apply = struct {
            fn apply(match: *const Match) anyerror!?ops.CT {
                const first = try match.args(.rmsNormAddTensor, 0);
                const second = try match.args(.rmsNorm, 1);
                return normAddNorm(match, 0, first[1], first[2], first[3], first[4], first[5], second[2], second[3], second[4]);
            }
        }.apply,
    },
};

fn normAddNormRule(comptime branch: u8) Rewrite {
    return .{
        .name = "rms-norm-add-norm",
        .pattern = &.{
            .{ .op = .rmsNorm },
            .{ .op = .add, .inputs = &.{.{ .from = 0, .operand = branch }}, .exported = true },
            .{ .op = .rmsNorm, .inputs = &.{.{ .from = 1 }} },
        },
        .apply = struct {
            fn apply(match: *const Match) anyerror!?ops.CT {
                const norm = try match.args(.rmsNorm, 0);
                const add = try match.args(.add, 1);
                const next = try match.args(.rmsNorm, 2);
                const residual = if (branch == 1) add[1] else add[2];
                return normAddNorm(match, 1, norm[1], norm[2], residual, norm[3], norm[4], next[2], next[3], next[4]);
            }
        }.apply,
    };
}

/// Run the fused entry; `sum_index` is the pattern node whose result is the
/// residual sum. Declines unless both norms have one width and one eps.
fn normAddNorm(match: *const Match, sum_index: usize, input: ops.CT, post_weight: ops.CT, residual: ops.CT, dim: usize, eps: f32, pre_weight: ops.CT, next_dim: usize, next_eps: f32) anyerror!?ops.CT {
    if (dim != next_dim or eps != next_eps) return null;
    const pair = (try match.backend().rmsNormAddRmsNormTensor(input, post_weight, residual, pre_weight, dim, eps)) orelse return null;
    match.exportResult(sum_index, pair.first);
    return pair.second;
}

/// A normalized branch added to the residual stream, as pre/post-norm
/// decoders write it: `r + rmsNorm(x)` and, with a layer's output scale,
/// `(r + rmsNorm(x)) * s`. A backend with the fused entries runs each chain
/// as one kernel that keeps the normalized row in registers; either order of
/// the add's operands matches. Longest chains first.
const norm_add_scale_rules = [_]Rewrite{
    normAddScaleRule(1),
    normAddScaleRule(0),
};

const norm_add_rules = [_]Rewrite{
    normAddRule(1),
    normAddRule(0),
};

/// `add` operand `branch` is the normalized row; the other is the residual.
fn normAddRule(comptime branch: u8) Rewrite {
    return .{
        .name = "rms-norm-add",
        .pattern = &.{
            .{ .op = .rmsNorm },
            .{ .op = .add, .inputs = &.{.{ .from = 0, .operand = branch }} },
        },
        .apply = struct {
            fn apply(match: *const Match) anyerror!?ops.CT {
                const norm = try match.args(.rmsNorm, 0);
                const add = try match.args(.add, 1);
                const residual = if (branch == 1) add[1] else add[2];
                return match.backend().rmsNormAddTensor(norm[1], norm[2], residual, norm[3], norm[4]);
            }
        }.apply,
    };
}

/// `(r + rmsNorm(x)) * s` with `s` the layer's output scale tensor.
fn normAddScaleRule(comptime branch: u8) Rewrite {
    return .{
        .name = "rms-norm-add-scale",
        .pattern = &.{
            .{ .op = .rmsNorm },
            .{ .op = .add, .inputs = &.{.{ .from = 0, .operand = branch }} },
            .{ .op = .multiply, .inputs = &.{.{ .from = 1, .operand = 0 }} },
        },
        .apply = struct {
            fn apply(match: *const Match) anyerror!?ops.CT {
                const norm = try match.args(.rmsNorm, 0);
                const add = try match.args(.add, 1);
                const scale = try match.args(.multiply, 2);
                const residual = if (branch == 1) add[1] else add[2];
                return match.backend().rmsNormAddOutputScaleTensor(norm[1], norm[2], residual, scale[2], norm[3], norm[4]);
            }
        }.apply,
    };
}

/// The rules for an architecture converted to plans, which sees none of the
/// backend's regions: `forBackend`'s, plus multi-row linears through the
/// backend's resident weight slots (on Metal an F16 MPS mirror per weight),
/// the fast path its eager encoder takes through the slot region.
pub fn forConverted(backend: *const ops.ComputeBackend) []const Rewrite {
    const decoder = backend.vtable.regions.decoder;
    const slots = decoder.ensureLinearSlot != null and decoder.applyLinear != null;
    const heads = backend.vtable.rmsNormHeadsRope != null;
    // Linear chains closed by a residual layer norm run as the backend's
    // fused slot entries, as the eager encoders call them.
    const norms = slots and decoder.ensureLayerNormSlot != null and decoder.applyLinearLayerNorm != null and decoder.applyFfnLayerNorm != null;
    // A fused Q/K/V projection (BERT's `linearTriple`) through the same
    // resident slots, as the eager encoder's `applyLinearQkv` call does.
    // `applyResidentLinearTriple` declines gracefully (falling back to the
    // node's ordinary, unmirrored call) wherever the backend lacks
    // `applyLinearQkv`, so it is always offered alongside the single-linear
    // rules rather than adding its own runtime-conditional rule set.
    if (norms and heads) return &(head_norm_rope_rules ++ layer_norm_rules ++ resident_layer_norm_rules ++ resident_linear_rules ++ resident_linear_triple_rules);
    if (norms) return &(layer_norm_rules ++ resident_layer_norm_rules ++ resident_linear_rules ++ resident_linear_triple_rules);
    if (slots and heads) return &(head_norm_rope_rules ++ resident_linear_rules ++ resident_linear_triple_rules);
    if (slots) return &(resident_linear_rules ++ resident_linear_triple_rules);
    return forBackend(backend);
}

/// `forConverted` plus unbiased multi-row linears through the same resident
/// slots, for a converted forward whose projection weights are all dense
/// (Whisper's encoder, whose K projection has no bias). Without it such a
/// projection takes the backend's own `linearNoBias`, which on Metal copies
/// the weight into a request slot on every forward. Other converted forwards
/// keep `forConverted`: a quantized weight would gain a dense mirror.
pub fn forConvertedDense(backend: *const ops.ComputeBackend) []const Rewrite {
    const decoder = backend.vtable.regions.decoder;
    const slots = decoder.ensureLinearSlot != null and decoder.applyLinear != null;
    const heads = backend.vtable.rmsNormHeadsRope != null;
    const norms = slots and decoder.ensureLayerNormSlot != null and decoder.applyLinearLayerNorm != null and decoder.applyFfnLayerNorm != null;
    if (norms and heads) return &(head_norm_rope_rules ++ layer_norm_rules ++ resident_layer_norm_rules ++ resident_linear_rules ++ resident_linear_no_bias_rules ++ resident_linear_no_bias_pair_rules ++ resident_linear_triple_rules);
    if (norms) return &(layer_norm_rules ++ resident_layer_norm_rules ++ resident_linear_rules ++ resident_linear_no_bias_rules ++ resident_linear_no_bias_pair_rules ++ resident_linear_triple_rules);
    if (slots and heads) return &(head_norm_rope_rules ++ resident_linear_rules ++ resident_linear_no_bias_rules ++ resident_linear_no_bias_pair_rules ++ resident_linear_triple_rules);
    if (slots) return &(resident_linear_rules ++ resident_linear_no_bias_rules ++ resident_linear_no_bias_pair_rules ++ resident_linear_triple_rules);
    return forBackend(backend);
}

/// Longest chains first: an FFN chain's tail is also a linear-add-norm.
const layer_norm_rules = [_]Rewrite{
    ffnLayerNormRule(.geluExact, .gelu_exact),
    ffnLayerNormRule(.geluNew, .gelu_new),
    ffnLayerNormRule(.relu, .relu),
    ffnLayerNormRule(.silu, .silu),
    .{
        .name = "linear-add-layer-norm",
        .pattern = &.{
            .{ .op = .linear },
            .{ .op = .add, .inputs = &.{.{ .from = 0 }} },
            .{ .op = .layerNorm, .inputs = &.{.{ .from = 1 }} },
        },
        .apply = applyLinearLayerNorm,
    },
};

/// `layerNorm(linear(activation(linear(x))) + r)`: the FFN block's
/// `applyFfnLayerNorm`.
fn ffnLayerNormRule(comptime activation_op: compute.Op, comptime kind: ops.DecoderRuntimeActivationKind) Rewrite {
    return .{
        .name = "ffn-layer-norm-" ++ @tagName(activation_op),
        .pattern = &.{
            .{ .op = .linear },
            .{ .op = activation_op, .inputs = &.{.{ .from = 0 }} },
            .{ .op = .linear, .inputs = &.{.{ .from = 1 }} },
            .{ .op = .add, .inputs = &.{.{ .from = 2 }} },
            .{ .op = .layerNorm, .inputs = &.{.{ .from = 3 }} },
        },
        .apply = struct {
            fn apply(match: *const Match) anyerror!?ops.CT {
                const first = try match.args(.linear, 0);
                const second = try match.args(.linear, 2);
                const add = try match.args(.add, 3);
                const norm = try match.args(.layerNorm, 4);
                const hidden: usize, const intermediate: usize = .{ first[5], first[6] };
                if (second[5] != intermediate or second[6] != hidden or norm[4] != hidden) return null;
                const backend = match.backend();
                const first_slot = (try match.linearSlot(&.{ .weight = first[2], .bias = first[3], .in_dim = hidden, .out_dim = intermediate, .prefer_dense_mirror = true })) orelse return null;
                const second_slot = (try match.linearSlot(&.{ .weight = second[2], .bias = second[3], .in_dim = intermediate, .out_dim = hidden, .prefer_dense_mirror = true })) orelse return null;
                const norm_slot = (try match.layerNormSlot(&.{ .weight = norm[2], .bias = norm[3], .hidden_size = hidden, .model_lifetime = true })) orelse return null;
                return backend.decoderRuntimeApplyFfnLayerNorm(&.{
                    .first_linear_slot = first_slot,
                    .second_linear_slot = second_slot,
                    .layer_norm_slot = norm_slot,
                    .input = first[1],
                    .residual = add[2],
                    .hidden_size = hidden,
                    .intermediate_size = intermediate,
                    .eps = norm[5],
                    .activation = kind,
                });
            }
        }.apply,
    };
}

/// `layerNorm(linear(x) + r)`: an attention output block's
/// `applyLinearLayerNorm`.
fn applyLinearLayerNorm(match: *const Match) anyerror!?ops.CT {
    const linear = try match.args(.linear, 0);
    const add = try match.args(.add, 1);
    const norm = try match.args(.layerNorm, 2);
    const in_dim: usize, const hidden: usize = .{ linear[5], linear[6] };
    if (norm[4] != hidden) return null;
    const backend = match.backend();
    const linear_slot = (try match.linearSlot(&.{ .weight = linear[2], .bias = linear[3], .in_dim = in_dim, .out_dim = hidden, .prefer_dense_mirror = true })) orelse return null;
    const norm_slot = (try match.layerNormSlot(&.{ .weight = norm[2], .bias = norm[3], .hidden_size = hidden, .model_lifetime = true })) orelse return null;
    return backend.decoderRuntimeApplyLinearLayerNorm(&.{
        .linear_slot = linear_slot,
        .layer_norm_slot = norm_slot,
        .input = linear[1],
        .residual = add[2],
        .in_dim = in_dim,
        .hidden_size = hidden,
        .eps = norm[5],
    });
}

/// A layer norm with no preceding linear in its own chain (BERT's embedding
/// `layerNorm(word + position + token_type)`): the backend's resident norm
/// slot directly, as `applyLinearLayerNorm`'s own norm half uses. Declared
/// after `layer_norm_rules` so a longer chain still claims a `layerNorm`
/// root first; this is only reached when none of those match.
const resident_layer_norm_rules = [_]Rewrite{.{
    .name = "resident-layer-norm",
    .pattern = &.{.{ .op = .layerNorm }},
    .apply = applyResidentLayerNorm,
}};

fn applyResidentLayerNorm(match: *const Match) anyerror!?ops.CT {
    const args = try match.args(.layerNorm, 0);
    const hidden: usize = args[4];
    const backend = match.backend();
    const norm_slot = (try match.layerNormSlot(&.{ .weight = args[2], .bias = args[3], .hidden_size = hidden, .model_lifetime = true })) orelse return null;
    return backend.decoderRuntimeApplyLayerNorm(&.{
        .slot = norm_slot,
        .input = args[1],
        .hidden_size = hidden,
        .eps = args[5],
    });
}

/// Rows below this stay on the backend's own linear (a matrix-vector shape
/// gains nothing from a mirror).
const resident_linear_min_rows = 16;

const resident_linear_rules = [_]Rewrite{.{
    .name = "resident-linear",
    .pattern = &.{.{ .op = .linear }},
    .apply = applyResidentLinear,
}};

fn applyResidentLinear(match: *const Match) anyerror!?ops.CT {
    const args = try match.args(.linear, 0);
    const rows: usize, const in_dim: usize, const out_dim: usize = .{ args[4], args[5], args[6] };
    if (rows < resident_linear_min_rows) return null;
    const backend = match.backend();
    const slot = (try match.linearSlot(&.{ .weight = args[2], .bias = args[3], .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    return backend.decoderRuntimeApplyLinear(&.{ .slot = slot, .input = args[1], .in_dim = in_dim, .out_dim = out_dim });
}

/// `resident-linear` for a projection without a bias (`forConvertedDense`).
const resident_linear_no_bias_rules = [_]Rewrite{.{
    .name = "resident-linear-no-bias",
    .pattern = &.{.{ .op = .linearNoBias }},
    .apply = applyResidentLinearNoBias,
}};

fn applyResidentLinearNoBias(match: *const Match) anyerror!?ops.CT {
    const args = try match.args(.linearNoBias, 0);
    const rows: usize, const in_dim: usize, const out_dim: usize = .{ args[3], args[4], args[5] };
    // Every row count: without the slot the backend's own `linearNoBias`
    // copies the weight into a request slot on every forward (about 0.85 ms
    // a 768 x 3072 matrix on an M4 Max, whatever the rows).
    _ = rows;
    const backend = match.backend();
    const slot = (try match.linearSlot(&.{ .weight = args[2], .bias = null, .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    return backend.decoderRuntimeApplyLinear(&.{ .slot = slot, .input = args[1], .in_dim = in_dim, .out_dim = out_dim });
}

/// `linearNoBiasPair` (a gated FFN's gate and up projections over one
/// input) through two resident slots, for the same reason as
/// `resident-linear-no-bias`. Like `resident-linear-triple`, the pattern's
/// single node is the whole match and the second result goes to its `extra`.
const resident_linear_no_bias_pair_rules = [_]Rewrite{.{
    .name = "resident-linear-no-bias-pair",
    .pattern = &.{.{ .op = .linearNoBiasPair }},
    .apply = applyResidentLinearNoBiasPair,
}};

fn applyResidentLinearNoBiasPair(match: *const Match) anyerror!?ops.CT {
    const args = try match.args(.linearNoBiasPair, 0);
    const in_dim: usize, const out_dim: usize = .{ args[5], args[6] };
    const backend = match.backend();
    const first_slot = (try match.linearSlot(&.{ .weight = args[2], .bias = null, .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    const second_slot = (try match.linearSlot(&.{ .weight = args[3], .bias = null, .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    const first = (try backend.decoderRuntimeApplyLinear(&.{ .slot = first_slot, .input = args[1], .in_dim = in_dim, .out_dim = out_dim })) orelse return null;
    errdefer backend.free(first);
    const second = (try backend.decoderRuntimeApplyLinear(&.{ .slot = second_slot, .input = args[1], .in_dim = in_dim, .out_dim = out_dim })) orelse {
        backend.free(first);
        return null;
    };
    const root = match.nodes[match.nodes.len - 1];
    root.extra[0].inner = second;
    return first;
}

/// `linearTriple` (BERT's fused Q/K/V projection): the one multi-output op
/// a rewrite here replaces. Its pattern's single node is the whole match, so
/// `Node.extra` (the K and V results) is this rule's to fill in alongside
/// the Q result it returns; `matchPattern` allows `extra` on an output node
/// only. Without this rule the three weights go through the backend's
/// per-request, unmirrored dynamic linear slot (`ensureDynamicLinearSlot`,
/// `prefer_dense_mirror` always false there) instead of the resident,
/// provider-cached mirror the eager encoder's own `applyLinearQkv` call
/// gets, rebuilding all three every request.
const resident_linear_triple_rules = [_]Rewrite{.{
    .name = "resident-linear-triple",
    .pattern = &.{.{ .op = .linearTriple }},
    .apply = applyResidentLinearTriple,
}};

fn applyResidentLinearTriple(match: *const Match) anyerror!?ops.CT {
    const args = try match.args(.linearTriple, 0);
    // Every row count: the eager encoder's `applyLinearQkv` takes its slots
    // at any length, and the unmirrored fallback a short sequence would get
    // instead prepares three request slots again on every request (6.4 ms
    // of host time per one-text all-MiniLM-L6-v2 request on an M4 Max) and
    // rounds differently from the eager encoder.
    const in_dim: usize, const out_dim: usize = .{ args[9], args[10] };
    const backend = match.backend();
    const q_slot = (try match.linearSlot(&.{ .weight = args[2], .bias = args[3], .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    const k_slot = (try match.linearSlot(&.{ .weight = args[4], .bias = args[5], .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    const v_slot = (try match.linearSlot(&.{ .weight = args[6], .bias = args[7], .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    const projected = (try backend.decoderRuntimeApplyLinearQkv(&.{
        .q_slot = q_slot,
        .k_slot = k_slot,
        .v_slot = v_slot,
        .input = args[1],
        .in_dim = in_dim,
        .q_out_dim = out_dim,
        .kv_out_dim = out_dim,
    })) orelse return null;
    const root = match.nodes[match.nodes.len - 1];
    root.extra[0].inner = projected.second;
    root.extra[1].inner = projected.third;
    return projected.first;
}

/// A head-wise RMS norm followed by RoPE, as the query and key norms of
/// Qwen3 and Gemma write it: split one token row into heads, normalize each,
/// join them, rotate. A backend with `rmsNormHeadsRope` runs the four as one
/// kernel; it declines whenever its own policy keeps the ordered kernels.
const head_norm_rope_rules = [_]Rewrite{.{
    .name = "head-norm-rope",
    .pattern = &.{
        .{ .op = .reshape2d },
        .{ .op = .rmsNorm, .inputs = &.{.{ .from = 0 }} },
        .{ .op = .cloneTensorShape, .inputs = &.{.{ .from = 1 }} },
        .{ .op = .rope, .inputs = &.{.{ .from = 2 }} },
    },
    .apply = applyHeadNormRope,
}};

fn applyHeadNormRope(match: *const Match) anyerror!?ops.CT {
    const split = try match.args(.reshape2d, 0);
    const norm = try match.args(.rmsNorm, 1);
    const join = try match.args(.cloneTensorShape, 2);
    const rope = try match.args(.rope, 3);
    const heads: usize, const head_dim: usize = .{ split[2], split[3] };
    const shape: []const i32 = join[2];
    // One token row only: a longer sequence keeps its ordered norm.
    if (shape.len != 2 or shape[0] != 1 or shape[1] <= 0) return null;
    const total_dim: usize = @intCast(shape[1]);
    const seq_len: usize = rope[2];
    if (head_dim == 0 or heads * head_dim != total_dim or norm[3] != head_dim or rope[3] != head_dim or seq_len != 1) return null;
    const backend = match.backend();
    return backend.rmsNormHeadsRope(split[1], norm[2], 1, total_dim, head_dim, rope[4], norm[4], rope[5], rope[6], rope[7], seq_len, rope[8], 1.0);
}
