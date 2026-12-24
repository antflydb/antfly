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

//! Per-head norm over BF16 rows `[rows, heads * dim]` (`dim <= 128`), one
//! 32-lane warp per row-head, for Metal and CUDA.
//!
//! The schedule is shared by the head norm kernel and the head-norm
//! epilogue of the causal tap convolution (`causal_conv.zig`):
//!
//! 1. Load. Lane `l` owns dims `32 i + l` (`i < 4`). Each value is
//!    optionally weighted by `gamma[head]`, and the squares accumulate in
//!    that order with one fused multiply-add each.
//! 2. Factor. A shuffle-down tree (16, 8, 4, 2, 1) leaves the head's sum of
//!    squares in lane 0, which every lane reads. A positive `clip` selects
//!    the L2 cap `min(1, clip / (sqrt(sum) + eps))`; otherwise RMS,
//!    `rsqrt(sum / dim + eps)`.
//! 3. Store. Each value times the factor rounds to BF16. Rows past
//!    `log_floor` (absolute position `position + row + 1`) are then scaled
//!    by `1 + log_alpha * log(p / log_floor)` and rounded again.
//!
//! Declared reduction orders replace step 1 and 2 where a qualified
//! reference fixes a different order:
//!
//! - `contiguous_add` (training): with `dim == 128` lane `l` owns dims
//!   `4 l + i`; squares add without fusion; the cap uses a rounded
//!   reciprocal.
//! - `published_grouped` and `published_strided` (Metal adapter numerics):
//!   the batched-mean and channels-first reduction trees of the published
//!   reference, without contraction or reassociation.
//!
//! Launch contract (forward):
//!
//! | kernel | grid | threads |
//! |--------|------|---------|
//! | Metal `antfly_head_norm_bf16_simd32` | rows * heads | 32 |
//! | CUDA `antfly_head_scaled_norm_bf16` | rows * heads | 32 |
//! | CUDA `antfly_head_scaled_norm_pair_bf16` | rows * heads, 2 | 32 |
//! | CUDA `antfly_head_scaled_norm_pair_warp4_bf16` | ceil(items / 4), 2 | 128 |

const std = @import("std");
const source_template = @import("source_template.zig");

pub const Lang = enum { metal, cuda };

/// Comptime token substitution: each `$NAME` in `text` becomes the dialect's
/// spelling.
pub fn dialect(comptime lang: Lang, comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(200_000);
        const pairs = if (lang == .metal) .{
            .{ "$QUAL", "inline" },
            .{ "$BF16", "bfloat" },
            .{ "$IN", "device const bfloat *" },
            .{ "$OUT", "device bfloat *" },
            .{ "$VALUES", "thread float *" },
            .{ "$SIZE", "ulong" },
            .{ "$TOF", "float" },
            .{ "$TOBF", "bfloat" },
            .{ "$FMA", "fma" },
            .{ "$MIN", "min" },
            .{ "$SQRT", "sqrt" },
            .{ "$RSQRT", "rsqrt" },
            .{ "$RCP", "1.0f / " },
            .{ "$LOG", "log" },
            .{ "$UNROLL", "" },
            .{ "$IF_CONSTEXPR", "if" },
            .{ "$WARP_SUM_BROADCAST", "antfly_head_norm_warp_sum(square)" },
        } else .{
            .{ "$QUAL", "__device__ __forceinline__" },
            .{ "$BF16", "__nv_bfloat16" },
            .{ "$IN", "const __nv_bfloat16 *" },
            .{ "$OUT", "__nv_bfloat16 *" },
            .{ "$VALUES", "float *" },
            .{ "$SIZE", "size_t" },
            .{ "$TOF", "__bfloat162float" },
            .{ "$TOBF", "__float2bfloat16_rn" },
            .{ "$FMA", "__fmaf_rn" },
            .{ "$MIN", "fminf" },
            .{ "$SQRT", "sqrtf" },
            .{ "$RSQRT", "rsqrtf" },
            .{ "$RCP", "__frcp_rn" },
            .{ "$LOG", "logf" },
            .{ "$UNROLL", "#pragma unroll\n" },
            .{ "$IF_CONSTEXPR", "if constexpr" },
            .{ "$WARP_SUM_BROADCAST", "__shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0)" },
        };
        var out: []const u8 = text;
        for (pairs) |pair| out = replace(out, pair[0], pair[1]);
        return out;
    }
}

fn replace(comptime text: []const u8, comptime needle: []const u8, comptime with: []const u8) []const u8 {
    comptime {
        var out: []const u8 = "";
        var rest = text;
        while (std.mem.indexOf(u8, rest, needle)) |at| {
            out = out ++ rest[0..at] ++ with;
            rest = rest[at + needle.len ..];
        }
        return out ++ rest;
    }
}

/// Steps 2 and 3 plus the lane-strided load of step 1, shared by every
/// per-head norm. `antfly_head_norm_factor` takes one lane's partial sum of
/// squares.
pub fn fragments(comptime lang: Lang) []const u8 {
    const warp_sum = if (lang == .metal)
        \\inline float antfly_head_norm_warp_sum(float square) {
        \\    for (uint delta = 16u; delta != 0u; delta >>= 1u)
        \\        square += simd_shuffle_down(square, delta);
        \\    return simd_broadcast(square, 0);
        \\}
        \\
    else
        "";
    return warp_sum ++ dialect(lang,
        \\$QUAL float antfly_head_norm_factor(float square, unsigned dim, float clip, float eps) {
        \\    square = $WARP_SUM_BROADCAST;
        \\    return clip > 0 ? $MIN(1.0f, clip / ($SQRT(square) + eps))
        \\                    : $RSQRT(square / (float)dim + eps);
        \\}
        \\
        \\// Step 1: lane `lane` loads dims `32 i + lane`, weighted by `gamma`
        \\// when it is present, and returns its partial sum of squares.
        \\$QUAL float antfly_head_norm_load(
        \\    $VALUES values, $IN input, $IN gamma, $SIZE base, $SIZE gamma_base, unsigned dim, unsigned lane
        \\) {
        \\    float square = 0.0f;
        \\    $UNROLL    for (unsigned i = 0; i < 4; ++i) {
        \\        const unsigned d = i * 32 + lane;
        \\        values[i] = 0.0f;
        \\        if (d < dim) {
        \\            const float value = $TOF(input[base + d]);
        \\            values[i] = gamma ? value * $TOF(gamma[gamma_base + d]) : value;
        \\            square = $FMA(values[i], values[i], square);
        \\        }
        \\    }
        \\    return square;
        \\}
        \\
        \\// The length scale of absolute position `absolute` (step 3).
        \\$QUAL float antfly_head_norm_tau(unsigned absolute, unsigned log_floor, float log_alpha) {
        \\    return log_floor != 0 && absolute > log_floor
        \\        ? 1.0f + log_alpha * $LOG((float)absolute / (float)log_floor) : 1.0f;
        \\}
        \\
        \\// Step 3 over dims `32 i + lane` (or `4 lane + i` when `contiguous`).
        \\$QUAL void antfly_head_norm_store(
        \\    $OUT output, $SIZE base, $VALUES values, float factor, float tau, unsigned dim, unsigned lane, bool contiguous
        \\) {
        \\    $UNROLL    for (unsigned i = 0; i < 4; ++i) {
        \\        const unsigned d = contiguous ? lane * 4 + i : i * 32 + lane;
        \\        if (d < dim) {
        \\            const $BF16 rounded = $TOBF(values[i] * factor);
        \\            output[base + d] = tau == 1.0f ? rounded : $TOBF($TOF(rounded) * tau);
        \\        }
        \\    }
        \\}
        \\
    );
}

/// Metal adapter-numerics reduction trees (`published_grouped`,
/// `published_strided`) over 32 lanes of four values each. Fixed by the
/// published reference, so neither contracts nor reassociates. One text
/// serves two instances: with `squares` each term is squared and the result
/// is the inverse-norm factor; without, the result is the plain sum, which a
/// reverse-mode pass reduces in the forward's order.
const metal_published_trees =
    \\inline float antfly_ordered_head_{{result}}(float4 x, uint dim, uint rows, {{mode}}, uint lane) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    float sum = 0.0f;
    \\    if ({{batched_mean}} && dim == 128u && rows >= 512u) {
    \\        // Eight lanes reduce four contiguous values at a time in the batched mean.
    \\        for (uint group = 0; group < 4; ++group)
    \\            for (uint i = 0; i < 4; ++i) {
    \\                const float v = simd_shuffle(x[group], (lane % 8u) * 4u + i);
    \\                sum += v{{#squares}} * v{{/squares}};
    \\            }
    \\        for (uint stride = 4; stride; stride >>= 1u)
    \\            sum += simd_shuffle_down(sum, stride);
    \\    } else {
    \\        for (uint i = 0; i < 4; ++i) sum += x[i]{{#squares}} * x[i]{{/squares}};
    \\        for (uint stride = 1; stride < 32u; stride *= 2u)
    \\            sum += simd_shuffle_down(sum, stride);
    \\    }
    \\{{#squares}}    sum = simd_broadcast(sum, 0);
    \\    if (clip > 0) return min(1.0f, precise::divide(1.0f, precise::sqrt(sum) + eps) * clip);
    \\    return precise::divide(1.0f, precise::sqrt(precise::divide(sum, float(dim)) + eps));
    \\{{/squares}}{{^squares}}    return simd_broadcast(sum, 0);
    \\{{/squares}}}
    \\
    \\{{#squares}}// Static depthwise convolution returns channels-first storage. The following
    \\// head normalization reduces a strided dimension even after the logical transpose.
    \\{{/squares}}inline float antfly_strided_head_{{result}}(float4 x, {{mode}}, uint lane) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    if ({{pairwise_norm}}) {
    \\        float4 sums = x{{#squares}} * x{{/squares}};
    \\        for (uint stride = 1; stride < 32u; stride *= 2u)
    \\            sums += simd_shuffle_down(sums, stride);
    \\        sums = simd_broadcast(sums, 0);
    \\{{#squares}}        const float norm = precise::sqrt((sums.x + sums.y) + (sums.z + sums.w));
    \\        return min(1.0f, precise::divide(1.0f, norm + eps) * clip);
    \\{{/squares}}{{^squares}}        return (sums.x + sums.y) + (sums.z + sums.w);
    \\{{/squares}}    }
    \\    // The strided mean assigns eight adjacent squares to each logical
    \\    // worker, then combines the sixteen partial sums in adjacent pairs.
    \\    float sum = 0.0f;
    \\    for (uint i = 0; i < 8; ++i) {
    \\        const float4 sample = simd_shuffle(x, (lane % 4u) * 8u + i);
    \\        const float v = sample[(lane % 16u) / 4u];
    \\        sum += v{{#squares}} * v{{/squares}};
    \\    }
    \\    for (uint stride = 1; stride < 16u; stride *= 2u)
    \\        sum += simd_shuffle_down(sum, stride);
    \\{{#squares}}    return precise::divide(1.f, precise::sqrt(simd_broadcast(sum, 0) / 128.f + eps));
    \\{{/squares}}{{^squares}}    return simd_broadcast(sum, 0);
    \\{{/squares}}}
    \\
;

/// `antfly_ordered_head_factor` and `antfly_strided_head_factor`: the
/// forward factor, a mean unless `clip` selects the clipped L2 norm.
pub const metal_published_orders = source_template.render(metal_published_trees, .{
    .result = "factor",
    .mode = "float clip, float eps",
    .batched_mean = "clip == 0.0f",
    .pairwise_norm = "clip > 0.0f",
    .squares = true,
});

/// `antfly_ordered_head_sum` and `antfly_strided_head_sum`: the same trees
/// over the terms as given, with `mean_layout` in place of the clip test.
pub const metal_published_sums = source_template.render(metal_published_trees, .{
    .result = "sum",
    .mode = "bool mean_layout",
    .batched_mean = "mean_layout",
    .pairwise_norm = "!mean_layout",
    .squares = false,
});

/// The Metal head norm family (`normalization.head_bf16`).
pub const metal_source = "// native-program:entry antfly_head_norm_bf16_simd32\n" ++
    \\struct HeadNormBf16Params {
    \\    uint rows, heads, dim, position, log_floor, weighted, ordered;
    \\    float clip, epsilon, log_alpha;
    \\};
    \\
    \\
++ fragments(.metal) ++ "\n" ++ metal_published_orders ++ "\n" ++
    \\kernel void antfly_head_norm_bf16_simd32(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *gamma [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant HeadNormBf16Params &p [[buffer(3)]],
    \\    uint row_head [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    const ulong base = ulong(row_head) * p.dim;
    \\    float values[4];
    \\    const float square = antfly_head_norm_load(values, input, p.weighted ? gamma : nullptr, base,
    \\        ulong(row_head % p.heads) * p.dim, p.dim, lane);
    \\    const float factor = p.ordered
    \\        ? antfly_ordered_head_factor(float4(values[0], values[1], values[2], values[3]), p.dim, p.rows * p.heads, p.clip, p.epsilon, lane)
    \\        : antfly_head_norm_factor(square, p.dim, p.clip, p.epsilon);
    \\    const float tau = antfly_head_norm_tau(p.position + row_head / p.heads + 1u, p.log_floor, p.log_alpha);
    \\    antfly_head_norm_store(output, base, values, factor, tau, p.dim, lane, false);
    \\}
    \\
;

/// The CUDA head norm program (`ops/cuda/prototypes/head_norm_bf16.cu`):
/// forward entries in the lane-strided order and the `contiguous_add`
/// training order, and the input VJPs.
pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include <math.h>
    \\
    \\#include "../kernels/row_program.cuh"
    \\
    \\
++ fragments(.cuda) ++ "\n" ++
    \\namespace {
    \\
    \\struct NormPlane {
    \\    __nv_bfloat16* output;
    \\    const __nv_bfloat16* input;
    \\    const __nv_bfloat16* gamma;
    \\    uint32_t dim;
    \\    float clip;
    \\};
    \\
    \\struct NormPair {
    \\    NormPlane planes[2];
    \\};
    \\static_assert(sizeof(NormPair) == 64, "head normalization pair ABI");
    \\
    \\// The training order: lane `l` owns dims `4 l + i` at dim 128 and the
    \\// squares add without fusion.
    \\__device__ __forceinline__ float contiguous_load(
    \\    float* values, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    \\    size_t base, size_t gamma_base, unsigned dim, unsigned lane
    \\) {
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned d = dim == 128 ? lane * 4 + i : i * 32 + lane;
    \\        values[i] = 0.0f;
    \\        if (d < dim) {
    \\            const float value = __bfloat162float(input[base + d]);
    \\            values[i] = gamma ? value * __bfloat162float(gamma[gamma_base + d]) : value;
    \\            square = square + values[i] * values[i];
    \\        }
    \\    }
    \\    return square;
    \\}
    \\
    \\template<bool reference = false>
    \\__device__ __forceinline__ void normalize_heads(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    \\    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    \\    float clip, float eps, float log_alpha, unsigned row
    \\) {
    \\    const unsigned lane = threadIdx.x & 31;
    \\    const size_t base = (size_t)row * dim;
    \\    const size_t gamma_base = (size_t)(row % heads) * dim;
    \\    float values[4];
    \\    float norm;
    \\    if constexpr (reference) {
    \\        float square = contiguous_load(values, input, gamma, base, gamma_base, dim, lane);
    \\        square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
    \\        norm = clip > 0 ? fminf(1.0f, clip * __frcp_rn(sqrtf(square) + eps))
    \\                        : rsqrtf(square / float(dim) + eps);
    \\    } else {
    \\        norm = antfly_head_norm_factor(antfly_head_norm_load(values, input, gamma, base, gamma_base, dim, lane), dim, clip, eps);
    \\    }
    \\    const float tau = antfly_head_norm_tau(position + row / heads + 1, log_floor, log_alpha);
    \\    antfly_head_norm_store(output, base, values, norm, tau, dim, lane, reference && dim == 128);
    \\}
    \\
    \\} // namespace
    \\
++ cuda_entries;

const cuda_entries =
    \\extern "C" __global__ void antfly_head_scaled_norm_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    \\    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    \\    float clip, float eps, float log_alpha
    \\) {
    \\    normalize_heads(output, input, gamma, heads, dim, position, log_floor, clip, eps, log_alpha, blockIdx.x);
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_pair_bf16(
    \\    const __grid_constant__ NormPair pair, uint32_t heads, uint32_t position,
    \\    uint32_t log_floor, float eps, float log_alpha
    \\) {
    \\    const NormPlane& plane = pair.planes[blockIdx.y];
    \\    normalize_heads(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
    \\                    plane.clip, eps, log_alpha, blockIdx.x);
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_pair_at_position_bf16(
    \\    const __grid_constant__ NormPair pair, uint32_t heads, const uint32_t* position,
    \\    uint32_t log_floor, float eps, float log_alpha
    \\) {
    \\    const NormPlane& plane = pair.planes[blockIdx.y];
    \\    normalize_heads(plane.output, plane.input, plane.gamma, heads, plane.dim, *position, log_floor,
    \\                    plane.clip, eps, log_alpha, blockIdx.x);
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_pair_warp4_bf16(const __grid_constant__ NormPair pair, unsigned heads, unsigned position,
    \\                                         unsigned log_floor, float eps, float log_alpha, unsigned items) {
    \\    const unsigned item = blockIdx.x * 4 + threadIdx.x / 32;
    \\    if (item >= items) return;
    \\    const auto& plane = pair.planes[blockIdx.y];
    \\    normalize_heads(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
    \\                    plane.clip, eps, log_alpha, item);
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_input_vjp_bf16_f32(
    \\    float* out, const __nv_bfloat16* input, const __nv_bfloat16* gamma, const float* upstream,
    \\    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    \\    float clip, float eps, float log_alpha
    \\) {
    \\    const unsigned row = blockIdx.x, head = row % heads, lane = threadIdx.x;
    \\    const size_t base = (size_t)row * dim;
    \\    const float tau = antfly_head_norm_tau(position + row / heads + 1, log_floor, log_alpha);
    \\    float x[4] = {}, dy[4] = {}, scales[4] = {};
    \\    float square = 0, cross = 0;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned d = i * 32u + lane;
    \\        if (d < dim) {
    \\            scales[i] = gamma ? __bfloat162float(gamma[head * dim + d]) : 1.0f;
    \\            x[i] = __bfloat162float(input[base + d]) * scales[i];
    \\            dy[i] = upstream[base + d] * tau;
    \\            square = __fmaf_rn(x[i], x[i], square);
    \\            cross = __fmaf_rn(x[i], dy[i], cross);
    \\        }
    \\    }
    \\    square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
    \\    cross = __shfl_sync(0xffffffffu, antfly_row_warp_sum(cross), 0);
    \\    float factor = 1.0f, radial = 0.0f;
    \\    if (clip > 0) {
    \\        const float norm = sqrtf(square);
    \\        const float denom = norm + eps;
    \\        if (denom > clip) {
    \\            factor = clip / denom;
    \\            if (norm > 0) radial = cross / (norm * denom);
    \\        }
    \\    } else {
    \\        factor = rsqrtf(square / (float)dim + eps);
    \\        radial = cross * factor * factor / (float)dim;
    \\    }
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned d = i * 32u + lane;
    \\        if (d < dim) out[base + d] = (dy[i] - x[i] * radial) * factor * scales[i];
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_input_vec4_vjp_bf16_f32(
    \\    float* out, const __nv_bfloat16* input, const __nv_bfloat16* gamma, const float* upstream,
    \\    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    \\    float clip, float eps, float log_alpha
    \\) {
    \\    const unsigned row = blockIdx.x, head = row % heads, lane = threadIdx.x;
    \\    const size_t base = (size_t)row * dim;
    \\    const float tau = antfly_head_norm_tau(position + row / heads + 1, log_floor, log_alpha);
    \\    float x[4] = {}, dy[4] = {}, scales[4] = {};
    \\    float square = 0.0f, cross = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned d = dim == 128 ? 4 * lane + i : i * 32 + lane;
    \\        if (d < dim) {
    \\            scales[i] = gamma ? __bfloat162float(gamma[head * dim + d]) : 1.0f;
    \\            x[i] = __bfloat162float(input[base + d]) * scales[i];
    \\            dy[i] = upstream[base + d] * tau;
    \\            square += x[i] * x[i];
    \\            cross += x[i] * dy[i];
    \\        }
    \\    }
    \\    square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
    \\    cross = __shfl_sync(0xffffffffu, antfly_row_warp_sum(cross), 0);
    \\    const float norm = sqrtf(square), reciprocal = 1.0f / (norm + eps);
    \\    const float gain = clip > 0.0f ? fminf(clip * reciprocal, 1.0f) : rsqrtf(square * (1.0f / dim) + eps);
    \\    // The published clamp has zero slope at its upper bound, including
    \\    // ratios that round to exactly one before the comparison.
    \\    const float radial = clip > 0.0f
    \\        ? -(clip * reciprocal < 1.0f ? cross * clip : 0.0f) * (reciprocal * reciprocal)
    \\        : ((-0.5f * cross) * ((gain * gain) * gain)) * (1.0f / dim);
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const unsigned d = dim == 128 ? 4 * lane + i : i * 32 + lane;
    \\        if (d < dim) {
    \\            const float direction = clip > 0.0f ? (norm == 0.0f ? 0.0f : x[i] / norm) : 2.0f * x[i];
    \\            out[base + d] = (dy[i] * gain + direction * radial) * scales[i];
    \\        }
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_bf16_training(
    \\    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    \\    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    \\    float clip, float eps, float log_alpha
    \\) {
    \\    normalize_heads<true>(output, input, gamma, heads, dim, position, log_floor, clip, eps, log_alpha, blockIdx.x);
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_pair_bf16_training(
    \\    const __grid_constant__ NormPair pair, uint32_t heads, uint32_t position,
    \\    uint32_t log_floor, float eps, float log_alpha
    \\) {
    \\    const NormPlane& plane = pair.planes[blockIdx.y];
    \\    normalize_heads<true>(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
    \\                    plane.clip, eps, log_alpha, blockIdx.x);
    \\}
    \\
    \\extern "C" __global__ void antfly_head_scaled_norm_pair_warp4_bf16_training(const __grid_constant__ NormPair pair, unsigned heads, unsigned position,
    \\                                         unsigned log_floor, float eps, float log_alpha, unsigned items) {
    \\    const unsigned item = blockIdx.x * 4 + threadIdx.x / 32;
    \\    if (item >= items) return;
    \\    const auto& plane = pair.planes[blockIdx.y];
    \\    normalize_heads<true>(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
    \\                    plane.clip, eps, log_alpha, item);
    \\}
    \\
;

/// Host reference of the forward lane-strided order: bit-exact with the
/// kernels on round-to-nearest hardware with correctly rounded `sqrt`
/// (Metal's `rsqrt` and `log` are approximate, so tests compare it within
/// one BF16 ulp).
pub fn reference(input: []const f32, gamma: ?[]const f32, output: []f32, heads: u32, dim: u32, position: u32, log_floor: u32, log_alpha: f32, clip: f32, eps: f32) void {
    const row_heads = input.len / dim;
    for (0..row_heads) |row_head| {
        const base = row_head * dim;
        const head = row_head % heads;
        var values: [128]f32 = @splat(0);
        var partial: [32]f32 = @splat(0);
        for (0..4) |i| for (0..32) |lane| {
            const d = i * 32 + lane;
            if (d >= dim) continue;
            const value = input[base + d];
            values[d] = if (gamma) |g| value * g[head * dim + d] else value;
            partial[lane] = @mulAdd(f32, values[d], values[d], partial[lane]);
        };
        var stride: usize = 16;
        while (stride != 0) : (stride >>= 1) for (0..stride) |lane| {
            partial[lane] += partial[lane + stride];
        };
        const square = partial[0];
        const factor = if (clip > 0) @min(1.0, clip / (@sqrt(square) + eps)) else 1.0 / @sqrt(square / @as(f32, @floatFromInt(dim)) + eps);
        const absolute = position + @as(u32, @intCast(row_head / heads)) + 1;
        const tau: f32 = if (log_floor != 0 and absolute > log_floor)
            1.0 + log_alpha * @log(@as(f32, @floatFromInt(absolute)) / @as(f32, @floatFromInt(log_floor)))
        else
            1.0;
        for (0..dim) |d| {
            const rounded = bf16Round(values[d] * factor);
            output[base + d] = if (tau == 1.0) rounded else bf16Round(rounded * tau);
        }
    }
}

fn bf16Round(x: f32) f32 {
    const bits: u32 = @bitCast(x);
    if (std.math.isNan(x)) return x;
    const rounded = bits +% (0x7fff + ((bits >> 16) & 1));
    return @bitCast(rounded & 0xffff_0000);
}

test "head norm dialects share one schedule" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const text = comptime fragments(lang);
        try std.testing.expect(std.mem.indexOf(u8, text, "$") == null);
        try std.testing.expect(std.mem.indexOf(u8, text, "antfly_head_norm_factor") != null);
    }
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_head_norm_bf16_simd32") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "$") == null);
}

test "head norm reference clips and scales by position" {
    var input: [256]f32 = undefined;
    for (&input, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 17)) - 8)) * 0.25;
    var out: [256]f32 = undefined;
    reference(&input, null, &out, 2, 128, 0, 0, 0, 0, 1e-6);
    var square: f32 = 0;
    for (out[0..128]) |v| square += v * v;
    try std.testing.expectApproxEqAbs(@as(f32, 128), square, 1.5);
    reference(&input, null, &out, 2, 128, 0, 0, 0, 1.0, 1e-6);
    square = 0;
    for (out[0..128]) |v| square += v * v;
    try std.testing.expect(square <= 1.01);
    var scaled: [256]f32 = undefined;
    reference(&input, null, &scaled, 1, 128, 7, 4, 0.5, 0, 1e-6);
    try std.testing.expect(@abs(scaled[0]) > @abs(out[0]));
}

test "published head sums reduce in the factor trees' order" {
    // Squaring is the only difference inside either tree.
    try std.testing.expect(std.mem.indexOf(u8, metal_published_orders, "sum += v * v;") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_published_sums, "sum += v;") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_published_sums, " * v") == null);
    inline for (.{ metal_published_orders, metal_published_sums }) |text| {
        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, text, "#pragma clang fp reassociate(off)"));
        try std.testing.expect(std.mem.indexOf(u8, text, "for (uint stride = 4; stride; stride >>= 1u)") != null);
        try std.testing.expect(std.mem.indexOf(u8, text, "for (uint stride = 1; stride < 16u; stride *= 2u)") != null);
        try std.testing.expect(std.mem.indexOf(u8, text, "{{") == null);
    }
    try std.testing.expect(std.mem.endsWith(u8, metal_published_sums, "    return simd_broadcast(sum, 0);\n}\n"));
}
