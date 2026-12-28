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

//! Residual stream kernels over BF16 rows, for Metal and CUDA:
//!
//! - depth mix: a softmax-weighted sum of up to eight residual sources
//!   (the scores are each source's RMS-normalized row dotted with a query),
//!   optionally plus an addend and followed by an RMS norm;
//! - three-way sum: `(previous + a) + b`, `previous` optional or in place;
//! - gated residual: a rank-limited gated blend of two banks.
//!
//! Every row reduction in a 128-thread workgroup is `antfly_block_sum4`: a
//! shuffle-down warp sum, lane 0 of each of the four warps to workgroup
//! memory, then the same warp sum over the four partials, read by every
//! thread. The hidden-2304 reductions of the published reference (segment
//! sums, eight-chain rows, four-adjacent query dots) are declared orders,
//! kept with contraction and reassociation off where the reference fixes
//! them.

const std = @import("std");
const head_norm = @import("head_norm.zig");

pub const Lang = head_norm.Lang;

/// The four-warp workgroup sum.
pub fn fragments(comptime lang: Lang) []const u8 {
    const words = if (lang == .metal) .{
        "inline float antfly_block_warp_sum(float value) {\n    for (uint step = 16; step; step >>= 1) value += simd_shuffle_down(value, step);\n    return value;\n}\n\n",
        "threadgroup float *",
        "threadgroup_barrier(mem_flags::mem_threadgroup);",
        "antfly_block_warp_sum(value)",
        "simd_broadcast(antfly_block_warp_sum(value), 0)",
    } else .{
        "",
        "float *",
        "__syncthreads();",
        "antfly_row_warp_sum(value)",
        "__shfl_sync(0xffffffffu, antfly_row_warp_sum(value), 0)",
    };
    return words[0] ++ head_norm.dialect(lang, "$QUAL float antfly_block_sum4(float value, unsigned tid, " ++ words[1] ++ "partial) {\n" ++
        "    const unsigned lane = tid % 32u;\n" ++
        "    value = " ++ words[3] ++ ";\n" ++
        "    if (lane == 0u) partial[tid / 32u] = value;\n" ++
        "    " ++ words[2] ++ "\n" ++
        "    value = lane < 4u ? partial[lane] : 0.0f;\n" ++
        "    value = " ++ words[4] ++ ";\n" ++
        "    " ++ words[2] ++ "\n" ++
        "    return value;\n" ++
        "}\n");
}

/// The Metal three-way sum family (`residual.sum_bf16`).
pub const metal_sum_source =
    \\// native-program:entry antfly_residual_sum3_bf16_pointwise
    \\struct ResidualSumBf16Params { uint values, previous; };
    \\
    \\kernel void antfly_residual_sum3_bf16_pointwise(
    \\    device const bfloat *attention [[buffer(0)]],
    \\    device const bfloat *expert [[buffer(1)]],
    \\    device const bfloat *previous [[buffer(2)]],
    \\    device bfloat *output [[buffer(3)]],
    \\    constant ResidualSumBf16Params &p [[buffer(4)]],
    \\    uint index [[thread_position_in_grid]]
    \\) {
    \\    #pragma clang fp reassociate(off)
    \\    if (index >= p.values) return;
    \\    const float old = p.previous == 2u ? float(output[index])
    \\        : p.previous == 1u ? float(previous[index]) : 0.0f;
    \\    output[index] = bfloat((old + float(attention[index])) + float(expert[index]));
    \\}
    \\
;

/// The Metal depth mix family (`residual.mix_bf16`).
pub const metal_mix_source =
    \\// native-program:entry antfly_residual_mix_bf16
    \\struct ResidualMixBf16Params {
    \\    uint rows, width, sources, add_last, normalize, block_stride_rows, block_indices, ordered_reductions;
    \\    float epsilon, norm_epsilon;
    \\    uint query_count;
    \\};
    \\
++ fragments(.metal) ++ "\n" ++
    \\inline float antfly_residual_mix_reduce(float value, uint tid, threadgroup float *partial) {
    \\    return antfly_block_sum4(value, tid, partial);
    \\}
    \\
    \\// At hidden width 2304 the eager reference splits a mean-square reduction
    \\// over short contiguous segments, then reduces the segment sums by lane.
    \\template<bool square>
    \\inline float antfly_row_term(float value) { return square ? value * value : value; }
    \\
    \\template<bool square, typename Input>
    \\inline float antfly_residual_row_sum_2304(Input values,
    \\    uint rows, uint tid, threadgroup float *partials) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    const uint lane = tid % 32u;
    \\    // A single output reduces eight adjacent elements per worker. Nine
    \\    // SIMD groups cover the row before the final reduction of their sums.
    \\    if (rows == 1u) {
    \\        for (uint group = tid / 32u; group < 9u; group += 4u) {
    \\            const uint start = (group * 32u + lane) * 8u;
    \\            float sum = 0.0f;
    \\            for (uint j = 0; j < 8u; ++j) {
    \\                const float x = values[start + j];
    \\                sum += antfly_row_term<square>(x);
    \\            }
    \\            sum = simd_sum(sum);
    \\            if (!lane) partials[group] = sum;
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const float result = simd_sum(lane < 9u ? partials[lane] : 0.0f);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        return result;
    \\    }
    \\    // With at least 64 eight-row groups the whole reduction stays within
    \\    // one SIMD group per row. Each lane has eight independent accumulators.
    \\    if ((rows + 7u) / 8u >= 64u) {
    \\        float chains[8] = {};
    \\        for (uint i = lane * 8u; i < 2304u; i += 256u)
    \\            for (uint j = 0; j < 8u; ++j)
    \\                chains[j] += antfly_row_term<square>(float(values[i + j]));
    \\        float sum = chains[0];
    \\        for (uint j = 1; j < 8u; ++j) sum += chains[j];
    \\        for (uint stride = 1; stride < 32u; stride *= 2u)
    \\            sum += simd_shuffle_down(sum, stride);
    \\        return simd_broadcast(sum, 0);
    \\    }
    \\    const uint requested = clamp((8192u + rows - 1u) / rows, 2u, 36u);
    \\    const uint segment_width = (2304u + requested - 1u) / requested;
    \\    const uint segments = (2304u + segment_width - 1u) / segment_width;
    \\    for (uint segment = tid / 32u; segment < segments; segment += 4u) {
    \\        const uint end = min((segment + 1u) * segment_width, 2304u);
    \\        float chains[4] = {};
    \\        uint i = segment * segment_width + lane;
    \\        for (; i + 96u < end; i += 128u)
    \\            for (uint j = 0; j < 4u; ++j)
    \\                chains[j] += antfly_row_term<square>(float(values[i + j * 32u]));
    \\        for (; i < end; i += 32u) chains[0] += antfly_row_term<square>(float(values[i]));
    \\        float sum = (chains[0] + chains[1]) + (chains[2] + chains[3]);
    \\        for (uint stride = 16u; stride; stride >>= 1u)
    \\            sum += simd_shuffle_down(sum, stride);
    \\        if (!lane) partials[segment] = sum;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float sum = lane < segments ? partials[lane] : 0.0f;
    \\    if (lane + 32u < segments) sum += partials[lane + 32u];
    \\    for (uint stride = 1u; stride < 32u; stride *= 2u)
    \\        sum += simd_shuffle_down(sum, stride);
    \\    sum = simd_broadcast(sum, 0);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    return sum;
    \\}
    \\inline float antfly_residual_mean_square_2304(threadgroup const float *values,
    \\    uint rows, uint tid, threadgroup float *partials) {
    \\    return precise::divide(antfly_residual_row_sum_2304<true>(values, rows, tid, partials), 2304.0f);
    \\}
    \\// Each lane accumulates four adjacent normalized values with FMA before the
    \\// adjacent-pair tree. Scaling the query before the dot changes FP32 results.
    \\inline float antfly_residual_query_2304(threadgroup const float *values,
    \\    device const float *query, float inverse, uint tid) {
    \\    #pragma clang fp reassociate(off)
    \\    const uint lane = tid % 32u;
    \\    float total = 0.0f;
    \\    for (uint k = lane * 4u; k < 2304u; k += 128u) {
    \\        float group = 0.0f;
    \\        for (uint j = 0; j < 4u; ++j)
    \\            group = fma(values[k + j] * inverse, query[k + j], group);
    \\        total += group;
    \\    }
    \\    for (uint stride = 1; stride < 32; stride *= 2u)
    \\        total += simd_shuffle_down(total, stride);
    \\    return simd_broadcast(total, 0) * (1.0f / 48.0f);
    \\}
    \\// Combine an online softmax maximum and its sum of exponentials. Rescale
    \\// the lower maximum's sum before adding it, with separate FP32 rounding.
    \\inline float2 antfly_residual_softmax_join(float2 a, float2 b) {
    \\    #pragma clang fp contract(off)
    \\    if (a.y == 0.0f) return b;
    \\    if (b.y == 0.0f) return a;
    \\    const float2 high = a.x >= b.x ? a : b;
    \\    const float2 low = a.x >= b.x ? b : a;
    \\    return float2(high.x, high.y + low.y * precise::exp(low.x - high.x));
    \\}
    \\inline void antfly_residual_ordered_2304(device const bfloat *blocks, device const bfloat *last,
    \\    device const bfloat *add, device const float *query, device const bfloat *gamma,
    \\    device uchar *output, constant ResidualMixBf16Params &p, uint tid,
    \\    threadgroup float *values, threadgroup float *partials) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    float inv[8], logits[8], weight[8] = {};
    \\    const device bfloat *inputs[8];
    \\    float2 normalizers[4] = {};
    \\    for (uint source = 0; source < p.sources; ++source) {
    \\        const bool final = source + 1u == p.sources;
    \\        inputs[source] = final ? last : blocks + ulong((p.block_indices >> (4u * source)) & 15u) * p.block_stride_rows * p.width;
    \\        for (uint i = tid; i < 2304u; i += 128u)
    \\            values[i] = float(inputs[source][i]) + (final && p.add_last ? float(add[i]) : 0.0f);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        inv[source] = precise::divide(1.0f, precise::sqrt(antfly_residual_mean_square_2304(values, p.rows * p.sources, tid, partials) + p.epsilon));
    \\        logits[source] = antfly_residual_query_2304(values, query, inv[source], tid);
    \\        normalizers[source % 4u] = antfly_residual_softmax_join(normalizers[source % 4u], float2(logits[source], 1.0f));
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    const float2 norm = antfly_residual_softmax_join(
    \\        antfly_residual_softmax_join(normalizers[0], normalizers[2]),
    \\        antfly_residual_softmax_join(normalizers[1], normalizers[3]));
    \\    const float reciprocal = precise::divide(1.0f, norm.y);
    \\    for (uint source = 0; source < p.sources; ++source)
    \\        weight[source] = precise::exp(logits[source] - norm.x) * reciprocal;
    \\    for (uint i = tid; i < 2304u; i += 128u) {
    \\        float sums[4] = {};
    \\        for (uint source = 0; source < p.sources; ++source) {
    \\            const bool final = source + 1u == p.sources;
    \\            const float x = float(inputs[source][i]) + (final && p.add_last ? float(add[i]) : 0.0f);
    \\            sums[source % 4u] = fma(x * inv[source], weight[source], sums[source % 4u]);
    \\        }
    \\        const float mixed = (sums[0] + sums[2]) + (sums[1] + sums[3]);
    \\        if (p.normalize) values[i] = mixed;
    \\        else reinterpret_cast<device float *>(output)[i] = mixed;
    \\    }
    \\    if (!p.normalize) return;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const float inverse = precise::divide(1.0f, precise::sqrt(antfly_residual_mean_square_2304(values, p.rows, tid, partials) + p.norm_epsilon));
    \\    for (uint i = tid; i < 2304u; i += 128u)
    \\        reinterpret_cast<device bfloat *>(output)[i] = bfloat((values[i] * inverse) * float(gamma[i]));
    \\}
    \\
    \\kernel void antfly_residual_mix_bf16(
    \\    device const bfloat *blocks [[buffer(0)]],
    \\    device const bfloat *last [[buffer(1)]],
    \\    device const bfloat *add [[buffer(2)]],
    \\    device const float *query [[buffer(3)]],
    \\    device const bfloat *gamma [[buffer(4)]],
    \\    device uchar *output [[buffer(5)]],
    \\    constant ResidualMixBf16Params &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    threadgroup float partial[4], scores[8], weights[8], mixed[4096], source_partials[64];
    \\    const uint row = group.x;
    \\    query += ulong(group.y) * p.width;
    \\    output += ulong(group.y) * p.rows * p.width * (p.normalize ? 2u : 4u);
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float segment_sums[36];
    \\    if (p.ordered_reductions && p.width == 2304u && p.rows <= 128u) {
    \\        antfly_residual_ordered_2304(blocks + base, last + base, p.add_last ? add + base : last + base,
    \\            query, gamma, output + base * (p.normalize ? 2u : 4u), p, tid, mixed, segment_sums);
    \\        return;
    \\    }
    \\    const float scale = rsqrt(float(p.width));
    \\    // Every source's dot and square accumulate per thread before any
    \\    // reduction, and the warp partials of all sources share one barrier.
    \\    // Each value keeps `antfly_block_sum4`'s order, so the bits match a
    \\    // reduction per source.
    \\    float dots[8], squares[8];
    \\    for (uint source = 0; source < p.sources; ++source) {
    \\        const bool final = source + 1u == p.sources;
    \\        const device bfloat *buf = final ? last + base : blocks + ulong((p.block_indices >> (4u * source)) & 15u) * p.block_stride_rows * p.width + base;
    \\        float dot = 0.0f, square = 0.0f;
    \\        for (uint column = tid; column < p.width; column += 128u) {
    \\            const float x = float(buf[column]) + (final && p.add_last ? float(add[base + column]) : 0.0f);
    \\            dot = fma(x, query[column] * scale, dot);
    \\            square = fma(x, x, square);
    \\        }
    \\        dots[source] = dot;
    \\        squares[source] = square;
    \\    }
    \\    const uint lane = tid % 32u;
    \\    for (uint source = 0; source < p.sources; ++source) {
    \\        const float dot = antfly_block_warp_sum(dots[source]);
    \\        const float square = antfly_block_warp_sum(squares[source]);
    \\        if (lane == 0u) {
    \\            source_partials[source * 8u + tid / 32u] = dot;
    \\            source_partials[source * 8u + 4u + tid / 32u] = square;
    \\        }
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid < 32u) {
    \\        for (uint source = 0; source < p.sources; ++source) {
    \\            const float dot = simd_broadcast(antfly_block_warp_sum(lane < 4u ? source_partials[source * 8u + lane] : 0.0f), 0);
    \\            const float square = simd_broadcast(antfly_block_warp_sum(lane < 4u ? source_partials[source * 8u + 4u + lane] : 0.0f), 0);
    \\            const float inv = rsqrt(square / float(p.width) + p.epsilon);
    \\            if (tid == 0u) {
    \\                scores[source] = dot * inv;
    \\                weights[source] = inv;
    \\            }
    \\        }
    \\    }
    \\    if (tid == 0u) {
    \\        float maximum = -INFINITY;
    \\        for (uint i = 0; i < p.sources; ++i) maximum = max(maximum, scores[i]);
    \\        float denom = 0.0f;
    \\        for (uint i = 0; i < p.sources; ++i) {
    \\            scores[i] = exp(scores[i] - maximum);
    \\            denom += scores[i];
    \\        }
    \\        for (uint i = 0; i < p.sources; ++i) weights[i] *= scores[i] / denom;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float square = 0.0f;
    \\    for (uint column = tid; column < p.width; column += 128u) {
    \\        float result = 0.0f;
    \\        for (uint source = 0; source < p.sources; ++source) {
    \\            const bool final = source + 1u == p.sources;
    \\            const ulong index = base + column;
    \\            const float x = final ? float(last[index]) + (p.add_last ? float(add[index]) : 0.0f)
    \\                                  : float(blocks[ulong((p.block_indices >> (4u * source)) & 15u) * p.block_stride_rows * p.width + index]);
    \\            result = fma(x, weights[source], result);
    \\        }
    \\        if (p.normalize) {
    \\            mixed[column] = result;
    \\            square = fma(result, result, square);
    \\        } else {
    \\            reinterpret_cast<device float *>(output)[base + column] = result;
    \\        }
    \\    }
    \\    if (!p.normalize) return;
    \\    const float norm = rsqrt(antfly_residual_mix_reduce(square, tid, partial) / float(p.width) + p.norm_epsilon);
    \\    for (uint column = tid; column < p.width; column += 128u)
    \\        reinterpret_cast<device bfloat *>(output)[base + column] = bfloat((mixed[column] * norm) * float(gamma[column]));
    \\}
    \\
;

/// The Metal gated residual family (`residual.gated_bf16`), after the mix
/// family in the same library.
pub const metal_gated_source =
    \\// native-program:entry antfly_normalize_pair_f32_to_bf16
    \\struct GatedResidualParams { uint width; float epsilon; uint rows, ordered; };
    \\
    \\kernel void antfly_normalize_pair_f32_to_bf16(
    \\    device const float *destination [[buffer(0)]],
    \\    device const float *message [[buffer(1)]],
    \\    device bfloat *pair [[buffer(2)]],
    \\    constant GatedResidualParams &p [[buffer(3)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float row_values[2304], segments[36];
    \\    if (p.ordered && p.width == 2304u && p.rows <= 128u) {
    \\        for (uint source = 0; source < 2; ++source) {
    \\            device const float *input = source == 0u ? destination : message;
    \\            for (uint i = tid; i < 2304u; i += 128u) row_values[i] = input[base + i];
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\            const float mean = antfly_residual_mean_square_2304(row_values, p.rows, tid, segments);
    \\            const float inv = precise::divide(1.0f, precise::sqrt(mean + p.epsilon));
    \\            for (uint i = tid; i < 2304u; i += 128u)
    \\                pair[2u * base + source * 2304u + i] = bfloat(row_values[i] * inv);
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        }
    \\        return;
    \\    }
    \\    threadgroup float partial[4];
    \\    float d = 0.0f, m = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        d = fma(destination[base + i], destination[base + i], d);
    \\        m = fma(message[base + i], message[base + i], m);
    \\    }
    \\    const float dn = rsqrt(antfly_residual_mix_reduce(d, tid, partial) / float(p.width) + p.epsilon);
    \\    const float mn = rsqrt(antfly_residual_mix_reduce(m, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        pair[2u * base + i] = bfloat(destination[base + i] * dn);
    \\        pair[2u * base + p.width + i] = bfloat(message[base + i] * mn);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_gated_residual_rms_f32_to_bf16
    \\inline float antfly_gated_residual(float destination, float message, float gain, float forget) {
    \\    return (1.0f - precise::tanh(forget)) * destination + precise::tanh(gain) * message;
    \\}
    \\
    \\kernel void antfly_gated_residual_rms_f32_to_bf16(
    \\    device const float *destination [[buffer(0)]],
    \\    device const float *message [[buffer(1)]],
    \\    device const float *gates [[buffer(2)]],
    \\    device const bfloat *gamma [[buffer(3)]],
    \\    device bfloat *output [[buffer(4)]],
    \\    constant GatedResidualParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float row_values[2304], segments[36];
    \\    if (p.ordered && p.width == 2304u && p.rows <= 128u) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        for (uint i = tid; i < 2304u; i += 128u) {
    \\            const float gain = precise::tanh(gates[2u * base + i]);
    \\            const float keep = 1.0f - precise::tanh(gates[2u * base + 2304u + i]);
    \\            row_values[i] = keep * destination[base + i] + gain * message[base + i];
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const float mean = antfly_residual_mean_square_2304(row_values, p.rows, tid, segments);
    \\        const float inv = precise::divide(1.0f, precise::sqrt(mean + p.epsilon));
    \\        for (uint i = tid; i < 2304u; i += 128u)
    \\            output[base + i] = bfloat((row_values[i] * inv) * float(gamma[i]));
    \\        return;
    \\    }
    \\    threadgroup float partial[4];
    \\    float square = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float value = antfly_gated_residual(destination[base + i], message[base + i],
    \\            gates[2u * base + i], gates[2u * base + p.width + i]);
    \\        if (p.width == 2304u) row_values[i] = value;
    \\        square = fma(value, value, square);
    \\    }
    \\    const float norm = rsqrt(antfly_residual_mix_reduce(square, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float value = p.width == 2304u ? row_values[i] : antfly_gated_residual(destination[base + i], message[base + i],
    \\            gates[2u * base + i], gates[2u * base + p.width + i]);
    \\        output[base + i] = bfloat((value * norm) * float(gamma[i]));
    \\    }
    \\}
    \\
;

/// The CUDA program (`ops/cuda/prototypes/residual_block_mix_bf16.cu`).
pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include <math.h>
    \\#include "../kernels/row_program.cuh"
    \\
++ fragments(.cuda) ++ "\n" ++
    \\namespace antfly_residual_block_mix_bf16 {
    \\__device__ float block_sum(float x, float* shared) {
    \\    return antfly_block_sum4(x, threadIdx.x, shared);
    \\}
    \\
    \\__device__ float tanh_approx(float x) {
    \\    float y;
    \\    asm("tanh.approx.f32 %0, %1;" : "=f"(y) : "f"(x));
    \\    return y;
    \\}
    \\} // namespace antfly_residual_block_mix_bf16
    \\
    \\using namespace antfly_residual_block_mix_bf16;
    \\
    \\namespace antfly_residual_block_mix_bf16 {
    \\__device__ void residual_weights(
    \\    const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, unsigned rows, unsigned row, unsigned width, unsigned source_count, float eps,
    \\    float* reduce, float* logits, float* normalized_weights,
    \\    float* source_inverse = nullptr, float* source_query_dot = nullptr
    \\) {
    \\    const unsigned tid = threadIdx.x;
    \\    const float query_scale = rsqrtf((float)width);
    \\    // Every source's dot and square accumulate per thread before any
    \\    // reduction, and the warp partials of all sources share one barrier.
    \\    // Each value keeps `antfly_block_sum4`'s order, so the bits match a
    \\    // reduction per source.
    \\    __shared__ float source_partials[64];
    \\    float dots[8], squares[8];
    \\    for (unsigned source = 0; source < source_count; ++source) {
    \\        const bool is_last = source + 1 == source_count;
    \\        const __nv_bfloat16* base = is_last ? last + (size_t)row * width : blocks + ((size_t)source * rows + row) * width;
    \\        const bool has_add = add_last && is_last;
    \\        float dot = 0.0f, square = 0.0f;
    \\        for (unsigned i = tid; i < width; i += 128u) {
    \\            const float term = __bfloat162float(base[i]) + (has_add ? __bfloat162float(add_last[(size_t)row * width + i]) : 0.0f);
    \\            dot = __fmaf_rn(term, query[i] * query_scale, dot);
    \\            square = __fmaf_rn(term, term, square);
    \\        }
    \\        dots[source] = dot;
    \\        squares[source] = square;
    \\    }
    \\    const unsigned lane = tid % 32u;
    \\    for (unsigned source = 0; source < source_count; ++source) {
    \\        const float dot = antfly_row_warp_sum(dots[source]);
    \\        const float square = antfly_row_warp_sum(squares[source]);
    \\        if (lane == 0u) {
    \\            source_partials[source * 8u + tid / 32u] = dot;
    \\            source_partials[source * 8u + 4u + tid / 32u] = square;
    \\        }
    \\    }
    \\    __syncthreads();
    \\    if (tid < 32u) {
    \\        for (unsigned source = 0; source < source_count; ++source) {
    \\            const float dot = __shfl_sync(0xffffffffu, antfly_row_warp_sum(lane < 4u ? source_partials[source * 8u + lane] : 0.0f), 0);
    \\            const float square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(lane < 4u ? source_partials[source * 8u + 4u + lane] : 0.0f), 0);
    \\            const float inverse = rsqrtf(square / width + eps);
    \\            if (tid == 0u) {
    \\                logits[source] = dot * inverse;
    \\                normalized_weights[source] = inverse;
    \\                if (source_inverse) source_inverse[source] = inverse;
    \\                if (source_query_dot) source_query_dot[source] = dot;
    \\            }
    \\        }
    \\    }
    \\    if (tid == 0u) {
    \\        float max_logit = -INFINITY;
    \\        for (unsigned source = 0; source < source_count; ++source)
    \\            max_logit = fmaxf(max_logit, logits[source]);
    \\        float denominator = 0.0f;
    \\        for (unsigned source = 0; source < source_count; ++source) {
    \\            logits[source] = expf(logits[source] - max_logit);
    \\            denominator += logits[source];
    \\        }
    \\        for (unsigned source = 0; source < source_count; ++source)
    \\            normalized_weights[source] *= logits[source] / denominator;
    \\    }
    \\    __syncthreads();
    \\}
    \\
    \\__device__ float residual_value(
    \\    const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    unsigned rows, unsigned row, unsigned width, unsigned sources, unsigned column, const float* weights
    \\) {
    \\    float value = 0;
    \\    for (unsigned i = 0; i < sources; ++i) {
    \\        const bool final = i + 1 == sources;
    \\        const __nv_bfloat16* base = final ? last + (size_t)row * width : blocks + ((size_t)i * rows + row) * width;
    \\        const float update = final && add_last ? __bfloat162float(add_last[(size_t)row * width + column]) : 0.0f;
    \\        value = __fmaf_rn(__bfloat162float(base[column]) + update, weights[i], value);
    \\    }
    \\    return value;
    \\}
    \\} // namespace antfly_residual_block_mix_bf16
    \\
    \\extern "C" __global__ void antfly_mix_normalized_residual_blocks_bf16_f32(
    \\    float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, uint32_t rows, uint32_t width, uint32_t source_count, float eps
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    __shared__ float reduce[4], logits[8], weights[8];
    \\    residual_weights(blocks, last, add_last, query, rows, row, width, source_count, eps, reduce, logits, weights);
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u)
    \\        output[(size_t)row * width + i] = residual_value(blocks, last, add_last, rows, row, width, source_count, i, weights);
    \\}
    \\
    \\extern "C" __global__ void antfly_mix_residual_blocks_rms_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, const __nv_bfloat16* gamma, uint32_t rows, uint32_t width, uint32_t sources,
    \\    float epsilon, float norm_epsilon
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    __shared__ float reduce[4], logits[8], weights[8], mixed[4096];
    \\    residual_weights(blocks, last, add_last, query, rows, row, width, sources, epsilon, reduce, logits, weights);
    \\    float square = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u) {
    \\        const float value = residual_value(blocks, last, add_last, rows, row, width, sources, i, weights);
    \\        mixed[i] = value;
    \\        square = __fmaf_rn(value, value, square);
    \\    }
    \\    const float norm = rsqrtf(block_sum(square, reduce) / width + norm_epsilon);
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u)
    \\        out[(size_t)row * width + i] = __float2bfloat16_rn((mixed[i] * norm) * __bfloat162float(gamma[i]));
    \\}
    \\
    \\namespace antfly_residual_block_mix_bf16 {
    \\template<class T> struct SharedRows { const T* values[3]; };
    \\static_assert(sizeof(SharedRows<float>) == 24, "row pointer group ABI");
    \\
    \\__device__ void mix_normalize_pair(
    \\    __nv_bfloat16* pair, float* message, const float* dest,
    \\    const __nv_bfloat16* first, const __nv_bfloat16* second, const float* query,
    \\    uint32_t rows, uint32_t row, uint32_t width, float eps
    \\) {
    \\    const size_t base = (size_t)row * width;
    \\    __shared__ float reduce[4], logits[2], weights[2];
    \\    residual_weights(first, second, nullptr, query, rows, row, width, 2, eps, reduce, logits, weights);
    \\    float dest_square = 0, msg_square = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u) {
    \\        const float value = residual_value(first, second, nullptr, rows, row, width, 2, i, weights);
    \\        message[base + i] = value;
    \\        dest_square = __fmaf_rn(dest[base + i], dest[base + i], dest_square);
    \\        msg_square = __fmaf_rn(value, value, msg_square);
    \\    }
    \\    const float dest_norm = rsqrtf(block_sum(dest_square, reduce) / width + eps);
    \\    const float msg_norm = rsqrtf(block_sum(msg_square, reduce) / width + eps);
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u) {
    \\        pair[base * 2 + i] = __float2bfloat16_rn(dest[base + i] * dest_norm);
    \\        pair[base * 2 + width + i] = __float2bfloat16_rn(message[base + i] * msg_norm);
    \\    }
    \\}
    \\
    \\__device__ __forceinline__ float blend_value(float input, float message, float gain, float forget) {
    \\    return (1.0f - tanh_approx(forget)) * input + tanh_approx(gain) * message;
    \\}
    \\
    \\__device__ void blend_rms(
    \\    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    \\    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
    \\) {
    \\    const unsigned tid = threadIdx.x;
    \\    __shared__ float reduce[4];
    \\    float square = 0.0f;
    \\    for (unsigned i = tid; i < width; i += 128u) {
    \\        const float x = blend_value(input[i], message[i], gain[i], forget[i]);
    \\        square = __fmaf_rn(x, x, square);
    \\    }
    \\    const float norm = rsqrtf(block_sum(square, reduce) / width + eps);
    \\    for (unsigned i = tid; i < width; i += 128u) {
    \\        const float x = blend_value(input[i], message[i], gain[i], forget[i]);
    \\        output[i] = __float2bfloat16_rn((x * norm) * __bfloat162float(gamma[i]));
    \\    }
    \\}
    \\__device__ void blend_rms_cached(
    \\    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    \\    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
    \\) {
    \\    const unsigned tid = threadIdx.x;
    \\    __shared__ float reduce[4];
    \\    float values[18];
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 18; ++j) {
    \\        const unsigned i = tid + j * 128u;
    \\        const float x = blend_value(input[i], message[i], gain[i], forget[i]);
    \\        values[j] = x;
    \\        square = __fmaf_rn(x, x, square);
    \\    }
    \\    const float norm = rsqrtf(block_sum(square, reduce) / width + eps);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 18; ++j) {
    \\        const unsigned i = tid + j * 128u;
    \\        const float x = values[j];
    \\        output[i] = __float2bfloat16_rn((x * norm) * __bfloat162float(gamma[i]));
    \\    }
    \\}
    \\
    \\} // namespace antfly_residual_block_mix_bf16
    \\
    \\extern "C" __global__ void antfly_mix_two_blocks_normalize_pair_bf16(
    \\    __nv_bfloat16* pair, float* message, const float* dest,
    \\    const __nv_bfloat16* first, const __nv_bfloat16* second, const float* query,
    \\    uint32_t rows, uint32_t width, float eps
    \\) {
    \\    mix_normalize_pair(pair, message, dest, first, second, query, rows, blockIdx.x, width, eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_mix_two_blocks_normalize_three_pairs_bf16(
    \\    __nv_bfloat16* pairs, float* messages, const float* dest, uint32_t dest_stride,
    \\    const __nv_bfloat16* first, const __nv_bfloat16* second, const __grid_constant__ SharedRows<float> queries,
    \\    uint32_t width, float eps
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const size_t base = (size_t)row * width;
    \\    mix_normalize_pair(pairs + base * 2, messages + base, dest + (size_t)row * dest_stride,
    \\                       first, second, queries.values[row], 1, 0, width, eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_rms_f32_bf16(
    \\    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    \\    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    blend_rms(output + base, input + base, message + base, gain + base, forget + base, gamma, width, eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_three_rms_f32_bf16(
    \\    __nv_bfloat16* output, const float* dest, uint32_t dest_stride, const float* messages,
    \\    const float* gains_and_forgets, const __grid_constant__ SharedRows<__nv_bfloat16> gammas, uint32_t width, float eps
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const size_t base = (size_t)row * width;
    \\    const float* gains = gains_and_forgets + base * 2;
    \\    blend_rms(output + base, dest + (size_t)row * dest_stride, messages + base,
    \\              gains, gains + width, gammas.values[row], width, eps);
    \\}
    \\
    \\namespace antfly_residual_block_mix_bf16 {
    \\__device__ __forceinline__ void rms_norm_row(
    \\    __nv_bfloat16* output, const void* source, const __nv_bfloat16* gamma,
    \\    uint32_t width, size_t base, uint32_t input_f32, float eps
    \\) {
    \\    const unsigned tid = threadIdx.x;
    \\    __shared__ float reduce[4];
    \\    float square = 0.0f;
    \\    for (unsigned i = tid; i < width; i += 128u) {
    \\        const float x = input_f32 ? ((const float*)source)[base + i] : __bfloat162float(((const __nv_bfloat16*)source)[base + i]);
    \\        square = __fmaf_rn(x, x, square);
    \\    }
    \\    const float norm = rsqrtf(block_sum(square, reduce) / width + eps);
    \\    for (unsigned i = tid; i < width; i += 128u) {
    \\        const float x = input_f32 ? ((const float*)source)[base + i] : __bfloat162float(((const __nv_bfloat16*)source)[base + i]);
    \\        output[i] = __float2bfloat16_rn((x * norm) * __bfloat162float(gamma[i]));
    \\    }
    \\}
    \\} // namespace antfly_residual_block_mix_bf16
    \\
    \\extern "C" __global__ void antfly_rms_norm_to_bf16(
    \\    __nv_bfloat16* output, const void* source, const __nv_bfloat16* gamma,
    \\    uint32_t width, uint32_t input_f32, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    rms_norm_row(output + base, source, gamma, width, base, input_f32, eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_gather_rows_rms_bf16(
    \\    __nv_bfloat16* output, const __nv_bfloat16* table, const uint32_t* ids,
    \\    const __nv_bfloat16* gamma, uint32_t width, uint32_t table_rows, float eps
    \\) {
    \\    const uint32_t id = ids[blockIdx.x];
    \\    auto* row = output + (size_t)blockIdx.x * width;
    \\    if (id >= table_rows) {
    \\        for (unsigned i = threadIdx.x; i < width; i += 128u) row[i] = __float2bfloat16_rn(0);
    \\        return;
    \\    }
    \\    rms_norm_row(row, table, gamma, width, (size_t)id * width, 0, eps);
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_sum3_bf16(
    \\    __nv_bfloat16* out, const __nv_bfloat16* prev, const __nv_bfloat16* a,
    \\    const __nv_bfloat16* b, uint32_t values
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < values) {
    \\        const float p = prev ? __bfloat162float(prev[i]) : 0.0f;
    \\        out[i] = __float2bfloat16_rn((p + __bfloat162float(a[i])) + __bfloat162float(b[i]));
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_softcap_logits_f32(float* logits, uint32_t count, float cap) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i < count) logits[i] = tanh_approx(logits[i] / cap) * cap;
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_rms_w2304_f32_bf16(
    \\    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    \\    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    blend_rms_cached(output + base, input + base, message + base, gain + base, forget + base, gamma, width, eps);
    \\}
    \\
    \\
    \\extern "C" __global__ void antfly_mix_residual_blocks_input_vjp_bf16_f32(
    \\    float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, const __nv_bfloat16* gamma, const float* upstream,
    \\    uint32_t rows, uint32_t width, uint32_t sources, float epsilon, float norm_epsilon
    \\) {
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned row = blockIdx.x;
    \\    const size_t row_offset = (size_t)row * width;
    \\    __shared__ float reduce[4], logits[8], weights[8], inverse[8], query_dot[8], mixed[4096];
    \\    residual_weights(blocks, last, add_last, query, rows, row, width, sources, epsilon,
    \\                     reduce, logits, weights, inverse, query_dot);
    \\    float square = 0, cross = 0;
    \\    for (unsigned i = tid; i < width; i += 128u) {
    \\        const float y = residual_value(blocks, last, add_last, rows, row, width, sources, i, weights);
    \\        mixed[i] = y;
    \\        if (gamma) {
    \\            const float weighted = upstream[row_offset + i] * __bfloat162float(gamma[i]);
    \\            square = __fmaf_rn(y, y, square);
    \\            cross = __fmaf_rn(y, weighted, cross);
    \\        }
    \\    }
    \\    const float scale = gamma ? rsqrtf(block_sum(square, reduce) / width + norm_epsilon) : 1.0f;
    \\    const float norm_center = gamma ? block_sum(cross, reduce) * scale * scale / width : 0.0f;
    \\    float center_acc = 0;
    \\    for (unsigned i = tid; i < width; i += 128u) {
    \\        const float g = gamma ? upstream[row_offset + i] * __bfloat162float(gamma[i])
    \\                              : upstream[row_offset + i];
    \\        const float y = mixed[i];
    \\        const float d = (g - y * norm_center) * scale;
    \\        mixed[i] = d;
    \\        center_acc = __fmaf_rn(d, y, center_acc);
    \\    }
    \\    const float center = block_sum(center_acc, reduce);
    \\    const float query_scale = rsqrtf((float)width);
    \\    for (unsigned source = 0; source < sources; ++source) {
    \\        const bool final = source + 1 == sources;
    \\        const __nv_bfloat16* x = final ? last + row_offset : blocks + ((size_t)source * rows + row) * width;
    \\        const __nv_bfloat16* add = final && add_last ? add_last + row_offset : nullptr;
    \\        float source_cross = 0;
    \\        for (unsigned i = tid; i < width; i += 128u) {
    \\            const float value = __bfloat162float(x[i]) + (add ? __bfloat162float(add[i]) : 0.0f);
    \\            source_cross = __fmaf_rn(value, mixed[i], source_cross);
    \\        }
    \\        source_cross = block_sum(source_cross, reduce);
    \\        const float inv = inverse[source];
    \\        const float logit_gradient = source_cross * inv - center;
    \\        const float radial = (source_cross + logit_gradient * query_dot[source]) * inv * inv / width;
    \\        float* dst = output + ((size_t)source * rows + row) * width;
    \\        for (unsigned i = tid; i < width; i += 128u) {
    \\            const float value = __bfloat162float(x[i]) + (add ? __bfloat162float(add[i]) : 0.0f);
    \\            dst[i] = weights[source] * (mixed[i] + logit_gradient * (query[i] * query_scale) - radial * value);
    \\        }
    \\    }
    \\}
    \\
    \\// The training schedule rounds normalized sources before the score and value products.
    \\namespace antfly_residual_block_mix_bf16 {
    \\template<class Read>
    \\__device__ float inverse_rms(unsigned width, float eps, float* partial, Read read) {
    \\    const unsigned tid = threadIdx.x;
    \\    float x[4] = {};
    \\    for (unsigned i = tid * 4; i < width; i += blockDim.x * 4) {
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) {
    \\            if (i + j < width) {
    \\                const float term = read(i + j);
    \\                x[j] += term * term;
    \\            }
    \\        }
    \\    }
    \\    partial[tid] = ((x[0] + x[1]) + x[2]) + x[3];
    \\    for (unsigned stride = blockDim.x / 2; stride >= 32; stride /= 2) {
    \\        __syncthreads();
    \\        if (tid < stride) partial[tid] += partial[tid + stride];
    \\    }
    \\    __syncthreads();
    \\    if (tid < 32) {
    \\        float sum = partial[tid];
    \\        for (unsigned offset = 16; offset > 0; offset /= 2)
    \\            sum += __shfl_down_sync(0xffffffffu, sum, offset);
    \\        if (tid == 0) partial[0] = rsqrtf(sum * (1.0f / float(width)) + eps);
    \\    }
    \\    __syncthreads();
    \\    return partial[0];
    \\}
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_normalized_sources(float* dst, const __nv_bfloat16* blocks,
    \\        const __nv_bfloat16* last, const __nv_bfloat16* addend, unsigned rows,
    \\        unsigned width, unsigned sources, float eps) {
    \\    const unsigned row = blockIdx.x / sources;
    \\    const unsigned source = blockIdx.x % sources;
    \\    const bool is_last = source + 1 == sources;
    \\    const auto* x = is_last ? last + size_t(row)*width : blocks + (size_t(source)*rows+row)*width;
    \\    const auto* add = is_last && addend ? addend + size_t(row)*width : nullptr;
    \\    const auto read = [&](unsigned col) {
    \\        return __bfloat162float(x[col]) + (add ? __bfloat162float(add[col]) : 0.0f);
    \\    };
    \\    __shared__ float partial[512];
    \\    const float inverse = inverse_rms(width, eps, partial, read);
    \\    for (unsigned col=threadIdx.x; col<width; col+=blockDim.x)
    \\        dst[size_t(blockIdx.x)*width+col] = read(col) * inverse;
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_scaled_softmax(float* weights, const float* scores, unsigned sources, float scale) {
    \\    const unsigned lane = threadIdx.x;
    \\    float score = lane < sources ? scores[blockIdx.x*sources+lane]*scale : -INFINITY;
    \\    float maximum = score;
    \\    for (unsigned d=4; d; d/=2) maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu,maximum,d));
    \\    const float value = expf(score-maximum);
    \\    float sum = value;
    \\    for (unsigned d=4; d; d/=2) sum += __shfl_xor_sync(0xffffffffu,sum,d);
    \\    if (lane < sources) weights[blockIdx.x*sources+lane] = value/sum;
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_mixed_rms(__nv_bfloat16* out, const float* mixed, const __nv_bfloat16* gamma,
    \\                          unsigned width, float eps) {
    \\    const float* x = mixed + size_t(blockIdx.x)*width;
    \\    __shared__ float partial[512];
    \\    const float inverse = inverse_rms(width, eps, partial, [&](unsigned col) { return x[col]; });
    \\    for (unsigned col=threadIdx.x; col<width; col+=blockDim.x)
    \\        out[size_t(blockIdx.x)*width+col] = __float2bfloat16_rn((x[col]*inverse)*__bfloat162float(gamma[col]));
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_group_rms(__nv_bfloat16* out, const float* mixed,
    \\        const __nv_bfloat16* q_gamma, const __nv_bfloat16* k_gamma, const __nv_bfloat16* v_gamma,
    \\        unsigned rows, unsigned width, float eps) {
    \\    const unsigned query = blockIdx.y;
    \\    const auto* gamma = query == 0 ? q_gamma : query == 1 ? k_gamma : v_gamma;
    \\    const float* x = mixed + (size_t(blockIdx.x)*3+query)*width;
    \\    auto* y = out + (size_t(query)*rows+blockIdx.x)*width;
    \\    __shared__ float partial[512];
    \\    const float inverse = inverse_rms(width, eps, partial, [&](unsigned col) { return x[col]; });
    \\    for (unsigned col=threadIdx.x; col<width; col+=blockDim.x)
    \\        y[col]=__float2bfloat16_rn((x[col]*inverse)*__bfloat162float(gamma[col]));
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_select_three(float* result, const float* values, unsigned rows, unsigned width, unsigned index) {
    \\    const size_t i = size_t(blockIdx.x)*blockDim.x+threadIdx.x;
    \\    if (i < size_t(rows)*width)
    \\        result[i]=values[(i/width*3+index)*width+i%width];
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_normalize_controller_pair(__nv_bfloat16* pair, float* message, const float* input,
    \\        const float* messages, unsigned rows, unsigned width, unsigned stream_id, float eps) {
    \\    const unsigned row = blockIdx.x, side = blockIdx.y;
    \\    const float* x = side == 0 ? input + size_t(row)*width :
    \\        messages + (size_t(row)*4 + stream_id)*width;
    \\    auto* dst = pair + (size_t(row)*2 + side)*width;
    \\    __shared__ float partial[512];
    \\    const float inverse = inverse_rms(width,eps,partial,[&](unsigned col) { return x[col]; });
    \\    for (unsigned i=threadIdx.x;i<width;i+=blockDim.x) {
    \\        dst[i]=__float2bfloat16_rn(x[i]*inverse);
    \\        if (side != 0) message[size_t(row)*width+i]=x[i];
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_controller_value(float* scratch, const float* input, const float* message,
    \\        const float* gain, const float* forget, size_t count) {
    \\    const size_t i = size_t(blockIdx.x)*blockDim.x+threadIdx.x;
    \\    if (i < count) scratch[i] = (1.0f - tanhf(forget[i]))*input[i] + tanhf(gain[i])*message[i];
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_training_plain_rms(__nv_bfloat16* output, const void* input, const __nv_bfloat16* gamma,
    \\        const unsigned* ids, unsigned table_rows, unsigned width, float eps, unsigned input_f32) {
    \\    const unsigned row = blockIdx.x;
    \\    const size_t source_row = ids ? ids[row] : row;
    \\    auto* out = output+size_t(row)*width;
    \\    if (ids && source_row >= table_rows) {
    \\        for (unsigned i=threadIdx.x;i<width;i+=blockDim.x) out[i]=__float2bfloat16_rn(0);
    \\        return;
    \\    }
    \\    const auto read=[&](unsigned col) {
    \\        const size_t index=source_row*width+col;
    \\        if (input_f32) return static_cast<const float*>(input)[index];
    \\        else return __bfloat162float(static_cast<const __nv_bfloat16*>(input)[index]);
    \\    };
    \\    __shared__ float partial[512];
    \\    const float inverse=inverse_rms(width,eps,partial,read);
    \\    for (unsigned col=threadIdx.x;col<width;col+=blockDim.x)
    \\        out[col]=__float2bfloat16_rn((read(col)*inverse)*__bfloat162float(gamma[col]));
    \\}
    \\
    \\extern "C" __global__ void antfly_staged_residual_input_vjp(
    \\    float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, const __nv_bfloat16* gamma, const float* upstream, const float* normalized,
    \\    const float* weights, const float* mixed, unsigned rows, unsigned width, unsigned sources, float eps) {
    \\    const unsigned tid=threadIdx.x, row=blockIdx.x;
    \\    const size_t offset=size_t(row)*width;
    \\    __shared__ float reduce[4], incoming[4096], dots[8], center;
    \\    const float* y=mixed+offset;
    \\    if (gamma) {
    \\        float sq=0,cross=0;
    \\        for (unsigned i=tid;i<width;i+=128) {
    \\            float g=upstream[offset+i]*__bfloat162float(gamma[i]);
    \\            sq+=y[i]*y[i]; cross+=y[i]*g;
    \\            incoming[i]=g;
    \\        }
    \\        const float inv=rsqrtf(block_sum(sq,reduce)*(1.0f/float(width))+eps);
    \\        const float radial=(block_sum(cross,reduce)*(-0.5f*(inv*inv*inv)))/float(width);
    \\        for(unsigned i=tid;i<width;i+=128) incoming[i]=incoming[i]*inv+(2.0f*y[i])*radial;
    \\    } else {
    \\        for(unsigned i=tid;i<width;i+=128) incoming[i]=upstream[offset+i];
    \\    }
    \\    __syncthreads();
    \\    for(unsigned j=0;j<sources;++j) {
    \\        const float* z=normalized+(size_t(row)*sources+j)*width;
    \\        float dot=0;
    \\        for(unsigned i=tid;i<width;i+=128) dot=__fmaf_rn(incoming[i],z[i],dot);
    \\        dot=block_sum(dot,reduce);
    \\        if(tid==0) dots[j]=dot;
    \\    }
    \\    __syncthreads();
    \\    float prod=tid<sources?weights[size_t(row)*sources+tid]*dots[tid]:0;
    \\    if(tid<32) {
    \\        for(unsigned d=4;d;d/=2) prod+=__shfl_xor_sync(0xffffffff,prod,d);
    \\        if(tid==0) center=prod;
    \\    }
    \\    __syncthreads();
    \\    for(unsigned j=0;j<sources;++j) {
    \\        bool final=j+1==sources;
    \\        const __nv_bfloat16* x=final?last+offset:blocks+(size_t(j)*rows+row)*width;
    \\        const __nv_bfloat16* add=final && add_last?add_last+offset:nullptr;
    \\        const float weight=weights[size_t(row)*sources+j];
    \\        const float d_score=(weight*(dots[j]-center))*rsqrtf(float(width));
    \\        float square=0,cross=0;
    \\        for(unsigned i=tid;i<width;i+=128) {
    \\            const float a=__bfloat162float(x[i])+(add?__bfloat162float(add[i]):0.0f);
    \\            const float g=weight*incoming[i]+d_score*query[i];
    \\            square+=a*a;cross+=a*g;
    \\        }
    \\        const float inv=rsqrtf(block_sum(square,reduce)*(1.0f/float(width))+1e-6f);
    \\        const float radial=(block_sum(cross,reduce)*(-0.5f*(inv*inv*inv)))/float(width);
    \\        float* dest=output+(size_t(j)*rows+row)*width;
    \\        for(unsigned i=tid;i<width;i+=128) {
    \\            const float a=__bfloat162float(x[i])+(add?__bfloat162float(add[i]):0.0f);
    \\            const float g=weight*incoming[i]+d_score*query[i];
    \\            dest[i]=g*inv+(2.0f*a)*radial;
    \\        }
    \\    }
    \\}
    \\
    \\namespace antfly_residual_block_mix_bf16 {
    \\__device__ float vector_sum(float(&part)[4], float* shared) {
    \\    const unsigned t=threadIdx.x;
    \\    shared[t]=((part[0]+part[1])+part[2])+part[3];
    \\    for(unsigned stride=blockDim.x/2;stride>=32;stride/=2) {
    \\        __syncthreads();
    \\        if(t<stride)shared[t]+=shared[t+stride];
    \\    }
    \\    __syncthreads();
    \\    if(t<32){
    \\        float v=shared[t];for(unsigned offset=16;offset;offset/=2)v+=__shfl_down_sync(0xffffffffu,v,offset);
    \\        if(!t)shared[0]=v;
    \\    }
    \\    __syncthreads();float result=shared[0];__syncthreads();return result;
    \\}
    \\
    \\template<bool accumulate = false, class Value, class Gradient>
    \\__device__ void row_rms_vjp(float* output, unsigned width, float eps, Value value, Gradient gradient) {
    \\    __shared__ float shared[512];
    \\    float squares[4] = {}, products[4] = {};
    \\    for (unsigned i = threadIdx.x * 4; i < width; i += blockDim.x * 4) {
    \\        #pragma unroll
    \\        for (unsigned k = 0; k < 4; ++k) if (i + k < width) {
    \\            const float x = value(i + k);
    \\            squares[k] += x * x;
    \\            products[k] += x * gradient(i + k);
    \\        }
    \\    }
    \\    const float reciprocal = 1.0f / float(width);
    \\    const float inv = rsqrtf(vector_sum(squares, shared) * reciprocal + eps);
    \\    const float dot = vector_sum(products, shared);
    \\    const float radial = ((-0.5f * dot) * ((inv * inv) * inv)) * reciprocal;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        float direct = gradient(i) * inv;
    \\        if constexpr (accumulate) direct = output[i] + direct;
    \\        output[i] = direct + (2.0f * value(i)) * radial;
    \\    }
    \\}
    \\}
    \\extern "C" __global__ void antfly_row_rms_scaled_input_vjp_vec4_f32(
    \\        float* mixed, const float* upstream, const __nv_bfloat16* scale, unsigned width, float eps) {
    \\    const size_t off = size_t(blockIdx.x) * width;
    \\    row_rms_vjp(mixed + off, width, eps, [&](unsigned i) { return mixed[off + i]; },
    \\        [&](unsigned i) { return upstream[off + i] * __bfloat162float(scale[i]); });
    \\}
    \\extern "C" __global__ void antfly_scaled_softmax_input_vjp_warp8_f32(
    \\        float* gradients, const float* weights, unsigned sources, float scale) {
    \\    const unsigned lane = threadIdx.x;
    \\    const size_t base = size_t(blockIdx.x) * sources;
    \\    const float w = lane < sources ? weights[base+lane] : 0.f;
    \\    const float weighted = lane < sources ? gradients[base+lane] * w : 0.f;
    \\    float sum=weighted;
    \\    for (unsigned delta=4; delta; delta/=2) sum+=__shfl_xor_sync(0xffffffffu,sum,delta);
    \\    if(lane<sources) gradients[base+lane]=__fmaf_rn(-w,sum,weighted)*scale;
    \\}
    \\extern "C" __global__ void antfly_residual_weighted_source_vjp_vec4_f32(
    \\        float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* addend,
    \\        const float* query, const float* incoming, const float* weights, const float* score_grad,
    \\        unsigned rows, unsigned width, unsigned sources) {
    \\    const unsigned row=blockIdx.x/sources, slot=blockIdx.x%sources;
    \\    const size_t at=size_t(row)*width;
    \\    const bool final = slot+1 == sources;
    \\    const auto* source = final ? last + at : blocks + (size_t(slot)*rows+row)*width;
    \\    const float w=weights[blockIdx.x], ds=score_grad[blockIdx.x];
    \\    row_rms_vjp(output+(size_t(slot)*rows+row)*width,width,1.e-6f,
    \\        [&](unsigned i) { return __bfloat162float(source[i])+(final&&addend?__bfloat162float(addend[at+i]):0.f); },
    \\        [&](unsigned i) { return w*incoming[at+i]+ds*query[i]; });
    \\}
    \\
    \\extern "C" __global__ void antfly_residual_three_normalized_vjp(
    \\        float* mixed, float* expanded_queries, const float* queries,
    \\        const float* gq, const float* gk, const float* gv, const float* gm,
    \\        const __nv_bfloat16* sq, const __nv_bfloat16* sk, const __nv_bfloat16* sv,
    \\        unsigned width, float epsilon, unsigned lanes) {
    \\    const unsigned row = blockIdx.x / lanes, channel = blockIdx.x % lanes;
    \\    const size_t at = size_t(blockIdx.x) * width;
    \\    const float* dy = (channel == 0 ? gq : channel == 1 ? gk : channel == 2 ? gv : gm) + size_t(row) * width;
    \\    const auto* scale = channel == 0 ? sq : channel == 1 ? sk : sv;
    \\    if (scale) {
    \\        row_rms_vjp(mixed + at, width, epsilon, [&](unsigned i) { return mixed[at+i]; },
    \\            [&](unsigned i) { return dy[i] * __bfloat162float(scale[i]); });
    \\    } else {
    \\        for (unsigned i = threadIdx.x; i < width; i += blockDim.x)
    \\            mixed[at+i] = dy[i];
    \\    }
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x)
    \\        expanded_queries[at+i] = queries[channel*width+i];
    \\}
    \\extern "C" __global__ void antfly_residual_joint_source_vjp(
    \\        float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last,
    \\        const float* direct, const float* indirect, unsigned rows, unsigned width, unsigned sources) {
    \\    const unsigned row = blockIdx.x / sources, slot = blockIdx.x % sources;
    \\    const size_t at = size_t(blockIdx.x) * width, plane = (size_t(slot)*rows+row)*width;
    \\    const auto* source = slot+1 == sources ? last+size_t(row)*width : blocks+plane;
    \\    row_rms_vjp(output+plane, width, 1.e-6f, [&](unsigned i) { return __bfloat162float(source[i]); },
    \\        [&](unsigned i) { return direct[at+i]+indirect[at+i]; });
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_rms_input_vjp_f32(
    \\    float* dinput, float* dmessage, float* dgain, float* dforget,
    \\    const float* input, const float* message, const float* gain, const float* forget,
    \\    const __nv_bfloat16* gamma, const float* upstream, unsigned width, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    __shared__ float reduce[4];
    \\    float square = 0, cross = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u) {
    \\        const size_t at = base + i;
    \\        const float x = blend_value(input[at], message[at], gain[at], forget[at]);
    \\        square = __fmaf_rn(x, x, square);
    \\        cross = __fmaf_rn(x, upstream[at] * __bfloat162float(gamma[i]), cross);
    \\    }
    \\    const float scale = rsqrtf(block_sum(square, reduce) / width + eps);
    \\    const float center = block_sum(cross, reduce) * scale * scale / width;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u) {
    \\        const size_t at = base + i;
    \\        const float g = tanh_approx(gain[at]), f = tanh_approx(forget[at]);
    \\        const float x = blend_value(input[at], message[at], gain[at], forget[at]);
    \\        const float dy = (upstream[at] * __bfloat162float(gamma[i]) - x * center) * scale;
    \\        dinput[at] = dy * (1.0f - f);
    \\        dmessage[at] = dy * g;
    \\        dgain[at] = (dy * message[at]) * (1.0f - g * g);
    \\        dforget[at] = (-dy * input[at]) * (1.0f - f * f);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_row_rms_input_vjp_f32(
    \\    float* dinput, float* dmessage, float* dgain, float* dforget,
    \\    const float* input, const float* message, const float* gain, const float* forget,
    \\    const __nv_bfloat16* gamma, const float* upstream, unsigned width, float eps
    \\) {
    \\    const size_t base = size_t(blockIdx.x) * width;
    \\    row_rms_vjp(dinput + base, width, eps, [&](unsigned i) {
    \\        size_t at = base + i;
    \\        return (1.0f - tanhf(forget[at])) * input[at] + tanhf(gain[at]) * message[at];
    \\    }, [&](unsigned i) { return upstream[base + i] * __bfloat162float(gamma[i]); });
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        const size_t at = base + i;
    \\        const float dy = dinput[at];
    \\        const float g = tanhf(gain[at]), f = tanhf(forget[at]);
    \\        dinput[at] = dy * (1.0f - f);
    \\        dmessage[at] = dy * g;
    \\        dgain[at] = (dy * message[at]) * __fmaf_rn(-g, g, 1.0f);
    \\        dforget[at] = (-dy * input[at]) * __fmaf_rn(-f, f, 1.0f);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_normalized_pair_accumulate_input_vjp_f32(
    \\    float* dfirst, float* dsecond, const float* first, const float* second,
    \\    const float* upstream, unsigned width, float eps
    \\) {
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    const float* src = (blockIdx.y == 0 ? first : second) + base;
    \\    float* dx = (blockIdx.y == 0 ? dfirst : dsecond) + base;
    \\    const float* dy = upstream + base * 2 + blockIdx.y * width;
    \\    __shared__ float reduce[4];
    \\    float square = 0, cross = 0;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u) {
    \\        square = __fmaf_rn(src[i], src[i], square);
    \\        cross = __fmaf_rn(src[i], dy[i], cross);
    \\    }
    \\    const float scale = rsqrtf(block_sum(square, reduce) / width + eps);
    \\    const float center = block_sum(cross, reduce) * scale * scale / width;
    \\    for (unsigned i = threadIdx.x; i < width; i += 128u)
    \\        dx[i] += (dy[i] - src[i] * center) * scale;
    \\}
    \\
    \\extern "C" __global__ void antfly_normalized_pair_row_rms_accumulate_input_vjp_f32(
    \\    float* dfirst, float* dsecond, const float* first, const float* second,
    \\    const float* upstream, unsigned width, float eps
    \\) {
    \\    const size_t base = size_t(blockIdx.x) * width;
    \\    const float* source = (blockIdx.y == 0 ? first : second) + base;
    \\    float* gradient = (blockIdx.y == 0 ? dfirst : dsecond) + base;
    \\    const float* dy = upstream + base * 2 + blockIdx.y * width;
    \\    row_rms_vjp<true>(gradient, width, eps, [&](unsigned i) { return source[i]; },
    \\        [&](unsigned i) { return dy[i]; });
    \\}
    \\
++ cuda_row8_source;

/// The row-of-eight schedule (`antfly_residual_row8`): thread `t` of a row's
/// block owns the eight contiguous values `[8t, 8t + 8)`, read as one
/// 16-byte load per BF16 source (two for F32), and the block has `width / 8`
/// threads rounded up to whole warps (288 at hidden 2,304). A row sum is
/// the thread's eight terms in order, the shuffle-down warp sum, then the
/// same shuffle-down sum over the warp partials (every warp reads them at
/// once), so a row's bits do not depend on how many rows a launch carries. Each kernel reads its
/// sources once and holds them in registers between its reductions.
///
/// - `antfly_mix_residual_blocks_row8_bf16`: the depth mix of up to eight
///   sources (optional addend on the last), F32 out or RMS-normalized BF16
///   out, one pass.
/// - `antfly_controller_pair_down_row8_bf16`: the two-source bank mix, the
///   RMS pair of destination and message rounded to BF16, and the rank
///   projection of that pair (`down`, `[rank, 2 * width]`), two rank
///   outputs a block; the first block of a row also publishes the message
///   (and, when asked, the BF16 pair).
/// - `antfly_controller_gates_blend_f32`: the gain and forget projections of
///   the BF16 rank row (`gates`, `[2, width, rank]`), `rank / 8` lanes a
///   column with the weights held across rows, and the blended value
///   `(1 - tanh(forget)) * destination + tanh(gain) * message`.
/// - `antfly_rms_norm_row8_f32_bf16`: the RMS norm of F32 rows times
///   `gamma`, BF16 out.
pub const cuda_row8_source =
    \\namespace antfly_residual_row8 {
    \\constexpr unsigned max_warps = 32u;
    \\constexpr unsigned pair_outputs = 2u;
    \\constexpr unsigned gate_threads = 256u;
    \\
    \\// Sums `count` (at most N) values over the block. `partial` holds
    \\// N * max_warps floats and is not reused by a later sum without a barrier.
    \\template<unsigned N>
    \\__device__ __forceinline__ void row8_sum(float (&value)[N], unsigned count, float* partial) {
    \\    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5;
    \\    #pragma unroll
    \\    for (unsigned k = 0; k < N; ++k)
    \\        if (k < count) value[k] = antfly_row_warp_sum(value[k]);
    \\    if (lane == 0u) {
    \\        #pragma unroll
    \\        for (unsigned k = 0; k < N; ++k)
    \\            if (k < count) partial[k * max_warps + warp] = value[k];
    \\    }
    \\    __syncthreads();
    \\    // The warp partials sum with the same shuffle-down tree, every warp
    \\    // reading them at once, so the block sum costs one more warp sum.
    \\    const unsigned warps = blockDim.x >> 5;
    \\    #pragma unroll
    \\    for (unsigned k = 0; k < N; ++k)
    \\        value[k] = k < count && lane < warps ? partial[k * max_warps + lane] : 0.0f;
    \\    #pragma unroll
    \\    for (unsigned k = 0; k < N; ++k)
    \\        if (k < count) value[k] = __shfl_sync(0xffffffffu, antfly_row_warp_sum(value[k]), 0);
    \\}
    \\
    \\__device__ __forceinline__ void load8(const __nv_bfloat16* source, float (&value)[8]) {
    \\    const uint4 raw = *reinterpret_cast<const uint4*>(source);
    \\    const unsigned words[4] = {raw.x, raw.y, raw.z, raw.w};
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        value[2 * i] = __uint_as_float(words[i] << 16);
    \\        value[2 * i + 1] = __uint_as_float(words[i] & 0xffff0000u);
    \\    }
    \\}
    \\
    \\__device__ __forceinline__ void load8(const float* source, float (&value)[8]) {
    \\    const float4 low = *reinterpret_cast<const float4*>(source);
    \\    const float4 high = *reinterpret_cast<const float4*>(source + 4);
    \\    value[0] = low.x; value[1] = low.y; value[2] = low.z; value[3] = low.w;
    \\    value[4] = high.x; value[5] = high.y; value[6] = high.z; value[7] = high.w;
    \\}
    \\
    \\__device__ __forceinline__ void store8(float* destination, const float (&value)[8]) {
    \\    *reinterpret_cast<float4*>(destination) = make_float4(value[0], value[1], value[2], value[3]);
    \\    *reinterpret_cast<float4*>(destination + 4) = make_float4(value[4], value[5], value[6], value[7]);
    \\}
    \\
    \\__device__ __forceinline__ unsigned bf16_bits(float value) {
    \\    return (unsigned)__bfloat16_as_ushort(__float2bfloat16_rn(value));
    \\}
    \\
    \\__device__ __forceinline__ void store8(__nv_bfloat16* destination, const float (&value)[8]) {
    \\    uint4 raw;
    \\    raw.x = bf16_bits(value[0]) | (bf16_bits(value[1]) << 16);
    \\    raw.y = bf16_bits(value[2]) | (bf16_bits(value[3]) << 16);
    \\    raw.z = bf16_bits(value[4]) | (bf16_bits(value[5]) << 16);
    \\    raw.w = bf16_bits(value[6]) | (bf16_bits(value[7]) << 16);
    \\    *reinterpret_cast<uint4*>(destination) = raw;
    \\}
    \\
    \\__device__ __forceinline__ float round_bf16(float value) {
    \\    return __bfloat162float(__float2bfloat16_rn(value));
    \\}
    \\
    \\// Softmax weights of the sources' RMS-normalized query scores, each
    \\// times its inverse RMS. `sums` holds (query dot, square) per source.
    \\template<unsigned N>
    \\__device__ __forceinline__ void source_weights(const float* sums, unsigned sources, unsigned width, float eps, float (&weight)[N]) {
    \\    float logit[N];
    \\    float max_logit = -INFINITY;
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < N; ++s) {
    \\        if (s >= sources) continue;
    \\        weight[s] = rsqrtf(sums[2 * s + 1] / width + eps);
    \\        logit[s] = sums[2 * s] * weight[s];
    \\        max_logit = fmaxf(max_logit, logit[s]);
    \\    }
    \\    float denominator = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < N; ++s) {
    \\        if (s >= sources) continue;
    \\        logit[s] = expf(logit[s] - max_logit);
    \\        denominator += logit[s];
    \\    }
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < N; ++s)
    \\        if (s < sources) weight[s] *= logit[s] / denominator;
    \\}
    \\
    \\__device__ __forceinline__ void score_terms(const float (&value)[8], const float (&query)[8], float query_scale, float& dot, float& square) {
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) {
    \\        dot = __fmaf_rn(value[j], query[j] * query_scale, dot);
    \\        square = __fmaf_rn(value[j], value[j], square);
    \\    }
    \\}
    \\
    \\__device__ __forceinline__ float square_terms(const float (&value)[8]) {
    \\    float square = 0.0f;
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) square = __fmaf_rn(value[j], value[j], square);
    \\    return square;
    \\}
    \\
    \\} // namespace antfly_residual_row8
    \\
    \\extern "C" __global__ void antfly_mix_residual_blocks_row8_bf16(
    \\    void* out, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, const __nv_bfloat16* gamma, uint32_t rows, uint32_t width, uint32_t sources,
    \\    float eps, float norm_eps
    \\) {
    \\    using namespace antfly_residual_row8;
    \\    __shared__ float score_partial[16 * max_warps], norm_partial[max_warps];
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    const size_t base = (size_t)row * width;
    \\    const float query_scale = rsqrtf((float)width);
    \\    float q[8] = {}, value[8][8], sums[16];
    \\    if (active) load8(query + at, q);
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8; ++s) {
    \\        float dot = 0.0f, square = 0.0f;
    \\        if (s < sources && active) {
    \\            const bool is_last = s + 1 == sources;
    \\            load8(is_last ? last + base + at : blocks + ((size_t)s * rows + row) * width + at, value[s]);
    \\            if (is_last && add_last) {
    \\                float addend[8];
    \\                load8(add_last + base + at, addend);
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 8; ++j) value[s][j] += addend[j];
    \\            }
    \\            score_terms(value[s], q, query_scale, dot, square);
    \\        }
    \\        sums[2 * s] = dot;
    \\        sums[2 * s + 1] = square;
    \\    }
    \\    row8_sum(sums, 2 * sources, score_partial);
    \\    float weight[8];
    \\    source_weights(sums, sources, width, eps, weight);
    \\    float mixed[8] = {};
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8; ++s) {
    \\        if (s >= sources) continue;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) mixed[j] = __fmaf_rn(value[s][j], weight[s], mixed[j]);
    \\    }
    \\    if (!gamma) {
    \\        if (active) store8((float*)out + base + at, mixed);
    \\        return;
    \\    }
    \\    float square[1] = {active ? square_terms(mixed) : 0.0f};
    \\    row8_sum(square, 1, norm_partial);
    \\    const float norm = rsqrtf(square[0] / width + norm_eps);
    \\    if (!active) return;
    \\    float g[8];
    \\    load8(gamma + at, g);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) mixed[j] = (mixed[j] * norm) * g[j];
    \\    store8((__nv_bfloat16*)out + base + at, mixed);
    \\}
    \\
    \\namespace antfly_residual_row8 {
    \\// One row of one controller: `base` is the row's offset in the bank
    \\// blocks, the destination and the message (`message` and `pair` already
    \\// point at this controller's rows), `rank_out` at its rank rows.
    \\__device__ __forceinline__ void pair_down_row(
    \\    __nv_bfloat16* rank_out, float* message, __nv_bfloat16* pair, const float* dest,
    \\    const __nv_bfloat16* first, const __nv_bfloat16* second, const float* query,
    \\    const __nv_bfloat16* down, size_t base, size_t dest_base, uint32_t width, uint32_t rank, float eps
    \\) {
    \\    __shared__ float score_partial[5 * max_warps], message_partial[max_warps], down_partial[pair_outputs * max_warps];
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    const float query_scale = rsqrtf((float)width);
    \\    float q[8] = {}, a[8] = {}, b[8] = {}, d[8] = {};
    \\    float sums[5] = {};
    \\    if (active) {
    \\        load8(query + at, q);
    \\        load8(first + base + at, a);
    \\        load8(second + base + at, b);
    \\        load8(dest + dest_base + at, d);
    \\        score_terms(a, q, query_scale, sums[0], sums[1]);
    \\        score_terms(b, q, query_scale, sums[2], sums[3]);
    \\        sums[4] = square_terms(d);
    \\    }
    \\    row8_sum(sums, 5, score_partial);
    \\    float weight[2];
    \\    source_weights(sums, 2, width, eps, weight);
    \\    float m[8];
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) m[j] = __fmaf_rn(b[j], weight[1], __fmaf_rn(a[j], weight[0], 0.0f));
    \\    float square[1] = {square_terms(m)};
    \\    row8_sum(square, 1, message_partial);
    \\    const float dest_norm = rsqrtf(sums[4] / width + eps);
    \\    const float message_norm = rsqrtf(square[0] / width + eps);
    \\    float pd[8], pm[8];
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) {
    \\        pd[j] = round_bf16(d[j] * dest_norm);
    \\        pm[j] = round_bf16(m[j] * message_norm);
    \\    }
    \\    if (blockIdx.x == 0 && active) {
    \\        store8(message + base + at, m);
    \\        if (pair) {
    \\            store8(pair + 2 * base + at, pd);
    \\            store8(pair + 2 * base + width + at, pm);
    \\        }
    \\    }
    \\    if (rank == 0) return;
    \\    float acc[pair_outputs];
    \\    #pragma unroll
    \\    for (unsigned o = 0; o < pair_outputs; ++o) {
    \\        const unsigned r = blockIdx.x * pair_outputs + o;
    \\        acc[o] = 0.0f;
    \\        if (r < rank && active) {
    \\            float w[8];
    \\            const __nv_bfloat16* weights = down + (size_t)r * 2 * width;
    \\            load8(weights + at, w);
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 8; ++j) acc[o] = __fmaf_rn(pd[j], w[j], acc[o]);
    \\            load8(weights + width + at, w);
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 8; ++j) acc[o] = __fmaf_rn(pm[j], w[j], acc[o]);
    \\        }
    \\    }
    \\    row8_sum(acc, pair_outputs, down_partial);
    \\    if (threadIdx.x < pair_outputs) {
    \\        const unsigned r = blockIdx.x * pair_outputs + threadIdx.x;
    \\        float value = acc[0];
    \\        #pragma unroll
    \\        for (unsigned o = 1; o < pair_outputs; ++o) if (threadIdx.x == o) value = acc[o];
    \\        if (r < rank) rank_out[r] = __float2bfloat16_rn(value);
    \\    }
    \\}
    \\
    \\template<class T> struct ControllerRows { T values[3]; };
    \\} // namespace antfly_residual_row8
    \\
    \\extern "C" __global__ void antfly_controller_pair_down_row8_bf16(
    \\    __nv_bfloat16* rank_out, float* message, __nv_bfloat16* pair, const float* dest,
    \\    const __nv_bfloat16* first, const __nv_bfloat16* second, const float* query,
    \\    const __nv_bfloat16* down, uint32_t rows, uint32_t width, uint32_t rank, float eps
    \\) {
    \\    using namespace antfly_residual_row8;
    \\    const size_t base = (size_t)blockIdx.y * width;
    \\    antfly_residual_row8::pair_down_row(rank_out + (size_t)blockIdx.y * rank, message, pair, dest, first, second, query, down, base, base, width, rank, eps);
    \\}
    \\
    \\// Three controllers of one bank row and one destination row, one per
    \\// `blockIdx.y`, each as its one-row `antfly_controller_pair_down_row8_bf16`.
    \\extern "C" __global__ void antfly_controller_pair_down_three_row8_bf16(
    \\    __nv_bfloat16* rank_out, float* messages, const float* dest,
    \\    const __nv_bfloat16* first, const __nv_bfloat16* second,
    \\    const __grid_constant__ antfly_residual_row8::ControllerRows<const float*> queries,
    \\    const __grid_constant__ antfly_residual_row8::ControllerRows<const __nv_bfloat16*> downs,
    \\    uint32_t width, uint32_t rank, float eps
    \\) {
    \\    const unsigned c = blockIdx.y;
    \\    antfly_residual_row8::pair_down_row(rank_out + (size_t)c * rank, messages + (size_t)c * width, nullptr, dest, first, second,
    \\        queries.values[c], downs.values[c], 0, 0, width, rank, eps);
    \\}
    \\
    \\namespace antfly_residual_row8 {
    \\__device__ __forceinline__ void gates_blend_rows(
    \\    float* blended, const __nv_bfloat16* rank_in, const __nv_bfloat16* gates,
    \\    const float* dest, uint32_t dest_stride, const float* message, uint32_t rows, uint32_t width, uint32_t rank
    \\) {
    \\    const unsigned lanes = rank / 8u;
    \\    const unsigned column = blockIdx.x * (gate_threads / lanes) + threadIdx.x / lanes;
    \\    const unsigned part = threadIdx.x % lanes;
    \\    const bool active = column < width;
    \\    float gain_weight[8] = {}, forget_weight[8] = {};
    \\    if (active) {
    \\        load8(gates + (size_t)column * rank + part * 8u, gain_weight);
    \\        load8(gates + ((size_t)width + column) * rank + part * 8u, forget_weight);
    \\    }
    \\    for (unsigned row = 0; row < rows; ++row) {
    \\        float h[8];
    \\        load8(rank_in + (size_t)row * rank + part * 8u, h);
    \\        float gain = 0.0f, forget = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) {
    \\            gain = __fmaf_rn(h[j], gain_weight[j], gain);
    \\            forget = __fmaf_rn(h[j], forget_weight[j], forget);
    \\        }
    \\        for (unsigned offset = lanes / 2u; offset; offset >>= 1) {
    \\            gain += __shfl_xor_sync(0xffffffffu, gain, offset);
    \\            forget += __shfl_xor_sync(0xffffffffu, forget, offset);
    \\        }
    \\        if (active && part == 0u) {
    \\            const size_t at = (size_t)row * width + column;
    \\            blended[at] = (1.0f - tanh_approx(forget)) * dest[(size_t)row * dest_stride + column] + tanh_approx(gain) * message[at];
    \\        }
    \\    }
    \\}
    \\} // namespace antfly_residual_row8
    \\
    \\extern "C" __global__ void antfly_controller_gates_blend_f32(
    \\    float* blended, const __nv_bfloat16* rank_in, const __nv_bfloat16* gates,
    \\    const float* dest, const float* message, uint32_t rows, uint32_t width, uint32_t rank
    \\) {
    \\    antfly_residual_row8::gates_blend_rows(blended, rank_in, gates, dest, width, message, rows, width, rank);
    \\}
    \\
    \\// Three controllers' one-row gates and blends (`blockIdx.y`), against one
    \\// destination row.
    \\extern "C" __global__ void antfly_controller_gates_blend_three_f32(
    \\    float* blended, const __nv_bfloat16* rank_in,
    \\    const __grid_constant__ antfly_residual_row8::ControllerRows<const __nv_bfloat16*> gates,
    \\    const float* dest, const float* messages, uint32_t width, uint32_t rank
    \\) {
    \\    const unsigned c = blockIdx.y;
    \\    antfly_residual_row8::gates_blend_rows(blended + (size_t)c * width, rank_in + (size_t)c * rank, gates.values[c],
    \\        dest, 0, messages + (size_t)c * width, 1, width, rank);
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_rms_row8_f32_bf16(
    \\    __nv_bfloat16* output, const float* input, const float* message, const float* gain,
    \\    const float* forget, const __nv_bfloat16* gamma, uint32_t width, float eps
    \\) {
    \\    using namespace antfly_residual_row8;
    \\    __shared__ float norm_partial[max_warps];
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    const size_t base = (size_t)blockIdx.x * width + at;
    \\    float x[8] = {};
    \\    if (active) {
    \\        float in[8], msg[8], g[8], f[8];
    \\        load8(input + base, in);
    \\        load8(message + base, msg);
    \\        load8(gain + base, g);
    \\        load8(forget + base, f);
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) x[j] = (1.0f - tanh_approx(f[j])) * in[j] + tanh_approx(g[j]) * msg[j];
    \\    }
    \\    float square[1] = {square_terms(x)};
    \\    row8_sum(square, 1, norm_partial);
    \\    const float norm = rsqrtf(square[0] / width + eps);
    \\    if (!active) return;
    \\    float gm[8];
    \\    load8(gamma + at, gm);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) x[j] = (x[j] * norm) * gm[j];
    \\    store8(output + base, x);
    \\}
    \\
    \\// The adjoints of the row-of-eight forwards recompute their values in the
    \\// forward's order, so the norms and softmax weights they differentiate
    \\// are the forward's bits.
    \\extern "C" __global__ void antfly_mix_residual_blocks_input_vjp_row8_bf16_f32(
    \\    float* output, const __nv_bfloat16* blocks, const __nv_bfloat16* last, const __nv_bfloat16* add_last,
    \\    const float* query, const __nv_bfloat16* gamma, const float* upstream,
    \\    uint32_t rows, uint32_t width, uint32_t sources, float epsilon, float norm_epsilon
    \\) {
    \\    using namespace antfly_residual_row8;
    \\    __shared__ float score_partial[16 * max_warps], norm_partial[2 * max_warps], center_partial[max_warps], source_partial[8 * max_warps];
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    const size_t base = (size_t)row * width;
    \\    const float query_scale = rsqrtf((float)width);
    \\    float q[8] = {}, value[8][8] = {}, sums[16];
    \\    if (active) load8(query + at, q);
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8; ++s) {
    \\        float dot = 0.0f, square = 0.0f;
    \\        if (s < sources && active) {
    \\            const bool is_last = s + 1 == sources;
    \\            load8(is_last ? last + base + at : blocks + ((size_t)s * rows + row) * width + at, value[s]);
    \\            if (is_last && add_last) {
    \\                float addend[8];
    \\                load8(add_last + base + at, addend);
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 8; ++j) value[s][j] += addend[j];
    \\            }
    \\            score_terms(value[s], q, query_scale, dot, square);
    \\        }
    \\        sums[2 * s] = dot;
    \\        sums[2 * s + 1] = square;
    \\    }
    \\    row8_sum(sums, 2 * sources, score_partial);
    \\    float weight[8];
    \\    source_weights(sums, sources, width, epsilon, weight);
    \\    float y[8] = {};
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8; ++s) {
    \\        if (s >= sources) continue;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) y[j] = __fmaf_rn(value[s][j], weight[s], y[j]);
    \\    }
    \\    float g[8] = {};
    \\    if (active) {
    \\        load8(upstream + base + at, g);
    \\        if (gamma) {
    \\            float gm[8];
    \\            load8(gamma + at, gm);
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 8; ++j) g[j] = g[j] * gm[j];
    \\        }
    \\    }
    \\    float scale = 1.0f, norm_center = 0.0f;
    \\    if (gamma) {
    \\        float norm[2] = {square_terms(y), 0.0f};
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) norm[1] = __fmaf_rn(y[j], g[j], norm[1]);
    \\        row8_sum(norm, 2, norm_partial);
    \\        scale = rsqrtf(norm[0] / width + norm_epsilon);
    \\        norm_center = norm[1] * scale * scale / width;
    \\    }
    \\    float d[8];
    \\    float center[1] = {0.0f};
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) {
    \\        d[j] = (g[j] - y[j] * norm_center) * scale;
    \\        center[0] = __fmaf_rn(d[j], y[j], center[0]);
    \\    }
    \\    row8_sum(center, 1, center_partial);
    \\    float cross[8];
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8; ++s) {
    \\        cross[s] = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) cross[s] = __fmaf_rn(value[s][j], d[j], cross[s]);
    \\    }
    \\    row8_sum(cross, sources, source_partial);
    \\    if (!active) return;
    \\    #pragma unroll
    \\    for (unsigned s = 0; s < 8; ++s) {
    \\        if (s >= sources) continue;
    \\        const float inv = rsqrtf(sums[2 * s + 1] / width + epsilon);
    \\        const float logit_gradient = cross[s] * inv - center[0];
    \\        const float radial = (cross[s] + logit_gradient * sums[2 * s]) * inv * inv / width;
    \\        float out[8];
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j)
    \\            out[j] = weight[s] * (d[j] + logit_gradient * (q[j] * query_scale) - radial * value[s][j]);
    \\        store8(output + ((size_t)s * rows + row) * width + at, out);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_controller_blend_rms_input_vjp_row8_f32(
    \\    float* dinput, float* dmessage, float* dgain, float* dforget,
    \\    const float* input, const float* message, const float* gain, const float* forget,
    \\    const __nv_bfloat16* gamma, const float* upstream, unsigned width, float eps
    \\) {
    \\    using namespace antfly_residual_row8;
    \\    __shared__ float norm_partial[2 * max_warps];
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    const size_t base = (size_t)blockIdx.x * width + at;
    \\    float in[8] = {}, msg[8] = {}, g[8] = {}, f[8] = {}, x[8] = {}, up[8] = {};
    \\    if (active) {
    \\        float gm[8];
    \\        load8(input + base, in);
    \\        load8(message + base, msg);
    \\        load8(gain + base, g);
    \\        load8(forget + base, f);
    \\        load8(upstream + base, up);
    \\        load8(gamma + at, gm);
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 8; ++j) {
    \\            x[j] = (1.0f - tanh_approx(f[j])) * in[j] + tanh_approx(g[j]) * msg[j];
    \\            up[j] = up[j] * gm[j];
    \\        }
    \\    }
    \\    float norm[2] = {square_terms(x), 0.0f};
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) norm[1] = __fmaf_rn(x[j], up[j], norm[1]);
    \\    row8_sum(norm, 2, norm_partial);
    \\    const float scale = rsqrtf(norm[0] / width + eps);
    \\    const float center = norm[1] * scale * scale / width;
    \\    if (!active) return;
    \\    float di[8], dm[8], dg[8], df[8];
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) {
    \\        const float tg = tanh_approx(g[j]), tf = tanh_approx(f[j]);
    \\        const float dy = (up[j] - x[j] * center) * scale;
    \\        di[j] = dy * (1.0f - tf);
    \\        dm[j] = dy * tg;
    \\        dg[j] = (dy * msg[j]) * (1.0f - tg * tg);
    \\        df[j] = (-dy * in[j]) * (1.0f - tf * tf);
    \\    }
    \\    store8(dinput + base, di);
    \\    store8(dmessage + base, dm);
    \\    store8(dgain + base, dg);
    \\    store8(dforget + base, df);
    \\}
    \\
    \\extern "C" __global__ void antfly_normalized_pair_accumulate_input_vjp_row8_f32(
    \\    float* dfirst, float* dsecond, const float* first, const float* second,
    \\    const float* upstream, unsigned width, float eps
    \\) {
    \\    using namespace antfly_residual_row8;
    \\    __shared__ float norm_partial[2 * max_warps];
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    const size_t base = (size_t)blockIdx.x * width;
    \\    const float* src = (blockIdx.y == 0 ? first : second) + base + at;
    \\    float* dx = (blockIdx.y == 0 ? dfirst : dsecond) + base + at;
    \\    const float* dy = upstream + base * 2 + blockIdx.y * width + at;
    \\    float x[8] = {}, up[8] = {};
    \\    if (active) {
    \\        load8(src, x);
    \\        load8(dy, up);
    \\    }
    \\    float norm[2] = {square_terms(x), 0.0f};
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) norm[1] = __fmaf_rn(x[j], up[j], norm[1]);
    \\    row8_sum(norm, 2, norm_partial);
    \\    const float scale = rsqrtf(norm[0] / width + eps);
    \\    const float center = norm[1] * scale * scale / width;
    \\    if (!active) return;
    \\    float acc[8];
    \\    load8(dx, acc);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) acc[j] += (up[j] - x[j] * center) * scale;
    \\    store8(dx, acc);
    \\}
    \\
    \\namespace antfly_residual_row8 {
    \\__device__ __forceinline__ void rms_norm_row(__nv_bfloat16* out, const float* input, const __nv_bfloat16* gamma, uint32_t width, float eps, size_t base) {
    \\    __shared__ float norm_partial[max_warps];
    \\    const unsigned at = threadIdx.x * 8u;
    \\    const bool active = at < width;
    \\    float x[8] = {};
    \\    if (active) load8(input + base + at, x);
    \\    float square[1] = {square_terms(x)};
    \\    row8_sum(square, 1, norm_partial);
    \\    const float norm = rsqrtf(square[0] / width + eps);
    \\    if (!active) return;
    \\    float g[8];
    \\    load8(gamma + at, g);
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < 8; ++j) x[j] = (x[j] * norm) * g[j];
    \\    store8(out + base + at, x);
    \\}
    \\} // namespace antfly_residual_row8
    \\
    \\extern "C" __global__ void antfly_rms_norm_row8_f32_bf16(
    \\    __nv_bfloat16* out, const float* input, const __nv_bfloat16* gamma, uint32_t width, float eps
    \\) {
    \\    antfly_residual_row8::rms_norm_row(out, input, gamma, width, eps, (size_t)blockIdx.x * width);
    \\}
    \\
    \\// One gamma a row: the three controllers' norms.
    \\extern "C" __global__ void antfly_rms_norm_three_row8_f32_bf16(
    \\    __nv_bfloat16* out, const float* input, const __grid_constant__ antfly_residual_row8::ControllerRows<const __nv_bfloat16*> gammas,
    \\    uint32_t width, float eps
    \\) {
    \\    antfly_residual_row8::rms_norm_row(out, input, gammas.values[blockIdx.x], width, eps, (size_t)blockIdx.x * width);
    \\}
    \\
;

test "residual dialects share one block sum" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const text = comptime fragments(lang);
        try std.testing.expect(std.mem.indexOf(u8, text, "$") == null);
        try std.testing.expect(std.mem.indexOf(u8, text, "antfly_block_sum4") != null);
    }
    try std.testing.expect(std.mem.indexOf(u8, metal_mix_source, "native-program:entry antfly_residual_mix_bf16") != null);
}
