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

// native-program:entry antfly_residual_mix_bf16
struct ResidualMixBf16Params {
    uint rows, width, sources, add_last, normalize, block_stride_rows, block_indices, ordered_pair;
    float epsilon, norm_epsilon;
};

inline float antfly_residual_mix_reduce(float value, uint tid, threadgroup float *partial) {
    const uint lane = tid % 32u;
    for (uint step = 16; step; step >>= 1) value += simd_shuffle_down(value, step);
    if (lane == 0) partial[tid / 32u] = value;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    value = lane < 4u ? partial[lane] : 0.0f;
    for (uint step = 16; step; step >>= 1) value += simd_shuffle_down(value, step);
    value = simd_broadcast(value, 0);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    return value;
}

// At hidden width 2304 the eager reference splits a mean-square reduction
// over short contiguous segments, then reduces the segment sums by lane.
inline float antfly_residual_mean_square_2304(threadgroup const float *values,
    uint rows, uint tid, threadgroup float *partials) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    const uint requested = clamp((8192u + rows - 1u) / rows, 2u, 36u);
    const uint segment_width = (2304u + requested - 1u) / requested;
    const uint segments = (2304u + segment_width - 1u) / segment_width;
    const uint lane = tid % 32u;
    for (uint segment = tid / 32u; segment < segments; segment += 4u) {
        const uint end = min((segment + 1u) * segment_width, 2304u);
        float sum = 0.0f;
        for (uint i = segment * segment_width + lane; i < end; i += 32u)
            sum += values[i] * values[i];
        for (uint stride = 16u; stride; stride >>= 1u)
            sum += simd_shuffle_down(sum, stride);
        if (!lane) partials[segment] = sum;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float sum = lane < segments ? partials[lane] : 0.0f;
    if (lane + 32u < segments) sum += partials[lane + 32u];
    for (uint stride = 1u; stride < 32u; stride *= 2u)
        sum += simd_shuffle_down(sum, stride);
    sum = simd_broadcast(sum, 0);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    return precise::divide(sum, 2304.0f);
}
// Each lane accumulates four adjacent normalized values with FMA before the
// adjacent-pair tree. Scaling the query before the dot changes FP32 results.
inline float antfly_residual_query_2304(threadgroup const float *values,
    device const float *query, float inverse, uint tid) {
    #pragma clang fp reassociate(off)
    const uint lane = tid % 32u;
    float total = 0.0f;
    for (uint k = lane * 4u; k < 2304u; k += 128u) {
        float group = 0.0f;
        for (uint j = 0; j < 4u; ++j)
            group = fma(values[k + j] * inverse, query[k + j], group);
        total += group;
    }
    for (uint stride = 1; stride < 32; stride *= 2u)
        total += simd_shuffle_down(total, stride);
    return simd_broadcast(total, 0) * (1.0f / 48.0f);
}
inline void antfly_residual_pair_2304(device const bfloat *block, device const bfloat *last,
    device const bfloat *add, device const float *query, device const bfloat *gamma,
    device uchar *output, constant ResidualMixBf16Params &p, uint tid,
    threadgroup float *values, threadgroup float *partials) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    float inv[2], logits[2];
    for (uint source = 0; source < 2u; ++source) {
        for (uint i = tid; i < 2304u; i += 128u)
            values[i] = source == 0u ? float(block[i]) : float(last[i]) + (p.add_last ? float(add[i]) : 0.0f);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        inv[source] = precise::divide(1.0f, precise::sqrt(antfly_residual_mean_square_2304(values, p.rows * 2u, tid, partials) + p.epsilon));
        logits[source] = antfly_residual_query_2304(values, query, inv[source], tid);
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    const float high = max(logits[0], logits[1]);
    const float a = precise::exp(logits[0] - high), b = precise::exp(logits[1] - high);
    const float reciprocal = precise::divide(1.0f, a + b);
    const float wa = a * reciprocal, wb = b * reciprocal;
    for (uint i = tid; i < 2304u; i += 128u) {
        const float mixed = (float(block[i]) * inv[0]) * wa + (values[i] * inv[1]) * wb;
        if (p.normalize) values[i] = mixed;
        else reinterpret_cast<device float *>(output)[i] = mixed;
    }
    if (!p.normalize) return;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float inverse = precise::divide(1.0f, precise::sqrt(antfly_residual_mean_square_2304(values, p.rows, tid, partials) + p.norm_epsilon));
    for (uint i = tid; i < 2304u; i += 128u)
        reinterpret_cast<device bfloat *>(output)[i] = bfloat((values[i] * inverse) * float(gamma[i]));
}

kernel void antfly_residual_mix_bf16(
    device const bfloat *blocks [[buffer(0)]],
    device const bfloat *last [[buffer(1)]],
    device const bfloat *add [[buffer(2)]],
    device const float *query [[buffer(3)]],
    device const bfloat *gamma [[buffer(4)]],
    device uchar *output [[buffer(5)]],
    constant ResidualMixBf16Params &p [[buffer(6)]],
    uint row [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]]
) {
    threadgroup float partial[4], scores[8], weights[8], mixed[4096];
    const ulong base = ulong(row) * p.width;
    threadgroup float segment_sums[36];
    // The two-source short-sequence schedule has been qualified for Inkling Mini.
    if (p.ordered_pair && p.width == 2304u && p.sources == 2u && p.rows <= 128u) {
        const ulong block_base = ulong(p.block_indices & 15u) * p.block_stride_rows * p.width + base;
        antfly_residual_pair_2304(blocks + block_base, last + base, p.add_last ? add + base : last + base,
            query, gamma, output + base * (p.normalize ? 2u : 4u), p, tid, mixed, segment_sums);
        return;
    }
    const float scale = rsqrt(float(p.width));
    for (uint source = 0; source < p.sources; ++source) {
        const bool final = source + 1u == p.sources;
        const device bfloat *buf = final ? last + base : blocks + ulong((p.block_indices >> (4u * source)) & 15u) * p.block_stride_rows * p.width + base;
        float dot = 0.0f, square = 0.0f;
        for (uint column = tid; column < p.width; column += 128u) {
            const float x = float(buf[column]) + (final && p.add_last ? float(add[base + column]) : 0.0f);
            dot = fma(x, query[column] * scale, dot);
            square = fma(x, x, square);
        }
        dot = antfly_residual_mix_reduce(dot, tid, partial);
        const float inv = rsqrt(antfly_residual_mix_reduce(square, tid, partial) / float(p.width) + p.epsilon);
        if (tid == 0u) {
            scores[source] = dot * inv;
            weights[source] = inv;
        }
    }
    if (tid == 0u) {
        float maximum = -INFINITY;
        for (uint i = 0; i < p.sources; ++i) maximum = max(maximum, scores[i]);
        float denom = 0.0f;
        for (uint i = 0; i < p.sources; ++i) {
            scores[i] = exp(scores[i] - maximum);
            denom += scores[i];
        }
        for (uint i = 0; i < p.sources; ++i) weights[i] *= scores[i] / denom;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float square = 0.0f;
    for (uint column = tid; column < p.width; column += 128u) {
        float result = 0.0f;
        for (uint source = 0; source < p.sources; ++source) {
            const bool final = source + 1u == p.sources;
            const ulong index = base + column;
            const float x = final ? float(last[index]) + (p.add_last ? float(add[index]) : 0.0f)
                                  : float(blocks[ulong((p.block_indices >> (4u * source)) & 15u) * p.block_stride_rows * p.width + index]);
            result = fma(x, weights[source], result);
        }
        if (p.normalize) {
            mixed[column] = result;
            square = fma(result, result, square);
        } else {
            reinterpret_cast<device float *>(output)[base + column] = result;
        }
    }
    if (!p.normalize) return;
    const float norm = rsqrt(antfly_residual_mix_reduce(square, tid, partial) / float(p.width) + p.norm_epsilon);
    for (uint column = tid; column < p.width; column += 128u)
        reinterpret_cast<device bfloat *>(output)[base + column] = bfloat((mixed[column] * norm) * float(gamma[column]));
}
