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
    uint rows, width, sources, add_last, normalize, block_stride_rows, block_indices, ordered_reductions;
    float epsilon, norm_epsilon;
    uint query_count;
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
template<bool square>
inline float antfly_row_term(float value) { return square ? value * value : value; }

template<bool square, typename Input>
inline float antfly_residual_row_sum_2304(Input values,
    uint rows, uint tid, threadgroup float *partials) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    const uint lane = tid % 32u;
    // A single output reduces eight adjacent elements per worker. Nine
    // SIMD groups cover the row before the final reduction of their sums.
    if (rows == 1u) {
        for (uint group = tid / 32u; group < 9u; group += 4u) {
            const uint start = (group * 32u + lane) * 8u;
            float sum = 0.0f;
            for (uint j = 0; j < 8u; ++j) {
                const float x = values[start + j];
                sum += antfly_row_term<square>(x);
            }
            sum = simd_sum(sum);
            if (!lane) partials[group] = sum;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        const float result = simd_sum(lane < 9u ? partials[lane] : 0.0f);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        return result;
    }
    // With at least 64 eight-row groups the whole reduction stays within
    // one SIMD group per row. Each lane has eight independent accumulators.
    if ((rows + 7u) / 8u >= 64u) {
        float chains[8] = {};
        for (uint i = lane * 8u; i < 2304u; i += 256u)
            for (uint j = 0; j < 8u; ++j)
                chains[j] += antfly_row_term<square>(float(values[i + j]));
        float sum = chains[0];
        for (uint j = 1; j < 8u; ++j) sum += chains[j];
        for (uint stride = 1; stride < 32u; stride *= 2u)
            sum += simd_shuffle_down(sum, stride);
        return simd_broadcast(sum, 0);
    }
    const uint requested = clamp((8192u + rows - 1u) / rows, 2u, 36u);
    const uint segment_width = (2304u + requested - 1u) / requested;
    const uint segments = (2304u + segment_width - 1u) / segment_width;
    for (uint segment = tid / 32u; segment < segments; segment += 4u) {
        const uint end = min((segment + 1u) * segment_width, 2304u);
        float chains[4] = {};
        uint i = segment * segment_width + lane;
        for (; i + 96u < end; i += 128u)
            for (uint j = 0; j < 4u; ++j)
                chains[j] += antfly_row_term<square>(float(values[i + j * 32u]));
        for (; i < end; i += 32u) chains[0] += antfly_row_term<square>(float(values[i]));
        float sum = (chains[0] + chains[1]) + (chains[2] + chains[3]);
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
    return sum;
}
inline float antfly_residual_mean_square_2304(threadgroup const float *values,
    uint rows, uint tid, threadgroup float *partials) {
    return precise::divide(antfly_residual_row_sum_2304<true>(values, rows, tid, partials), 2304.0f);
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
// Combine an online softmax maximum and its sum of exponentials. Rescale
// the lower maximum's sum before adding it, with separate FP32 rounding.
inline float2 antfly_residual_softmax_join(float2 a, float2 b) {
    #pragma clang fp contract(off)
    if (a.y == 0.0f) return b;
    if (b.y == 0.0f) return a;
    const float2 high = a.x >= b.x ? a : b;
    const float2 low = a.x >= b.x ? b : a;
    return float2(high.x, high.y + low.y * precise::exp(low.x - high.x));
}
inline void antfly_residual_ordered_2304(device const bfloat *blocks, device const bfloat *last,
    device const bfloat *add, device const float *query, device const bfloat *gamma,
    device uchar *output, constant ResidualMixBf16Params &p, uint tid,
    threadgroup float *values, threadgroup float *partials) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    float inv[8], logits[8], weight[8] = {};
    const device bfloat *inputs[8];
    float2 normalizers[4] = {};
    for (uint source = 0; source < p.sources; ++source) {
        const bool final = source + 1u == p.sources;
        inputs[source] = final ? last : blocks + ulong((p.block_indices >> (4u * source)) & 15u) * p.block_stride_rows * p.width;
        for (uint i = tid; i < 2304u; i += 128u)
            values[i] = float(inputs[source][i]) + (final && p.add_last ? float(add[i]) : 0.0f);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        inv[source] = precise::divide(1.0f, precise::sqrt(antfly_residual_mean_square_2304(values, p.rows * p.sources, tid, partials) + p.epsilon));
        logits[source] = antfly_residual_query_2304(values, query, inv[source], tid);
        normalizers[source % 4u] = antfly_residual_softmax_join(normalizers[source % 4u], float2(logits[source], 1.0f));
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    const float2 norm = antfly_residual_softmax_join(
        antfly_residual_softmax_join(normalizers[0], normalizers[2]),
        antfly_residual_softmax_join(normalizers[1], normalizers[3]));
    const float reciprocal = precise::divide(1.0f, norm.y);
    for (uint source = 0; source < p.sources; ++source)
        weight[source] = precise::exp(logits[source] - norm.x) * reciprocal;
    for (uint i = tid; i < 2304u; i += 128u) {
        float sums[4] = {};
        for (uint source = 0; source < p.sources; ++source) {
            const bool final = source + 1u == p.sources;
            const float x = float(inputs[source][i]) + (final && p.add_last ? float(add[i]) : 0.0f);
            sums[source % 4u] = fma(x * inv[source], weight[source], sums[source % 4u]);
        }
        const float mixed = (sums[0] + sums[2]) + (sums[1] + sums[3]);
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
    uint2 group [[threadgroup_position_in_grid]],
    uint tid [[thread_index_in_threadgroup]]
) {
    threadgroup float partial[4], scores[8], weights[8], mixed[4096];
    const uint row = group.x;
    query += ulong(group.y) * p.width;
    output += ulong(group.y) * p.rows * p.width * (p.normalize ? 2u : 4u);
    const ulong base = ulong(row) * p.width;
    threadgroup float segment_sums[36];
    if (p.ordered_reductions && p.width == 2304u && p.rows <= 128u) {
        antfly_residual_ordered_2304(blocks + base, last + base, p.add_last ? add + base : last + base,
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
