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

// Two neighboring query rows share input K and V loads. Float4 components
// represent independent attention streams, one for each (row, head) pair.
kernel void replay_paged_f16_adjacent_rows(
    device const float *query [[buffer(0)]],
    device const uchar *encoded_key [[buffer(1)]],
    device const uchar *value_bytes [[buffer(2)]],
    device const uint *page_table [[buffer(3)]],
    device float *output [[buffer(5)]],
    constant antfly_paged_attention_1x_params &p [[buffer(6)]],
    threadgroup float4 *workspace [[threadgroup(0)]],
    uint tid [[thread_index_in_threadgroup]],
    ushort lane [[thread_index_in_simdgroup]],
    ushort subgroup [[simdgroup_index_in_threadgroup]],
    uint2 group [[threadgroup_position_in_grid]]) {
    constexpr uint width = 256u;
    constexpr uint lanes = 32u;
    constexpr uint groups = width / lanes;
    constexpr float invalid = -3.402823466e+38f;
    const uint row = 2u * group.x;
    const uint next = min(row + 1u, p.q_len - 1u);
    const uint2 position = p.query_position_offset + uint2(row, next);
    const uint2 delta = position - p.kv_position_offset;
    const uint2 end = select(uint2(0), uint2(min(ulong2(p.kv_tokens), ulong2(delta) + 1ul)),
                             position >= p.kv_position_offset);
    const uint2 begin = select(uint2(0), min(end, delta - p.sliding_window + 1u),
                               delta >= p.sliding_window);
    // The control aligns each row to 256 positions for its denominator tree.
    // Aligning the union inserts only whole strides of zeros for either row.
    const uint aligned = (begin.x / width) * width;
    const uint span = end.y - aligned;
    threadgroup float4 *weights = workspace;
    threadgroup float4 *partial = weights + span;
#if defined(A4B_REPLAY_SEPARATE_MAX_SCRATCH)
    threadgroup float4 max_partial[groups];
#else
    threadgroup float4 *max_partial = partial;
#endif
#if !defined(A4B_REPLAY_PAGE_VALUES)
    threadgroup uint *physical = reinterpret_cast<threadgroup uint *>(partial + width);
#endif
    const uint kv_head = group.y * width;
    const uint q0 = (row * p.num_heads + 2u * group.y) * width;
    const uint q1 = (next * p.num_heads + 2u * group.y) * width;
    const float scale = rsqrt(float(width));

    float4 q[8];
    for (uint part = 0; part < 8u; ++part) {
        const uint d = uint(lane) + part * lanes;
        q[part] = float4(query[q0 + d], query[q0 + width + d],
                         query[q1 + d], query[q1 + width + d]);
    }
#if defined(A4B_REPLAY_FUSED_MAX)
    float4 largest = invalid;
#endif
#if defined(A4B_REPLAY_SKIP_MASKED_SCORE_GROUPS)
    // Initialize the aligned prefix for the unchanged denominator tree.
    // None of these groups can contribute a K dot for either query row.
    const uint score_begin = (begin.x / groups) * groups;
    if (aligned + tid < score_begin) weights[tid] = float4(invalid);
#else
    const uint score_begin = aligned;
#endif
#if defined(A4B_REPLAY_INTERLEAVED_KEY_DOTS)
    // Keep independent key dots in flight while retaining the original
    // dimension order and SIMD reduction for each of the four query streams.
    constexpr uint key_batch = A4B_REPLAY_INTERLEAVED_KEY_DOTS;
    for (uint base = score_begin; base < end.y; base += groups * key_batch) {
        uint tokens[key_batch];
        bool2 visibility[key_batch];
        float4 sums[key_batch];
        #pragma unroll
        for (uint i = 0; i < key_batch; ++i) {
            const uint key = base + subgroup + i * groups;
            visibility[i] = (key >= begin) & (key < end);
            tokens[i] = any(visibility[i]) ? antfly_paged_attention_1x_page_token(page_table, p, key) : 0xffffffffu;
            sums[i] = 0.0f;
        }
        #pragma unroll
        for (uint part = 0; part < 8u; ++part) {
            #pragma unroll
            for (uint i = 0; i < key_batch; ++i) {
                if (tokens[i] != 0xffffffffu) {
                    const device half *k = reinterpret_cast<const device half *>(
                        encoded_key + tokens[i] * p.key_row_bytes) + kv_head;
                    sums[i] += q[part] * float(k[uint(lane) + part * lanes]);
                }
            }
        }
        #pragma unroll
        for (uint i = 0; i < key_batch; ++i) {
            const uint key = base + subgroup + i * groups;
            const float4 sum = sums[i];
            const float4 scores = float4(simd_sum(sum.x), simd_sum(sum.y), simd_sum(sum.z), simd_sum(sum.w)) * scale;
            if (lane != 0u || key >= end.y) continue;
            const bool4 valid = visibility[i].xxyy & isfinite(scores) & (tokens[i] != 0xffffffffu);
            const float4 finite_scores = select(float4(invalid), scores, valid);
            weights[key - aligned] = finite_scores;
#if defined(A4B_REPLAY_FUSED_MAX)
            largest = max(largest, finite_scores);
#endif
#if !defined(A4B_REPLAY_PAGE_VALUES)
            const uint mapped = tokens[i] == 0xffffffffu ? 0u : tokens[i];
#if defined(A4B_REPLAY_VALUE_OFFSETS)
            physical[key - aligned] = mapped * p.v_row_stride;
#else
            physical[key - aligned] = mapped;
#endif
#endif
        }
    }
#else
    for (uint base = score_begin; base < end.y; base += groups) {
        const uint key = base + subgroup;
        const bool2 visible = (key >= begin) & (key < end);
        const uint token = any(visible) ? antfly_paged_attention_1x_page_token(page_table, p, key) : 0xffffffffu;
        float4 sum = 0.0f;
        if (token != 0xffffffffu) {
            const device half *k = reinterpret_cast<const device half *>(
                encoded_key + token * p.key_row_bytes) + kv_head;
            for (uint part = 0; part < 8u; ++part)
                sum += q[part] * float(k[uint(lane) + part * lanes]);
        }
        const float4 scores = float4(simd_sum(sum.x), simd_sum(sum.y), simd_sum(sum.z), simd_sum(sum.w)) * scale;
        if (lane == 0u && key < end.y) {
            const bool4 valid = visible.xxyy & isfinite(scores) & (token != 0xffffffffu);
#if defined(A4B_REPLAY_FUSED_MAX)
            const float4 finite_scores = select(float4(invalid), scores, valid);
            weights[key - aligned] = finite_scores;
            largest = max(largest, finite_scores);
#else
            weights[key - aligned] = select(float4(invalid), scores, valid);
#endif
#if !defined(A4B_REPLAY_PAGE_VALUES)
            const uint mapped = token == 0xffffffffu ? 0u : token;
#if defined(A4B_REPLAY_VALUE_OFFSETS)
            physical[key - aligned] = mapped * p.v_row_stride;
#else
            physical[key - aligned] = mapped;
#endif
#endif
        }
    }
#endif
#if !defined(A4B_REPLAY_FUSED_MAX)
    threadgroup_barrier(mem_flags::mem_threadgroup);

    float4 largest = invalid;
    for (uint key = tid; key < span; key += width)
        largest = max(largest, weights[key]);
    largest = float4(simd_max(largest.x), simd_max(largest.y), simd_max(largest.z), simd_max(largest.w));
#endif
    if (lane == 0u) max_partial[subgroup] = largest;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float4 local = uint(lane) < groups ? max_partial[lane] : float4(invalid);
    const float4 best = float4(simd_max(local.x), simd_max(local.y), simd_max(local.z), simd_max(local.w));
#if !defined(A4B_REPLAY_SEPARATE_MAX_SCRATCH)
    threadgroup_barrier(mem_flags::mem_threadgroup);
#endif

    uint first_weight = tid;
#if defined(A4B_REPLAY_SKIP_MASKED_SOFTMAX)
    // The masked prefix contributes only +0. Advance each lane by a full
    // stride so all surviving terms keep their original addition order.
    if (tid < begin.x - aligned) first_weight += width;
#endif
    float4 sum = 0.0f;
    for (uint key = first_weight; key < span; key += width) {
        const float4 scores = weights[key];
        // Substitute a finite input before exp to avoid NaNs on wholly masked rows.
        const bool4 valid = (best > -3.0e+38f) & (scores > -3.0e+38f);
        const float4 probability = exp(select(float4(0.0f), scores - best, valid));
        const float4 w = select(float4(0.0f), probability, valid & isfinite(probability));
        weights[key] = w;
        sum += w;
    }
    partial[tid] = sum;
    threadgroup_barrier(mem_flags::mem_threadgroup);
#if defined(A4B_REPLAY_GATHER_DENOMINATOR)
    if (subgroup == 0u) {
        // Reproduce the 128, 64, and 32 lane-pairing steps without
        // publishing their intermediate sums to the threadgroup.
        const float4 even = (partial[lane] + partial[lane + 4u * lanes]) +
            (partial[lane + 2u * lanes] + partial[lane + 6u * lanes]);
        const float4 odd = (partial[lane + lanes] + partial[lane + 5u * lanes]) +
            (partial[lane + 3u * lanes] + partial[lane + 7u * lanes]);
        float4 s = even + odd;
#else
    for (uint stride = width >> 1u; stride >= lanes; stride >>= 1u) {
        if (tid < stride) partial[tid] += partial[tid + stride];
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    if (subgroup == 0u) {
        float4 s = partial[lane];
#endif
        for (ushort stride = 16u; stride != 0u; stride >>= 1u)
            s += float4(simd_shuffle_down(s.x, stride), simd_shuffle_down(s.y, stride),
                        simd_shuffle_down(s.z, stride), simd_shuffle_down(s.w, stride));
        if (lane == 0u) partial[0] = s;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float4 denominator = partial[0];
    const float4 reciprocal = select(float4(0.0f), 1.0f / denominator, denominator > 0.0f);
    for (uint key = first_weight; key < span; key += width) weights[key] *= reciprocal;
    threadgroup_barrier(mem_flags::mem_threadgroup);

#if defined(A4B_REPLAY_VECTOR_VALUE_DIMENSIONS)
    // One lane walks the same chronological weights for neighboring value
    // dimensions. The vector load shares the address and score reads, while
    // each dimension retains its own FP32 multiply/add chain.
    constexpr uint dimensions = A4B_REPLAY_VECTOR_VALUE_DIMENSIONS;
#if A4B_REPLAY_VECTOR_VALUE_DIMENSIONS == 2
    using ValueVector = half2;
#elif A4B_REPLAY_VECTOR_VALUE_DIMENSIONS == 4
    using ValueVector = half4;
#else
#error Unsupported value vector
#endif
    if (tid >= width / dimensions) return;
    const uint d = tid * dimensions;
    const device ValueVector *v = reinterpret_cast<const device ValueVector *>(
        reinterpret_cast<const device half *>(value_bytes) + kv_head + d);
#if defined(A4B_REPLAY_VALUE_OFFSETS)
    const uint value_stride = 1u;
#else
    const uint value_stride = p.v_row_stride;
#endif
#if defined(A4B_REPLAY_LOAD_EIGHT_VALUES)
    constexpr uint value_batch = 8u;
#else
    constexpr uint value_batch = 4u;
#endif
    float4 result[dimensions];
    for (uint part = 0u; part < dimensions; ++part) result[part] = 0.0f;
    uint key = begin.x - aligned;
    for (; key + value_batch <= span; key += value_batch) {
        ValueVector values[value_batch];
        #pragma unroll
        for (uint j = 0u; j < value_batch; ++j)
            values[j] = v[(physical[key + j] * value_stride) / dimensions];
        #pragma unroll
        for (uint j = 0u; j < value_batch; ++j) {
            const float4 w = weights[key + j];
            #pragma unroll
            for (uint part = 0u; part < dimensions; ++part)
                result[part] += w * select(float4(float(values[j][part])), float4(0.0f), w == 0.0f);
        }
    }
    for (; key < span; ++key) {
        const ValueVector values = v[(physical[key] * value_stride) / dimensions];
        const float4 w = weights[key];
        #pragma unroll
        for (uint part = 0u; part < dimensions; ++part)
            result[part] += w * select(float4(float(values[part])), float4(0.0f), w == 0.0f);
    }
    #pragma unroll
    for (uint part = 0u; part < dimensions; ++part) {
        output[q0 + d + part] = result[part].x;
        output[q0 + width + d + part] = result[part].y;
        if (next != row) {
            output[q1 + d + part] = result[part].z;
            output[q1 + width + d + part] = result[part].w;
        }
    }
#else
    const device half *v = reinterpret_cast<const device half *>(value_bytes) + kv_head + tid;
    float4 result = 0.0f;
#if defined(A4B_REPLAY_PAGE_VALUES)
    for (uint first = begin.x; first < end.y;) {
        const uint page_end = first + (p.page_size - first % p.page_size);
        const uint last = p.contiguous_blocks != 0u ? end.y : min(page_end, end.y);
        const uint token = antfly_paged_attention_1x_page_token(page_table, p, first);
        const bool mapped = token != 0xffffffffu;
        const device half *page = v + (mapped ? token * p.v_row_stride : 0u);
        uint key = first;
        for (; key + 4u <= last; key += 4u) {
            float values[4];
            for (uint j = 0; j < 4u; ++j)
                values[j] = mapped ? float(page[(key - first + j) * p.v_row_stride]) : 0.0f;
            for (uint j = 0; j < 4u; ++j) {
                const float4 w = weights[key + j - aligned];
                result += w * select(float4(values[j]), float4(0.0f), w == 0.0f);
            }
        }
        for (; key < last; ++key) {
            const float value = mapped ? float(page[(key - first) * p.v_row_stride]) : 0.0f;
            const float4 w = weights[key - aligned];
            result += w * select(float4(value), float4(0.0f), w == 0.0f);
        }
        first = last;
    }
#else
    uint key = begin.x - aligned;
#if defined(A4B_REPLAY_VALUE_OFFSETS)
    const uint stride = 1u;
#else
    const uint stride = p.v_row_stride;
#endif
#if defined(A4B_REPLAY_LOAD_EIGHT_VALUES)
    constexpr uint value_batch = 8u;
#else
    constexpr uint value_batch = 4u;
#endif
    for (; key + value_batch <= span; key += value_batch) {
        float values[value_batch];
        for (uint j = 0; j < value_batch; ++j) values[j] = float(v[physical[key + j] * stride]);
        for (uint j = 0; j < value_batch; ++j) {
            const float4 w = weights[key + j];
            result += w * select(float4(values[j]), float4(0.0f), w == 0.0f);
        }
    }
    for (; key < span; ++key) {
        const float4 w = weights[key];
        const float value = float(v[physical[key] * stride]);
        result += w * select(float4(value), float4(0.0f), w == 0.0f);
    }
#endif
    output[q0 + tid] = result.x;
    output[q0 + width + tid] = result.y;
    if (next != row) {
        output[q1 + tid] = result.z;
        output[q1 + width + tid] = result.w;
    }
#endif
}
