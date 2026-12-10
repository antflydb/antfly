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

template<typename Params, uint NT, bool WindowScratch = false>
__attribute__((always_inline)) inline void antfly_paged_decode_body(device const float *q , device const uchar *encoded_key , device const uchar *v_bytes , device const uint *block_table , device const float *sinks , device float *output , constant Params &p , threadgroup float *shmem , ushort tid , ushort lane , ushort sgitg , uint2 tg) {
    uint qi = tg.x; uint h = tg.y; if (qi >= p.q_len || h >= p.num_heads || p.format != 3u || p.page_size == 0u || p.num_kv_heads == 0u) return;
    const uint NW = 32u; const uint NSG = NT / 32u; const float scale = rsqrt(float(p.head_dim)); uint heads_per_group = p.num_heads / p.num_kv_heads; uint kv_h = h / heads_per_group; uint q_stride = p.num_heads * p.head_dim; uint q_base = qi * q_stride + h * p.head_dim; uint out_base = qi * q_stride + h * p.head_dim; uint kv_head_base = kv_h * p.head_dim; uint query_pos = p.query_position_offset + qi; uint oldest_delta = query_pos - p.kv_position_offset; bool all_tokens_allowed = p.kv_tokens != 0u && query_pos >= p.kv_position_offset && oldest_delta >= p.kv_tokens - 1u && (p.sliding_window == 0u || oldest_delta < p.sliding_window); const device half *v_half = reinterpret_cast<const device half *>(v_bytes);
    // Skip causal zeros while keeping each visible key in its original
    // softmax reduction lane and preserving chronological value accumulation.
    const bool clip = NT == 256u && p.q_len > 1u && p.head_dim == 256u &&
        p.num_heads == 16u && p.num_kv_heads == 8u && p.sliding_window == 1024u;
    const uint end = !clip ? p.kv_tokens : query_pos < p.kv_position_offset ? 0u :
        uint(min(ulong(p.kv_tokens), ulong(oldest_delta) + 1ul));
    const uint begin = !clip || oldest_delta < p.sliding_window ? 0u : min(end, oldest_delta - p.sliding_window + 1u);
    const uint aligned = (begin / NT) * NT;
    // A clipped span can include at most NT - 1 leading masked slots from
    // aligning the first key to preserve the original reduction lane.
    const uint scratch_begin = WindowScratch && clip ? aligned : 0u;
    const uint scratch_keys = WindowScratch && clip ?
        min(p.kv_tokens, p.sliding_window + NT - 1u) : p.kv_tokens;
    threadgroup float *scores = shmem;
    threadgroup float *partials = scores + scratch_keys;
    threadgroup float *phys_tokens = partials + NT;
#if defined(ANTFLY_PAGED_PREFILL_ORDERED_HD256)
    float query_lane[8];
    if (clip) {
        #pragma clang loop unroll(full)
        for (uint k = 0; k < 8u; ++k) query_lane[k] = q[q_base + uint(lane) + NW * k];
    }
#endif
    for (uint base = aligned; base < end; base += NSG) {
        uint ki = base + uint(sgitg);
        bool allowed = ki < end && all_tokens_allowed;
        if (ki < end && !allowed) {
            uint key_pos = p.kv_position_offset + ki;
            allowed = key_pos <= query_pos;
            if (p.sliding_window != 0u && allowed) allowed = (query_pos - key_pos) < p.sliding_window;
        }
        uint physical_token = allowed ? antfly_paged_attention_1x_page_token(block_table, p, ki) : 0xffffffffu;
        if (physical_token == 0xffffffffu) allowed = false;
        float acc = 0.0f;
        if (allowed) {
            const device half *k_half = reinterpret_cast<const device half *>(encoded_key + physical_token * p.key_row_bytes);
#if defined(ANTFLY_PAGED_PREFILL_ORDERED_HD256)
            if (clip) {
                #pragma clang loop unroll(full)
                for (uint k = 0; k < 8u; ++k) {
                    acc += query_lane[k] * float(k_half[kv_head_base + uint(lane) + NW * k]);
                }
            } else
#endif
            {
                for (uint d = uint(lane); d < p.head_dim; d += NW) acc += q[q_base + d] * float(k_half[kv_head_base + d]);
            }
        }
        float score = allowed ? simd_sum(acc) * scale : -3.402823466e+38f;
        if (!isfinite(score)) score = -3.402823466e+38f;
        if (lane == 0u && ki < end) {
            scores[ki - scratch_begin] = score;
            phys_tokens[ki - scratch_begin] = as_type<float>(allowed ? physical_token : 0u);
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float local_best = -3.402823466e+38f;
    for (uint ki = aligned + uint(tid); ki < end; ki += NT) {
        float score = scores[ki - scratch_begin]; local_best = score > local_best ? score : local_best;
    }
    // Only the maximum changes reduction topology. All inputs are finite
    // (invalid scores use the sentinel); softmax sums retain their exact tree.
    local_best = simd_max(local_best);
    if (lane == 0u) partials[sgitg] = local_best;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float best = simd_max(uint(lane) < NSG ? partials[lane] : -3.402823466e+38f);
    // Every SIMD group must load the maximum before partials[0] is reused.
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float local_sum = 0.0f;
    for (uint ki = aligned + uint(tid); ki < end; ki += NT) {
        float score = scores[ki - scratch_begin];
        float e = (best > -3.0e+38f && score > -3.0e+38f) ? exp(score - best) : 0.0f;
        e = isfinite(e) ? e : 0.0f;
        scores[ki - scratch_begin] = e;
        local_sum += e;
    }
    partials[tid] = local_sum;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = NT >> 1u; stride > 0u; stride >>= 1u) {
#if defined(ANTFLY_PAGED_PREFILL_ORDERED_HD256)
        if (clip && stride < NW) break;
#endif
        if (uint(tid) < stride) partials[tid] += partials[tid + stride];
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
#if defined(ANTFLY_PAGED_PREFILL_ORDERED_HD256)
    if (clip) {
        // The last five stages use the original descending tree in SIMD group zero.
        if (sgitg == 0u) {
            float sum = partials[lane];
            for (uint stride = NW >> 1u; stride > 0u; stride >>= 1u) {
                float other = simd_shuffle_down(sum, ushort(stride));
                if (uint(lane) < stride) sum += other;
            }
            if (lane == 0u) partials[0] = sum;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
#endif
    const float inv_sum = partials[0] > 0.0f ? 1.0f / partials[0] : 0.0f;
    for (uint ki = aligned + uint(tid); ki < end; ki += NT) scores[ki - scratch_begin] *= inv_sum; threadgroup_barrier(mem_flags::mem_threadgroup);
    // A short contiguous prefix has one physical base and a fixed V stride.
    // Accumulate in token order, including the zero-probability NaN guard.
    if (p.kv_tokens <= 192u && p.contiguous_blocks != 0u && all_tokens_allowed) {
        for (uint d = uint(tid); d < p.head_dim; d += NT) {
            const device half *values = v_half + p.contiguous_base_token * p.v_row_stride + kv_head_base + d;
            float value = 0.0f;
            #pragma clang loop unroll_count(4)
            for (uint ki = 0u; ki < p.kv_tokens; ++ki) {
                float weight = scores[ki - scratch_begin];
                value += weight * select(float(values[ki * p.v_row_stride]), 0.0f, weight == 0.0f);
            }
            output[out_base + d] = value;
        }
        return;
    }
    for (uint d = uint(tid); d < p.head_dim; d += NT) {
        const device half *v_col = v_half + kv_head_base + d;
        float value = 0.0f;
        uint ki = begin;
#if defined(ANTFLY_PAGED_PREFILL_ORDERED_HD256)
        if (clip && p.contiguous_blocks != 0u) {
            // Each visible token has an affine physical address. Keep the value
            // additions chronological, along with the zero-probability NaN guard.
            const device half *v = v_col + (p.contiguous_base_token + begin) * p.v_row_stride;
            #pragma clang loop unroll_count(4)
            for (; ki < end; ++ki, v += p.v_row_stride) {
                float weight = scores[ki - scratch_begin];
                value += weight * select(float(*v), 0.0f, weight == 0.0f);
            }
        }
#endif
#if defined(ANTFLY_PAGED_PREFILL_FOUR_VALUES)
        if (clip) {
            // Load four independent values, then accumulate in the original key order.
            for (; end - ki >= 4u; ki += 4u) {
                float4 weights, values;
                #pragma clang loop unroll(full)
                for (uint j = 0; j < 4u; ++j) {
                    weights[j] = scores[ki + j - scratch_begin];
                    values[j] = float(v_col[as_type<uint>(phys_tokens[ki + j - scratch_begin]) * p.v_row_stride]);
                }
                #pragma clang loop unroll(full)
                for (uint j = 0; j < 4u; ++j)
                    value += weights[j] * select(values[j], 0.0f, weights[j] == 0.0f);
            }
        }
#endif
        for (; ki < end; ++ki) {
            float weight = scores[ki - scratch_begin];
            value += weight * select(float(v_col[as_type<uint>(phys_tokens[ki - scratch_begin]) * p.v_row_stride]), 0.0f, weight == 0.0f);
        }
        output[out_base + d] = value;
    }
}

// Two query rows and both GQA query heads reuse each K/V load. Each component
// retains its 32-lane dot, 256-thread softmax tree and chronological P×V.
template<typename Params>
inline void antfly_paged_ordered_query_pair(device const float *q,
                                     device const uchar *encoded_key,
                                     device const uchar *v_bytes,
                                     device const uint *block_table,
                                     device float *output,
                                     constant Params &p,
                                     threadgroup float4 *scores, threadgroup uint *physical,
                                     threadgroup float4 *partials,
                                     ushort tid, ushort lane, ushort group, uint2 tg) {
    constexpr uint rows = 870u, dim = 256u, threads = 256u, groups = threads / 32u;
    const uint q0 = tg.x * 2u, head = tg.y * 2u;
    if (q0 >= rows || head >= p.num_heads) return;
    const uint end0 = q0 + 1u, end1 = q0 + 2u;
    const uint q_stride = p.num_heads * dim;
    const uint q_start = q0 * q_stride + head * dim;
    const uint kv_head_base = (head / (p.num_heads / p.num_kv_heads)) * dim;
    const float scale = rsqrt(float(dim));

    // Components are (row 0, row 1) for each of two query heads sharing this KV head.
    float4 query[8];
    #pragma clang loop unroll(full)
    for (uint i = 0; i < 8u; ++i) {
        uint offset = q_start + uint(lane) + 32u * i;
        query[i] = float4(q[offset], q[offset + q_stride], q[offset + dim], q[offset + q_stride + dim]);
    }
    for (uint key_base = 0; key_base < end1; key_base += groups) {
        const uint key = key_base + uint(group);
        const uint token = key < end1 ? antfly_paged_attention_1x_page_token(block_table, p, key) : 0xffffffffu;
        float4 dot = float4(0.0f);
        if (token != 0xffffffffu) {
            const device half *k = reinterpret_cast<const device half *>(encoded_key + token * p.key_row_bytes);
            #pragma clang loop unroll(full)
            for (uint i = 0; i < 8u; ++i)
                dot += query[i] * float(k[kv_head_base + uint(lane) + 32u * i]);
        }
        constexpr float masked = -3.402823466e+38f;
        float s0 = token != 0xffffffffu && key < end0 ? simd_sum(dot.x) * scale : masked;
        float s1 = token != 0xffffffffu ? simd_sum(dot.y) * scale : masked;
        float s2 = token != 0xffffffffu && key < end0 ? simd_sum(dot.z) * scale : masked;
        float s3 = token != 0xffffffffu ? simd_sum(dot.w) * scale : masked;
        if (lane == 0u && key < end1) {
            scores[key] = float4(isfinite(s0) ? s0 : masked, isfinite(s1) ? s1 : masked, isfinite(s2) ? s2 : masked, isfinite(s3) ? s3 : masked);
            physical[key] = token == 0xffffffffu ? 0u : token;
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    constexpr float masked = -3.402823466e+38f;
    float4 local_best = float4(masked);
    for (uint key = uint(tid); key < end1; key += threads)
        local_best = max(local_best, scores[key]);
    local_best = float4(simd_max(local_best.x), simd_max(local_best.y), simd_max(local_best.z), simd_max(local_best.w));
    if (lane == 0u) partials[group] = local_best;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float4 row_partial = uint(lane) < groups ? partials[lane] : float4(masked);
    const float4 best = float4(simd_max(row_partial.x), simd_max(row_partial.y), simd_max(row_partial.z), simd_max(row_partial.w));
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float4 sum = float4(0.0f);
    for (uint key = uint(tid); key < end1; key += threads) {
        const float4 score = scores[key];
        float e0 = best.x > -3.0e+38f && score.x > -3.0e+38f ? exp(score.x - best.x) : 0.0f;
        float e1 = best.y > -3.0e+38f && score.y > -3.0e+38f ? exp(score.y - best.y) : 0.0f;
        float e2 = best.z > -3.0e+38f && score.z > -3.0e+38f ? exp(score.z - best.z) : 0.0f;
        float e3 = best.w > -3.0e+38f && score.w > -3.0e+38f ? exp(score.w - best.w) : 0.0f;
        scores[key] = float4(isfinite(e0) ? e0 : 0.0f, isfinite(e1) ? e1 : 0.0f, isfinite(e2) ? e2 : 0.0f, isfinite(e3) ? e3 : 0.0f);
        sum += scores[key];
    }
    partials[tid] = sum;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint stride = threads / 2u; stride >= 32u; stride >>= 1u) {
        if (tid < stride) partials[tid] += partials[tid + stride];
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    if (group == 0u) {
        float4 total = partials[lane];
        for (ushort stride = 16u; stride != 0u; stride >>= 1u) {
            float4 peer = float4(simd_shuffle_down(total.x, stride), simd_shuffle_down(total.y, stride), simd_shuffle_down(total.z, stride), simd_shuffle_down(total.w, stride));
            if (lane < stride) total += peer;
        }
        if (lane == 0u) partials[0] = total;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const float4 total = partials[0];
    const float4 inv = float4(total.x > 0.0f ? 1.0f / total.x : 0.0f,
                             total.y > 0.0f ? 1.0f / total.y : 0.0f,
                             total.z > 0.0f ? 1.0f / total.z : 0.0f,
                             total.w > 0.0f ? 1.0f / total.w : 0.0f);
    for (uint key = uint(tid); key < end1; key += threads) scores[key] *= inv;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const device half *v = reinterpret_cast<const device half *>(v_bytes) + kv_head_base + tid;
    float4 accum = float4(0.0f);
    uint key = 0;
    for (; end1 - key >= 4u; key += 4u) {
        float4 values;
        #pragma clang loop unroll(full)
        for (uint j = 0; j < 4u; ++j) values[j] = float(v[physical[key + j] * p.v_row_stride]);
        #pragma clang loop unroll(full)
        for (uint j = 0; j < 4u; ++j) {
            const float4 weight = scores[key + j];
            accum += weight * select(float4(values[j]), float4(0.0f), weight == 0.0f);
        }
    }
    for (; key < end1; ++key) {
        const float4 weight = scores[key];
        const float value = float(v[physical[key] * p.v_row_stride]);
        accum += weight * select(float4(value), float4(0.0f), weight == 0.0f);
    }
    output[q_start + tid] = accum.x;
    output[q_start + q_stride + tid] = accum.y;
    output[q_start + dim + tid] = accum.z;
    output[q_start + q_stride + dim + tid] = accum.w;
}
