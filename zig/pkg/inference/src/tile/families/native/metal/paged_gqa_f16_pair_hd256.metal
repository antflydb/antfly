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

// Two SIMD groups share the K and V loads for a pair of query heads.
// The merge kernel consumes the usual split-innermost partials and normalizers.
inline void paged_gqa_f16_pair_hd256_stage(
    device const float *query, device const uchar *key_bytes, device const uchar *value_bytes,
    device const uint *pages, device float4 *partials, constant antfly_metal_paged_attention_params &p,
    constant antfly_metal_decode_gqa_split_params &schedule, threadgroup char *scratch,
    uint tid, uint lane, uint simd, uint kv_head, uint split) {
    threadgroup float *scores = (threadgroup float *)scratch;
    threadgroup half *probabilities = (threadgroup half *)(scores + 64);
    threadgroup uint *physical = (threadgroup uint *)(probabilities + 64);
    threadgroup float *correction = (threadgroup float *)(physical + 32);
    const device half *keys = (const device half *)key_bytes;
    const device half *values = (const device half *)value_bytes;
    const uint head = kv_head * 2;
    const uint column = lane * 8;
    const device packed_float4 *qa = (const device packed_float4 *)(query + head * 256 + column);
    const device packed_float4 *qb = (const device packed_float4 *)(query + (head + 1) * 256 + column);
    const float4 qa0 = float4(half4(float4(qa[0]) * 0.0625f)), qa1 = float4(half4(float4(qa[1]) * 0.0625f));
    const float4 qb0 = float4(half4(float4(qb[0]) * 0.0625f)), qb1 = float4(half4(float4(qb[1]) * 0.0625f));
    float4 accum_a = 0, accum_b = 0;
    float maximum = -FLT_MAX, mass = 0;
    for (uint first = split * 32; first < p.kv_tokens; first += schedule.split_count * 32) {
        if (tid < 32) {
            const uint key = first + tid;
            const uint pos = p.kv_position_offset + key;
            physical[tid] = key < p.kv_tokens && pos <= p.query_position_offset &&
                p.query_position_offset - pos < 1024 ? antfly_attention_page_token(pages, p, key) : ~0u;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint t = simd; t < 32; t += 2) {
            float2 dots = -FLT_MAX;
            if (physical[t] != ~0u) {
                const device packed_half4 *key = (const device packed_half4 *)(keys + ulong(physical[t]) * 2048 + kv_head * 256 + column);
                const float4 a = float4(half4(key[0])), b = float4(half4(key[1]));
                dots.x = simd_sum(dot(a, qa0) + dot(b, qa1));
                dots.y = simd_sum(dot(a, qb0) + dot(b, qb1));
            }
            if (lane == 0) {
                scores[t] = isfinite(dots.x) ? dots.x : -FLT_MAX;
                scores[32 + t] = isfinite(dots.y) ? dots.y : -FLT_MAX;
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        const float score = scores[simd * 32 + lane];
        const float next = max(maximum, simd_max(score));
        const float weight = score > -3e38f ? exp(score - next) : 0;
        const float rescale = maximum > -3e38f ? exp(maximum - next) : 0;
        probabilities[simd * 32 + lane] = half(weight);
        mass = mass * rescale + simd_sum(weight);
        maximum = next;
        if (lane == 0) correction[simd] = rescale;
        threadgroup_barrier(mem_flags::mem_threadgroup);
        accum_a *= correction[0];
        accum_b *= correction[1];
        for (uint t = 0; t < 32; ++t) {
            if (physical[t] != ~0u) {
                const device packed_half4 *row = (const device packed_half4 *)(values + ulong(physical[t]) * 2048 + kv_head * 256);
                const float4 value = float4(half4(row[tid]));
                accum_a += value * float(probabilities[t]);
                accum_b += value * float(probabilities[32 + t]);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    partials[(head * 64 + tid) * schedule.split_count + split] = accum_a;
    partials[((head + 1) * 64 + tid) * schedule.split_count + split] = accum_b;
    if (lane == 0) {
        device float *stats = (device float *)(partials + 16 * 64 * schedule.split_count);
        stats[((head + simd) * 2) * schedule.split_count + split] = mass;
        stats[((head + simd) * 2 + 1) * schedule.split_count + split] = maximum;
    }
}
