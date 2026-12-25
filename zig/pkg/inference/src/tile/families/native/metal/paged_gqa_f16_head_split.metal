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

// One SIMD group serves one query head over one split of the keys. A lane
// owns HD / 32 columns of the head and, within a block of 32 keys, the score
// and probability of one key. Scores, the online softmax and the value sums
// stay in registers: a threadgroup has no barrier and no scratch.
// The merge kernel consumes the usual split-innermost partials and normalizers.
template<uint HD> inline void paged_gqa_f16_head_split_stage(
    device const float *query, device const uchar *key_bytes, device const uchar *value_bytes,
    device const uint *pages, device float4 *partials, constant antfly_metal_paged_attention_params &p,
    constant antfly_metal_decode_gqa_split_params &schedule, ushort lane, uint qi, uint head, uint split) {
    constexpr uint E4 = HD / 128;
    const uint split_count = schedule.split_count;
    if (p.head_dim != HD || qi >= p.q_len || head >= p.num_heads || split >= split_count || p.num_kv_heads == 0) return;
    const uint kv_head = head / (p.num_heads / p.num_kv_heads);
    const ulong row_halfs = p.num_kv_heads * HD;
    const uint column = uint(lane) * (HD / 32);
    const float scale = rsqrt(float(HD));
    const uint qh = qi * p.num_heads + head;
    const device packed_float4 *q4 = (const device packed_float4 *)(query + qh * HD + column);
    const device half *keys = (const device half *)key_bytes + kv_head * HD + column;
    const device half *values = (const device half *)value_bytes + kv_head * HD + column;
    float4 qv[E4], accum[E4];
    for (uint i = 0; i < E4; ++i) { qv[i] = float4(half4(float4(q4[i]) * scale)); accum[i] = 0; }
    const uint query_pos = p.query_position_offset + qi;
    float maximum = -3.402823466e+38f, mass = 0;
    for (uint first = split * 32; first < p.kv_tokens; first += split_count * 32) {
        const uint key = first + uint(lane);
        uint physical = key < p.kv_tokens ? antfly_attention_page_token(pages, p, key) : ~0u;
        if (physical != ~0u) {
            const uint key_pos = p.kv_position_offset + key;
            if (key_pos > query_pos || (p.sliding_window != 0 && query_pos - key_pos >= p.sliding_window)) physical = ~0u;
        }
        float score = -3.402823466e+38f;
        for (ushort t = 0; t < 32; ++t) {
            const uint row = simd_broadcast(physical, t);
            if (row == ~0u) continue;
            const device packed_half4 *k = (const device packed_half4 *)(keys + ulong(row) * row_halfs);
            float sum = 0;
            for (uint i = 0; i < E4; ++i) sum += dot(float4(half4(k[i])), qv[i]);
            sum = simd_sum(sum);
            if (lane == t && isfinite(sum)) score = sum;
        }
        const float next = max(maximum, simd_max(score));
        float correction = 1, weight = 0;
        if (next > -3.0e+38f) {
            correction = maximum > -3.0e+38f ? exp(maximum - next) : 0;
            weight = score > -3.0e+38f ? exp(score - next) : 0;
        }
        mass = mass * correction + simd_sum(weight);
        maximum = next;
        for (uint i = 0; i < E4; ++i) accum[i] *= correction;
        for (ushort t = 0; t < 32; ++t) {
            const float w = simd_broadcast(weight, t);
            if (w == 0) continue;
            const device packed_half4 *v = (const device packed_half4 *)(values + ulong(simd_broadcast(physical, t)) * row_halfs);
            for (uint i = 0; i < E4; ++i) accum[i] += float4(half4(v[i])) * w;
        }
    }
    const uint hd4 = HD / 4;
    for (uint i = 0; i < E4; ++i) partials[(qh * hd4 + uint(lane) * E4 + i) * split_count + split] = accum[i];
    if (lane == 0) {
        device float *stats = (device float *)(partials + p.q_len * p.num_heads * hd4 * split_count);
        stats[qh * (2 * split_count) + split] = mass;
        stats[qh * (2 * split_count) + split_count + split] = maximum;
    }
}

// The same stage for a long history: four SIMD groups share one query head
// and split, each walking every fourth block of the split's keys, and merge
// their sums in threadgroup memory. The partials keep the layout above, so
// the merge kernel does not change while four times as many groups run.
template<uint HD> inline void paged_gqa_f16_head_split_wide_stage(
    device const float *query, device const uchar *key_bytes, device const uchar *value_bytes,
    device const uint *pages, device float4 *partials, constant antfly_metal_paged_attention_params &p,
    constant antfly_metal_decode_gqa_split_params &schedule, threadgroup char *scratch,
    ushort lane, ushort simd, uint qi, uint head, uint split) {
    constexpr uint E4 = HD / 128;
    constexpr uint G = 4;
    const uint split_count = schedule.split_count;
    if (p.head_dim != HD || qi >= p.q_len || head >= p.num_heads || split >= split_count || p.num_kv_heads == 0) return;
    const uint kv_head = head / (p.num_heads / p.num_kv_heads);
    const ulong row_halfs = p.num_kv_heads * HD;
    const uint column = uint(lane) * (HD / 32);
    const float scale = rsqrt(float(HD));
    const uint qh = qi * p.num_heads + head;
    const device packed_float4 *q4 = (const device packed_float4 *)(query + qh * HD + column);
    const device half *keys = (const device half *)key_bytes + kv_head * HD + column;
    const device half *values = (const device half *)value_bytes + kv_head * HD + column;
    float4 qv[E4], accum[E4];
    for (uint i = 0; i < E4; ++i) { qv[i] = float4(half4(float4(q4[i]) * scale)); accum[i] = 0; }
    const uint query_pos = p.query_position_offset + qi;
    float maximum = -3.402823466e+38f, mass = 0;
    for (uint first = (split + uint(simd) * split_count) * 32; first < p.kv_tokens; first += split_count * G * 32) {
        const uint key = first + uint(lane);
        uint physical = key < p.kv_tokens ? antfly_attention_page_token(pages, p, key) : ~0u;
        if (physical != ~0u) {
            const uint key_pos = p.kv_position_offset + key;
            if (key_pos > query_pos || (p.sliding_window != 0 && query_pos - key_pos >= p.sliding_window)) physical = ~0u;
        }
        float score = -3.402823466e+38f;
        for (ushort t = 0; t < 32; ++t) {
            const uint row = simd_broadcast(physical, t);
            if (row == ~0u) continue;
            const device packed_half4 *k = (const device packed_half4 *)(keys + ulong(row) * row_halfs);
            float sum = 0;
            for (uint i = 0; i < E4; ++i) sum += dot(float4(half4(k[i])), qv[i]);
            sum = simd_sum(sum);
            if (lane == t && isfinite(sum)) score = sum;
        }
        const float next = max(maximum, simd_max(score));
        float correction = 1, weight = 0;
        if (next > -3.0e+38f) {
            correction = maximum > -3.0e+38f ? exp(maximum - next) : 0;
            weight = score > -3.0e+38f ? exp(score - next) : 0;
        }
        mass = mass * correction + simd_sum(weight);
        maximum = next;
        for (uint i = 0; i < E4; ++i) accum[i] *= correction;
        for (ushort t = 0; t < 32; ++t) {
            const float w = simd_broadcast(weight, t);
            if (w == 0) continue;
            const device packed_half4 *v = (const device packed_half4 *)(values + ulong(simd_broadcast(physical, t)) * row_halfs);
            for (uint i = 0; i < E4; ++i) accum[i] += float4(half4(v[i])) * w;
        }
    }
    threadgroup float *stats = (threadgroup float *)scratch;
    threadgroup float4 *sums = (threadgroup float4 *)(stats + 2 * G);
    if (lane == 0) {
        stats[simd] = maximum;
        stats[G + simd] = mass;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float merged = stats[0];
    for (uint g = 1; g < G; ++g) merged = max(merged, stats[g]);
    const float share = maximum > -3.0e+38f ? exp(maximum - merged) : 0.0f;
    for (uint i = 0; i < E4; ++i) sums[uint(simd) * (HD / 4) + uint(lane) * E4 + i] = accum[i] * share;
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (simd != 0) return;
    const uint hd4 = HD / 4;
    for (uint i = 0; i < E4; ++i) {
        float4 total = sums[uint(lane) * E4 + i];
        for (uint g = 1; g < G; ++g) total += sums[g * hd4 + uint(lane) * E4 + i];
        partials[(qh * hd4 + uint(lane) * E4 + i) * split_count + split] = total;
    }
    if (lane == 0) {
        float total = 0;
        for (uint g = 0; g < G; ++g) total += stats[g] > -3.0e+38f ? stats[G + g] * exp(stats[g] - merged) : 0.0f;
        device float *out = (device float *)(partials + p.q_len * p.num_heads * hd4 * split_count);
        out[qh * (2 * split_count) + split] = total;
        out[qh * (2 * split_count) + split_count + split] = merged;
    }
}

// The wide stage for R query heads that share a key head: one SIMD group
// loads a key or value row once and uses it for each of its R heads, so a
// block is read once for every R heads instead of once a head. Each head's
// scores, online softmax and value sums are the wide stage's own, in the
// same order, and so are the partials. Group 0 keeps its sums in registers
// through the merge; threadgroup memory holds the other three groups'.
template<uint HD, uint R> inline void paged_gqa_f16_shared_rows_wide_stage(
    device const float *query, device const uchar *key_bytes, device const uchar *value_bytes,
    device const uint *pages, device float4 *partials, constant antfly_metal_paged_attention_params &p,
    constant antfly_metal_decode_gqa_split_params &schedule, threadgroup char *scratch,
    ushort lane, ushort simd, uint qi, uint head_group, uint split) {
    constexpr uint E4 = HD / 128;
    constexpr uint G = 4;
    const uint split_count = schedule.split_count;
    if (p.head_dim != HD || qi >= p.q_len || split >= split_count || p.num_kv_heads == 0) return;
    const uint ratio = p.num_heads / p.num_kv_heads;
    const uint head = head_group * R;
    if (ratio % R != 0 || head + R > p.num_heads) return;
    const uint kv_head = head / ratio;
    const ulong row_halfs = p.num_kv_heads * HD;
    const uint column = uint(lane) * (HD / 32);
    const float scale = rsqrt(float(HD));
    const uint qh = qi * p.num_heads + head;
    const device half *keys = (const device half *)key_bytes + kv_head * HD + column;
    const device half *values = (const device half *)value_bytes + kv_head * HD + column;
    float4 qv[R][E4], accum[R][E4];
    float maximum[R], mass[R];
    for (uint r = 0; r < R; ++r) {
        const device packed_float4 *q4 = (const device packed_float4 *)(query + (qh + r) * HD + column);
        for (uint i = 0; i < E4; ++i) { qv[r][i] = float4(half4(float4(q4[i]) * scale)); accum[r][i] = 0; }
        maximum[r] = -3.402823466e+38f;
        mass[r] = 0;
    }
    const uint query_pos = p.query_position_offset + qi;
    for (uint first = (split + uint(simd) * split_count) * 32; first < p.kv_tokens; first += split_count * G * 32) {
        const uint key = first + uint(lane);
        uint physical = key < p.kv_tokens ? antfly_attention_page_token(pages, p, key) : ~0u;
        if (physical != ~0u) {
            const uint key_pos = p.kv_position_offset + key;
            if (key_pos > query_pos || (p.sliding_window != 0 && query_pos - key_pos >= p.sliding_window)) physical = ~0u;
        }
        float score[R], weight[R];
        for (uint r = 0; r < R; ++r) score[r] = -3.402823466e+38f;
        for (ushort t = 0; t < 32; ++t) {
            const uint row = simd_broadcast(physical, t);
            if (row == ~0u) continue;
            const device packed_half4 *k = (const device packed_half4 *)(keys + ulong(row) * row_halfs);
            float4 kk[E4];
            for (uint i = 0; i < E4; ++i) kk[i] = float4(half4(k[i]));
            for (uint r = 0; r < R; ++r) {
                float sum = 0;
                for (uint i = 0; i < E4; ++i) sum += dot(kk[i], qv[r][i]);
                sum = simd_sum(sum);
                if (lane == t && isfinite(sum)) score[r] = sum;
            }
        }
        for (uint r = 0; r < R; ++r) {
            const float next = max(maximum[r], simd_max(score[r]));
            float correction = 1;
            weight[r] = 0;
            if (next > -3.0e+38f) {
                correction = maximum[r] > -3.0e+38f ? exp(maximum[r] - next) : 0;
                weight[r] = score[r] > -3.0e+38f ? exp(score[r] - next) : 0;
            }
            mass[r] = mass[r] * correction + simd_sum(weight[r]);
            maximum[r] = next;
            for (uint i = 0; i < E4; ++i) accum[r][i] *= correction;
        }
        for (ushort t = 0; t < 32; ++t) {
            float w[R];
            bool live = false;
            for (uint r = 0; r < R; ++r) { w[r] = simd_broadcast(weight[r], t); live = live || w[r] != 0; }
            if (!live) continue;
            const device packed_half4 *v = (const device packed_half4 *)(values + ulong(simd_broadcast(physical, t)) * row_halfs);
            float4 vv[E4];
            for (uint i = 0; i < E4; ++i) vv[i] = float4(half4(v[i]));
            for (uint r = 0; r < R; ++r) {
                if (w[r] == 0) continue;
                for (uint i = 0; i < E4; ++i) accum[r][i] += vv[i] * w[r];
            }
        }
    }
    constexpr uint hd4 = HD / 4;
    threadgroup float *stats = (threadgroup float *)scratch;
    threadgroup float4 *sums = (threadgroup float4 *)(stats + 2 * G * R);
    if (lane == 0) for (uint r = 0; r < R; ++r) {
        stats[r * 2 * G + simd] = maximum[r];
        stats[r * 2 * G + G + simd] = mass[r];
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float merged[R];
    for (uint r = 0; r < R; ++r) {
        merged[r] = stats[r * 2 * G];
        for (uint g = 1; g < G; ++g) merged[r] = max(merged[r], stats[r * 2 * G + g]);
        const float share = maximum[r] > -3.0e+38f ? exp(maximum[r] - merged[r]) : 0.0f;
        for (uint i = 0; i < E4; ++i) {
            accum[r][i] = accum[r][i] * share;
            if (simd != 0) sums[((uint(simd) - 1) * R + r) * hd4 + uint(lane) * E4 + i] = accum[r][i];
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (simd != 0) return;
    for (uint r = 0; r < R; ++r) {
        for (uint i = 0; i < E4; ++i) {
            float4 total = accum[r][i];
            for (uint g = 1; g < G; ++g) total += sums[((g - 1) * R + r) * hd4 + uint(lane) * E4 + i];
            partials[((qh + r) * hd4 + uint(lane) * E4 + i) * split_count + split] = total;
        }
        if (lane == 0) {
            float total = 0;
            for (uint g = 0; g < G; ++g) total += stats[r * 2 * G + g] > -3.0e+38f ? stats[r * 2 * G + G + g] * exp(stats[r * 2 * G + g] - merged[r]) : 0.0f;
            device float *out = (device float *)(partials + p.q_len * p.num_heads * hd4 * split_count);
            out[(qh + r) * (2 * split_count) + split] = total;
            out[(qh + r) * (2 * split_count) + split_count + split] = merged[r];
        }
    }
}
