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
