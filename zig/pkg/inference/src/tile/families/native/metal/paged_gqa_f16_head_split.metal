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

// One threadgroup serves every query head of a key head (R of them, 4 or 8)
// over one split of the keys, so each key and value row is read once for all
// R heads. Eight SIMD groups: for each block of 32 keys, group (t, h) scores
// key tile t (8 keys) against the heads over half the columns with 8x8 SIMD
// matrices (rows past R are zero queries); group j then runs head j's online
// softmax over the 32 keys, and group g accumulates columns [g HD/8, (g+1)
// HD/8) of every head from F32 probabilities and F16 values. The query is
// rounded to F16 after scaling, as in the stages above; scores and sums are
// F32. The partials keep the split-innermost layout the merge kernel reads.
template<uint HD, uint R> inline void paged_gqa_f16_kv_group_stage(
    device const float *query, device const uchar *key_bytes, device const uchar *value_bytes,
    device const uint *pages, device float4 *partials, constant antfly_metal_paged_attention_params &p,
    constant antfly_metal_decode_gqa_split_params &schedule, threadgroup char *scratch,
    ushort tid, ushort lane, ushort simd, uint qi, uint kv_head, uint split) {
    constexpr uint DS = HD / 8;
    constexpr uint DT = DS / 8;
    constexpr uint KH = HD / 2;
    const uint split_count = schedule.split_count;
    if (p.head_dim != HD || qi >= p.q_len || split >= split_count || p.num_kv_heads == 0 ||
        p.num_heads != p.num_kv_heads * R || kv_head >= p.num_kv_heads) return;
    const uint row_halfs = p.num_kv_heads * HD;
    const float scale = rsqrt(float(HD));
    threadgroup half *sq = (threadgroup half *)scratch;             // 8 x HD queries
    threadgroup float *ss = (threadgroup float *)(sq + 8 * HD);     // 2 column halves x 8 x 32 scores
    threadgroup float *sp = ss + 2 * 8 * 32;                        // 8 x 32 probabilities
    threadgroup float *sdiag = sp + 8 * 32;                         // 8 x 8 rescale diagonal
    threadgroup float *sm = sdiag + 64;                             // 8 maxima
    threadgroup float *sl = sm + 8;                                 // 8 masses
    threadgroup half *sv = (threadgroup half *)(sl + 8);            // 8 groups x 64 staged values
    const uint head0 = qi * p.num_heads + kv_head * R;
    for (uint i = tid; i < 8 * HD; i += 256) sq[i] = i < R * HD ? half(query[head0 * HD + i] * scale) : half(0.0h);
    if (tid < 64) sdiag[tid] = 0.0f;
    if (tid < 8) { sm[tid] = -3.402823466e+38f; sl[tid] = 0.0f; }
    const device half *keys = (const device half *)key_bytes + kv_head * HD;
    const device half *values = (const device half *)value_bytes + kv_head * HD;
    const uint query_pos = p.query_position_offset + qi;
    const uint ktile = uint(simd) & 3u, khalf = uint(simd) >> 2;
    simdgroup_float8x8 mo[DT];
    for (uint i = 0; i < DT; ++i) mo[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint kc = split * 32; kc < p.kv_tokens; kc += split_count * 32) {
        {
            // A tile's eight keys share a page (page_size % 8 == 0, tiles
            // aligned); rows past the history are masked below.
            const uint first = kc + ktile * 8;
            simdgroup_float8x8 ms = make_filled_simdgroup_matrix<float, 8>(0.0f);
            if (first < p.kv_tokens) {
                const uint phys = antfly_attention_page_token(pages, p, first);
                const device half *kb = keys + ulong(phys == ~0u ? 0u : phys) * row_halfs + khalf * KH;
                threadgroup half *qb = sq + khalf * KH;
                for (uint d = 0; d < KH; d += 8) {
                    simdgroup_half8x8 mq, mk;
                    simdgroup_load(mq, qb + d, HD);
                    simdgroup_load(mk, kb + d, row_halfs, 0, true);
                    simdgroup_multiply_accumulate(ms, mq, mk, ms);
                }
            }
            simdgroup_store(ms, ss + khalf * 8 * 32 + ktile * 8, 32);
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        if (uint(simd) < R) {
            const uint j = simd, key = kc + lane;
            bool allowed = key < p.kv_tokens;
            if (allowed) {
                const uint key_pos = p.kv_position_offset + key;
                allowed = key_pos <= query_pos && (p.sliding_window == 0 || query_pos - key_pos < p.sliding_window);
                if (allowed) allowed = antfly_attention_page_token(pages, p, key) != ~0u;
            }
            float score = allowed ? ss[j * 32 + lane] + ss[8 * 32 + j * 32 + lane] : -3.402823466e+38f;
            if (!isfinite(score)) score = -3.402823466e+38f;
            const float m_old = sm[j];
            const float m_new = max(m_old, simd_max(score));
            float correction = 1.0f, weight = 0.0f;
            if (m_new > -3.0e+38f) {
                correction = m_old > -3.0e+38f ? exp(m_old - m_new) : 0.0f;
                weight = score > -3.0e+38f ? exp(score - m_new) : 0.0f;
            }
            sp[j * 32 + lane] = weight;
            const float total = simd_sum(weight);
            if (lane == 0) { sl[j] = sl[j] * correction + total; sm[j] = m_new; sdiag[j * 9] = correction; }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        {
            simdgroup_float8x8 mc;
            simdgroup_load(mc, sdiag, 8);
            for (uint dt = 0; dt < DT; ++dt) { simdgroup_float8x8 scaled; simdgroup_multiply(scaled, mc, mo[dt]); mo[dt] = scaled; }
            for (uint kt = 0; kt < 4; ++kt) {
                const uint first = kc + kt * 8;
                if (first >= p.kv_tokens) break;
                simdgroup_float8x8 mp;
                simdgroup_load(mp, sp + kt * 8, 32);
                const uint phys = antfly_attention_page_token(pages, p, first);
                if (first + 8 <= p.kv_tokens && phys != ~0u) {
                    const device half *vb = values + ulong(phys) * row_halfs + uint(simd) * DS;
                    for (uint dt = 0; dt < DT; ++dt) {
                        simdgroup_half8x8 mv;
                        simdgroup_load(mv, vb + dt * 8, row_halfs);
                        simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]);
                    }
                } else {
                    // The last partial tile: rows past the history may hold
                    // anything, and zero probability times NaN is NaN.
                    threadgroup half *stage = sv + uint(simd) * 64;
                    for (uint dt = 0; dt < DT; ++dt) {
                        for (uint i = lane; i < 64; i += 32) {
                            const uint r = i / 8, c = i % 8;
                            const uint rp = first + r < p.kv_tokens ? antfly_attention_page_token(pages, p, first + r) : ~0u;
                            stage[i] = rp != ~0u ? values[ulong(rp) * row_halfs + uint(simd) * DS + dt * 8 + c] : half(0.0h);
                        }
                        simdgroup_barrier(mem_flags::mem_threadgroup);
                        simdgroup_half8x8 mv;
                        simdgroup_load(mv, stage, 8);
                        simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]);
                        simdgroup_barrier(mem_flags::mem_threadgroup);
                    }
                }
            }
        }
    }
    // Apple SIMD matrix fragments hold two consecutive columns of one row a lane.
    const uint hd4 = HD / 4;
    const uint quad = uint(lane) / 4u, fm = (quad & 4u) + ((uint(lane) / 2u) % 4u), fn = (quad & 2u) * 2u + (uint(lane) % 2u) * 2u;
    if (fm < R) for (uint dt = 0; dt < DT; ++dt) {
        const uint d = uint(simd) * DS + dt * 8 + fn;
        device float *dst = (device float *)(partials + ((head0 + fm) * hd4 + d / 4) * split_count + split);
        *(device float2 *)(dst + (d & 3u)) = reinterpret_cast<thread float2 &>(mo[dt].thread_elements());
    }
    if (tid < R) {
        device float *stats = (device float *)(partials + p.q_len * p.num_heads * hd4 * split_count);
        stats[(head0 + tid) * (2 * split_count) + split] = sl[tid];
        stats[(head0 + tid) * (2 * split_count) + split_count + split] = sm[tid];
    }
}
