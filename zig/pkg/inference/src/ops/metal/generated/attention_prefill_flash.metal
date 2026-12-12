// Copyright 2026 Antfly, Inc.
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

// Generated Metal attention artifact from graph/quant_kernel_compiler.zig.
// plan_id=metal/attention/prefill_flash
// kernel_id=antfly_paged_attention_prefill_flash_generated_msl_v1
// production_baseline=antfly_paged_attention_kv_prefill_sg
// production_enabled=true
// Descriptor-driven low-memory simdgroup-MMA flash prefill attention.
// The key_chunk=32/skip_rescale=false baseline preserves the hand-written
// arithmetic order while using page-local K/V loads and direct output stores.
// Production defaults to this route only for Gemma4 E4B local attention;
// capability checks and the handwritten fallback remain authoritative.

#include <metal_stdlib>
using namespace metal;

struct antfly_paged_attention_1x_params { uint q_len; uint kv_tokens; uint num_heads; uint num_kv_heads; uint head_dim; uint key_row_bytes; uint base_key_row_bytes; uint query_position_offset; uint kv_position_offset; uint sliding_window; uint v_row_stride; uint page_size; uint block_count; uint contiguous_base_token; uint contiguous_blocks; uint format; uint v_element_bytes; uint has_sinks; float softcap; uint swa_scan_clamp; uint has_explicit_positions; };
template<typename Params> inline uint antfly_paged_attention_1x_page_token(device const uint *block_table, constant Params &p, uint logical_token) {
    if (p.contiguous_blocks != 0u) return p.contiguous_base_token + logical_token;
    uint block_index = logical_token / p.page_size;
    if (block_index >= p.block_count) return 0xffffffffu;
    uint token_offset = logical_token - block_index * p.page_size;
    return block_table[block_index] + token_offset;
}

// Exact online row phase. Score admission, masks, diagonal publication and
// matrix schedules remain with each caller.
__attribute__((always_inline)) inline void antfly_attention_online_row32(float sc, threadgroup const float *maxima, uint state_row, threadgroup half *probability, uint probability_index, thread float &m_old, thread float &m_new, thread float &corr, thread float &row_sum) {
    float row_max = simd_max(sc); m_old = maxima[state_row]; m_new = max(m_old, row_max);
    float e = 0.0f; corr = 1.0f;
    if (m_new > -3.0e+38f) { corr = m_old > -3.0e+38f ? exp(m_old - m_new) : 0.0f; e = sc > -3.0e+38f ? exp(sc - m_new) : 0.0f; }
    probability[probability_index] = half(e);
    row_sum = simd_sum(e);
}
#ifndef ANTFLY_FLASH_PAGE_ADDRESS_DEFINED
#define ANTFLY_FLASH_PAGE_ADDRESS_DEFINED
template<typename Params>
inline bool antfly_flash_direct_page_address(constant Params &p) {
#if defined(ANTFLY_FLASH_PAGE_BASES)
    return p.contiguous_blocks != 0u;
#else
    return false;
#endif
}
template<typename Params>
inline uint antfly_flash_page_address(constant Params &p, threadgroup const uint *physical,
                                      uint first, uint index) {
#if defined(ANTFLY_FLASH_PAGE_BASES)
    const uint token = first + index;
    if (token >= p.kv_tokens) return 0xffffffffu;
    if (antfly_flash_direct_page_address(p)) return p.contiguous_base_token + token;
    const uint base = physical[index / 8u];
    return base == 0xffffffffu ? base : base + index % 8u;
#else
    return physical[index];
#endif
}
#endif
kernel void antfly_paged_attention_prefill_flash_generated_msl_v1(device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]], device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]], device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]], constant antfly_paged_attention_1x_params &p [[buffer(6)]], threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 tg [[threadgroup_position_in_grid]]) {
    const uint q0 = tg.x * 8u; const uint h = tg.y;
    if (q0 >= p.q_len || h >= p.num_heads || p.format != 3u || p.page_size == 0u || (p.page_size & 7u) != 0u || p.num_kv_heads == 0u || p.num_heads % p.num_kv_heads != 0u || p.head_dim != 256u) return;
    const float scale = rsqrt(256.0f); const uint heads_per_group = p.num_heads / p.num_kv_heads; const uint kv_head_base = (h / heads_per_group) * 256u;
    const uint q_stride = p.num_heads * 256u; const uint k_row_halfs = p.key_row_bytes / 2u;
    threadgroup half *sq = (threadgroup half *)shmem;
    threadgroup char *fb = shmem + 8u * 256u * 2u;
    threadgroup float *ss = (threadgroup float *)fb;
    threadgroup half *sp = (threadgroup half *)(fb + 1024u);
    threadgroup uint *sphys = (threadgroup uint *)(fb + 1536u);
    const bool direct_page_address = antfly_flash_direct_page_address(p);
    threadgroup float *sM = (threadgroup float *)(fb + 1664u);
    threadgroup float *sS = (threadgroup float *)(fb + 1696u);
    threadgroup float *sdiag = (threadgroup float *)(fb + 1760u);
    threadgroup float *so = (threadgroup float *)(fb + 2016u);
    const device half *v_half = reinterpret_cast<const device half *>(v_bytes);
    const device half *k_half = reinterpret_cast<const device half *>(encoded_key);
    for (uint i = uint(tid); i < 8u * 256u; i += 128u) { uint j = i / 256u; uint d = i - j * 256u; uint qi = q0 + j; sq[i] = qi < p.q_len ? half(q[qi * q_stride + h * 256u + d] * scale) : half(0.0f); }
    if (tid < 8u) { sM[tid] = -3.402823466e+38f; sS[tid] = 0.0f; }
    if (tid < 64u) sdiag[tid] = 0.0f;
    const uint dslice = uint(sgitg) * 64u;
    simdgroup_float8x8 mo[8];
    for (uint i = 0u; i < 8u; ++i) mo[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    const uint q_last = min(q0 + 7u, p.q_len - 1u); const uint tile_first_q = p.query_position_offset + q0; const uint tile_last_q = p.query_position_offset + q_last;
    uint kc_start = 0u; if (p.swa_scan_clamp != 0u && p.sliding_window != 0u) { const uint window_minus_one = p.sliding_window - 1u; const uint earliest_live_key = tile_first_q >= window_minus_one ? tile_first_q - window_minus_one : 0u; if (earliest_live_key > p.kv_position_offset) { const uint earliest_logical_key = earliest_live_key - p.kv_position_offset; kc_start = (earliest_logical_key / 32u) * 32u; } }
    for (uint kc = kc_start; kc < p.kv_tokens; kc += 32u) {
        uint key_first = p.kv_position_offset + kc; uint key_last = p.kv_position_offset + min(kc + 31u, p.kv_tokens - 1u); bool wholly_future = key_first > tile_last_q; bool wholly_expired = p.sliding_window != 0u && tile_first_q >= key_last && tile_first_q - key_last >= p.sliding_window; if (wholly_future) break; if (wholly_expired) continue;
        threadgroup_barrier(mem_flags::mem_threadgroup);
#if defined(ANTFLY_FLASH_PAGE_BASES)
        if (!direct_page_address && tid < 4u) { uint ki = kc + uint(tid) * 8u; sphys[tid] = ki < p.kv_tokens ? antfly_paged_attention_1x_page_token(block_table, p, ki) : 0xffffffffu; }
#else
        if (tid < 32u) { uint ki = kc + uint(tid); sphys[tid] = ki < p.kv_tokens ? antfly_paged_attention_1x_page_token(block_table, p, ki) : 0xffffffffu; }
#endif
        if (!direct_page_address) threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 ms = make_filled_simdgroup_matrix<float, 8>(0.0f);
        uint phys = antfly_flash_page_address(p, sphys, kc, uint(sgitg) * 8u); const device half *kbase = k_half + (phys != 0xffffffffu ? phys : 0u) * k_row_halfs + kv_head_base; for (uint d = 0u; d < 256u; d += 8u) { simdgroup_half8x8 mq; simdgroup_half8x8 mk; simdgroup_load(mq, sq + d, 256u); simdgroup_load(mk, kbase + d, k_row_halfs, 0, true); simdgroup_multiply_accumulate(ms, mq, mk, ms); }
        simdgroup_store(ms, ss + uint(sgitg) * 8u, 32u, 0, false);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint jj = 0u; jj < 2u; ++jj) {
            uint j = uint(sgitg) + jj * 4u; uint qi = q0 + j; uint query_pos = p.query_position_offset + qi; uint kk = uint(lane); uint ki = kc + kk;
            bool allowed = ki < p.kv_tokens && qi < p.q_len && antfly_flash_page_address(p, sphys, kc, kk) != 0xffffffffu;
            if (allowed) { uint key_pos = p.kv_position_offset + ki; allowed = key_pos <= query_pos; if (p.sliding_window != 0u && allowed) allowed = (query_pos - key_pos) < p.sliding_window; }
            float sc = allowed ? ss[j * 32u + kk] : -3.402823466e+38f; if (!isfinite(sc)) sc = -3.402823466e+38f;
            float m_old; float m_new; float corr; float row_sum;
            antfly_attention_online_row32(sc, sM, j, sp, j * 32u + kk, m_old, m_new, corr, row_sum);
            if (lane == 0u) { sS[j] = sS[j] * corr + row_sum; sM[j] = m_new; sdiag[j * 8u + j] = corr; }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 mcorr; simdgroup_load(mcorr, sdiag, 8u);
        for (uint i = 0u; i < 8u; ++i) { simdgroup_float8x8 scaled; simdgroup_multiply(scaled, mcorr, mo[i]); mo[i] = scaled; }
        for (uint kk8 = 0u; kk8 < 4u; ++kk8) { uint phys = antfly_flash_page_address(p, sphys, kc, kk8 * 8u); simdgroup_half8x8 mp; simdgroup_load(mp, sp + kk8 * 8u, 32u); for (uint dt = 0u; dt < 8u; ++dt) { uint d8 = dslice + dt * 8u; simdgroup_half8x8 mv; if (kc + kk8 * 8u + 8u <= p.kv_tokens) { const device half *vbase = v_half + phys * p.v_row_stride + kv_head_base + d8; simdgroup_load(mv, vbase, p.v_row_stride); } else { threadgroup half *sv = (threadgroup half *)ss + uint(sgitg) * 64u; for (uint vi = uint(lane); vi < 64u; vi += 32u) { uint vr = vi / 8u; uint vc = vi - vr * 8u; uint vphys = antfly_flash_page_address(p, sphys, kc, kk8 * 8u + vr); sv[vi] = vphys != 0xffffffffu ? v_half[vphys * p.v_row_stride + kv_head_base + d8 + vc] : half(0.0f); } simdgroup_barrier(mem_flags::mem_threadgroup); simdgroup_load(mv, sv, 8u); } simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]); } }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (tid < 8u) { float denom = sS[tid]; sdiag[uint(tid) * 8u + uint(tid)] = denom > 0.0f ? 1.0f / denom : 0.0f; }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    simdgroup_float8x8 minv; simdgroup_load(minv, sdiag, 8u);
    for (uint dt = 0u; dt < 8u; ++dt) { simdgroup_float8x8 scaled; simdgroup_multiply(scaled, minv, mo[dt]); mo[dt] = scaled; }
    if (q0 + 8u <= p.q_len) { for (uint dt = 0u; dt < 8u; ++dt) simdgroup_store(mo[dt], output + q0 * q_stride + h * 256u + dslice + dt * 8u, q_stride); return; }
    const uint valid_rows = p.q_len - q0; for (uint owner = 0u; owner < 4u; ++owner) { threadgroup_barrier(mem_flags::mem_threadgroup); if (uint(sgitg) == owner) for (uint dt = 0u; dt < 8u; ++dt) simdgroup_store(mo[dt], so + dt * 8u, 64u); threadgroup_barrier(mem_flags::mem_threadgroup); for (uint i = uint(tid); i < valid_rows * 64u; i += 128u) { uint j = i / 64u; uint d = i - j * 64u; output[(q0 + j) * q_stride + h * 256u + owner * 64u + d] = so[i]; } }
}
kernel void antfly_paged_attention_prefill_flash_generated_msl_v1_paired_heads(device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]], device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]], device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]], constant antfly_paged_attention_1x_params &p [[buffer(6)]], threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 tg [[threadgroup_position_in_grid]]) {
    constexpr uint hd = 256u, key_chunk = 32u, threads = 128u;
    constexpr uint score_offset = 8u * hd * sizeof(half);
    constexpr uint probability_offset = score_offset + 8u * key_chunk * sizeof(float);
    constexpr uint page_offset = probability_offset + 8u * key_chunk * sizeof(half);
    constexpr uint max_offset = page_offset + key_chunk * sizeof(uint);
    constexpr uint sum_offset = max_offset + 8u * sizeof(float);
    constexpr uint diagonal_offset = sum_offset + 8u * sizeof(float);
    constexpr uint stride = diagonal_offset + (64u + 512u) * sizeof(float);
#ifdef ANTFLY_FLASH_FRAGMENT_LOAD_MASK
    constexpr bool fragment_load = (ANTFLY_FLASH_FRAGMENT_LOAD_MASK & (hd == 256u ? 1u : 2u)) != 0;
#else
    constexpr bool fragment_load = false;
#endif
    // Each SIMD lane owns two adjacent columns of an 8-by-8 matrix.
    const uint fragment_row = ((uint(lane) / 4u) & 4u) + ((uint(lane) / 2u) % 4u);
    const uint fragment_col = ((uint(lane) / 4u) & 2u) * 2u + (uint(lane) % 2u) * 2u;
    const uint q0 = tg.x * 8u, h0 = tg.y * 2u;
    if (q0 >= p.q_len || h0 + 1u >= p.num_heads || p.head_dim != hd ||
        p.format != 3u || !p.page_size || (p.page_size & 7u) ||
        !p.num_kv_heads || p.num_heads % p.num_kv_heads ||
        (p.num_heads / p.num_kv_heads) % 2u) return;
    const uint q_stride = p.num_heads * hd, k_stride = p.key_row_bytes / 2u;
    const uint kv_head_base = h0 / (p.num_heads / p.num_kv_heads) * hd;
    const float scale = rsqrt(float(hd));
    threadgroup uint *sphys = (threadgroup uint *)(shmem + page_offset);
    const bool direct_page_address = antfly_flash_direct_page_address(p);
    device const half *k_half = (device const half *)encoded_key;
    device const half *v_half = (device const half *)v_bytes;
    simdgroup_float8x8 acc[2][8];
    for (uint a = 0; a < 2; ++a) {
        threadgroup char *state = shmem + a * stride;
        threadgroup half *sq = (threadgroup half *)state;
        threadgroup float *maxima = (threadgroup float *)(state + max_offset);
        threadgroup float *sums = (threadgroup float *)(state + sum_offset);
        threadgroup float *diag = (threadgroup float *)(state + diagonal_offset);
        for (uint i = tid; i < (8u * hd); i += threads) {
            uint row = q0 + i / hd;
            sq[i] = row < p.q_len ? half(q[row * q_stride + (h0 + a) * hd + i % hd] * scale) : half(0);
        }
        if (tid < 8u) { maxima[tid] = -3.402823466e+38f; sums[tid] = 0.0f; }
        if (tid < 64u) diag[tid] = 0.0f;
        for (uint d = 0; d < 8; ++d) acc[a][d] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    }
    const uint first_query = p.query_position_offset + q0;
    const uint last_query = p.query_position_offset + min(q0 + 7u, p.q_len - 1u);
    uint start = 0u;
    if (key_chunk == 32u && p.swa_scan_clamp && p.sliding_window && first_query >= p.sliding_window - 1u) {
        const uint earliest = first_query - (p.sliding_window - 1u);
        if (earliest > p.kv_position_offset)
            start = ((earliest - p.kv_position_offset) / key_chunk) * key_chunk;
    }
    for (uint kc = start; kc < p.kv_tokens; kc += key_chunk) {
        const uint first_key = p.kv_position_offset + kc;
        const uint last_key = p.kv_position_offset + min(kc + key_chunk - 1u, p.kv_tokens - 1u);
        if (first_key > last_query) break;
        if (p.sliding_window && first_query >= last_key && first_query - last_key >= p.sliding_window) continue;
        threadgroup_barrier(mem_flags::mem_threadgroup);
#if defined(ANTFLY_FLASH_PAGE_BASES)
        if (!direct_page_address && tid < 4u) { uint ki = kc + uint(tid) * 8u; sphys[tid] = ki < p.kv_tokens ? antfly_paged_attention_1x_page_token(block_table, p, ki) : 0xffffffffu; }
#else
        if (tid < 32u) { uint ki = kc + uint(tid); sphys[tid] = ki < p.kv_tokens ? antfly_paged_attention_1x_page_token(block_table, p, ki) : 0xffffffffu; }
#endif
        if (!direct_page_address) threadgroup_barrier(mem_flags::mem_threadgroup);
        uint phys = antfly_flash_page_address(p, sphys, kc, sgitg * 8u);
        device const half *kbase = k_half + (phys != 0xffffffffu ? phys : 0u) * k_stride + kv_head_base;
        simdgroup_float8x8 score[2] = {make_filled_simdgroup_matrix<float, 8>(0.0f),
                                      make_filled_simdgroup_matrix<float, 8>(0.0f)};
        for (uint d = 0; d < hd; d += 8u) {
            simdgroup_half8x8 key;
            if constexpr (fragment_load) {
                const device half *k = kbase + fragment_col * k_stride + d + fragment_row;
                reinterpret_cast<thread half2 &>(key.thread_elements()) = half2(k[0], k[k_stride]);
            } else {
                simdgroup_load(key, kbase + d, k_stride, 0, true);
            }
            for (uint a = 0; a < 2; ++a) {
                simdgroup_half8x8 query;
                simdgroup_load(query, (threadgroup half *)(shmem + a * stride) + d, hd);
                simdgroup_multiply_accumulate(score[a], query, key, score[a]);
            }
        }
        for (uint a = 0; a < 2; ++a)
            simdgroup_store(score[a], (threadgroup float *)(shmem + a * stride + score_offset) + sgitg * 8u, key_chunk);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint a = 0; a < 2; ++a) {
            threadgroup char *state = shmem + a * stride;
            threadgroup float *ss = (threadgroup float *)(state + score_offset);
            threadgroup half *sp = (threadgroup half *)(state + probability_offset);
            threadgroup float *sM = (threadgroup float *)(state + max_offset);
            threadgroup float *sS = (threadgroup float *)(state + sum_offset);
            threadgroup float *sdiag = (threadgroup float *)(state + diagonal_offset);
            for (uint jj = 0u; jj < 2u; ++jj) {
                const uint j = uint(sgitg) + jj * 4u, qi = q0 + j;
                const uint query_pos = p.query_position_offset + qi, kk = lane, ki = kc + kk;
                bool allowed = ki < p.kv_tokens && qi < p.q_len &&
                    antfly_flash_page_address(p, sphys, kc, kk) != 0xffffffffu;
            if (allowed) { uint key_pos = p.kv_position_offset + ki; allowed = key_pos <= query_pos; if (p.sliding_window != 0u && allowed) allowed = (query_pos - key_pos) < p.sliding_window; }
            float sc = allowed ? ss[j * 32u + kk] : -3.402823466e+38f; if (!isfinite(sc)) sc = -3.402823466e+38f;
            float m_old; float m_new; float corr; float row_sum;
            antfly_attention_online_row32(sc, sM, j, sp, j * 32u + kk, m_old, m_new, corr, row_sum);
                if (lane == 0u) { sS[j] = sS[j] * corr + row_sum; sM[j] = m_new; sdiag[j * 8u + j] = corr; }
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint a = 0; a < 2; ++a) {
            simdgroup_float8x8 corr;
            simdgroup_load(corr, (threadgroup float *)(shmem + a * stride + diagonal_offset), 8u);
            for (uint d = 0; d < 8; ++d) {
                simdgroup_float8x8 scaled;
                simdgroup_multiply(scaled, corr, acc[a][d]);
                acc[a][d] = scaled;
            }
        }
        for (uint kk8 = 0; kk8 < key_chunk / 8u; ++kk8) {
            const uint first = kk8 * 8u;
            phys = antfly_flash_page_address(p, sphys, kc, first);
            simdgroup_half8x8 probability[2];
            for (uint a = 0; a < 2; ++a)
                simdgroup_load(probability[a], (threadgroup half *)(shmem + a * stride + probability_offset) + first, key_chunk);
            for (uint d = 0; d < 8; ++d) {
                const uint column = kv_head_base + sgitg * 64u + d * 8u;
                simdgroup_half8x8 value;
                if (kc + first + 8u <= p.kv_tokens && phys != 0xffffffffu) {
                    if constexpr (fragment_load) {
                        const device half *v = v_half + (phys + fragment_row) * p.v_row_stride + column + fragment_col;
                        reinterpret_cast<thread half2 &>(value.thread_elements()) = half2(*reinterpret_cast<device const packed_half2 *>(v));
                    } else {
                        simdgroup_load(value, v_half + phys * p.v_row_stride + column, p.v_row_stride);
                    }
                } else {
                    threadgroup half *tail = (threadgroup half *)(shmem + score_offset) + sgitg * 64u;
                    simdgroup_barrier(mem_flags::mem_threadgroup);
                    for (uint el = lane; el < 64u; el += 32u) {
                        const uint token = antfly_flash_page_address(p, sphys, kc, first + el / 8u);
                        tail[el] = token == 0xffffffffu ? half(0) : v_half[token * p.v_row_stride + column + el % 8u];
                    }
                    simdgroup_barrier(mem_flags::mem_threadgroup);
                    simdgroup_load(value, tail, 8u);
                }
                for (uint a = 0; a < 2; ++a)
                    simdgroup_multiply_accumulate(acc[a][d], probability[a], value, acc[a][d]);
            }
        }
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    const uint valid = min(8u, p.q_len - q0);
    for (uint a = 0; a < 2; ++a) {
        threadgroup char *state = shmem + a * stride;
        threadgroup float *sums = (threadgroup float *)(state + sum_offset);
        threadgroup float *diag = (threadgroup float *)(state + diagonal_offset);
        if (tid < 8u) diag[tid * 8u + tid] = sums[tid] > 0.0f ? 1.0f / sums[tid] : 0.0f;
        threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 normalize;
        simdgroup_load(normalize, diag, 8u);
        device float *result = output + q0 * q_stride + (h0 + a) * hd + sgitg * 64u;
        for (uint d = 0; d < 8; ++d) {
            simdgroup_float8x8 scaled;
            simdgroup_multiply(scaled, normalize, acc[a][d]);
            if (valid == 8u) {
                simdgroup_store(scaled, result + d * 8u, q_stride);
            } else {
                threadgroup float *tail = (threadgroup float *)(state + score_offset) + sgitg * 64u;
                simdgroup_barrier(mem_flags::mem_threadgroup);
                simdgroup_store(scaled, tail, 8u);
                simdgroup_barrier(mem_flags::mem_threadgroup);
                for (uint el = lane; el < valid * 8u; el += 32u)
                    result[(el / 8u) * q_stride + d * 8u + el % 8u] = tail[el];
            }
        }
    }
}
