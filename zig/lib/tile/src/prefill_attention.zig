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

//! Causal (optionally sliding-window) flash prefill attention over F16 K/V
//! on Metal simdgroup matrices.
//!
//! `cuda_paged_relative_tiles` is the CUDA tensor-core prefill of paged
//! relative attention (BF16 pages, relative bias, sinks, gate).
//!
//! Row-owned schedule (head_dim up to 128): each simdgroup owns eight query
//! rows of one head, keeps Q and its output accumulators in registers and
//! walks 32-key chunks with no threadgroup barrier; the four simdgroups of a
//! threadgroup cover 32 consecutive queries and share K/V through the cache.
//! Keys come from contiguous storage or an 8-aligned page table
//! (`antfly_attention_page_token`); a chunk's partial tail is staged with
//! zeros. Scores and the online softmax state are F32, probabilities F16,
//! outputs F32. Keys before a query's sliding window, after its position or
//! past `kv_tokens` are masked; whole chunks before the first query's
//! window are skipped.
//!
//! Split-head-dim schedule (head_dim 256 and 512): a threadgroup takes eight
//! query rows of one head and simdgroup `s` owns head-dim slice `s *
//! head_dim / 4`. Each 32-key chunk's partial scores sum through threadgroup
//! memory (two barriers a chunk); every simdgroup runs the same online
//! softmax on the sum and accumulates P*V over its slice.
//!
//! Launch contract: `rowsPerGroup` query rows a threadgroup (32 row-owned,
//! 8 split head dim), threadgroup memory `memoryBytes(head_dim)` row-owned,
//! `dsplitMemoryBytes(head_dim)` split head dim, 128 threads. The grid is
//! either `(tiles, num_heads)` or one dimension of `tiles * num_heads`
//! groups, query tile fastest (`linearGridFrom`); the entry maps both to
//! the same tile and head. Buffers as the paged
//! attention ABI (`antfly_metal_paged_attention_params`).

const std = @import("std");

const fmt = std.fmt.comptimePrint;

pub const Prefill = struct {
    name: []const u8,
    head_dim: u32,
};

pub fn memoryBytes(head_dim: usize) usize {
    const per_sg = if (8 * head_dim > 448 + 4 * head_dim) 8 * head_dim else 448 + 4 * head_dim;
    return (4 * per_sg + 32) * @sizeOf(f32);
}

pub const metal_helpers =
    \\// K/V row strides in halves, specialized at pipeline creation: with a
    \\// constant stride the unrolled tile loads below share their address
    \\// arithmetic (8.8 against 4.1 TFLOPS on an M4 Max at head_dim 128). A
    \\// pipeline made without them reads the strides from the parameters.
    \\constant uint antfly_prefill_key_row_halves [[function_constant(2)]];
    \\constant uint antfly_prefill_value_row_halves [[function_constant(3)]];
    \\// Visible spans, specialized at pipeline creation: a query inside a span
    \\// [first, end) of absolute positions also sees the keys after it up to
    \\// end - 1 (soft tokens of one image attending to each other). The
    \\// sliding window still bounds the keys before the query. `spans` holds
    \\// the span count, then the (first, end) pairs. Without the constant the
    \\// spans buffer is never read and the mask is causal.
    \\constant bool antfly_prefill_visible_spans [[function_constant(4)]];
    \\// A chunk that raises no row's running maximum has a correction of
    \\// exactly one for every row, and multiplying the output tiles by it
    \\// returns them bit for bit, so the multiply is skipped (the scores, the
    \\// sums and the order of accumulation are unchanged). A pipeline made with
    \\// `antfly_prefill_rescale_every_chunk` multiplies on every chunk, the
    \\// arithmetic before the skip, for the tests that hold the two equal.
    \\constant bool antfly_prefill_rescale_every_chunk [[function_constant(5)]];
    \\inline bool antfly_prefill_rescales(float corr) {
    \\    if (is_function_constant_defined(antfly_prefill_rescale_every_chunk) && antfly_prefill_rescale_every_chunk) return true;
    \\    return !simd_all(corr == 1.0f);
    \\}
    \\inline uint antfly_prefill_visible_last(device const uint *spans, uint pos) {
    \\    const uint n = spans[0];
    \\    for (uint i = 0u; i < n; ++i) { const uint first = spans[1u + 2u * i]; const uint end = spans[2u + 2u * i]; if (pos >= first && pos < end) return end - 1u; }
    \\    return pos;
    \\}
    \\template<uint HD>
    \\inline void antfly_prefill_attention_sg8(device const float *q, device const uchar *encoded_key, device const uchar *v_bytes, device const uint *block_table, device float *output, constant antfly_metal_paged_attention_params &p, device const uint *spans, threadgroup float *scratch, ushort lane, ushort sg, uint2 tg) {
    \\    constexpr uint DT = HD / 8u;
    \\    constexpr uint SGS = 8u * HD > 448u + 4u * HD ? 8u * HD : 448u + 4u * HD;
    \\    const uint h = tg.y; const uint q0 = tg.x * 32u + uint(sg) * 8u;
    \\    if (q0 >= p.q_len || h >= p.num_heads) return;
    \\    const uint kvh = h / (p.num_heads / p.num_kv_heads);
    \\    const uint q_stride = p.num_heads * HD;
    \\    const uint k_row = is_function_constant_defined(antfly_prefill_key_row_halves) ? antfly_prefill_key_row_halves : p.key_row_bytes / 2u;
    \\    const uint v_row = is_function_constant_defined(antfly_prefill_value_row_halves) ? antfly_prefill_value_row_halves : p.v_row_stride;
    \\    const float scale = rsqrt(float(HD));
    \\    threadgroup float *ss = scratch + uint(sg) * SGS;
    \\    threadgroup half *sp = (threadgroup half *)(ss + 256u);
    \\    threadgroup float *sd = ss + 384u;
    \\    threadgroup half *sq = (threadgroup half *)(ss + 448u);
    \\    threadgroup float *sl = scratch + 4u * SGS + uint(sg) * 8u;
    \\    for (uint i = lane; i < 8u * HD; i += 32u) { uint r = i / HD; uint d = i - r * HD; sq[i] = q0 + r < p.q_len ? half(q[(q0 + r) * q_stride + h * HD + d]) : half(0.0h); }
    \\    for (uint i = lane; i < 64u; i += 32u) sd[i] = 0.0f;
    \\    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\    simdgroup_half8x8 mq[DT];
    \\    #pragma clang loop unroll(full)
    \\    for (uint d = 0u; d < DT; ++d) simdgroup_load(mq[d], sq + d * 8u, HD);
    \\    simdgroup_float8x8 mo[DT];
    \\    #pragma clang loop unroll(full)
    \\    for (uint d = 0u; d < DT; ++d) mo[d] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    const uint row = lane / 4u; const uint col0 = (lane % 4u) * 8u;
    \\    const uint qpos = p.query_position_offset + min(q0 + row, p.q_len - 1u);
    \\    float m = -INFINITY; float l = 0.0f;
    \\    const bool spans_on = is_function_constant_defined(antfly_prefill_visible_spans) && antfly_prefill_visible_spans;
    \\    const uint qlast = spans_on ? antfly_prefill_visible_last(spans, qpos) : qpos;
    \\    // A span holding an earlier row of the tile holds its last row too, so
    \\    // the last row's visible end bounds the tile's keys.
    \\    const uint last_pos = spans_on ? antfly_prefill_visible_last(spans, p.query_position_offset + min(q0 + 7u, p.q_len - 1u)) : p.query_position_offset + min(q0 + 7u, p.q_len - 1u);
    \\    const uint kv_visible = last_pos >= p.kv_position_offset ? min(p.kv_tokens, last_pos - p.kv_position_offset + 1u) : 0u;
    \\    // Sliding window: skip whole chunks before the first query's window.
    \\    const uint first_pos = p.query_position_offset + q0;
    \\    uint kc_start = 0u;
    \\    if (p.sliding_window != 0u && first_pos >= p.kv_position_offset + p.sliding_window) kc_start = ((first_pos - p.kv_position_offset - p.sliding_window + 1u) / 32u) * 32u;
    \\    const device half *kb = reinterpret_cast<const device half *>(encoded_key) + kvh * HD;
    \\    const device half *vb = reinterpret_cast<const device half *>(v_bytes) + kvh * HD;
    \\    for (uint kc = kc_start; kc < kv_visible; kc += 32u) {
    \\        #pragma clang loop unroll(full)
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            simdgroup_float8x8 s = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\            const uint b = kc + j * 8u;
    \\            if (b < p.kv_tokens) {
    \\                if (b + 8u <= p.kv_tokens) {
    \\                    const device half *kr = kb + ulong(antfly_attention_page_token(block_table, p, b)) * k_row;
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint d = 0u; d < DT; d += 4u) {
    \\                        simdgroup_half8x8 mk[4];
    \\                        #pragma clang loop unroll(full)
    \\                        for (uint u = 0u; u < 4u; ++u) simdgroup_load(mk[u], kr + (d + u) * 8u, k_row, 0, true);
    \\                        #pragma clang loop unroll(full)
    \\                        for (uint u = 0u; u < 4u; ++u) simdgroup_multiply_accumulate(s, mq[d + u], mk[u], s);
    \\                    }
    \\                } else {
    \\                    for (uint i = lane; i < 8u * HD; i += 32u) { uint r = i / HD; uint d = i - r * HD; sq[i] = b + r < p.kv_tokens ? kb[ulong(antfly_attention_page_token(block_table, p, b + r)) * k_row + d] : half(0.0h); }
    \\                    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mk; simdgroup_load(mk, sq + d * 8u, HD, 0, true); simdgroup_multiply_accumulate(s, mq[d], mk, s); }
    \\                }
    \\            }
    \\            simdgroup_store(s, ss + j * 8u, 32u);
    \\        }
    \\        simdgroup_barrier(mem_flags::mem_threadgroup);
    \\        float e[8]; float mx = -INFINITY;
    \\        for (uint c = 0u; c < 8u; ++c) {
    \\            const uint ki = kc + col0 + c;
    \\            const uint kpos = p.kv_position_offset + ki;
    \\            const bool ok = spans_on ? (ki < p.kv_tokens && kpos <= qlast && (p.sliding_window == 0u || kpos > qpos || qpos - kpos < p.sliding_window)) : (ki < p.kv_tokens && kpos <= qpos && (p.sliding_window == 0u || qpos - kpos < p.sliding_window));
    \\            e[c] = ok ? ss[row * 32u + col0 + c] * scale : -INFINITY; mx = max(mx, e[c]);
    \\        }
    \\        mx = max(mx, simd_shuffle_xor(mx, 1)); mx = max(mx, simd_shuffle_xor(mx, 2));
    \\        const float mn = max(m, mx); const float corr = m == -INFINITY ? 0.0f : exp(m - mn); float sum = 0.0f;
    \\        for (uint c = 0u; c < 8u; ++c) { const float pe = e[c] == -INFINITY ? 0.0f : exp(e[c] - mn); sum += pe; sp[row * 32u + col0 + c] = half(pe); }
    \\        sum += simd_shuffle_xor(sum, 1); sum += simd_shuffle_xor(sum, 2);
    \\        l = l * corr + sum; m = mn;
    \\        if (antfly_prefill_rescales(corr)) {
    \\            if ((lane % 4u) == 0u) sd[row * 9u] = corr;
    \\            simdgroup_barrier(mem_flags::mem_threadgroup);
    \\            simdgroup_float8x8 md; simdgroup_load(md, sd, 8u);
    \\            #pragma clang loop unroll(full)
    \\            for (uint d = 0u; d < DT; ++d) simdgroup_multiply(mo[d], md, mo[d]);
    \\        }
    \\        #pragma clang loop unroll(full)
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            const uint b = kc + j * 8u;
    \\            if (b >= p.kv_tokens) continue;
    \\            simdgroup_half8x8 mp; simdgroup_load(mp, sp + j * 8u, 32u);
    \\            if (b + 8u <= p.kv_tokens) {
    \\                const device half *vr = vb + ulong(antfly_attention_page_token(block_table, p, b)) * v_row;
    \\                #pragma clang loop unroll(full)
    \\                for (uint d = 0u; d < DT; d += 4u) {
    \\                    simdgroup_half8x8 mv[4];
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint u = 0u; u < 4u; ++u) simdgroup_load(mv[u], vr + (d + u) * 8u, v_row);
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint u = 0u; u < 4u; ++u) simdgroup_multiply_accumulate(mo[d + u], mp, mv[u], mo[d + u]);
    \\                }
    \\            } else {
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                for (uint i = lane; i < 8u * HD; i += 32u) { uint r = i / HD; uint d = i - r * HD; sq[i] = b + r < p.kv_tokens ? vb[ulong(antfly_attention_page_token(block_table, p, b + r)) * v_row + d] : half(0.0h); }
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                #pragma clang loop unroll(full)
    \\                for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mv; simdgroup_load(mv, sq + d * 8u, HD); simdgroup_multiply_accumulate(mo[d], mp, mv, mo[d]); }
    \\            }
    \\        }
    \\    }
    \\    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\    #pragma clang loop unroll(full)
    \\    for (uint d = 0u; d < DT; ++d) simdgroup_store(mo[d], ss + d * 8u, HD);
    \\    // The row's divisor, once per row: its sum when positive, else NaN when
    \\    // a NaN score among its visible keys reached the sum (the row is NaN, as
    \\    // in SDPA; the bit test survives fast math), else infinity, which
    \\    // publishes the zero of a row with no visible key.
    \\    if ((lane % 4u) == 0u) sl[row] = l > 0.0f || (as_type<uint>(l) & 0x7fffffffu) > 0x7f800000u ? l : INFINITY;
    \\    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint i = lane; i < 8u * HD; i += 32u) { const uint r = i / HD; const uint d = i - r * HD; if (q0 + r < p.q_len) { const float lr = sl[r]; output[(q0 + r) * q_stride + h * HD + d] = ss[i] / lr; } }
    \\}
;

pub const metal_dsplit_helpers =
    \\// Split-head-dim causal flash prefill (head_dim 256/512): a threadgroup takes
    \\// 8 query rows of one head; simdgroup s owns head-dim slice [s*HD/4, ...).
    \\// Per 32-key chunk each simdgroup scores its slice, the four partial score
    \\// tiles sum through threadgroup memory, every simdgroup runs the same online
    \\// softmax on the sum and accumulates P*V over its own slice.
    \\template<uint HD>
    \\inline void antfly_prefill_attention_dsplit(device const float *q, device const uchar *encoded_key, device const uchar *v_bytes, device const uint *block_table, device float *output, constant antfly_metal_paged_attention_params &p, device const uint *spans, threadgroup float *scratch, ushort lane, ushort sg, uint2 tg) {
    \\    constexpr uint SLICE = HD / 4u;
    \\    constexpr uint DT = SLICE / 8u;
    \\    const uint h = tg.y; const uint q0 = tg.x * 8u;
    \\    if (q0 >= p.q_len || h >= p.num_heads) return;
    \\    const uint kvh = h / (p.num_heads / p.num_kv_heads);
    \\    const uint q_stride = p.num_heads * HD;
    \\    const uint k_row = is_function_constant_defined(antfly_prefill_key_row_halves) ? antfly_prefill_key_row_halves : p.key_row_bytes / 2u;
    \\    const uint v_row = is_function_constant_defined(antfly_prefill_value_row_halves) ? antfly_prefill_value_row_halves : p.v_row_stride;
    \\    const float scale = rsqrt(float(HD));
    \\    const uint d0 = uint(sg) * SLICE;
    \\    // Layout: partial scores [4][8*32] f32, then per simdgroup: P [8*32] half,
    \\    // diag [64] f32, staging [8*SLICE] half (Q slice, then K/V tails).
    \\    threadgroup float *partial = scratch;
    \\    threadgroup float *own = scratch + 4u * 256u + uint(sg) * (128u + 64u + 4u * SLICE);
    \\    threadgroup half *sp = (threadgroup half *)own;
    \\    threadgroup float *sd = own + 128u;
    \\    threadgroup half *stage = (threadgroup half *)(own + 192u);
    \\    for (uint i = lane; i < 8u * SLICE; i += 32u) { uint r = i / SLICE; uint d = i - r * SLICE; stage[i] = q0 + r < p.q_len ? half(q[(q0 + r) * q_stride + h * HD + d0 + d]) : half(0.0h); }
    \\    for (uint i = lane; i < 64u; i += 32u) sd[i] = 0.0f;
    \\    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\    simdgroup_half8x8 mq[DT];
    \\    for (uint d = 0u; d < DT; ++d) simdgroup_load(mq[d], stage + d * 8u, SLICE);
    \\    simdgroup_float8x8 mo[DT];
    \\    for (uint d = 0u; d < DT; ++d) mo[d] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    const uint row = lane / 4u; const uint col0 = (lane % 4u) * 8u;
    \\    const uint qpos = p.query_position_offset + min(q0 + row, p.q_len - 1u);
    \\    float m = -INFINITY; float l = 0.0f;
    \\    const bool spans_on = is_function_constant_defined(antfly_prefill_visible_spans) && antfly_prefill_visible_spans;
    \\    const uint qlast = spans_on ? antfly_prefill_visible_last(spans, qpos) : qpos;
    \\    // A span holding an earlier row of the tile holds its last row too, so
    \\    // the last row's visible end bounds the tile's keys.
    \\    const uint last_pos = spans_on ? antfly_prefill_visible_last(spans, p.query_position_offset + min(q0 + 7u, p.q_len - 1u)) : p.query_position_offset + min(q0 + 7u, p.q_len - 1u);
    \\    const uint kv_visible = last_pos >= p.kv_position_offset ? min(p.kv_tokens, last_pos - p.kv_position_offset + 1u) : 0u;
    \\    const uint first_pos = p.query_position_offset + q0;
    \\    uint kc_start = 0u;
    \\    if (p.sliding_window != 0u && first_pos >= p.kv_position_offset + p.sliding_window) kc_start = ((first_pos - p.kv_position_offset - p.sliding_window + 1u) / 32u) * 32u;
    \\    const device half *kb = reinterpret_cast<const device half *>(encoded_key) + kvh * HD + d0;
    \\    const device half *vb = reinterpret_cast<const device half *>(v_bytes) + kvh * HD + d0;
    \\    for (uint kc = kc_start; kc < kv_visible; kc += 32u) {
    \\        #pragma clang loop unroll(full)
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            simdgroup_float8x8 s = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\            const uint b = kc + j * 8u;
    \\            if (b < p.kv_tokens) {
    \\                if (b + 8u <= p.kv_tokens) {
    \\                    const device half *kr = kb + ulong(antfly_attention_page_token(block_table, p, b)) * k_row;
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint d = 0u; d < DT; d += 4u) {
    \\                        simdgroup_half8x8 mk[4];
    \\                        #pragma clang loop unroll(full)
    \\                        for (uint u = 0u; u < 4u; ++u) simdgroup_load(mk[u], kr + (d + u) * 8u, k_row, 0, true);
    \\                        #pragma clang loop unroll(full)
    \\                        for (uint u = 0u; u < 4u; ++u) simdgroup_multiply_accumulate(s, mq[d + u], mk[u], s);
    \\                    }
    \\                } else {
    \\                    for (uint i = lane; i < 8u * SLICE; i += 32u) { uint r = i / SLICE; uint d = i - r * SLICE; stage[i] = b + r < p.kv_tokens ? kb[ulong(antfly_attention_page_token(block_table, p, b + r)) * k_row + d] : half(0.0h); }
    \\                    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                    for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mk; simdgroup_load(mk, stage + d * 8u, SLICE, 0, true); simdgroup_multiply_accumulate(s, mq[d], mk, s); }
    \\                    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                }
    \\            }
    \\            simdgroup_store(s, partial + uint(sg) * 256u + j * 8u, 32u);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        float e[8]; float mx = -INFINITY;
    \\        for (uint c = 0u; c < 8u; ++c) {
    \\            const uint col = col0 + c; const uint ki = kc + col;
    \\            const uint kpos = p.kv_position_offset + ki;
    \\            const bool ok = spans_on ? (ki < p.kv_tokens && kpos <= qlast && (p.sliding_window == 0u || kpos > qpos || qpos - kpos < p.sliding_window)) : (ki < p.kv_tokens && kpos <= qpos && (p.sliding_window == 0u || qpos - kpos < p.sliding_window));
    \\            const uint at = row * 32u + col;
    \\            const float sc = ((partial[at] + partial[256u + at]) + partial[512u + at]) + partial[768u + at];
    \\            e[c] = ok ? sc * scale : -INFINITY; mx = max(mx, e[c]);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        mx = max(mx, simd_shuffle_xor(mx, 1)); mx = max(mx, simd_shuffle_xor(mx, 2));
    \\        const float mn = max(m, mx); const float corr = m == -INFINITY ? 0.0f : exp(m - mn); float sum = 0.0f;
    \\        for (uint c = 0u; c < 8u; ++c) { const float pe = e[c] == -INFINITY ? 0.0f : exp(e[c] - mn); sum += pe; sp[row * 32u + col0 + c] = half(pe); }
    \\        sum += simd_shuffle_xor(sum, 1); sum += simd_shuffle_xor(sum, 2);
    \\        l = l * corr + sum; m = mn;
    \\        if (antfly_prefill_rescales(corr)) {
    \\            if ((lane % 4u) == 0u) sd[row * 9u] = corr;
    \\            simdgroup_barrier(mem_flags::mem_threadgroup);
    \\            simdgroup_float8x8 md; simdgroup_load(md, sd, 8u);
    \\            #pragma clang loop unroll(full)
    \\            for (uint d = 0u; d < DT; ++d) simdgroup_multiply(mo[d], md, mo[d]);
    \\        }
    \\        #pragma clang loop unroll(full)
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            const uint b = kc + j * 8u;
    \\            if (b >= p.kv_tokens) continue;
    \\            simdgroup_half8x8 mp; simdgroup_load(mp, sp + j * 8u, 32u);
    \\            if (b + 8u <= p.kv_tokens) {
    \\                const device half *vr = vb + ulong(antfly_attention_page_token(block_table, p, b)) * v_row;
    \\                #pragma clang loop unroll(full)
    \\                for (uint d = 0u; d < DT; d += 4u) {
    \\                    simdgroup_half8x8 mv[4];
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint u = 0u; u < 4u; ++u) simdgroup_load(mv[u], vr + (d + u) * 8u, v_row);
    \\                    #pragma clang loop unroll(full)
    \\                    for (uint u = 0u; u < 4u; ++u) simdgroup_multiply_accumulate(mo[d + u], mp, mv[u], mo[d + u]);
    \\                }
    \\            } else {
    \\                for (uint i = lane; i < 8u * SLICE; i += 32u) { uint r = i / SLICE; uint d = i - r * SLICE; stage[i] = b + r < p.kv_tokens ? vb[ulong(antfly_attention_page_token(block_table, p, b + r)) * v_row + d] : half(0.0h); }
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mv; simdgroup_load(mv, stage + d * 8u, SLICE); simdgroup_multiply_accumulate(mo[d], mp, mv, mo[d]); }
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\            }
    \\        }
    \\    }
    \\    // Output through the partial-score area, one simdgroup at a time.
    \\    for (uint s2 = 0u; s2 < 4u; ++s2) {
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        if (uint(sg) == s2) {
    \\            threadgroup float *so = partial;
    \\            for (uint d = 0u; d < DT; ++d) simdgroup_store(mo[d], so + d * 8u, SLICE);
    \\            threadgroup float *sl = sd + 8u;
    \\            // The row's divisor, as in the row-owned schedule.
    \\            if ((lane % 4u) == 0u) sl[row] = l > 0.0f || (as_type<uint>(l) & 0x7fffffffu) > 0x7f800000u ? l : INFINITY;
    \\            simdgroup_barrier(mem_flags::mem_threadgroup);
    \\            for (uint i = lane; i < 8u * SLICE; i += 32u) { const uint r = i / SLICE; const uint d = i - r * SLICE; if (q0 + r < p.q_len) { const float lr = sl[r]; output[(q0 + r) * q_stride + h * HD + d0 + d] = so[i] / lr; } }
    \\        }
    \\    }
    \\}
;

/// Threadgroup memory of the split-head-dim schedule (head_dim 256/512).
pub fn dsplitMemoryBytes(head_dim: usize) usize {
    return (4 * 256 + 4 * (192 + head_dim)) * @sizeOf(f32);
}

/// The CUDA paged relative prefill: 16-key pages through tensor-core tiles of
/// 128 (or 192) query rows by 64 keys (`mma.m16n8k16` BF16), with the
/// relative-position bias, sinks and gate of `decode_attention_online.zig`'s
/// order. The chunked, pipelined-global and fused-relative-projection
/// (`r_norm @ basis` in registers) schedules are entries of one tile
/// template. Spliced into that order's CUDA program, which supplies the
/// shared parameter block, page lookup and partial store.
pub const cuda_paged_relative_tiles =
    \\namespace antfly_paged_relative_attention_bf16 {
    \\constexpr unsigned mma_keys = 64;
    \\constexpr unsigned mma_vector = 8;
    \\
    \\__device__ unsigned cache_tile_column(unsigned row, unsigned feature) {
    \\    // Rotate 16-byte segments in each row to distribute the 8-row MMA
    \\    // operands across the 32 shared-memory banks.
    \\    return feature ^ ((row & 7) * mma_vector);
    \\}
    \\
    \\__device__ uint32_t read_pair(const __nv_bfloat16* row, unsigned feature) {
    \\    return *reinterpret_cast<const uint32_t*>(row + feature);
    \\}
    \\
    \\__device__ uint32_t pack_pair(__nv_bfloat16 a, __nv_bfloat16 b) {
    \\    return uint32_t(__bfloat16_as_ushort(a)) | (uint32_t(__bfloat16_as_ushort(b)) << 16);
    \\}
    \\
    \\template<bool Transpose>
    \\__device__ void load_matrix_pair(const __nv_bfloat16* source, uint32_t& a, uint32_t& b) {
    \\    const uint32_t offset = __cvta_generic_to_shared(source);
    \\    if constexpr (Transpose) {
    \\        asm("ldmatrix.sync.aligned.m8n8.x2.trans.shared.b16 {%0, %1}, [%2];"
    \\            : "=r"(a), "=r"(b) : "r"(offset));
    \\    } else {
    \\        asm("ldmatrix.sync.aligned.m8n8.x2.shared.b16 {%0, %1}, [%2];"
    \\            : "=r"(a), "=r"(b) : "r"(offset));
    \\    }
    \\}
    \\
    \\template<bool Transpose>
    \\__device__ void load_matrix_quad(const __nv_bfloat16* source, uint32_t (&b)[4]) {
    \\    const uint32_t offset = __cvta_generic_to_shared(source);
    \\    if constexpr (Transpose) {
    \\        asm("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0, %1, %2, %3}, [%4];"
    \\            : "=r"(b[0]), "=r"(b[1]), "=r"(b[2]), "=r"(b[3]) : "r"(offset));
    \\    } else {
    \\        asm("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0, %1, %2, %3}, [%4];"
    \\            : "=r"(b[0]), "=r"(b[1]), "=r"(b[2]), "=r"(b[3]) : "r"(offset));
    \\    }
    \\}
    \\
    \\__device__ void copy_cache_vector(__nv_bfloat16* dst, const __nv_bfloat16* src, bool valid) {
    \\    const uint32_t offset = __cvta_generic_to_shared(dst);
    \\    const unsigned size = valid ? 16 : 0;
    \\    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;" :: "r"(offset), "l"(src), "r"(size) : "memory");
    \\}
    \\
    \\__device__ uint32_t cache_page16(const PagedRelativeAttentionParams& p, unsigned position, unsigned first_page) {
    \\    const unsigned logical = position / 16 - first_page;
    \\    const uint32_t page = logical < p.page_count ? p.page_ids[logical] : UINT32_MAX;
    \\    return page < p.physical_pages ? page : UINT32_MAX;
    \\}
    \\
    \\__device__ uint32_t cache_page16(const PagedRelativeAttentionParams& p, unsigned position) {
    \\    return cache_page16(p, position, p.first_page);
    \\}
    \\
    \\using RelativeTile = __nv_bfloat16[mma_keys][head_dim];
    \\
    \\template<unsigned Threads, bool WideGlobal>
    \\__device__ void prefetch_kv_tile(const PagedRelativeAttentionParams& p,
    \\                                  unsigned tile, unsigned end, unsigned kv_head,
    \\                                  RelativeTile& keys, RelativeTile& values, uint32_t* page_cache) {
    \\    #pragma unroll
    \\    for (unsigned index = threadIdx.x * mma_vector; index < mma_keys * head_dim; index += Threads * mma_vector) {
    \\        const unsigned row = index / head_dim;
    \\        const unsigned feature = index % head_dim;
    \\        const unsigned page = cache_page16(p, tile + row);
    \\        if (feature == 0 && row % 16 == 0) page_cache[row / 16] = page;
    \\        const bool present = page != UINT32_MAX && tile + row < end;
    \\        const size_t offset = present ? ((size_t(page) * 16 + row % 16) * (WideGlobal ? 8u : p.kv_heads) + kv_head) * head_dim + feature : 0;
    \\        const unsigned column = cache_tile_column(row, feature);
    \\        copy_cache_vector(&keys[row][column], p.keys + offset, present);
    \\        copy_cache_vector(&values[row][column], p.values + offset, present);
    \\    }
    \\    asm volatile("cp.async.commit_group;" ::: "memory");
    \\}
    \\
    \\__device__ void relative_mma(
    \\    float (&out)[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1
    \\) {
    \\    asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
    \\        "{%0, %1, %2, %3}, {%4, %5, %6, %7}, {%8, %9}, {%0, %1, %2, %3};"
    \\        : "+f"(out[0]), "+f"(out[1]), "+f"(out[2]), "+f"(out[3])
    \\        : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
    \\}
    \\
    \\__device__ float query_score(float dot, const PagedRelativeAttentionParams& p,
    \\                             size_t query_head, unsigned position, unsigned key, bool present, bool distant) {
    \\    if (!present) return -INFINITY;
    \\    float bias = 0.0f;
    \\    if (!distant) {
    \\        const unsigned distance = position - key;
    \\        if (key > position || (p.window && distance >= p.window)) return -INFINITY;
    \\        if (distance < p.relative_extent)
    \\            bias = __bfloat162float(p.relative[query_head * p.relative_extent + distance]);
    \\    }
    \\    return dot * p.score_scale + bias;
    \\}
    \\
    \\constexpr unsigned rel_width = 16;
    \\constexpr unsigned relative_columns = 72; // 64 keys plus one tile column for the within-warp shear
    \\struct ProbabilityPair {
    \\    uint32_t high;
    \\    uint32_t low;
    \\};
    \\__device__ ProbabilityPair probability_pair(const float (&prob)[4], unsigned i) {
    \\    const float a = prob[i];
    \\    const float b = prob[i + 1];
    \\    uint32_t high, low;
    \\    asm("cvt.rn.bf16x2.f32 %0, %2, %1;" : "=r"(high) : "f"(a), "f"(b));
    \\    const float da = a - __uint_as_float(high << 16);
    \\    const float db = b - __uint_as_float(high & 0xffff0000u);
    \\    asm("cvt.rn.bf16x2.f32 %0, %2, %1;" : "=r"(low) : "f"(da), "f"(db));
    \\    return {high, low};
    \\}
    \\
    \\template<bool Pipeline = false, bool FusedRelative = false, bool WideGlobal = false>
    \\__device__ __forceinline__ void paged_relative_tile(
    \\    const PagedRelativeAttentionParams& p, unsigned query_rows,
    \\    const __nv_bfloat16* relative_query = nullptr, const __nv_bfloat16* basis = nullptr
    \\) {
    \\    // The wide tile has 12 warps and fits 64 queries at three heads per KV head.
    \\    constexpr unsigned Rows = WideGlobal ? 192 : 128;
    \\    constexpr unsigned threads = Rows * 2;
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const unsigned warp = threadIdx.x / 32;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned pair = (lane % 4) * 2;
    \\    const unsigned gqa = WideGlobal ? 3u : p.q_heads / p.kv_heads;
    \\    const unsigned tile_rows = Rows / gqa;
    \\    const unsigned first_row = blockIdx.x * tile_rows;
    \\    const unsigned kv_head = WideGlobal ? blockIdx.y : blockIdx.y % p.kv_heads;
    \\    const unsigned split = WideGlobal ? 0u : blockIdx.y / p.kv_heads;
    \\    const unsigned row_pair[2] = {warp * 16 + quad, warp * 16 + quad + 8};
    \\    unsigned pos[2];
    \\    size_t query_head[2];
    \\    bool valid[2];
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < 2; ++r) {
    \\        const unsigned row = first_row + row_pair[r] / gqa;
    \\        pos[r] = p.query_start + row;
    \\        query_head[r] = size_t(row) * (WideGlobal ? 24u : p.q_heads) + kv_head * gqa + row_pair[r] % gqa;
    \\        valid[r] = row < query_rows && row_pair[r] < tile_rows * gqa;
    \\    }
    \\
    \\    __shared__ __align__(16) RelativeTile single_keys;
    \\    __shared__ __align__(16) RelativeTile single_values;
    \\    extern __shared__ __align__(16) __nv_bfloat16 double_buffer_storage[];
    \\    auto* double_buffer = reinterpret_cast<RelativeTile*>(double_buffer_storage);
    \\    auto* bias = reinterpret_cast<__nv_bfloat16 (*)[relative_columns]>(double_buffer + (Pipeline ? 4 : 2));
    \\    __shared__ uint32_t pages[mma_keys / 16];
    \\    __shared__ uint32_t pipeline_pages[2][mma_keys / 16];
    \\    uint32_t q[head_dim / 16][4];
    \\    #pragma unroll
    \\    for (unsigned d = 0; d < head_dim / 16; ++d) {
    \\        const unsigned element = d * 16 + pair;
    \\        const auto* low = p.query + (valid[0] ? query_head[0] * head_dim : 0);
    \\        const auto* high = p.query + (valid[1] ? query_head[1] * head_dim : 0);
    \\        q[d][0] = read_pair(low, element);
    \\        q[d][1] = read_pair(high, element);
    \\        q[d][2] = read_pair(low, element + 8);
    \\        q[d][3] = read_pair(high, element + 8);
    \\    }
    \\
    \\    uint32_t rq[4];
    \\    if constexpr (FusedRelative) {
    \\        const auto* low = relative_query + (valid[0] ? query_head[0] * rel_width : 0);
    \\        const auto* high = relative_query + (valid[1] ? query_head[1] * rel_width : 0);
    \\        rq[0] = read_pair(low, pair);
    \\        rq[1] = read_pair(high, pair);
    \\        rq[2] = read_pair(low, pair + 8);
    \\        rq[3] = read_pair(high, pair + 8);
    \\    }
    \\    const unsigned warp_first = p.query_start + first_row + warp * 16 / gqa;
    \\    const unsigned first = p.query_start + first_row;
    \\    const unsigned end = p.query_start + min(query_rows, first_row + tile_rows);
    \\    const unsigned lower = !WideGlobal && p.window && first + 1 > p.window ? first + 1 - p.window : 0;
    \\    const unsigned begin = max(lower, p.visible_start);
    \\    float maximum[2] = {-INFINITY, -INFINITY};
    \\    float denom[2] = {};
    \\    float output[head_dim / 8][4] = {};
    \\    const unsigned first_tile = (begin & ~(mma_keys - 1)) + split * mma_keys;
    \\    const unsigned stride = (WideGlobal ? 1u : p.splits) * mma_keys;
    \\    unsigned buffer = 0;
    \\    if constexpr (Pipeline) {
    \\        if (first_tile < end) prefetch_kv_tile<threads, WideGlobal>(p, first_tile, end, kv_head, double_buffer[0], double_buffer[1], pipeline_pages[0]);
    \\    }
    \\    for (unsigned tile = first_tile; tile < end; tile += stride) {
    \\        auto& keys = (Pipeline || FusedRelative) ? double_buffer[buffer * 2] : single_keys;
    \\        auto& values = (Pipeline || FusedRelative) ? double_buffer[buffer * 2 + 1] : single_values;
    \\        const unsigned tile_last = tile + mma_keys - 1;
    \\        const bool distant = (WideGlobal || p.window == 0) && tile >= begin &&
    \\            tile_last <= first && (WideGlobal ? 1024u : p.relative_extent) <= first - tile_last;
    \\        if constexpr (Pipeline) {
    \\            const unsigned next_tile = tile + stride;
    \\            if (next_tile < end) {
    \\                const unsigned next_buffer = (buffer ^ 1) * 2;
    \\                prefetch_kv_tile<threads, WideGlobal>(p, next_tile, end, kv_head, double_buffer[next_buffer], double_buffer[next_buffer + 1], pipeline_pages[buffer ^ 1]);
    \\                asm volatile("cp.async.wait_group 1;" ::: "memory");
    \\            } else {
    \\                asm volatile("cp.async.wait_group 0;" ::: "memory");
    \\            }
    \\        } else {
    \\            if (threadIdx.x < mma_keys / 16) pages[threadIdx.x] = cache_page16(p, tile + threadIdx.x * 16);
    \\            __syncthreads();
    \\            #pragma unroll
    \\            for (unsigned index = threadIdx.x * mma_vector; index < mma_keys * head_dim; index += threads * mma_vector) {
    \\                const unsigned row = index / head_dim;
    \\                const unsigned feature = index % head_dim;
    \\                const unsigned page = pages[row / 16];
    \\                const bool present = page != UINT32_MAX && tile + row < end;
    \\                const size_t offset = present ? ((size_t(page) * 16 + row % 16) * p.kv_heads + kv_head) * head_dim + feature : 0;
    \\                const unsigned column = cache_tile_column(row, feature);
    \\                copy_cache_vector(&keys[row][column], p.keys + offset, present);
    \\                copy_cache_vector(&values[row][column], p.values + offset, present);
    \\            }
    \\            asm volatile("cp.async.commit_group;\n\tcp.async.wait_group 0;" ::: "memory");
    \\        }
    \\        __syncthreads();
    \\
    \\        float scores[mma_keys / 8][4] = {};
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < head_dim / 16; ++d) {
    \\            if constexpr (WideGlobal) {
    \\                #pragma unroll
    \\                for (unsigned n = 0; n < mma_keys / 8; n += 2) {
    \\                    uint32_t packed[4];
    \\                    const unsigned row = n * 8 + (lane & 7) + (lane >> 4) * 8;
    \\                    const unsigned feature = d * 16 + (lane & 8);
    \\                    load_matrix_quad<false>(&keys[row][cache_tile_column(row, feature)], packed);
    \\                    relative_mma(scores[n], q[d][0], q[d][1], q[d][2], q[d][3], packed[0], packed[1]);
    \\                    relative_mma(scores[n + 1], q[d][0], q[d][1], q[d][2], q[d][3], packed[2], packed[3]);
    \\                }
    \\            } else {
    \\                #pragma unroll
    \\                for (unsigned n = 0; n < mma_keys / 8; ++n) {
    \\                    uint32_t b0, b1;
    \\                    const unsigned row = n * 8 + (lane & 7);
    \\                    const unsigned feature = d * 16 + (lane & 8);
    \\                    load_matrix_pair<false>(&keys[row][cache_tile_column(row, feature)], b0, b1);
    \\                    relative_mma(scores[n], q[d][0], q[d][1], q[d][2], q[d][3], b0, b1);
    \\                }
    \\            }
    \\        }
    \\        if constexpr (FusedRelative) {
    \\            if (!distant) {
    \\                #pragma unroll
    \\                // Each warp computes relative logits at a shared query position,
    \\                // then shifts the column index by each query's position in the warp.
    \\                for (unsigned n = 0; n < relative_columns / 8; ++n) {
    \\                    const int distance = int(warp_first) - int(tile + n * 8 + quad) + 8;
    \\                    const bool present = unsigned(distance) < (WideGlobal ? 1024u : p.relative_extent);
    \\                    const auto* base = basis + (present ? size_t(distance) * rel_width : 0);
    \\                    const uint32_t b0 = present ? read_pair(base, pair) : 0;
    \\                    const uint32_t b1 = present ? read_pair(base, pair + 8) : 0;
    \\                    float local[4] = {};
    \\                    relative_mma(local, rq[0], rq[1], rq[2], rq[3], b0, b1);
    \\                    #pragma unroll
    \\                    for (unsigned r = 0; r < 2; ++r)
    \\                        *reinterpret_cast<uint32_t*>(&bias[row_pair[r]][n * 8 + pair]) =
    \\                            pack_pair(__float2bfloat16_rn(local[2 * r]), __float2bfloat16_rn(local[2 * r + 1]));
    \\                }
    \\                __syncwarp();
    \\            }
    \\        }
    \\        float next_max[2] = {maximum[0], maximum[1]};
    \\        // A distant tile is wholly causal and outside the relative-bias range.
    \\        if (Pipeline && distant) {
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < mma_keys / 8; ++n) {
    \\                const bool present = pipeline_pages[buffer][n / 2] != UINT32_MAX;
    \\                #pragma unroll
    \\                for (unsigned r = 0; r < 2; ++r) {
    \\                    const bool allowed = valid[r] && present;
    \\                    scores[n][2 * r] = allowed ? scores[n][2 * r] * p.score_scale + 0.0f : -INFINITY;
    \\                    scores[n][2 * r + 1] = allowed ? scores[n][2 * r + 1] * p.score_scale + 0.0f : -INFINITY;
    \\                    next_max[r] = fmaxf(next_max[r], fmaxf(scores[n][2 * r], scores[n][2 * r + 1]));
    \\                }
    \\            }
    \\        } else {
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < mma_keys / 8; ++n) {
    \\                const unsigned key = tile + n * 8 + pair;
    \\                const bool present = (Pipeline ? pipeline_pages[buffer][n / 2] : pages[n / 2]) != UINT32_MAX;
    \\                #pragma unroll
    \\                for (unsigned r = 0; r < 2; ++r) {
    \\                    if constexpr (FusedRelative) {
    \\                        #pragma unroll
    \\                        for (unsigned i = 0; i < 2; ++i) {
    \\                            const unsigned col = key + i;
    \\                            const unsigned distance = pos[r] - col;
    \\                            const bool allowed = valid[r] && present && col >= begin &&
    \\                                (distant || (col <= pos[r] && (WideGlobal || !p.window || distance < p.window)));
    \\                            const float rel = !distant && distance < (WideGlobal ? 1024u : p.relative_extent) ?
    \\                                __bfloat162float(bias[row_pair[r]][n * 8 + pair + i + 8 - (pos[r] - warp_first)]) : 0.0f;
    \\                            scores[n][2 * r + i] = allowed ? scores[n][2 * r + i] * p.score_scale + rel : -INFINITY;
    \\                        }
    \\                    } else {
    \\                        scores[n][2 * r] = query_score(scores[n][2 * r], p, query_head[r], pos[r], key, valid[r] && present && key >= begin, distant);
    \\                        scores[n][2 * r + 1] = query_score(scores[n][2 * r + 1], p, query_head[r], pos[r], key + 1, valid[r] && present && key + 1 >= begin, distant);
    \\                    }
    \\                    next_max[r] = fmaxf(next_max[r], fmaxf(scores[n][2 * r], scores[n][2 * r + 1]));
    \\                }
    \\            }
    \\        }
    \\
    \\        float carry[2];
    \\        #pragma unroll
    \\        for (unsigned r = 0; r < 2; ++r) {
    \\            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 1));
    \\            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 2));
    \\            carry[r] = next_max[r] == -INFINITY ? 1.0f : __expf(maximum[r] - next_max[r]);
    \\            const float center = next_max[r] == -INFINITY ? 0.0f : next_max[r];
    \\            float sum = 0.0f;
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < mma_keys / 8; ++n) {
    \\                scores[n][2 * r] = __expf(scores[n][2 * r] - center);
    \\                scores[n][2 * r + 1] = __expf(scores[n][2 * r + 1] - center);
    \\                sum += scores[n][2 * r] + scores[n][2 * r + 1];
    \\            }
    \\            sum += __shfl_xor_sync(0xffffffff, sum, 1);
    \\            sum += __shfl_xor_sync(0xffffffff, sum, 2);
    \\            denom[r] = __fmaf_rn(denom[r], carry[r], sum);
    \\            maximum[r] = next_max[r];
    \\        }
    \\
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < head_dim / 8; ++d) {
    \\            output[d][0] *= carry[0];
    \\            output[d][1] *= carry[0];
    \\            output[d][2] *= carry[1];
    \\            output[d][3] *= carry[1];
    \\        }
    \\        #pragma unroll
    \\        for (unsigned n = 0; n < mma_keys / 8; n += 2) {
    \\            const ProbabilityPair p0 = probability_pair(scores[n], 0);
    \\            const ProbabilityPair p1 = probability_pair(scores[n], 2);
    \\            const ProbabilityPair p2 = probability_pair(scores[n + 1], 0);
    \\            const ProbabilityPair p3 = probability_pair(scores[n + 1], 2);
    \\            if constexpr (WideGlobal) {
    \\                #pragma unroll
    \\                for (unsigned d = 0; d < head_dim / 8; d += 2) {
    \\                    uint32_t packed[4];
    \\                    const unsigned row = n * 8 + (lane & 15);
    \\                    const unsigned feature = (d + (lane >> 4)) * 8;
    \\                    load_matrix_quad<true>(&values[row][cache_tile_column(row, feature)], packed);
    \\                    relative_mma(output[d], p0.high, p1.high, p2.high, p3.high, packed[0], packed[1]);
    \\                    relative_mma(output[d], p0.low, p1.low, p2.low, p3.low, packed[0], packed[1]);
    \\                    relative_mma(output[d + 1], p0.high, p1.high, p2.high, p3.high, packed[2], packed[3]);
    \\                    relative_mma(output[d + 1], p0.low, p1.low, p2.low, p3.low, packed[2], packed[3]);
    \\                }
    \\            } else {
    \\                #pragma unroll
    \\                for (unsigned d = 0; d < head_dim / 8; ++d) {
    \\                    uint32_t b0, b1;
    \\                    const unsigned row = n * 8 + (lane & 15);
    \\                    load_matrix_pair<true>(&values[row][cache_tile_column(row, d * 8)], b0, b1);
    \\                    relative_mma(output[d], p0.high, p1.high, p2.high, p3.high, b0, b1);
    \\                    relative_mma(output[d], p0.low, p1.low, p2.low, p3.low, b0, b1);
    \\                }
    \\            }
    \\        }
    \\        __syncthreads();
    \\        if constexpr (Pipeline) buffer ^= 1;
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < 2; ++r) {
    \\        if (!valid[r]) continue;
    \\        if (WideGlobal || p.splits == 1) {
    \\            const float sink = __bfloat162float(p.sinks[query_head[r]]);
    \\            const float center = fmaxf(sink, maximum[r]);
    \\            const float mass = expf(maximum[r] - center);
    \\            const float total = __fmaf_rn(mass, denom[r], expf(sink - center));
    \\            #pragma unroll
    \\            for (unsigned d = 0; d < head_dim / 8; ++d) {
    \\                const size_t idx = query_head[r] * head_dim + d * 8 + pair;
    \\                const float gate0 = __bfloat162float(p.gate[idx]);
    \\                const float gate1 = __bfloat162float(p.gate[idx + 1]);
    \\                p.output[idx] = antfly_gated_attention_output(__fmaf_rn(mass, output[d][r * 2], 0.0f), total, gate0);
    \\                p.output[idx + 1] = antfly_gated_attention_output(__fmaf_rn(mass, output[d][r * 2 + 1], 0.0f), total, gate1);
    \\            }
    \\            continue;
    \\        }
    \\        float* dst = p.partials + (query_head[r] * p.splits + split) * partial_width;
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < head_dim / 8; ++d) {
    \\            dst[d * 8 + pair] = output[d][r * 2];
    \\            dst[d * 8 + pair + 1] = output[d][r * 2 + 1];
    \\        }
    \\        if (pair == 0) {
    \\            dst[head_dim] = maximum[r];
    \\            dst[head_dim + 1] = denom[r];
    \\        }
    \\    }
    \\}
    \\} // namespace antfly_paged_relative_attention_bf16
    \\
    \\// Each warp owns 16 token/head rows and keeps its softmax and MMA
    \\// accumulators in registers. Warps share the page translations and KV tiles.
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_paged_relative_gqa_d128_bf16_page16_m128n64_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p, unsigned query_rows
    \\) {
    \\    paged_relative_tile<>(p, query_rows);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_paged_relative_gqa_d128_bf16_page16_m128n64_pipeline(
    \\    const __grid_constant__ PagedRelativeAttentionParams p, unsigned query_rows
    \\) {
    \\    paged_relative_tile<true>(p, query_rows);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_paged_relative_gqa_d128_bf16_page16_m128n64_fused_relative(
    \\    const __grid_constant__ PagedRelativeAttentionParams p, unsigned query_rows,
    \\    const __nv_bfloat16* relative_query, const __nv_bfloat16* relative_basis
    \\) {
    \\    paged_relative_tile<false, true>(p, query_rows, relative_query, relative_basis);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_paged_relative_gqa_d128_bf16_page16_m128n64_pipeline_fused_relative(
    \\    const __grid_constant__ PagedRelativeAttentionParams p, unsigned query_rows,
    \\    const __nv_bfloat16* relative_query, const __nv_bfloat16* relative_basis
    \\) {
    \\    paged_relative_tile<true, true>(p, query_rows, relative_query, relative_basis);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(384, 1)
    \\void antfly_paged_relative_gqa_d128_bf16_page16_m192n64_pipeline_fused_relative(
    \\    const __grid_constant__ PagedRelativeAttentionParams p, unsigned query_rows,
    \\    const __nv_bfloat16* relative_query, const __nv_bfloat16* relative_basis
    \\) {
    \\    paged_relative_tile<true, true, true>(p, query_rows, relative_query, relative_basis);
    \\}
    \\
;

/// A causal prefill over a token-major paged F16 cache, as tensor-core tiles.
pub const PagedCausal = struct {
    name: []const u8,
    head_dim: u32,
    /// Also render `<varlen>`: packed sequences of different lengths, one
    /// z-block each (`renderCudaPagedCausalVarlenEntry`).
    varlen: ?[]const u8 = null,
    /// Also render the packed entry with F16 queries and BF16 output.
    varlen_f16q_bf16o: ?[]const u8 = null,
};

/// The CUDA causal paged prefill: F32 queries against 16-token pages of F16
/// keys and values, F32 output. A block takes one KV head and 128 query rows
/// (`128 / (heads / kv_heads)` tokens by the heads of that group) against
/// tiles of 64 keys, so the heads of a group share each staged tile. A warp
/// owns 16 rows and keeps its queries, online softmax and output in
/// registers (`mma.m16n8k16` F16). Grid `(ceil(rows / (128 / group)),
/// kv_heads)`, 256 threads. Head dim 256 takes 64 rows a block with the
/// queries in shared memory (`pagedCausalSharedBytes`), 128 threads. Keys are positions `[0, query_start + rows)`;
/// row `i` sees positions up to `query_start + i`. `page_count == 0` is the
/// identity page table. With the identity table a grid of `batch` z-blocks
/// takes `batch` independent sequences of one shape in one launch: sequence
/// `z` reads `query`/writes `output` from row `z * rows` and reads `keys` and
/// `values` from token `z * capacity` (a right-padded batch's contiguous
/// planes).
pub const cuda_paged_causal_tiles =
    \\namespace antfly_paged_causal_prefill_f16 {
    \\constexpr unsigned tile_keys = 64;
    \\constexpr unsigned vector = 8;
    \\
    \\__device__ unsigned tile_column(unsigned row, unsigned feature) {
    \\    // Rotate 16-byte segments in each row to distribute the 8-row MMA
    \\    // operands across the 32 shared-memory banks.
    \\    return feature ^ ((row & 7) * vector);
    \\}
    \\
    \\__device__ uint32_t pack_pair(float a, float b) {
    \\    return uint32_t(__half_as_ushort(__float2half_rn(a))) | (uint32_t(__half_as_ushort(__float2half_rn(b))) << 16);
    \\}
    \\
    \\// F16 queries are the F32 queries rounded as `pack_pair` rounds them.
    \\__device__ uint32_t pack_pair(__half a, __half b) {
    \\    return uint32_t(__half_as_ushort(a)) | (uint32_t(__half_as_ushort(b)) << 16);
    \\}
    \\
    \\__device__ __half to_half(float a) { return __float2half_rn(a); }
    \\__device__ __half to_half(__half a) { return a; }
    \\
    \\__device__ void store_output(float* output, size_t index, float value) { output[index] = value; }
    \\
    \\// BF16 output: the F32 value rounded to nearest even (`antfly_f32_to_bf16`).
    \\__device__ void store_output(unsigned short* output, size_t index, float value) {
    \\    const unsigned bits = __float_as_uint(value);
    \\    output[index] = (unsigned short)((bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16);
    \\}
    \\
    \\template<bool Transpose>
    \\__device__ void load_pair(const __half* source, uint32_t& a, uint32_t& b) {
    \\    const uint32_t offset = __cvta_generic_to_shared(source);
    \\    if constexpr (Transpose) {
    \\        asm("ldmatrix.sync.aligned.m8n8.x2.trans.shared.b16 {%0, %1}, [%2];"
    \\            : "=r"(a), "=r"(b) : "r"(offset));
    \\    } else {
    \\        asm("ldmatrix.sync.aligned.m8n8.x2.shared.b16 {%0, %1}, [%2];"
    \\            : "=r"(a), "=r"(b) : "r"(offset));
    \\    }
    \\}
    \\
    \\__device__ void copy_vector(__half* dst, const __half* src, bool valid) {
    \\    const uint32_t offset = __cvta_generic_to_shared(dst);
    \\    const unsigned size = valid ? 16 : 0;
    \\    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;" :: "r"(offset), "l"(src), "r"(size) : "memory");
    \\}
    \\
    \\__device__ void mma(float (&out)[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    \\    asm("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 "
    \\        "{%0, %1, %2, %3}, {%4, %5, %6, %7}, {%8, %9}, {%0, %1, %2, %3};"
    \\        : "+f"(out[0]), "+f"(out[1]), "+f"(out[2]), "+f"(out[3])
    \\        : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
    \\}
    \\
    \\template<unsigned HeadDim, typename Query = float, typename Output = float>
    \\__device__ __forceinline__ void tile(
    \\    Output* output, const Query* query, const __half* keys, const __half* values, const uint32_t* page_ids,
    \\    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
    \\    unsigned query_start, float scale
    \\) {
    \\    constexpr unsigned Rows = 128;
    \\    constexpr unsigned threads = Rows * 2;
    \\    using Tile = __half[tile_keys][HeadDim];
    \\    const unsigned group = kv_heads ? heads / kv_heads : 0;
    \\    if (blockDim.x != threads || group == 0 || group > 16 || (group & (group - 1)) != 0 ||
    \\        group * kv_heads != heads || rows == 0) return;
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const unsigned warp = threadIdx.x / 32;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned pair = (lane % 4) * 2;
    \\    const unsigned tile_rows = Rows / group;
    \\    const unsigned first_row = blockIdx.x * tile_rows;
    \\    const unsigned kv_head = blockIdx.y;
    \\    if (first_row >= rows || kv_head >= kv_heads) return;
    \\    const unsigned row_pair[2] = {warp * 16 + quad, warp * 16 + quad + 8};
    \\    unsigned pos[2];
    \\    size_t query_head[2];
    \\    bool valid[2];
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < 2; ++r) {
    \\        const unsigned row = first_row + row_pair[r] / group;
    \\        pos[r] = query_start + row;
    \\        query_head[r] = size_t(row) * heads + kv_head * group + row_pair[r] % group;
    \\        valid[r] = row < rows;
    \\    }
    \\
    \\    __shared__ __align__(16) Tile key_tile;
    \\    __shared__ __align__(16) Tile value_tile;
    \\    __shared__ uint32_t pages[tile_keys / 16];
    \\    uint32_t q[HeadDim / 16][4];
    \\    #pragma unroll
    \\    for (unsigned d = 0; d < HeadDim / 16; ++d) {
    \\        const unsigned element = d * 16 + pair;
    \\        const Query* low = query + (valid[0] ? query_head[0] * HeadDim : 0);
    \\        const Query* high = query + (valid[1] ? query_head[1] * HeadDim : 0);
    \\        q[d][0] = pack_pair(low[element], low[element + 1]);
    \\        q[d][1] = pack_pair(high[element], high[element + 1]);
    \\        q[d][2] = pack_pair(low[element + 8], low[element + 9]);
    \\        q[d][3] = pack_pair(high[element + 8], high[element + 9]);
    \\    }
    \\
    \\    const unsigned end = query_start + min(rows, first_row + tile_rows);
    \\    float maximum[2] = {-INFINITY, -INFINITY};
    \\    float denom[2] = {};
    \\    float out[HeadDim / 8][4] = {};
    \\    for (unsigned first_key = 0; first_key < end; first_key += tile_keys) {
    \\        if (threadIdx.x < tile_keys / 16) {
    \\            const unsigned logical = first_key / 16 + threadIdx.x;
    \\            const uint32_t page = page_count == 0 ? logical : logical < page_count ? page_ids[logical] : UINT32_MAX;
    \\            pages[threadIdx.x] = page != UINT32_MAX && size_t(page) * 16 < capacity ? page : UINT32_MAX;
    \\        }
    \\        __syncthreads();
    \\        #pragma unroll
    \\        for (unsigned index = threadIdx.x * vector; index < tile_keys * HeadDim; index += threads * vector) {
    \\            const unsigned row = index / HeadDim;
    \\            const unsigned feature = index % HeadDim;
    \\            const uint32_t page = pages[row / 16];
    \\            const bool present = page != UINT32_MAX && first_key + row < end;
    \\            const size_t offset = present ? ((size_t(page) * 16 + row % 16) * kv_heads + kv_head) * HeadDim + feature : 0;
    \\            const unsigned column = tile_column(row, feature);
    \\            copy_vector(&key_tile[row][column], keys + offset, present);
    \\            copy_vector(&value_tile[row][column], values + offset, present);
    \\        }
    \\        asm volatile("cp.async.commit_group;\n\tcp.async.wait_group 0;" ::: "memory");
    \\        __syncthreads();
    \\
    \\        float scores[tile_keys / 8][4] = {};
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < HeadDim / 16; ++d) {
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < tile_keys / 8; ++n) {
    \\                uint32_t b0, b1;
    \\                const unsigned row = n * 8 + (lane & 7);
    \\                const unsigned feature = d * 16 + (lane & 8);
    \\                load_pair<false>(&key_tile[row][tile_column(row, feature)], b0, b1);
    \\                mma(scores[n], q[d][0], q[d][1], q[d][2], q[d][3], b0, b1);
    \\            }
    \\        }
    \\        float next_max[2] = {maximum[0], maximum[1]};
    \\        #pragma unroll
    \\        for (unsigned n = 0; n < tile_keys / 8; ++n) {
    \\            const unsigned key = first_key + n * 8 + pair;
    \\            const bool present = pages[n / 2] != UINT32_MAX;
    \\            #pragma unroll
    \\            for (unsigned r = 0; r < 2; ++r) {
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < 2; ++i) {
    \\                    const bool allowed = valid[r] && present && key + i <= pos[r];
    \\                    scores[n][2 * r + i] = allowed ? scores[n][2 * r + i] * scale : -INFINITY;
    \\                }
    \\                next_max[r] = fmaxf(next_max[r], fmaxf(scores[n][2 * r], scores[n][2 * r + 1]));
    \\            }
    \\        }
    \\
    \\        float carry[2];
    \\        #pragma unroll
    \\        for (unsigned r = 0; r < 2; ++r) {
    \\            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 1));
    \\            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 2));
    \\            carry[r] = next_max[r] == -INFINITY ? 1.0f : __expf(maximum[r] - next_max[r]);
    \\            const float center = next_max[r] == -INFINITY ? 0.0f : next_max[r];
    \\            float sum = 0.0f;
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < tile_keys / 8; ++n) {
    \\                scores[n][2 * r] = __expf(scores[n][2 * r] - center);
    \\                scores[n][2 * r + 1] = __expf(scores[n][2 * r + 1] - center);
    \\                sum += scores[n][2 * r] + scores[n][2 * r + 1];
    \\            }
    \\            sum += __shfl_xor_sync(0xffffffff, sum, 1);
    \\            sum += __shfl_xor_sync(0xffffffff, sum, 2);
    \\            denom[r] = __fmaf_rn(denom[r], carry[r], sum);
    \\            maximum[r] = next_max[r];
    \\        }
    \\
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < HeadDim / 8; ++d) {
    \\            out[d][0] *= carry[0];
    \\            out[d][1] *= carry[0];
    \\            out[d][2] *= carry[1];
    \\            out[d][3] *= carry[1];
    \\        }
    \\        #pragma unroll
    \\        for (unsigned n = 0; n < tile_keys / 8; n += 2) {
    \\            const uint32_t p0 = pack_pair(scores[n][0], scores[n][1]);
    \\            const uint32_t p1 = pack_pair(scores[n][2], scores[n][3]);
    \\            const uint32_t p2 = pack_pair(scores[n + 1][0], scores[n + 1][1]);
    \\            const uint32_t p3 = pack_pair(scores[n + 1][2], scores[n + 1][3]);
    \\            #pragma unroll
    \\            for (unsigned d = 0; d < HeadDim / 8; ++d) {
    \\                uint32_t b0, b1;
    \\                const unsigned row = n * 8 + (lane & 15);
    \\                load_pair<true>(&value_tile[row][tile_column(row, d * 8)], b0, b1);
    \\                mma(out[d], p0, p1, p2, p3, b0, b1);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < 2; ++r) {
    \\        if (!valid[r]) continue;
    \\        // A NaN score among the row's visible keys reached its sum: the row is
    \\        // NaN, as in SDPA (bit test, safe under fast math). A row with no
    \\        // visible key keeps its zero.
    \\        const float inverse = denom[r] > 0.0f ? 1.0f / denom[r] : ((__float_as_uint(denom[r]) & 0x7fffffffu) > 0x7f800000u ? denom[r] : 0.0f);
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < HeadDim / 8; ++d) {
    \\            const size_t idx = query_head[r] * HeadDim + d * 8 + pair;
    \\            store_output(output, idx, out[d][r * 2] * inverse);
    \\            store_output(output, idx + 1, out[d][r * 2 + 1] * inverse);
    \\        }
    \\    }
    \\}
    \\
    \\template<bool Transpose>
    \\__device__ void load_quad(const __half* source, uint32_t (&m)[4]) {
    \\    const uint32_t offset = __cvta_generic_to_shared(source);
    \\    if constexpr (Transpose) {
    \\        asm("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0, %1, %2, %3}, [%4];"
    \\            : "=r"(m[0]), "=r"(m[1]), "=r"(m[2]), "=r"(m[3]) : "r"(offset));
    \\    } else {
    \\        asm("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0, %1, %2, %3}, [%4];"
    \\            : "=r"(m[0]), "=r"(m[1]), "=r"(m[2]), "=r"(m[3]) : "r"(offset));
    \\    }
    \\}
    \\
    \\// Wide head dims: 64 query rows by 64 keys with the queries staged once
    \\// in shared memory and one buffer holding the key tile, then the value
    \\// tile. Softmax state and output stay in registers.
    \\template<unsigned HeadDim, typename Query = float, typename Output = float>
    \\__device__ __forceinline__ void shared_query_tile(
    \\    Output* output, const Query* query, const __half* keys, const __half* values, const uint32_t* page_ids,
    \\    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
    \\    unsigned query_start, float scale
    \\) {
    \\    constexpr unsigned Rows = 64;
    \\    constexpr unsigned threads = Rows * 2;
    \\    using Tile = __half[tile_keys][HeadDim];
    \\    const unsigned group = kv_heads ? heads / kv_heads : 0;
    \\    if (blockDim.x != threads || group == 0 || group > 16 || (group & (group - 1)) != 0 ||
    \\        group * kv_heads != heads || rows == 0) return;
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const unsigned warp = threadIdx.x / 32;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned pair = (lane % 4) * 2;
    \\    const unsigned tile_rows = Rows / group;
    \\    const unsigned first_row = blockIdx.x * tile_rows;
    \\    const unsigned kv_head = blockIdx.y;
    \\    if (first_row >= rows || kv_head >= kv_heads) return;
    \\    const unsigned row_pair[2] = {warp * 16 + quad, warp * 16 + quad + 8};
    \\    unsigned pos[2];
    \\    size_t query_head[2];
    \\    bool valid[2];
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < 2; ++r) {
    \\        const unsigned row = first_row + row_pair[r] / group;
    \\        pos[r] = query_start + row;
    \\        query_head[r] = size_t(row) * heads + kv_head * group + row_pair[r] % group;
    \\        valid[r] = row < rows;
    \\    }
    \\
    \\    extern __shared__ __align__(16) __half shared_tiles[];
    \\    Tile& query_tile = *reinterpret_cast<Tile*>(shared_tiles);
    \\    Tile& cache_tile = *reinterpret_cast<Tile*>(shared_tiles + tile_keys * HeadDim);
    \\    __shared__ uint32_t pages[tile_keys / 16];
    \\    for (unsigned index = threadIdx.x; index < Rows * HeadDim; index += threads) {
    \\        const unsigned tile_row = index / HeadDim;
    \\        const unsigned feature = index % HeadDim;
    \\        const unsigned row = first_row + tile_row / group;
    \\        const size_t head = size_t(row) * heads + kv_head * group + tile_row % group;
    \\        query_tile[tile_row][tile_column(tile_row, feature)] =
    \\            row < rows ? to_half(query[head * HeadDim + feature]) : __float2half_rn(0.0f);
    \\    }
    \\
    \\    const unsigned end = query_start + min(rows, first_row + tile_rows);
    \\    float maximum[2] = {-INFINITY, -INFINITY};
    \\    float denom[2] = {};
    \\    float out[HeadDim / 8][4] = {};
    \\    for (unsigned first_key = 0; first_key < end; first_key += tile_keys) {
    \\        if (threadIdx.x < tile_keys / 16) {
    \\            const unsigned logical = first_key / 16 + threadIdx.x;
    \\            const uint32_t page = page_count == 0 ? logical : logical < page_count ? page_ids[logical] : UINT32_MAX;
    \\            pages[threadIdx.x] = page != UINT32_MAX && size_t(page) * 16 < capacity ? page : UINT32_MAX;
    \\        }
    \\        __syncthreads();
    \\        #pragma unroll 4
    \\        for (unsigned index = threadIdx.x * vector; index < tile_keys * HeadDim; index += threads * vector) {
    \\            const unsigned row = index / HeadDim;
    \\            const unsigned feature = index % HeadDim;
    \\            const uint32_t page = pages[row / 16];
    \\            const bool present = page != UINT32_MAX && first_key + row < end;
    \\            const size_t offset = present ? ((size_t(page) * 16 + row % 16) * kv_heads + kv_head) * HeadDim + feature : 0;
    \\            copy_vector(&cache_tile[row][tile_column(row, feature)], keys + offset, present);
    \\        }
    \\        asm volatile("cp.async.commit_group;\n\tcp.async.wait_group 0;" ::: "memory");
    \\        __syncthreads();
    \\
    \\        float scores[tile_keys / 8][4] = {};
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < HeadDim / 16; ++d) {
    \\            uint32_t a[4];
    \\            const unsigned query_row = warp * 16 + (lane & 7) + ((lane >> 3) & 1) * 8;
    \\            load_quad<false>(&query_tile[query_row][tile_column(query_row, d * 16 + (lane >> 4) * 8)], a);
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < tile_keys / 8; ++n) {
    \\                uint32_t b0, b1;
    \\                const unsigned row = n * 8 + (lane & 7);
    \\                const unsigned feature = d * 16 + (lane & 8);
    \\                load_pair<false>(&cache_tile[row][tile_column(row, feature)], b0, b1);
    \\                mma(scores[n], a[0], a[1], a[2], a[3], b0, b1);
    \\            }
    \\        }
    \\        __syncthreads();
    \\        #pragma unroll 4
    \\        for (unsigned index = threadIdx.x * vector; index < tile_keys * HeadDim; index += threads * vector) {
    \\            const unsigned row = index / HeadDim;
    \\            const unsigned feature = index % HeadDim;
    \\            const uint32_t page = pages[row / 16];
    \\            const bool present = page != UINT32_MAX && first_key + row < end;
    \\            const size_t offset = present ? ((size_t(page) * 16 + row % 16) * kv_heads + kv_head) * HeadDim + feature : 0;
    \\            copy_vector(&cache_tile[row][tile_column(row, feature)], values + offset, present);
    \\        }
    \\        asm volatile("cp.async.commit_group;" ::: "memory");
    \\
    \\        float next_max[2] = {maximum[0], maximum[1]};
    \\        #pragma unroll
    \\        for (unsigned n = 0; n < tile_keys / 8; ++n) {
    \\            const unsigned key = first_key + n * 8 + pair;
    \\            const bool present = pages[n / 2] != UINT32_MAX;
    \\            #pragma unroll
    \\            for (unsigned r = 0; r < 2; ++r) {
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < 2; ++i) {
    \\                    const bool allowed = valid[r] && present && key + i <= pos[r];
    \\                    scores[n][2 * r + i] = allowed ? scores[n][2 * r + i] * scale : -INFINITY;
    \\                }
    \\                next_max[r] = fmaxf(next_max[r], fmaxf(scores[n][2 * r], scores[n][2 * r + 1]));
    \\            }
    \\        }
    \\        float carry[2];
    \\        #pragma unroll
    \\        for (unsigned r = 0; r < 2; ++r) {
    \\            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 1));
    \\            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 2));
    \\            carry[r] = next_max[r] == -INFINITY ? 1.0f : __expf(maximum[r] - next_max[r]);
    \\            const float center = next_max[r] == -INFINITY ? 0.0f : next_max[r];
    \\            float sum = 0.0f;
    \\            #pragma unroll
    \\            for (unsigned n = 0; n < tile_keys / 8; ++n) {
    \\                scores[n][2 * r] = __expf(scores[n][2 * r] - center);
    \\                scores[n][2 * r + 1] = __expf(scores[n][2 * r + 1] - center);
    \\                sum += scores[n][2 * r] + scores[n][2 * r + 1];
    \\            }
    \\            sum += __shfl_xor_sync(0xffffffff, sum, 1);
    \\            sum += __shfl_xor_sync(0xffffffff, sum, 2);
    \\            denom[r] = __fmaf_rn(denom[r], carry[r], sum);
    \\            maximum[r] = next_max[r];
    \\        }
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < HeadDim / 8; ++d) {
    \\            out[d][0] *= carry[0];
    \\            out[d][1] *= carry[0];
    \\            out[d][2] *= carry[1];
    \\            out[d][3] *= carry[1];
    \\        }
    \\        asm volatile("cp.async.wait_group 0;" ::: "memory");
    \\        __syncthreads();
    \\        #pragma unroll
    \\        for (unsigned n = 0; n < tile_keys / 8; n += 2) {
    \\            const uint32_t p0 = pack_pair(scores[n][0], scores[n][1]);
    \\            const uint32_t p1 = pack_pair(scores[n][2], scores[n][3]);
    \\            const uint32_t p2 = pack_pair(scores[n + 1][0], scores[n + 1][1]);
    \\            const uint32_t p3 = pack_pair(scores[n + 1][2], scores[n + 1][3]);
    \\            #pragma unroll
    \\            for (unsigned d = 0; d < HeadDim / 8; ++d) {
    \\                uint32_t b0, b1;
    \\                const unsigned row = n * 8 + (lane & 15);
    \\                load_pair<true>(&cache_tile[row][tile_column(row, d * 8)], b0, b1);
    \\                mma(out[d], p0, p1, p2, p3, b0, b1);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < 2; ++r) {
    \\        if (!valid[r]) continue;
    \\        // A NaN score among the row's visible keys reached its sum: the row is
    \\        // NaN, as in SDPA (bit test, safe under fast math). A row with no
    \\        // visible key keeps its zero.
    \\        const float inverse = denom[r] > 0.0f ? 1.0f / denom[r] : ((__float_as_uint(denom[r]) & 0x7fffffffu) > 0x7f800000u ? denom[r] : 0.0f);
    \\        #pragma unroll
    \\        for (unsigned d = 0; d < HeadDim / 8; ++d) {
    \\            const size_t idx = query_head[r] * HeadDim + d * 8 + pair;
    \\            store_output(output, idx, out[d][r * 2] * inverse);
    \\            store_output(output, idx + 1, out[d][r * 2 + 1] * inverse);
    \\        }
    \\    }
    \\}
    \\} // namespace antfly_paged_causal_prefill_f16
    \\
;

pub fn renderCudaPagedCausalEntry(comptime desc: PagedCausal) []const u8 {
    if (desc.head_dim != 64 and desc.head_dim != 128 and desc.head_dim != 256)
        @compileError("the causal paged prefill takes head_dim 64 or 128 (queries in registers) or 256 (queries in shared memory)");
    return fmt(
        \\extern "C" __global__ __launch_bounds__({2d})
        \\void {0s}(
        \\    float* output, const float* query, const __half* keys, const __half* values, const uint32_t* page_ids,
        \\    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
        \\    unsigned query_start, float scale
        \\) {{
        \\    const size_t item = blockIdx.z;
        \\    output += item * rows * heads * {1d};
        \\    query += item * rows * heads * {1d};
        \\    keys += item * capacity * kv_heads * {1d};
        \\    values += item * capacity * kv_heads * {1d};
        \\    antfly_paged_causal_prefill_f16::{3s}<{1d}>(output, query, keys, values, page_ids, rows, heads, kv_heads, capacity, page_count, query_start, scale);
        \\}}
        \\
    , .{ desc.name, desc.head_dim, pagedCausalThreads(desc.head_dim), if (desc.head_dim > 128) "shared_query_tile" else "tile" });
}

/// Packed causal prompts in one launch: sequence `z` is rows `[starts[z],
/// starts[z + 1])` of `query`, `output`, `keys` and `values` (token-major,
/// contiguous, each its own positions from zero; the identity page table).
/// The grid's x extent covers the longest sequence; blocks past a shorter
/// sequence's rows return at once.
pub fn renderCudaPagedCausalVarlenEntry(comptime desc: PagedCausal) []const u8 {
    return renderVarlen(desc, desc.varlen orelse @compileError("no varlen entry name"), "float", "float");
}

/// The packed entry reading F16 queries (the F32 queries rounded as the
/// tiles round them) and writing BF16 rows (the F32 output rounded to
/// nearest even): the same arithmetic, two-byte rows in and out.
pub fn renderCudaPagedCausalVarlenHalfEntry(comptime desc: PagedCausal) []const u8 {
    return renderVarlen(desc, desc.varlen_f16q_bf16o orelse @compileError("no entry name"), "__half", "unsigned short");
}

fn renderVarlen(comptime desc: PagedCausal, comptime name: []const u8, comptime query: []const u8, comptime output: []const u8) []const u8 {
    return fmt(
        \\extern "C" __global__ __launch_bounds__({2d})
        \\void {0s}(
        \\    {4s}* output, const {5s}* query, const __half* keys, const __half* values, const uint32_t* starts,
        \\    unsigned heads, unsigned kv_heads, float scale
        \\) {{
        \\    const unsigned start = starts[blockIdx.z];
        \\    const unsigned rows = starts[blockIdx.z + 1] - start;
        \\    output += size_t(start) * heads * {1d};
        \\    query += size_t(start) * heads * {1d};
        \\    keys += size_t(start) * kv_heads * {1d};
        \\    values += size_t(start) * kv_heads * {1d};
        \\    antfly_paged_causal_prefill_f16::{3s}<{1d}, {5s}, {4s}>(output, query, keys, values, nullptr, rows, heads, kv_heads, rows, 0u, 0u, scale);
        \\}}
        \\
    , .{ name, desc.head_dim, pagedCausalThreads(desc.head_dim), if (desc.head_dim > 128) "shared_query_tile" else "tile", output, query });
}

/// Threads of a block.
pub fn pagedCausalThreads(head_dim: usize) usize {
    return if (head_dim > 128) 128 else 256;
}

/// Query rows (token by head of one KV group) a block owns.
pub fn pagedCausalBlockRows(head_dim: usize) usize {
    return if (head_dim > 128) 64 else 128;
}

/// Dynamic shared memory of a block: the query and cache tiles of the wide schedule.
pub fn pagedCausalSharedBytes(head_dim: usize) usize {
    return if (head_dim > 128) 2 * 64 * head_dim * @sizeOf(u16) else 0;
}

/// Standalone CUDA source of the causal paged prefill entries.
pub fn renderCudaPagedCausalSource(comptime descs: []const PagedCausal) []const u8 {
    comptime {
        var out: []const u8 = "#include <cuda_fp16.h>\n#include <stdint.h>\n#include <math.h>\n\n" ++ cuda_paged_causal_tiles;
        for (descs) |d| {
            out = out ++ "\n" ++ renderCudaPagedCausalEntry(d);
            if (d.varlen != null) out = out ++ "\n" ++ renderCudaPagedCausalVarlenEntry(d);
            if (d.varlen_f16q_bf16o != null) out = out ++ "\n" ++ renderCudaPagedCausalVarlenHalfEntry(d);
        }
        return out;
    }
}

/// Query rows a threadgroup covers: eight in the split-head-dim schedule,
/// 32 in the row-owned one.
pub fn rowsPerGroup(head_dim: usize) usize {
    return if (head_dim > 128) 8 else 32;
}

/// Keys from which a launch over several KV heads takes the one-dimensional
/// grid. Over a one-dimensional grid the threadgroups in flight at once are
/// consecutive tiles of one head and read one KV head's rows; a
/// two-dimensional grid of the same tiles is not scheduled row by row, so
/// with two KV heads (A4B's and E4B's global layers) its threadgroups in
/// flight read both KV heads' rows. At 32,768 keys the head_dim-512 kernel
/// ran 6.7% slower over the two-dimensional grid (7.06 against 7.57 TFLOPS
/// on an M4 Max, 896 rows). Served on an M4 Max, the one-dimensional grid
/// took E4B's 32,223-token first token from 17,439 to 17,270 ms and left
/// 8,063 tokens level; with one KV head (E2B) it lost 12 to 25 ms at 16,116
/// and 32,223 tokens, and A4B lost 0.7 to 5 ms up to 3,477 tokens. Each
/// threadgroup's arithmetic is the same either way.
pub const linear_grid_min_keys: usize = 8192;

/// Whether a launch over `kv_tokens` keys and `num_kv_heads` KV heads takes
/// the one-dimensional grid.
pub fn linearGridFrom(kv_tokens: usize, num_kv_heads: usize) bool {
    return num_kv_heads > 1 and kv_tokens >= linear_grid_min_keys;
}

pub fn renderEntry(comptime desc: Prefill) []const u8 {
    return fmt(
        \\kernel void {0s}(device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]], device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]], device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]], constant antfly_metal_paged_attention_params &p [[buffer(6)]], device const uint *spans [[buffer(7)]], threadgroup float *shmem [[threadgroup(0)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 grid_group [[threadgroup_position_in_grid]]) {{
        \\    const uint tiles = (p.q_len + {3d}u) / {4d}u;
        \\    const uint group = grid_group.x + grid_group.y * tiles;
        \\    antfly_prefill_attention_{2s}<{1d}u>(q, encoded_key, v_bytes, block_table, output, p, spans, shmem, lane, sgitg, uint2(group % tiles, group / tiles));
        \\}}
        \\
    , .{ desc.name, desc.head_dim, if (desc.head_dim > 128) "dsplit" else "sg8", rowsPerGroup(desc.head_dim) - 1, rowsPerGroup(desc.head_dim) });
}

pub fn renderFamily(comptime descs: []const Prefill) []const u8 {
    comptime {
        var out: []const u8 = metal_helpers ++ metal_dsplit_helpers;
        for (descs) |d| {
            if (d.head_dim % 32 != 0 or (d.head_dim > 128 and d.head_dim != 256 and d.head_dim != 512))
                @compileError("prefill attention takes head_dim 32..128 in steps of 32 (row-owned), or 256/512 (split head dim)");
            out = out ++ renderEntry(d);
        }
        return out;
    }
}

pub const instances = [_]Prefill{
    .{ .name = "antfly_prefill_attention_sg8_hd64", .head_dim = 64 },
    .{ .name = "antfly_prefill_attention_sg8_hd96", .head_dim = 96 },
    .{ .name = "antfly_prefill_attention_sg8_hd128", .head_dim = 128 },
    .{ .name = "antfly_prefill_attention_dsplit_hd256", .head_dim = 256 },
    .{ .name = "antfly_prefill_attention_dsplit_hd512", .head_dim = 512 },
};

test "prefill attention renders the row-owned entries" {
    const source = comptime renderFamily(&instances);
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_prefill_attention_sg8<96u>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "p.sliding_window == 0u ||") != null);
    // Either grid maps to a tile and head, query tile fastest: 32 rows a row-owned group, 8 split.
    try std.testing.expect(std.mem.indexOf(u8, source, "const uint tiles = (p.q_len + 31u) / 32u;\n    const uint group = grid_group.x + grid_group.y * tiles;\n    antfly_prefill_attention_sg8<96u>") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "const uint tiles = (p.q_len + 7u) / 8u;\n    const uint group = grid_group.x + grid_group.y * tiles;\n    antfly_prefill_attention_dsplit<512u>") != null);
    try std.testing.expectEqual(@as(usize, (4 * 1024 + 32) * 4), memoryBytes(128));
    // The linear grid only for several KV heads over long histories.
    try std.testing.expect(!linearGridFrom(32768, 1));
    try std.testing.expect(!linearGridFrom(8191, 2));
    try std.testing.expect(linearGridFrom(8192, 2));
}

test "causal paged prefill renders its entries" {
    const source = comptime renderCudaPagedCausalSource(&.{.{ .name = "antfly_paged_causal_prefill_f16_d128_m128n64", .head_dim = 128 }});
    try std.testing.expect(std.mem.indexOf(u8, source, "antfly_paged_causal_prefill_f16::tile<128>(") != null);
    try std.testing.expect(std.mem.indexOf(u8, source, "m16n8k16.row.col.f32.f16.f16.f32") != null);
}

test "the CUDA paged causal prefill keeps a NaN row sum as SDPA does" {
    const source = comptime renderCudaPagedCausalSource(&.{.{ .name = "antfly_paged_causal_prefill_f16_d128_m128n64", .head_dim = 128 }});
    try std.testing.expect(std.mem.indexOf(u8, source, "(__float_as_uint(denom[r]) & 0x7fffffffu) > 0x7f800000u ? denom[r] : 0.0f") != null);
}

test "both Metal prefill schedules carry a visible NaN score to the row as SDPA does" {
    // A NaN score among a row's visible keys reaches the row's probabilities
    // and sum. The row's divisor, chosen once per row, keeps a NaN sum by a bit
    // test that fast math cannot fold, where `l > 0` alone would publish 0; a
    // row with no visible key divides by infinity. Positive sums divide as
    // before and masked keys still take probability 0.
    const divisor = "sl[row] = l > 0.0f || (as_type<uint>(l) & 0x7fffffffu) > 0x7f800000u ? l : INFINITY;";
    const probability = "const float pe = e[c] == -INFINITY ? 0.0f : exp(e[c] - mn);";
    inline for (.{ metal_helpers, metal_dsplit_helpers }, .{ "ss[i] / lr;", "so[i] / lr;" }) |schedule, publish| {
        inline for (.{ divisor, publish, probability }) |needle| {
            try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, schedule, needle));
        }
    }
}
