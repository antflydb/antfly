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
//! Launch contract: row-owned, grid `(ceil(q_len / 32), num_heads)`,
//! threadgroup memory `memoryBytes(head_dim)`; split head dim, grid
//! `(ceil(q_len / 8), num_heads)`, `dsplitMemoryBytes(head_dim)`. 128
//! threads. Buffers as the paged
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
    \\template<uint HD>
    \\inline void antfly_prefill_attention_sg8(device const float *q, device const uchar *encoded_key, device const uchar *v_bytes, device const uint *block_table, device float *output, constant antfly_metal_paged_attention_params &p, threadgroup float *scratch, ushort lane, ushort sg, uint2 tg) {
    \\    constexpr uint DT = HD / 8u;
    \\    constexpr uint SGS = 8u * HD > 448u + 4u * HD ? 8u * HD : 448u + 4u * HD;
    \\    const uint h = tg.y; const uint q0 = tg.x * 32u + uint(sg) * 8u;
    \\    if (q0 >= p.q_len || h >= p.num_heads) return;
    \\    const uint kvh = h / (p.num_heads / p.num_kv_heads);
    \\    const uint q_stride = p.num_heads * HD;
    \\    const uint k_row = p.key_row_bytes / 2u; const uint v_row = p.v_row_stride;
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
    \\    for (uint d = 0u; d < DT; ++d) simdgroup_load(mq[d], sq + d * 8u, HD);
    \\    simdgroup_float8x8 mo[DT];
    \\    for (uint d = 0u; d < DT; ++d) mo[d] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    const uint row = lane / 4u; const uint col0 = (lane % 4u) * 8u;
    \\    const uint qpos = p.query_position_offset + min(q0 + row, p.q_len - 1u);
    \\    float m = -INFINITY; float l = 0.0f;
    \\    const uint last_pos = p.query_position_offset + min(q0 + 7u, p.q_len - 1u);
    \\    const uint kv_visible = last_pos >= p.kv_position_offset ? min(p.kv_tokens, last_pos - p.kv_position_offset + 1u) : 0u;
    \\    // Sliding window: skip whole chunks before the first query's window.
    \\    const uint first_pos = p.query_position_offset + q0;
    \\    uint kc_start = 0u;
    \\    if (p.sliding_window != 0u && first_pos >= p.kv_position_offset + p.sliding_window) kc_start = ((first_pos - p.kv_position_offset - p.sliding_window + 1u) / 32u) * 32u;
    \\    const device half *kb = reinterpret_cast<const device half *>(encoded_key) + kvh * HD;
    \\    const device half *vb = reinterpret_cast<const device half *>(v_bytes) + kvh * HD;
    \\    for (uint kc = kc_start; kc < kv_visible; kc += 32u) {
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            simdgroup_float8x8 s = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\            const uint b = kc + j * 8u;
    \\            if (b < p.kv_tokens) {
    \\                if (b + 8u <= p.kv_tokens) {
    \\                    const device half *kr = kb + ulong(antfly_attention_page_token(block_table, p, b)) * k_row;
    \\                    for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mk; simdgroup_load(mk, kr + d * 8u, k_row, 0, true); simdgroup_multiply_accumulate(s, mq[d], mk, s); }
    \\                } else {
    \\                    for (uint i = lane; i < 8u * HD; i += 32u) { uint r = i / HD; uint d = i - r * HD; sq[i] = b + r < p.kv_tokens ? kb[ulong(antfly_attention_page_token(block_table, p, b + r)) * k_row + d] : half(0.0h); }
    \\                    simdgroup_barrier(mem_flags::mem_threadgroup);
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
    \\            const bool ok = ki < p.kv_tokens && kpos <= qpos && (p.sliding_window == 0u || qpos - kpos < p.sliding_window);
    \\            e[c] = ok ? ss[row * 32u + col0 + c] * scale : -INFINITY; mx = max(mx, e[c]);
    \\        }
    \\        mx = max(mx, simd_shuffle_xor(mx, 1)); mx = max(mx, simd_shuffle_xor(mx, 2));
    \\        const float mn = max(m, mx); const float corr = m == -INFINITY ? 0.0f : exp(m - mn); float sum = 0.0f;
    \\        for (uint c = 0u; c < 8u; ++c) { const float pe = e[c] == -INFINITY ? 0.0f : exp(e[c] - mn); sum += pe; sp[row * 32u + col0 + c] = half(pe); }
    \\        sum += simd_shuffle_xor(sum, 1); sum += simd_shuffle_xor(sum, 2);
    \\        l = l * corr + sum; m = mn;
    \\        if ((lane % 4u) == 0u) sd[row * 9u] = corr;
    \\        simdgroup_barrier(mem_flags::mem_threadgroup);
    \\        simdgroup_float8x8 md; simdgroup_load(md, sd, 8u);
    \\        for (uint d = 0u; d < DT; ++d) simdgroup_multiply(mo[d], md, mo[d]);
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            const uint b = kc + j * 8u;
    \\            if (b >= p.kv_tokens) continue;
    \\            simdgroup_half8x8 mp; simdgroup_load(mp, sp + j * 8u, 32u);
    \\            if (b + 8u <= p.kv_tokens) {
    \\                const device half *vr = vb + ulong(antfly_attention_page_token(block_table, p, b)) * v_row;
    \\                for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mv; simdgroup_load(mv, vr + d * 8u, v_row); simdgroup_multiply_accumulate(mo[d], mp, mv, mo[d]); }
    \\            } else {
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                for (uint i = lane; i < 8u * HD; i += 32u) { uint r = i / HD; uint d = i - r * HD; sq[i] = b + r < p.kv_tokens ? vb[ulong(antfly_attention_page_token(block_table, p, b + r)) * v_row + d] : half(0.0h); }
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mv; simdgroup_load(mv, sq + d * 8u, HD); simdgroup_multiply_accumulate(mo[d], mp, mv, mo[d]); }
    \\            }
    \\        }
    \\    }
    \\    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint d = 0u; d < DT; ++d) simdgroup_store(mo[d], ss + d * 8u, HD);
    \\    if ((lane % 4u) == 0u) sl[row] = l;
    \\    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint i = lane; i < 8u * HD; i += 32u) { const uint r = i / HD; const uint d = i - r * HD; if (q0 + r < p.q_len) { const float lr = sl[r]; output[(q0 + r) * q_stride + h * HD + d] = lr > 0.0f ? ss[i] / lr : 0.0f; } }
    \\}
;

pub const metal_dsplit_helpers =
    \\// Split-head-dim causal flash prefill (head_dim 256/512): a threadgroup takes
    \\// 8 query rows of one head; simdgroup s owns head-dim slice [s*HD/4, ...).
    \\// Per 32-key chunk each simdgroup scores its slice, the four partial score
    \\// tiles sum through threadgroup memory, every simdgroup runs the same online
    \\// softmax on the sum and accumulates P*V over its own slice.
    \\template<uint HD>
    \\inline void antfly_prefill_attention_dsplit(device const float *q, device const uchar *encoded_key, device const uchar *v_bytes, device const uint *block_table, device float *output, constant antfly_metal_paged_attention_params &p, threadgroup float *scratch, ushort lane, ushort sg, uint2 tg) {
    \\    constexpr uint SLICE = HD / 4u;
    \\    constexpr uint DT = SLICE / 8u;
    \\    const uint h = tg.y; const uint q0 = tg.x * 8u;
    \\    if (q0 >= p.q_len || h >= p.num_heads) return;
    \\    const uint kvh = h / (p.num_heads / p.num_kv_heads);
    \\    const uint q_stride = p.num_heads * HD;
    \\    const uint k_row = p.key_row_bytes / 2u; const uint v_row = p.v_row_stride;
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
    \\    const uint last_pos = p.query_position_offset + min(q0 + 7u, p.q_len - 1u);
    \\    const uint kv_visible = last_pos >= p.kv_position_offset ? min(p.kv_tokens, last_pos - p.kv_position_offset + 1u) : 0u;
    \\    const uint first_pos = p.query_position_offset + q0;
    \\    uint kc_start = 0u;
    \\    if (p.sliding_window != 0u && first_pos >= p.kv_position_offset + p.sliding_window) kc_start = ((first_pos - p.kv_position_offset - p.sliding_window + 1u) / 32u) * 32u;
    \\    const device half *kb = reinterpret_cast<const device half *>(encoded_key) + kvh * HD + d0;
    \\    const device half *vb = reinterpret_cast<const device half *>(v_bytes) + kvh * HD + d0;
    \\    for (uint kc = kc_start; kc < kv_visible; kc += 32u) {
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            simdgroup_float8x8 s = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\            const uint b = kc + j * 8u;
    \\            if (b < p.kv_tokens) {
    \\                if (b + 8u <= p.kv_tokens) {
    \\                    const device half *kr = kb + ulong(antfly_attention_page_token(block_table, p, b)) * k_row;
    \\                    for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mk; simdgroup_load(mk, kr + d * 8u, k_row, 0, true); simdgroup_multiply_accumulate(s, mq[d], mk, s); }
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
    \\            const bool ok = ki < p.kv_tokens && kpos <= qpos && (p.sliding_window == 0u || qpos - kpos < p.sliding_window);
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
    \\        if ((lane % 4u) == 0u) sd[row * 9u] = corr;
    \\        simdgroup_barrier(mem_flags::mem_threadgroup);
    \\        simdgroup_float8x8 md; simdgroup_load(md, sd, 8u);
    \\        for (uint d = 0u; d < DT; ++d) simdgroup_multiply(mo[d], md, mo[d]);
    \\        for (uint j = 0u; j < 4u; ++j) {
    \\            const uint b = kc + j * 8u;
    \\            if (b >= p.kv_tokens) continue;
    \\            simdgroup_half8x8 mp; simdgroup_load(mp, sp + j * 8u, 32u);
    \\            if (b + 8u <= p.kv_tokens) {
    \\                const device half *vr = vb + ulong(antfly_attention_page_token(block_table, p, b)) * v_row;
    \\                for (uint d = 0u; d < DT; ++d) { simdgroup_half8x8 mv; simdgroup_load(mv, vr + d * 8u, v_row); simdgroup_multiply_accumulate(mo[d], mp, mv, mo[d]); }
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
    \\            if ((lane % 4u) == 0u) sl[row] = l;
    \\            simdgroup_barrier(mem_flags::mem_threadgroup);
    \\            for (uint i = lane; i < 8u * SLICE; i += 32u) { const uint r = i / SLICE; const uint d = i - r * SLICE; if (q0 + r < p.q_len) { const float lr = sl[r]; output[(q0 + r) * q_stride + h * HD + d0 + d] = lr > 0.0f ? so[i] / lr : 0.0f; } }
    \\        }
    \\    }
    \\}
;

/// Threadgroup memory of the split-head-dim schedule (head_dim 256/512).
pub fn dsplitMemoryBytes(head_dim: usize) usize {
    return (4 * 256 + 4 * (192 + head_dim)) * @sizeOf(f32);
}

pub fn renderEntry(comptime desc: Prefill) []const u8 {
    return fmt(
        \\kernel void {0s}(device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]], device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]], device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]], constant antfly_metal_paged_attention_params &p [[buffer(6)]], threadgroup float *shmem [[threadgroup(0)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 tg [[threadgroup_position_in_grid]]) {{
        \\    antfly_prefill_attention_{2s}<{1d}u>(q, encoded_key, v_bytes, block_table, output, p, shmem, lane, sgitg, tg);
        \\}}
        \\
    , .{ desc.name, desc.head_dim, if (desc.head_dim > 128) "dsplit" else "sg8" });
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
    try std.testing.expectEqual(@as(usize, (4 * 1024 + 32) * 4), memoryBytes(128));
}
