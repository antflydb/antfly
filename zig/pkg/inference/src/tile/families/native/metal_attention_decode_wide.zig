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

//! Single-query paged attention over F16 K/V for any power-of-two head width
//! from 32 to 512. Every thread scores its own keys with four-wide loads, so a
//! context of N keys costs N / threads serial iterations instead of one SIMD
//! group per key, and the value sum splits the keys of each four-wide output
//! block across the threads that own it. Sums join with `simd_sum`, so the
//! summation order differs from the ordered decode kernel.
//!
//! A cache longer than `chunk_keys` takes the chunked variants, which join
//! chunks with an online softmax: each chunk's weights are relative to the
//! maximum seen so far, and the running value sum rescales when a later chunk
//! raises it. The chunk loop is a compile-time choice because it costs a
//! narrow-head dispatch about 1.5 microseconds even when it runs once.
//!
//! Threadgroup memory: `5 * threads / 32 + 2 * min(kv_tokens, chunk_keys)`
//! floats.
//!
//! `source_0` also holds the split-K stage of the same schedule over a dense
//! token-major cache with 64-wide heads (F32 keys and values, or half ones
//! with F32 scores): one threadgroup of 256 threads per head, query row and
//! 256-key chunk; each thread scores one key with four-wide loads, and the
//! value sum gives each four-wide output block sixteen threads that stride
//! the chunk's keys, their value rows loaded before the softmax so the loads
//! overlap the scoring. A stage publishes the split layout of the ordered
//! split stage (maximum, sum, 64 unnormalized values in 72 words), so that
//! stage's reduce joins the chunks; a cache of one chunk writes the
//! normalized row directly instead. Threadgroup memory: 1,296 floats.

const program = @import("../../native_program.zig");

const helpers =
    \\inline float4 antfly_decode_wide_query4(device const float *q) { return float4(*reinterpret_cast<device const packed_float4 *>(q)); }
    \\inline float4 antfly_decode_wide_cache4(device const half *kv) { return float4(half4(*reinterpret_cast<device const packed_half4 *>(kv))); }
    \\template<uint NT, bool Chunked> __attribute__((always_inline)) inline void antfly_paged_decode_wide_body(device const float *q, device const uchar *encoded_key, device const uchar *v_bytes, device const uint *block_table, device float *output, constant antfly_metal_paged_attention_params &p, threadgroup float *shmem, uint tid, uint lane, uint sg, uint2 tg) {
    \\    const uint qi = tg.x; const uint h = tg.y;
    \\    if (qi >= p.q_len || h >= p.num_heads || p.format != 3u || p.page_size == 0u || p.num_kv_heads == 0u) return;
    \\    const uint NSG = NT / 32u;
    \\    const uint kv_head_base = (h / (p.num_heads / p.num_kv_heads)) * p.head_dim;
    \\    const uint row_base = qi * p.num_heads * p.head_dim + h * p.head_dim;
    \\    const uint query_pos = p.query_position_offset + qi;
    \\    const uint oldest_delta = query_pos - p.kv_position_offset;
    \\    const bool all_tokens_allowed = p.kv_tokens != 0u && query_pos >= p.kv_position_offset && oldest_delta >= p.kv_tokens - 1u && (p.sliding_window == 0u || oldest_delta < p.sliding_window);
    \\    threadgroup float *partials = shmem;
    \\    threadgroup float *block_partials = partials + NSG;
    \\    threadgroup float *weights = block_partials + 4u * NSG;
    \\    const uint chunk = Chunked ? min(p.kv_tokens, {{chunk_keys}}u) : p.kv_tokens;
    \\    threadgroup float *tokens = weights + chunk;
    \\    const float scale = rsqrt(float(p.head_dim));
    \\    const device float *query = q + row_base;
    \\    // Each four-wide output block belongs to NT / (head_dim / 4) threads,
    \\    // which stride the keys between them.
    \\    const uint block_threads = NT / (p.head_dim / 4u);
    \\    const uint block = tid / block_threads;
    \\    const uint part = tid - block * block_threads;
    \\    const device half *value_column = reinterpret_cast<const device half *>(v_bytes) + kv_head_base + block * 4u;
    \\    float best = -3.402823466e+38f;
    \\    float total_weight = 0.0f;
    \\    float4 value = float4(0.0f);
    \\    uint base = 0u;
    \\    do {
    \\        const uint count = min(chunk, p.kv_tokens - base);
    \\        // The previous chunk's value sums have read its weights.
    \\        if (Chunked && base != 0u) threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        float local_best = -3.402823466e+38f;
    \\        for (uint slot = tid; slot < count; slot += NT) {
    \\            const uint ki = base + slot;
    \\            bool allowed = all_tokens_allowed;
    \\            if (!allowed) {
    \\                const uint key_pos = p.kv_position_offset + ki;
    \\                allowed = key_pos <= query_pos;
    \\                if (p.sliding_window != 0u && allowed) allowed = (query_pos - key_pos) < p.sliding_window;
    \\            }
    \\            uint token = allowed ? antfly_paged_attention_1x_page_token(block_table, p, ki) : 0xffffffffu;
    \\            if (token == 0xffffffffu) { allowed = false; token = 0u; }
    \\            float score = -3.402823466e+38f;
    \\            if (allowed) {
    \\                const device half *key = reinterpret_cast<const device half *>(encoded_key + token * p.key_row_bytes) + kv_head_base;
    \\                float4 acc = float4(0.0f);
    \\                for (uint d = 0u; d < p.head_dim; d += 4u) acc += antfly_decode_wide_query4(query + d) * antfly_decode_wide_cache4(key + d);
    \\                score = dot(acc, float4(1.0f)) * scale;
    \\                if (!isfinite(score)) score = -3.402823466e+38f;
    \\            }
    \\            weights[slot] = score;
    \\            tokens[slot] = as_type<float>(token);
    \\            local_best = max(local_best, score);
    \\        }
    \\        local_best = simd_max(local_best);
    \\        if (lane == 0u) partials[sg] = local_best;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        float chunk_best = simd_max(lane < NSG ? partials[lane] : -3.402823466e+38f);
    \\        if (Chunked) {
    \\            // Earlier chunks rescale to the maximum seen so far.
    \\            chunk_best = max(best, chunk_best);
    \\            const float carry = best > -3.0e+38f ? exp(best - chunk_best) : 0.0f;
    \\            value *= carry;
    \\            total_weight *= carry;
    \\        }
    \\        best = chunk_best;
    \\        float local_sum = 0.0f;
    \\        for (uint slot = tid; slot < count; slot += NT) {
    \\            const float score = weights[slot];
    \\            float e = (best > -3.0e+38f && score > -3.0e+38f) ? exp(score - best) : 0.0f;
    \\            e = isfinite(e) ? e : 0.0f;
    \\            weights[slot] = e;
    \\            local_sum += e;
    \\        }
    \\        local_sum = simd_sum(local_sum);
    \\        // Every SIMD group must load the maximum before its slot is reused.
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        if (lane == 0u) partials[sg] = local_sum;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        total_weight += simd_sum(lane < NSG ? partials[lane] : 0.0f);
    \\        for (uint slot = part; slot < count; slot += block_threads) {
    \\            const float weight = weights[slot];
    \\            // A zero weight must not admit a non-finite cached value.
    \\            value += weight * select(antfly_decode_wide_cache4(value_column + as_type<uint>(tokens[slot]) * p.v_row_stride), float4(0.0f), bool4(weight == 0.0f));
    \\        }
    \\        base += chunk;
    \\    } while (Chunked && base < p.kv_tokens);
    \\    const float inv_sum = total_weight > 0.0f ? 1.0f / total_weight : 0.0f;
    \\    device float *out = output + row_base;
    \\    if (block_threads <= 32u) {
    \\        const uint group_blocks = 32u / block_threads;
    \\        const uint mine = lane / block_threads;
    \\        for (uint b = 0u; b < group_blocks; ++b) {
    \\            const float4 total = simd_sum(select(float4(0.0f), value, bool4(mine == b))) * inv_sum;
    \\            if (lane == b * block_threads) {
    \\                const uint d = (sg * group_blocks + b) * 4u;
    \\                out[d] = total.x; out[d + 1u] = total.y; out[d + 2u] = total.z; out[d + 3u] = total.w;
    \\            }
    \\        }
    \\        return;
    \\    }
    \\    const float4 group_total = simd_sum(value);
    \\    if (lane == 0u) {
    \\        block_partials[sg * 4u] = group_total.x; block_partials[sg * 4u + 1u] = group_total.y;
    \\        block_partials[sg * 4u + 2u] = group_total.z; block_partials[sg * 4u + 3u] = group_total.w;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const uint block_groups = block_threads / 32u;
    \\    if (lane == 0u && sg % block_groups == 0u) {
    \\        float4 total = float4(0.0f);
    \\        for (uint g = sg; g < sg + block_groups; ++g) total += float4(block_partials[g * 4u], block_partials[g * 4u + 1u], block_partials[g * 4u + 2u], block_partials[g * 4u + 3u]);
    \\        total *= inv_sum;
    \\        const uint d = block * 4u;
    \\        out[d] = total.x; out[d + 1u] = total.y; out[d + 2u] = total.z; out[d + 3u] = total.w;
    \\    }
    \\}
    \\
;

const entry =
    \\kernel void {{name}}(device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]], device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]], device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]], constant antfly_metal_paged_attention_params &p [[buffer(6)]], threadgroup float *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 tg [[threadgroup_position_in_grid]]) {
    \\    antfly_paged_decode_wide_body<{{threads}}u, {{chunked}}>(q, encoded_key, v_bytes, block_table, output, p, shmem, uint(tid), uint(lane), uint(sgitg), tg);
    \\}
    \\
;

const split_helpers =
    \\inline float4 antfly_decode_split_wide_load4(device const float *p) { return float4(*reinterpret_cast<device const packed_float4 *>(p)); }
    \\inline float4 antfly_decode_split_wide_load4(device const half *p) { return float4(half4(*reinterpret_cast<device const packed_half4 *>(p))); }
    \\template<typename KV> __attribute__((always_inline)) inline void antfly_decode_split_wide_hd64(device const float *q, device const KV *k, device const KV *v, device float *partials, constant antfly_metal_attention_f32_params &p, uint direct, device const uchar *mask, threadgroup float *shmem, uint tid, uint lane, uint sg, uint3 tg) {
    \\    const uint NT = 256u; const uint NSG = NT / 32u; const uint PARTS = NT / 16u; const uint PER = NT / PARTS;
    \\    const uint h = tg.x; const uint s = tg.y; if (p.q_len == 0u) return; const uint row = tg.z; const uint b = row / p.q_len;
    \\    if (h >= p.num_heads || b >= p.batch || p.head_dim != 64u || p.num_kv_heads == 0u) return;
    \\    const uint kv_h = h / (p.num_heads / p.num_kv_heads);
    \\    const uint q_stride = p.num_heads * 64u; const uint kv_stride = p.num_kv_heads * 64u;
    \\    const uint q_base = row * q_stride + h * 64u; const uint kv_batch_base = b * p.kv_len * kv_stride; const uint kv_head_off = kv_h * 64u;
    \\    const uint splits = (p.kv_len + NT - 1u) / NT;
    \\    const uint part_base = ((row * p.num_heads + h) * splits + s) * 72u;
    \\    const uint start = s * NT; const uint end = min(start + NT, p.kv_len); const uint count = end > start ? end - start : 0u;
    \\    const uint query_pos = p.query_position_offset + (row - b * p.q_len); const float scale = rsqrt(64.0f); const float neg_inf = -3.402823466e+38f;
    \\    threadgroup float *weights = shmem; threadgroup float *part = shmem + NT; threadgroup float *acc = part + 2u * NSG;
    \\    // The value rows of this thread's keys, before the scores need them.
    \\    const uint block = tid & 15u; const uint pi = tid >> 4u;
    \\    const device KV *value_column = v + kv_batch_base + kv_head_off + block * 4u;
    \\    float4 values[PER];
    \\    for (uint j = 0u; j < PER; ++j) { const uint i = pi + j * PARTS; values[j] = i < count ? antfly_decode_split_wide_load4(value_column + (start + i) * kv_stride) : float4(0.0f); }
    \\    float score = neg_inf;
    \\    if (tid < count) {
    \\        const uint ki = start + tid;
    \\        const uint key_pos = p.kv_position_offset + ki; bool allowed = key_pos <= query_pos; if (p.sliding_window != 0u && allowed) allowed = (query_pos - key_pos) < p.sliding_window;
    \\        if (p.reserved0 != 0u) allowed = mask[b * p.kv_len + ki] != 0u;
    \\        if (allowed) {
    \\            const device KV *key = k + kv_batch_base + ki * kv_stride + kv_head_off; const device float *query = q + q_base;
    \\            float4 dot4 = float4(0.0f);
    \\            for (uint d = 0u; d < 64u; d += 4u) dot4 = fma(antfly_decode_split_wide_load4(query + d), antfly_decode_split_wide_load4(key + d), dot4);
    \\            score = dot(dot4, float4(1.0f)) * scale;
    \\        }
    \\    }
    \\    const float group_best = simd_max(score);
    \\    if (lane == 0u) part[sg] = group_best;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const float best = simd_max(lane < NSG ? part[lane] : neg_inf);
    \\    const float e = (score > -3.0e+38f && best > -3.0e+38f) ? exp(score - best) : 0.0f;
    \\    weights[tid] = e;
    \\    const float group_sum = simd_sum(e);
    \\    if (lane == 0u) part[NSG + sg] = group_sum;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const float denom = simd_sum(lane < NSG ? part[NSG + lane] : 0.0f);
    \\    float4 value = float4(0.0f);
    \\    // A zero weight must not admit a non-finite cached value.
    \\    for (uint j = 0u; j < PER; ++j) { const float w = weights[pi + j * PARTS]; value = fma(float4(w), select(values[j], float4(0.0f), bool4(w == 0.0f)), value); }
    \\    acc[pi * 64u + block * 4u] = value.x; acc[pi * 64u + block * 4u + 1u] = value.y; acc[pi * 64u + block * 4u + 2u] = value.z; acc[pi * 64u + block * 4u + 3u] = value.w;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid < 64u) {
    \\        float total = 0.0f;
    \\        for (uint j = 0u; j < PARTS; ++j) total += acc[j * 64u + tid];
    \\        if (direct != 0u) partials[q_base + tid] = denom > 0.0f ? total / denom : 0.0f;
    \\        else partials[part_base + 2u + tid] = total;
    \\    }
    \\    if (direct == 0u && tid == 0u) { partials[part_base] = count != 0u ? best : neg_inf; partials[part_base + 1u] = denom; }
    \\}
    \\
;

const split_entry =
    \\kernel void {{name}}(device const float *q [[buffer(0)]], device const {{kv_type}} *k [[buffer(1)]], device const {{kv_type}} *v [[buffer(2)]], device float *partials [[buffer(3)]], constant antfly_metal_attention_f32_params &p [[buffer(4)]], constant uint &direct [[buffer(5)]], device const uchar *mask [[buffer(6)]], threadgroup float *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    \\    antfly_decode_split_wide_hd64<{{kv_type}}>(q, k, v, partials, p, direct, mask, shmem, uint(tid), uint(lane), uint(sgitg), tg);
    \\}
    \\
;

/// Keys per chunk: `ANTFLY_METAL_DECODE_WIDE_CHUNK_KEYS` on the host, which
/// sizes the threadgroup memory.
const chunk_keys = "3072";

pub const source_0 = program.metal(program.join(&.{
    program.render(helpers, .{ .chunk_keys = chunk_keys }),
    program.render(entry, .{ .name = "antfly_paged_attention_f16_decode_wide", .threads = "256", .chunked = "false" }),
    program.render(entry, .{ .name = "antfly_paged_attention_f16_decode_wide_nt1024", .threads = "1024", .chunked = "false" }),
    program.render(entry, .{ .name = "antfly_paged_attention_f16_decode_wide_chunked", .threads = "256", .chunked = "true" }),
    program.render(entry, .{ .name = "antfly_paged_attention_f16_decode_wide_chunked_nt1024", .threads = "1024", .chunked = "true" }),
    split_helpers,
    program.render(split_entry, .{ .name = "antfly_attention_f32_decode_1x_hd64_split_wide_stage", .kv_type = "float" }),
    program.render(split_entry, .{ .name = "antfly_attention_f32q_f16kv_decode_1x_hd64_split_wide_stage", .kv_type = "half" }),
}));
