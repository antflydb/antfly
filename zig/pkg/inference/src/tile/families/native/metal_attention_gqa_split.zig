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

//! Qualified native program instances and specialization exports.

const program = @import("../../native_program.zig");

pub const source_0 =
    program.join(&.{
        program.metal(@import("std").mem.cutPrefix(u8, @embedFile("metal/paged_gqa_f16_pair_hd256.metal"), @import("../../source_boundary.zig").apache_header).?),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_pair_hd256_sg2)
        \\
        ,
        program.metal(
            \\    paged_gqa_f16_pair_hd256_stage(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, tid, lane, sgitg, tg.y, tg.z);
            \\}
            \\
        ),
        program.metal(@import("std").mem.cutPrefix(u8, @embedFile("metal/paged_gqa_f16_head_split.metal"), @import("../../source_boundary.zig").apache_header).?),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_head_split_hd256_sg1)
        \\
        ,
        program.metal(
            \\    paged_gqa_f16_head_split_stage<256u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, lane, tg.x, tg.y, tg.z);
            \\}
            \\
        ),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_head_split_hd512_sg1)
        \\
        ,
        program.metal(
            \\    paged_gqa_f16_head_split_stage<512u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, lane, tg.x, tg.y, tg.z);
            \\}
            \\
        ),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_head_split_wide_hd512_sg4)
        \\
        ,
        program.metal(
            \\    paged_gqa_f16_head_split_wide_stage<512u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, lane, sgitg, tg.x, tg.y, tg.z);
            \\}
            \\
        ),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_shared_rows_wide_hd512_r2_sg4)
        \\
        ,
        program.metal(
            \\    paged_gqa_f16_shared_rows_wide_stage<512u, 2u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, lane, sgitg, tg.x, tg.y, tg.z);
            \\}
            \\
        ),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_shared_rows_wide_hd512_r4_sg4)
        \\
        ,
        program.metal(
            \\    paged_gqa_f16_shared_rows_wide_stage<512u, 4u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, lane, sgitg, tg.x, tg.y, tg.z);
            \\}
            \\
        ),
        // The host admits one query, 16:2 GQA, HD512 and exactly 32 splits.
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_gqa_f16_hd512_split32)
        \\
        ,
        program.metal(
            \\    antfly_paged_gqa_split_stage_body(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, tid, lane, sgitg, tg.x, tg.y, tg.z, 512u, 32u);
            \\}
            \\
        ),
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_paged_attention_kv_decode_gqa_split_stage)
        \\
        ,
        program.metal(program.render(
            \\{{windowed_stage}}
            \\// Stage 2 merges split-local (O,S,M) with the global stable softmax.
            \\// Split is innermost so every SIMD lane reads one coalesced float4.
            \\
        , .{ .windowed_stage = splitBody(split_stage, "tg.x", split_policy.windowed, false) })),

        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_REDUCE(antfly_paged_attention_kv_decode_gqa_split_reduce)
        \\
        ,
        program.metal(program.render(
            \\{{windowed_reduce}}
            \\
        , .{ .windowed_reduce = splitBody(split_reduce, "tg.x", split_policy.windowed, false) })),

        \\           // Qualified OCR global attention reuses the staged SIMD matrix algorithm.
        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_STAGE(antfly_lightonocr3_gqa_split_stage)
        \\
        ,
        program.metal(program.render(
            \\{{global_stage}}
            \\// Stage 2 merges split-local (O,S,M) with the global stable softmax.
            \\// Split is innermost so every SIMD lane reads one coalesced float4.
            \\
        , .{ .global_stage = splitBody(split_stage, "tg.x", split_policy.global_f16_h256, false) })),

        \\           ANTFLY_MSL_ABI_PAGED_GQA_SPLIT_REDUCE(antfly_lightonocr3_gqa_split_reduce)
        \\
        ,
        program.metal(program.render(
            \\{{global_reduce}}
            \\struct antfly_lighton_batch_row {
            \\    device const float *q;
            \\    device const uchar *k;
            \\    device const uchar *v;
            \\    device const uint *blocks;
            \\    device float4 *partial_o;
            \\    device float4 *output;
            \\    antfly_metal_paged_attention_params params;
            \\    antfly_metal_decode_gqa_split_params schedule;
            \\};
            \\{{batch_stage}}
            \\{{register_stage}}
            \\kernel void antfly_lightonocr3_gqa_batch_reduce(constant antfly_lighton_batch_row *rows [[buffer(0)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 tg [[threadgroup_position_in_grid]]) {
            \\    constant antfly_lighton_batch_row &row=rows[tg.x];
            \\    constant antfly_metal_paged_attention_params &p=row.params;
            \\    constant antfly_metal_decode_gqa_split_params &schedule=row.schedule;
            \\    device const float4 *partial_o=row.partial_o; device float4 *output=row.output;
            \\
            \\{{batch_reduce}}
            \\// Codec state is exact: Polar4 has no residual projection plane.
            \\struct antfly_polar4_span_codec {
            \\    struct State {};
            \\    static inline void prepare(thread State &state, device const float *q, uint q_base, uint kv_h, uint head_dim) {}
            \\    static inline float score(thread const State &state, device const float *q, device const uchar *encoded_key, constant antfly_metal_attention_span_params &p, uint q_base, uint k_base, uint kv_h, uint kv_head_off, float scale) {
            \\            float acc = 0.0f;
            \\            for (uint d = 0; d < p.head_dim; ++d) {
            \\                uint value_index = kv_head_off + d;
            \\                uchar packed = encoded_key[k_base + (value_index >> 1)];
            \\                uint code = ((value_index & 1u) == 0u) ? uint(packed & 0x0Fu) : uint((packed >> 4) & 0x0Fu);
            \\                float k = float(code) / 7.5f - 1.0f;
            \\                acc += q[q_base + d] * k;
            \\            }
            \\            return acc * scale;
            \\    }
            \\};
            \\struct antfly_turbo3_span_codec {
            \\    struct State { float residual_projection[32]; };
            \\    static inline void prepare(thread State &state, device const float *q, uint q_base, uint kv_h, uint head_dim) {
            \\    for (uint projection = 0; projection < 32u; ++projection) {
            \\        float projected_query = 0.0f;
            \\        for (uint d = 0; d < head_dim; ++d) {
            \\            ulong x = (ulong(kv_h + 1u) * 0x9e3779b97f4a7c15UL);
            \\            x ^= (ulong(projection + 1u) * 0xbf58476d1ce4e5b9UL);
            \\            x ^= (ulong(d + 1u) * 0x94d049bb133111ebUL);
            \\            x ^= x >> 30;
            \\            x *= 0xbf58476d1ce4e5b9UL;
            \\            x ^= x >> 27;
            \\            x *= 0x94d049bb133111ebUL;
            \\            x ^= x >> 31;
            \\            float sign = ((x & 1UL) == 0UL) ? 1.0f : -1.0f;
            \\            projected_query += sign * q[q_base + d];
            \\        }
            \\        state.residual_projection[projection] = projected_query;
            \\    }
            \\    }
            \\    static inline float score(thread const State &state, device const float *q, device const uchar *encoded_key, constant antfly_metal_attention_span_params &p, uint q_base, uint k_base, uint kv_h, uint kv_head_off, float scale) {
            \\            uint residual_base = k_base + p.base_key_row_bytes;
            \\            float acc = 0.0f;
            \\            for (uint d = 0; d < p.head_dim; ++d) {
            \\                uint value_index = kv_head_off + d;
            \\                uint bit_offset = value_index * 3u;
            \\                uint byte_index = k_base + (bit_offset >> 3);
            \\                uint shift = bit_offset & 7u;
            \\                uint bits = uint(encoded_key[byte_index]) >> shift;
            \\                if (shift > 5u) bits |= uint(encoded_key[byte_index + 1u]) << (8u - shift);
            \\                float k = antfly_decode_turbo3_scalar(bits);
            \\                acc += q[q_base + d] * k;
            \\            }
            \\            float residual_acc = 0.0f;
            \\            for (uint projection = 0; projection < 32u; ++projection) {
            \\                uint residual_bit = kv_h * 32u + projection;
            \\                uchar residual_byte = encoded_key[residual_base + (residual_bit >> 3)];
            \\                float residual_sign = ((residual_byte >> (residual_bit & 7u)) & 1u) != 0u ? 1.0f : -1.0f;
            \\                residual_acc += residual_sign * state.residual_projection[projection];
            \\            }
            \\            return (acc + 0.125f * (residual_acc / 32.0f)) * scale;
            \\    }
            \\};
            \\template<typename Codec> inline void antfly_compressed_attention_span(device const float *q, device const uchar *encoded_key, device const float *v, device float *output, constant antfly_metal_attention_span_params &p, uint h) {
            \\    if (h >= p.num_heads) return;
            \\    uint heads_per_group = p.num_heads / p.num_kv_heads;
            \\    uint kv_h = h / heads_per_group;
            \\    uint kv_head_off = kv_h * p.head_dim;
            \\    uint q_base = h * p.head_dim;
            \\    typename Codec::State state; Codec::prepare(state, q, q_base, kv_h, p.head_dim);
            \\    float best = -3.402823466e+38f;
            \\    float scale = rsqrt(float(p.head_dim));
            \\    for (uint ki = 0; ki < p.kv_tokens; ++ki) {
            \\        uint key_pos = p.kv_position_offset + ki;
            \\        bool allowed = key_pos <= p.query_position;
            \\        if (p.sliding_window != 0u && allowed) {
            \\            allowed = (p.query_position - key_pos) < p.sliding_window;
            \\        }
            \\        float score = -3.402823466e+38f;
            \\        if (allowed) {
            \\            uint k_base = ki * p.key_row_bytes;
            \\            score = Codec::score(state, q, encoded_key, p, q_base, k_base, kv_h, kv_head_off, scale);
            \\            if (!isfinite(score)) score = -3.402823466e+38f;
            \\        }
            \\        if (score > best) best = score;
            \\    }
            \\    for (uint d = 0; d < p.head_dim; ++d) {
            \\        output[h * p.head_dim + d] = 0.0f;
            \\    }
            \\    float sum = 0.0f;
            \\    for (uint ki = 0; ki < p.kv_tokens; ++ki) {
            \\        uint key_pos = p.kv_position_offset + ki;
            \\        bool allowed = key_pos <= p.query_position;
            \\        if (p.sliding_window != 0u && allowed) {
            \\            allowed = (p.query_position - key_pos) < p.sliding_window;
            \\        }
            \\        if (!allowed) continue;
            \\        uint k_base = ki * p.key_row_bytes;
            \\        float score = Codec::score(state, q, encoded_key, p, q_base, k_base, kv_h, kv_head_off, scale);
            \\        if (!isfinite(score)) continue;
            \\        float e = exp(score - best);
            \\        if (!isfinite(e)) continue;
            \\        sum += e;
            \\        uint v_base = ki * p.v_row_stride + kv_head_off;
            \\        for (uint d = 0; d < p.head_dim; ++d) {
            \\            output[h * p.head_dim + d] += e * v[v_base + d];
            \\        }
            \\    }
            \\    float inv_sum = sum > 0.0f ? 1.0f / sum : 0.0f;
            \\    for (uint d = 0; d < p.head_dim; ++d) {
            \\        output[h * p.head_dim + d] *= inv_sum;
            \\    }
            \\}
            \\
        , .{ .batch_stage = batchStage("antfly_lightonocr3_gqa_batch_stage", false), .register_stage = batchStage("antfly_paged_gqa_f16_hd256_register_partials", true), .global_reduce = splitBody(split_reduce, "tg.x", split_policy.global_f16_h256, false), .batch_reduce = splitBody(split_reduce, "0u", split_policy.global_f16_h256, false) })),
        program.metal(program.render(split_rows_kernels, .{
            .windowed_stage = splitBody(split_stage, "0u", split_policy.windowed, false),
            .windowed_reduce = splitBody(split_reduce, "0u", split_policy.windowed, false),
        })),
    });

// One sequence's several one-query decode rows (a speculative verify) in one
// dispatch per stage: threadgroup x is the row, and each row runs the same
// stage and reduce bodies, with its own parameters, page map and split
// schedule, that its one-row dispatch runs, so each row's sums are that
// dispatch's.
const split_rows_row =
    \\    constant antfly_lighton_batch_row &row = rows[tg.x];
    \\    constant antfly_metal_paged_attention_params &p = row.params;
    \\    constant antfly_metal_decode_gqa_split_params &schedule = row.schedule;
    \\    device const float *q = row.q; device const uchar *encoded_key = row.k; device const uchar *v_bytes = row.v;
    \\    device const uint *block_table = row.blocks; device float4 *partial_o = row.partial_o;
    \\    if (tg.z >= schedule.split_count) return;
;

fn splitRowsStage(comptime name: []const u8, comptime call: []const u8) []const u8 {
    return program.render(
        \\kernel void {{name}}(constant antfly_lighton_batch_row *rows [[buffer(0)]], threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
        \\{{row}}
        \\    {{call}}
        \\}
        \\
    , .{ .name = name, .row = split_rows_row, .call = call });
}

const split_rows_kernels =
    splitRowsStage("antfly_paged_gqa_rows_pair_hd256_sg2", "paged_gqa_f16_pair_hd256_stage(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, tid, lane, sgitg, tg.y, tg.z);") ++
    splitRowsStage("antfly_paged_gqa_rows_head_split_hd256_sg1", "paged_gqa_f16_head_split_stage<256u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, lane, 0u, tg.y, tg.z);") ++
    splitRowsStage("antfly_paged_gqa_rows_head_split_hd512_sg1", "paged_gqa_f16_head_split_stage<512u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, lane, 0u, tg.y, tg.z);") ++
    splitRowsStage("antfly_paged_gqa_rows_head_split_wide_hd512_sg4", "paged_gqa_f16_head_split_wide_stage<512u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, lane, sgitg, 0u, tg.y, tg.z);") ++
    splitRowsStage("antfly_paged_gqa_rows_shared_rows_wide_hd512_r2_sg4", "paged_gqa_f16_shared_rows_wide_stage<512u, 2u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, lane, sgitg, 0u, tg.y, tg.z);") ++
    splitRowsStage("antfly_paged_gqa_rows_shared_rows_wide_hd512_r4_sg4", "paged_gqa_f16_shared_rows_wide_stage<512u, 4u>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, lane, sgitg, 0u, tg.y, tg.z);") ++
    splitRowsStage("antfly_paged_gqa_rows_hd512_split32", "antfly_paged_gqa_split_stage_body(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, tid, lane, sgitg, 0u, tg.y, tg.z, 512u, 32u);") ++
    \\kernel void antfly_paged_gqa_rows_split_stage(constant antfly_lighton_batch_row *rows [[buffer(0)]], threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
    \\
    ++ split_rows_row ++
    \\{{windowed_stage}}
    \\kernel void antfly_paged_gqa_rows_split_reduce(constant antfly_lighton_batch_row *rows [[buffer(0)]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint2 tg [[threadgroup_position_in_grid]]) {
    \\    constant antfly_lighton_batch_row &row = rows[tg.x];
    \\    constant antfly_metal_paged_attention_params &p = row.params;
    \\    constant antfly_metal_decode_gqa_split_params &schedule = row.schedule;
    \\    device const float4 *partial_o = row.partial_o; device float4 *output = row.output;
    \\
    \\{{windowed_reduce}}
    \\
    ;

// Static admission policies preserve historical shader symbols and local names.
const split_policy = .{
    .windowed = .{
        .fixed_decode = true,
        .geometry = "const bool legacy_geometry = p.num_heads == 8u && (p.num_kv_heads == 1u || p.num_kv_heads == 2u) && ((hd == 256u && p.sliding_window == 512u) || (hd == 512u && p.sliding_window == 0u)); const bool a4b_geometry = p.num_heads == 16u && ((p.num_kv_heads == 8u && hd == 256u && p.sliding_window == 1024u) || (p.num_kv_heads == 2u && hd == 512u && p.sliding_window == 0u));",
        .token_limit = "",
        .query_limit = "> 2u",
        .reject_geometry = "(!legacy_geometry && !a4b_geometry)",
    },
    .global_f16_h256 = .{
        .fixed_decode = false,
        .geometry = "const bool lightonocr3_geometry = p.q_len == 1u && hd == 256u && p.sliding_window == 0u && ((p.num_heads == 8u && p.num_kv_heads == 2u) || (p.num_heads == 16u && p.num_kv_heads == 4u));",
        .token_limit = "p.kv_tokens > 16384u || ",
        .query_limit = "!= 1u",
        .reject_geometry = "!lightonocr3_geometry",
    },
};

// Existing clients construct the historical stage without supplying Metal
// function constants. Emit separate static exports over one numerical family.
fn batchStage(comptime name: []const u8, comptime registers: bool) []const u8 {
    return program.render(
        \\kernel void {{name}}(constant antfly_lighton_batch_row *rows [[buffer(0)]], threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]], ushort sgitg [[simdgroup_index_in_threadgroup]], uint3 tg [[threadgroup_position_in_grid]]) {
        \\    constant antfly_lighton_batch_row &row=rows[tg.x];
        \\    constant antfly_metal_paged_attention_params &p=row.params;
        \\    constant antfly_metal_decode_gqa_split_params &schedule=row.schedule;
        \\    device const float *q=row.q; device const uchar *encoded_key=row.k; device const uchar *v_bytes=row.v;
        \\    device const uint *block_table=row.blocks; device float4 *partial_o=row.partial_o;
        \\
        \\{{body}}
    , .{ .name = name, .body = splitBody(split_stage, "0u", split_policy.global_f16_h256, registers) });
}

// The windowed entry validates packed F16 rows before selecting a fixed
// layout. Keep the runtime-shaped stage for batched queries and other layouts.
fn fixedDecodeStage(comptime kv: []const u8, comptime width: []const u8, comptime registers: []const u8) []const u8 {
    return program.render(
        \\        if (p.num_kv_heads == {{kv}} && hd == {{width}}) {
        \\            antfly_paged_gqa_split_stage_body<{{registers}}, {{kv}}>(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, tid, lane, sgitg, qi, kv_h, split, {{width}}, split_count);
        \\            return;
        \\        }
        \\
    , .{ .kv = kv, .width = width, .registers = registers });
}

const fixed_decode_stages = "    if (legacy_geometry && p.q_len == 1u) {\n" ++
    fixedDecodeStage("1u", "256u", "false") ++ fixedDecodeStage("1u", "512u", "false") ++
    fixedDecodeStage("2u", "256u", "true") ++ fixedDecodeStage("2u", "512u", "true") ++ "    }\n";

const split_stage =
    \\    const uint qi = {{query}}; const uint kv_h = tg.y; const uint split = tg.z; const uint hd = p.head_dim; const uint split_count = schedule.split_count;
    \\    {{geometry}}
    \\    if (p.kv_tokens == 0u || {{token_limit}}schedule.max_splits == 0u || schedule.max_splits > 32u || schedule.key_chunk != 32u || schedule.reduce_simdgroups != 8u || split_count == 0u || split_count != min(schedule.max_splits, 1u + (p.kv_tokens - 1u) / schedule.key_chunk) || qi >= p.q_len || kv_h >= p.num_kv_heads || split >= split_count || p.q_len == 0u || p.q_len {{query_limit}} || p.format != 3u || p.v_element_bytes != 2u || p.page_size == 0u || (p.page_size & 7u) != 0u || {{reject_geometry}} || p.key_row_bytes != 2u * p.num_kv_heads * hd || p.v_row_stride != p.num_kv_heads * hd || p.has_sinks != 0u || p.softcap != 0.0f) return;
    \\{{#registers}}    if (p.num_heads != 16u || p.num_kv_heads != 4u || p.page_size != 16u) return;
    \\{{/registers}}{{fixed_decode}}    antfly_paged_gqa_split_stage_body{{specialization}}(q, encoded_key, v_bytes, block_table, partial_o, p, schedule, shmem, tid, lane, sgitg, qi, kv_h, split, {{stage_dim}}, split_count);
    \\}
;

const split_reduce =
    \\    const uint qi = {{query}}; const uint h = tg.y; const uint hd = p.head_dim; const uint split_count = schedule.split_count; {{geometry}} if (p.kv_tokens == 0u || {{token_limit}}schedule.max_splits == 0u || schedule.max_splits > 32u || schedule.key_chunk != 32u || schedule.reduce_simdgroups != 8u || split_count == 0u || split_count != min(schedule.max_splits, 1u + (p.kv_tokens - 1u) / schedule.key_chunk) || qi >= p.q_len || h >= p.num_heads || p.q_len == 0u || p.q_len {{query_limit}} || {{reject_geometry}}) return;
    \\    antfly_paged_gqa_split_reduce_body(partial_o, output, p, schedule, lane, sgitg, qi, h, hd, split_count);
    \\}
;

fn splitBody(comptime source: []const u8, comptime query: []const u8, comptime policy: anytype, comptime registers: bool) []const u8 {
    return program.render(source, .{
        .query = query,
        .fixed_decode = if (policy.fixed_decode) fixed_decode_stages else "",
        .geometry = policy.geometry,
        .registers = registers,
        .specialization = if (registers) "<true>" else "",
        .stage_dim = if (registers) "256u" else "hd",
        .token_limit = policy.token_limit,
        .query_limit = policy.query_limit,
        .reject_geometry = policy.reject_geometry,
    });
}
