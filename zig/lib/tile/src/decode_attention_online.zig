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

//! The `online_per_key` order of decode attention (`decode_attention.zig`)
//! over paged BF16 or `q4_head128` K/V planes with `head_dim` 128, for
//! Metal and CUDA.
//!
//! Where the chunked order scores a whole chunk before its softmax, this
//! order streams one key at a time through a running softmax: the score is
//! the lane-split dot product (`fma` over each lane's four elements, then a
//! warp sum), times `score_scale`, plus an optional relative-position bias
//! `relative[row_head, distance]` for distances under `relative_extent`.
//! `antfly_online_softmax_step` then rescales the running numerator and
//! denominator by `exp(old_max - new_max)` and adds `exp(score - new_max)`.
//!
//! Properties beyond the chunked order:
//!
//! - page ranges: key `j` is row `j % page_tokens` of physical page
//!   `page_ids[j / page_tokens - first_page]`; pages outside `page_count`
//!   or `physical_pages` are skipped;
//! - causal query rows: row `r` sees keys `visible_start ..` up to
//!   `start + r`, or its last `window`;
//! - sinks: one logit per query head that joins the softmax denominator
//!   only;
//! - output gate: `out = (numerator / denominator) * sigmoid(gate)`;
//! - planes: BF16, or 4-bit values with one half scale per 128-wide head.
//!
//! Splits of 128 keys write `head_dim + 2` partials (numerator, maximum,
//! denominator) that the combine joins in split order against the sink.
//! The Metal published-rounding path (`round_probabilities`) and the CUDA
//! `page16` exponent-difference and MMA tile schedules are declared orders
//! of their own; the MMA tiles belong with `prefill_attention.zig`.

const std = @import("std");
const dialect = @import("head_norm.zig").dialect;

pub const Lang = @import("head_norm.zig").Lang;

fn tokens(comptime lang: Lang, comptime text: []const u8) []const u8 {
    comptime {
        @setEvalBranchQuota(200_000);
        const pairs = if (lang == .metal) .{
            .{ "$REF", "thread float &" },
            .{ "$FLOAT2", "float2" },
            .{ "$MAKE_FLOAT2", "float2" },
            .{ "$MAX", "max" },
            .{ "$EXP", "exp" },
            .{ "$PRECISE_EXP", "precise::exp" },
        } else .{
            .{ "$REF", "float &" },
            .{ "$FLOAT2", "float2" },
            .{ "$MAKE_FLOAT2", "make_float2" },
            .{ "$MAX", "fmaxf" },
            .{ "$EXP", "expf" },
            .{ "$PRECISE_EXP", "expf" },
        };
        var out: []const u8 = text;
        for (pairs) |pair| {
            var next: []const u8 = "";
            var rest = out;
            while (std.mem.indexOf(u8, rest, pair[0])) |at| {
                next = next ++ rest[0..at] ++ pair[1];
                rest = rest[at + pair[0].len ..];
            }
            out = next ++ rest;
        }
        return dialect(lang, out);
    }
}

/// The pieces every kernel of this order shares.
pub fn fragments(comptime lang: Lang) []const u8 {
    return tokens(lang,
        \\// The first key a query at absolute position `prefix - 1` sees.
        \\$QUAL unsigned antfly_relative_gqa_begin(unsigned prefix, unsigned window) {
        \\    return window != 0 && prefix > window ? prefix - window : 0u;
        \\}
        \\
        \\$QUAL float antfly_relative_bias_score(float dot, float scale, float bias) {
        \\    return dot * scale + bias;
        \\}
        \\
        \\// One key of a running softmax: updates the maximum and denominator and
        \\// returns (retain, add) for the numerator, `n = fma(add, v, n * retain)`.
        \\$QUAL $FLOAT2 antfly_online_softmax_step(float score, $REF maximum, $REF denominator) {
        \\    const float updated = $MAX(score, maximum);
        \\    const float retain = $EXP(maximum - updated);
        \\    const float add = $EXP(score - updated);
        \\    denominator = $FMA(denominator, retain, add);
        \\    maximum = updated;
        \\    return $MAKE_FLOAT2(retain, add);
        \\}
        \\
        \\// The normalized, gated output: `(n / d) * sigmoid(gate)` as one division.
        \\$QUAL $BF16 antfly_gated_attention_output(float numerator, float denominator, float gate) {
        \\    return $TOBF((numerator / denominator) / (1.0f + $PRECISE_EXP(-gate)));
        \\}
        \\
    );
}

/// `ops/cuda/kernels/causal_relative_gqa.cuh`, shared with the training
/// kernels.
pub const cuda_header = "#pragma once\n#include <cuda_bf16.h>\n\n" ++ fragments(.cuda) ++ "\n" ++
    \\__device__ __forceinline__ float antfly_relative_gqa_score(
    \\    float dot, float scale, const __nv_bfloat16* relative, unsigned extent, unsigned distance
    \\) {
    \\    const float bias = distance < extent ? __bfloat162float(relative[distance]) : 0.0f;
    \\    return antfly_relative_bias_score(dot, scale, bias);
    \\}
    \\
;

/// The Metal family (`attention.paged_relative_bf16`).
pub const metal_source =
    \\// Unless required by applicable law or agreed to in writing, software
    \\// distributed under the License is distributed on an "AS IS" BASIS,
    \\// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    \\// See the License for the specific language governing permissions and
    \\// limitations under the License.
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_bf16_partial
    \\
++ fragments(.metal) ++ "\n" ++
    \\struct PagedRelativeGqaParams {
    \\    uint start, visible_start, page_tokens, first_page, page_count, physical_pages;
    \\    uint q_heads, kv_heads, window, relative_extent, splits, q4, query_rows;
    \\    float score_scale;
    \\    uint round_probabilities;
    \\};
    \\
    \\template <bool compressed>
    \\inline float4 antfly_relative_kv_head(device const ushort *storage, ulong head, uint lane) {
    \\    if (compressed) {
    \\        const ulong base = head * 33u;
    \\        const uint packed = storage[base + lane];
    \\        const float scale = float(as_type<half>(storage[base + 32u]));
    \\        return float4(float(int(packed & 15u) - 8), float(int((packed >> 4u) & 15u) - 8),
    \\            float(int((packed >> 8u) & 15u) - 8), float(int((packed >> 12u) & 15u) - 8)) * scale;
    \\    }
    \\    const device bfloat *values = reinterpret_cast<device const bfloat *>(storage) + head * 128u + lane;
    \\    return float4(float(values[0]), float(values[32]), float(values[64]), float(values[96]));
    \\}
    \\
    \\inline void antfly_store_relative_attention(
    \\    device const bfloat *gates, device bfloat *output,
    \\    ulong row_head, uint lane, float4 numerator, float denominator
    \\) {
    \\    const ulong base = row_head * 128u + lane;
    \\    for (uint i = 0; i < 4; ++i) {
    \\        const ulong index = base + i * 32u;
    \\        output[index] = antfly_gated_attention_output(numerator[i], denominator, float(gates[index]));
    \\    }
    \\}
    \\
    \\template <bool compressed, uint heads, uint rows, bool with_relative, bool clip_rows = true>
    \\inline void antfly_accumulate_relative_page(
    \\    device const ushort *keys, device const ushort *values,
    \\    device const bfloat *relative, constant PagedRelativeGqaParams &p,
    \\    uint first, uint next_key, ulong stored_head, uint batch_row, uint row_head, uint lane,
    \\    thread const uint *begin, thread const uint *limit,
    \\    thread const float4 *q, thread float4 *numerator,
    \\    thread float *maximum, thread float *denominator
    \\) {
    \\    for (uint pos = first; pos < next_key; ++pos, stored_head += p.kv_heads) {
    \\        const float4 key = antfly_relative_kv_head<compressed>(keys, stored_head, lane);
    \\        const float4 value = antfly_relative_kv_head<compressed>(values, stored_head, lane);
    \\        #pragma unroll
    \\        for (uint h = 0u; h < heads * rows; ++h) {
    \\            const uint r = h / heads;
    \\            if (clip_rows && rows > 1 && (pos < begin[r] || pos >= limit[r])) continue;
    \\            float dot = 0.0f;
    \\            for (uint i = 0u; i < 4u; ++i) dot = fma(q[h][i], key[i], dot);
    \\            const float reduced = simd_sum(dot);
    \\            float bias = 0.0f;
    \\            if (with_relative) {
    \\                const uint distance = p.start + batch_row + r - pos;
    \\                if (distance < p.relative_extent) {
    \\                    const ulong output_head = ulong(row_head + r * p.q_heads + h % heads);
    \\                    bias = float(relative[output_head * p.relative_extent + distance]);
    \\                }
    \\            }
    \\            const float score = antfly_relative_bias_score(reduced, p.score_scale, bias);
    \\            const float2 step = antfly_online_softmax_step(score, maximum[h], denominator[h]);
    \\            numerator[h] = fma(float4(step.y), value, numerator[h] * step.x);
    \\        }
    \\    }
    \\}
    \\
    \\template <bool compressed, uint heads, uint rows = 1, bool direct = false>
    \\inline void antfly_paged_relative_gqa_d128_partial(
    \\    device const bfloat *query,
    \\    device const ushort *keys,
    \\    device const ushort *values,
    \\    device const bfloat *relative,
    \\    device const uint *page_ids,
    \\    device float *partials,
    \\    constant PagedRelativeGqaParams &p,
    \\    uint2 group,
    \\    uint lane,
    \\    device const bfloat *sinks = nullptr,
    \\    device const bfloat *gates = nullptr,
    \\    device bfloat *output = nullptr
    \\) {
    \\    const uint groups_per_row = p.q_heads / heads;
    \\    const uint row_head = rows == 1u ? group.x * heads :
    \\        (group.x / groups_per_row) * rows * p.q_heads + (group.x % groups_per_row) * heads;
    \\    const uint batch_row = row_head / p.q_heads;
    \\    const uint active_rows = rows == 1u ? 1u : min(rows, p.query_rows - batch_row);
    \\    const uint head = row_head % p.q_heads;
    \\    const uint kv_head = head / (p.q_heads / p.kv_heads);
    \\    uint begin[rows], limit[rows];
    \\    uint first_key = ~0u;
    \\    uint last_key = 0u;
    \\    uint shared_first = 0u;
    \\    uint shared_limit = ~0u;
    \\    // Each row retains its original split boundary and accumulation order.
    \\    #pragma unroll
    \\    for (uint r = 0u; r < rows; ++r) {
    \\        if (r >= active_rows) {
    \\            begin[r] = limit[r] = 0u;
    \\            shared_limit = 0u;
    \\            continue;
    \\        }
    \\        const uint end = p.start + batch_row + r + 1u;
    \\        const uint first = max(p.visible_start, antfly_relative_gqa_begin(end, p.window));
    \\        const uint live = max(end - first, 1u);
    \\        const uint row_splits = min(p.splits, (live - 1u) / 128u + 1u);
    \\        const uint keys_per_split = (live - 1u) / row_splits + 1u;
    \\        begin[r] = first + group.y * keys_per_split;
    \\        limit[r] = min(end, begin[r] + keys_per_split);
    \\        shared_first = max(shared_first, begin[r]);
    \\        shared_limit = min(shared_limit, limit[r]);
    \\        if (rows == 1u) {
    \\            first_key = begin[r];
    \\            last_key = limit[r];
    \\        } else if (begin[r] < limit[r]) {
    \\            first_key = min(first_key, begin[r]);
    \\            last_key = max(last_key, limit[r]);
    \\        }
    \\    }
    \\    float4 q[heads * rows], numerator[heads * rows];
    \\    float maximum[heads * rows], denominator[heads * rows];
    \\    #pragma unroll
    \\    for (uint h = 0u; h < heads * rows; ++h) {
    \\        if (h / heads >= active_rows) continue;
    \\        const ulong q_base = ulong(row_head + (h / heads) * p.q_heads + h % heads) * 128u + lane;
    \\        for (uint i = 0; i < 4; ++i) q[h][i] = float(query[q_base + i * 32u]);
    \\        numerator[h] = float4(0.0f);
    \\        maximum[h] = -INFINITY;
    \\        denominator[h] = 0.0f;
    \\    }
    \\    for (uint next_key = first_key; next_key < last_key;) {
    \\        const uint index = next_key / p.page_tokens - p.first_page;
    \\        const uint in_page = next_key % p.page_tokens;
    \\        const uint first = next_key;
    \\        next_key = min(last_key, first + p.page_tokens - in_page);
    \\        if (index >= p.page_count) continue;
    \\        const uint page = page_ids[index];
    \\        if (page >= p.physical_pages) continue;
    \\        const ulong stored_head = (ulong(page) * p.page_tokens + in_page) * p.kv_heads + kv_head;
    \\        // Relative logits cover only the most recent keys. A page that
    \\        // is old enough for the earliest query also has zero bias for every
    \\        // later query. Keep the same key/split order in both page schedules.
    \\        const uint earliest = p.start + batch_row;
    \\        const uint last_in_page = next_key - 1u;
    \\        if (rows > 1 && (p.relative_extent == 0u ||
    \\            (earliest >= last_in_page && earliest - last_in_page >= p.relative_extent))) {
    \\            // Interior pages are wholly visible to both queries. Boundary
    \\            // pages still honor each query's split, window and causal limit.
    \\            if (first >= shared_first && next_key <= shared_limit) {
    \\                antfly_accumulate_relative_page<compressed, heads, rows, false, false>(
    \\                    keys, values, relative, p, first, next_key, stored_head, batch_row,
    \\                    row_head, lane, begin, limit, q, numerator, maximum, denominator);
    \\            } else {
    \\                antfly_accumulate_relative_page<compressed, heads, rows, false>(
    \\                    keys, values, relative, p, first, next_key, stored_head, batch_row,
    \\                    row_head, lane, begin, limit, q, numerator, maximum, denominator);
    \\            }
    \\        } else {
    \\            antfly_accumulate_relative_page<compressed, heads, rows, true>(
    \\                keys, values, relative, p, first, next_key, stored_head, batch_row,
    \\                row_head, lane, begin, limit, q, numerator, maximum, denominator);
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (uint h = 0u; h < heads * rows; ++h) {
    \\        if (h / heads >= active_rows) continue;
    \\        const ulong output_head = ulong(row_head + (h / heads) * p.q_heads + h % heads);
    \\        if (direct) {
    \\            const float sink = float(sinks[output_head]);
    \\            const float final_max = max(sink, maximum[h]);
    \\            float final_denominator = exp(sink - final_max);
    \\            float4 final_numerator = 0.0f;
    \\            if (denominator[h] != 0.0f) {
    \\                const float weight = exp(maximum[h] - final_max);
    \\                final_denominator = fma(weight, denominator[h], final_denominator);
    \\                final_numerator = fma(float4(weight), numerator[h], final_numerator);
    \\            }
    \\            antfly_store_relative_attention(gates, output, output_head, lane, final_numerator, final_denominator);
    \\            continue;
    \\        }
    \\        const ulong dst = (output_head * p.splits + group.y) * 130u;
    \\        for (uint i = 0u; i < 4u; ++i) partials[dst + i * 32u + lane] = numerator[h][i];
    \\        if (lane == 0u) {
    \\            partials[dst + 128u] = maximum[h];
    \\            partials[dst + 129u] = denominator[h];
    \\        }
    \\    }
    \\}
    \\
    \\kernel void antfly_paged_relative_gqa_d128_bf16_partial(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device float *partials [[buffer(5)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_paged_relative_gqa_d128_partial<false, 1>(query, keys, values, relative, page_ids, partials, p, group, lane);
    \\}
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_bf16_reduce
    \\kernel void antfly_paged_relative_gqa_d128_bf16_reduce(
    \\    device const float *partials [[buffer(0)]],
    \\    device const bfloat *sinks [[buffer(1)]],
    \\    device const bfloat *gates [[buffer(2)]],
    \\    device bfloat *output [[buffer(3)]],
    \\    constant uint2 &reduction [[buffer(4)]],
    \\    uint row_head [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    const uint splits = reduction.x;
    \\    const ulong partial = ulong(row_head) * splits * 130u;
    \\    if (reduction.y) {
    \\        float4 context = 0;
    \\        for (uint split = 0; split < splits; ++split) {
    \\            for (uint i = 0; i < 4; ++i) context[i] += partials[partial + split * 130u + i * 32u + lane];
    \\        }
    \\        for (uint i = 0; i < 4; ++i) context[i] = float(bfloat(context[i]));
    \\        antfly_store_relative_attention(gates, output, row_head, lane, context, 1.0f);
    \\        return;
    \\    }
    \\    const float sink = float(sinks[row_head]);
    \\    float maximum = sink;
    \\    for (uint split = 0; split < splits; ++split)
    \\        maximum = max(maximum, partials[partial + split * 130u + 128u]);
    \\    float denominator = exp(sink - maximum);
    \\    float4 numerator = 0.0f;
    \\    for (uint split = 0; split < splits; ++split) {
    \\        const ulong src = partial + split * 130u;
    \\        if (partials[src + 129u] == 0.0f) continue;
    \\        const float weight = exp(partials[src + 128u] - maximum);
    \\        denominator = fma(weight, partials[src + 129u], denominator);
    \\        for (uint i = 0; i < 4; ++i)
    \\            numerator[i] = fma(weight, partials[src + i * 32u + lane], numerator[i]);
    \\    }
    \\    antfly_store_relative_attention(gates, output, row_head, lane, numerator, denominator);
    \\}
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_q4_partial
    \\kernel void antfly_paged_relative_gqa_d128_q4_partial(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device float *partials [[buffer(5)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_paged_relative_gqa_d128_partial<true, 1>(query, keys, values, relative, page_ids, partials, p, group, lane);
    \\}
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_bf16_partial_reuse3
    \\kernel void antfly_paged_relative_gqa_d128_bf16_partial_reuse3(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device float *partials [[buffer(5)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_paged_relative_gqa_d128_partial<false, 3>(query, keys, values, relative, page_ids, partials, p, group, lane);
    \\}
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_q4_partial_reuse3
    \\kernel void antfly_paged_relative_gqa_d128_q4_partial_reuse3(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device float *partials [[buffer(5)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_paged_relative_gqa_d128_partial<true, 3>(query, keys, values, relative, page_ids, partials, p, group, lane);
    \\}
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_bf16_partial_reuse3_rows2
    \\kernel void antfly_paged_relative_gqa_d128_bf16_partial_reuse3_rows2(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device float *partials [[buffer(5)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_paged_relative_gqa_d128_partial<false, 3, 2>(query, keys, values, relative, page_ids, partials, p, group, lane);
    \\}
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_q4_partial_reuse3_rows2
    \\kernel void antfly_paged_relative_gqa_d128_q4_partial_reuse3_rows2(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device float *partials [[buffer(5)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(6)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_paged_relative_gqa_d128_partial<true, 3, 2>(query, keys, values, relative, page_ids, partials, p, group, lane);
    \\}
    \\
    \\
    \\// native-program:entry antfly_paged_relative_gqa_d128_direct
    \\// Preserve the BF16 multiply boundary before the bias add. In fast math,
    \\// bfloat(float(bfloat(x * scale)) + bias) can contract to one BF16 FMA.
    \\inline float antfly_relative_scaled_bf16(float product, float scale) {
    \\    const uint bits = as_type<uint>(product * scale);
    \\    const uint rounded = (bits + 0x7fffu + ((bits >> 16u) & 1u)) & 0xffff0000u;
    \\    return as_type<float>(rounded);
    \\}
    \\
    \\// BF16 eager attention normalizes scores in FP32, then rounds each
    \\// probability before the value contraction. Normalization includes the sink.
    \\template <bool compressed>
    \\inline void antfly_paged_relative_gqa_rounded(
    \\    device const bfloat *query, device const ushort *keys, device const ushort *values,
    \\    device const bfloat *relative, device const uint *pages, device const bfloat *sinks,
    \\    device const bfloat *gates, device bfloat *output, constant PagedRelativeGqaParams &p,
    \\    uint2 group, uint lane, device float *partials
    \\) {
    \\    const uint head = group.x;
    \\    const uint end = p.start + head / p.q_heads + 1;
    \\    const uint begin = max(p.visible_start, antfly_relative_gqa_begin(end, p.window));
    \\    const uint keys_per_split = (end - begin + p.splits - 1u) / p.splits;
    \\    const uint first = min(end, begin + group.y * keys_per_split);
    \\    const uint limit = min(end, first + keys_per_split);
    \\    const ulong partial = ulong(head) * p.splits * 130u;
    \\    const ulong local_offset = partial + group.y * 130u;
    \\    const uint kv_head = head % p.q_heads / (p.q_heads / p.kv_heads);
    \\    const ulong index = ulong(head) * 128u + lane;
    \\    float4 q;
    \\    for (uint i = 0; i < 4; ++i) q[i] = float(query[index + i * 32u]);
    \\    float maximum = float(sinks[head]), denominator = 1.0f;
    \\    float4 context = 0;
    \\    // Phase 2 writes independent split statistics. Phase 3 reads all
    \\    // statistics but only replaces this split's disjoint context values.
    \\    if (p.round_probabilities == 2u) {
    \\        maximum = -INFINITY;
    \\        denominator = 0;
    \\    } else if (p.round_probabilities == 3u) {
    \\        for (uint s = 0; s < p.splits; ++s) maximum = max(maximum, partials[partial + s * 130u + 128u]);
    \\        denominator = exp(float(sinks[head]) - maximum);
    \\        for (uint s = 0; s < p.splits; ++s) {
    \\            const ulong base = partial + s * 130u;
    \\            denominator += exp(partials[base + 128u] - maximum) * partials[base + 129u];
    \\        }
    \\    }
    \\    for (uint pass = p.round_probabilities == 3u ? 1u : 0u; pass < (p.round_probabilities == 2u ? 1u : 2u); ++pass) {
    \\        for (uint pos = first; pos < limit; ++pos) {
    \\            const uint page_idx = pos / p.page_tokens - p.first_page;
    \\            if (page_idx >= p.page_count) continue;
    \\            const uint page = pages[page_idx];
    \\            if (page >= p.physical_pages) continue;
    \\            const ulong stored = (ulong(page) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
    \\            const float4 k = antfly_relative_kv_head<compressed>(keys, stored, lane);
    \\            const float product = float(bfloat(simd_sum(dot(q, k))));
    \\            const uint distance = end - 1u - pos;
    \\            const float bias = distance < p.relative_extent ? float(relative[ulong(head) * p.relative_extent + distance]) : 0.0f;
    \\            const float score = float(bfloat(antfly_relative_scaled_bf16(product, p.score_scale) + bias));
    \\            if (!pass) {
    \\                const float next = max(maximum, score);
    \\                denominator = denominator * exp(maximum - next) + exp(score - next);
    \\                maximum = next;
    \\            } else {
    \\                const float probability = float(bfloat(exp(score - maximum) / denominator));
    \\                context = fma(float4(probability), antfly_relative_kv_head<compressed>(values, stored, lane), context);
    \\            }
    \\        }
    \\    }
    \\    if (p.round_probabilities == 2u) {
    \\        if (lane == 0u) {
    \\            partials[local_offset + 128u] = maximum;
    \\            partials[local_offset + 129u] = denominator;
    \\        }
    \\        return;
    \\    }
    \\    if (p.round_probabilities == 3u) {
    \\        for (uint i = 0; i < 4; ++i) partials[local_offset + i * 32u + lane] = context[i];
    \\        return;
    \\    }
    \\    for (uint i = 0; i < 4; ++i) context[i] = float(bfloat(context[i]));
    \\    antfly_store_relative_attention(gates, output, head, lane, context, 1.0f);
    \\}
    \\
    \\// A complete short prefix fits in one SIMD group. Evaluate each key's BF16
    \\// matrix product in increasing feature order, then share the rounded score.
    \\inline void antfly_paged_relative_short_bf16(
    \\    device const bfloat *query, device const ushort *keys, device const ushort *values,
    \\    device const bfloat *relative, device const uint *pages, device const bfloat *sinks,
    \\    device const bfloat *gates, device bfloat *output, constant PagedRelativeGqaParams &p,
    \\    uint head, uint lane, threadgroup float *scores
    \\) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    const uint length = p.start + p.query_rows;
    \\    const uint end = p.start + head / p.q_heads + 1u;
    \\    const uint begin = max(p.visible_start, antfly_relative_gqa_begin(end, p.window));
    \\    const uint kv_head = head % p.q_heads / (p.q_heads / p.kv_heads);
    \\    const device bfloat *q = query + ulong(head) * 128u;
    \\    const bool single = p.query_rows == 1u;
    \\    // A single query uses four adjacent products per SIMD lane. A prefill
    \\    // matrix accumulates each key's products in increasing feature order.
    \\    for (uint pos = single ? 0u : lane; pos <= length; pos += single ? 1u : 32u) {
    \\        float score = -INFINITY;
    \\        if (pos == length) score = float(sinks[head]);
    \\        else if (pos >= begin && pos < end) {
    \\            const uint page_index = pos / p.page_tokens - p.first_page;
    \\            if (page_index < p.page_count && pages[page_index] < p.physical_pages) {
    \\                const ulong stored = (ulong(pages[page_index]) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
    \\                const device bfloat *k = reinterpret_cast<device const bfloat *>(keys) + stored * 128u;
    \\                float dot = 0;
    \\                if (single) {
    \\                    for (uint d = lane * 4u; d < lane * 4u + 4u; ++d)
    \\                        dot = fma(float(q[d]), float(k[d]), dot);
    \\                    for (uint stride = 1; stride < 32u; stride *= 2u)
    \\                        dot += simd_shuffle_down(dot, stride);
    \\                } else {
    \\                    for (uint d = 0; d < 128u; ++d) dot = fma(float(q[d]), float(k[d]), dot);
    \\                }
    \\                const uint distance = end - pos - 1u;
    \\                const float bias = distance < p.relative_extent ? float(relative[ulong(head) * p.relative_extent + distance]) : 0.0f;
    \\                score = float(bfloat(antfly_relative_scaled_bf16(float(bfloat(dot)), p.score_scale) + bias));
    \\            }
    \\        }
    \\        if (!single || lane == 0u) scores[pos] = score;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float2 norm = {};
    \\    const uint pack = length >= 32u ? 4u : 1u;
    \\    // The vectorized 129-key softmax seeds lane zero with its scalar tail
    \\    // before processing the 32 aligned float4 groups.
    \\    const uint packed_end = length == 128u ? length : length + 1u;
    \\    if (length == 128u && lane == 0u) norm = float2(scores[length], 1.0f);
    \\    for (uint first = lane * pack; first < packed_end; first += 32u * pack)
    \\        for (uint pos = first; pos < min(first + pack, packed_end); ++pos)
    \\            if (isfinite(scores[pos])) norm = antfly_residual_softmax_join(norm, float2(scores[pos], 1.0f));
    \\    for (uint step = 16; step; step >>= 1u)
    \\        norm = antfly_residual_softmax_join(norm, simd_shuffle_down(norm, step));
    \\    const float high = simd_broadcast(norm.x, 0);
    \\    const float inverse = precise::divide(1.0f, simd_broadcast(norm.y, 0));
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint pos = lane; pos < end; pos += 32u)
    \\        scores[pos] = float(bfloat(precise::exp(scores[pos] - high) * inverse));
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float4 context = 0;
    \\    if (single) {
    \\        // Reduce the 32 interleaved key chains in adjacent pairs. Keep only
    \\        // one partial at each level while lanes load consecutive value channels.
    \\        float4 partials[5];
    \\        for (uint chain = 0; chain < 32u; ++chain) {
    \\            float4 sum = 0;
    \\            for (uint pos = chain; pos < end; pos += 32u) {
    \\                if (pos < begin) continue;
    \\                const uint page = pos / p.page_tokens - p.first_page;
    \\                if (page >= p.page_count || pages[page] >= p.physical_pages) continue;
    \\                const ulong stored = (ulong(pages[page]) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
    \\                sum = fma(float4(scores[pos]), antfly_relative_kv_head<false>(values, stored, lane), sum);
    \\            }
    \\            uint level = 0;
    \\            while ((chain >> level) & 1u) {
    \\                sum = partials[level] + sum;
    \\                ++level;
    \\            }
    \\            if (level == 5u) context = sum;
    \\            else partials[level] = sum;
    \\        }
    \\    } else for (uint pos = begin; pos < end; ++pos) {
    \\        const uint page_index = pos / p.page_tokens - p.first_page;
    \\        if (page_index >= p.page_count || pages[page_index] >= p.physical_pages) continue;
    \\        const ulong stored = (ulong(pages[page_index]) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
    \\        context = fma(float4(scores[pos]), antfly_relative_kv_head<false>(values, stored, lane), context);
    \\    }
    \\    for (uint i = 0; i < 4; ++i) {
    \\        const ulong index = ulong(head) * 128u + lane + i * 32u;
    \\        const float gate = precise::divide(1.0f, 1.0f + precise::exp(-float(gates[index])));
    \\        output[index] = bfloat(float(bfloat(context[i])) * gate);
    \\    }
    \\}
    \\
    \\kernel void antfly_paged_relative_gqa_d128_direct(
    \\    device const bfloat *query [[buffer(0)]],
    \\    device const ushort *keys [[buffer(1)]],
    \\    device const ushort *values [[buffer(2)]],
    \\    device const bfloat *relative [[buffer(3)]],
    \\    device const uint *page_ids [[buffer(4)]],
    \\    device const bfloat *sinks [[buffer(5)]],
    \\    device const bfloat *gates [[buffer(6)]],
    \\    device bfloat *output [[buffer(7)]],
    \\    constant PagedRelativeGqaParams &p [[buffer(8)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    threadgroup float scores[129];
    \\    if (p.round_probabilities == 1u && !p.q4 && p.start + p.query_rows <= 128u) {
    \\        antfly_paged_relative_short_bf16(query, keys, values, relative, page_ids, sinks, gates, output, p, group.x, lane, scores);
    \\        return;
    \\    }
    \\    if (p.round_probabilities) {
    \\        device float *parts = reinterpret_cast<device float *>(output);
    \\        if (p.q4) antfly_paged_relative_gqa_rounded<true>(query, keys, values, relative, page_ids, sinks, gates, output, p, group, lane, parts);
    \\        else antfly_paged_relative_gqa_rounded<false>(query, keys, values, relative, page_ids, sinks, gates, output, p, group, lane, parts);
    \\        return;
    \\    }
    \\    if (p.q4)
    \\        antfly_paged_relative_gqa_d128_partial<true, 1, 1, true>(query, keys, values, relative, page_ids, nullptr, p, group, lane, sinks, gates, output);
    \\    else
    \\        antfly_paged_relative_gqa_d128_partial<false, 1, 1, true>(query, keys, values, relative, page_ids, nullptr, p, group, lane, sinks, gates, output);
    \\}
    \\
;

/// The CUDA program (`ops/cuda/prototypes/paged_relative_attention_bf16.cu`).
pub const cuda_source =
    \\// Unless required by applicable law or agreed to in writing, software
    \\// distributed under the License is distributed on an "AS IS" BASIS,
    \\// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    \\// See the License for the specific language governing permissions and
    \\// limitations under the License.
    \\
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include <math.h>
    \\
    \\#include "../kernels/row_program.cuh"
    \\#include "../kernels/causal_relative_gqa.cuh"
    \\
    \\struct PagedRelativeAttentionParams {
    \\    const __nv_bfloat16* query;
    \\    const __nv_bfloat16* keys;
    \\    const __nv_bfloat16* values;
    \\    const __nv_bfloat16* relative;
    \\    const __nv_bfloat16* sinks;
    \\    const __nv_bfloat16* gate;
    \\    const uint32_t* page_ids;
    \\    float* partials;
    \\    __nv_bfloat16* output;
    \\    const uint32_t* replay_position;
    \\    uint32_t query_start;
    \\    uint32_t visible_start;
    \\    uint32_t page_size;
    \\    uint32_t first_page;
    \\    uint32_t page_count;
    \\    uint32_t physical_pages;
    \\    uint32_t q_heads;
    \\    uint32_t kv_heads;
    \\    uint32_t window;
    \\    uint32_t relative_extent;
    \\    uint32_t splits;
    \\    uint32_t key_tile;
    \\    float score_scale;
    \\};
    \\static_assert(sizeof(PagedRelativeAttentionParams) == 136, "paged relative attention ABI");
    \\
    \\namespace antfly_paged_relative_attention_bf16 {
    \\constexpr unsigned head_dim = 128;
    \\constexpr unsigned partial_width = head_dim + 2;
    \\constexpr unsigned parallel_chunk_keys = 128;
    \\constexpr unsigned parallel_chunk_warps = 8;
    \\
    \\struct Chunk {
    \\    unsigned position;
    \\    unsigned begin;
    \\    unsigned end;
    \\};
    \\
    \\__device__ Chunk chunk_range(const PagedRelativeAttentionParams& p, unsigned split, unsigned row) {
    \\    const unsigned position = (p.replay_position ? *p.replay_position : p.query_start) + row;
    \\    const unsigned prefix = position + 1;
    \\    const unsigned local_first = antfly_relative_gqa_begin(prefix, p.window);
    \\    const unsigned first = p.replay_position ? local_first : max(p.visible_start, local_first);
    \\    const unsigned splits = p.replay_position ? min(p.splits, (prefix - first - 1) / 128 + 1) : p.splits;
    \\    const unsigned tile = p.replay_position ? (prefix - first - 1) / splits + 1 : p.key_tile;
    \\    const unsigned begin = split < splits ? first + split * tile : prefix;
    \\    return {position, begin, min(prefix, begin + tile)};
    \\}
    \\
    \\__device__ bool cache_row(const PagedRelativeAttentionParams& p, unsigned position, size_t& row) {
    \\    const unsigned logical = position / p.page_size - p.first_page;
    \\    if (logical >= p.page_count) return false;
    \\    const uint32_t page = p.page_ids[logical];
    \\    if (page >= p.physical_pages) return false;
    \\    row = (size_t)page * p.page_size + position % p.page_size;
    \\    return true;
    \\}
    \\
    \\__device__ void store_partial(float* dst, unsigned lane, const float (&value)[4], float maximum, float denom) {
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) dst[i * 32u + lane] = value[i];
    \\    if (lane == 0) {
    \\        dst[head_dim] = maximum;
    \\        dst[head_dim + 1] = denom;
    \\    }
    \\}
    \\} // namespace antfly_paged_relative_attention_bf16
    \\
    \\using namespace antfly_paged_relative_attention_bf16;
    \\
    \\extern "C" __global__ void antfly_paged_relative_gqa_d128_bf16_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    const unsigned lane = threadIdx.x;
    \\    const unsigned split = blockIdx.x;
    \\    const unsigned query_head = blockIdx.y;
    \\    const unsigned head = query_head % p.q_heads;
    \\    const unsigned kv_head = head / (p.q_heads / p.kv_heads);
    \\    const Chunk chunk = chunk_range(p, split, query_head / p.q_heads);
    \\    const __nv_bfloat16* row_q = p.query + (size_t)query_head * head_dim;
    \\    const __nv_bfloat16* rel = p.relative;
    \\    if (p.relative_extent) rel += (size_t)query_head * p.relative_extent;
    \\    float q[4], value[4] = {};
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) q[i] = __bfloat162float(row_q[i * 32u + lane]);
    \\    float maximum = -INFINITY, denom = 0.0f;
    \\    for (unsigned key_pos = chunk.begin; key_pos < chunk.end; ++key_pos) {
    \\        size_t row;
    \\        if (!cache_row(p, key_pos, row)) continue;
    \\        const size_t base = (row * p.kv_heads + kv_head) * head_dim;
    \\        const __nv_bfloat16* row_k = p.keys + base;
    \\        const __nv_bfloat16* row_v = p.values + base;
    \\        float dot = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i)
    \\            dot = __fmaf_rn(q[i], __bfloat162float(row_k[i * 32u + lane]), dot);
    \\        dot = antfly_row_warp_sum(dot);
    \\        const unsigned distance = chunk.position - key_pos;
    \\        const float score = antfly_relative_gqa_score(__shfl_sync(0xffffffffu, dot, 0), p.score_scale, rel, p.relative_extent, distance);
    \\        const float2 step = antfly_online_softmax_step(score, maximum, denom);
    \\        const float prev = step.x, next = step.y;
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i)
    \\            value[i] = __fmaf_rn(next, __bfloat162float(row_v[i * 32u + lane]), value[i] * prev);
    \\    }
    \\    float* dst = p.partials + ((size_t)query_head * p.splits + split) * partial_width;
    \\    store_partial(dst, lane, value, maximum, denom);
    \\}
    \\
    \\// Four adjacent global query rows load a paged key and value once. Each
    \\// query keeps its own causal limit and the serial chunk's accumulation order.
    \\extern "C" __global__ void antfly_paged_relative_gqa_d128_bf16_global_rows4_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    constexpr unsigned rows = 4;
    \\    const unsigned lane = threadIdx.x;
    \\    const unsigned split = blockIdx.x;
    \\    const unsigned head = blockIdx.y % p.q_heads;
    \\    const unsigned first_row = (blockIdx.y / p.q_heads) * rows;
    \\    const unsigned kv_head = head / (p.q_heads / p.kv_heads);
    \\    const Chunk first = chunk_range(p, split, first_row);
    \\    const Chunk last = chunk_range(p, split, first_row + rows - 1);
    \\    float query[rows][4];
    \\    float value[rows][4] = {};
    \\    float maximum[rows], denom[rows] = {};
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < rows; ++r) {
    \\        const size_t query_head = (size_t)(first_row + r) * p.q_heads + head;
    \\        const __nv_bfloat16* source = p.query + query_head * head_dim;
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) query[r][i] = __bfloat162float(source[i * 32u + lane]);
    \\        maximum[r] = -INFINITY;
    \\    }
    \\    for (unsigned key_pos = first.begin; key_pos < last.end; ++key_pos) {
    \\        size_t row;
    \\        if (!cache_row(p, key_pos, row)) continue;
    \\        const size_t base = (row * p.kv_heads + kv_head) * head_dim;
    \\        float key[4], val[4];
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            const unsigned component = i * 32u + lane;
    \\            key[i] = __bfloat162float(p.keys[base + component]);
    \\            val[i] = __bfloat162float(p.values[base + component]);
    \\        }
    \\        #pragma unroll
    \\        for (unsigned r = 0; r < rows; ++r) {
    \\            const unsigned position = first.position + r;
    \\            if (key_pos > position) continue;
    \\            float dot = 0.0f;
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) dot = __fmaf_rn(query[r][i], key[i], dot);
    \\            dot = antfly_row_warp_sum(dot);
    \\            const size_t query_head = (size_t)(first_row + r) * p.q_heads + head;
    \\            const unsigned distance = position - key_pos;
    \\            const float bias = distance < p.relative_extent
    \\                ? __bfloat162float(p.relative[query_head * p.relative_extent + distance]) : 0.0f;
    \\            const float score = antfly_relative_bias_score(__shfl_sync(0xffffffffu, dot, 0), p.score_scale, bias);
    \\            const float2 step = antfly_online_softmax_step(score, maximum[r], denom[r]);
    \\            const float prev = step.x, next = step.y;
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) value[r][i] = __fmaf_rn(next, val[i], value[r][i] * prev);
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < rows; ++r) {
    \\        const size_t query_head = (size_t)(first_row + r) * p.q_heads + head;
    \\        float* dst = p.partials + (query_head * p.splits + split) * partial_width;
    \\        store_partial(dst, lane, value[r], maximum[r], denom[r]);
    \\    }
    \\}
    \\
    \\// Queries sharing the same head reuse the translation of each 16-token
    \\// page. Each query still consumes its own keys in their original order.
    \\namespace antfly_paged_relative_attention_bf16 {
    \\template<unsigned rows, bool sliding>
    \\__device__ void page16_relative_chunks(const PagedRelativeAttentionParams& p) {
    \\    constexpr unsigned page_tokens = 16;
    \\    const unsigned lane = threadIdx.x;
    \\    const unsigned split = blockIdx.x;
    \\    const unsigned head = blockIdx.y % p.q_heads;
    \\    const unsigned first_row = (blockIdx.y / p.q_heads) * rows;
    \\    const unsigned kv_head = head / (p.q_heads / p.kv_heads);
    \\    const Chunk first = chunk_range(p, split, first_row);
    \\    const Chunk last = chunk_range(p, split, first_row + rows - 1);
    \\    Chunk chunks[rows];
    \\    float query[rows][4];
    \\    float value[rows][4] = {};
    \\    float maximum[rows], denom[rows] = {};
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < rows; ++r) {
    \\        if constexpr (sliding) chunks[r] = chunk_range(p, split, first_row + r);
    \\        const size_t query_head = (size_t)(first_row + r) * p.q_heads + head;
    \\        const __nv_bfloat16* source = p.query + query_head * head_dim;
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) query[r][i] = __bfloat162float(source[i * 32u + lane]);
    \\        maximum[r] = -INFINITY;
    \\    }
    \\    for (unsigned page_start = first.begin & ~(page_tokens - 1); page_start < last.end; page_start += page_tokens) {
    \\        const unsigned logical = page_start / page_tokens - p.first_page;
    \\        if (logical >= p.page_count) continue;
    \\        const unsigned page = p.page_ids[logical];
    \\        if (page >= p.physical_pages) continue;
    \\        const size_t page_row = (size_t)page * page_tokens;
    \\        const unsigned page_end = min(page_start + page_tokens, last.end);
    \\        for (unsigned key_pos = max(first.begin, page_start); key_pos < page_end; ++key_pos) {
    \\            const size_t base = ((page_row + key_pos - page_start) * p.kv_heads + kv_head) * head_dim;
    \\            float key[4], val[4];
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < 4; ++i) {
    \\                const unsigned component = i * 32u + lane;
    \\                key[i] = __bfloat162float(p.keys[base + component]);
    \\                val[i] = __bfloat162float(p.values[base + component]);
    \\            }
    \\            #pragma unroll
    \\            for (unsigned r = 0; r < rows; ++r) {
    \\                const unsigned position = first.position + r;
    \\                if constexpr (sliding) {
    \\                    if (key_pos < chunks[r].begin || key_pos >= chunks[r].end) continue;
    \\                } else if (key_pos > position) continue;
    \\                float dot = 0.0f;
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < 4; ++i) dot = __fmaf_rn(query[r][i], key[i], dot);
    \\                dot = antfly_row_warp_sum(dot);
    \\                const size_t query_head = (size_t)(first_row + r) * p.q_heads + head;
    \\                const unsigned distance = position - key_pos;
    \\                const float bias = distance < p.relative_extent
    \\                    ? __bfloat162float(p.relative[query_head * p.relative_extent + distance]) : 0.0f;
    \\                const float score = antfly_relative_bias_score(__shfl_sync(0xffffffffu, dot, 0), p.score_scale, bias);
    \\                const float updated = fmaxf(score, maximum[r]);
    \\                // The larger term has exponent zero. Use the same negative
    \\                // difference for the other term and retain NaN on inf - inf.
    \\                const float unit = isfinite(updated) ? 1.0f : updated - updated;
    \\                const float other = expf(-fabsf(score - maximum[r]));
    \\                const bool new_max = score > maximum[r];
    \\                const float prev = new_max ? other : unit;
    \\                const float next = new_max ? unit : other;
    \\                denom[r] = __fmaf_rn(denom[r], prev, next);
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < 4; ++i) value[r][i] = __fmaf_rn(next, val[i], value[r][i] * prev);
    \\                maximum[r] = updated;
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < rows; ++r) {
    \\        const size_t query_head = (size_t)(first_row + r) * p.q_heads + head;
    \\        float* dst = p.partials + (query_head * p.splits + split) * partial_width;
    \\        store_partial(dst, lane, value[r], maximum[r], denom[r]);
    \\    }
    \\}
    \\} // namespace antfly_paged_relative_attention_bf16
    \\
    \\extern "C" __global__ void antfly_paged_relative_gqa_d128_bf16_page16_global_rows4_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    page16_relative_chunks<4, false>(p);
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_relative_gqa_d128_bf16_page16_sliding_rows4_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    page16_relative_chunks<4, true>(p);
    \\}
    \\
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
    \\extern "C" __global__ void antfly_paged_relative_gqa_d128_bf16_parallel_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const unsigned warp = threadIdx.x / 32;
    \\    const unsigned split = blockIdx.x;
    \\    const unsigned query_head = blockIdx.y;
    \\    const unsigned kv_head = query_head / (p.q_heads / p.kv_heads);
    \\    const Chunk chunk = chunk_range(p, split, 0);
    \\    const unsigned count = chunk.begin < chunk.end ? chunk.end - chunk.begin : 0;
    \\    float* dst = p.partials + ((size_t)query_head * p.splits + split) * partial_width;
    \\    float value[4] = {};
    \\    if (count == 0) {
    \\        if (warp == 0) store_partial(dst, lane, value, -INFINITY, 0.0f);
    \\        return;
    \\    }
    \\
    \\    const __nv_bfloat16* row_q = p.query + (size_t)query_head * head_dim;
    \\    const __nv_bfloat16* rel = p.relative;
    \\    if (p.relative_extent) rel += (size_t)query_head * p.relative_extent;
    \\    __shared__ float scores[parallel_chunk_keys];
    \\    __shared__ unsigned char valid[parallel_chunk_keys];
    \\    __shared__ __nv_bfloat16 values[parallel_chunk_keys][head_dim];
    \\    float q[4];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) q[i] = __bfloat162float(row_q[i * 32u + lane]);
    \\    for (unsigned i = warp; i < count; i += parallel_chunk_warps) {
    \\        const unsigned key_pos = chunk.begin + i;
    \\        size_t row;
    \\        const bool present = cache_row(p, key_pos, row);
    \\        if (lane == 0) valid[i] = present;
    \\        if (!present) continue;
    \\        const size_t base = (row * p.kv_heads + kv_head) * head_dim;
    \\        float dot = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j) {
    \\            const unsigned component = j * 32u + lane;
    \\            dot = __fmaf_rn(q[j], __bfloat162float(p.keys[base + component]), dot);
    \\            values[i][component] = p.values[base + component];
    \\        }
    \\        dot = antfly_row_warp_sum(dot);
    \\        if (lane == 0) {
    \\            const unsigned distance = chunk.position - key_pos;
    \\            const float bias = distance < p.relative_extent ? __bfloat162float(rel[distance]) : 0.0f;
    \\            scores[i] = dot * p.score_scale + bias;
    \\        }
    \\    }
    \\    __syncthreads();
    \\    if (warp != 0) return;
    \\
    \\    // Consume the staged keys in the same order as the serial chunk.
    \\    float maximum = -INFINITY, denom = 0.0f;
    \\    #pragma unroll 4
    \\    for (unsigned i = 0; i < count; ++i) {
    \\        if (!valid[i]) continue;
    \\        const float score = scores[i];
    \\        const float2 step = antfly_online_softmax_step(score, maximum, denom);
    \\        const float prev = step.x, next = step.y;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 4; ++j)
    \\            value[j] = __fmaf_rn(next, __bfloat162float(values[i][j * 32u + lane]), value[j] * prev);
    \\    }
    \\    store_partial(dst, lane, value, maximum, denom);
    \\}
    \\
    \\// Each block shares a paged K/V tile across three query heads.
    \\template<unsigned tile_keys, unsigned warps, bool HeadsFirst, bool StreamKv = false>
    \\__device__ __forceinline__ void page16_shared_decode(const PagedRelativeAttentionParams& p) {
    \\    constexpr unsigned heads = 3;
    \\    const unsigned lane = threadIdx.x & 31;
    \\    const unsigned warp = threadIdx.x >> 5;
    \\    const unsigned split = HeadsFirst ? blockIdx.y : blockIdx.x;
    \\    const unsigned kv_head = HeadsFirst ? blockIdx.x : blockIdx.y;
    \\    const unsigned first_head = kv_head * heads;
    \\    const Chunk chunk = chunk_range(p, split, 0);
    \\    const unsigned first_page = p.replay_position && p.window != 0 ?
    \\        (chunk.position - min(chunk.position, p.window)) / 16 : p.first_page;
    \\    __shared__ float scores[heads][tile_keys];
    \\    __shared__ __nv_bfloat16 values[tile_keys][head_dim];
    \\    __shared__ bool valid[tile_keys];
    \\    __shared__ float2 weights[heads][tile_keys];
    \\    float q[heads][4];
    \\    #pragma unroll
    \\    for (unsigned h = 0; h < heads; ++h) {
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i)
    \\            q[h][i] = __bfloat162float(p.query[(first_head + h) * head_dim + i * 32 + lane]);
    \\    }
    \\    float maximum = -INFINITY, denom = 0.0f, value[4] = {};
    \\    for (unsigned begin = chunk.begin; begin < chunk.end; begin += tile_keys) {
    \\        const unsigned count = min(tile_keys, chunk.end - begin);
    \\        for (unsigned i = warp; i < count; i += warps) {
    \\            const unsigned key_pos = begin + i;
    \\            const uint32_t page = cache_page16(p, key_pos, first_page);
    \\            const bool present = page != UINT32_MAX;
    \\            if (lane == 0) valid[i] = present;
    \\            if (!present) continue;
    \\            const size_t row = (size_t(page) << 4) + (key_pos & 15u);
    \\            const size_t base = (row * p.kv_heads + kv_head) * head_dim;
    \\            float dot[heads] = {};
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j) {
    \\                const unsigned component = j * 32 + lane;
    \\                __nv_bfloat16 key_value;
    \\                if constexpr (StreamKv) {
    \\                    const auto* keys = reinterpret_cast<const uint16_t*>(p.keys);
    \\                    const auto* vals = reinterpret_cast<const uint16_t*>(p.values);
    \\                    key_value = __ushort_as_bfloat16(__ldcs(keys + base + component));
    \\                    values[i][component] = __ushort_as_bfloat16(__ldcs(vals + base + component));
    \\                } else {
    \\                    key_value = p.keys[base + component];
    \\                    values[i][component] = p.values[base + component];
    \\                }
    \\                const float key = __bfloat162float(key_value);
    \\                #pragma unroll
    \\                for (unsigned h = 0; h < heads; ++h) dot[h] = __fmaf_rn(q[h][j], key, dot[h]);
    \\            }
    \\            #pragma unroll
    \\            for (unsigned h = 0; h < heads; ++h) {
    \\                const float sum = antfly_row_warp_sum(dot[h]);
    \\                if (lane == 0) {
    \\                    const unsigned distance = chunk.position - key_pos;
    \\                    const float bias = distance < p.relative_extent ?
    \\                        __bfloat162float(p.relative[(first_head + h) * p.relative_extent + distance]) : 0.0f;
    \\                    scores[h][i] = sum * p.score_scale + bias;
    \\                }
    \\            }
    \\        }
    \\        __syncthreads();
    \\        if (warp < heads) {
    \\            // Prefix maxima give each key the same two exponential weights
    \\            // as the scalar online softmax. Each lane computes one key.
    \\            constexpr unsigned full_warp = 0xffffffffu;
    \\            for (unsigned block = 0; block < count; block += 32u) {
    \\                const unsigned key = block + lane;
    \\                const bool present = key < count && valid[key];
    \\                const float score = present ? scores[warp][key] : -INFINITY;
    \\                float prefix = fmaxf(score, maximum);
    \\                #pragma unroll
    \\                for (unsigned distance = 1; distance < 32; distance *= 2) {
    \\                    const float prior = __shfl_up_sync(full_warp, prefix, distance);
    \\                    if (lane >= distance) prefix = fmaxf(prefix, prior);
    \\                }
    \\                const float prior = __shfl_up_sync(full_warp, prefix, 1);
    \\                const float before = lane == 0 ? maximum : prior;
    \\                if (present) weights[warp][key] = make_float2(expf(before - prefix), expf(score - prefix));
    \\                maximum = __shfl_sync(full_warp, prefix, 31);
    \\            }
    \\            __syncwarp();
    \\
    \\            // Preserve the ascending-key FMA order for each output feature.
    \\            #pragma unroll 4
    \\            for (unsigned i = 0; i < count; ++i) {
    \\                if (!valid[i]) continue;
    \\                const float2 w = weights[warp][i];
    \\                denom = __fmaf_rn(denom, w.x, w.y);
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 4; ++j)
    \\                    value[j] = __fmaf_rn(w.y, __bfloat162float(values[i][j * 32 + lane]), value[j] * w.x);
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\    if (warp < heads) {
    \\        float* dst = p.partials + (size_t(first_head + warp) * p.splits + split) * partial_width;
    \\        store_partial(dst, lane, value, maximum, denom);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_relative_gqa3_d128_bf16_page16_global_decode_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    page16_shared_decode<48, 12, true, true>(p);
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_relative_gqa3_d128_bf16_page16_sliding_decode_chunks(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    page16_shared_decode<64, 24, false>(p);
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_relative_gqa_d128_bf16_reduce_sink_gate(
    \\    const __grid_constant__ PagedRelativeAttentionParams p
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned lane = threadIdx.x;
    \\    const float* partial = p.partials + (size_t)row * p.splits * partial_width;
    \\    const float sink = __bfloat162float(p.sinks[row]);
    \\    float max_logit = sink;
    \\    for (unsigned split = 0; split < p.splits; ++split)
    \\        max_logit = fmaxf(max_logit, partial[(size_t)split * partial_width + head_dim]);
    \\    float denom = expf(sink - max_logit);
    \\    float numerator[4] = {};
    \\    for (unsigned split = 0; split < p.splits; ++split) {
    \\        const float* src = partial + (size_t)split * partial_width;
    \\        const float weight = expf(src[head_dim] - max_logit);
    \\        denom = __fmaf_rn(weight, src[head_dim + 1], denom);
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i)
    \\            numerator[i] = __fmaf_rn(weight, src[i * 32u + lane], numerator[i]);
    \\    }
    \\    const size_t base = (size_t)row * head_dim + lane;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const size_t idx = base + i * 32u;
    \\        const float gate = __bfloat162float(p.gate[idx]);
    \\        p.output[idx] = antfly_gated_attention_output(numerator[i], denom, gate);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_kv_append_bf16(
    \\    uint32_t* key, uint32_t* value, const uint32_t* src_key, const uint32_t* src_value,
    \\    const uint32_t* ids, const uint32_t* position, unsigned page_tokens,
    \\    unsigned pairs, unsigned physical_pages, unsigned page_count, unsigned window
    \\) {
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= pairs) return;
    \\    const unsigned slot = *position;
    \\    const unsigned origin = window == 0 ? 0 : (slot - min(slot, window)) / page_tokens;
    \\    const unsigned logical = slot / page_tokens - origin;
    \\    if (logical >= page_count) return;
    \\    const unsigned page = ids[logical];
    \\    if (page >= physical_pages) return;
    \\    const size_t dest = ((size_t)page * page_tokens + slot % page_tokens) * pairs + i;
    \\    key[dest] = src_key[i];
    \\    value[dest] = src_value[i];
    \\}
    \\
    \\extern "C" __global__ void antfly_paged_kv_append_rows_bf16(
    \\    uint4* key, uint4* value, const uint4* src_key, const uint4* src_value, const uint32_t* ids,
    \\    uint32_t start, uint32_t page_tokens, uint32_t first_page, uint32_t page_count,
    \\    uint32_t physical_pages, uint32_t vectors
    \\) {
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned position = start + row;
    \\    const unsigned logical = position / page_tokens - first_page;
    \\    if (logical >= page_count) return;
    \\    const unsigned physical = ids[logical];
    \\    if (physical >= physical_pages) return;
    \\    const size_t source = size_t(row) * vectors;
    \\    const size_t destination = (size_t(physical) * page_tokens + position % page_tokens) * vectors;
    \\    for (unsigned vector = threadIdx.x; vector < vectors; vector += blockDim.x) {
    \\        key[destination + vector] = src_key[source + vector];
    \\        value[destination + vector] = src_value[source + vector];
    \\    }
    \\}
    \\
;

test "online attention dialects share one update" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const text = comptime fragments(lang);
        try std.testing.expect(std.mem.indexOf(u8, text, "$") == null);
    }
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "$") == null);
    try std.testing.expect(std.mem.indexOf(u8, cuda_header, "$") == null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "native-program:entry antfly_paged_relative_gqa_d128_direct") != null);
}
