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

// native-program:entry antfly_paged_relative_gqa_d128_bf16_partial
struct PagedRelativeGqaParams {
    uint start, visible_start, page_tokens, first_page, page_count, physical_pages;
    uint q_heads, kv_heads, window, relative_extent, splits, q4, query_rows;
    float score_scale;
    uint round_probabilities;
};

template <bool compressed>
inline float4 antfly_relative_kv_head(device const ushort *storage, ulong head, uint lane) {
    if (compressed) {
        const ulong base = head * 33u;
        const uint packed = storage[base + lane];
        const float scale = float(as_type<half>(storage[base + 32u]));
        return float4(float(int(packed & 15u) - 8), float(int((packed >> 4u) & 15u) - 8),
            float(int((packed >> 8u) & 15u) - 8), float(int((packed >> 12u) & 15u) - 8)) * scale;
    }
    const device bfloat *values = reinterpret_cast<device const bfloat *>(storage) + head * 128u + lane;
    return float4(float(values[0]), float(values[32]), float(values[64]), float(values[96]));
}

inline void antfly_store_relative_attention(
    device const bfloat *gates, device bfloat *output,
    ulong row_head, uint lane, float4 numerator, float denominator
) {
    const ulong base = row_head * 128u + lane;
    for (uint i = 0; i < 4; ++i) {
        const ulong index = base + i * 32u;
        output[index] = bfloat((numerator[i] / denominator) / (1.0f + precise::exp(-float(gates[index]))));
    }
}

template <bool compressed, uint heads, uint rows, bool with_relative, bool clip_rows = true>
inline void antfly_accumulate_relative_page(
    device const ushort *keys, device const ushort *values,
    device const bfloat *relative, constant PagedRelativeGqaParams &p,
    uint first, uint next_key, ulong stored_head, uint batch_row, uint row_head, uint lane,
    thread const uint *begin, thread const uint *limit,
    thread const float4 *q, thread float4 *numerator,
    thread float *maximum, thread float *denominator
) {
    for (uint pos = first; pos < next_key; ++pos, stored_head += p.kv_heads) {
        const float4 key = antfly_relative_kv_head<compressed>(keys, stored_head, lane);
        const float4 value = antfly_relative_kv_head<compressed>(values, stored_head, lane);
        #pragma unroll
        for (uint h = 0u; h < heads * rows; ++h) {
            const uint r = h / heads;
            if (clip_rows && rows > 1 && (pos < begin[r] || pos >= limit[r])) continue;
            float dot = 0.0f;
            for (uint i = 0u; i < 4u; ++i) dot = fma(q[h][i], key[i], dot);
            const float reduced = simd_sum(dot);
            float bias = 0.0f;
            if (with_relative) {
                const uint distance = p.start + batch_row + r - pos;
                if (distance < p.relative_extent) {
                    const ulong output_head = ulong(row_head + r * p.q_heads + h % heads);
                    bias = float(relative[output_head * p.relative_extent + distance]);
                }
            }
            const float score = reduced * p.score_scale + bias;
            const float next_max = max(maximum[h], score);
            const float retain = exp(maximum[h] - next_max);
            const float add = exp(score - next_max);
            denominator[h] = fma(denominator[h], retain, add);
            numerator[h] = fma(float4(add), value, numerator[h] * retain);
            maximum[h] = next_max;
        }
    }
}

template <bool compressed, uint heads, uint rows = 1, bool direct = false>
inline void antfly_paged_relative_gqa_d128_partial(
    device const bfloat *query,
    device const ushort *keys,
    device const ushort *values,
    device const bfloat *relative,
    device const uint *page_ids,
    device float *partials,
    constant PagedRelativeGqaParams &p,
    uint2 group,
    uint lane,
    device const bfloat *sinks = nullptr,
    device const bfloat *gates = nullptr,
    device bfloat *output = nullptr
) {
    const uint groups_per_row = p.q_heads / heads;
    const uint row_head = rows == 1u ? group.x * heads :
        (group.x / groups_per_row) * rows * p.q_heads + (group.x % groups_per_row) * heads;
    const uint batch_row = row_head / p.q_heads;
    const uint active_rows = rows == 1u ? 1u : min(rows, p.query_rows - batch_row);
    const uint head = row_head % p.q_heads;
    const uint kv_head = head / (p.q_heads / p.kv_heads);
    uint begin[rows], limit[rows];
    uint first_key = ~0u;
    uint last_key = 0u;
    uint shared_first = 0u;
    uint shared_limit = ~0u;
    // Each row retains its original split boundary and accumulation order.
    #pragma unroll
    for (uint r = 0u; r < rows; ++r) {
        if (r >= active_rows) {
            begin[r] = limit[r] = 0u;
            shared_limit = 0u;
            continue;
        }
        const uint end = p.start + batch_row + r + 1u;
        const uint first = max(p.visible_start, p.window != 0u && end > p.window ? end - p.window : 0u);
        const uint live = max(end - first, 1u);
        const uint row_splits = min(p.splits, (live - 1u) / 128u + 1u);
        const uint keys_per_split = (live - 1u) / row_splits + 1u;
        begin[r] = first + group.y * keys_per_split;
        limit[r] = min(end, begin[r] + keys_per_split);
        shared_first = max(shared_first, begin[r]);
        shared_limit = min(shared_limit, limit[r]);
        if (rows == 1u) {
            first_key = begin[r];
            last_key = limit[r];
        } else if (begin[r] < limit[r]) {
            first_key = min(first_key, begin[r]);
            last_key = max(last_key, limit[r]);
        }
    }
    float4 q[heads * rows], numerator[heads * rows];
    float maximum[heads * rows], denominator[heads * rows];
    #pragma unroll
    for (uint h = 0u; h < heads * rows; ++h) {
        if (h / heads >= active_rows) continue;
        const ulong q_base = ulong(row_head + (h / heads) * p.q_heads + h % heads) * 128u + lane;
        for (uint i = 0; i < 4; ++i) q[h][i] = float(query[q_base + i * 32u]);
        numerator[h] = float4(0.0f);
        maximum[h] = -INFINITY;
        denominator[h] = 0.0f;
    }
    for (uint next_key = first_key; next_key < last_key;) {
        const uint index = next_key / p.page_tokens - p.first_page;
        const uint in_page = next_key % p.page_tokens;
        const uint first = next_key;
        next_key = min(last_key, first + p.page_tokens - in_page);
        if (index >= p.page_count) continue;
        const uint page = page_ids[index];
        if (page >= p.physical_pages) continue;
        const ulong stored_head = (ulong(page) * p.page_tokens + in_page) * p.kv_heads + kv_head;
        // Relative logits cover only the most recent keys. A page that
        // is old enough for the earliest query also has zero bias for every
        // later query. Keep the same key/split order in both page schedules.
        const uint earliest = p.start + batch_row;
        const uint last_in_page = next_key - 1u;
        if (rows > 1 && (p.relative_extent == 0u ||
            (earliest >= last_in_page && earliest - last_in_page >= p.relative_extent))) {
            // Interior pages are wholly visible to both queries. Boundary
            // pages still honor each query's split, window and causal limit.
            if (first >= shared_first && next_key <= shared_limit) {
                antfly_accumulate_relative_page<compressed, heads, rows, false, false>(
                    keys, values, relative, p, first, next_key, stored_head, batch_row,
                    row_head, lane, begin, limit, q, numerator, maximum, denominator);
            } else {
                antfly_accumulate_relative_page<compressed, heads, rows, false>(
                    keys, values, relative, p, first, next_key, stored_head, batch_row,
                    row_head, lane, begin, limit, q, numerator, maximum, denominator);
            }
        } else {
            antfly_accumulate_relative_page<compressed, heads, rows, true>(
                keys, values, relative, p, first, next_key, stored_head, batch_row,
                row_head, lane, begin, limit, q, numerator, maximum, denominator);
        }
    }
    #pragma unroll
    for (uint h = 0u; h < heads * rows; ++h) {
        if (h / heads >= active_rows) continue;
        const ulong output_head = ulong(row_head + (h / heads) * p.q_heads + h % heads);
        if (direct) {
            const float sink = float(sinks[output_head]);
            const float final_max = max(sink, maximum[h]);
            float final_denominator = exp(sink - final_max);
            float4 final_numerator = 0.0f;
            if (denominator[h] != 0.0f) {
                const float weight = exp(maximum[h] - final_max);
                final_denominator = fma(weight, denominator[h], final_denominator);
                final_numerator = fma(float4(weight), numerator[h], final_numerator);
            }
            antfly_store_relative_attention(gates, output, output_head, lane, final_numerator, final_denominator);
            continue;
        }
        const ulong dst = (output_head * p.splits + group.y) * 130u;
        for (uint i = 0u; i < 4u; ++i) partials[dst + i * 32u + lane] = numerator[h][i];
        if (lane == 0u) {
            partials[dst + 128u] = maximum[h];
            partials[dst + 129u] = denominator[h];
        }
    }
}

kernel void antfly_paged_relative_gqa_d128_bf16_partial(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device float *partials [[buffer(5)]],
    constant PagedRelativeGqaParams &p [[buffer(6)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_paged_relative_gqa_d128_partial<false, 1>(query, keys, values, relative, page_ids, partials, p, group, lane);
}

// native-program:entry antfly_paged_relative_gqa_d128_bf16_reduce
kernel void antfly_paged_relative_gqa_d128_bf16_reduce(
    device const float *partials [[buffer(0)]],
    device const bfloat *sinks [[buffer(1)]],
    device const bfloat *gates [[buffer(2)]],
    device bfloat *output [[buffer(3)]],
    constant uint2 &reduction [[buffer(4)]],
    uint row_head [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    const uint splits = reduction.x;
    const ulong partial = ulong(row_head) * splits * 130u;
    if (reduction.y) {
        float4 context = 0;
        for (uint split = 0; split < splits; ++split) {
            for (uint i = 0; i < 4; ++i) context[i] += partials[partial + split * 130u + i * 32u + lane];
        }
        for (uint i = 0; i < 4; ++i) context[i] = float(bfloat(context[i]));
        antfly_store_relative_attention(gates, output, row_head, lane, context, 1.0f);
        return;
    }
    const float sink = float(sinks[row_head]);
    float maximum = sink;
    for (uint split = 0; split < splits; ++split)
        maximum = max(maximum, partials[partial + split * 130u + 128u]);
    float denominator = exp(sink - maximum);
    float4 numerator = 0.0f;
    for (uint split = 0; split < splits; ++split) {
        const ulong src = partial + split * 130u;
        if (partials[src + 129u] == 0.0f) continue;
        const float weight = exp(partials[src + 128u] - maximum);
        denominator = fma(weight, partials[src + 129u], denominator);
        for (uint i = 0; i < 4; ++i)
            numerator[i] = fma(weight, partials[src + i * 32u + lane], numerator[i]);
    }
    antfly_store_relative_attention(gates, output, row_head, lane, numerator, denominator);
}

// native-program:entry antfly_paged_relative_gqa_d128_q4_partial
kernel void antfly_paged_relative_gqa_d128_q4_partial(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device float *partials [[buffer(5)]],
    constant PagedRelativeGqaParams &p [[buffer(6)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_paged_relative_gqa_d128_partial<true, 1>(query, keys, values, relative, page_ids, partials, p, group, lane);
}

// native-program:entry antfly_paged_relative_gqa_d128_bf16_partial_reuse3
kernel void antfly_paged_relative_gqa_d128_bf16_partial_reuse3(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device float *partials [[buffer(5)]],
    constant PagedRelativeGqaParams &p [[buffer(6)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_paged_relative_gqa_d128_partial<false, 3>(query, keys, values, relative, page_ids, partials, p, group, lane);
}

// native-program:entry antfly_paged_relative_gqa_d128_q4_partial_reuse3
kernel void antfly_paged_relative_gqa_d128_q4_partial_reuse3(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device float *partials [[buffer(5)]],
    constant PagedRelativeGqaParams &p [[buffer(6)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_paged_relative_gqa_d128_partial<true, 3>(query, keys, values, relative, page_ids, partials, p, group, lane);
}

// native-program:entry antfly_paged_relative_gqa_d128_bf16_partial_reuse3_rows2
kernel void antfly_paged_relative_gqa_d128_bf16_partial_reuse3_rows2(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device float *partials [[buffer(5)]],
    constant PagedRelativeGqaParams &p [[buffer(6)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_paged_relative_gqa_d128_partial<false, 3, 2>(query, keys, values, relative, page_ids, partials, p, group, lane);
}

// native-program:entry antfly_paged_relative_gqa_d128_q4_partial_reuse3_rows2
kernel void antfly_paged_relative_gqa_d128_q4_partial_reuse3_rows2(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device float *partials [[buffer(5)]],
    constant PagedRelativeGqaParams &p [[buffer(6)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_paged_relative_gqa_d128_partial<true, 3, 2>(query, keys, values, relative, page_ids, partials, p, group, lane);
}


// native-program:entry antfly_paged_relative_gqa_d128_direct
// Preserve the BF16 multiply boundary before the bias add. In fast math,
// bfloat(float(bfloat(x * scale)) + bias) can contract to one BF16 FMA.
inline float antfly_relative_scaled_bf16(float product, float scale) {
    const uint bits = as_type<uint>(product * scale);
    const uint rounded = (bits + 0x7fffu + ((bits >> 16u) & 1u)) & 0xffff0000u;
    return as_type<float>(rounded);
}

// BF16 eager attention normalizes scores in FP32, then rounds each
// probability before the value contraction. Normalization includes the sink.
template <bool compressed>
inline void antfly_paged_relative_gqa_rounded(
    device const bfloat *query, device const ushort *keys, device const ushort *values,
    device const bfloat *relative, device const uint *pages, device const bfloat *sinks,
    device const bfloat *gates, device bfloat *output, constant PagedRelativeGqaParams &p,
    uint2 group, uint lane, device float *partials
) {
    const uint head = group.x;
    const uint end = p.start + head / p.q_heads + 1;
    const uint begin = max(p.visible_start, p.window && end > p.window ? end - p.window : 0u);
    const uint keys_per_split = (end - begin + p.splits - 1u) / p.splits;
    const uint first = min(end, begin + group.y * keys_per_split);
    const uint limit = min(end, first + keys_per_split);
    const ulong partial = ulong(head) * p.splits * 130u;
    const ulong local_offset = partial + group.y * 130u;
    const uint kv_head = head % p.q_heads / (p.q_heads / p.kv_heads);
    const ulong index = ulong(head) * 128u + lane;
    float4 q;
    for (uint i = 0; i < 4; ++i) q[i] = float(query[index + i * 32u]);
    float maximum = float(sinks[head]), denominator = 1.0f;
    float4 context = 0;
    // Phase 2 writes independent split statistics. Phase 3 reads all
    // statistics but only replaces this split's disjoint context values.
    if (p.round_probabilities == 2u) {
        maximum = -INFINITY;
        denominator = 0;
    } else if (p.round_probabilities == 3u) {
        for (uint s = 0; s < p.splits; ++s) maximum = max(maximum, partials[partial + s * 130u + 128u]);
        denominator = exp(float(sinks[head]) - maximum);
        for (uint s = 0; s < p.splits; ++s) {
            const ulong base = partial + s * 130u;
            denominator += exp(partials[base + 128u] - maximum) * partials[base + 129u];
        }
    }
    for (uint pass = p.round_probabilities == 3u ? 1u : 0u; pass < (p.round_probabilities == 2u ? 1u : 2u); ++pass) {
        for (uint pos = first; pos < limit; ++pos) {
            const uint page_idx = pos / p.page_tokens - p.first_page;
            if (page_idx >= p.page_count) continue;
            const uint page = pages[page_idx];
            if (page >= p.physical_pages) continue;
            const ulong stored = (ulong(page) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
            const float4 k = antfly_relative_kv_head<compressed>(keys, stored, lane);
            const float product = float(bfloat(simd_sum(dot(q, k))));
            const uint distance = end - 1u - pos;
            const float bias = distance < p.relative_extent ? float(relative[ulong(head) * p.relative_extent + distance]) : 0.0f;
            const float score = float(bfloat(antfly_relative_scaled_bf16(product, p.score_scale) + bias));
            if (!pass) {
                const float next = max(maximum, score);
                denominator = denominator * exp(maximum - next) + exp(score - next);
                maximum = next;
            } else {
                const float probability = float(bfloat(exp(score - maximum) / denominator));
                context = fma(float4(probability), antfly_relative_kv_head<compressed>(values, stored, lane), context);
            }
        }
    }
    if (p.round_probabilities == 2u) {
        if (lane == 0u) {
            partials[local_offset + 128u] = maximum;
            partials[local_offset + 129u] = denominator;
        }
        return;
    }
    if (p.round_probabilities == 3u) {
        for (uint i = 0; i < 4; ++i) partials[local_offset + i * 32u + lane] = context[i];
        return;
    }
    for (uint i = 0; i < 4; ++i) context[i] = float(bfloat(context[i]));
    antfly_store_relative_attention(gates, output, head, lane, context, 1.0f);
}

// A complete short prefix fits in one SIMD group. Evaluate each key's BF16
// matrix product in increasing feature order, then share the rounded score.
inline void antfly_paged_relative_short_bf16(
    device const bfloat *query, device const ushort *keys, device const ushort *values,
    device const bfloat *relative, device const uint *pages, device const bfloat *sinks,
    device const bfloat *gates, device bfloat *output, constant PagedRelativeGqaParams &p,
    uint head, uint lane, threadgroup float *scores
) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    const uint length = p.start + p.query_rows;
    const uint end = p.start + head / p.q_heads + 1u;
    const uint begin = max(p.visible_start, p.window && end > p.window ? end - p.window : 0u);
    const uint kv_head = head % p.q_heads / (p.q_heads / p.kv_heads);
    const device bfloat *q = query + ulong(head) * 128u;
    const bool single = p.query_rows == 1u;
    // A single query uses four adjacent products per SIMD lane. A prefill
    // matrix accumulates each key's products in increasing feature order.
    for (uint pos = single ? 0u : lane; pos <= length; pos += single ? 1u : 32u) {
        float score = -INFINITY;
        if (pos == length) score = float(sinks[head]);
        else if (pos >= begin && pos < end) {
            const uint page_index = pos / p.page_tokens - p.first_page;
            if (page_index < p.page_count && pages[page_index] < p.physical_pages) {
                const ulong stored = (ulong(pages[page_index]) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
                const device bfloat *k = reinterpret_cast<device const bfloat *>(keys) + stored * 128u;
                float dot = 0;
                if (single) {
                    for (uint d = lane * 4u; d < lane * 4u + 4u; ++d)
                        dot = fma(float(q[d]), float(k[d]), dot);
                    for (uint stride = 1; stride < 32u; stride *= 2u)
                        dot += simd_shuffle_down(dot, stride);
                } else {
                    for (uint d = 0; d < 128u; ++d) dot = fma(float(q[d]), float(k[d]), dot);
                }
                const uint distance = end - pos - 1u;
                const float bias = distance < p.relative_extent ? float(relative[ulong(head) * p.relative_extent + distance]) : 0.0f;
                score = float(bfloat(antfly_relative_scaled_bf16(float(bfloat(dot)), p.score_scale) + bias));
            }
        }
        if (!single || lane == 0u) scores[pos] = score;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float2 norm = {};
    const uint pack = length >= 32u ? 4u : 1u;
    // The vectorized 129-key softmax seeds lane zero with its scalar tail
    // before processing the 32 aligned float4 groups.
    const uint packed_end = length == 128u ? length : length + 1u;
    if (length == 128u && lane == 0u) norm = float2(scores[length], 1.0f);
    for (uint first = lane * pack; first < packed_end; first += 32u * pack)
        for (uint pos = first; pos < min(first + pack, packed_end); ++pos)
            if (isfinite(scores[pos])) norm = antfly_residual_softmax_join(norm, float2(scores[pos], 1.0f));
    for (uint step = 16; step; step >>= 1u)
        norm = antfly_residual_softmax_join(norm, simd_shuffle_down(norm, step));
    const float high = simd_broadcast(norm.x, 0);
    const float inverse = precise::divide(1.0f, simd_broadcast(norm.y, 0));
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint pos = lane; pos < end; pos += 32u)
        scores[pos] = float(bfloat(precise::exp(scores[pos] - high) * inverse));
    threadgroup_barrier(mem_flags::mem_threadgroup);
    float4 context = 0;
    if (single) {
        // Reduce the 32 interleaved key chains in adjacent pairs. Keep only
        // one partial at each level while lanes load consecutive value channels.
        float4 partials[5];
        for (uint chain = 0; chain < 32u; ++chain) {
            float4 sum = 0;
            for (uint pos = chain; pos < end; pos += 32u) {
                if (pos < begin) continue;
                const uint page = pos / p.page_tokens - p.first_page;
                if (page >= p.page_count || pages[page] >= p.physical_pages) continue;
                const ulong stored = (ulong(pages[page]) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
                sum = fma(float4(scores[pos]), antfly_relative_kv_head<false>(values, stored, lane), sum);
            }
            uint level = 0;
            while ((chain >> level) & 1u) {
                sum = partials[level] + sum;
                ++level;
            }
            if (level == 5u) context = sum;
            else partials[level] = sum;
        }
    } else for (uint pos = begin; pos < end; ++pos) {
        const uint page_index = pos / p.page_tokens - p.first_page;
        if (page_index >= p.page_count || pages[page_index] >= p.physical_pages) continue;
        const ulong stored = (ulong(pages[page_index]) * p.page_tokens + pos % p.page_tokens) * p.kv_heads + kv_head;
        context = fma(float4(scores[pos]), antfly_relative_kv_head<false>(values, stored, lane), context);
    }
    for (uint i = 0; i < 4; ++i) {
        const ulong index = ulong(head) * 128u + lane + i * 32u;
        const float gate = precise::divide(1.0f, 1.0f + precise::exp(-float(gates[index])));
        output[index] = bfloat(float(bfloat(context[i])) * gate);
    }
}

kernel void antfly_paged_relative_gqa_d128_direct(
    device const bfloat *query [[buffer(0)]],
    device const ushort *keys [[buffer(1)]],
    device const ushort *values [[buffer(2)]],
    device const bfloat *relative [[buffer(3)]],
    device const uint *page_ids [[buffer(4)]],
    device const bfloat *sinks [[buffer(5)]],
    device const bfloat *gates [[buffer(6)]],
    device bfloat *output [[buffer(7)]],
    constant PagedRelativeGqaParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    threadgroup float scores[129];
    if (p.round_probabilities == 1u && !p.q4 && p.start + p.query_rows <= 128u) {
        antfly_paged_relative_short_bf16(query, keys, values, relative, page_ids, sinks, gates, output, p, group.x, lane, scores);
        return;
    }
    if (p.round_probabilities) {
        device float *parts = reinterpret_cast<device float *>(output);
        if (p.q4) antfly_paged_relative_gqa_rounded<true>(query, keys, values, relative, page_ids, sinks, gates, output, p, group, lane, parts);
        else antfly_paged_relative_gqa_rounded<false>(query, keys, values, relative, page_ids, sinks, gates, output, p, group, lane, parts);
        return;
    }
    if (p.q4)
        antfly_paged_relative_gqa_d128_partial<true, 1, 1, true>(query, keys, values, relative, page_ids, nullptr, p, group, lane, sinks, gates, output);
    else
        antfly_paged_relative_gqa_d128_partial<false, 1, 1, true>(query, keys, values, relative, page_ids, nullptr, p, group, lane, sinks, gates, output);
}
