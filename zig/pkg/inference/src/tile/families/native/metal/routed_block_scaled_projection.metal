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

// native-program:entry antfly_routed_block_scaled_bf16
struct RoutedBlockScaledParams {
    uint rows;
    uint input_width;
    uint output_width;
    uint expert_count;
    uint input_repeat;
    uint format;
    uint short_dot_rows;
};

constant ushort antfly_routed_weight_format [[function_constant(1)]];

inline uint antfly_routed_format(constant RoutedBlockScaledParams &p) {
    return is_function_constant_defined(antfly_routed_weight_format) ? uint(antfly_routed_weight_format) : p.format;
}

inline float antfly_routed_decode_e2m1(uint nibble) {
    constexpr float magnitude[8] = {0.0f, 0.5f, 1.0f, 1.5f, 2.0f, 3.0f, 4.0f, 6.0f};
    const float value = magnitude[nibble & 7u];
    return (nibble & 8u) == 0 ? value : -value;
}

inline float antfly_routed_decode_e4m3(uint bits) {
    const uint exponent = (bits >> 3u) & 15u;
    const uint mantissa = bits & 7u;
    if (exponent == 15u && mantissa == 7u) return as_type<float>(0x7fc00000u);
    const uint normal = ((exponent + 120u) << 23u) | (mantissa << 20u);
    const uint magnitude = exponent == 0u ? as_type<uint>(float(mantissa) * 0.001953125f) : normal;
    return as_type<float>(magnitude | ((bits & 128u) << 24u));
}

// Pack the four E4M3 exponent bits and three mantissa bits into IEEE half.
// Adjusting the exponent bias by eight also scales subnormals exactly.
inline float antfly_routed_decode_e4m3_half(uchar bits) {
    const ushort magnitude = ushort(bits & 127u);
    if (magnitude == 127u) return as_type<float>(0x7fc00000u);
    const ushort h = (magnitude << 7u) | (ushort(bits & 128u) << 8u);
    return float(as_type<half>(h)) * 256.0f;
}


inline float antfly_routed_decode_e8m0(uint bits) {
    if (bits == 255u) return as_type<float>(0x7fc00000u);
    return as_type<float>(bits == 0u ? 0x00400000u : bits << 23u);
}

inline bfloat antfly_routed_weight(
    device const uchar *weight, device const uchar *scales, uint index, uint format, float outer
) {
    if (format == 2u) {
        const uint offset = (index / 32u) * 2u;
        const ushort bits = ushort(uint(scales[offset]) | (uint(scales[offset + 1u]) << 8u));
        return bfloat(float(as_type<char>(weight[index])) * float(as_type<half>(bits)));
    }
    const bool fp4 = format == 0u;
    const uint packet = weight[fp4 ? index / 2u : index];
    const uint scale = scales[index / (fp4 ? 16u : 32u)];
    const float value = fp4
        ? (antfly_routed_decode_e2m1(packet >> (4u * (index & 1u))) * antfly_routed_decode_e4m3(scale)) * outer
        : antfly_routed_decode_e4m3(packet) * antfly_routed_decode_e8m0(scale);
    return bfloat(value);
}

kernel void antfly_routed_block_scaled_bf16(
    device const bfloat *input [[buffer(0)]],
    device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]],
    device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]],
    device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]],
    constant RoutedBlockScaledParams &p [[buffer(7)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint simd_group [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]],
    uint simd_width [[threads_per_simdgroup]]
) {
    const uint column = group.x * 4u + simd_group;
    const uint row = group.y;
    if (column >= p.output_width || row >= p.rows) return;
    const ulong output_index = ulong(row) * p.output_width + column;
    const uint expert = expert_ids[row];
    if (expert >= p.expert_count) {
        if (lane == 0) output[output_index] = bfloat(0.0f);
        return;
    }
    const bool fp4 = antfly_routed_format(p) == 0;
    const uint block = fp4 ? 16u : 32u;
    const uint blocks = p.input_width / block;
    const uint packed_width = fp4 ? p.input_width / 2u : p.input_width;
    const ulong weight_row = ulong(expert) * p.output_width + column;
    const device uchar *weight = values + weight_row * packed_width;
    const device uchar *weight_scales = scales + weight_row * blocks * (antfly_routed_format(p) == 2u ? 2u : 1u);
    const device bfloat *activation = input + ulong(row / p.input_repeat) * p.input_width;
    const float outer = fp4 ? outer_amax[expert] / outer_denominator[0] : 1.0f;
    float accumulator = 0.0f;
    for (uint index = lane; index < p.input_width; index += simd_width) {
        accumulator = fma(float(activation[index]), float(antfly_routed_weight(weight, weight_scales, index, antfly_routed_format(p), outer)), accumulator);
    }
    const float total = simd_sum(accumulator);
    if (lane == 0) output[output_index] = bfloat(total);
}

// native-program:entry antfly_routed_biased_sigmoid_topk
struct RoutedExpertSelectionParams {
    uint experts;
    uint count;
    float scale;
    uint normalize_sigmoids;
};

inline float antfly_routed_log_sigmoid(float value) {
    return min(value, 0.0f) - log(1.0f + exp(-abs(value)));
}

kernel void antfly_routed_biased_sigmoid_topk(
    device const float *logits [[buffer(0)]],
    device const float *bias [[buffer(1)]],
    device uint *indices [[buffer(2)]],
    device float *weights [[buffer(3)]],
    constant RoutedExpertSelectionParams &p [[buffer(4)]],
    uint row [[threadgroup_position_in_grid]],
    uint grid [[threadgroups_per_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    float selected[8];
    const ulong start = ulong(row) * p.experts;
    uint local_indices[8];
    float scores[8];
    for (uint tile = 0; tile < 8; ++tile) {
        const uint index = tile * 32u + lane;
        local_indices[tile] = index < p.experts ? index : 0xffffffffu;
        const float value = index < p.experts ? logits[start + index] : -INFINITY;
        const float probability = p.normalize_sigmoids ? precise::divide(1.0f, 1.0f + precise::exp(-value)) : 1.0f / (1.0f + exp(-value));
        const float score = index < p.experts ? probability + bias[index] : -INFINITY;
        scores[tile] = isnan(score) ? -INFINITY : score;
    }
    for (uint rank = 0; rank < p.count; ++rank) {
        float best = -INFINITY;
        uint best_index = 0xffffffffu;
        for (uint tile = 0; tile < 8; ++tile) {
            const float score = scores[tile];
            if (score > best || (score == best && score > -INFINITY && local_indices[tile] < best_index)) {
                best = score;
                best_index = local_indices[tile];
            }
        }
        const float row_best = simd_max(best);
        const uint picked = simd_min(best == row_best ? best_index : 0xffffffffu);
        const uint selected_index = picked < p.experts ? picked : 0u;
        const float logit = logits[start + selected_index];
        selected[rank] = p.normalize_sigmoids ? precise::divide(1.0f, 1.0f + precise::exp(-logit)) : antfly_routed_log_sigmoid(logit);
        if (lane == 0) indices[ulong(row) * p.count + rank] = selected_index;
        for (uint tile = 0; tile < 8; ++tile) {
            if (local_indices[tile] == picked) scores[tile] = -INFINITY;
        }
    }
    if (p.normalize_sigmoids) {
        // The gathered scores form a contiguous eight-element row. Match the
        // reference's adjacent-pair sum, division, and final scaling.
        float sum = lane < p.count ? selected[lane] : 0.0f;
        if (grid == 1u) {
            sum = 0.0f;
            for (uint route = 0; route < p.count; ++route) sum += selected[route];
        } else {
            for (uint stride = 1; stride < 8u; stride *= 2u)
                sum += simd_shuffle_down(sum, stride);
        }
        const float denominator = simd_broadcast(sum, 0) + 1e-20f;
        if (lane < p.count)
            weights[ulong(row) * p.count + lane] = precise::divide(selected[lane], denominator) * p.scale;
        return;
    }
    const float value = lane < p.count ? selected[lane] : -INFINITY;
    const float maximum = simd_max(value);
    const float probability = (lane < p.count && maximum > -INFINITY) ? exp(value - maximum) : 0.0f;
    const float sum = simd_sum(probability);
    if (lane < p.count) weights[ulong(row) * p.count + lane] = sum > 0.0f
        ? probability * (p.scale / sum)
        : p.scale / float(p.count);
}

// native-program:entry antfly_routed_capped_gate_bf16
struct RoutedGateParams {
    uint width;
    uint rows;
    float gate_cap;
    float up_cap;
    uint weight_after_projection;
};

kernel void antfly_routed_capped_gate_bf16(
    device const bfloat *pairs [[buffer(0)]],
    device const float *route_weights [[buffer(1)]],
    device bfloat *output [[buffer(2)]],
    constant RoutedGateParams &p [[buffer(3)]],
    uint2 index [[thread_position_in_grid]]
) {
    if (index.x >= p.width || index.y >= p.rows) return;
    const ulong offset = ulong(index.y) * p.width + index.x;
    const float gate = float(pairs[offset * 2]);
    const float up = float(pairs[offset * 2 + 1]);
    const float capped_gate = p.gate_cap * precise::tanh(gate / p.gate_cap);
    const float capped_up = p.up_cap * precise::tanh(up / p.up_cap);
    const float sigmoid = 1.0f / (1.0f + precise::exp(-gate));
    output[offset] = bfloat((capped_gate * sigmoid) * capped_up * (p.weight_after_projection ? 1.0f : route_weights[index.y]));
}

// native-program:entry antfly_routed_reduce_bf16
struct RoutedReduceParams {
    uint width;
    uint rows;
    uint count;
    uint weight_after_projection;
};

kernel void antfly_routed_reduce_bf16(
    device const bfloat *input [[buffer(0)]],
    device bfloat *output [[buffer(1)]],
    device const float *weights [[buffer(2)]],
    constant RoutedReduceParams &p [[buffer(3)]],
    uint2 index [[thread_position_in_grid]]
) {
    if (index.x >= p.width || index.y >= p.rows) return;
    const ulong offset = ulong(index.y) * p.count * p.width + index.x;
    float sum = 0.0f;
    if (p.weight_after_projection) {
        #pragma clang fp contract(off)
        #pragma clang fp reassociate(off)
        for (uint route = 0; route < p.count; ++route)
            sum += float(input[offset + ulong(route) * p.width]) * weights[index.y * p.count + route];
    } else {
        for (uint route = 0; route < p.count; ++route)
            sum += float(input[offset + ulong(route) * p.width]);
    }
    output[ulong(index.y) * p.width + index.x] = bfloat(sum);
}

struct RoutedGroupParams {
    uint rows;
    uint experts;
    uint short_dot_rows;
};

template<uint group_rows>
inline void antfly_write_routed_group(device uint *groups, thread const uint *routes, uint count) {
    if (count >= 4u || (group_rows == 16u && count >= 2u)) {
        device uint *leader = groups + ulong(routes[0]) * (group_rows + 1u);
        leader[0] = count;
        for (uint i = 0u; i < count; ++i) leader[i + 1u] = routes[i];
        for (uint i = 1u; i < count; ++i) groups[ulong(routes[i]) * (group_rows + 1u)] = 0u;
    } else {
        for (uint i = 0u; i < count; ++i) groups[ulong(routes[i]) * (group_rows + 1u)] = 1u;
    }
}

template<uint group_rows>
inline uint2 antfly_build_routed_groups(device const uint *expert_ids, device uint *groups,
                                      constant RoutedGroupParams &p, uint expert) {
    if (expert > p.experts) return uint2(0, p.rows);
    uint pending[group_rows];
    uint total = 0, first = p.rows;
    bool tiled = false;
    uint count = 0;
    for (uint route = 0u; route < p.rows; ++route) {
        const uint id = expert_ids[route];
        if (id != expert && !(expert == p.experts && id > p.experts)) continue;
        first = min(first, route);
        ++total;
        pending[count++] = route;
        if (count == group_rows) {
            antfly_write_routed_group<group_rows>(groups, pending, count);
            tiled = true;
            count = 0;
        }
    }
    antfly_write_routed_group<group_rows>(groups, pending, count);
    // A tail of a full expert tile retains the full matrix reduction.
    if (group_rows == 16u && count > 0u && count < 16u)
        groups[ulong(pending[0]) * 17u + 16u] = uint(tiled);
    return uint2(total, first);
}

// native-program:entry antfly_routed_build_groups
kernel void antfly_routed_build_groups(
    device const uint *expert_ids [[buffer(0)]], device uint *groups [[buffer(1)]],
    constant RoutedGroupParams &p [[buffer(2)]], uint expert [[thread_position_in_grid]]
) {
    antfly_build_routed_groups<8u>(expert_ids, groups, p, expert);
}

template<bool full_group, bool nvfp4_repeat8 = false>
inline void antfly_routed_group_dot(
    device const bfloat *input, device const uchar *weight, device const uchar *weight_scales,
    device bfloat *output, device const uint *entry, constant RoutedBlockScaledParams &p,
    uint count, uint column, uint lane, bool fp4, float outer
) {
    uint rows[8];
    float accum[8] = {0.0f};
    ulong offsets[8];
    const uint input_repeat = nvfp4_repeat8 ? 8u : p.input_repeat;
    #pragma unroll
    for (uint i = 0u; i < 8u; ++i) {
        rows[i] = (full_group || i < count) ? entry[1u + i] : 0u;
        offsets[i] = ulong(rows[i] / input_repeat) * p.input_width;
    }
    uint k = lane;
    if (full_group && fp4 && (nvfp4_repeat8 || input_repeat == 1u)) {
        // Amortize loop overhead for independently routed rows. Each
        // accumulator still consumes its two weight steps in order.
        const uint full_width = p.input_width & ~63u;
        for (; k < full_width; k += 64u) {
            #pragma unroll
            for (uint step = 0u; step < 2u; ++step) {
                const uint index = k + step * 32u;
                const float w = float(antfly_routed_weight(weight, weight_scales, index, antfly_routed_format(p), outer));
                #pragma unroll
                for (uint i = 0u; i < 8u; ++i)
                    accum[i] = fma(float(input[offsets[i] + index]), w, accum[i]);
            }
        }
    }
    for (; k < p.input_width; k += 32u) {
        const float w = float(antfly_routed_weight(weight, weight_scales, k, antfly_routed_format(p), outer));
        // Keep the per-lane accumulation and reduction order of the one-row
        // kernel. Only the decoded weight is shared across grouped rows.
        #pragma unroll
        for (uint i = 0u; i < 8u; ++i)
            if ((full_group || i < count)) accum[i] = fma(float(input[offsets[i] + k]), w, accum[i]);
    }
    #pragma unroll
    for (uint i = 0u; i < 8u; ++i) {
        if ((full_group || i < count)) {
            const float dot = simd_sum(accum[i]);
            if (lane == 0u) output[ulong(rows[i]) * p.output_width + column] = bfloat(dot);
        }
    }
}

template<bool specialize, bool nvfp4_repeat8 = false>
inline void antfly_routed_group_projection(
    device const bfloat *input,
    device const uchar *values,
    device const uchar *scales,
    device const uint *expert_ids,
    device const float *outer_amax,
    device const float *outer_denominator,
    device bfloat *output,
    device const uint *groups,
    constant RoutedBlockScaledParams &p,
    uint2 group,
    uint warp,
    uint lane
) {
    const uint column = group.x * 4u + warp;
    const uint route = group.y;
    if (column >= p.output_width) return;
    const device uint *entry = groups + ulong(route) * 9u;
    const uint count = entry[0];
    if (count == 0u) return;
    const uint expert = expert_ids[route];
    if (expert >= p.expert_count) {
        if (lane == 0u) {
            for (uint i = 0u; i < count; ++i) {
                const uint destination = count == 1u ? route : entry[1u + i];
                output[ulong(destination) * p.output_width + column] = bfloat(0.0f);
            }
        }
        return;
    }

    const bool fp4 = nvfp4_repeat8 || antfly_routed_format(p) == 0u;
    const uint packed_width = fp4 ? p.input_width / 2u : p.input_width;
    const uint blocks = p.input_width / (fp4 ? 16u : 32u);
    const ulong weight_row = ulong(expert) * p.output_width + column;
    const device uchar *weight = values + weight_row * packed_width;
    const device uchar *weight_scales = scales + weight_row * blocks * (antfly_routed_format(p) == 2u ? 2u : 1u);
    const float outer = fp4 ? outer_amax[expert] / outer_denominator[0] : 1.0f;
    if (count == 1u) {
        const device bfloat *activation = input + ulong(route / (nvfp4_repeat8 ? 8u : p.input_repeat)) * p.input_width;
        float accumulator = 0.0f;
        for (uint k = lane; k < p.input_width; k += 32u) {
            const float w = float(antfly_routed_weight(weight, weight_scales, k, antfly_routed_format(p), outer));
            accumulator = fma(float(activation[k]), w, accumulator);
        }
        const float dot = simd_sum(accumulator);
        if (lane == 0u) output[ulong(route) * p.output_width + column] = bfloat(dot);
        return;
    }

    if (specialize && count == 8u) {
        antfly_routed_group_dot<true, nvfp4_repeat8>(input, weight, weight_scales, output, entry, p, count, column, lane, fp4, outer);
    } else {
        antfly_routed_group_dot<false, nvfp4_repeat8>(input, weight, weight_scales, output, entry, p, count, column, lane, fp4, outer);
    }
}

// native-program:entry antfly_routed_block_scaled_bf16_grouped
kernel void antfly_routed_block_scaled_bf16_grouped(
    device const bfloat *input [[buffer(0)]],
    device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]],
    device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]],
    device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]],
    device const uint *groups [[buffer(7)]],
    constant RoutedBlockScaledParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint warp [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_routed_group_projection<false>(input, values, scales, expert_ids, outer_amax,
        outer_denominator, output, groups, p, group, warp, lane);
}

// native-program:entry antfly_routed_block_scaled_bf16_grouped_wide
kernel void antfly_routed_block_scaled_bf16_grouped_wide(
    device const bfloat *input [[buffer(0)]],
    device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]],
    device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]],
    device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]],
    device const uint *groups [[buffer(7)]],
    constant RoutedBlockScaledParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint warp [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_routed_group_projection<true>(input, values, scales, expert_ids, outer_amax,
        outer_denominator, output, groups, p, group, warp, lane);
}

// native-program:entry antfly_routed_block_scaled_bf16_nvfp4_repeat8
kernel void antfly_routed_block_scaled_bf16_nvfp4_repeat8(
    device const bfloat *input [[buffer(0)]],
    device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]],
    device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]],
    device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]],
    device const uint *groups [[buffer(7)]],
    constant RoutedBlockScaledParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint warp [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_routed_group_projection<true, true>(input, values, scales, expert_ids, outer_amax,
        outer_denominator, output, groups, p, group, warp, lane);
}

// native-program:entry antfly_routed_build_groups16
kernel void antfly_routed_build_groups16(
    device const uint *expert_ids [[buffer(0)]], device uint *groups [[buffer(1)]],
    constant RoutedGroupParams &p [[buffer(2)]], uint expert [[thread_position_in_grid]]
) {
    const uint2 entry = antfly_build_routed_groups<16u>(expert_ids, groups, p, expert);
    if (!p.short_dot_rows) return;
    // The reference contracts batches of eight experts padded to the longest
    // member. Stable occupancy order breaks ties by first routed position.
    threadgroup uint2 occupancy[256];
    occupancy[expert] = entry;
    if (expert == 0u && p.experts == 256u)
        antfly_build_routed_groups<16u>(expert_ids, groups, p, 256u);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    if (expert >= p.experts || !entry.x || entry.x > p.short_dot_rows) return;
    uint rank = 0, narrow = 0, live = 0;
    for (uint e = 0; e < p.experts; ++e) {
        const uint2 other = occupancy[e];
        if (!other.x) continue;
        ++live;
        narrow += uint(other.x <= p.short_dot_rows);
        rank += uint(other.x < entry.x || (other.x == entry.x && other.y < entry.y));
    }
    groups[ulong(entry.y) * 17u + 16u] = uint(min((rank / 8u + 1u) * 8u, live) > narrow);
}

template<bool scaled_half = false>
inline bfloat4 antfly_routed_nvfp4_quartet(uint packet, float scale, float outer) {
    const ushort4 bits = (ushort4(ushort(packet)) >> ushort4(0,4,8,12)) & 15u;
    if (scaled_half) {
        // E2M1 magnitudes shifted into half encode the value divided by 2^14.
        const ushort4 h = ((bits & 7u) << 9u) | ((bits & 8u) << 12u);
        return bfloat4((float4(as_type<half4>(h)) * (scale * 16384.0f)) * outer);
    }
    const ushort4 magnitude = bits & 7u;
    // E2M1 codes 2 through 7 map to half bits 0x3c00 through 0x4600 in steps of 0x200.
    const ushort4 regular = (magnitude + 28u) << 9u;
    const ushort4 nonzero = select(ushort4(0x3800u), regular, magnitude > 1u);
    const ushort4 half_bits = select(ushort4(0u), nonzero, magnitude != 0u) | ((bits & 8u) << 12u);
    return bfloat4((float4(as_type<half4>(half_bits)) * scale) * outer);
}

template<bool vector_nvfp4, uint tile_rows = 16u, bool vector_q8 = false>
inline void antfly_routed_matrix_projection(
    device const bfloat *input, device const uchar *values, device const uchar *scales,
    device const uint *expert_ids, device const float *outer_amax, device const float *outer_denominator,
    device bfloat *output, device const uint *groups, constant RoutedBlockScaledParams &p,
    uint2 group, uint tid, uint warp, threadgroup bfloat *activations,
    threadgroup bfloat *weight_tile, threadgroup float *results
) {
    constexpr uint ROUTES = tile_rows;
    const uint route = group.y;
    const device uint *entry = groups + ulong(route) * 17u;
    const uint count = entry[0];
    if (count == 0u) return;
    const uint expert = expert_ids[route];
    const uint column = group.x * 32u;
    if (expert >= p.expert_count) {
        for (uint at = tid; at < count * 32u; at += 128u) {
            const uint destination = count == 1u ? route : entry[1u + at / 32u];
            output[ulong(destination) * p.output_width + column + at % 32u] = bfloat(0.0f);
        }
        return;
    }
    const bool fp4 = vector_nvfp4 || (!vector_q8 && antfly_routed_format(p) == 0u);
    const uint packed_width = fp4 ? p.input_width / 2u : p.input_width;
    const uint blocks = p.input_width / (fp4 ? 16u : 32u);
    const float outer = fp4 ? outer_amax[expert] / outer_denominator[0] : 1.0f;
    // For narrow expert batches each lane contracts four adjacent BF16
    // values, then merges its FP32 sum with adjacent lanes in a binary tree.
    // Decode each quartet once per output column across the routed rows.
    if (!vector_q8 && p.format != 2u && p.short_dot_rows && count <= min(p.short_dot_rows, 15u) && !entry[16]) {
        #pragma clang fp contract(off)
        #pragma clang fp reassociate(off)
        const uint lane = tid % 32u;
        ulong source_row[15];
        for (uint r = 0; r < count; ++r) {
            const uint dest = count == 1u ? route : entry[1u + r];
            source_row[r] = ulong(dest / p.input_repeat) * p.input_width;
        }
        for (uint c = warp; c < 32u; c += 4u) {
            const ulong wr = ulong(expert) * p.output_width + column + c;
            const device uchar *packed = values + wr * packed_width;
            const device uchar *scale = scales + wr * blocks;
            float sums[15] = {};
            for (uint k = lane * 4u; k < p.input_width; k += 128u) {
                float4 w;
                if (vector_nvfp4) {
                    const uint packet = reinterpret_cast<const device ushort *>(packed)[k / 4u];
                    w = float4(antfly_routed_nvfp4_quartet(packet, antfly_routed_decode_e4m3(scale[k / 16u]), outer));
                } else {
                    for (uint j = 0; j < 4; ++j)
                        w[j] = float(antfly_routed_weight(packed, scale, k + j, antfly_routed_format(p), outer));
                }
                for (uint r = 0; r < count; ++r) {
                    const device bfloat *x = input + source_row[r] + k;
                    const float4 a = float4(x[0], x[1], x[2], x[3]);
                    float4 terms = a * w;
                    sums[r] += ((terms.x + terms.y) + terms.z) + terms.w;
                }
            }
            for (uint r = 0; r < count; ++r) {
                float value = sums[r];
                for (uint offset = 1u; offset < 32u; offset *= 2u)
                    value += simd_shuffle_down(value, offset);
                const uint dest = count == 1u ? route : entry[1u + r];
                if (!lane) output[ulong(dest) * p.output_width + column + c] = bfloat(value);
            }
        }
        return;
    }
    simdgroup_float8x8 accumulator[ROUTES / 8];
    #pragma unroll
    for (uint mr = 0u; mr < ROUTES / 8u; ++mr)
        accumulator[mr] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    ulong input_offset[ROUTES / 2];
    // A vector projection has 64 aligned activations per routed row.
    // Cooperating lanes copy four consecutive values at a time.
    constexpr uint chunk = vector_nvfp4 || vector_q8 ? 4u : 1u;
    #pragma unroll
    for (uint i = tid * chunk, n = 0u; i < ROUTES * 64u; i += 128u * chunk, ++n) {
        const uint r = i / 64u;
        const uint dest = count == 1u || r >= count ? route : entry[1u + r];
        input_offset[n] = ulong(dest / p.input_repeat) * p.input_width + i % 64u;
    }
    for (uint start = 0; start < p.input_width; start += 64u) {
        #pragma unroll
        for (uint i = tid * chunk, n = 0u; i < ROUTES * 64u; i += 128u * chunk, ++n) {
            if (chunk == 4u) {
                reinterpret_cast<threadgroup bfloat4 *>(activations)[i / 4u] = i / 64u < count ?
                    *reinterpret_cast<const device bfloat4 *>(input + input_offset[n] + start) : bfloat4(0);
            } else activations[i] = i / 64u < count ? input[input_offset[n] + start] : bfloat(0);
        }
        if (vector_nvfp4) {
            // A lane decodes one 16-value block and reuses the scale for each quartet.
            const uint at = tid * 16u;
            const ulong wr = ulong(expert) * p.output_width + column + at / 64u;
            const uint index = start + at % 64u;
            const float scale = antfly_routed_decode_e4m3(scales[wr * blocks + index / 16u]);
            const device ushort *packets = reinterpret_cast<const device ushort *>(values + wr * packed_width + index / 2u);
            #pragma unroll
            for (uint quartet = 0u; quartet < 4u; ++quartet) {
                reinterpret_cast<threadgroup bfloat4 *>(weight_tile + at)[quartet] =
                    antfly_routed_nvfp4_quartet(packets[quartet], scale, outer);
            }
        } else if (vector_q8) {
            const uint at = tid * 16u;
            const ulong wr = ulong(expert) * p.output_width + column + at / 64u;
            const uint index = start + at % 64u;
            const device uchar *scale_bytes = scales + (wr * blocks + index / 32u) * 2u;
            const ushort bits = ushort(scale_bytes[0]) | (ushort(scale_bytes[1]) << 8u);
            const float scale = float(as_type<half>(bits));
            const device char4 *packets = reinterpret_cast<const device char4 *>(values + wr * packed_width + index);
            #pragma unroll
            for (uint quartet = 0u; quartet < 4u; ++quartet)
                reinterpret_cast<threadgroup bfloat4 *>(weight_tile + at)[quartet] = bfloat4(float4(packets[quartet]) * scale);
        } else {
            #pragma unroll
            for (uint i = tid; i < 32u * 64u; i += 128u) {
                const ulong wr = ulong(expert) * p.output_width + column + i / 64u;
                weight_tile[i] = antfly_routed_weight(values + wr * packed_width, scales + wr * blocks * (antfly_routed_format(p) == 2u ? 2u : 1u), start + i % 64u, antfly_routed_format(p), outer);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        #pragma unroll
        for (uint k = 0; k < 64u; k += 8u) {
            simdgroup_matrix<bfloat, 8, 8> right;
            simdgroup_load(right, weight_tile + warp * 8u * 64u + k, 64, ulong2(0), true);
            #pragma unroll
            for (uint mr = 0u; mr < ROUTES / 8u; ++mr) {
                simdgroup_matrix<bfloat, 8, 8> left;
                simdgroup_load(left, activations + mr * 8u * 64u + k, 64);
                simdgroup_multiply_accumulate(accumulator[mr], left, right, accumulator[mr]);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    #pragma unroll
    for (uint mr = 0u; mr < ROUTES / 8u; ++mr)
        simdgroup_store(accumulator[mr], results + mr * 8u * 32u + warp * 8u, 32);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint at = tid; at < count * 32u; at += 128u) {
        const uint destination = count == 1u ? route : entry[1u + at / 32u];
        output[ulong(destination) * p.output_width + column + at % 32u] = bfloat(results[at]);
    }
}

// native-program:entry antfly_routed_block_scaled_bf16_mma16
kernel void antfly_routed_block_scaled_bf16_mma16(
    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    constant RoutedBlockScaledParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    uint warp [[simdgroup_index_in_threadgroup]]
) {
    threadgroup bfloat activations[16 * 64];
    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    threadgroup float results[16 * 32];
    antfly_routed_matrix_projection<false>(input, values, scales, expert_ids, outer_amax, outer_denominator,
        output, groups, p, group, tid, warp, activations, weight_tile, results);
}

// native-program:entry antfly_routed_block_scaled_bf16_mma16_nvfp4_vector
kernel void antfly_routed_block_scaled_bf16_mma16_nvfp4_vector(
    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    constant RoutedBlockScaledParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    uint warp [[simdgroup_index_in_threadgroup]]
) {
    alignas(8) threadgroup bfloat activations[16 * 64];
    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    threadgroup float results[16 * 32];
    const uint count = groups[ulong(group.y) * 17u];
    if (count <= 8u) {
        antfly_routed_matrix_projection<true, 8u>(input, values, scales, expert_ids, outer_amax, outer_denominator,
            output, groups, p, group, tid, warp, activations, weight_tile, results);
    } else {
        antfly_routed_matrix_projection<true>(input, values, scales, expert_ids, outer_amax, outer_denominator,
            output, groups, p, group, tid, warp, activations, weight_tile, results);
    }
}

// native-program:entry antfly_routed_block_scaled_bf16_nvfp4_vector16
kernel void antfly_routed_block_scaled_bf16_nvfp4_vector16(
    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]], constant RoutedBlockScaledParams &p [[buffer(7)]],
    uint2 group [[threadgroup_position_in_grid]], uint warp [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    const uint col = group.x * 8u + warp * 2u;
    const uint row = group.y;
    const uint expert = expert_ids[row];
    if (col >= p.output_width) return;
    const ulong output_index = ulong(row) * p.output_width + col;
    const bool second = col + 1u < p.output_width;
    if (expert >= p.expert_count) {
        if (lane == 0u) {
            output[output_index] = bfloat(0.0f);
            if (second) output[output_index + 1u] = bfloat(0.0f);
        }
        return;
    }
    const ulong w_row = ulong(expert) * p.output_width + col;
    const device ushort *weight = reinterpret_cast<const device ushort *>(values + w_row * (p.input_width / 2u));
    const device uchar *weight_scales = scales + w_row * (p.input_width / 16u);
    const device bfloat4 *activation = reinterpret_cast<const device bfloat4 *>(input + ulong(row / p.input_repeat) * p.input_width);
    const float outer = outer_amax[expert] / outer_denominator[0];
    constexpr uint lane_width = 16u;
    const device ushort *weight2 = weight + (second ? p.input_width / 4u : 0u);
    const device uchar *scale2 = weight_scales + (second ? p.input_width / 16u : 0u);
    float4 acc = 0.0f, acc2 = 0.0f;
    for (uint start = lane * lane_width; start < p.input_width; start += 32u * lane_width) {
        const float scale = antfly_routed_decode_e4m3_half(weight_scales[start / 16u]);
        const float second_scale = antfly_routed_decode_e4m3_half(scale2[start / 16u]);
        const ushort4 packets = *reinterpret_cast<const device packed_ushort4 *>(weight + start / 4u);
        const ushort4 packets2 = *reinterpret_cast<const device packed_ushort4 *>(weight2 + start / 4u);
        #pragma unroll
        for (uint quartet = 0u; quartet < lane_width / 4u; ++quartet) {
            const uint index = start / 4u + quartet;
            const bfloat4 decoded = antfly_routed_nvfp4_quartet<true>(packets[quartet], scale, outer);
            const float4 x = float4(activation[index]);
            acc = fma(x, float4(decoded), acc);
            acc2 = fma(x, float4(antfly_routed_nvfp4_quartet<true>(packets2[quartet], second_scale, outer)), acc2);
        }
    }
    const float dot = simd_sum((acc.x + acc.y) + (acc.z + acc.w));
    const float dot2 = simd_sum((acc2.x + acc2.y) + (acc2.z + acc2.w));
    if (lane == 0u) {
        output[output_index] = bfloat(dot);
        if (second) output[output_index + 1u] = bfloat(dot2);
    }
}

// native-program:entry antfly_routed_block_scaled_bf16_mma16_q8_vector
kernel void antfly_routed_block_scaled_bf16_mma16_q8_vector(
    device const bfloat *input [[buffer(0)]], device const uchar *values [[buffer(1)]],
    device const uchar *scales [[buffer(2)]], device const uint *expert_ids [[buffer(3)]],
    device const float *outer_amax [[buffer(4)]], device const float *outer_denominator [[buffer(5)]],
    device bfloat *output [[buffer(6)]], device const uint *groups [[buffer(7)]],
    constant RoutedBlockScaledParams &p [[buffer(8)]],
    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    uint warp [[simdgroup_index_in_threadgroup]]
) {
    alignas(8) threadgroup bfloat activations[16 * 64];
    alignas(8) threadgroup bfloat weight_tile[32 * 64];
    threadgroup float results[16 * 32];
    antfly_routed_matrix_projection<false, 16u, true>(input, values, scales, expert_ids, outer_amax, outer_denominator,
        output, groups, p, group, tid, warp, activations, weight_tile, results);
}
