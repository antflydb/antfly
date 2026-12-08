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

#pragma once

// Paged F16 K/V with shared loads and independent ordered FP32 attention heads.
#define ANTFLY_MSL_PAGED_GQA2_TREE \
    "    for (uint stride = width >> 1u; stride > 0u; stride >>= 1u) {\n" \
    "        if (tid < stride) {\n" \
    "            partial_a[tid] += partial_a[tid + stride];\n" \
    "            partial_b[tid] += partial_b[tid + stride];\n" \
    "        }\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    }\n" \
    "    const float inv_a = partial_a[0] > 0.0f ? 1.0f / partial_a[0] : 0.0f;\n" \
    "    const float inv_b = partial_b[0] > 0.0f ? 1.0f / partial_b[0] : 0.0f;\n"

#define ANTFLY_MSL_PAGED_GQA2_SHUFFLE \
    "    for (uint stride = width >> 1u; stride >= lanes; stride >>= 1u) {\n" \
    "        if (tid < stride) {\n" \
    "            partial_a[tid] += partial_a[tid + stride];\n" \
    "            partial_b[tid] += partial_b[tid + stride];\n" \
    "        }\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    }\n" \
    "    if (subgroup == 0u) {\n" \
    "        float a = partial_a[lane], b = partial_b[lane];\n" \
    "        for (ushort stride = 16u; stride != 0u; stride >>= 1u) {\n" \
    "            a += simd_shuffle_down(a, stride);\n" \
    "            b += simd_shuffle_down(b, stride);\n" \
    "        }\n" \
    "        if (lane == 0u) { partial_a[0] = a; partial_b[0] = b; }\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    const float inv_a = partial_a[0] > 0.0f ? 1.0f / partial_a[0] : 0.0f;\n" \
    "    const float inv_b = partial_b[0] > 0.0f ? 1.0f / partial_b[0] : 0.0f;\n"

#define ANTFLY_MSL_PAGED_GQA2_VALUE1 \
    "    for (uint key = begin - aligned; key < span; ++key) {\n" \
    "        const float value = float(v[physical[key] * p.v_row_stride]);\n" \
    "        const float wa = weights_a[key], wb = weights_b[key];\n" \
    "        a += wa * select(value, 0.0f, wa == 0.0f);\n" \
    "        b += wb * select(value, 0.0f, wb == 0.0f);\n" \
    "    }\n"

#define ANTFLY_MSL_PAGED_GQA2_VALUE4 \
    "    uint key = begin - aligned;\n" \
    "    for (; key + 4u <= span; key += 4u) {\n" \
    "        float values[4];\n" \
    "        for (uint j = 0; j < 4u; ++j) values[j] = float(v[physical[key + j] * p.v_row_stride]);\n" \
    "        for (uint j = 0; j < 4u; ++j) {\n" \
    "            const float wa = weights_a[key + j], wb = weights_b[key + j];\n" \
    "            a += wa * select(values[j], 0.0f, wa == 0.0f);\n" \
    "            b += wb * select(values[j], 0.0f, wb == 0.0f);\n" \
    "        }\n" \
    "    }\n" \
    "    for (; key < span; ++key) {\n" \
    "        const float value = float(v[physical[key] * p.v_row_stride]);\n" \
    "        const float wa = weights_a[key], wb = weights_b[key];\n" \
    "        a += wa * select(value, 0.0f, wa == 0.0f);\n" \
    "        b += wb * select(value, 0.0f, wb == 0.0f);\n" \
    "    }\n"

#define ANTFLY_MSL_PAGED_GQA2_ORDERED(NAME, SUM_PHASE, VALUE_PHASE) \
    "kernel void " NAME "(\n" \
    "    device const float *query [[buffer(0)]],\n" \
    "    device const uchar *encoded_key [[buffer(1)]],\n" \
    "    device const uchar *value_bytes [[buffer(2)]],\n" \
    "    device const uint *page_table [[buffer(3)]],\n" \
    "    device float *output [[buffer(5)]],\n" \
    "    constant antfly_paged_attention_1x_params &p [[buffer(6)]],\n" \
    "    threadgroup float *workspace [[threadgroup(0)]],\n" \
    "    uint tid [[thread_index_in_threadgroup]],\n" \
    "    ushort lane [[thread_index_in_simdgroup]],\n" \
    "    ushort subgroup [[simdgroup_index_in_threadgroup]],\n" \
    "    uint2 group [[threadgroup_position_in_grid]]\n" \
    ") {\n" \
    "    constexpr uint width = 256u;\n" \
    "    constexpr uint lanes = 32u;\n" \
    "    constexpr uint groups = width / lanes;\n" \
    "    constexpr float invalid = -3.402823466e+38f;\n" \
    "    if (group.x >= p.q_len || group.y >= p.num_kv_heads || p.num_heads != 2u * p.num_kv_heads ||\n" \
    "        p.head_dim != width || p.format != 3u || p.page_size == 0u || p.sliding_window == 0u) return;\n" \
    "\n" \
    "    const uint query_position = p.query_position_offset + group.x;\n" \
    "    const uint delta = query_position - p.kv_position_offset;\n" \
    "    const uint end = query_position < p.kv_position_offset ? 0u : uint(min(ulong(p.kv_tokens), ulong(delta) + 1ul));\n" \
    "    const uint begin = delta < p.sliding_window ? 0u : min(end, delta - p.sliding_window + 1u);\n" \
    "    const uint aligned = (begin / width) * width;\n" \
    "    const uint span = end - aligned;\n" \
    "    threadgroup float *weights_a = workspace;\n" \
    "    threadgroup float *weights_b = weights_a + span;\n" \
    "    threadgroup uint *physical = reinterpret_cast<threadgroup uint *>(weights_b + span);\n" \
    "    threadgroup float *partial_a = reinterpret_cast<threadgroup float *>(physical + span);\n" \
    "    threadgroup float *partial_b = partial_a + width;\n" \
    "    const uint q_base = (group.x * p.num_heads + 2u * group.y) * width;\n" \
    "    const uint kv_head = group.y * width;\n" \
    "    const float scale = rsqrt(float(width));\n" \
    "\n" \
    "    // The two query heads share each half K load. Each dot keeps its own\n" \
    "    // lane-local accumulation and the scalar kernel's SIMD sum.\n" \
    "    float qa[8], qb[8];\n" \
    "    for (uint part = 0; part < 8u; ++part) {\n" \
    "        const uint d = uint(lane) + part * lanes;\n" \
    "        qa[part] = query[q_base + d];\n" \
    "        qb[part] = query[q_base + width + d];\n" \
    "    }\n" \
    "    for (uint base = aligned; base < end; base += groups) {\n" \
    "        const uint key = base + uint(subgroup);\n" \
    "        const bool visible = key >= begin && key < end;\n" \
    "        const uint token = visible ? antfly_paged_attention_1x_page_token(page_table, p, key) : 0xffffffffu;\n" \
    "        float score_a = 0.0f, score_b = 0.0f;\n" \
    "        if (token != 0xffffffffu) {\n" \
    "            const device half *k = reinterpret_cast<const device half *>(encoded_key + token * p.key_row_bytes) + kv_head;\n" \
    "            for (uint part = 0; part < 8u; ++part) {\n" \
    "                const float kd = float(k[uint(lane) + part * lanes]);\n" \
    "                score_a += qa[part] * kd;\n" \
    "                score_b += qb[part] * kd;\n" \
    "            }\n" \
    "        }\n" \
    "        const float a = token != 0xffffffffu ? simd_sum(score_a) * scale : invalid;\n" \
    "        const float b = token != 0xffffffffu ? simd_sum(score_b) * scale : invalid;\n" \
    "        if (lane == 0u && key < end) {\n" \
    "            const uint offset = key - aligned;\n" \
    "            weights_a[offset] = isfinite(a) ? a : invalid;\n" \
    "            weights_b[offset] = isfinite(b) ? b : invalid;\n" \
    "            physical[offset] = token == 0xffffffffu ? 0u : token;\n" \
    "        }\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "\n" \
    "    float max_a = invalid, max_b = invalid;\n" \
    "    for (uint key = tid; key < span; key += width) {\n" \
    "        max_a = max(max_a, weights_a[key]);\n" \
    "        max_b = max(max_b, weights_b[key]);\n" \
    "    }\n" \
    "    max_a = simd_max(max_a);\n" \
    "    max_b = simd_max(max_b);\n" \
    "    if (lane == 0u) {\n" \
    "        partial_a[subgroup] = max_a;\n" \
    "        partial_b[subgroup] = max_b;\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    const float best_a = simd_max(uint(lane) < groups ? partial_a[lane] : invalid);\n" \
    "    const float best_b = simd_max(uint(lane) < groups ? partial_b[lane] : invalid);\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "\n" \
    "    float sum_a = 0.0f, sum_b = 0.0f;\n" \
    "    for (uint key = tid; key < span; key += width) {\n" \
    "        const float sa = weights_a[key], sb = weights_b[key];\n" \
    "        const float a = best_a > -3.0e+38f && sa > -3.0e+38f ? exp(sa - best_a) : 0.0f;\n" \
    "        const float b = best_b > -3.0e+38f && sb > -3.0e+38f ? exp(sb - best_b) : 0.0f;\n" \
    "        const float wa = isfinite(a) ? a : 0.0f;\n" \
    "        const float wb = isfinite(b) ? b : 0.0f;\n" \
    "        weights_a[key] = wa;\n" \
    "        weights_b[key] = wb;\n" \
    "        sum_a += wa;\n" \
    "        sum_b += wb;\n" \
    "    }\n" \
    "    partial_a[tid] = sum_a;\n" \
    "    partial_b[tid] = sum_b;\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    SUM_PHASE \
    "    for (uint key = tid; key < span; key += width) {\n" \
    "        weights_a[key] *= inv_a;\n" \
    "        weights_b[key] *= inv_b;\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "\n" \
    "    // Preserve the fully normalized F32 probability and chronological\n" \
    "    // accumulation of each head, reusing the same V load in both products.\n" \
    "    const device half *v = reinterpret_cast<const device half *>(value_bytes) + kv_head + tid;\n" \
    "    float a = 0.0f, b = 0.0f;\n" \
    VALUE_PHASE \
    "    output[q_base + tid] = a;\n" \
    "    output[q_base + width + tid] = b;\n" \
    "}\n"

#define ANTFLY_METAL_PAGED_GQA2_ORDERED_SOURCE \
    ANTFLY_MSL_PAGED_GQA2_ORDERED("paged_attention_f16_gqa2_fp32_ordered", \
        ANTFLY_MSL_PAGED_GQA2_TREE, ANTFLY_MSL_PAGED_GQA2_VALUE1)

#define ANTFLY_METAL_PAGED_GQA2_VALUE4_SHUFFLE_SOURCE \
    ANTFLY_MSL_PAGED_GQA2_ORDERED("paged_attention_f16_gqa2_fp32_ordered_value4", \
        ANTFLY_MSL_PAGED_GQA2_SHUFFLE, ANTFLY_MSL_PAGED_GQA2_VALUE4)

#define ANTFLY_METAL_PAGED_GQA2_ADJACENT_ROWS_SOURCE \
    "// Two neighboring query rows share input K and V loads. Float4 components\n" \
    "// represent independent attention streams, one for each (row, head) pair.\n" \
    "kernel void paged_attention_f16_gqa2_fp32_ordered_adjacent_rows(\n" \
    "    device const float *query [[buffer(0)]],\n" \
    "    device const uchar *encoded_key [[buffer(1)]],\n" \
    "    device const uchar *value_bytes [[buffer(2)]],\n" \
    "    device const uint *page_table [[buffer(3)]],\n" \
    "    device float *output [[buffer(5)]],\n" \
    "    constant antfly_paged_attention_1x_params &p [[buffer(6)]],\n" \
    "    threadgroup float4 *workspace [[threadgroup(0)]],\n" \
    "    uint tid [[thread_index_in_threadgroup]],\n" \
    "    ushort lane [[thread_index_in_simdgroup]],\n" \
    "    ushort subgroup [[simdgroup_index_in_threadgroup]],\n" \
    "    uint2 group [[threadgroup_position_in_grid]]) {\n" \
    "    constexpr uint width = 256u;\n" \
    "    constexpr uint lanes = 32u;\n" \
    "    constexpr uint groups = width / lanes;\n" \
    "    constexpr float invalid = -3.402823466e+38f;\n" \
    "    const uint row = 2u * group.x;\n" \
    "    const uint next = min(row + 1u, p.q_len - 1u);\n" \
    "    const uint2 position = p.query_position_offset + uint2(row, next);\n" \
    "    const uint2 delta = position - p.kv_position_offset;\n" \
    "    const uint2 end = select(uint2(0), uint2(min(ulong2(p.kv_tokens), ulong2(delta) + 1ul)),\n" \
    "                             position >= p.kv_position_offset);\n" \
    "    const uint2 begin = select(uint2(0), min(end, delta - p.sliding_window + 1u),\n" \
    "                               delta >= p.sliding_window);\n" \
    "    // The control aligns each row to 256 positions for its denominator tree.\n" \
    "    // Aligning the union inserts only whole strides of zeros for either row.\n" \
    "    const uint aligned = (begin.x / width) * width;\n" \
    "    const uint span = end.y - aligned;\n" \
    "    threadgroup float4 *weights = workspace;\n" \
    "    threadgroup float4 *partial = weights + span;\n" \
    "    threadgroup uint *physical = reinterpret_cast<threadgroup uint *>(partial + width);\n" \
    "    const uint kv_head = group.y * width;\n" \
    "    const uint q0 = (row * p.num_heads + 2u * group.y) * width;\n" \
    "    const uint q1 = (next * p.num_heads + 2u * group.y) * width;\n" \
    "    const float scale = rsqrt(float(width));\n" \
    "    float4 q[8];\n" \
    "    for (uint part = 0; part < 8u; ++part) {\n" \
    "        const uint d = uint(lane) + part * lanes;\n" \
    "        q[part] = float4(query[q0 + d], query[q0 + width + d],\n" \
    "                         query[q1 + d], query[q1 + width + d]);\n" \
    "    }\n" \
    "    // Initialize the aligned prefix for the unchanged denominator tree.\n" \
    "    // None of these groups can contribute a K dot for either query row.\n" \
    "    const uint score_begin = (begin.x / groups) * groups;\n" \
    "    if (aligned + tid < score_begin) weights[tid] = float4(invalid);\n" \
    "    for (uint base = score_begin; base < end.y; base += groups) {\n" \
    "        const uint key = base + subgroup;\n" \
    "        const bool2 visible = (key >= begin) & (key < end);\n" \
    "        const uint token = any(visible) ? antfly_paged_attention_1x_page_token(page_table, p, key) : 0xffffffffu;\n" \
    "        float4 sum = 0.0f;\n" \
    "        if (token != 0xffffffffu) {\n" \
    "            const device half *k = reinterpret_cast<const device half *>(\n" \
    "                encoded_key + token * p.key_row_bytes) + kv_head;\n" \
    "            for (uint part = 0; part < 8u; ++part)\n" \
    "                sum += q[part] * float(k[uint(lane) + part * lanes]);\n" \
    "        }\n" \
    "        const float4 scores = float4(simd_sum(sum.x), simd_sum(sum.y), simd_sum(sum.z), simd_sum(sum.w)) * scale;\n" \
    "        if (lane == 0u && key < end.y) {\n" \
    "            const bool4 valid = visible.xxyy & isfinite(scores) & (token != 0xffffffffu);\n" \
    "            weights[key - aligned] = select(float4(invalid), scores, valid);\n" \
    "            const uint mapped = token == 0xffffffffu ? 0u : token;\n" \
    "            physical[key - aligned] = mapped * p.v_row_stride;\n" \
    "        }\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    float4 largest = invalid;\n" \
    "    for (uint key = tid; key < span; key += width)\n" \
    "        largest = max(largest, weights[key]);\n" \
    "    largest = float4(simd_max(largest.x), simd_max(largest.y), simd_max(largest.z), simd_max(largest.w));\n" \
    "    if (lane == 0u) partial[subgroup] = largest;\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    const float4 local = uint(lane) < groups ? partial[lane] : float4(invalid);\n" \
    "    const float4 best = float4(simd_max(local.x), simd_max(local.y), simd_max(local.z), simd_max(local.w));\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    float4 sum = 0.0f;\n" \
    "    for (uint key = tid; key < span; key += width) {\n" \
    "        const float4 scores = weights[key];\n" \
    "        // Substitute a finite input before exp to avoid NaNs on wholly masked rows.\n" \
    "        const bool4 valid = (best > -3.0e+38f) & (scores > -3.0e+38f);\n" \
    "        const float4 probability = exp(select(float4(0.0f), scores - best, valid));\n" \
    "        const float4 w = select(float4(0.0f), probability, valid & isfinite(probability));\n" \
    "        weights[key] = w;\n" \
    "        sum += w;\n" \
    "    }\n" \
    "    partial[tid] = sum;\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    for (uint stride = width >> 1u; stride >= lanes; stride >>= 1u) {\n" \
    "        if (tid < stride) partial[tid] += partial[tid + stride];\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    }\n" \
    "    if (subgroup == 0u) {\n" \
    "        float4 s = partial[lane];\n" \
    "        for (ushort stride = 16u; stride != 0u; stride >>= 1u)\n" \
    "            s += float4(simd_shuffle_down(s.x, stride), simd_shuffle_down(s.y, stride),\n" \
    "                        simd_shuffle_down(s.z, stride), simd_shuffle_down(s.w, stride));\n" \
    "        if (lane == 0u) partial[0] = s;\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    const float4 denominator = partial[0];\n" \
    "    const float4 reciprocal = select(float4(0.0f), 1.0f / denominator, denominator > 0.0f);\n" \
    "    for (uint key = tid; key < span; key += width) weights[key] *= reciprocal;\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    const device half *v = reinterpret_cast<const device half *>(value_bytes) + kv_head + tid;\n" \
    "    float4 result = 0.0f;\n" \
    "    uint key = begin.x - aligned;\n" \
    "    const uint stride = 1u;\n" \
    "    constexpr uint value_batch = 8u;\n" \
    "    for (; key + value_batch <= span; key += value_batch) {\n" \
    "        float values[value_batch];\n" \
    "        for (uint j = 0; j < value_batch; ++j) values[j] = float(v[physical[key + j] * stride]);\n" \
    "        for (uint j = 0; j < value_batch; ++j) {\n" \
    "            const float4 w = weights[key + j];\n" \
    "            result += w * select(float4(values[j]), float4(0.0f), w == 0.0f);\n" \
    "        }\n" \
    "    }\n" \
    "    for (; key < span; ++key) {\n" \
    "        const float4 w = weights[key];\n" \
    "        const float value = float(v[physical[key] * stride]);\n" \
    "        result += w * select(float4(value), float4(0.0f), w == 0.0f);\n" \
    "    }\n" \
    "    output[q0 + tid] = result.x;\n" \
    "    output[q0 + width + tid] = result.y;\n" \
    "    if (next != row) {\n" \
    "        output[q1 + tid] = result.z;\n" \
    "        output[q1 + width + tid] = result.w;\n" \
    "    }\n" \
    "}\n"
