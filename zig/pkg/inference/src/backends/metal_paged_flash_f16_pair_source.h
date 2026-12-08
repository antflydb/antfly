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

// Included after the paged-token and ordered online-row phases. Both
// schedules keep the original score panels and per-head MMA order.
#define ANTFLY_METAL_PAGED_FLASH_F16_PAIR_SOURCE \
    "template<uint Width>\n" \
    "inline void paged_flash_f16_q8_pair_heads(\n" \
    "    device const float *q, device const uchar *encoded_key,\n" \
    "    device const uchar *v_bytes, device const uint *block_table, device float *output,\n" \
    "    constant antfly_paged_attention_1x_params &p, threadgroup char *shmem,\n" \
    "    ushort tid, ushort lane, ushort sg, uint2 tg) {\n" \
    "    constexpr bool local = Width == 256;\n" \
    "    constexpr uint threads = local ? 128 : 256;\n" \
    "    constexpr uint width = Width;\n" \
    "    constexpr uint rows = 8;\n" \
    "    constexpr uint keys = local ? 32 : 64;\n" \
    "    const uint q0 = tg.x * rows;\n" \
    "    const uint h = tg.y * 2;\n" \
    "    if (q0 >= p.q_len || h >= p.num_heads || p.format != 3u || p.page_size == 0u ||\n" \
    "        (p.page_size & 7u) != 0u || p.num_heads != 16u || p.num_kv_heads != (local ? 8u : 2u) ||\n" \
    "        p.head_dim != width || p.sliding_window != (local ? 1024u : 0u)) return;\n" \
    "\n" \
    "    const uint kv_head = h / (local ? 2u : 8u) * width;\n" \
    "    const uint q_stride = p.num_heads * width;\n" \
    "    const uint k_stride = p.key_row_bytes / 2;\n" \
    "    const float factor = rsqrt(float(width));\n" \
    "    threadgroup half *sq = reinterpret_cast<threadgroup half *>(shmem);\n" \
    "    threadgroup float *score = reinterpret_cast<threadgroup float *>(sq + 2*rows*width);\n" \
    "    threadgroup half *prob = reinterpret_cast<threadgroup half *>(score + 2*rows*keys);\n" \
    "    threadgroup uint *physical = reinterpret_cast<threadgroup uint *>(prob + 2*rows*keys);\n" \
    "    threadgroup float *high = reinterpret_cast<threadgroup float *>(physical + keys);\n" \
    "    threadgroup float *total = high + 2*rows;\n" \
    "    threadgroup float *rescale = total + 2*rows;\n" \
    "    device const half *k = reinterpret_cast<device const half *>(encoded_key);\n" \
    "    device const half *v = reinterpret_cast<device const half *>(v_bytes);\n" \
    "\n" \
    "    for (uint i = tid; i < 2*rows*width; i += threads) {\n" \
    "        const uint head = h + i / (rows*width);\n" \
    "        const uint qi = q0 + (i / width) % rows;\n" \
    "        sq[i] = qi < p.q_len ? half(q[qi*q_stride + head*width + i%width] * factor) : half(0.0f);\n" \
    "    }\n" \
    "    if (tid < 2*rows) {\n" \
    "        high[tid] = -3.402823466e+38f;\n" \
    "        total[tid] = 0.0f;\n" \
    "    }\n" \
    "    const uint dim = uint(sg) * 64;\n" \
    "    const uint frag_row = ((uint(lane)/4u) & 4u) + (uint(lane)/2u) % 4u;\n" \
    "    const uint frag_col = ((uint(lane)/4u) & 2u) * 2u + (uint(lane)%2u) * 2u;\n" \
    "    simdgroup_float8x8 output_frag[2][8];\n" \
    "    for (uint a = 0; a < 2; ++a) for (uint i = 0; i < 8; ++i)\n" \
    "        output_frag[a][i] = make_filled_simdgroup_matrix<float, 8>(0.0f);\n" \
    "\n" \
    "    const uint last_query = p.query_position_offset + min(q0 + rows - 1, p.q_len - 1);\n" \
    "    const uint first_query = p.query_position_offset + q0;\n" \
    "    const uint window_minus_one = local ? 1023u : 0u;\n" \
    "    const uint earliest = first_query >= window_minus_one ? first_query - window_minus_one : 0;\n" \
    "    const uint start = local && p.swa_scan_clamp && earliest > p.kv_position_offset ?\n" \
    "        ((earliest - p.kv_position_offset) / keys) * keys : 0;\n" \
    "    for (uint kc = start; kc < p.kv_tokens && p.kv_position_offset + kc <= last_query; kc += keys) {\n" \
    "        const uint last_key = p.kv_position_offset + min(kc+keys-1,p.kv_tokens-1);\n" \
    "        if (local && first_query >= last_key && first_query - last_key >= p.sliding_window) continue;\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "        if (tid < keys) {\n" \
    "            const uint key = kc + uint(tid);\n" \
    "            physical[tid] = key < p.kv_tokens ?\n" \
    "                antfly_paged_attention_1x_page_token(block_table, p, key) : 0xffffffffu;\n" \
    "        }\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "        const uint pk = physical[sg*8];\n" \
    "        device const half *kt = k + (pk == 0xffffffffu ? 0u : pk)*k_stride + kv_head;\n" \
    "        simdgroup_float8x8 ma = make_filled_simdgroup_matrix<float, 8>(0.0f);\n" \
    "        simdgroup_float8x8 mb = make_filled_simdgroup_matrix<float, 8>(0.0f);\n" \
    "        for (uint d = 0; d < width; d += 8) {\n" \
    "            simdgroup_half8x8 ka, qa, qb;\n" \
    "            simdgroup_load(ka, kt + d, k_stride, 0, true);\n" \
    "            simdgroup_load(qa, sq + d, width);\n" \
    "            simdgroup_load(qb, sq + rows*width + d, width);\n" \
    "            simdgroup_multiply_accumulate(ma, qa, ka, ma);\n" \
    "            simdgroup_multiply_accumulate(mb, qb, ka, mb);\n" \
    "        }\n" \
    "        simdgroup_store(ma, score + sg*8, keys, 0, false);\n" \
    "        simdgroup_store(mb, score + rows*keys + sg*8, keys, 0, false);\n" \
    "\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "        if (local) {\n" \
    "            for (uint jj = 0; jj < 2; ++jj) {\n" \
    "                const uint row_in_tile = sg + jj*4;\n" \
    "                const uint qi = q0 + row_in_tile;\n" \
    "                const uint query_position = p.query_position_offset + qi;\n" \
    "                const uint key_position = p.kv_position_offset + kc + lane;\n" \
    "                const bool allowed = kc+lane < p.kv_tokens && qi < p.q_len &&\n" \
    "                    physical[lane] != 0xffffffffu && key_position <= query_position &&\n" \
    "                    query_position-key_position < p.sliding_window;\n" \
    "                for (uint a = 0; a < 2; ++a) {\n" \
    "                    const uint row = a*rows + row_in_tile;\n" \
    "                    const uint offset = row*keys+lane;\n" \
    "                    float value = allowed ? score[offset] : -3.402823466e+38f;\n" \
    "                    if (!isfinite(value)) value = -3.402823466e+38f;\n" \
    "                    float previous, maximum, correction, sum;\n" \
    "                    antfly_attention_online_row32(value,high,row,prob,offset,previous,maximum,correction,sum);\n" \
    "                    if (lane == 0) {\n" \
    "                        total[row] = total[row]*correction + sum;\n" \
    "                        high[row] = maximum;\n" \
    "                        rescale[row] = correction;\n" \
    "                    }\n" \
    "                }\n" \
    "            }\n" \
    "        } else {\n" \
    "            const uint qi = q0 + sg;\n" \
    "            const uint query_position = p.query_position_offset + qi;\n" \
    "            for (uint a = 0; a < 2; ++a) {\n" \
    "                const uint row = a*rows + sg;\n" \
    "                float scores[2];\n" \
    "                float max_score = -3.402823466e+38f;\n" \
    "                for (uint c = 0; c < 2; ++c) {\n" \
    "                    const uint key = lane + 32*c;\n" \
    "                    const bool allowed = kc+key < p.kv_tokens && qi < p.q_len &&\n" \
    "                        physical[key] != 0xffffffffu && p.kv_position_offset+kc+key <= query_position;\n" \
    "                    float value = allowed ? score[row*keys+key] : -3.402823466e+38f;\n" \
    "                    if (!isfinite(value)) value = -3.402823466e+38f;\n" \
    "                    scores[c] = value;\n" \
    "                    max_score = max(max_score,value);\n" \
    "                }\n" \
    "                max_score = simd_max(max_score);\n" \
    "                const float previous = high[row];\n" \
    "                const float maximum = max(previous,max_score);\n" \
    "                float correction = 1.0f;\n" \
    "                if (maximum > -3.0e+38f)\n" \
    "                    correction = previous > -3.0e+38f ? exp(previous-maximum) : 0.0f;\n" \
    "                float local = 0.0f;\n" \
    "                for (uint c = 0; c < 2; ++c) {\n" \
    "                    const float s = scores[c];\n" \
    "                    const float e = (maximum > -3.0e+38f && s > -3.0e+38f) ? exp(s-maximum) : 0.0f;\n" \
    "                    prob[row*keys + lane + 32*c] = half(e);\n" \
    "                    local += e;\n" \
    "                }\n" \
    "                const float sum = simd_sum(local);\n" \
    "                if (lane == 0) {\n" \
    "                    total[row] = total[row]*correction + sum;\n" \
    "                    high[row] = maximum;\n" \
    "                    rescale[row] = correction;\n" \
    "                }\n" \
    "            }\n" \
    "        }\n" \
    "\n" \
    "        threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "        for (uint a = 0; a < 2; ++a) {\n" \
    "            const float multiplier = rescale[a*rows+frag_row];\n" \
    "            for (uint dt = 0; dt < 8; ++dt)\n" \
    "                reinterpret_cast<thread float2 &>(output_frag[a][dt].thread_elements()) *= multiplier;\n" \
    "        }\n" \
    "        for (uint chunk = 0; chunk < keys/8; ++chunk) {\n" \
    "            const uint pv = physical[chunk*8];\n" \
    "            simdgroup_half8x8 pa, pb;\n" \
    "            simdgroup_load(pa, prob + chunk*8, keys);\n" \
    "            simdgroup_load(pb, prob + rows*keys + chunk*8, keys);\n" \
    "            for (uint dt = 0; dt < 8; ++dt) {\n" \
    "                const uint d8 = dim + dt*8;\n" \
    "                simdgroup_half8x8 vm;\n" \
    "                if (kc + chunk*8 + 8 <= p.kv_tokens) {\n" \
    "                    simdgroup_load(vm, v + pv*p.v_row_stride + kv_head + d8, p.v_row_stride);\n" \
    "                } else {\n" \
    "                    threadgroup half *value = reinterpret_cast<threadgroup half *>(score) + uint(sg)*64;\n" \
    "                    for (uint i = lane; i < 64; i += 32) {\n" \
    "                        const uint position = physical[chunk*8+i/8];\n" \
    "                        value[i] = position != 0xffffffffu ?\n" \
    "                            v[position*p.v_row_stride + kv_head + d8 + i%8] : half(0.0f);\n" \
    "                    }\n" \
    "                    simdgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "                    simdgroup_load(vm, value, 8);\n" \
    "                }\n" \
    "                simdgroup_multiply_accumulate(output_frag[0][dt], pa, vm, output_frag[0][dt]);\n" \
    "                simdgroup_multiply_accumulate(output_frag[1][dt], pb, vm, output_frag[1][dt]);\n" \
    "            }\n" \
    "        }\n" \
    "    }\n" \
    "    threadgroup_barrier(mem_flags::mem_threadgroup);\n" \
    "    for (uint a = 0; a < 2; ++a) {\n" \
    "        const float denominator = total[a*rows+frag_row];\n" \
    "        const float inverse = denominator > 0 ? 1.0f / denominator : 0.0f;\n" \
    "        for (uint dt = 0; dt < 8; ++dt)\n" \
    "            reinterpret_cast<thread float2 &>(output_frag[a][dt].thread_elements()) *= inverse;\n" \
    "        if (q0 + rows <= p.q_len) {\n" \
    "            for (uint dt = 0; dt < 8; ++dt)\n" \
    "                simdgroup_store(output_frag[a][dt], output + q0*q_stride + (h+a)*width + dim + dt*8, q_stride);\n" \
    "        } else if (q0 + frag_row < p.q_len) {\n" \
    "            device float *dst = output + (q0+frag_row)*q_stride + (h+a)*width + dim + frag_col;\n" \
    "            for (uint dt = 0; dt < 8; ++dt)\n" \
    "                *reinterpret_cast<device float2 *>(dst+dt*8) =\n" \
    "                    reinterpret_cast<thread float2 &>(output_frag[a][dt].thread_elements());\n" \
    "        }\n" \
    "    }\n" \
    "}\n" \
    "\n" \
    "kernel void paged_flash_f16_q8_pair_heads_hd512(\n" \
    "    device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]],\n" \
    "    device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]],\n" \
    "    device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]],\n" \
    "    constant antfly_paged_attention_1x_params &p [[buffer(6)]],\n" \
    "    threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],\n" \
    "    ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]],\n" \
    "    uint2 tg [[threadgroup_position_in_grid]]) {\n" \
    "    paged_flash_f16_q8_pair_heads<512>(q, encoded_key, v_bytes, block_table, output, p, shmem, tid, lane, sg, tg);\n" \
    "}\n" \
    "\n" \
    "kernel void paged_flash_f16_q8_pair_heads_hd256(\n" \
    "    device const float *q [[buffer(0)]], device const uchar *encoded_key [[buffer(1)]],\n" \
    "    device const uchar *v_bytes [[buffer(2)]], device const uint *block_table [[buffer(3)]],\n" \
    "    device const float *sinks [[buffer(4)]], device float *output [[buffer(5)]],\n" \
    "    constant antfly_paged_attention_1x_params &p [[buffer(6)]],\n" \
    "    threadgroup char *shmem [[threadgroup(0)]], ushort tid [[thread_index_in_threadgroup]],\n" \
    "    ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]],\n" \
    "    uint2 tg [[threadgroup_position_in_grid]]) {\n" \
    "    paged_flash_f16_q8_pair_heads<256>(q, encoded_key, v_bytes, block_table, output, p, shmem, tid, lane, sg, tg);\n" \
    "}\n"
