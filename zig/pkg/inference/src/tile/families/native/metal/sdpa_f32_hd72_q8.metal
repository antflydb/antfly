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

// native-program:entry antfly_sdpa_f32_hd72_q8
// Each group owns eight queries. Four SIMD groups share 32 keys while
// accumulating nine eight-column value tiles for the 72-wide head.
kernel void antfly_sdpa_f32_hd72_q8(device const float *q [[buffer(0)]], device const float *k [[buffer(1)]],
                                    device const float *v [[buffer(2)]], device float *out [[buffer(5)]],
                                    constant termite_metal_sdpa_f32_params &p [[buffer(6)]],
                                    uint tid [[thread_index_in_threadgroup]],
                                    ushort sg [[simdgroup_index_in_threadgroup]],
                                    ushort lane [[thread_index_in_simdgroup]],
                                    uint3 group [[threadgroup_position_in_grid]]) {
    constexpr uint D = 72;
    threadgroup float queries[8 * D], block[32 * D], scores[8 * 32], probs[8 * 32], diag[64];
    threadgroup float peaks[8], totals[8];
    const uint n = p.seq_len, heads = p.num_heads, head = group.y % heads, first = 8 * group.x;
    const uint batch_offset = (group.y / heads) * n * heads * D;
    q += batch_offset;
    k += batch_offset;
    v += batch_offset;
    out += batch_offset;
    for (uint i = tid; i < 8 * D; i += 128) {
        uint row = first + i / D;
        queries[i] = row < n ? q[(row * heads + head) * D + i % D] * rsqrt(float(D)) : 0.f;
    }
    if (tid < 64)
        diag[tid] = 0.f;
    if (tid < 8) {
        peaks[tid] = -INFINITY;
        totals[tid] = 0.f;
    }
    simdgroup_float8x8 result[3];
    for (uint i = 0; i < 3; ++i)
        result[i] = make_filled_simdgroup_matrix<float, 8>(0.f);
    for (uint start = 0; start < n; start += 32) {
        for (uint i = tid; i < 32 * D; i += 128) {
            uint row = start + i / D;
            block[i] = row < n ? k[(row * heads + head) * D + i % D] : 0.f;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 score = make_filled_simdgroup_matrix<float, 8>(0.f);
        for (uint d = 0; d < D; d += 8) {
            simdgroup_float8x8 a, b;
            simdgroup_load(a, queries + d, D);
            simdgroup_load(b, block + sg * 8 * D + d, D, 0, true);
            simdgroup_multiply_accumulate(score, a, b, score);
        }
        simdgroup_store(score, scores + 8 * sg, 32);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint row = sg; row < 8; row += 4) {
            float x = start + lane < n ? scores[row * 32 + lane] : -INFINITY;
            float m = max(peaks[row], simd_max(x)), alpha = exp(peaks[row] - m);
            float weight = exp(x - m);
            probs[row * 32 + lane] = weight;
            float sum = simd_sum(weight);
            if (!lane) {
                diag[row * 9] = alpha;
                totals[row] = alpha * totals[row] + sum;
                peaks[row] = m;
            }
        }
        for (uint i = tid; i < 32 * D; i += 128) {
            uint row = start + i / D;
            block[i] = row < n ? v[(row * heads + head) * D + i % D] : 0.f;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 alpha;
        simdgroup_load(alpha, diag, 8);
        for (uint t = 0; t < 3; ++t) {
            uint col = (sg + 4 * t) * 8;
            if (col >= D)
                break;
            simdgroup_float8x8 scaled;
            simdgroup_multiply(scaled, alpha, result[t]);
            result[t] = scaled;
            for (uint r = 0; r < 32; r += 8) {
                simdgroup_float8x8 a, b;
                simdgroup_load(a, probs + r, 32);
                simdgroup_load(b, block + r * D + col, D);
                simdgroup_multiply_accumulate(result[t], a, b, result[t]);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    for (uint t = 0; t < 3; ++t) {
        uint col = (sg + 4 * t) * 8;
        if (col < D)
            simdgroup_store(result[t], queries + col, D);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint i = tid; i < 8 * D; i += 128) {
        uint row = first + i / D;
        if (row < n)
            out[(row * heads + head) * D + i % D] = queries[i] / totals[i / D];
    }
}
