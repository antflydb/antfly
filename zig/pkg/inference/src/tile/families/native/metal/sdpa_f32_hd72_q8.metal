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
// Four SIMD groups accumulate each eight-query tile. All query tiles share
// the same 32 keys and value columns across the full threadgroup.
template <uint Rows> struct antfly_sdpa_hd72_workspace {
    float queries[Rows * 72], block[32 * 72], scores[Rows * 32], probs[Rows * 32];
    float diag[Rows * 8], peaks[Rows], totals[Rows];
};

template <uint Rows>
inline void antfly_sdpa_hd72_rows(device const float *q, device const float *k,
                                 device const float *v, device float *out,
                                 constant termite_metal_sdpa_f32_params &p,
                                 uint tid, ushort sg, ushort lane, uint3 group,
                                 threadgroup antfly_sdpa_hd72_workspace<Rows> &work) {
    constexpr uint D = 72;
    const uint n = p.seq_len, heads = p.num_heads, head = group.y % heads, first = Rows * group.x;
    const uint query_tile = sg / 4, column_group = sg % 4;
    const uint batch_offset = (group.y / heads) * n * heads * D;
    q += batch_offset;
    k += batch_offset;
    v += batch_offset;
    out += batch_offset;
    for (uint i = tid; i < Rows * D; i += Rows * 16) {
        uint row = first + i / D;
        work.queries[i] = row < n ? q[(row * heads + head) * D + i % D] * rsqrt(float(D)) : 0.f;
    }
    if (tid < Rows * 8)
        work.diag[tid] = 0.f;
    if (tid < Rows) {
        work.peaks[tid] = -INFINITY;
        work.totals[tid] = 0.f;
    }
    simdgroup_float8x8 result[3];
    for (uint i = 0; i < 3; ++i)
        result[i] = make_filled_simdgroup_matrix<float, 8>(0.f);
    for (uint start = 0; start < n; start += 32) {
        for (uint i = tid; i < 32 * D; i += Rows * 16) {
            uint row = start + i / D;
            work.block[i] = row < n ? k[(row * heads + head) * D + i % D] : 0.f;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 score = make_filled_simdgroup_matrix<float, 8>(0.f);
        for (uint d = 0; d < D; d += 8) {
            simdgroup_float8x8 a, b;
            simdgroup_load(a, work.queries + query_tile * 8 * D + d, D);
            simdgroup_load(b, work.block + column_group * 8 * D + d, D, 0, true);
            simdgroup_multiply_accumulate(score, a, b, score);
        }
        simdgroup_store(score, work.scores + query_tile * 8 * 32 + 8 * column_group, 32);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint row = sg; row < Rows; row += Rows / 2) {
            float x = start + lane < n ? work.scores[row * 32 + lane] : -INFINITY;
            float m = max(work.peaks[row], simd_max(x)), alpha = exp(work.peaks[row] - m);
            float weight = exp(x - m);
            work.probs[row * 32 + lane] = weight;
            float sum = simd_sum(weight);
            if (!lane) {
                work.diag[(row / 8) * 64 + (row % 8) * 9] = alpha;
                work.totals[row] = alpha * work.totals[row] + sum;
                work.peaks[row] = m;
            }
        }
        for (uint i = tid; i < 32 * D; i += Rows * 16) {
            uint row = start + i / D;
            work.block[i] = row < n ? v[(row * heads + head) * D + i % D] : 0.f;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        simdgroup_float8x8 alpha;
        simdgroup_load(alpha, work.diag + query_tile * 64, 8);
        for (uint t = 0; t < 3; ++t) {
            uint col = (column_group + 4 * t) * 8;
            if (col >= D)
                break;
            simdgroup_float8x8 scaled;
            simdgroup_multiply(scaled, alpha, result[t]);
            result[t] = scaled;
            for (uint r = 0; r < 32; r += 8) {
                simdgroup_float8x8 a, b;
                simdgroup_load(a, work.probs + query_tile * 8 * 32 + r, 32);
                simdgroup_load(b, work.block + r * D + col, D);
                simdgroup_multiply_accumulate(result[t], a, b, result[t]);
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    for (uint t = 0; t < 3; ++t) {
        uint col = (column_group + 4 * t) * 8;
        if (col < D)
            simdgroup_store(result[t], work.queries + query_tile * 8 * D + col, D);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint i = tid; i < Rows * D; i += Rows * 16) {
        uint row = first + i / D;
        if (row < n)
            out[(row * heads + head) * D + i % D] = work.queries[i] / work.totals[i / D];
    }
}

kernel void antfly_sdpa_f32_hd72_q8(device const float *q [[buffer(0)]], device const float *k [[buffer(1)]],
                                    device const float *v [[buffer(2)]], device float *out [[buffer(5)]],
                                    constant termite_metal_sdpa_f32_params &p [[buffer(6)]],
                                    uint tid [[thread_index_in_threadgroup]],
                                    ushort sg [[simdgroup_index_in_threadgroup]],
                                    ushort lane [[thread_index_in_simdgroup]],
                                    uint3 group [[threadgroup_position_in_grid]]) {
    threadgroup antfly_sdpa_hd72_workspace<8> work;
    antfly_sdpa_hd72_rows<8>(q, k, v, out, p, tid, sg, lane, group, work);
}

// native-program:entry antfly_sdpa_f32_hd72_q16
kernel void antfly_sdpa_f32_hd72_q16(device const float *q [[buffer(0)]], device const float *k [[buffer(1)]],
                                    device const float *v [[buffer(2)]], device float *out [[buffer(5)]],
                                    constant termite_metal_sdpa_f32_params &p [[buffer(6)]],
                                    uint tid [[thread_index_in_threadgroup]],
                                    ushort sg [[simdgroup_index_in_threadgroup]],
                                    ushort lane [[thread_index_in_simdgroup]],
                                    uint3 group [[threadgroup_position_in_grid]]) {
    threadgroup antfly_sdpa_hd72_workspace<16> work;
    antfly_sdpa_hd72_rows<16>(q, k, v, out, p, tid, sg, lane, group, work);
}

// native-program:entry antfly_sdpa_f32_hd72_q24
kernel void antfly_sdpa_f32_hd72_q24(device const float *q [[buffer(0)]], device const float *k [[buffer(1)]],
                                    device const float *v [[buffer(2)]], device float *out [[buffer(5)]],
                                    constant termite_metal_sdpa_f32_params &p [[buffer(6)]],
                                    uint tid [[thread_index_in_threadgroup]],
                                    ushort sg [[simdgroup_index_in_threadgroup]],
                                    ushort lane [[thread_index_in_simdgroup]],
                                    uint3 group [[threadgroup_position_in_grid]]) {
    threadgroup antfly_sdpa_hd72_workspace<24> work;
    antfly_sdpa_hd72_rows<24>(q, k, v, out, p, tid, sg, lane, group, work);
}
