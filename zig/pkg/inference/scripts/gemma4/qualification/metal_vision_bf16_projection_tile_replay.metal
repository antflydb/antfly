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

// The input and accumulator stay FP32. Each output tile consumes the same
// ordered, eight-element K fragments as the frozen projection.
template<uint Rows, uint Cols, uint RowGroups>
inline void vision_projection_tiles(device const float *input,
                                    device const ushort *weight,
                                    device const float *bias,
                                    device float *output,
                                    constant termite_metal_linear_params &p,
                                    threadgroup float *shared,
                                    uint tid, uint sg, uint2 tg) {
    constexpr uint row_fragments = Rows / (8u * RowGroups);
    constexpr uint col_fragments = Cols / (8u * (8u / RowGroups));
    const uint row0 = tg.y * Rows;
    const uint col0 = tg.x * Cols;
    const uint sr = (sg / (8u / RowGroups)) * row_fragments;
    const uint sc = (sg % (8u / RowGroups)) * col_fragments;
    threadgroup float *a = shared;
    threadgroup float *b = shared + Rows * 32u;
    simdgroup_float8x8 acc[row_fragments * col_fragments];
    #pragma unroll
    for (uint i = 0; i < row_fragments * col_fragments; ++i)
        acc[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    for (uint k0 = 0; k0 < p.in_dim; k0 += 32u) {
        const bool full = (p.in_dim & 3u) == 0u &&
            row0 + Rows <= p.rows && col0 + Cols <= p.out_dim && k0 + 32u <= p.in_dim;
        if (full) {
            for (uint i = tid; i < Rows * 8u; i += 256u) {
                const uint row = i / 8u, k = (i % 8u) * 4u;
                const uint offset = (k / 8u * (Rows / 8u) + row / 8u) * 64u + row % 8u * 8u + k % 8u;
                *reinterpret_cast<threadgroup float4 *>(a + offset) =
                    *reinterpret_cast<const device float4 *>(input + (row0 + row) * p.in_dim + k0 + k);
            }
            for (uint i = tid; i < Cols * 8u; i += 256u) {
                const uint col = i / 8u, k = (i % 8u) * 4u;
                const uint offset = (k / 8u * (Cols / 8u) + col / 8u) * 64u + k % 8u * 8u + col % 8u;
                const ushort4 bits = *reinterpret_cast<const device ushort4 *>(weight + (col0 + col) * p.in_dim + k0 + k);
                const float4 values = as_type<float4>(uint4(bits) << 16u);
                #pragma unroll
                for (uint j = 0; j < 4u; ++j) b[offset + 8u * j] = values[j];
            }
        } else {
            for (uint i = tid; i < Rows * 32u; i += 256u) {
                const uint row = i / 32u, k = i % 32u;
                a[(k / 8u * (Rows / 8u) + row / 8u) * 64u + row % 8u * 8u + k % 8u] =
                    row0 + row < p.rows && k0 + k < p.in_dim ? input[(row0 + row) * p.in_dim + k0 + k] : 0.0f;
            }
            for (uint i = tid; i < Cols * 32u; i += 256u) {
                const uint col = i / 32u, k = i % 32u;
                b[(k / 8u * (Cols / 8u) + col / 8u) * 64u + k % 8u * 8u + col % 8u] =
                    col0 + col < p.out_dim && k0 + k < p.in_dim ?
                    termite_bf16_to_f32(weight[(col0 + col) * p.in_dim + k0 + k]) : 0.0f;
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        #pragma unroll
        for (uint k = 0; k < 4u; ++k) {
            simdgroup_float8x8 ma[row_fragments], mb[col_fragments];
            #pragma unroll
            for (uint r = 0; r < row_fragments; ++r)
                simdgroup_load(ma[r], a + (k * (Rows / 8u) + sr + r) * 64u, 8u);
            #pragma unroll
            for (uint c = 0; c < col_fragments; ++c)
                simdgroup_load(mb[c], b + (k * (Cols / 8u) + sc + c) * 64u, 8u);
            #pragma unroll
            for (uint r = 0; r < row_fragments; ++r) {
                #pragma unroll
                for (uint c = 0; c < col_fragments; ++c) {
                    const uint tile = r * col_fragments + c;
                    simdgroup_multiply_accumulate(acc[tile], ma[r], mb[c], acc[tile]);
                }
            }
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    #pragma unroll
    for (uint r = 0; r < row_fragments; ++r) {
        #pragma unroll
        for (uint c = 0; c < col_fragments; ++c)
            simdgroup_store(acc[r * col_fragments + c],
                shared + (sr + r) * 8u * Cols + (sc + c) * 8u, Cols);
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint i = tid; i < Rows * Cols; i += 256u) {
        const uint row = row0 + i / Cols, col = col0 + i % Cols;
        if (row < p.rows && col < p.out_dim) output[row * p.out_dim + col] = shared[i] + bias[col];
    }
}
#define PROJECTION_TILE(NAME, ROWS, COLS, ROW_GROUPS) \
kernel void NAME(device const float *input [[buffer(0)]], device const ushort *weight [[buffer(1)]], \
                 device const float *bias [[buffer(2)]], device float *output [[buffer(3)]], \
                 constant termite_metal_linear_params &p [[buffer(4)]], \
                 ushort tid [[thread_index_in_threadgroup]], ushort sg [[simdgroup_index_in_threadgroup]], \
                 uint2 tg [[threadgroup_position_in_grid]]) { \
    threadgroup float4 staging[((ROWS + COLS) * 32u > ROWS * COLS ? (ROWS + COLS) * 32u : ROWS * COLS) / 4u]; \
    vision_projection_tiles<ROWS, COLS, ROW_GROUPS>(input, weight, bias, output, p, \
        reinterpret_cast<threadgroup float *>(staging), tid, sg, tg); \
}
PROJECTION_TILE(replay_m32_n64, 32u, 64u, 2u)
PROJECTION_TILE(replay_m64_n64, 64u, 64u, 4u)
PROJECTION_TILE(replay_m64_n64_n16, 64u, 64u, 2u)
PROJECTION_TILE(replay_m64_n96, 64u, 96u, 4u)
PROJECTION_TILE(replay_m96_n32, 96u, 32u, 4u)
