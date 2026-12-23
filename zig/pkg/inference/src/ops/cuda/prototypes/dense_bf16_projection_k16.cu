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

#include <cuda_bf16.h>
#include <cuda_fp16.h>

// One m16n8k16 BF16 product into F32 accumulators.
static __device__ __forceinline__ void antfly_dense_bf16_mma16x8x16(float (&acc)[4], const unsigned (&a)[4], unsigned b0, unsigned b1) {
    float d0, d1, d2, d3;
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%10,%11,%12,%13};"
                 : "=f"(d0), "=f"(d1), "=f"(d2), "=f"(d3)
                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1), "f"(acc[0]), "f"(acc[1]), "f"(acc[2]), "f"(acc[3]));
    acc[0] = d0;
    acc[1] = d1;
    acc[2] = d2;
    acc[3] = d3;
}

// Two decoded weights as one fragment register: the low element first.
// Finite products round to nearest even, as the mirror's values do.
static __device__ __forceinline__ unsigned antfly_dense_q4_0_bf16_pair(unsigned first, unsigned second, float scale) {
    const unsigned lo = __float_as_uint((float)((int)first - 8) * scale), hi = __float_as_uint((float)((int)second - 8) * scale);
    return ((lo + 0x7fffu + ((lo >> 16) & 1u)) >> 16) | ((hi + 0x7fffu + ((hi >> 16) & 1u)) & 0xffff0000u);
}

// A warp owns 16R rows by 8C columns and walks K one Q4_0 block (two K16
// steps) at a time. Lane (n, s) = (lane / 4, lane % 4) holds column n of a
// fragment and inputs 2s, 2s + 1, 2s + 8 and 2s + 9 of a step.
template <unsigned R, unsigned C>
static __device__ __forceinline__ void antfly_dense_q4_0_bf16_k16_tile(
    float *dst, const __nv_bfloat16 *input, const unsigned char *scales, const unsigned char *nibbles,
    unsigned scale_stride, unsigned nibble_stride, unsigned rows, unsigned in_dim, unsigned out_dim) {
    const unsigned warp = threadIdx.x >> 5, lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    const unsigned row0 = blockIdx.y * 16 * R, blocks = in_dim / 32;
    unsigned col0 = (blockIdx.x * (blockDim.x >> 5) + warp) * 8 * C;
    if (col0 >= out_dim) return;
    // A ragged last column tile recomputes columns its neighbour also owns.
    if (col0 + 8 * C > out_dim) col0 = out_dim - 8 * C;
    float acc[R][C][4] = {};
    const unsigned *xa = reinterpret_cast<const unsigned *>(input + (size_t)(row0 + n) * in_dim) + s;
    const size_t upper = (size_t)4 * in_dim;
    for (unsigned kb = 0; kb < blocks; ++kb) {
        unsigned a[R][2][4];
#pragma unroll
        for (unsigned r = 0; r < R; ++r) {
            const unsigned *x = xa + (size_t)r * upper * 2 + kb * 16;
#pragma unroll
            for (unsigned step = 0; step < 2; ++step) {
                a[r][step][0] = x[step * 8];
                a[r][step][1] = x[upper + step * 8];
                a[r][step][2] = x[step * 8 + 4];
                a[r][step][3] = x[upper + step * 8 + 4];
            }
        }
#pragma unroll
        for (unsigned c = 0; c < C; ++c) {
            const size_t block = (size_t)(col0 + c * 8 + n) * blocks + kb;
            const float scale = __half2float(*reinterpret_cast<const __half *>(scales + block * scale_stride));
            const unsigned short *q = reinterpret_cast<const unsigned short *>(nibbles + block * nibble_stride) + s;
            const unsigned q0 = q[0], q1 = q[4];
            const unsigned b[2][2] = {
                { antfly_dense_q4_0_bf16_pair(q0 & 15u, (q0 >> 8) & 15u, scale), antfly_dense_q4_0_bf16_pair(q1 & 15u, (q1 >> 8) & 15u, scale) },
                { antfly_dense_q4_0_bf16_pair((q0 >> 4) & 15u, q0 >> 12, scale), antfly_dense_q4_0_bf16_pair((q1 >> 4) & 15u, q1 >> 12, scale) },
            };
#pragma unroll
            for (unsigned step = 0; step < 2; ++step)
#pragma unroll
                for (unsigned r = 0; r < R; ++r) antfly_dense_bf16_mma16x8x16(acc[r][c], a[r][step], b[step][0], b[step][1]);
        }
    }
#pragma unroll
    for (unsigned r = 0; r < R; ++r)
#pragma unroll
        for (unsigned half = 0; half < 2; ++half) {
            const unsigned row = row0 + r * 16 + half * 8 + n;
            if (row >= rows) continue;
#pragma unroll
            for (unsigned c = 0; c < C; ++c) {
                float *out = dst + (size_t)row * out_dim + col0 + c * 8 + 2 * s;
                out[0] = acc[r][c][half * 2];
                out[1] = acc[r][c][half * 2 + 1];
            }
        }
}
extern "C" __global__ void antfly_dense_q4_0_bf16_projection_k16_m16n32(
    float *dst, const __nv_bfloat16 *input, const unsigned char *scales, const unsigned char *nibbles,
    unsigned scale_stride, unsigned nibble_stride, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_bf16_k16_tile<1, 4>(dst, input, scales, nibbles, scale_stride, nibble_stride, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q4_0_bf16_projection_k16_m48n32(
    float *dst, const __nv_bfloat16 *input, const unsigned char *scales, const unsigned char *nibbles,
    unsigned scale_stride, unsigned nibble_stride, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_bf16_k16_tile<3, 4>(dst, input, scales, nibbles, scale_stride, nibble_stride, rows, in_dim, out_dim);
}
