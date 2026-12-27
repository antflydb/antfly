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

#include <mma.h>
#include <cuda_bf16.h>
__device__ __forceinline__ void antfly_qmm_bf16_tile(const float *input, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    __shared__ __align__(32) __nv_bfloat16 wt[32 * 64];
    __shared__ __align__(32) __nv_bfloat16 xt[64 * 32];
    __shared__ __align__(32) float ct[4][32 * 32];
    const unsigned tid = threadIdx.x, warp = tid >> 5u;
    const unsigned wm = (warp >> 1) * 32u, wn = (warp & 1u) * 32u;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[2][2];
    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    const unsigned col = tid & 63u, khalf = tid >> 6u;
    const bool live = first_o + col < out_dim;
    const __nv_bfloat16 *wrow = weight + (unsigned long long)min(first_o + col, out_dim - 1u) * in_dim;
    for (unsigned k0 = 0; k0 < in_dim; k0 += 32u) {
        const uint4 *src = reinterpret_cast<const uint4 *>(wrow + k0 + khalf * 16u);
        uint4 packed[2] = { src[0], src[1] };
        const __nv_bfloat16 *values = reinterpret_cast<const __nv_bfloat16 *>(packed);
        for (unsigned j = 0; j < 16u; ++j) wt[(khalf * 16u + j) * 64u + col] = live ? values[j] : __float2bfloat16(0.0f);
        for (unsigned i = 0; i < 4u; ++i) {
            const unsigned idx = tid + i * 128u, r = idx >> 3, k4 = (idx & 7u) * 4u;
            float4 v = make_float4(0.0f, 0.0f, 0.0f, 0.0f);
            if (r < rows) {
                const unsigned route = routes[start + r];
                const unsigned in_row = routes_per_input != 0u ? route / routes_per_input : route;
                v = *reinterpret_cast<const float4 *>(input + (unsigned long long)in_row * in_dim + k0 + k4);
            }
            __nv_bfloat16 *dst = xt + r * 32u + k4;
            dst[0] = __float2bfloat16_rn(v.x); dst[1] = __float2bfloat16_rn(v.y); dst[2] = __float2bfloat16_rn(v.z); dst[3] = __float2bfloat16_rn(v.w);
        }
        __syncthreads();
        for (unsigned kk = 0; kk < 32u; kk += 16u) {
            wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a[2];
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::row_major> b[2];
            for (int i = 0; i < 2; ++i) wmma::load_matrix_sync(a[i], xt + (wm + i * 16u) * 32u + kk, 32);
            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + kk * 64u + wn + j * 16u, 64);
            for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a[i], b[j], acc[i][j]);
        }
        __syncthreads();
    }
    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct[warp] + i * 16 * 32 + j * 16, acc[i][j], 32, wmma::mem_row_major);
    __syncwarp();
    const unsigned lane = tid & 31u;
    for (unsigned e = lane; e < 1024u; e += 32u) {
        const unsigned r = wm + (e >> 5), c = wn + (e & 31u);
        if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[warp][e];
    }
}
extern "C" __global__ void antfly_bf16_grouped_mm(const float *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= out_dim || in_dim % 32u != 0u) return;
    const uint4 tile = tiles[blockIdx.y];
    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
    antfly_qmm_bf16_tile(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 64u, tile.z, routes, tile.y, routes_per_input);
}
