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
// 64-row x 128-column tile, K walked 64 at a time; weight rows staged as
// stored ([column][k], read as a column-major B fragment), the next K step
// prefetched into registers while the current one multiplies; row
// fragments past the tile's rows are skipped.
__device__ __forceinline__ void antfly_qmm_bf16_tile(const float *input, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8;
    __shared__ __align__(128) unsigned char smem[128 * LDW * 2 + 64 * LDX * 2];
    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    __nv_bfloat16 *xt = wt + 128 * LDW;
    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    const unsigned wn = warp * 32u;
    const unsigned row_frags = (rows + 15u) >> 4;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    // Weight loads: 128 columns x 64 k = 1024 uint4; 8 per thread.
    // Thread t loads column (t + 128 * s) / 8 ... use col = idx >> 3, part = idx & 7.
    uint4 wreg[8];
    float4 xreg[8];
    unsigned in_rows[8];
    for (unsigned s = 0; s < 8u; ++s) {
        const unsigned idx = tid + s * 128u, r = idx >> 4;
        in_rows[s] = ~0u;
        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    }
    auto load = [&](unsigned k0) {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
            const unsigned gcol = min(first_o + col, out_dim - 1u);
            wreg[s] = *reinterpret_cast<const uint4 *>(weight + (unsigned long long)gcol * in_dim + k0 + part * 8u);
        }
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, k4 = (idx & 15u) * 4u;
            xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
        }
    };
    auto store = [&]() {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
            const bool live = first_o + col < out_dim;
            *reinterpret_cast<uint4 *>(wt + col * LDW + part * 8u) = live ? wreg[s] : make_uint4(0, 0, 0, 0);
        }
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, r = idx >> 4, k4 = (idx & 15u) * 4u;
            __nv_bfloat162 lo = __floats2bfloat162_rn(xreg[s].x, xreg[s].y), hi = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
            __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
            dst[0] = lo; dst[1] = hi;
        }
    };
    load(0);
    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
        store();
        __syncthreads();
        if (k0 + BK < in_dim) load(k0 + BK);
        for (unsigned kk = 0; kk < BK; kk += 16u) {
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (wn + j * 16u) * LDW + kk, LDW);
            for (unsigned i = 0; i < 4u; ++i) {
                if (i >= row_frags) break;
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
                wmma::load_matrix_sync(a, xt + (i * 16u) * LDX + kk, LDX);
                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
            }
        }
        __syncthreads();
    }
    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    for (unsigned i = 0; i < row_frags; ++i) {
        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
        __syncwarp();
        for (unsigned e = lane; e < 512u; e += 32u) {
            const unsigned r = i * 16u + (e >> 5), c = wn + (e & 31u);
            if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[e];
        }
        __syncwarp();
    }
}
__device__ __forceinline__ void cp_async16(void *smem, const void *gmem) {
    unsigned s = (unsigned)__cvta_generic_to_shared(smem);
    asm volatile("cp.async.cg.shared.global [%0], [%1], 16;\n" :: "r"(s), "l"(gmem));
}
__device__ __forceinline__ void cp_async_commit() { asm volatile("cp.async.commit_group;\n" ::); }
__device__ __forceinline__ void cp_async_wait1() { asm volatile("cp.async.wait_group 1;\n" ::); }
__device__ __forceinline__ void cp_async_wait0() { asm volatile("cp.async.wait_group 0;\n" ::); }
__device__ __forceinline__ void antfly_qmm_bf16_tile_staged(const float *input, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8;
    __shared__ __align__(128) unsigned char smem[2 * 128 * LDW * 2 + 64 * LDX * 2];
    __nv_bfloat16 *wt0 = reinterpret_cast<__nv_bfloat16 *>(smem);
    __nv_bfloat16 *wt1 = wt0 + 128 * LDW;
    __nv_bfloat16 *xt = wt1 + 128 * LDW;
    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    const unsigned wn = warp * 32u;
    const unsigned row_frags = (rows + 15u) >> 4;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    unsigned in_rows[8];
    for (unsigned s = 0; s < 8u; ++s) {
        const unsigned idx = tid + s * 128u, r = idx >> 4;
        in_rows[s] = ~0u;
        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    }
    auto issue_w = [&](__nv_bfloat16 *wt, unsigned k0) {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
            const unsigned gcol = min(first_o + col, out_dim - 1u);
            cp_async16(wt + col * LDW + part * 8u, weight + (unsigned long long)gcol * in_dim + k0 + part * 8u);
        }
        cp_async_commit();
    };
    float4 xreg[8];
    auto load_x = [&](unsigned k0) {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, k4 = (idx & 15u) * 4u;
            xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
        }
    };
    auto store_x = [&]() {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, r = idx >> 4, k4 = (idx & 15u) * 4u;
            __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
            dst[0] = __floats2bfloat162_rn(xreg[s].x, xreg[s].y); dst[1] = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
        }
    };
    issue_w(wt0, 0);
    load_x(0);
    unsigned stage = 0;
    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
        __nv_bfloat16 *wt = stage ? wt1 : wt0;
        const bool more = k0 + BK < in_dim;
        if (more) issue_w(stage ? wt0 : wt1, k0 + BK);
        store_x();
        if (more) cp_async_wait1(); else cp_async_wait0();
        __syncthreads();
        if (more) load_x(k0 + BK);
        for (unsigned kk = 0; kk < BK; kk += 16u) {
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (wn + j * 16u) * LDW + kk, LDW);
            for (unsigned i = 0; i < 4u; ++i) {
                if (i >= row_frags) break;
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
                wmma::load_matrix_sync(a, xt + (i * 16u) * LDX + kk, LDX);
                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
            }
        }
        __syncthreads();
        stage ^= 1u;
    }
    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    for (unsigned i = 0; i < row_frags; ++i) {
        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
        __syncwarp();
        for (unsigned e = lane; e < 512u; e += 32u) {
            const unsigned r = i * 16u + (e >> 5), c = wn + (e & 31u);
            if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[e];
        }
        __syncwarp();
    }
}
extern "C" __global__ void antfly_bf16_grouped_mm(const float *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[blockIdx.y];
    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
    antfly_qmm_bf16_tile(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 128u, tile.z, routes, tile.y, routes_per_input);
}
extern "C" __global__ void antfly_bf16_grouped_mm_staged(const float *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[blockIdx.y];
    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
    antfly_qmm_bf16_tile_staged(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 128u, tile.z, routes, tile.y, routes_per_input);
}
