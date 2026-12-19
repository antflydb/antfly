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

#include <cuda_fp16.h>
#include <mma.h>
__device__ __forceinline__ float antfly_qmm_half(const unsigned char *p) { return __half2float(__ushort_as_half((unsigned short)(p[0] | (p[1] << 8)))); }
struct antfly_qmm_q4_0 {
    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
        const unsigned col = tid & 63u, khalf = tid >> 6u;
        const unsigned char *block = weight + ((unsigned long long)min(first_o + col, out_dim - 1u) * (in_dim >> 5) + (k0 >> 5)) * 18u;
        const float d = antfly_qmm_half(block);
        for (unsigned j = 0; j < 16u; ++j) {
            const unsigned char b = block[2u + j];
            wt[(khalf * 16u + j) * 64u + col] = __float2half(d * (float(khalf != 0u ? (b >> 4) : (b & 15u)) - 8.0f));
        }
    }
};
__device__ __forceinline__ void antfly_qmm_q4_k_scale_min(const unsigned char *q, unsigned sub, float &sc, float &mn) {
    if (sub < 4u) { sc = float(q[sub] & 63u); mn = float(q[sub + 4u] & 63u); }
    else { sc = float((q[sub + 4u] & 15u) | ((q[sub - 4u] >> 6) << 4)); mn = float((q[sub + 4u] >> 4) | ((q[sub] >> 6) << 4)); }
}
struct antfly_qmm_q4_k {
    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
        const unsigned col = tid & 63u, khalf = tid >> 6u;
        const unsigned char *block = weight + ((unsigned long long)min(first_o + col, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 144u;
        const unsigned sub = (k0 & 255u) >> 5;
        float sc, mn; antfly_qmm_q4_k_scale_min(block + 4u, sub, sc, mn);
        const float d = antfly_qmm_half(block) * sc, m = antfly_qmm_half(block + 2u) * mn;
        const unsigned char *qs = block + 16u + (sub >> 1) * 32u + khalf * 16u;
        const bool hi = (sub & 1u) != 0u;
        for (unsigned j = 0; j < 16u; ++j) wt[(khalf * 16u + j) * 64u + col] = __float2half(d * float(hi ? (qs[j] >> 4) : (qs[j] & 15u)) - m);
    }
};
struct antfly_qmm_q6_k {
    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
        const unsigned col = tid & 63u, khalf = tid >> 6u, gcol = first_o + col;
        const unsigned char *block = weight + ((unsigned long long)min(gcol, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 210u;
        const unsigned v0 = (k0 & 255u) + khalf * 16u, n = v0 >> 7, k = (v0 >> 5) & 3u, l0 = v0 & 31u;
        const unsigned char *lo = block + 64u * n + (k & 1u) * 32u + l0, *hi = block + 128u + 32u * n + l0;
        const float d = antfly_qmm_half(block + 208u) * float((signed char)block[192u + 8u * n + l0 / 16u + 2u * k]);
        const unsigned lo_shift = (k >> 1) * 4u, hi_shift = 2u * k;
        for (unsigned j = 0; j < 16u; ++j) {
            const int q = int(((lo[j] >> lo_shift) & 15u) | (((hi[j] >> hi_shift) & 3u) << 4)) - 32;
            wt[(khalf * 16u + j) * 64u + col] = __float2half(gcol < out_dim ? d * float(q) : 0.0f);
        }
    }
};
template<typename F, bool Grouped>
__device__ __forceinline__ void antfly_qmm_tile(const float *input, const unsigned char *weight, float *output, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned first_r, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    __shared__ __align__(32) __half wt[32 * 64];
    __shared__ __align__(32) __half xt[64 * 32];
    __shared__ __align__(32) float ct[4][32 * 32];
    const unsigned tid = threadIdx.x, warp = tid >> 5u;
    const unsigned wm = (warp >> 1) * 32u, wn = (warp & 1u) * 32u;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[2][2];
    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    for (unsigned k0 = 0; k0 < in_dim; k0 += 32u) {
        F::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
        for (unsigned i = 0; i < 4u; ++i) {
            const unsigned idx = tid + i * 128u, r = idx >> 3, k4 = (idx & 7u) * 4u;
            float4 v = make_float4(0.0f, 0.0f, 0.0f, 0.0f);
            if (first_r + r < rows) {
                const unsigned in_row = Grouped ? (routes_per_input != 0u ? routes[start + first_r + r] / routes_per_input : routes[start + first_r + r]) : first_r + r;
                v = *reinterpret_cast<const float4 *>(input + (unsigned long long)in_row * in_dim + k0 + k4);
            }
            __half *dst = xt + r * 32u + k4;
            dst[0] = __float2half(v.x); dst[1] = __float2half(v.y); dst[2] = __float2half(v.z); dst[3] = __float2half(v.w);
        }
        __syncthreads();
        for (unsigned kk = 0; kk < 32u; kk += 16u) {
            wmma::fragment<wmma::matrix_a, 16, 16, 16, __half, wmma::row_major> a[2];
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __half, wmma::row_major> b[2];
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
        if (first_r + r < rows && first_o + c < out_dim) {
            const unsigned out_row = Grouped ? routes[start + first_r + r] : first_r + r;
            output[(unsigned long long)out_row * out_dim + first_o + c] = ct[warp][e];
        }
    }
}
extern "C" __global__ void antfly_q4_k_plane_f16(const unsigned char *weight, __half *plane, unsigned out_dim, unsigned in_dim) {
    __shared__ __align__(32) __half wt[32 * 64];
    const unsigned first_o = blockIdx.x * 64u, k0 = blockIdx.y * 32u, tid = threadIdx.x;
    if (in_dim == 0u || in_dim % 256u != 0u || first_o >= out_dim || k0 >= in_dim) return;
    antfly_qmm_q4_k::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
    __syncthreads();
    for (unsigned e = tid; e < 2048u; e += 128u) {
        const unsigned k = e >> 6, col = e & 63u;
        if (first_o + col < out_dim) plane[(unsigned long long)(first_o + col) * in_dim + k0 + k] = wt[e];
    }
}
extern "C" __global__ void antfly_q6_k_plane_f16(const unsigned char *weight, __half *plane, unsigned out_dim, unsigned in_dim) {
    __shared__ __align__(32) __half wt[32 * 64];
    const unsigned first_o = blockIdx.x * 64u, k0 = blockIdx.y * 32u, tid = threadIdx.x;
    if (in_dim == 0u || in_dim % 256u != 0u || first_o >= out_dim || k0 >= in_dim) return;
    antfly_qmm_q6_k::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
    __syncthreads();
    for (unsigned e = tid; e < 2048u; e += 128u) {
        const unsigned k = e >> 6, col = e & 63u;
        if (first_o + col < out_dim) plane[(unsigned long long)(first_o + col) * in_dim + k0 + k] = wt[e];
    }
}
