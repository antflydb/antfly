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
template <bool Bf16In>
__device__ __forceinline__ void antfly_qmm_bf16_tile_paired(const void *input_v, const __nv_bfloat16 *weight, float *output, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8, T = 256;
    __shared__ __align__(128) unsigned char smem[128 * LDW * 2 + 128 * LDX * 2];
    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    __nv_bfloat16 *xt = wt + 128 * LDW;
    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    const unsigned wm = warp >> 2, wn = (warp & 3u) * 32u;
    const unsigned my_rows = rows > wm * 64u ? min(64u, rows - wm * 64u) : 0u;
    const unsigned row_frags = (my_rows + 15u) >> 4;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    #pragma unroll
    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    // Weights: 128 columns x 64 k = 1024 uint4, 4 a thread; inputs: 128 rows x 16 float4, 8 a thread.
    uint4 wreg[4];
    float4 xreg[8];
    uint2 xbreg[8];
    unsigned in_rows[8];
    #pragma unroll
    for (unsigned s = 0; s < 8u; ++s) {
        const unsigned idx = tid + s * T, r = idx >> 4;
        in_rows[s] = ~0u;
        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    }
    auto load = [&](unsigned k0) {
        #pragma unroll
        for (unsigned s = 0; s < 4u; ++s) {
            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
            const unsigned gcol = min(first_o + col, out_dim - 1u);
            wreg[s] = *reinterpret_cast<const uint4 *>(weight + (unsigned long long)gcol * in_dim + k0 + part * 8u);
        }
        #pragma unroll
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * T, k4 = (idx & 15u) * 4u;
            if (Bf16In) {
                const __nv_bfloat16 *input = reinterpret_cast<const __nv_bfloat16 *>(input_v);
                xbreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const uint2 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_uint2(0u, 0u);
            } else {
                const float *input = reinterpret_cast<const float *>(input_v);
                xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
            }
        }
    };
    auto store = [&]() {
        #pragma unroll
        for (unsigned s = 0; s < 4u; ++s) {
            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
            const bool live = first_o + col < out_dim;
            *reinterpret_cast<uint4 *>(wt + col * LDW + part * 8u) = live ? wreg[s] : make_uint4(0, 0, 0, 0);
        }
        #pragma unroll
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * T, r = idx >> 4, k4 = (idx & 15u) * 4u;
            if (Bf16In) {
                *reinterpret_cast<uint2 *>(xt + r * LDX + k4) = xbreg[s];
            } else {
                __nv_bfloat162 lo = __floats2bfloat162_rn(xreg[s].x, xreg[s].y), hi = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
                __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
                dst[0] = lo; dst[1] = hi;
            }
        }
    };
    load(0);
    #pragma unroll
    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
        store();
        __syncthreads();
        if (k0 + BK < in_dim) load(k0 + BK);
        #pragma unroll
        for (unsigned kk = 0; kk < BK; kk += 16u) {
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
            #pragma unroll
            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (wn + j * 16u) * LDW + kk, LDW);
            #pragma unroll
            for (unsigned i = 0; i < 4u; ++i) {
                if (i >= row_frags) break;
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
                wmma::load_matrix_sync(a, xt + (wm * 64u + i * 16u) * LDX + kk, LDX);
                #pragma unroll
                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
            }
        }
        __syncthreads();
    }
    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    #pragma unroll
    for (unsigned i = 0; i < row_frags; ++i) {
        #pragma unroll
        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
        __syncwarp();
        #pragma unroll
        for (unsigned e = lane; e < 512u; e += 32u) {
            const unsigned r = wm * 64u + i * 16u + (e >> 5), c = wn + (e & 31u);
            if (r < rows && first_o + c < out_dim) output[(unsigned long long)routes[start + r] * out_dim + first_o + c] = ct[e];
        }
        __syncwarp();
    }
}
__device__ __forceinline__ float antfly_ex2_approx_ftz_f32(float x) { float y; asm("ex2.approx.ftz.f32 %0, %1;" : "=f"(y) : "f"(x)); return y; }
__device__ __forceinline__ float antfly_rcp_approx_ftz_f32(float x) { float y; asm("rcp.approx.ftz.f32 %0, %1;" : "=f"(y) : "f"(x)); return y; }
__device__ __forceinline__ float antfly_gelu_tanh_contracted_f32(float x) {
    const float half = __fmul_rn(x, 0.5f);
    const float cubic = __fmul_rn(x, __fmul_rn(x, __int_as_float(0x3D372713)));
    const float u = __fmul_rn(__fmaf_rn(x, cubic, x), __int_as_float(0x3F4C422A));
    const float a = fabsf(u);
    const float r = antfly_rcp_approx_ftz_f32(__fadd_rn(antfly_ex2_approx_ftz_f32(__fmul_rn(a, __int_as_float(0x4038AA3B))), 1.0f));
    const float wide = copysignf(a >= __int_as_float(0x41102CB4) ? 1.0f : __fmaf_rn(r, -2.0f, 1.0f), u);
    const float u2 = __fmul_rn(u, u);
    float p = __fmaf_rn(__int_as_float(0x3C80F082), u2, __int_as_float(0xBD563CAE));
    p = __fmaf_rn(p, u2, __int_as_float(0x3E085941));
    p = __fmaf_rn(p, u2, __int_as_float(0xBEAAA9ED));
    p = __fmaf_rn(p, u2, 0.0f);
    const float narrow = __fmaf_rn(p, u, u);
    return __fmul_rn(half, __fadd_rn(a >= __int_as_float(0x3F19999A) ? wide : narrow, 1.0f));
}
__device__ __forceinline__ float antfly_route_activation_contracted(float g, unsigned kind) {
    if (kind == 2u) return g / (1.0f + __expf(-g));
    return antfly_gelu_tanh_contracted_f32(g);
}
__device__ __forceinline__ void antfly_qmm_bf16_tile_paired_gated(const float *input, const __nv_bfloat16 *gate_w, const __nv_bfloat16 *up_w, __nv_bfloat16 *output, unsigned in_dim, unsigned inter,
        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input, unsigned activation) {
    using namespace nvcuda;
    constexpr unsigned BK = 64, LDW = BK + 8, LDX = BK + 8, T = 256;
    __shared__ __align__(128) unsigned char smem[128 * LDW * 2 + 128 * LDX * 2];
    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    __nv_bfloat16 *xt = wt + 128 * LDW;
    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    const unsigned wm = warp >> 2, wn = (warp & 3u) * 16u;
    const unsigned my_rows = rows > wm * 64u ? min(64u, rows - wm * 64u) : 0u;
    const unsigned row_frags = (my_rows + 15u) >> 4;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[4][2];
    #pragma unroll
    for (int i = 0; i < 4; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    // Weights: 64 gate then 64 up rows x 64 k = 1024 uint4, 4 a thread; inputs: 128 rows x 16 float4, 8 a thread.
    uint4 wreg[4];
    float4 xreg[8];
    unsigned in_rows[8];
    #pragma unroll
    for (unsigned s = 0; s < 8u; ++s) {
        const unsigned idx = tid + s * T, r = idx >> 4;
        in_rows[s] = ~0u;
        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    }
    auto load = [&](unsigned k0) {
        #pragma unroll
        for (unsigned s = 0; s < 4u; ++s) {
            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
            const __nv_bfloat16 *w = col < 64u ? gate_w : up_w;
            const unsigned gcol = min(first_o + (col & 63u), inter - 1u);
            wreg[s] = *reinterpret_cast<const uint4 *>(w + (unsigned long long)gcol * in_dim + k0 + part * 8u);
        }
        #pragma unroll
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * T, k4 = (idx & 15u) * 4u;
            xreg[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(input + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
        }
    };
    auto store = [&]() {
        #pragma unroll
        for (unsigned s = 0; s < 4u; ++s) {
            const unsigned idx = tid + s * T, col = idx >> 3, part = idx & 7u;
            const bool live = first_o + (col & 63u) < inter;
            *reinterpret_cast<uint4 *>(wt + col * LDW + part * 8u) = live ? wreg[s] : make_uint4(0, 0, 0, 0);
        }
        #pragma unroll
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * T, r = idx >> 4, k4 = (idx & 15u) * 4u;
            __nv_bfloat162 lo = __floats2bfloat162_rn(xreg[s].x, xreg[s].y), hi = __floats2bfloat162_rn(xreg[s].z, xreg[s].w);
            __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
            dst[0] = lo; dst[1] = hi;
        }
    };
    load(0);
    #pragma unroll
    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
        store();
        __syncthreads();
        if (k0 + BK < in_dim) load(k0 + BK);
        #pragma unroll
        for (unsigned kk = 0; kk < BK; kk += 16u) {
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[2];
            #pragma unroll
            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + (j * 64u + wn) * LDW + kk, LDW);
            #pragma unroll
            for (unsigned i = 0; i < 4u; ++i) {
                if (i >= row_frags) break;
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
                wmma::load_matrix_sync(a, xt + (wm * 64u + i * 16u) * LDX + kk, LDX);
                #pragma unroll
                for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a, b[j], acc[i][j]);
            }
        }
        __syncthreads();
    }
    float *ct = reinterpret_cast<float *>(smem) + warp * (16 * 32);
    #pragma unroll
    for (unsigned i = 0; i < row_frags; ++i) {
        #pragma unroll
        for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct + j * 16, acc[i][j], 32, wmma::mem_row_major);
        __syncwarp();
        #pragma unroll
        for (unsigned e = lane; e < 256u; e += 32u) {
            const unsigned r = wm * 64u + i * 16u + (e >> 4), c = e & 15u;
            const float g = ct[(e >> 4) * 32u + c], u = ct[(e >> 4) * 32u + 16u + c];
            if (r < rows && first_o + wn + c < inter) output[(unsigned long long)routes[start + r] * inter + first_o + wn + c] = __float2bfloat16_rn(__fmul_rn(antfly_route_activation_contracted(g, activation), u));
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
__device__ __forceinline__ float antfly_route_activation(float g, unsigned kind) {
    if (kind == 2u) return g / (1.0f + __expf(-g));
    const float c = 0.7978845608028654f;
    return 0.5f * g * (1.0f + tanhf(c * (g + 0.044715f * g * g * g)));
}
// 64-row tile over two 64-column weight blocks, staged by cp.async in two
// stages; input rows F32 or BF16. Gated: the same columns of the gate and
// the up matrix, written as act(gate) * up. Otherwise 128 adjacent
// columns of one matrix, written as route_weight * row. BF16 route rows.
template <bool Gated, bool Bf16In>
__device__ __forceinline__ void antfly_qmm_bf16_fused_tile(const void *input_v, const __nv_bfloat16 *w0, const __nv_bfloat16 *w1, __nv_bfloat16 *output,
        const float *route_weights, unsigned activation, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    constexpr unsigned BK = 64, BN = 64, LDW = BK + 8, LDX = BK + 8;
    constexpr int MATS = 2;
    __shared__ __align__(128) unsigned char smem[2 * MATS * BN * LDW * 2 + 64 * LDX * 2];
    __nv_bfloat16 *wt = reinterpret_cast<__nv_bfloat16 *>(smem);
    __nv_bfloat16 *xt = wt + 2 * MATS * BN * LDW;
    const unsigned tid = threadIdx.x, warp = tid >> 5u, lane = tid & 31u;
    const unsigned wn = warp * 16u;
    const unsigned row_frags = (rows + 15u) >> 4;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[MATS][4];
    for (int m = 0; m < MATS; ++m) for (int i = 0; i < 4; ++i) wmma::fill_fragment(acc[m][i], 0.0f);
    unsigned in_rows[8];
    for (unsigned s = 0; s < 8u; ++s) {
        const unsigned idx = tid + s * 128u, r = idx >> 4;
        in_rows[s] = ~0u;
        if (r < rows) { const unsigned route = routes[start + r]; in_rows[s] = routes_per_input != 0u ? route / routes_per_input : route; }
    }
    auto issue_w = [&](unsigned stage, unsigned k0) {
        for (int m = 0; m < MATS; ++m) {
            const __nv_bfloat16 *w = Gated && m == 1 ? w1 : w0;
            const unsigned base = first_o + (Gated ? 0u : (unsigned)m * BN);
            __nv_bfloat16 *dst = wt + (stage * MATS + m) * BN * LDW;
            for (unsigned s = 0; s < 4u; ++s) {
                const unsigned idx = tid + s * 128u, col = idx >> 3, part = idx & 7u;
                const unsigned gcol = min(base + col, out_dim - 1u);
                cp_async16(dst + col * LDW + part * 8u, w + (unsigned long long)gcol * in_dim + k0 + part * 8u);
            }
        }
        cp_async_commit();
    };
    float4 xf[8];
    uint2 xb[8];
    auto load_x = [&](unsigned k0) {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, k4 = (idx & 15u) * 4u;
            if (Bf16In) {
                const __nv_bfloat16 *in = reinterpret_cast<const __nv_bfloat16 *>(input_v);
                xb[s] = in_rows[s] != ~0u ? *reinterpret_cast<const uint2 *>(in + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_uint2(0u, 0u);
            } else {
                const float *in = reinterpret_cast<const float *>(input_v);
                xf[s] = in_rows[s] != ~0u ? *reinterpret_cast<const float4 *>(in + (unsigned long long)in_rows[s] * in_dim + k0 + k4) : make_float4(0.f, 0.f, 0.f, 0.f);
            }
        }
    };
    auto store_x = [&]() {
        for (unsigned s = 0; s < 8u; ++s) {
            const unsigned idx = tid + s * 128u, r = idx >> 4, k4 = (idx & 15u) * 4u;
            if (Bf16In) {
                *reinterpret_cast<uint2 *>(xt + r * LDX + k4) = xb[s];
            } else {
                __nv_bfloat162 *dst = reinterpret_cast<__nv_bfloat162 *>(xt + r * LDX + k4);
                dst[0] = __floats2bfloat162_rn(xf[s].x, xf[s].y); dst[1] = __floats2bfloat162_rn(xf[s].z, xf[s].w);
            }
        }
    };
    issue_w(0, 0);
    load_x(0);
    unsigned stage = 0;
    for (unsigned k0 = 0; k0 < in_dim; k0 += BK) {
        const bool more = k0 + BK < in_dim;
        if (more) issue_w(stage ^ 1u, k0 + BK);
        store_x();
        if (more) cp_async_wait1(); else cp_async_wait0();
        __syncthreads();
        if (more) load_x(k0 + BK);
        for (unsigned kk = 0; kk < BK; kk += 16u) {
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> b[MATS];
            for (int m = 0; m < MATS; ++m) wmma::load_matrix_sync(b[m], wt + (stage * MATS + m) * BN * LDW + wn * LDW + kk, LDW);
            for (unsigned i = 0; i < 4u; ++i) {
                if (i >= row_frags) break;
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> a;
                wmma::load_matrix_sync(a, xt + (i * 16u) * LDX + kk, LDX);
                for (int m = 0; m < MATS; ++m) wmma::mma_sync(acc[m][i], a, b[m], acc[m][i]);
            }
        }
        __syncthreads();
        stage ^= 1u;
    }
    float *ct = reinterpret_cast<float *>(smem) + warp * (MATS * 16 * 16);
    for (unsigned i = 0; i < row_frags; ++i) {
        for (int m = 0; m < MATS; ++m) wmma::store_matrix_sync(ct + m * 256, acc[m][i], 16, wmma::mem_row_major);
        __syncwarp();
        for (unsigned e = lane; e < 256u; e += 32u) {
            const unsigned r = i * 16u + (e >> 4), c = wn + (e & 15u);
            if (r >= rows) continue;
            const unsigned route = routes[start + r];
            if (Gated) {
                if (first_o + c < out_dim) output[(unsigned long long)route * out_dim + first_o + c] = __float2bfloat16_rn(antfly_route_activation(ct[e], activation) * ct[256 + e]);
            } else {
                const float weight = route_weights[route];
                for (int m = 0; m < MATS; ++m) {
                    const unsigned col = first_o + (unsigned)m * BN + c;
                    if (col < out_dim) output[(unsigned long long)route * out_dim + col] = __float2bfloat16_rn(ct[m * 256 + e] * weight);
                }
            }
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
extern "C" __global__ void antfly_bf16_grouped_gated_mm(const float *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned inter, unsigned activation, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= inter || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[blockIdx.y];
    const __nv_bfloat16 *gate = weight + (unsigned long long)tile.x * 2u * inter * in_dim;
    antfly_qmm_bf16_fused_tile<true, false>(input, gate, gate + (unsigned long long)inter * in_dim, output, nullptr, activation, in_dim, inter, blockIdx.x * 64u, tile.z, routes, tile.y, routes_per_input);
}
extern "C" __global__ void antfly_bf16_grouped_weighted_mm(const __nv_bfloat16 *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, const float *route_weights, unsigned in_dim, unsigned out_dim) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[blockIdx.y];
    const __nv_bfloat16 *w = weight + (unsigned long long)tile.x * out_dim * in_dim;
    antfly_qmm_bf16_fused_tile<false, true>(input, w, nullptr, output, route_weights, 0u, in_dim, out_dim, blockIdx.x * 128u, tile.z, routes, tile.y, 0u);
}
extern "C" __global__ void antfly_bf16_route_sum(const __nv_bfloat16 *rows, float *output, unsigned tokens, unsigned top_k, unsigned width) {
    const unsigned long long i = (unsigned long long)blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= (unsigned long long)tokens * width) return;
    const unsigned t = (unsigned)(i / width), c = (unsigned)(i % width);
    float sum = 0.0f;
    for (unsigned k = 0; k < top_k; ++k) sum += __bfloat162float(rows[((unsigned long long)t * top_k + k) * width + c]);
    output[i] = sum;
}
extern "C" __global__ void antfly_bf16_grouped_mm_paired(const float *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    const unsigned n = tile_count[0], y = blockIdx.y;
    if (y >= n || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[y];
    // The expert's first tile (the list is in ascending expert order): odd tiles of an expert are their pair's second half.
    unsigned lo = 0u, hi = y;
    while (lo < hi) { const unsigned mid = (lo + hi) >> 1; if (tiles[mid].x < tile.x) lo = mid + 1u; else hi = mid; }
    if (((y - lo) & 1u) != 0u) return;
    unsigned rows = tile.z;
    if (y + 1u < n) { const uint4 next = tiles[y + 1u]; if (next.x == tile.x && next.y == tile.y + tile.z && tile.z == 64u) rows += next.z; }
    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
    antfly_qmm_bf16_tile_paired<false>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 128u, rows, routes, tile.y, routes_per_input);
}
extern "C" __global__ void antfly_bf16_grouped_gated_mm_paired(const float *input, const __nv_bfloat16 *weight, __nv_bfloat16 *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned inter, unsigned activation, unsigned routes_per_input) {
    const unsigned n = tile_count[0], y = blockIdx.y;
    if (y >= n || blockIdx.x * 64u >= inter || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[y];
    unsigned lo = 0u, hi = y;
    while (lo < hi) { const unsigned mid = (lo + hi) >> 1; if (tiles[mid].x < tile.x) lo = mid + 1u; else hi = mid; }
    if (((y - lo) & 1u) != 0u) return;
    unsigned rows = tile.z;
    if (y + 1u < n) { const uint4 next = tiles[y + 1u]; if (next.x == tile.x && next.y == tile.y + tile.z && tile.z == 64u) rows += next.z; }
    const __nv_bfloat16 *gate = weight + (unsigned long long)tile.x * 2u * inter * in_dim;
    antfly_qmm_bf16_tile_paired_gated(input, gate, gate + (unsigned long long)inter * in_dim, output, in_dim, inter, blockIdx.x * 64u, rows, routes, tile.y, routes_per_input, activation);
}
extern "C" __global__ void antfly_bf16_grouped_mm_paired_bf16_input(const __nv_bfloat16 *input, const __nv_bfloat16 *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    const unsigned n = tile_count[0], y = blockIdx.y;
    if (y >= n || blockIdx.x * 128u >= out_dim || in_dim % 64u != 0u) return;
    const uint4 tile = tiles[y];
    // The expert's first tile (the list is in ascending expert order): odd tiles of an expert are their pair's second half.
    unsigned lo = 0u, hi = y;
    while (lo < hi) { const unsigned mid = (lo + hi) >> 1; if (tiles[mid].x < tile.x) lo = mid + 1u; else hi = mid; }
    if (((y - lo) & 1u) != 0u) return;
    unsigned rows = tile.z;
    if (y + 1u < n) { const uint4 next = tiles[y + 1u]; if (next.x == tile.x && next.y == tile.y + tile.z && tile.z == 64u) rows += next.z; }
    const __nv_bfloat16 *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * in_dim;
    antfly_qmm_bf16_tile_paired<true>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 128u, rows, routes, tile.y, routes_per_input);
}
