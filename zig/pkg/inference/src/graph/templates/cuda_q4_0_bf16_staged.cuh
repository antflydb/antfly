// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <mma.h>

// Each warp accumulates chronological 16-wide BF16 WMMA products in FP32.
// The wider schedule reuses each A fragment across two output fragments.
template <unsigned K = 32, unsigned N = 32, bool VectorLoads = false>
__device__ void antfly_q4_0_bf16_staged(float* dst, const float* input, const unsigned char* packed, unsigned rows,
                                        unsigned in_dim, unsigned out_dim) {
#if __CUDA_ARCH__ >= 800
    static_assert(K % 16 == 0 && K >= 16 && K <= 128, "invalid staging width");
    static_assert(N == 32 || (VectorLoads && N == 64));
    namespace wmma = nvcuda::wmma;
    const unsigned tid = threadIdx.x, warp = tid / 32;
    const unsigned row_base = blockIdx.y * 64, col_base = blockIdx.x * N;
    const unsigned row_blocks = in_dim / 32, block_count = out_dim * row_blocks;
    constexpr unsigned stride = K + 8;
    // The output tile is used only after every warp has finished reading A/B.
    __shared__ __align__(32) union {
        struct {
            __nv_bfloat16 a[64 * stride], b[N * stride];
        } inputs;
        float c[64 * N];
    } storage;
    auto* a = storage.inputs.a;
    auto* b = storage.inputs.b;
    auto* c = storage.c;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[N / 32];
    for (unsigned n = 0; n < N / 32; n++)
        wmma::fill_fragment(acc[n], 0.0f);
    for (unsigned base = 0; base < in_dim; base += K) {
        // Each packed word supplies four low nibbles and four high nibbles.
        if constexpr (VectorLoads) {
            for (unsigned i = tid; i < 64 * K / 4; i += 256) {
                const unsigned lr = i / (K / 4), lk = (i % (K / 4)) * 4, row = row_base + lr, k = base + lk;
                float4 x = {};
                if (row < rows && k < in_dim)
                    x = *reinterpret_cast<const float4*>(input + size_t(row) * in_dim + k);
                auto* out = reinterpret_cast<__nv_bfloat162*>(a + lr * stride + lk);
                out[0] = __floats2bfloat162_rn(x.x, x.y);
                out[1] = __floats2bfloat162_rn(x.z, x.w);
            }
            for (unsigned i = tid; i < N * K / 8; i += 256) {
                const unsigned lc = i / (K / 8), quad = i % (K / 8), lk = quad / 4 * 32 + (quad % 4) * 4,
                               col = col_base + lc, k = base + lk;
                unsigned q = 0;
                float scale = 0;
                if (col < out_dim && k < in_dim) {
                    unsigned block = col * row_blocks + k / 32;
                    scale = __half2float(reinterpret_cast<const half*>(packed)[block]);
                    q = *reinterpret_cast<const unsigned*>(packed + size_t(block_count) * 2 + size_t(block) * 16 +
                                                           (k & 15));
                }
#pragma unroll
                for (unsigned nibble = 0; nibble < 2; nibble++) {
                    auto* out = reinterpret_cast<__nv_bfloat162*>(b + lc * stride + lk + nibble * 16);
                    unsigned w = q >> (nibble * 4);
                    out[0] =
                        __floats2bfloat162_rn(float(int(w & 15) - 8) * scale, float(int((w >> 8) & 15) - 8) * scale);
                    out[1] = __floats2bfloat162_rn(float(int((w >> 16) & 15) - 8) * scale,
                                                   float(int((w >> 24) & 15) - 8) * scale);
                }
            }
        } else {
            for (unsigned i = tid; i < 64 * K; i += 256) {
                const unsigned row = row_base + i / K, k = base + i % K;
                a[(i / K) * stride + i % K] =
                    __float2bfloat16_rn(row < rows && k < in_dim ? input[size_t(row) * in_dim + k] : 0.0f);
            }
            for (unsigned i = tid; i < 32 * K; i += 256) {
                const unsigned col = col_base + i / K, k = base + i % K;
                float value = 0.0f;
                if (col < out_dim && k < in_dim) {
                    const unsigned block = col * row_blocks + k / 32;
                    const unsigned short scale = static_cast<unsigned short>(packed[block * 2]) |
                                                 (static_cast<unsigned short>(packed[block * 2 + 1]) << 8);
                    const unsigned q = packed[size_t(block_count) * 2 + size_t(block) * 16 + (k & 15)];
                    value = float(int((k & 16) ? q >> 4 : q & 15) - 8) * __half2float(__ushort_as_half(scale));
                }
                b[(i / K) * stride + i % K] = __float2bfloat16_rn(value);
            }
        }
        __syncthreads();
// Do not accumulate zero-padded slices: an extra MMA can change -0.
#pragma unroll
        for (unsigned slice = 0; slice < K; slice += 16) {
            if (base + slice < in_dim) {
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> af;
                wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> bf;
                wmma::load_matrix_sync(af, a + (warp & 3) * 16 * stride + slice, stride);
#pragma unroll
                for (unsigned n = 0; n < N / 32; n++) {
                    wmma::load_matrix_sync(bf, b + (n * 32 + (warp >> 2) * 16) * stride + slice, stride);
                    wmma::mma_sync(acc[n], af, bf, acc[n]);
                }
            }
        }
        __syncthreads();
    }
#pragma unroll
    for (unsigned n = 0; n < N / 32; n++)
        wmma::store_matrix_sync(c + (warp & 3) * 16 * N + (warp >> 2) * 16 + n * 32, acc[n], N, wmma::mem_row_major);
    __syncthreads();
    for (unsigned i = tid; i < 64 * N; i += 256) {
        unsigned row = row_base + i / N, col = col_base + i % N;
        if (row < rows && col < out_dim)
            dst[size_t(row) * out_dim + col] = c[i];
    }
#endif
}

extern "C" __global__ void antfly_linear_q4_0_bf16_staged(float* dst, const float* input, const unsigned char* packed,
                                                          unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_q4_0_bf16_staged<>(dst, input, packed, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_bf16_staged_64x64(float* dst, const float* input,
                                                                const unsigned char* packed, unsigned rows,
                                                                unsigned in_dim, unsigned out_dim) {
    antfly_q4_0_bf16_staged<64, 64, true>(dst, input, packed, rows, in_dim, out_dim);
}
