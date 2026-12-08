// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <mma.h>

// Reads the original GGUF blocks: no persistent repacked weight copy.
// Same 64x32 output tile, BF16 rounding and chronological 16-wide WMMA
// accumulation as termite_qtc_hmma_tile. Stage two K slices together and
// load weights along their contiguous K dimension. No persistent workspace.
// Launch: 256 threads, ceil(out_dim/32) x ceil(rows/64), in_dim % 32 == 0.
template <unsigned K = 32>
__device__ void antfly_gemma4_q4_0_bf16_raw(
    float* dst, const float* input, const unsigned char* packed,
    unsigned rows, unsigned in_dim, unsigned out_dim
) {
#if __CUDA_ARCH__ >= 800
    static_assert(K % 16 == 0 && K >= 16 && K <= 128, "invalid staging width");
    namespace wmma = nvcuda::wmma;
    const unsigned tid = threadIdx.x, warp = tid / 32;
    const unsigned row_base = blockIdx.y * 64, col_base = blockIdx.x * 32;
    const unsigned row_blocks = in_dim / 32;
    constexpr unsigned stride = K + 8;
    // The output tile is used only after every warp has finished reading A/B.
    __shared__ __align__(32) union {
        struct { __nv_bfloat16 a[64 * stride], b[32 * stride]; } inputs;
        float c[64 * 32];
    } storage;
    auto* a = storage.inputs.a;
    auto* b = storage.inputs.b;
    auto* c = storage.c;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc;
    wmma::fill_fragment(acc, 0.0f);
    for (unsigned base = 0; base < in_dim; base += K) {
        for (unsigned i = tid; i < 64 * K; i += 256) {
            const unsigned row = row_base + i / K, k = base + i % K;
            a[(i / K) * stride + i % K] = __float2bfloat16_rn(row < rows && k < in_dim ? input[size_t(row) * in_dim + k] : 0.0f);
        }
        for (unsigned i = tid; i < 32 * K; i += 256) {
            const unsigned col = col_base + i / K, k = base + i % K;
            float value = 0.0f;
            if (col < out_dim && k < in_dim) {
                const unsigned block = col * row_blocks + k / 32;
                const unsigned short scale = static_cast<unsigned short>(packed[size_t(block) * 18]) |
                    (static_cast<unsigned short>(packed[size_t(block) * 18 + 1]) << 8);
                const unsigned q = packed[size_t(block) * 18 + 2 + (k & 15)];
                value = float(int((k & 16) ? q >> 4 : q & 15) - 8) * __half2float(__ushort_as_half(scale));
            }
            b[(i / K) * stride + i % K] = __float2bfloat16_rn(value);
        }
        __syncthreads();
        // Do not accumulate zero-padded slices: an extra MMA can change -0.
        #pragma unroll
        for (unsigned slice = 0; slice < K; slice += 16) {
            if (base + slice < in_dim) {
                wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> af;
                wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> bf;
                wmma::load_matrix_sync(af, a + (warp & 3) * 16 * stride + slice, stride);
                wmma::load_matrix_sync(bf, b + (warp >> 2) * 16 * stride + slice, stride);
                wmma::mma_sync(acc, af, bf, acc);
            }
        }
        __syncthreads();
    }
    wmma::store_matrix_sync(c + (warp & 3) * 16 * 32 + (warp >> 2) * 16, acc, 32, wmma::mem_row_major);
    __syncthreads();
    for (unsigned i = tid; i < 64 * 32; i += 256) {
        const unsigned row = row_base + i / 32, col = col_base + i % 32;
        if (row < rows && col < out_dim) dst[size_t(row) * out_dim + col] = c[i];
    }
#endif
}

extern "C" __global__ void antfly_linear_gemma4_q4_0_bf16_raw(
    float* dst, const float* input, const unsigned char* packed,
    unsigned rows, unsigned in_dim, unsigned out_dim
) {
    antfly_gemma4_q4_0_bf16_raw<>(dst, input, packed, rows, in_dim, out_dim);
}

#if __CUDA_ARCH__ >= 1200
// Preserve the original BF16 roundings and K=16 accumulator updates while
// reading the prepared BF16 operands directly from device memory.
extern "C" __global__ void antfly_pack_q4_hmma_bf16_rows(__nv_bfloat16* weights, const unsigned char* packed,
                                     unsigned width, unsigned columns) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= width * columns) return;
    const unsigned column = i % columns;
    weights[i] = __float2bfloat16_rn(
        termite_q4_0_tc_value_at_f32(packed, columns, column, width / 32u, i / columns));
}

extern "C" __global__ void antfly_pack_padded_f32_bf16_rows(__nv_bfloat16* activations, const float* input,
                                     unsigned rows, unsigned padded_rows, unsigned width) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= padded_rows * width) return;
    activations[i] = __float2bfloat16_rn(i < rows * width ? input[i] : 0.0f);
}

extern "C" __global__ void antfly_linear_prepared_bf16_wmma_k16_f32(float* output, const __nv_bfloat16* input,
                                      const __nv_bfloat16* weights,
                                      unsigned rows, unsigned width, unsigned columns) {
    using namespace nvcuda::wmma;
    const unsigned warp = threadIdx.x / 32u;
    const unsigned row = blockIdx.y * 64u + (warp % 4u) * 16u;
    const unsigned column = blockIdx.x * 32u + (warp / 4u) * 16u;
    if (row >= rows) return;
    fragment<accumulator, 16, 16, 16, float> result;
    fill_fragment(result, 0.0f);
    for (unsigned k = 0; k < width; k += 16u) {
        fragment<matrix_a, 16, 16, 16, __nv_bfloat16, row_major> a;
        fragment<matrix_b, 16, 16, 16, __nv_bfloat16, row_major> b;
        load_matrix_sync(a, input + row * width + k, width);
        load_matrix_sync(b, weights + k * columns + column, columns);
        mma_sync(result, a, b, result);
    }
    if (row + 16u <= rows) {
        store_matrix_sync(output + row * columns + column, result, columns, mem_row_major);
    } else {
        __shared__ __align__(32) float tail[8][16*16];
        store_matrix_sync(tail[warp], result, 16u, mem_row_major);
        __syncwarp();
        for (unsigned i = threadIdx.x % 32u; i < (rows - row) * 16u; i += 32u) {
            output[(row + i / 16u) * columns + column + i % 16u] = tail[warp][i];
        }
    }
}

// A 32x64 tile shares its prepared input and weights across eight warps.
// Two chronological K=16 updates retain the direct-load schedule's FP32 order.
extern "C" __global__ void antfly_linear_prepared_bf16_wmma_m32_n64_k32_f32(
    float* output, const __nv_bfloat16* input, const __nv_bfloat16* weights,
    unsigned rows, unsigned width, unsigned columns
) {
    using namespace nvcuda::wmma;
    constexpr unsigned tile_rows = 32, tile_columns = 64, tile_k = 32, threads = 256;
    const unsigned tid = threadIdx.x, warp = tid / 32;
    const unsigned row_base = blockIdx.y * tile_rows;
    const unsigned col_base = blockIdx.x * tile_columns;
    const unsigned row = row_base + (warp % 2) * 16;
    const unsigned col = col_base + (warp / 2) * 16;
    const unsigned padded_rows = (rows + 15) / 16 * 16;
    __shared__ __align__(32) __nv_bfloat16 input_tile[tile_rows * tile_k];
    __shared__ __align__(32) __nv_bfloat16 weight_tile[tile_k * tile_columns];
    fragment<accumulator, 16, 16, 16, float> accum;
    fill_fragment(accum, 0.0f);
    for (unsigned k = 0; k < width; k += tile_k) {
        for (unsigned i = tid; i < tile_rows * tile_k; i += threads) {
            const unsigned source_row = row_base + i / tile_k;
            input_tile[i] = source_row < padded_rows ? input[source_row * width + k + i % tile_k]
                                                      : __float2bfloat16_rn(0.0f);
        }
        for (unsigned i = tid; i < tile_k * tile_columns; i += threads) {
            const unsigned source_col = col_base + i % tile_columns;
            weight_tile[i] = source_col < columns ? weights[(k + i / tile_columns) * columns + source_col]
                                                  : __float2bfloat16_rn(0.0f);
        }
        __syncthreads();
        #pragma unroll
        for (unsigned slice = 0; slice < tile_k; slice += 16) {
            fragment<matrix_a, 16, 16, 16, __nv_bfloat16, row_major> a;
            fragment<matrix_b, 16, 16, 16, __nv_bfloat16, row_major> b;
            load_matrix_sync(a, input_tile + (row - row_base) * tile_k + slice, tile_k);
            load_matrix_sync(b, weight_tile + slice * tile_columns + col - col_base, tile_columns);
            mma_sync(accum, a, b, accum);
        }
        __syncthreads();
    }
    if (row >= rows || col >= columns) return;
    if (row + 16 <= rows) {
        store_matrix_sync(output + row * columns + col, accum, columns, mem_row_major);
    } else {
        __shared__ __align__(32) float tail[8][16 * 16];
        store_matrix_sync(tail[warp], accum, 16, mem_row_major);
        __syncwarp();
        for (unsigned i = tid % 32; i < (rows - row) * 16; i += 32) {
            output[(row + i / 16) * columns + col + i % 16] = tail[warp][i];
        }
    }
}
#endif
