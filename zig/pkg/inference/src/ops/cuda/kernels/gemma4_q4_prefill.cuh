// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <mma.h>
#include <type_traits>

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

static __device__ __forceinline__ void publish_prepared_bf16_wmma_f32(
    float* output, unsigned rows, unsigned columns, unsigned row, unsigned col,
    unsigned tid, unsigned warp,
    nvcuda::wmma::fragment<nvcuda::wmma::accumulator, 16, 16, 16, float>& accum
) {
    using namespace nvcuda::wmma;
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
    publish_prepared_bf16_wmma_f32(output, rows, columns, row, col, tid, warp, accum);
}

// Read the two nibbles of every packed byte together and transpose a bounded
// scratch tile into contiguous output columns for the BF16 projector.
extern "C" __global__ void antfly_pack_q4_hmma_bf16_rows_transpose_n16(__nv_bfloat16* output, const unsigned char* packed,
                                      unsigned width, unsigned columns) {
    constexpr unsigned N = 16, threads = 256;
    __shared__ __nv_bfloat16 tile[N][33];
    const unsigned row_blocks = width / 32;
    const unsigned first = blockIdx.x * N, k_base = blockIdx.y * 32;
    const unsigned plane_size = columns * row_blocks * 2;
    for (unsigned i = threadIdx.x; i < N * 16; i += threads) {
        const unsigned local_col = i / 16, k = i % 16;
        const unsigned col = first + local_col;
        if (col >= columns) continue;
        const unsigned index = col * row_blocks + blockIdx.y;
        const float scale = __half2float(termite_half_from_le(packed + index * 2));
        const unsigned packed_values = packed[plane_size + index * 16 + k];
        tile[local_col][k] = __float2bfloat16_rn(float(int(packed_values & 15) - 8) * scale);
        tile[local_col][k + 16] = __float2bfloat16_rn(float(int(packed_values >> 4) - 8) * scale);
    }
    __syncthreads();
    for (unsigned i = threadIdx.x; i < N * 32; i += threads) {
        const unsigned col = first + i % N, k = i / N;
        if (col < columns)
            output[(k_base + k) * columns + col] = tile[i % N][k];
    }
}

// Fill the next operand tile while each warp updates its output fragments.
template<unsigned RowTiles, unsigned ColTiles, bool PackQ4 = false>
static __device__ __forceinline__ void project_prepared_bf16_wmma_async(float *output, const __nv_bfloat16 *input,
    const __nv_bfloat16 *weight, const unsigned char *packed,
    unsigned rows, unsigned width, unsigned columns) {
    using namespace nvcuda::wmma;
    constexpr unsigned M = RowTiles * 32u, N = ColTiles * 64u, K = 32u;
    constexpr unsigned threads = 256u, copy_elements = 8u;
    const unsigned tid = threadIdx.x, warp = tid / 32u;
    const unsigned mb = blockIdx.y * M, nb = blockIdx.x * N;
    const unsigned warp_row = (warp % 2u) * 16u;
    const unsigned warp_col = (warp / 2u) * 16u;
    const unsigned padded_rows = (rows + 15u) / 16u * 16u;
    __shared__ __align__(32) __nv_bfloat16 staged_a[2][M * K], staged_b[2][K * N];

    auto copy_async = [](void *destination, const void *source, bool present) {
        const unsigned address = static_cast<unsigned>(__cvta_generic_to_shared(destination));
        const unsigned bytes = present ? 16u : 0u;
        asm volatile("cp.async.ca.shared.global [%0], [%1], 16, %2;"
                     :: "r"(address), "l"(source), "r"(bytes) : "memory");
    };
    auto stage = [&](unsigned k, unsigned index) {
        for (unsigned i = tid * copy_elements; i < M * K; i += threads * copy_elements) {
            const unsigned token = mb + i / K, position = k + i % K;
            const bool present = token < padded_rows && position < width;
            copy_async(staged_a[index] + i, present ? input + token * width + position : input, present);
        }
        if constexpr (PackQ4) {
            // Q4 values are stored in a separate plane from the exact half scales.
            // Each lane expands eight low and eight high nibbles into aligned
            // column-major shared vectors consumed by the same BF16 MMA steps.
            const unsigned blocks_per_column = width / 32u;
            const unsigned scale_bytes = columns * blocks_per_column * 2u;
            struct alignas(16) Bf16Vector { __nv_bfloat162 pair[4]; };
            for (unsigned group = tid; group < N * 2u; group += threads) {
                const unsigned tile_column = group / 2u;
                const unsigned feature = nb + tile_column;
                const unsigned offset = group % 2u * 8u;
                float scale = 0.0f;
                unsigned long long codes = 0ull;
                if (feature < columns) {
                    const unsigned block = feature * blocks_per_column + k / 32u;
                    scale = __half2float(termite_half_from_le(packed + 2u * block));
                    const auto* values = reinterpret_cast<const unsigned long long*>(
                        packed + scale_bytes + 16u * block + offset);
                    codes = *values;
                }
                Bf16Vector low{}, high{};
                #pragma unroll
                for (unsigned i = 0; i < 4u; ++i) {
                    const unsigned q0 = static_cast<unsigned>(codes >> (16u*i));
                    const unsigned q1 = q0 >> 8u;
                    low.pair[i] = __floats2bfloat162_rn((float(int(q0 & 15u) - 8) * scale),
                        (float(int(q1 & 15u) - 8) * scale));
                    high.pair[i] = __floats2bfloat162_rn((float(int((q0 >> 4u) & 15u) - 8) * scale),
                        (float(int((q1 >> 4u) & 15u) - 8) * scale));
                }
                auto* dst = staged_b[index] + tile_column * K + offset;
                *reinterpret_cast<Bf16Vector*>(dst) = low;
                *reinterpret_cast<Bf16Vector*>(dst + 16u) = high;
            }
        } else {
            for (unsigned i = tid * copy_elements; i < K * N; i += threads * copy_elements) {
                const unsigned position = k + i / N, feature = nb + i % N;
                const bool present = position < width && feature < columns;
                copy_async(staged_b[index] + i, present ? weight + position * columns + feature : weight, present);
            }
        }
        asm volatile("cp.async.commit_group;" ::: "memory");
    };

    using WeightLayout = std::conditional_t<PackQ4, col_major, row_major>;
    fragment<accumulator,16,16,16,float> accum[RowTiles][ColTiles];
    #pragma unroll
    for (unsigned m = 0; m < RowTiles; ++m) {
        #pragma unroll
        for (unsigned n = 0; n < ColTiles; ++n)
            fill_fragment(accum[m][n], 0.0f);
    }
    stage(0, 0);
    asm volatile("cp.async.wait_group 0;" ::: "memory");
    __syncthreads();
    unsigned index = 0;
    for (unsigned k = 0; k < width; k += K) {
        if (k + K < width) stage(k + K, 1u - index);
        #pragma unroll
        for (unsigned step = 0; step < K; step += 16u) {
            fragment<matrix_a,16,16,16,__nv_bfloat16,row_major> a[RowTiles];
            fragment<matrix_b,16,16,16,__nv_bfloat16,WeightLayout> b[ColTiles];
            #pragma unroll
            for (unsigned m = 0; m < RowTiles; ++m)
                load_matrix_sync(a[m], staged_a[index] + (warp_row + m * 32u) * K + step, K);
            #pragma unroll
            for (unsigned n = 0; n < ColTiles; ++n) {
                const unsigned column = warp_col + n * 64u;
                if constexpr (PackQ4)
                    load_matrix_sync(b[n], staged_b[index] + column * K + step, K);
                else
                    load_matrix_sync(b[n], staged_b[index] + step * N + column, N);
            }
            #pragma unroll
            for (unsigned m = 0; m < RowTiles; ++m) {
                #pragma unroll
                for (unsigned n = 0; n < ColTiles; ++n)
                    mma_sync(accum[m][n], a[m], b[n], accum[m][n]);
            }
        }
        if (k + K < width) {
            asm volatile("cp.async.wait_group 0;" ::: "memory");
            __syncthreads();
        }
        index = 1u - index;
    }
    #pragma unroll
    for (unsigned m = 0; m < RowTiles; ++m) {
        #pragma unroll
        for (unsigned n = 0; n < ColTiles; ++n) {
            publish_prepared_bf16_wmma_f32(output, rows, columns,
                mb + warp_row + m * 32u, nb + warp_col + n * 64u, tid, warp, accum[m][n]);
            if constexpr (RowTiles * ColTiles > 1) __syncwarp();
        }
    }
}

extern "C" __global__ void antfly_linear_prepared_bf16_wmma_m32_n64_k32_async_f32(
    float* output, const __nv_bfloat16* input, const __nv_bfloat16* weight,
    unsigned rows, unsigned width, unsigned columns
) {
    project_prepared_bf16_wmma_async<1, 1>(output, input, weight, nullptr, rows, width, columns);
}

// Share each loaded A or B fragment across two chronological FP32 chains.
// Each warp owns a 2x2 grid of independent 16x16 output fragments.
extern "C" __global__ void antfly_linear_prepared_bf16_wmma_m64_n128_k32_async_f32(
    float* output, const __nv_bfloat16* input, const __nv_bfloat16* weight,
    unsigned rows, unsigned width, unsigned columns
) {
    project_prepared_bf16_wmma_async<2, 2>(output, input, weight, nullptr, rows, width, columns);
}

// Read Q4 codes and scales directly into BF16 shared tiles.
extern "C" __global__ void antfly_linear_q4_0_bf16_wmma_m64_n128_k32_async_f32(
    float* output, const __nv_bfloat16* input, const unsigned char* packed,
    unsigned rows, unsigned width, unsigned columns
) {
    project_prepared_bf16_wmma_async<2, 2, true>(output, input, nullptr, packed, rows, width, columns);
}
#endif
