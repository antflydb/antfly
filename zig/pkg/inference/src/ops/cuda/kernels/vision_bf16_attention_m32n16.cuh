// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#include "wmma_tile_program.cuh"
// Shared head-64 WMMA online attention. Native kernel scope; no include guard.
// Callers retain entry ABI and launch bounds. Storage policies preserve each
// qualified F32/BF16 acquisition and publication boundary.
#ifndef ANTFLY_VISION_BF16_KEY_LIMIT
#define ANTFLY_VISION_BF16_KEY_LIMIT seq_len
#endif
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    constexpr unsigned int kThreads = 256u;
#ifdef ANTFLY_VISION_BF16_REVERSE_128
    // Reverse key tiles keep BF16 probability rounding relative to the
    // same running maximum as the 128-key FlashAttention schedule.
    constexpr unsigned int kQueryTile = 16u;
    constexpr unsigned int kKeyTile = 128u;
#else
    constexpr unsigned int kQueryTile = 32u;
    constexpr unsigned int kKeyTile = 16u;
#endif
    constexpr unsigned int kFragments = kKeyTile / 16u;
    constexpr unsigned int kHeadDim = 64u;
    constexpr float kNegInf = -3.402823466e+38f;
    if (seq_len == 0u || head_dim != kHeadDim || blockDim.x != kThreads) return;

    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int query_tiles = (seq_len + kQueryTile - 1u) / kQueryTile;
    const unsigned int block = blockIdx.x;
    const unsigned int query_tile = block % query_tiles;
    const unsigned int matrix = block / query_tiles;
    const unsigned int head = matrix % num_heads;
    const unsigned int b = matrix / num_heads;
    if (b >= batch) return;

    const unsigned int hidden = num_heads * kHeadDim;
    const unsigned int head_off = head * kHeadDim;
    const unsigned int query_start = query_tile * kQueryTile;
    constexpr float scale = 0.125f;

    __shared__ __align__(16) __nv_bfloat16 q_tile[kQueryTile * kHeadDim];
    // K is transposed to the [D, N] row-major layout expected by WMMA B.
    __shared__ __align__(16) __nv_bfloat16 k_tile[kHeadDim * kKeyTile];
#ifdef ANTFLY_VISION_BF16_REVERSE_128
    // All score fragments retire before V is staged in the same storage.
    __nv_bfloat16* const v_tile = k_tile;
#else
    __shared__ __align__(16) __nv_bfloat16 v_tile[kKeyTile * kHeadDim];
#endif
    __shared__ __align__(16) float scores[kQueryTile * kKeyTile];
    __shared__ __align__(16) __nv_bfloat16 probabilities[kQueryTile * kKeyTile];
    __shared__ __align__(16) float output[kQueryTile * kHeadDim];
    __shared__ float running_max[kQueryTile];
    __shared__ float running_sum[kQueryTile];
    __shared__ float row_alpha[kQueryTile];

    for (unsigned int index = tid; index < kQueryTile * kHeadDim; index += kThreads) {
        const unsigned int row = index / kHeadDim;
        const unsigned int d = index - row * kHeadDim;
        const unsigned int qi = query_start + row;
#ifdef ANTFLY_VISION_BF16_NATIVE_IO
        q_tile[index] = qi < seq_len ? q[(b * seq_len + qi) * hidden + head_off + d] : __float2bfloat16_rn(0.0f);
#else
        const float value = qi < seq_len ? q[(b * seq_len + qi) * hidden + head_off + d] : 0.0f;
        q_tile[index] = __float2bfloat16_rn(value);
#endif
        output[index] = 0.0f;
    }
    if (tid < kQueryTile) {
        running_max[tid] = kNegInf;
        running_sum[tid] = 0.0f;
    }
    __syncthreads();

    for (unsigned int offset = 0u; offset < ANTFLY_VISION_BF16_KEY_LIMIT; offset += kKeyTile) {
#ifdef ANTFLY_VISION_BF16_REVERSE_128
        const unsigned int key_start = ((seq_len - 1u) / kKeyTile) * kKeyTile - offset;
#else
        const unsigned int key_start = offset;
#endif
        for (unsigned int index = tid; index < kHeadDim * kKeyTile; index += kThreads) {
            const unsigned int d = index / kKeyTile;
            const unsigned int n = index - d * kKeyTile;
            const unsigned int ki = key_start + n;
#ifdef ANTFLY_VISION_BF16_NATIVE_IO
            k_tile[index] = ki < ANTFLY_VISION_BF16_KEY_LIMIT ? k[(b * seq_len + ki) * hidden + head_off + d] : __float2bfloat16_rn(0.0f);
            v_tile[n * kHeadDim + d] = ki < ANTFLY_VISION_BF16_KEY_LIMIT ? v[(b * seq_len + ki) * hidden + head_off + d] : __float2bfloat16_rn(0.0f);
#else
            const float kval = ki < ANTFLY_VISION_BF16_KEY_LIMIT ? k[(b * seq_len + ki) * hidden + head_off + d] : 0.0f;
            k_tile[index] = __float2bfloat16_rn(kval);
#ifndef ANTFLY_VISION_BF16_REVERSE_128
            v_tile[n * kHeadDim + d] = __float2bfloat16_rn(
                ki < ANTFLY_VISION_BF16_KEY_LIMIT ? v[(b * seq_len + ki) * hidden + head_off + d] : 0.0f
            );
#endif
#endif
        }
        __syncthreads();

        // Each warp publishes one 16x16 fragment.
        if (warp < (kQueryTile / 16u) * kFragments) {
            const unsigned int qr = (warp / kFragments) * 16u;
            const unsigned int kc = (warp % kFragments) * 16u;
            ANTFLY_CUDA_WMMA_DOT16_F32(
                __nv_bfloat16, wmma::row_major, kHeadDim,
                q_tile + qr * kHeadDim + d0, kHeadDim,
                k_tile + d0 * kKeyTile + kc, kKeyTile,
                scores + qr * kKeyTile + kc, kKeyTile)
        }
        __syncthreads();

#ifdef ANTFLY_VISION_BF16_REVERSE_128
        for (unsigned int index = tid; index < kKeyTile * kHeadDim; index += kThreads) {
            const unsigned int ki = key_start + index / kHeadDim;
            v_tile[index] = __float2bfloat16_rn(ki < seq_len ?
                v[(b * seq_len + ki) * hidden + head_off + index % kHeadDim] : 0.0f);
        }
#endif
        // One half-warp per row. Reduce across the entire key tile before
        // narrowing the probabilities for the tensor-core value product.
        #pragma unroll
        for (unsigned int group = 0u; group < kQueryTile / 16u; ++group) {
            const unsigned int lane_group = lane >> 4u;
            const unsigned int key_lane = lane & 15u;
            const unsigned int m = warp * (kQueryTile / 8u) + group * 2u + lane_group;
            const unsigned int qi = query_start + m;
            const unsigned int group_mask = lane_group == 0u ? 0x0000ffffu : 0xffff0000u;
            float values[kFragments];
            float tile_max = kNegInf;
            #pragma unroll
            for (unsigned int j = 0u; j < kFragments; ++j) {
                const unsigned int col = j * 16u + key_lane;
                values[j] = qi < seq_len && key_start + col < ANTFLY_VISION_BF16_KEY_LIMIT ?
                    scores[m * kKeyTile + col] * scale : kNegInf;
                tile_max = fmaxf(tile_max, values[j]);
            }
            #pragma unroll
            for (unsigned int offset = 8u; offset > 0u; offset >>= 1u) {
                tile_max = fmaxf(tile_max, __shfl_down_sync(group_mask, tile_max, offset));
            }
            const unsigned int leader = lane_group * 16u;
            tile_max = __shfl_sync(group_mask, tile_max, leader);
            const float old_max = running_max[m];
            const float next_max = fmaxf(old_max, tile_max);
            float correction = 0.0f;
            float tile_sum = 0.0f;
            #pragma unroll
            for (unsigned int j = 0u; j < kFragments; ++j) {
                const float score = values[j];
                // tile-codegen:begin attention.vision_online.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#ifdef ANTFLY_VISION_BF16_REVERSE_128
constexpr float log2e = 1.4426950408889634f;
const float alpha = old_max > kNegInf * 0.5f ? exp2f((old_max - next_max) * log2e) : 0.0f;
const float beta = score > kNegInf * 0.5f ? exp2f(score * log2e - next_max * log2e) : 0.0f;
#else
const float alpha = old_max > kNegInf * 0.5f ? expf(old_max - next_max) : 0.0f;
const float beta = score > kNegInf * 0.5f ? expf(score - next_max) : 0.0f;
#endif
// tile-codegen:end attention.vision_online.0 family
                correction = alpha;
                tile_sum += beta;
                probabilities[m * kKeyTile + j * 16u + key_lane] = __float2bfloat16_rn(beta);
            }
            const float alpha = correction;
            #pragma unroll
            for (unsigned int offset = 8u; offset > 0u; offset >>= 1u) {
                tile_sum += __shfl_down_sync(group_mask, tile_sum, offset);
            }
            tile_sum = __shfl_sync(group_mask, tile_sum, leader);
            if (key_lane == 0u) {
                running_max[m] = next_max;
                // tile-codegen:begin attention.vision_online.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
running_sum[m] = running_sum[m] * alpha + tile_sum;
// tile-codegen:end attention.vision_online.1 family
                row_alpha[m] = alpha;
            }
        }
        __syncthreads();

        for (unsigned int index = tid; index < kQueryTile * kHeadDim; index += kThreads) {
            output[index] *= row_alpha[index / kHeadDim];
        }
        __syncthreads();

        if (warp < (kQueryTile / 16u) * 4u) {
            const unsigned int row = (warp >> 2u) * 16u;
            const unsigned int col = (warp & 3u) * 16u;
            wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc;
            wmma::load_matrix_sync(acc, output + row * kHeadDim + col, kHeadDim, wmma::mem_row_major);
            ANTFLY_CUDA_WMMA_PV16_F32(
                unsigned int j = 0u; j < kKeyTile; j += 16u, __nv_bfloat16, acc,
                probabilities + row * kKeyTile + j, kKeyTile, v_tile + j * kHeadDim + col, kHeadDim)
            wmma::store_matrix_sync(output + row * kHeadDim + col, acc, kHeadDim, wmma::mem_row_major);
        }
        __syncthreads();
    }

    for (unsigned int index = tid; index < kQueryTile * kHeadDim; index += kThreads) {
        const unsigned int m = index / kHeadDim;
        const unsigned int d = index - m * kHeadDim;
        const unsigned int qi = query_start + m;
        if (qi < seq_len) {
            const float denom = running_sum[m];
#ifdef ANTFLY_VISION_BF16_NATIVE_IO
            dst[(b * seq_len + qi) * hidden + head_off + d] = __float2bfloat16_rn(denom > 0.0f ? output[index] / denom : 0.0f);
#else
            dst[(b * seq_len + qi) * hidden + head_off + d] = denom > 0.0f ? output[index] / denom : 0.0f;
#endif
        }
    }
#else
    (void)dst;
    (void)q;
    (void)k;
    (void)v;
    (void)batch;
    (void)seq_len;
    (void)num_heads;
    (void)head_dim;
#endif
#undef ANTFLY_VISION_BF16_NATIVE_IO
#undef ANTFLY_VISION_BF16_REVERSE_128

#undef ANTFLY_VISION_BF16_KEY_LIMIT
