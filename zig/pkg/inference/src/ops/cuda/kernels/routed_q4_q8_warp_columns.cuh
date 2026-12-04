// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once

// Each warp owns consecutive output columns for one route. Reduce 16 input
// blocks per warp, then add those partials in the original CTA's warp order.
template<unsigned Blocks, unsigned Columns, bool Paired>
static __device__ __forceinline__ void antfly_routed_q4_q8_warp_columns(
    float* output, const unsigned char* input, const unsigned char* weight,
    const unsigned char* second_weight, unsigned int out_dim, unsigned int activation) {
    const unsigned int lane = threadIdx.x;
    const unsigned int column = (blockIdx.y * blockDim.y + threadIdx.y) * Columns;
    const unsigned int iqs = (lane & 1u) * 2u;
    float sums[Columns] = {};
    float second_sums[Columns] = {};
#pragma unroll
    for (unsigned int group = 0; group < (Blocks + 15u) / 16u; ++group) {
        const unsigned int block = group * 16u + lane / 2u;
        float partial[Columns] = {};
        float second_partial[Columns] = {};
        if (block < Blocks) {
            const unsigned char* q8_bp = input + block * 36u;
#include "q4_q8_half_block_load.cuh"
#pragma unroll
            for (unsigned int c = 0; c < Columns; ++c) {
                const size_t offset = ((size_t)(column + c) * Blocks + block) * 18u;
                partial[c] = termite_q4_0_q8_1_partial_mmvq2(weight + offset, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                if constexpr (Paired)
                    second_partial[c] = termite_q4_0_q8_1_partial_mmvq2(second_weight + offset, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
#pragma unroll
        for (unsigned int c = 0; c < Columns; ++c) {
            sums[c] += termite_warp_reduce_sum(partial[c]);
            if constexpr (Paired) second_sums[c] += termite_warp_reduce_sum(second_partial[c]);
        }
    }
    if (lane == 0u) {
#pragma unroll
        for (unsigned int c = 0; c < Columns; ++c) {
            float result = sums[c];
            if constexpr (Paired) result = termite_decoder_activation_f32(result, activation) * second_sums[c];
            output[(size_t)blockIdx.x * out_dim + column + c] = result;
        }
    }
}
