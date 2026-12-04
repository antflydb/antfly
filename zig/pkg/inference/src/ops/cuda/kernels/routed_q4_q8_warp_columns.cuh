// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once

// GGUF Q4_0 stores a half scale followed by sixteen packed bytes. Each
// block starts on a two-byte boundary, including odd-numbered blocks.
static __device__ __forceinline__ float antfly_routed_q4_q8_dot_half_block(
    const unsigned char* weight, float input_scale, unsigned int iqs,
    int correction, int low0, int high0, int low1, int high1) {
    const unsigned short* words = reinterpret_cast<const unsigned short*>(weight + 2u + 4u * iqs);
    const unsigned int a = words[0] | (static_cast<unsigned int>(words[1]) << 16);
    const unsigned int b = words[2] | (static_cast<unsigned int>(words[3]) << 16);
    constexpr unsigned int mask = 0x0f0f0f0fu;
    int sum = __dp4a(static_cast<int>(a & mask), low0, correction);
    sum = __dp4a(static_cast<int>((a >> 4) & mask), high0, sum);
    sum = __dp4a(static_cast<int>(b & mask), low1, sum);
    sum = __dp4a(static_cast<int>((b >> 4) & mask), high1, sum);
    const float weight_scale = termite_half_to_float(*reinterpret_cast<const unsigned short*>(weight));
    return weight_scale * input_scale * static_cast<float>(sum);
}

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
            // Subtract the Q4 zero point once for all columns sharing this input.
            constexpr int ones = 0x01010101;
            int input_sum = __dp4a(q8_low0, ones, 0);
            input_sum = __dp4a(q8_low1, ones, input_sum);
            input_sum = __dp4a(q8_high0, ones, input_sum);
            const int correction = -8 * __dp4a(q8_high1, ones, input_sum);
#pragma unroll
            for (unsigned int c = 0; c < Columns; ++c) {
                const size_t offset = ((size_t)(column + c) * Blocks + block) * 18u;
                partial[c] = antfly_routed_q4_q8_dot_half_block(weight + offset, q8_d, iqs, correction, q8_low0, q8_high0, q8_low1, q8_high1);
                if constexpr (Paired)
                    second_partial[c] = antfly_routed_q4_q8_dot_half_block(second_weight + offset, q8_d, iqs, correction, q8_low0, q8_high0, q8_low1, q8_high1);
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
