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
    const float weight_scale = antfly_half_to_float(*reinterpret_cast<const unsigned short*>(weight));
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
            sums[c] += antfly_device_warp_reduce_sum(partial[c]);
            if constexpr (Paired) second_sums[c] += antfly_device_warp_reduce_sum(second_partial[c]);
        }
    }
    if (lane == 0u) {
#pragma unroll
        for (unsigned int c = 0; c < Columns; ++c) {
            float result = sums[c];
            if constexpr (Paired) result = antfly_decoder_activation_precise_f32(result, activation) * second_sums[c];
            output[(size_t)blockIdx.x * out_dim + column + c] = result;
        }
    }
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
static __device__ __forceinline__ void routed_q4_q8_mma_word(int (&out)[4], uint32_t a0, uint32_t a1,
                                                              uint32_t a2, uint32_t a3, uint32_t packed) {
    uint32_t lo = __vsub4(packed & 0x0f0f0f0f, 0x08080808);
    uint32_t hi = __vsub4((packed >> 4) & 0x0f0f0f0f, 0x08080808);
    int zero = 0;
    asm volatile("mma.sync.aligned.m16n8k32.row.col.s32.s8.s8.s32 "
                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%10,%10,%10,%10};"
                 : "=r"(out[0]), "=r"(out[1]), "=r"(out[2]), "=r"(out[3])
                 : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(lo), "r"(hi), "r"(zero));
}
static __device__ __forceinline__ void routed_q4_q8_mma_s8(int (&out)[4], uint32_t a0, uint32_t a1,
                                                           uint32_t a2, uint32_t a3,
                                                           const unsigned char *weight) {
    // Q4_0 nibbles for K[0:16] and K[16:32] share the same byte.
    const unsigned short *words = (const unsigned short *)(weight + 2 + 4 * (threadIdx.x % 4));
    uint32_t packed = uint32_t(words[0]) | (uint32_t(words[1]) << 16);
    routed_q4_q8_mma_word(out, a0, a1, a2, a3, packed);
}
struct RoutedHalfBlockSums {
    float v[2][4];
};
template <unsigned First, unsigned Count>
static __device__ __forceinline__ RoutedHalfBlockSums
routed_q4_q8_half_block_tree(unsigned group, unsigned blocks, const unsigned char *input_low,
                             const unsigned char *input_high, const unsigned char *weight) {
    RoutedHalfBlockSums v = {};
    if constexpr (Count == 1) {
        constexpr unsigned reversed =
            ((First & 1) << 3) | ((First & 2) << 1) | ((First & 4) >> 1) | ((First & 8) >> 3);
        // Bit-reversed leaves reproduce the shuffle-down reduction of sixteen GGUF blocks.
        const unsigned k = group * 16 + reversed, lane_in_quad = threadIdx.x % 4;
        if (k >= blocks)
            return v;
        input_low += k * 36;
        input_high += k * 36;
        weight += k * 18;
        const uint32_t *a = (const uint32_t *)(input_low + 4), *b = (const uint32_t *)(input_high + 4);
        const uint32_t a0 = a[lane_in_quad], a1 = b[lane_in_quad], a2 = a[lane_in_quad + 4],
                       a3 = b[lane_in_quad + 4], mask = lane_in_quad < 2 ? ~0u : 0u;
        // A second MMA isolates the lanes of the original half-block DP4A sum.
        int full[4], first[4];
        routed_q4_q8_mma_s8(full, a0, a1, a2, a3, weight);
        routed_q4_q8_mma_s8(first, a0 & mask, a1 & mask, a2 & mask, a3 & mask, weight);
        const float d = antfly_half_to_float(*(const unsigned short *)weight);
        const float weight_scale_even = __shfl_sync(0xffffffff, d, lane_in_quad * 8),
                    weight_scale_odd = __shfl_sync(0xffffffff, d, lane_in_quad * 8 + 4);
        const float input_scale_low = antfly_half_to_float(*(const unsigned short *)input_low);
        const float input_scale_high = antfly_half_to_float(*(const unsigned short *)input_high);
#pragma unroll
        for (int j = 0; j < 4; j++) {
            const float scale = __fmul_rn((j & 1) ? weight_scale_odd : weight_scale_even,
                                          j >= 2 ? input_scale_high : input_scale_low);
            v.v[0][j] = __fmul_rn(scale, (float)first[j]);
            v.v[1][j] = __fmul_rn(scale, (float)(full[j] - first[j]));
        }
    } else {
        auto lhs =
            routed_q4_q8_half_block_tree<First, Count / 2>(group, blocks, input_low, input_high, weight);
        auto rhs = routed_q4_q8_half_block_tree<First + Count / 2, Count / 2>(group, blocks, input_low,
                                                                              input_high, weight);
#pragma unroll
        for (int h = 0; h < 2; h++) {
#pragma unroll
            for (int j = 0; j < 4; j++)
                v.v[h][j] = __fadd_rn(lhs.v[h][j], rhs.v[h][j]);
        }
    }
    return v;
}
template <bool Paired>
static __device__ __forceinline__ void
routed_q4_q8_mma_projection(float *out, const unsigned char *x, const unsigned char *bank,
                            const unsigned char *second, const unsigned *tiles, unsigned width,
                            unsigned columns, unsigned top_k, size_t expert_stride, size_t second_stride,
                            unsigned activation) {
    const unsigned lane = threadIdx.x, row = lane >> 2, lane_in_quad = lane % 4, tile = blockIdx.x;
    const unsigned first_column = (blockIdx.y * blockDim.y + threadIdx.y) * 8;
    if (first_column >= columns)
        return;
    const unsigned blocks = width / 32;

    const unsigned tag = tiles[tile * 16];
    if (tag == ~0u)
        return;
    const unsigned expert = tag & 255u;
    const unsigned tag_low = tiles[tile * 16 + row], tag_high = tiles[tile * 16 + row + 8];
    const unsigned route_low = tag_low == ~0u ? ~0u : tag_low >> 8,
                   route_high = tag_high == ~0u ? ~0u : tag_high >> 8;
    const unsigned char *input_low =
        x + (size_t)(route_low == ~0u ? 0 : (Paired ? route_low / top_k : route_low)) * blocks * 36;
    const unsigned char *input_high =
        x + (size_t)(route_high == ~0u ? 0 : (Paired ? route_high / top_k : route_high)) * blocks * 36;
    const unsigned char *w = bank + expert * expert_stride + (size_t)(first_column + row) * blocks * 18;
    float acc[4] = {}, up[4] = {};
    for (unsigned group = 0; group < (blocks + 15) / 16; group++) {
#pragma unroll
        for (unsigned part = 0; part < (Paired ? 2 : 1); part++) {
            const unsigned char *weight_block =
                part ? second + expert * second_stride + (size_t)(first_column + row) * blocks * 18 : w;
            RoutedHalfBlockSums partial =
                routed_q4_q8_half_block_tree<0, 16>(group, blocks, input_low, input_high, weight_block);
            float *result = part ? up : acc;
#pragma unroll
            for (unsigned j = 0; j < 4; j++)
                result[j] = __fadd_rn(result[j], __fadd_rn(partial.v[0][j], partial.v[1][j]));
        }
    }
#pragma unroll
    for (unsigned i = 0; i < 4; i++) {
        unsigned route = i < 2 ? route_low : route_high;
        if (route != ~0u)
            out[(size_t)route * columns + first_column + 2 * lane_in_quad + i % 2] =
                Paired ? antfly_decoder_activation_precise_f32(acc[i], activation) * up[i] : acc[i];
    }
}

// Eight adjacent Q4_0 columns share a 128-byte warp payload. Half scales
// follow the payload array, indexed by the same column tile and K block.
template <bool Paired>
static __device__ __forceinline__ void routed_q4_q8_plane_projection(
    float* out, const unsigned char* input, const unsigned char* bank, const unsigned char* up_bank,
    const unsigned* tiles, unsigned width, unsigned columns, unsigned top_k, size_t expert_stride,
    unsigned activation) {
    const unsigned lane = threadIdx.x, row = lane / 4, sub = lane % 4;
    const unsigned col = (blockIdx.y * blockDim.y + threadIdx.y) * 16;
    const unsigned* tags = tiles + blockIdx.x * 16;
    const unsigned first = tags[0];
    if (first == ~0u || col >= columns) return;
    const unsigned expert = first & 255u, blocks = width / 32;
    const unsigned tags2[2] = {tags[row], tags[row + 8]};
    const unsigned char* inputs[2];
    for (unsigned i = 0; i < 2; ++i) {
        const unsigned route = tags2[i] == ~0u ? 0u : tags2[i] >> 8;
        inputs[i] = input + (size_t)(Paired ? route / top_k : route) * blocks * 36;
    }
    float sums[Paired ? 2 : 1][2][4] = {};
    for (unsigned k = 0; k < blocks; ++k) {
        const unsigned char* xl = inputs[0] + k * 36;
        const unsigned char* xh = inputs[1] + k * 36;
        const uint32_t* al = reinterpret_cast<const uint32_t*>(xl + 4);
        const uint32_t* ah = reinterpret_cast<const uint32_t*>(xh + 4);
        const float dl = antfly_half_to_float(*reinterpret_cast<const unsigned short*>(xl));
        const float dh = antfly_half_to_float(*reinterpret_cast<const unsigned short*>(xh));
#pragma unroll
        for (unsigned tile = 0; tile < 2; ++tile) {
            const size_t tile_k = (size_t)(col / 8 + tile) * blocks + k;
#pragma unroll
            for (unsigned part = 0; part < (Paired ? 2u : 1u); ++part) {
                const unsigned char* plane = (part ? up_bank : bank) + expert * expert_stride;
                const uint32_t packed = reinterpret_cast<const uint32_t*>(plane)[tile_k * 32 + lane];
                const unsigned short* scales = reinterpret_cast<const unsigned short*>(plane + (size_t)columns * blocks * 16);
                const float d = antfly_half_to_float(scales[tile_k * 8 + row]);
                const float even = __shfl_sync(~0u, d, sub * 8), odd = __shfl_sync(~0u, d, sub * 8 + 4);
                int dot[4];
                routed_q4_q8_mma_word(dot, al[sub], ah[sub], al[sub + 4], ah[sub + 4], packed);
#pragma unroll
                for (unsigned j = 0; j < 4; ++j)
                    sums[part][tile][j] = __fmaf_rn(__fmul_rn((j & 1) ? odd : even, j >= 2 ? dh : dl),
                                                     (float)dot[j], sums[part][tile][j]);
            }
        }
    }
#pragma unroll
    for (unsigned tile = 0; tile < 2; ++tile) {
#pragma unroll
        for (unsigned j = 0; j < 4; ++j) {
            const unsigned tag = tags2[j / 2];
            if (tag == ~0u) continue;
            float v = sums[0][tile][j];
            if constexpr (Paired) v = antfly_decoder_activation_precise_f32(v, activation) * sums[1][tile][j];
            out[(size_t)(tag >> 8) * columns + col + tile * 8 + 2 * sub + j % 2] = v;
        }
    }
}
// R route tiles of one expert by C tiles of eight columns, on the GGUF
// blocks themselves. A warp reuses every activation fragment across its
// column tiles and every weight fragment across its route tiles, which pays
// for reading the nibbles and scales at their GGUF addresses. Each output
// is the packed-plane projection's sum: one integer MMA a K block, scaled
// by the row and column block scales and added in K order. R = 1 serves
// packets with at most a tile of routes an expert, where wider blocks
// would carry empty tiles.
template <bool Paired, unsigned C, unsigned R>
static __device__ __forceinline__ void routed_q4_q8_block_projection(
    float* out, const unsigned char* input, const unsigned char* bank, const unsigned char* up_bank,
    const unsigned* tiles, unsigned width, unsigned columns, unsigned top_k, size_t expert_stride,
    size_t up_stride, unsigned activation) {
    const unsigned lane = threadIdx.x, row = lane / 4, sub = lane % 4;
    const unsigned col = (blockIdx.y * blockDim.y + threadIdx.y) * 8 * C;
    const unsigned* tags = tiles + (size_t)blockIdx.x * 16 * R;
    const unsigned first = tags[0];
    if (first == ~0u || col >= columns) return;
    const unsigned expert = first & 255u, blocks = width / 32;
    unsigned tag[R][2];
    const unsigned char* inputs[R][2];
    bool live[R];
#pragma unroll
    for (unsigned r = 0; r < R; ++r) {
        // Routes fill an expert's slots in order, so an empty tile starts empty.
        live[r] = tags[r * 16] != ~0u;
#pragma unroll
        for (unsigned i = 0; i < 2; ++i) {
            tag[r][i] = tags[r * 16 + row + 8 * i];
            const unsigned route = tag[r][i] == ~0u ? 0u : tag[r][i] >> 8;
            inputs[r][i] = input + (size_t)(Paired ? route / top_k : route) * blocks * 36;
        }
    }
    const unsigned char* weights[Paired ? 2 : 1];
    weights[0] = bank + expert * expert_stride + (size_t)(col + row) * blocks * 18;
    if constexpr (Paired) weights[1] = up_bank + expert * up_stride + (size_t)(col + row) * blocks * 18;
    float sums[Paired ? 2 : 1][R][C][4] = {};
    // Two GGUF blocks are nine aligned words: a scale and sixteen nibble
    // bytes, twice. A lane reads one word of each block and takes the two
    // bytes that straddle its word from its neighbour. Eight blocks of
    // every column tile are read before any is multiplied, so each weight
    // line is consumed by one burst of loads instead of staying live across
    // seven K steps of every resident warp.
    constexpr unsigned Q = 8;
    for (unsigned k0 = 0; k0 < blocks; k0 += 2 * Q) {
        uint32_t w0[Paired ? 2 : 1][C][Q], w1[Paired ? 2 : 1][C][Q], w4[Paired ? 2 : 1][C][Q];
#pragma unroll
        for (unsigned c = 0; c < C; ++c) {
#pragma unroll
            for (unsigned part = 0; part < (Paired ? 2u : 1u); ++part) {
#pragma unroll
                for (unsigned q = 0; q < Q; ++q) {
                    w0[part][c][q] = w1[part][c][q] = w4[part][c][q] = 0u;
                    if (k0 + 2 * q >= blocks) continue;
                    const uint32_t* w = reinterpret_cast<const uint32_t*>(weights[part] + ((size_t)c * 8 * blocks + k0 + 2 * q) * 18);
                    w0[part][c][q] = w[sub];
                    w1[part][c][q] = w[5 + sub];
                    if (sub == 3) w4[part][c][q] = w[4];
                }
            }
        }
#pragma unroll
        for (unsigned q = 0; q < Q; ++q) {
            if (k0 + 2 * q >= blocks) break;
#pragma unroll
            for (unsigned h = 0; h < 2; ++h) {
                const unsigned k = k0 + 2 * q + h;
                uint32_t a[R][4];
                float scale[R][2];
#pragma unroll
                for (unsigned r = 0; r < R; ++r) {
                    if (!live[r]) continue;
                    const unsigned char* xl = inputs[r][0] + k * 36;
                    const unsigned char* xh = inputs[r][1] + k * 36;
                    const uint32_t* al = reinterpret_cast<const uint32_t*>(xl + 4);
                    const uint32_t* ah = reinterpret_cast<const uint32_t*>(xh + 4);
                    a[r][0] = al[sub];
                    a[r][1] = ah[sub];
                    a[r][2] = al[sub + 4];
                    a[r][3] = ah[sub + 4];
                    scale[r][0] = antfly_half_to_float(*reinterpret_cast<const unsigned short*>(xl));
                    scale[r][1] = antfly_half_to_float(*reinterpret_cast<const unsigned short*>(xh));
                }
#pragma unroll
                for (unsigned c = 0; c < C; ++c) {
#pragma unroll
                    for (unsigned part = 0; part < (Paired ? 2u : 1u); ++part) {
                        const uint32_t v0 = w0[part][c][q], v4 = w4[part][c][q];
                        uint32_t packed;
                        float even, odd;
                        if (h == 0) {
                            const uint32_t next = __shfl_sync(~0u, v0, (lane + 1) & 31u);
                            packed = (v0 >> 16) | ((sub == 3 ? v4 : next) << 16);
                            even = antfly_half_to_float((unsigned short)__shfl_sync(~0u, v0, sub * 8));
                            odd = antfly_half_to_float((unsigned short)__shfl_sync(~0u, v0, sub * 8 + 4));
                        } else {
                            packed = w1[part][c][q];
                            even = antfly_half_to_float((unsigned short)(__shfl_sync(~0u, v4, sub * 8 + 3) >> 16));
                            odd = antfly_half_to_float((unsigned short)(__shfl_sync(~0u, v4, sub * 8 + 7) >> 16));
                        }
#pragma unroll
                        for (unsigned r = 0; r < R; ++r) {
                            if (!live[r]) continue;
                            int dot[4];
                            routed_q4_q8_mma_word(dot, a[r][0], a[r][1], a[r][2], a[r][3], packed);
#pragma unroll
                            for (unsigned j = 0; j < 4; ++j)
                                sums[part][r][c][j] = __fmaf_rn(__fmul_rn((j & 1) ? odd : even, scale[r][j / 2]),
                                                                 (float)dot[j], sums[part][r][c][j]);
                        }
                    }
                }
            }
        }
    }
#pragma unroll
    for (unsigned r = 0; r < R; ++r) {
#pragma unroll
        for (unsigned j = 0; j < 4; ++j) {
            const unsigned t = tag[r][j / 2];
            if (t == ~0u) continue;
#pragma unroll
            for (unsigned c = 0; c < C; ++c) {
                float v = sums[0][r][c][j];
                if constexpr (Paired) v = antfly_decoder_activation_precise_f32(v, activation) * sums[1][r][c][j];
                out[(size_t)(t >> 8) * columns + col + c * 8 + 2 * sub + j % 2] = v;
            }
        }
    }
}
#endif
