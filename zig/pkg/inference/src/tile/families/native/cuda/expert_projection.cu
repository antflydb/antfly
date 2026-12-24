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

// native-program:entry antfly_gemma4_a4b_q4_0_gate_up_rows_q8_1_f32
extern "C" __global__ void antfly_gemma4_a4b_q4_0_gate_up_rows_q8_1_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    if (blockDim.y == 4u) {
        const size_t expert = route_ids[blockIdx.x];
        antfly_routed_q4_q8_warp_columns<88, 4, true>(dst,
            q8_input + (size_t)(blockIdx.x / top_k) * 88u * 36u,
            gate_base + expert * gate_expert_stride, up_base + expert * up_expert_stride,
            out_dim, activation);
        return;
    }
    const unsigned int cols = 4u;
    const unsigned int tiles = (out_dim + cols - 1u) / cols;
    // During prefill, consecutive blocks reuse an output tile across routes.
    const bool tile_major = gridDim.y > 1u;
    const unsigned int route = tile_major ? blockIdx.x : blockIdx.x / tiles;
    const unsigned int route_count = rows * top_k;
    if (route >= route_count) return;
    const unsigned int row = route / top_k;
    const unsigned int expert = route_ids[route];
    const unsigned int col_tile = (tile_major ? blockIdx.y : blockIdx.x - route * tiles) * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned char* weight_gate = gate_base + (size_t)expert * gate_expert_stride;
    const unsigned char* weight_up = up_base + (size_t)expert * up_expert_stride;
    __shared__ float gate_partial[4][8];
    __shared__ float up_partial[4][8];
    float gate_acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    float up_acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    const unsigned int row_blocks = in_dim / 32u;
    const unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + ((size_t)row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
{{q4q8_pair_dot_u64_inner}}
            }
        }
    }
{{q4q8_pair_warp_routed}}
    __syncthreads();
    if (tid == 0u) {
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
{{pair_result_routed}}
            }
        }
    }
}
// native-program:entry antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32
extern "C" __global__ void antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    if (blockDim.y == 4u) {
        const size_t expert = route_ids[blockIdx.x];
        antfly_routed_q4_q8_warp_columns<22, 16, false>(expert_output,
            q8_activated + (size_t)blockIdx.x * 22u * 36u, down_base + expert * down_expert_stride,
            nullptr, out_dim, 0u);
        return;
    }
    const unsigned int cols = 8u;
    const bool tile_major = gridDim.z > 1u;
    const unsigned int col_tile = (tile_major ? blockIdx.z : blockIdx.x) * cols;
    const unsigned int route = tile_major ? blockIdx.x : blockIdx.y;
    const unsigned int route_count = rows * top_k;
    if (route >= route_count) return;
    const unsigned int expert = route_ids[route];
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int row_blocks = in_dim / 32u;
    const unsigned char* weight = down_base + (size_t)expert * down_expert_stride;
    __shared__ float warp_partial[8][4];
    float acc[8] = {0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f};
    const unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_activated + ((size_t)route * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + ((size_t)col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<8u, 4u>(expert_output, route, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// native-program:entry antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32_compact
extern "C" __global__ void antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32_compact(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    if (rows != 1u || top_k != 8u || in_dim != 704u || out_dim != 2816u || blockDim.x != 64u) return;
    const unsigned int cols = 8u;
    const unsigned int col_tile = blockIdx.x * cols;
    const unsigned int route = blockIdx.y;
    if (route >= 8u) return;
    const unsigned int expert = route_ids[route];
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned char* weight = down_base + (size_t)expert * down_expert_stride;
    __shared__ float warp_partial[8][2];
    float acc[8] = {0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f};
    const unsigned int iqs = (tid & 1u) * 2u;
    const unsigned int block = tid >> 1u;
    if (block < 22u) {
        const unsigned char* q8_bp = q8_activated + ((size_t)route * 22u + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned char* bp = weight + ((size_t)(col_tile + c) * 22u + block) * 18u;
            acc[c] = antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<8u, 2u>(
        expert_output,
        route,
        2816u,
        col_tile,
        acc,
        &warp_partial[0][0],
        tid,
        lane,
        warp
    );
}
// native-program:entry antfly_moe_combine_rows_f32
extern "C" __global__ void antfly_moe_combine_rows_f32(
    float* dst,
    const float* expert_output,
    const float* route_weights,
    unsigned int rows,
    unsigned int top_k,
    unsigned int dim
) {
    const size_t index = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const size_t count = (size_t)rows * dim;
    if (index >= count) return;
    const unsigned int row = (unsigned int)(index / dim);
    const unsigned int col = (unsigned int)(index - (size_t)row * dim);
    float value = 0.0f;
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        const size_t route = (size_t)row * top_k + slot;
        value = __fadd_rn(value, __fmul_rn(route_weights[route], expert_output[route * dim + col]));
    }
    dst[index] = value;
}

// native-program:entry antfly_group_routes_u32_tile4096_pad16
extern "C" __global__ void antfly_group_routes_u32_tile4096_pad16(const unsigned *ids, unsigned *order,
                                                                  unsigned count) {
    constexpr unsigned Tile = 4096;
    __shared__ unsigned offsets[128];
    // Reserve up to fifteen padding slots for each of the 128 experts.
    unsigned tid = threadIdx.x, begin = blockIdx.x * Tile;
    const unsigned dst = blockIdx.x * (Tile + 128 * 15);
    const unsigned cap = ((min(Tile, count - begin) + 128u * 15u + 15u) / 16u) * 16u;
    for (unsigned j = tid; j < cap; j += blockDim.x)
        order[dst + j] = ~0u;
    if (tid < 128)
        offsets[tid] = 0;
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        atomicAdd(offsets + ids[begin + j], 1u);
    __syncthreads();
    if (!tid) {
        unsigned sum = 0;
        for (unsigned i = 0; i < 128; i++) {
            unsigned c = offsets[i];
            offsets[i] = sum;
            sum += (c + 15u) & ~15u;
        }
    }
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        order[dst + atomicAdd(offsets + ids[begin + j], 1u)] = ((begin + j) << 8) | ids[begin + j];
}

// native-program:entry antfly_routed_gate_up_q4_0_q8_1_mma16x8_f32
extern "C" __global__ void
antfly_routed_gate_up_q4_0_q8_1_mma16x8_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    routed_q4_q8_mma_projection<true>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k,
                                      gate_expert_stride, up_expert_stride, activation);
#endif
}

// native-program:entry antfly_routed_down_q4_0_q8_1_mma16x8_f32
extern "C" __global__ void
antfly_routed_down_q4_0_q8_1_mma16x8_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    routed_q4_q8_mma_projection<false>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim,
                                       out_dim, top_k, down_expert_stride, 0, 0);
#endif
}
// native-program:entry antfly_routed_down_q4_0_q8_1_f32_tile2_w2
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_routed_down_q4_0_q8_1_f32_tile2_w2(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    if (rows != 1u || top_k != 8u || in_dim != 704u || out_dim != 2816u) return;
    const unsigned int lane = threadIdx.x;
    const unsigned int route = blockIdx.x;
    const unsigned int column = (blockIdx.y * 2u + threadIdx.y) * 2u;
    const unsigned int iqs = (lane & 1u) * 2u;
    const unsigned char* weight = down_base + (size_t)route_ids[route] * down_expert_stride;
    float sums[2] = {};

    // Reduce the same two groups of 16 Q4 blocks as the compact dot.
#pragma unroll
    for (unsigned int group = 0; group < 2u; ++group) {
        const unsigned int block = group * 16u + lane / 2u;
        float partial[2] = {};
        if (block < 22u) {
            const unsigned char* q8_bp = q8_activated + ((size_t)route * 22u + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
            int correction = __dp4a(q8_low0, 0x01010101, 0);
            correction = __dp4a(q8_low1, 0x01010101, correction);
            correction = __dp4a(q8_high0, 0x01010101, correction);
            correction = -8 * __dp4a(q8_high1, 0x01010101, correction);
#pragma unroll
            for (unsigned int c = 0; c < 2u; ++c) {
                const unsigned char* bp = weight + ((size_t)(column + c) * 22u + block) * 18u;
                const unsigned short* packed = (const unsigned short*)(bp + 2u + 4u * iqs);
                const unsigned int a = (unsigned int)packed[0] | ((unsigned int)packed[1] << 16);
                const unsigned int b = (unsigned int)packed[2] | ((unsigned int)packed[3] << 16);
                constexpr unsigned int mask = 0x0f0f0f0f;
                int dot = __dp4a((int)(a & mask), q8_low0, correction);
                dot = __dp4a((int)((a >> 4) & mask), q8_high0, dot);
                dot = __dp4a((int)(b & mask), q8_low1, dot);
                dot = __dp4a((int)((b >> 4) & mask), q8_high1, dot);
                partial[c] = antfly_half_to_float(*(const unsigned short*)bp) * q8_d * (float)dot;
            }
        }
#pragma unroll
        for (unsigned int c = 0; c < 2u; ++c) sums[c] += antfly_device_warp_reduce_sum(partial[c]);
    }
    if (lane == 0u) {
        expert_output[(size_t)route * out_dim + column] = sums[0];
        expert_output[(size_t)route * out_dim + column + 1u] = sums[1];
    }
}
#endif

// native-program:entry antfly_pack_routed_q4_0_planes8
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_pack_routed_q4_0_planes8(unsigned char* dest, const unsigned char* source,
        size_t dst_stride, size_t src_stride, unsigned columns, unsigned blocks) {
    const unsigned index = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned lane = index % 32, tile_k = index / 32;
    if (tile_k >= columns / 8 * blocks) return;
    const unsigned col = (tile_k / blocks) * 8 + lane / 4;
    const unsigned short* block = reinterpret_cast<const unsigned short*>(source + blockIdx.y * src_stride
            + ((size_t)col * blocks + tile_k % blocks) * 18);
    unsigned char* plane = dest + blockIdx.y * dst_stride;
    const unsigned word = lane % 4;
    reinterpret_cast<uint32_t*>(plane)[index] = (uint32_t)block[1 + word * 2] | ((uint32_t)block[2 + word * 2] << 16);
    if (word == 0) reinterpret_cast<unsigned short*>(plane + (size_t)columns * blocks * 16)[tile_k * 8 + lane / 4] = block[0];
}
#endif

// native-program:entry antfly_routed_gate_up_q4_0_planes8_q8_1_mma16x16_f32
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_gate_up_q4_0_planes8_q8_1_mma16x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_plane_projection<true>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k, gate_expert_stride, activation);
}
#endif

// native-program:entry antfly_routed_down_q4_0_planes8_q8_1_mma16x16_f32
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_down_q4_0_planes8_q8_1_mma16x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_plane_projection<false>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim, out_dim, top_k, down_expert_stride, 0);
}
#endif

// native-program:entry antfly_group_routes_u32_tile16384_pad64
// The pad16 grouping over 16,384 routes, each expert's run rounded up to
// four tiles: the slots past its last 16-route tile stay empty.
extern "C" __global__ void antfly_group_routes_u32_tile16384_pad64(const unsigned *ids, unsigned *order,
                                                                   unsigned count) {
    constexpr unsigned Tile = 16384;
    __shared__ unsigned offsets[128];
    unsigned tid = threadIdx.x, begin = blockIdx.x * Tile;
    const unsigned dst = blockIdx.x * (Tile + 128 * 63);
    const unsigned cap = ((min(Tile, count - begin) + 128u * 63u + 63u) / 64u) * 64u;
    for (unsigned j = tid; j < cap; j += blockDim.x)
        order[dst + j] = ~0u;
    if (tid < 128)
        offsets[tid] = 0;
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        atomicAdd(offsets + ids[begin + j], 1u);
    __syncthreads();
    if (!tid) {
        unsigned sum = 0;
        for (unsigned i = 0; i < 128; i++) {
            unsigned c = offsets[i];
            offsets[i] = sum;
            sum += (c + 63u) & ~63u;
        }
    }
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        order[dst + atomicAdd(offsets + ids[begin + j], 1u)] = ((begin + j) << 8) | ids[begin + j];
}

// native-program:entry antfly_routed_gate_up_q4_0_q8_1_mma64x16_f32
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_gate_up_q4_0_q8_1_mma64x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<true, 2, 4>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k, gate_expert_stride, up_expert_stride, activation);
}
#endif

// native-program:entry antfly_routed_down_q4_0_q8_1_mma64x32_f32
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_down_q4_0_q8_1_mma64x32_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<false, 4, 4>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim, out_dim, top_k, down_expert_stride, 0, 0);
}
#endif

// native-program:entry antfly_routed_gate_up_q4_0_q8_1_mma16x16_f32
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_gate_up_q4_0_q8_1_mma16x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<true, 2, 1>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k, gate_expert_stride, up_expert_stride, activation);
}
#endif

// native-program:entry antfly_routed_down_q4_0_q8_1_mma16x32_f32
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_down_q4_0_q8_1_mma16x32_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<false, 4, 1>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim, out_dim, top_k, down_expert_stride, 0, 0);
}
#endif
