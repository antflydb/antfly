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

// Rebuild with CUDA 13.0: nvcc -ptx -arch=compute_80 unmasked_gqa_flash.cu.
// Preserve the license and refresh the source-sha256 header in the PTX.
#include <cuda_fp16.h>

// Unmasked grouped-query flash attention for head width 256: every query row
// of a segment sees every key of it. Queries are token-major F32 rows of
// `heads * 256`, keys and values token-major F16 rows of `kv_heads * 256`, the
// output token-major F32. A CTA takes 64 query rows of one query head on four
// warps (16 rows each). It stages 32-key tiles of keys and values in shared
// memory with cp.async, two tiles in flight, and runs both products on
// m16n8k16 tensor-core steps with F16 operands and F32 accumulation: the
// query is rounded to F16 once, the probabilities once per tile. The online
// softmax keeps each row's maximum and sum in F32 and divides at the end.
// Shared memory: 2 stages x (keys + values) x 32 rows x 264 halves (rows
// padded by 16 bytes so a warp's eight key rows fall on distinct banks).

namespace {
constexpr unsigned kDim = 256, kPitch = kDim + 8, kQueryTile = 64, kKeyTile = 32, kThreads = 128;

__device__ __forceinline__ void mma_f16_f32(float c[4], const unsigned a[4], unsigned b0, unsigned b1) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\n"
                 : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3])
                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1));
}

__device__ __forceinline__ void copy_16_zero_fill(void* shared, const void* global, bool valid) {
    const unsigned address = (unsigned)__cvta_generic_to_shared(shared);
    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;\n" ::"r"(address), "l"(global), "r"(valid ? 16 : 0));
}

__device__ __forceinline__ unsigned pack_half2(float x, float y) {
    const half2 h = __floats2half2_rn(x, y);
    return *reinterpret_cast<const unsigned*>(&h);
}
}  // namespace

extern "C" __global__ void __launch_bounds__(128, 1) antfly_unmasked_gqa_flash_hd256_f16kv_f32(
    float* out, const float* q, const half* k, const half* v, unsigned rows, unsigned heads, unsigned kv_heads, float scale) {
    extern __shared__ __align__(16) half tiles[];
    half* key_tiles = tiles;
    half* value_tiles = tiles + 2 * kKeyTile * kPitch;
    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5u, g = lane >> 2u, t = lane & 3u;
    const unsigned head = blockIdx.y, kv_head = head / (heads / kv_heads);
    const unsigned row0 = blockIdx.x * kQueryTile + warp * 16u;
    const float log2_scale = scale * 1.4426950408889634f;
    unsigned query[kDim / 16][4];
#pragma unroll
    for (unsigned s = 0; s < kDim / 16; ++s) {
        const unsigned column = s * 16 + 2 * t;
        const float* upper = q + ((size_t)min(row0 + g, rows - 1) * heads + head) * kDim + column;
        const float* lower = q + ((size_t)min(row0 + g + 8, rows - 1) * heads + head) * kDim + column;
        query[s][0] = pack_half2(upper[0], upper[1]);
        query[s][1] = pack_half2(lower[0], lower[1]);
        query[s][2] = pack_half2(upper[8], upper[9]);
        query[s][3] = pack_half2(lower[8], lower[9]);
    }
    float acc[kDim / 8][4];
#pragma unroll
    for (unsigned j = 0; j < kDim / 8; ++j) acc[j][0] = acc[j][1] = acc[j][2] = acc[j][3] = 0.0f;
    float max_upper = -INFINITY, max_lower = -INFINITY, sum_upper = 0.0f, sum_lower = 0.0f;
    const unsigned key_tiles_count = (rows + kKeyTile - 1) / kKeyTile;
    auto fetch = [&](unsigned tile) {
        if (tile < key_tiles_count) {
            const unsigned stage = tile & 1u;
#pragma unroll
            for (unsigned piece = threadIdx.x; piece < kKeyTile * kDim / 8; piece += kThreads) {
                const unsigned r = piece / (kDim / 8), column = piece % (kDim / 8), key = tile * kKeyTile + r;
                const bool valid = key < rows;
                const size_t offset = ((size_t)(valid ? key : 0) * kv_heads + kv_head) * kDim + column * 8;
                copy_16_zero_fill(key_tiles + (stage * kKeyTile + r) * kPitch + column * 8, k + offset, valid);
                copy_16_zero_fill(value_tiles + (stage * kKeyTile + r) * kPitch + column * 8, v + offset, valid);
            }
        }
        asm volatile("cp.async.commit_group;\n" ::);
    };
    fetch(0);
    for (unsigned tile = 0; tile < key_tiles_count; ++tile) {
        asm volatile("cp.async.wait_group 0;\n" ::);
        __syncthreads();
        fetch(tile + 1);
        const half* key_tile = key_tiles + (tile & 1u) * kKeyTile * kPitch;
        const half* value_tile = value_tiles + (tile & 1u) * kKeyTile * kPitch;
        float score[kKeyTile / 8][4];
#pragma unroll
        for (unsigned j = 0; j < kKeyTile / 8; ++j) {
            score[j][0] = score[j][1] = score[j][2] = score[j][3] = 0.0f;
            const half* key = key_tile + (j * 8 + g) * kPitch + 2 * t;
#pragma unroll
            for (unsigned s = 0; s < kDim / 16; ++s)
                mma_f16_f32(score[j], query[s], *reinterpret_cast<const unsigned*>(key + s * 16), *reinterpret_cast<const unsigned*>(key + s * 16 + 8));
        }
        float next_upper = max_upper, next_lower = max_lower;
#pragma unroll
        for (unsigned j = 0; j < kKeyTile / 8; ++j) {
            const unsigned key = tile * kKeyTile + j * 8 + 2 * t;
            if (key >= rows) score[j][0] = score[j][2] = -INFINITY;
            if (key + 1 >= rows) score[j][1] = score[j][3] = -INFINITY;
            next_upper = fmaxf(next_upper, fmaxf(score[j][0], score[j][1]));
            next_lower = fmaxf(next_lower, fmaxf(score[j][2], score[j][3]));
        }
        next_upper = fmaxf(next_upper, __shfl_xor_sync(0xffffffffu, next_upper, 1));
        next_upper = fmaxf(next_upper, __shfl_xor_sync(0xffffffffu, next_upper, 2));
        next_lower = fmaxf(next_lower, __shfl_xor_sync(0xffffffffu, next_lower, 1));
        next_lower = fmaxf(next_lower, __shfl_xor_sync(0xffffffffu, next_lower, 2));
        const float alpha_upper = exp2f((max_upper - next_upper) * log2_scale);
        const float alpha_lower = exp2f((max_lower - next_lower) * log2_scale);
        max_upper = next_upper;
        max_lower = next_lower;
        float tile_upper = 0.0f, tile_lower = 0.0f;
        unsigned probability[kKeyTile / 16][4];
#pragma unroll
        for (unsigned j = 0; j < kKeyTile / 8; ++j) {
            const float p0 = exp2f((score[j][0] - next_upper) * log2_scale), p1 = exp2f((score[j][1] - next_upper) * log2_scale);
            const float p2 = exp2f((score[j][2] - next_lower) * log2_scale), p3 = exp2f((score[j][3] - next_lower) * log2_scale);
            tile_upper += p0 + p1;
            tile_lower += p2 + p3;
            probability[j / 2][(j & 1u) * 2] = pack_half2(p0, p1);
            probability[j / 2][(j & 1u) * 2 + 1] = pack_half2(p2, p3);
        }
        sum_upper = sum_upper * alpha_upper + tile_upper;
        sum_lower = sum_lower * alpha_lower + tile_lower;
#pragma unroll
        for (unsigned j = 0; j < kDim / 8; ++j) {
            acc[j][0] *= alpha_upper;
            acc[j][1] *= alpha_upper;
            acc[j][2] *= alpha_lower;
            acc[j][3] *= alpha_lower;
        }
        // ldmatrix.x4.trans gives the value operands of two 8-wide column
        // blocks: keys 0-7 and 8-15 of columns d..d+7, then of d+8..d+15.
        const unsigned matrix_row = lane & 7u, matrix = lane >> 3u;
#pragma unroll
        for (unsigned s = 0; s < kKeyTile / 16; ++s) {
#pragma unroll
            for (unsigned j = 0; j < kDim / 16; ++j) {
                const half* source = value_tile + (s * 16 + matrix_row + (matrix & 1u) * 8) * kPitch + j * 16 + (matrix >> 1u) * 8;
                unsigned b0, b1, b2, b3;
                asm volatile("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];\n"
                             : "=r"(b0), "=r"(b1), "=r"(b2), "=r"(b3)
                             : "r"((unsigned)__cvta_generic_to_shared(source)));
                mma_f16_f32(acc[2 * j], probability[s], b0, b1);
                mma_f16_f32(acc[2 * j + 1], probability[s], b2, b3);
            }
        }
    }
    sum_upper += __shfl_xor_sync(0xffffffffu, sum_upper, 1);
    sum_upper += __shfl_xor_sync(0xffffffffu, sum_upper, 2);
    sum_lower += __shfl_xor_sync(0xffffffffu, sum_lower, 1);
    sum_lower += __shfl_xor_sync(0xffffffffu, sum_lower, 2);
    const unsigned upper = row0 + g, lower = row0 + g + 8;
#pragma unroll
    for (unsigned j = 0; j < kDim / 8; ++j) {
        const unsigned column = j * 8 + 2 * t;
        if (upper < rows) *reinterpret_cast<float2*>(out + ((size_t)upper * heads + head) * kDim + column) = make_float2(acc[j][0] / sum_upper, acc[j][1] / sum_upper);
        if (lower < rows) *reinterpret_cast<float2*>(out + ((size_t)lower * heads + head) * kDim + column) = make_float2(acc[j][2] / sum_lower, acc[j][3] / sum_lower);
    }
}
