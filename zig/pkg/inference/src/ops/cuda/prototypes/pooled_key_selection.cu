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

// Generated from src/tile/families/pooled_key_selection.zig.
#include <stdint.h>
#include <cuda_fp16.h>
#include <math_constants.h>
#include <cub/block/block_scan.cuh>
#include "../kernels/row_program.cuh"
constexpr unsigned mask_block_threads = 128;
struct PoolMeanShape { unsigned int blocks; unsigned int members; unsigned int cells; unsigned int dim; unsigned int row_stride; };
struct PoolScoreShape { unsigned int queries; unsigned int pools; unsigned int heads; unsigned int dim; unsigned int cells; unsigned int row_stride; };
struct PoolMaskShape { unsigned int queries; unsigned int pools; unsigned int members; unsigned int cells; unsigned int keep_blocks; };
extern "C" __global__ void __launch_bounds__(128) antfly_indexed_block_mean_f32(const float *raw, const unsigned int *members, float *means, const PoolMeanShape p) {
    const unsigned block = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x;
    if (block >= p.blocks || col >= p.dim) return;
    float sum = 0.0f;
    for (unsigned m = 0; m < p.members; ++m) {
        const unsigned cell = members[uint64_t(block) * p.members + m];
        if (cell >= p.cells) { sum = 0.0f; break; }
        sum += raw[uint64_t(cell) * p.row_stride + col];
    }
    means[uint64_t(block) * p.dim + col] = sum * (1.0f / float(p.members));
}
extern "C" __global__ void __launch_bounds__(128) antfly_pooled_relu_dot_f32_warp32(const float *query, const float *keys, const unsigned int *representatives, const __half *visibility, float *scores, const PoolScoreShape p) {
    const unsigned lane = threadIdx.x % 32;
    const uint64_t index = (uint64_t(blockIdx.x) * blockDim.x + threadIdx.x) / 32;
    if (index >= uint64_t(p.queries) * p.pools) return;
    const unsigned cell = representatives[index % p.pools];
    if (cell >= p.cells || __half2float(visibility[index]) < 0.0f) {
        if (lane == 0) scores[index] = -CUDART_INF_F;
        return;
    }
    const float *key = keys + uint64_t(cell) * p.row_stride;
    const float *q = query + (index / p.pools) * p.heads * p.dim;
    const float scale = 1.0f / sqrtf(float(p.dim));
    float score = 0.0f;
    for (unsigned h = 0; h < p.heads; ++h, q += p.dim) {
        float dot = 0.0f;
        for (uint64_t d = lane; d < p.dim; d += 32) dot = fmaf(q[d], key[d], dot);
        dot = antfly_row_warp_sum(dot);
        if (lane == 0) score += fmaxf(dot, 0.0f) * scale;
    }
    if (lane == 0) scores[index] = score;
}
extern "C" __global__ void __launch_bounds__(128) antfly_top_block_tail_mask_f16_block128(const float *scores, const unsigned int *members, const unsigned int *tail, __half *mask, const PoolMaskShape p) {
    const unsigned row = blockIdx.x, tid = threadIdx.x;
    if (row >= p.queries) return;
    __half *out = mask + uint64_t(row) * p.cells;
    const uint64_t score_base = uint64_t(row) * p.pools;
    for (uint64_t cell = tid; cell < p.cells; cell += blockDim.x)
        out[cell] = __float2half(-CUDART_INF_F);

    __shared__ unsigned bins[16], cutoff, quota;
    __shared__ bool all_live;
    if (tid == 0) {
        cutoff = 0;
        quota = p.keep_blocks;
        all_live = quota >= p.pools;
    }
    __syncthreads();

    // Nonnegative F32 bit patterns sort in score order. quota is the
    // one-based rank still needed among scores with the current prefix.
    unsigned prefix_mask = 0;
    for (int shift = 28; p.keep_blocks && !all_live && shift >= 0; shift -= 4) {
        if (tid < 16) bins[tid] = 0;
        __syncthreads();
        for (uint64_t i = tid; i < p.pools; i += blockDim.x) {
            const float s = scores[score_base + i];
            const unsigned bits = __float_as_uint(s) & 0x7fffffffu;
            if (s >= 0.0f && (bits & prefix_mask) == cutoff)
                atomicAdd(&bins[(bits >> shift) & 15u], 1u);
        }
        __syncthreads();
        if (tid == 0) {
            int digit = 15;
            for (; digit >= 0 && quota > bins[digit]; --digit) quota -= bins[digit];
            if (digit < 0) all_live = true;
            else cutoff |= unsigned(digit) << shift;
        }
        prefix_mask |= 15u << shift;
        __syncthreads();
    }

    using Scan = cub::BlockScan<unsigned, mask_block_threads>;
    __shared__ Scan::TempStorage scan_storage;
    unsigned ties_left = quota;
    for (uint64_t base = 0; p.keep_blocks && base < p.pools; base += blockDim.x) {
        const uint64_t pool = base + tid;
        const float s = pool < p.pools ? scores[score_base + pool] : -CUDART_INF_F;
        bool keep = s >= 0.0f;
        if (!all_live) {
            const unsigned bits = __float_as_uint(s) & 0x7fffffffu;
            const bool tied = keep && bits == cutoff;
            unsigned prior, total;
            Scan(scan_storage).ExclusiveSum(unsigned(tied), prior, total);
            keep = keep && (bits > cutoff || (tied && prior < ties_left));
            ties_left -= min(ties_left, total);
            __syncthreads();
        }
        if (keep) {
            for (unsigned m = 0; m < p.members; ++m) {
                const unsigned cell = members[pool * p.members + m];
                if (cell < p.cells) out[cell] = __float2half(0.0f);
            }
        }
    }
    const unsigned n_tail = p.members - 1;
    for (uint64_t m = tid; m < n_tail; m += blockDim.x) {
        const unsigned cell = tail[uint64_t(row) * n_tail + m];
        if (cell < p.cells) out[cell] = __float2half(0.0f);
    }
}
