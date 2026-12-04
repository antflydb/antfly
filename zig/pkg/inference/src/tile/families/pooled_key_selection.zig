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

//! Raw index-key pooling, rectified head scoring and block selection.
//! Cell maps and per-query visibility are supplied by the cache owner.
const gpu = @import("antfly_tile").gpu_model;
const catalog = @import("../cuda_standalone.zig");
const entries = catalog.pooled_selection_entries;

pub const MeanShape = extern struct { blocks: u32, members: u32, cells: u32, dim: u32, row_stride: u32 };
pub const ScoreShape = extern struct { queries: u32, pools: u32, heads: u32, dim: u32, cells: u32, row_stride: u32 };
pub const MaskShape = extern struct { queries: u32, pools: u32, members: u32, cells: u32, keep_blocks: u32 };
pub const RadixShape = extern struct { queries: u32, pools: u32, members: u32, cells: u32, keep_blocks: u32, tiles: u32, shift: u32 };
const threads = catalog.pooled_selection.threads;

pub const source =
    "// Generated from src/tile/families/pooled_key_selection.zig.\n" ++
    "#include <stdint.h>\n#include <cuda_fp16.h>\n#include <math_constants.h>\n" ++
    "#include <cub/block/block_scan.cuh>\n#include \"../kernels/row_program.cuh\"\n" ++
    @import("std").fmt.comptimePrint("constexpr unsigned mask_block_threads = {d};\n", .{threads}) ++
    gpu.cudaShape("PoolMeanShape", MeanShape) ++
    gpu.cudaShape("PoolScoreShape", ScoreShape) ++
    gpu.cudaShape("PoolMaskShape", MaskShape) ++
    gpu.cudaShape("PoolRadixShape", RadixShape) ++
    radixHelpers ++
    gpu.nativeCudaExport(entries.mean, threads, &.{
        .{ .name = "raw" }, .{ .name = "members", .element = "uint" }, .{ .name = "means", .writable = true },
    }, "PoolMeanShape",
        \\    const unsigned block = blockIdx.x, col = blockIdx.y * blockDim.x + threadIdx.x;
        \\    if (block >= p.blocks || col >= p.dim) return;
        \\    float sum = 0.0f;
        \\    for (unsigned m = 0; m < p.members; ++m) {
        \\        const unsigned cell = members[uint64_t(block) * p.members + m];
        \\        if (cell >= p.cells) { sum = 0.0f; break; }
        \\        sum += raw[uint64_t(cell) * p.row_stride + col];
        \\    }
        \\    means[uint64_t(block) * p.dim + col] = sum * (1.0f / float(p.members));
        \\
    ) ++ gpu.nativeCudaExport(entries.score, threads, &.{
        .{ .name = "query" },                           .{ .name = "keys" },                     .{ .name = "representatives", .element = "uint" },
        .{ .name = "visibility", .element = "__half" }, .{ .name = "scores", .writable = true },
    }, "PoolScoreShape",
        \\    const unsigned lane = threadIdx.x % 32;
        \\    const uint64_t index = (uint64_t(blockIdx.x) * blockDim.x + threadIdx.x) / 32;
        \\    if (index >= uint64_t(p.queries) * p.pools) return;
        \\    const unsigned cell = representatives[index % p.pools];
        \\    if (cell >= p.cells || __half2float(visibility[index]) < 0.0f) {
        \\        if (lane == 0) scores[index] = -CUDART_INF_F;
        \\        return;
        \\    }
        \\    const float *key = keys + uint64_t(cell) * p.row_stride;
        \\    const float *q = query + (index / p.pools) * p.heads * p.dim;
        \\    const float scale = 1.0f / sqrtf(float(p.dim));
        \\    float score = 0.0f;
        \\    for (unsigned h = 0; h < p.heads; ++h, q += p.dim) {
        \\        float dot = 0.0f;
        \\        for (uint64_t d = lane; d < p.dim; d += 32) dot = fmaf(q[d], key[d], dot);
        \\        dot = antfly_row_warp_sum(dot);
        \\        if (lane == 0) score += fmaxf(dot, 0.0f) * scale;
        \\    }
        \\    if (lane == 0) scores[index] = score;
        \\
    ) ++ gpu.nativeCudaExport(entries.mask, threads, &.{
        .{ .name = "scores" },                                      .{ .name = "members", .element = "uint" }, .{ .name = "tail", .element = "uint" },
        .{ .name = "mask", .element = "__half", .writable = true },
    }, "PoolMaskShape",
        \\    const unsigned row = blockIdx.x, tid = threadIdx.x;
        \\    if (row >= p.queries) return;
        \\    __half *out = mask + uint64_t(row) * p.cells;
        \\    const uint64_t score_base = uint64_t(row) * p.pools;
        \\    for (uint64_t cell = tid; cell < p.cells; cell += blockDim.x)
        \\        out[cell] = __float2half(-CUDART_INF_F);
        \\
        \\    __shared__ unsigned bins[16], cutoff, quota;
        \\    __shared__ bool all_live;
        \\    if (tid == 0) {
        \\        cutoff = 0;
        \\        quota = p.keep_blocks;
        \\        all_live = quota >= p.pools;
        \\    }
        \\    __syncthreads();
        \\
        \\    // Nonnegative F32 bit patterns sort in score order. quota is the
        \\    // one-based rank still needed among scores with the current prefix.
        \\    unsigned prefix_mask = 0;
        \\    for (int shift = 28; p.keep_blocks && !all_live && shift >= 0; shift -= 4) {
        \\        if (tid < 16) bins[tid] = 0;
        \\        __syncthreads();
        \\        for (uint64_t i = tid; i < p.pools; i += blockDim.x) {
        \\            const float s = scores[score_base + i];
        \\            const unsigned bits = __float_as_uint(s) & 0x7fffffffu;
        \\            if (s >= 0.0f && (bits & prefix_mask) == cutoff)
        \\                atomicAdd(&bins[(bits >> shift) & 15u], 1u);
        \\        }
        \\        __syncthreads();
        \\        if (tid == 0) {
        \\            int digit = 15;
        \\            for (; digit >= 0 && quota > bins[digit]; --digit) quota -= bins[digit];
        \\            if (digit < 0) all_live = true;
        \\            else cutoff |= unsigned(digit) << shift;
        \\        }
        \\        prefix_mask |= 15u << shift;
        \\        __syncthreads();
        \\    }
        \\
        \\    using Scan = cub::BlockScan<unsigned, mask_block_threads>;
        \\    __shared__ Scan::TempStorage scan_storage;
        \\    unsigned ties_left = quota;
        \\    for (uint64_t base = 0; p.keep_blocks && base < p.pools; base += blockDim.x) {
        \\        const uint64_t pool = base + tid;
        \\        const float s = pool < p.pools ? scores[score_base + pool] : -CUDART_INF_F;
        \\        bool keep = s >= 0.0f;
        \\        if (!all_live) {
        \\            const unsigned bits = __float_as_uint(s) & 0x7fffffffu;
        \\            const bool tied = keep && bits == cutoff;
        \\            unsigned prior, total;
        \\            Scan(scan_storage).ExclusiveSum(unsigned(tied), prior, total);
        \\            keep = keep && (bits > cutoff || (tied && prior < ties_left));
        \\            ties_left -= min(ties_left, total);
        \\            __syncthreads();
        \\        }
        \\        if (keep) {
        \\            for (unsigned m = 0; m < p.members; ++m) {
        \\                const unsigned cell = members[pool * p.members + m];
        \\                if (cell < p.cells) out[cell] = __float2half(0.0f);
        \\            }
        \\        }
        \\    }
        \\    const unsigned n_tail = p.members - 1;
        \\    for (uint64_t m = tid; m < n_tail; m += blockDim.x) {
        \\        const unsigned cell = tail[uint64_t(row) * n_tail + m];
        \\        if (cell < p.cells) out[cell] = __float2half(0.0f);
        \\    }
        \\
    ) ++ gpu.nativeCudaExport(entries.histogram, threads, &.{
        .{ .name = "scores" },
        .{ .name = "scratch", .element = "uint", .writable = true },
        .{ .name = "mask", .element = "__half", .writable = true },
    }, "PoolRadixShape",
        \\    const unsigned tile = blockIdx.x, row = blockIdx.y, tid = threadIdx.x;
        \\    if (tile >= p.tiles || row >= p.queries) return;
        \\    if (p.shift == 24) {
        \\        for (uint64_t c = uint64_t(tile) * blockDim.x + tid; c < p.cells; c += p.tiles * blockDim.x)
        \\            mask[uint64_t(row) * p.cells + c] = __float2half(-CUDART_INF_F);
        \\    }
        \\    if (!p.keep_blocks || p.keep_blocks >= p.pools) return;
        \\    unsigned *state = scratch + radix_row(row, p.tiles);
        \\    const unsigned prefix = p.shift == 24 ? 0 : state[0];
        \\    __shared__ unsigned bins[256];
        \\    for (unsigned d = tid; d < 256; d += blockDim.x) bins[d] = 0;
        \\    __syncthreads();
        \\    const uint64_t begin = uint64_t(p.pools) * tile / p.tiles;
        \\    const uint64_t end = uint64_t(p.pools) * (tile + 1) / p.tiles;
        \\    for (uint64_t i = begin + tid; i < end; i += blockDim.x) {
        \\        const unsigned digits = score_key(scores[uint64_t(row) * p.pools + i]) >> p.shift;
        \\        if ((digits >> 8) == prefix) atomicAdd(&bins[digits & 255u], 1u);
        \\    }
        \\    __syncthreads();
        \\    for (unsigned d = tid; d < 256; d += blockDim.x) state[2 + tile * 256 + d] = bins[d];
        \\
    ) ++ gpu.nativeCudaExport(entries.cutoff, threads, &.{
        .{ .name = "scratch", .element = "uint", .writable = true },
    }, "PoolRadixShape",
        \\    const unsigned row = blockIdx.x, tid = threadIdx.x;
        \\    if (row >= p.queries) return;
        \\    unsigned *state = scratch + radix_row(row, p.tiles);
        \\    __shared__ unsigned bins[256], digit, quota;
        \\    for (unsigned d = tid; d < 256; d += blockDim.x) {
        \\        unsigned count = 0;
        \\        for (unsigned t = 0; t < p.tiles; ++t) count += state[2 + t * 256 + d];
        \\        bins[d] = count;
        \\    }
        \\    __syncthreads();
        \\    if (tid == 0) {
        \\        unsigned remaining = p.shift == 24 ? p.keep_blocks : state[1];
        \\        unsigned d = 255;
        \\        while (remaining > bins[d]) remaining -= bins[d--];
        \\        const unsigned prefix = p.shift == 24 ? 0 : state[0];
        \\        state[0] = (prefix << 8) | d;
        \\        state[1] = remaining;
        \\        digit = d;
        \\        quota = remaining;
        \\    }
        \\    if (p.shift != 0) return;
        \\    __syncthreads();
        \\    // Tiles partition increasing pool IDs. Allocate ties in that order.
        \\    using Scan = cub::BlockScan<unsigned, mask_block_threads>;
        \\    __shared__ Scan::TempStorage storage;
        \\    const unsigned count = tid < p.tiles ? state[2 + tid * 256 + digit] : 0;
        \\    unsigned before;
        \\    Scan(storage).ExclusiveSum(count, before);
        \\    if (tid < p.tiles) state[2 + tid * 256] = min(count, quota - min(quota, before));
        \\
    ) ++ gpu.nativeCudaExport(entries.scatter, threads, &.{
        .{ .name = "scores" },
        .{ .name = "members", .element = "uint" },
        .{ .name = "tail", .element = "uint" },
        .{ .name = "scratch", .element = "uint" },
        .{ .name = "mask", .element = "__half", .writable = true },
    }, "PoolRadixShape",
        \\    const unsigned tile = blockIdx.x, row = blockIdx.y, tid = threadIdx.x;
        \\    if (tile >= p.tiles || row >= p.queries) return;
        \\    __half *out = mask + uint64_t(row) * p.cells;
        \\    const bool prune = p.keep_blocks > 0 && p.keep_blocks < p.pools;
        \\    unsigned cutoff = 0, ties_left = 0;
        \\    if (prune) {
        \\        const unsigned *state = scratch + radix_row(row, p.tiles);
        \\        cutoff = state[0];
        \\        ties_left = state[2 + tile * 256];
        \\    }
        \\    const uint64_t begin = uint64_t(p.pools) * tile / p.tiles;
        \\    const uint64_t end = uint64_t(p.pools) * (tile + 1) / p.tiles;
        \\    using Scan = cub::BlockScan<unsigned, mask_block_threads>;
        \\    __shared__ Scan::TempStorage storage;
        \\    for (uint64_t base = begin; p.keep_blocks && base < end; base += blockDim.x) {
        \\        const uint64_t pool = base + tid;
        \\        const unsigned key = pool < end ? score_key(scores[uint64_t(row) * p.pools + pool]) : 0;
        \\        bool keep = key > cutoff;
        \\        if (ties_left) {
        \\            const bool tie = key != 0 && key == cutoff;
        \\            unsigned prior, total;
        \\            Scan(storage).ExclusiveSum(unsigned(tie), prior, total);
        \\            keep |= tie && prior < ties_left;
        \\            ties_left -= min(ties_left, total);
        \\            __syncthreads();
        \\        }
        \\        if (keep) {
        \\            for (unsigned m = 0; m < p.members; ++m) {
        \\                const unsigned cell = members[pool * p.members + m];
        \\                if (cell < p.cells) out[cell] = __float2half(0.0f);
        \\            }
        \\        }
        \\    }
        \\    for (uint64_t m = uint64_t(tile) * blockDim.x + tid; m < p.members - 1; m += p.tiles * blockDim.x) {
        \\        const unsigned cell = tail[uint64_t(row) * (p.members - 1) + m];
        \\        if (cell < p.cells) out[cell] = __float2half(0.0f);
        \\    }
        \\
    );

const radixHelpers =
    \\// One state row holds the selected prefix, its remaining one-based rank,
    \\// then a tile-major array of 256 digit counts. The last pass reuses bin 0
    \\// for the number of cutoff ties to admit from that tile.
    \\static __device__ __forceinline__ uint64_t radix_row(unsigned row, unsigned tiles) {
    \\    return uint64_t(row) * (2 + 256 * tiles);
    \\}
    \\static __device__ __forceinline__ unsigned score_key(float s) {
    \\    // Zero is reserved for ineligible pools. Both signs of zero tie.
    \\    return s >= 0.0f ? (__float_as_uint(s) & 0x7fffffffu) + 1u : 0u;
    \\}
    \\
;
