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

//! Dense projection `input[rows, K] x weight[N, K]^T` over the GGUF Q4_0
//! blocks of the weight and int8 activation tiles, with integer tensor-core
//! products (CUDA standalone image `dense_q4_0_i8_projection`).
//!
//! The weight is read where it is: no dequantized or repacked copy. A
//! projection costs one quantize pass over its input and streams 4.5 bits a
//! weight, so a short packet is bounded by the weight's bytes and a long one
//! by `m16n8k32` int8 products, which carry twice the inputs of a BF16
//! `m16n8k16` product.
//!
//! **Activation tiles.** `rows x K` F32 values become `ceil(rows / 16) *
//! (K / 32)` records of 576 bytes, record `tile * (K / 32) + block`. A
//! record holds sixteen rows of one 32-input block in the A-fragment order
//! of `m16n8k32`: lane `l` (of 32) owns bytes `16 l .. 16 l + 15`, four
//! words `[row l / 4, inputs 4 (l % 4) ..]`, `[row l / 4 + 8, same
//! inputs]`, `[row l / 4, inputs 16 + 4 (l % 4) ..]`, `[row l / 4 + 8,
//! same]`; then, at byte 512, eight F32 pairs `{scale of row r, scale of
//! row r + 8}`. A row's scale over a block is `max|x| / 127` (F32) and a
//! value is `clamp(rn(x * (1 / scale)), -127, 127)`, or 0 for an all-zero
//! block. Rows past `rows` in the last tile are zero with scale 0.
//!
//! **Sum.** Output `(m, n)` is the chain, over the K blocks in order from
//! zero, `acc = fma(weight_scale(n, b) * input_scale(m, b), float(dot),
//! acc)`, where `dot` is the exact integer dot product of the block's 32
//! int8 activations with its 32 weights `q - 8`, the scale product is one
//! rounded F32 multiply and `weight_scale` is the block's F16 scale. Every
//! tile below computes exactly this chain, so the choice of tile does not
//! change a sum.
//!
//! | entry | work | launch: grid, block |
//! |-------|------|---------------------|
//! | `antfly_quantize_f32_i8_row_tiles` | F32 rows to tiles, one warp a record | ceil(records / 8); 256 |
//! | `antfly_dense_q4_0_i8_projection_m{16R}n{8C}` | a warp owns `16R x 8C` outputs | (ceil(tiles / R), ceil(ceil(N / 8C) / warps)); 32 warps |
//! | `antfly_gated_pair_q4_0_i8_row_tiles_m{16R}` | two projections of one input, `activation(gate) * up` quantized into the next projection's tiles | (ceil(tiles / R), ceil((N / 32) / warps)); 32 warps |
//! | `antfly_routed_q8_1_records` | GGUF q8_1 rows gathered by route tile into records, one warp a record | ceil(records / 8); 256 |
//! | `antfly_routed_q4_0_q8_1_records_m{16R}n{8C}` | a warp owns `16R` routes of one expert by `8C` outputs | (route tiles / R, ceil(ceil(N / 8C) / warps)); 32 warps |
//!
//! Buffers: `dst[rows, N]` F32 (the pair writes `ceil(rows / 16) * (N /
//! 32)` records instead); `tiles` as above; `weight` the `N * (K / 32)`
//! 18-byte GGUF blocks (F16 scale, sixteen nibble bytes: input `i` of a
//! block is the low nibble of byte `i` for `i < 16` and the high nibble of
//! byte `i - 16` otherwise), word-aligned. `K` is a multiple of 64 (two
//! blocks are read as nine aligned words), `N` at least the tile's columns
//! (a ragged last column tile recomputes the columns before it; the pair
//! needs `N` a multiple of 32).
//!
//! **Routed records.** A mixture's routes arrive grouped by expert as
//! 16-route tiles of tags `route << 8 | expert` (all ones for padding), with
//! each expert's run padded to a multiple of 64 routes. `rows_q8_1` holds the
//! GGUF q8_1 blocks (F16 scale, F16 sum, 32 int8 values) of one row per route
//! (or per token, `route / top_k`, with `per_token`). A record takes a tile's
//! sixteen rows of one block in the layout above, with the q8_1 scales as its
//! F32 input scales, so the routed tiles compute the chain above with the
//! q8_1 values and scales: the sums of the GGUF routed q8_1 block projection,
//! bit for bit. Routed tile `R` divides 4, so its route tiles share one
//! expert, whose weight starts at `weight + expert * expert_stride`; output
//! rows are routes (`dst[route, N]`) and padding writes nothing.
//!
//! **Q8_0 weights.** `antfly_dense_q8_0_i8_projection_m{16R}n{8C}` take the
//! same activation tiles against a Q8_0 weight in its tensor-core layout
//! (`q8_0_hmma`): the `N * (K / 32)` F16 block scales, block `n * (K / 32) +
//! b`, then the blocks' 32 int8 values in the same order. That layout is the
//! weight's one device copy; its value runs are 32-byte aligned and two
//! scales of one column are one aligned word. The sum is the chain above
//! with `dot` the integer dot product of the activations with the block's
//! int8 values. `K` is a multiple of 64 and `N` of 64.

const std = @import("std");
const source_template = @import("source_template.zig");

pub const tile_rows = 16;
pub const block_values = 32;
pub const record_bytes = 576;
pub const record_scale_offset = 512;
pub const weight_block_bytes = 18;

pub const quantize_entry = "antfly_quantize_f32_i8_row_tiles";
/// Warps (records) a quantize workgroup takes.
pub const quantize_warps = 8;

pub const Tile = struct {
    name: []const u8,
    row_tiles: u32,
    column_tiles: u32,
    warps: u32,

    pub fn rows(self: Tile) u32 {
        return tile_rows * self.row_tiles;
    }
    pub fn columns(self: Tile) u32 {
        return 8 * self.column_tiles;
    }
    pub fn threads(self: Tile) u32 {
        return 32 * self.warps;
    }
};

/// Projection tiles. GB10, 2,048 rows, milliseconds against the vendor BF16
/// GEMM on a dequantized mirror: 2,560 -> 10,240 1.15 (m48n64) against
/// 1.33; 10,240 -> 2,560 1.34 (m64n48) against 1.41; 2,560 -> 2,048 0.23
/// (m80n32) against 0.25. At 32 rows: 0.059 against 0.254 and 0.175 against
/// 0.245 on the first two shapes.
pub const projection_tiles = [_]Tile{
    .{ .name = "antfly_dense_q4_0_i8_projection_m16n32", .row_tiles = 1, .column_tiles = 4, .warps = 4 },
    .{ .name = "antfly_dense_q4_0_i8_projection_m32n32", .row_tiles = 2, .column_tiles = 4, .warps = 4 },
    .{ .name = "antfly_dense_q4_0_i8_projection_m48n64", .row_tiles = 3, .column_tiles = 8, .warps = 8 },
    .{ .name = "antfly_dense_q4_0_i8_projection_m64n48", .row_tiles = 4, .column_tiles = 6, .warps = 4 },
    .{ .name = "antfly_dense_q4_0_i8_projection_m80n32", .row_tiles = 5, .column_tiles = 4, .warps = 4 },
};

/// Gated pair tiles: 32 columns (one block of the next projection) of both
/// weights a warp. GB10, 2,048 rows of 2,560 -> 10,240 twice with the
/// product quantized: 2.1 ms (m64), against 3.1 for two projections and a
/// quantize pass over their F32 outputs.
pub const gated_pair_tiles = [_]Tile{
    .{ .name = "antfly_gated_pair_q4_0_i8_row_tiles_m16", .row_tiles = 1, .column_tiles = 4, .warps = 4 },
    .{ .name = "antfly_gated_pair_q4_0_i8_row_tiles_m64", .row_tiles = 4, .column_tiles = 4, .warps = 4 },
};

/// Routed record tiles. GB10, the 26B-A4B down projection (704 -> 2,816,
/// 128 experts, top 8), milliseconds with the record gather, against the
/// GGUF block projection (64 routes by 128 columns a block): 2.33 against
/// 4.13 at 2,048 tokens, 1.88 against 2.31 at 1,280, 1.72-1.77 against
/// 1.76-1.78 at 1,024, 1.57 against 1.47 at 768.
pub const routed_tiles = [_]Tile{
    .{ .name = "antfly_routed_q4_0_q8_1_records_m32n128", .row_tiles = 2, .column_tiles = 16, .warps = 8 },
};
pub const routed_records_entry = "antfly_routed_q8_1_records";

/// Q8_0 projection tiles over the tensor-core weight layout, the Q4_0 tile
/// shapes and choice (`q8ProjectionTile`).
pub const q8_projection_tiles = [_]Tile{
    .{ .name = "antfly_dense_q8_0_i8_projection_m16n32", .row_tiles = 1, .column_tiles = 4, .warps = 4 },
    .{ .name = "antfly_dense_q8_0_i8_projection_m32n32", .row_tiles = 2, .column_tiles = 4, .warps = 4 },
    .{ .name = "antfly_dense_q8_0_i8_projection_m48n64", .row_tiles = 3, .column_tiles = 8, .warps = 8 },
    .{ .name = "antfly_dense_q8_0_i8_projection_m64n48", .row_tiles = 4, .column_tiles = 6, .warps = 4 },
    .{ .name = "antfly_dense_q8_0_i8_projection_m80n32", .row_tiles = 5, .column_tiles = 4, .warps = 4 },
};
pub const q8_block_values_bytes = 32;
pub const q8_block_scale_bytes = 2;
pub const q8_1_block_bytes = 36;

/// The projection tile for a shape: the row tiles a short packet has, else
/// the widest tile the weight's aspect was measured to favour.
pub fn projectionTile(row_count: usize, in_dim: usize, out_dim: usize) Tile {
    const tiles = (row_count + tile_rows - 1) / tile_rows;
    if (tiles <= 1 or out_dim < 48) return projection_tiles[0];
    if (tiles == 2) return projection_tiles[1];
    if (out_dim >= 64 and (tiles == 3 or out_dim >= 2 * in_dim)) return projection_tiles[2];
    if (in_dim >= 2 * out_dim) return projection_tiles[3];
    return projection_tiles[4];
}

pub fn q8ProjectionTile(row_count: usize, in_dim: usize, out_dim: usize) Tile {
    const chosen = projectionTile(row_count, in_dim, out_dim);
    for (projection_tiles, q8_projection_tiles) |q4, q8| if (std.mem.eql(u8, q4.name, chosen.name)) return q8;
    unreachable;
}

/// Whether a Q8_0 projection shape is inside the kernels' contract.
pub fn q8Accepts(row_count: usize, in_dim: usize, out_dim: usize) bool {
    return row_count != 0 and in_dim != 0 and in_dim % 64 == 0 and out_dim >= 64 and out_dim % 64 == 0;
}

/// Bytes of a `[out_dim, in_dim]` Q8_0 weight in the tensor-core layout.
pub fn q8WeightBytes(in_dim: usize, out_dim: usize) usize {
    return out_dim * (in_dim / block_values) * (q8_block_scale_bytes + q8_block_values_bytes);
}

pub fn gatedPairTile(row_count: usize) Tile {
    return gated_pair_tiles[if (row_count <= tile_rows) 0 else 1];
}

pub fn recordCount(row_count: usize, width: usize) usize {
    return (row_count + tile_rows - 1) / tile_rows * (width / block_values);
}

/// Bytes of the tiles of `row_count` rows of `width` values.
pub fn tileBytes(row_count: usize, width: usize) usize {
    return recordCount(row_count, width) * record_bytes;
}

/// Whether a projection shape is inside the kernels' contract.
pub fn accepts(row_count: usize, in_dim: usize, out_dim: usize) bool {
    return row_count != 0 and in_dim != 0 and in_dim % 64 == 0 and out_dim >= 32;
}

const cuda_body =
    \\#include <cuda_fp16.h>
    \\
    \\// One m16n8k32 int8 product; `a` is a record's sixteen bytes of this lane.
    \\static __device__ __forceinline__ void antfly_dense_i8_mma16x8x32(int (&dot)[4], const uint4 a, unsigned lo, unsigned hi) {
    \\    int zero = 0;
    \\    asm volatile("mma.sync.aligned.m16n8k32.row.col.s32.s8.s8.s32 "
    \\                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%10,%10,%10,%10};"
    \\                 : "=r"(dot[0]), "=r"(dot[1]), "=r"(dot[2]), "=r"(dot[3])
    \\                 : "r"(a.x), "r"(a.y), "r"(a.z), "r"(a.w), "r"(lo), "r"(hi), "r"(zero));
    \\}
    \\
    \\// Two GGUF Q4_0 blocks of one output column are 36 bytes, nine aligned
    \\// words: scale 0 and bytes 0..1 of block 0, its bytes 2..13, bytes 14..15
    \\// and scale 1, then block 1's sixteen bytes. Lane (n, s) = (lane / 4,
    \\// lane % 4) of column n takes bytes 4s .. 4s + 3 of both blocks as centred
    \\// int8 fragments and the two scales of the columns its sums belong to.
    \\struct AntflyQ4BlockPair {
    \\    unsigned lo[2], hi[2];
    \\    float scale[2][2];
    \\};
    \\static __device__ __forceinline__ AntflyQ4BlockPair antfly_dense_q4_0_block_pair(const unsigned *words, unsigned s) {
    \\    const unsigned wa = words[s], wb = words[s + 1], wc = words[5 + s];
    \\    const unsigned first = (wa >> 16) | (wb << 16);
    \\    AntflyQ4BlockPair pair;
    \\    pair.lo[0] = __vsub4(first & 0x0f0f0f0fu, 0x08080808u);
    \\    pair.hi[0] = __vsub4((first >> 4) & 0x0f0f0f0fu, 0x08080808u);
    \\    pair.lo[1] = __vsub4(wc & 0x0f0f0f0fu, 0x08080808u);
    \\    pair.hi[1] = __vsub4((wc >> 4) & 0x0f0f0f0fu, 0x08080808u);
    \\    // Scale 0 is the low half of word 0 (lane s = 0), scale 1 the high
    \\    // half of word 4 (lane s = 3). Sums 2s and 2s + 1 are columns of
    \\    // lanes 8s and 8s + 4.
    \\    const float d0 = __half2float(__ushort_as_half((unsigned short)wa)), d1 = __half2float(__ushort_as_half((unsigned short)(wb >> 16)));
    \\    pair.scale[0][0] = __shfl_sync(0xffffffffu, d0, s * 8);
    \\    pair.scale[0][1] = __shfl_sync(0xffffffffu, d0, s * 8 + 4);
    \\    pair.scale[1][0] = __shfl_sync(0xffffffffu, d1, s * 8 + 3);
    \\    pair.scale[1][1] = __shfl_sync(0xffffffffu, d1, s * 8 + 7);
    \\    return pair;
    \\}
    \\
    \\// One block's term of the chain for a 16 x 8 output tile.
    \\static __device__ __forceinline__ void antfly_dense_q4_0_i8_step(float (&acc)[4], const uint4 a, const float2 input_scale, unsigned lo, unsigned hi, const float (&scale)[2]) {
    \\    int dot[4];
    \\    antfly_dense_i8_mma16x8x32(dot, a, lo, hi);
    \\    acc[0] = __fmaf_rn(__fmul_rn(scale[0], input_scale.x), (float)dot[0], acc[0]);
    \\    acc[1] = __fmaf_rn(__fmul_rn(scale[1], input_scale.x), (float)dot[1], acc[1]);
    \\    acc[2] = __fmaf_rn(__fmul_rn(scale[0], input_scale.y), (float)dot[2], acc[2]);
    \\    acc[3] = __fmaf_rn(__fmul_rn(scale[1], input_scale.y), (float)dot[3], acc[3]);
    \\}
    \\
    \\static __device__ __forceinline__ unsigned antfly_i8_tile_byte(float value, float inverse) {
    \\    return (unsigned)(unsigned char)(signed char)max(-127, min(127, __float2int_rn(__fmul_rn(value, inverse))));
    \\}
    \\
    \\static __device__ __forceinline__ float antfly_i8_tile_activation(float x, unsigned activation) {
    \\    if (activation <= 1u) return 0.5f * x * (1.0f + tanhf(0.7978845608028654f * (x + 0.044715f * x * x * x)));
    \\    if (activation == 2u) return x / (1.0f + expf(-x));
    \\    if (activation == 3u) return fmaxf(x, 0.0f);
    \\    if (activation == 4u) return x / (1.0f + expf(-1.702f * x));
    \\    const float r = fmaxf(x, 0.0f);
    \\    return r * r;
    \\}
    \\
    \\// One warp a record: lane l quantizes sixteen values of row l / 2, the
    \\// block's lower inputs for even l.
    \\extern "C" __global__ void antfly_quantize_f32_i8_row_tiles(unsigned char *dst, const float *input, unsigned rows, unsigned in_dim) {
    \\    const unsigned blocks = in_dim / 32, lane = threadIdx.x & 31;
    \\    const unsigned record = blockIdx.x * (blockDim.x >> 5) + (threadIdx.x >> 5);
    \\    const unsigned tile = record / blocks, block = record - tile * blocks;
    \\    if (tile >= (rows + 15) / 16) return;
    \\    const unsigned r = lane >> 1, upper = lane & 1, row = tile * 16 + r;
    \\    float v[16], amax = 0.0f;
    \\#pragma unroll
    \\    for (unsigned i = 0; i < 16; ++i) {
    \\        v[i] = row < rows ? input[(size_t)row * in_dim + block * 32 + upper * 16 + i] : 0.0f;
    \\        amax = fmaxf(amax, fabsf(v[i]));
    \\    }
    \\    amax = fmaxf(amax, __shfl_xor_sync(0xffffffffu, amax, 1));
    \\    const float scale = amax / 127.0f, inverse = scale != 0.0f ? 1.0f / scale : 0.0f;
    \\    unsigned char *out = dst + (size_t)record * 576;
    \\    unsigned *words = reinterpret_cast<unsigned *>(out);
    \\#pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i)
    \\        words[((r & 7) * 4 + i) * 4 + (r >> 3) + 2 * upper] = antfly_i8_tile_byte(v[4 * i], inverse) | (antfly_i8_tile_byte(v[4 * i + 1], inverse) << 8) |
    \\            (antfly_i8_tile_byte(v[4 * i + 2], inverse) << 16) | (antfly_i8_tile_byte(v[4 * i + 3], inverse) << 24);
    \\    if (!upper) reinterpret_cast<float *>(out + 512)[(r & 7) * 2 + (r >> 3)] = scale;
    \\}
    \\
    \\template <unsigned R, unsigned C>
    \\static __device__ __forceinline__ void antfly_dense_q4_0_i8_tile(
    \\    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    \\    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    \\    unsigned col0 = (blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5)) * 8 * C;
    \\    if (col0 >= out_dim) return;
    \\    // A ragged last column tile recomputes columns its neighbour also owns.
    \\    if (col0 + 8 * C > out_dim) col0 = out_dim - 8 * C;
    \\    const unsigned tile0 = blockIdx.x * R, row_tiles = (rows + 15) / 16, blocks = in_dim / 32;
    \\    const unsigned char *records[R];
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r) records[r] = tiles + (size_t)min(tile0 + r, row_tiles - 1) * blocks * 576;
    \\    const unsigned *columns[C];
    \\#pragma unroll
    \\    for (unsigned c = 0; c < C; ++c) columns[c] = reinterpret_cast<const unsigned *>(weight + (size_t)(col0 + c * 8 + n) * blocks * 18);
    \\    float acc[R][C][4] = {};
    \\    for (unsigned kb = 0; kb < blocks; kb += 2) {
    \\        uint4 a[2][R];
    \\        float2 input_scale[2][R];
    \\#pragma unroll
    \\        for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\            for (unsigned r = 0; r < R; ++r) {
    \\                const unsigned char *record = records[r] + (size_t)(kb + step) * 576;
    \\                a[step][r] = reinterpret_cast<const uint4 *>(record)[lane];
    \\                input_scale[step][r] = reinterpret_cast<const float2 *>(record + 512)[n];
    \\            }
    \\        AntflyQ4BlockPair w[C];
    \\#pragma unroll
    \\        for (unsigned c = 0; c < C; ++c) w[c] = antfly_dense_q4_0_block_pair(columns[c] + (size_t)(kb / 2) * 9, s);
    \\#pragma unroll
    \\        for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\            for (unsigned c = 0; c < C; ++c)
    \\#pragma unroll
    \\                for (unsigned r = 0; r < R; ++r) antfly_dense_q4_0_i8_step(acc[r][c], a[step][r], input_scale[step][r], w[c].lo[step], w[c].hi[step], w[c].scale[step]);
    \\    }
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r)
    \\#pragma unroll
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned row = (tile0 + r) * 16 + half * 8 + n;
    \\            if (row >= rows) continue;
    \\#pragma unroll
    \\            for (unsigned c = 0; c < C; ++c) {
    \\                float *out = dst + (size_t)row * out_dim + col0 + c * 8 + 2 * s;
    \\                out[0] = acc[r][c][half * 2];
    \\                out[1] = acc[r][c][half * 2 + 1];
    \\            }
    \\        }
    \\}
    \\
    \\// A warp owns 16R rows by one 32-column block of the gate and the up
    \\// weight. Its lanes then hold a row's 32 products four to a lane pair,
    \\// which is a record of the next projection's tiles.
    \\template <unsigned R>
    \\static __device__ __forceinline__ void antfly_gated_pair_q4_0_i8_tile(
    \\    unsigned char *dst, const unsigned char *tiles, const unsigned char *gate, const unsigned char *up,
    \\    unsigned rows, unsigned in_dim, unsigned out_dim, unsigned activation) {
    \\    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    \\    const unsigned out_block = blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5), out_blocks = out_dim / 32;
    \\    if (out_block >= out_blocks) return;
    \\    const unsigned tile0 = blockIdx.x * R, row_tiles = (rows + 15) / 16, blocks = in_dim / 32;
    \\    const unsigned char *records[R];
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r) records[r] = tiles + (size_t)min(tile0 + r, row_tiles - 1) * blocks * 576;
    \\    const unsigned *columns[2][4];
    \\#pragma unroll
    \\    for (unsigned c = 0; c < 4; ++c) {
    \\        columns[0][c] = reinterpret_cast<const unsigned *>(gate + (size_t)(out_block * 32 + c * 8 + n) * blocks * 18);
    \\        columns[1][c] = reinterpret_cast<const unsigned *>(up + (size_t)(out_block * 32 + c * 8 + n) * blocks * 18);
    \\    }
    \\    float acc[2][R][4][4] = {};
    \\    for (unsigned kb = 0; kb < blocks; kb += 2) {
    \\        uint4 a[2][R];
    \\        float2 input_scale[2][R];
    \\#pragma unroll
    \\        for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\            for (unsigned r = 0; r < R; ++r) {
    \\                const unsigned char *record = records[r] + (size_t)(kb + step) * 576;
    \\                a[step][r] = reinterpret_cast<const uint4 *>(record)[lane];
    \\                input_scale[step][r] = reinterpret_cast<const float2 *>(record + 512)[n];
    \\            }
    \\#pragma unroll
    \\        for (unsigned side = 0; side < 2; ++side)
    \\#pragma unroll
    \\            for (unsigned c = 0; c < 4; ++c) {
    \\                const AntflyQ4BlockPair w = antfly_dense_q4_0_block_pair(columns[side][c] + (size_t)(kb / 2) * 9, s);
    \\#pragma unroll
    \\                for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\                    for (unsigned r = 0; r < R; ++r) antfly_dense_q4_0_i8_step(acc[side][r][c], a[step][r], input_scale[step][r], w.lo[step], w.hi[step], w.scale[step]);
    \\            }
    \\    }
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r) {
    \\        if (tile0 + r >= row_tiles) continue;
    \\        unsigned char *out = dst + ((size_t)(tile0 + r) * out_blocks + out_block) * 576;
    \\        unsigned *words = reinterpret_cast<unsigned *>(out);
    \\#pragma unroll
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned row = (tile0 + r) * 16 + half * 8 + n;
    \\            float v[4][2], amax = 0.0f;
    \\#pragma unroll
    \\            for (unsigned c = 0; c < 4; ++c)
    \\#pragma unroll
    \\                for (unsigned e = 0; e < 2; ++e) {
    \\                    v[c][e] = row < rows ? __fmul_rn(antfly_i8_tile_activation(acc[0][r][c][half * 2 + e], activation), acc[1][r][c][half * 2 + e]) : 0.0f;
    \\                    amax = fmaxf(amax, fabsf(v[c][e]));
    \\                }
    \\            amax = fmaxf(amax, __shfl_xor_sync(0xffffffffu, amax, 1));
    \\            amax = fmaxf(amax, __shfl_xor_sync(0xffffffffu, amax, 2));
    \\            const float scale = amax / 127.0f, inverse = scale != 0.0f ? 1.0f / scale : 0.0f;
    \\            // Column tile c holds inputs 8c .. 8c + 7 of the record's block: word
    \\            // (c % 2) * 2 + s / 2 of its lower (c < 2) or upper sixteen, whose
    \\            // bytes 0..1 lane s even holds and 2..3 lane s + 1.
    \\#pragma unroll
    \\            for (unsigned c = 0; c < 4; ++c) {
    \\                const unsigned mine = antfly_i8_tile_byte(v[c][0], inverse) | (antfly_i8_tile_byte(v[c][1], inverse) << 8);
    \\                const unsigned other = __shfl_xor_sync(0xffffffffu, mine, 1);
    \\                words[(n * 4 + (c & 1) * 2 + (s >> 1)) * 4 + half + 2 * (c >> 1)] = (s & 1) ? (other | (mine << 16)) : (mine | (other << 16));
    \\            }
    \\            if (s == 0) reinterpret_cast<float *>(out + 512)[n * 2 + half] = scale;
    \\        }
    \\    }
    \\}
    \\// A warp owns 16R rows by 8C columns of a Q8_0 weight in the tensor-core
    \\// layout: scales of every block, then the blocks' 32 values. Lane (n, s)
    \\// takes words s and 4 + s of column n's block (inputs 4s .. 4s + 3 and
    \\// 16 + 4s ..) and the two scales of columns 2s and 2s + 1, its sums.
    \\template <unsigned R, unsigned C>
    \\static __device__ __forceinline__ void antfly_dense_q8_0_i8_tile(
    \\    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    \\    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    \\    unsigned col0 = (blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5)) * 8 * C;
    \\    if (col0 >= out_dim) return;
    \\    if (col0 + 8 * C > out_dim) col0 = out_dim - 8 * C;
    \\    const unsigned tile0 = blockIdx.x * R, row_tiles = (rows + 15) / 16, blocks = in_dim / 32;
    \\    const unsigned short *scales = reinterpret_cast<const unsigned short *>(weight);
    \\    const unsigned char *values = weight + (size_t)out_dim * blocks * 2;
    \\    const unsigned char *records[R];
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r) records[r] = tiles + (size_t)min(tile0 + r, row_tiles - 1) * blocks * 576;
    \\    const unsigned *columns[C];
    \\    const unsigned *column_scales[C][2];
    \\#pragma unroll
    \\    for (unsigned c = 0; c < C; ++c) {
    \\        columns[c] = reinterpret_cast<const unsigned *>(values + (size_t)(col0 + c * 8 + n) * blocks * 32);
    \\        column_scales[c][0] = reinterpret_cast<const unsigned *>(scales + (size_t)(col0 + c * 8 + 2 * s) * blocks);
    \\        column_scales[c][1] = reinterpret_cast<const unsigned *>(scales + (size_t)(col0 + c * 8 + 2 * s + 1) * blocks);
    \\    }
    \\    float acc[R][C][4] = {};
    \\    for (unsigned kb = 0; kb < blocks; kb += 2) {
    \\        uint4 a[2][R];
    \\        float2 input_scale[2][R];
    \\#pragma unroll
    \\        for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\            for (unsigned r = 0; r < R; ++r) {
    \\                const unsigned char *record = records[r] + (size_t)(kb + step) * 576;
    \\                a[step][r] = reinterpret_cast<const uint4 *>(record)[lane];
    \\                input_scale[step][r] = reinterpret_cast<const float2 *>(record + 512)[n];
    \\            }
    \\#pragma unroll
    \\        for (unsigned c = 0; c < C; ++c) {
    \\            const unsigned *block = columns[c] + (size_t)kb * 8;
    \\            const unsigned lo[2] = {block[s], block[8 + s]}, hi[2] = {block[4 + s], block[12 + s]};
    \\            const unsigned even = column_scales[c][0][kb / 2], odd = column_scales[c][1][kb / 2];
    \\            const float scale[2][2] = {
    \\                {__half2float(__ushort_as_half((unsigned short)even)), __half2float(__ushort_as_half((unsigned short)odd))},
    \\                {__half2float(__ushort_as_half((unsigned short)(even >> 16))), __half2float(__ushort_as_half((unsigned short)(odd >> 16)))},
    \\            };
    \\#pragma unroll
    \\            for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\                for (unsigned r = 0; r < R; ++r) antfly_dense_q4_0_i8_step(acc[r][c], a[step][r], input_scale[step][r], lo[step], hi[step], scale[step]);
    \\        }
    \\    }
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r)
    \\#pragma unroll
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned row = (tile0 + r) * 16 + half * 8 + n;
    \\            if (row >= rows) continue;
    \\#pragma unroll
    \\            for (unsigned c = 0; c < C; ++c) {
    \\                float *out = dst + (size_t)row * out_dim + col0 + c * 8 + 2 * s;
    \\                out[0] = acc[r][c][half * 2];
    \\                out[1] = acc[r][c][half * 2 + 1];
    \\            }
    \\        }
    \\}
    \\
    \\// One warp a record: route tile t, block k. Lane (n, s) takes words s and
    \\// s + 4 of rows n and n + 8 of the tile and the scales of row n (s = 0).
    \\extern "C" __global__ void antfly_routed_q8_1_records(unsigned char *records, const unsigned char *rows_q8_1, const unsigned *tags,
    \\                                                      unsigned tile_count, unsigned blocks, unsigned top_k, unsigned per_token) {
    \\    const unsigned lane = threadIdx.x & 31, record = blockIdx.x * (blockDim.x >> 5) + (threadIdx.x >> 5);
    \\    const unsigned t = record / blocks, k = record - t * blocks;
    \\    if (t >= tile_count) return;
    \\    const unsigned low = tags[t * 16 + lane / 4], high = tags[t * 16 + lane / 4 + 8], s = lane & 3;
    \\    uint4 w = make_uint4(0u, 0u, 0u, 0u);
    \\    float scale_low = 0.0f, scale_high = 0.0f;
    \\    if (low != 0xffffffffu) {
    \\        const unsigned row = per_token ? (low >> 8) / top_k : (low >> 8);
    \\        const unsigned char *b = rows_q8_1 + ((size_t)row * blocks + k) * 36;
    \\        w.x = reinterpret_cast<const unsigned *>(b + 4)[s];
    \\        w.z = reinterpret_cast<const unsigned *>(b + 4)[s + 4];
    \\        scale_low = __half2float(__ushort_as_half(*reinterpret_cast<const unsigned short *>(b)));
    \\    }
    \\    if (high != 0xffffffffu) {
    \\        const unsigned row = per_token ? (high >> 8) / top_k : (high >> 8);
    \\        const unsigned char *b = rows_q8_1 + ((size_t)row * blocks + k) * 36;
    \\        w.y = reinterpret_cast<const unsigned *>(b + 4)[s];
    \\        w.w = reinterpret_cast<const unsigned *>(b + 4)[s + 4];
    \\        scale_high = __half2float(__ushort_as_half(*reinterpret_cast<const unsigned short *>(b)));
    \\    }
    \\    unsigned char *out = records + ((size_t)t * blocks + k) * 576;
    \\    reinterpret_cast<uint4 *>(out)[lane] = w;
    \\    if (s == 0) reinterpret_cast<float2 *>(out + 512)[lane / 4] = make_float2(scale_low, scale_high);
    \\}
    \\
    \\// A warp owns R route tiles of one expert by 8C columns. All-padding
    \\// tiles take no products.
    \\template <unsigned R, unsigned C>
    \\static __device__ __forceinline__ void antfly_routed_q4_0_q8_1_records_tile(
    \\    float *dst, const unsigned char *records, const unsigned char *weight, const unsigned *tags, size_t expert_stride, unsigned blocks, unsigned out_dim) {
    \\    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    \\    const unsigned col0 = (blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5)) * 8 * C;
    \\    const unsigned tile0 = blockIdx.x * R, first = tags[tile0 * 16];
    \\    if (col0 >= out_dim || first == 0xffffffffu) return;
    \\    const unsigned char *bank = weight + (size_t)(first & 255u) * expert_stride;
    \\    bool live[R];
    \\    const unsigned char *rec[R];
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r) {
    \\        live[r] = tags[(tile0 + r) * 16] != 0xffffffffu;
    \\        rec[r] = records + (size_t)(tile0 + r) * blocks * 576;
    \\    }
    \\    const unsigned *columns[C];
    \\#pragma unroll
    \\    for (unsigned c = 0; c < C; ++c) columns[c] = reinterpret_cast<const unsigned *>(bank + (size_t)(col0 + c * 8 + n) * blocks * 18);
    \\    float acc[R][C][4] = {};
    \\    for (unsigned kb = 0; kb < blocks; kb += 2) {
    \\        uint4 a[2][R];
    \\        float2 input_scale[2][R];
    \\#pragma unroll
    \\        for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\            for (unsigned r = 0; r < R; ++r) {
    \\                const unsigned char *record = rec[r] + (size_t)(kb + step) * 576;
    \\                a[step][r] = live[r] ? reinterpret_cast<const uint4 *>(record)[lane] : make_uint4(0u, 0u, 0u, 0u);
    \\                input_scale[step][r] = live[r] ? reinterpret_cast<const float2 *>(record + 512)[n] : make_float2(0.0f, 0.0f);
    \\            }
    \\#pragma unroll
    \\        for (unsigned c = 0; c < C; ++c) {
    \\            const AntflyQ4BlockPair w = antfly_dense_q4_0_block_pair(columns[c] + (size_t)(kb / 2) * 9, s);
    \\#pragma unroll
    \\            for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\                for (unsigned r = 0; r < R; ++r)
    \\                    if (live[r]) antfly_dense_q4_0_i8_step(acc[r][c], a[step][r], input_scale[step][r], w.lo[step], w.hi[step], w.scale[step]);
    \\        }
    \\    }
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r)
    \\#pragma unroll
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned tag = tags[(tile0 + r) * 16 + half * 8 + n];
    \\            if (tag == 0xffffffffu) continue;
    \\#pragma unroll
    \\            for (unsigned c = 0; c < C; ++c) {
    \\                float *out = dst + (size_t)(tag >> 8) * out_dim + col0 + c * 8 + 2 * s;
    \\                out[0] = acc[r][c][half * 2];
    \\                out[1] = acc[r][c][half * 2 + 1];
    \\            }
    \\        }
    \\}
    \\
;

const cuda_routed_entry =
    \\extern "C" __global__ void {{name}}(
    \\    float *dst, const unsigned char *records, const unsigned char *weight, const unsigned *tags, size_t expert_stride, unsigned blocks, unsigned out_dim) {
    \\    antfly_routed_q4_0_q8_1_records_tile<{{row_tiles}}, {{column_tiles}}>(dst, records, weight, tags, expert_stride, blocks, out_dim);
    \\}
    \\
;

const cuda_projection_entry =
    \\extern "C" __global__ void {{name}}(
    \\    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    \\    antfly_dense_q4_0_i8_tile<{{row_tiles}}, {{column_tiles}}>(dst, tiles, weight, rows, in_dim, out_dim);
    \\}
    \\
;

const cuda_q8_projection_entry =
    \\extern "C" __global__ void {{name}}(
    \\    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    \\    antfly_dense_q8_0_i8_tile<{{row_tiles}}, {{column_tiles}}>(dst, tiles, weight, rows, in_dim, out_dim);
    \\}
    \\
;

const cuda_gated_pair_entry =
    \\extern "C" __global__ void {{name}}(
    \\    unsigned char *dst, const unsigned char *tiles, const unsigned char *gate, const unsigned char *up,
    \\    unsigned rows, unsigned in_dim, unsigned out_dim, unsigned activation) {
    \\    antfly_gated_pair_q4_0_i8_tile<{{row_tiles}}>(dst, tiles, gate, up, rows, in_dim, out_dim, activation);
    \\}
    \\
;

/// The standalone image's source.
pub const cuda_source = blk: {
    @setEvalBranchQuota(20000);
    var text: []const u8 = cuda_body;
    for (projection_tiles) |tile| text = text ++ source_template.render(cuda_projection_entry, .{
        .name = tile.name,
        .row_tiles = std.fmt.comptimePrint("{d}", .{tile.row_tiles}),
        .column_tiles = std.fmt.comptimePrint("{d}", .{tile.column_tiles}),
    });
    for (gated_pair_tiles) |tile| text = text ++ source_template.render(cuda_gated_pair_entry, .{
        .name = tile.name,
        .row_tiles = std.fmt.comptimePrint("{d}", .{tile.row_tiles}),
    });
    for (q8_projection_tiles) |tile| text = text ++ source_template.render(cuda_q8_projection_entry, .{
        .name = tile.name,
        .row_tiles = std.fmt.comptimePrint("{d}", .{tile.row_tiles}),
        .column_tiles = std.fmt.comptimePrint("{d}", .{tile.column_tiles}),
    });
    for (routed_tiles) |tile| text = text ++ source_template.render(cuda_routed_entry, .{
        .name = tile.name,
        .row_tiles = std.fmt.comptimePrint("{d}", .{tile.row_tiles}),
        .column_tiles = std.fmt.comptimePrint("{d}", .{tile.column_tiles}),
    });
    break :blk text;
};

/// Round half to even, as `__float2int_rn` does.
fn roundEven(value: f32) i32 {
    const floor = @floor(value);
    const diff = value - floor;
    var result: i32 = @intFromFloat(floor);
    if (diff > 0.5 or (diff == 0.5 and @mod(result, 2) != 0)) result += 1;
    return result;
}

/// Reference for one record: `values[row][input]` of up to sixteen rows.
pub fn quantizeRecord(values: []const [block_values]f32) [record_bytes]u8 {
    std.debug.assert(values.len <= tile_rows);
    var out: [record_bytes]u8 = @splat(0);
    for (values, 0..) |row, r| {
        var amax: f32 = 0;
        for (row) |v| amax = @max(amax, @abs(v));
        const scale = amax / 127.0;
        const inverse: f32 = if (scale != 0) 1.0 / scale else 0;
        std.mem.writeInt(u32, out[record_scale_offset + ((r % 8) * 2 + r / 8) * 4 ..][0..4], @bitCast(scale), .little);
        for (row, 0..) |v, i| {
            const q: i8 = @intCast(std.math.clamp(roundEven(v * inverse), -127, 127));
            const lane = (r % 8) * 4 + (i % 16) / 4;
            out[lane * 16 + (r / 8 + 2 * (i / 16)) * 4 + i % 4] = @bitCast(q);
        }
    }
    return out;
}

/// The int8 value and F32 scale a record holds for `(row, input)`.
pub fn recordValue(record: *const [record_bytes]u8, row: usize, input: usize) struct { q: i8, scale: f32 } {
    const lane = (row % 8) * 4 + (input % 16) / 4;
    return .{
        .q = @bitCast(record[lane * 16 + (row / 8 + 2 * (input / 16)) * 4 + input % 4]),
        .scale = @bitCast(std.mem.readInt(u32, record[record_scale_offset + ((row % 8) * 2 + row / 8) * 4 ..][0..4], .little)),
    };
}

/// Reference sum for one output: `records` are the row's tile over the K
/// blocks, `weight` the output column's GGUF blocks.
pub fn projectReference(records: []const [record_bytes]u8, row: usize, weight: []const u8) f32 {
    std.debug.assert(weight.len == records.len * weight_block_bytes);
    var acc: f32 = 0;
    for (records, 0..) |*record, block| {
        const bytes = weight[block * weight_block_bytes ..][0..weight_block_bytes];
        const weight_scale: f32 = @as(f16, @bitCast(std.mem.readInt(u16, bytes[0..2], .little)));
        var dot: i32 = 0;
        for (0..block_values) |i| {
            const nibble: i32 = if (i < 16) bytes[2 + i] & 15 else bytes[2 + i - 16] >> 4;
            dot += @as(i32, recordValue(record, row, i).q) * (nibble - 8);
        }
        acc = @mulAdd(f32, weight_scale * recordValue(record, row, 0).scale, @floatFromInt(dot), acc);
    }
    return acc;
}

/// Reference sum for output `(row, column)` of a Q8_0 weight of `out_dim`
/// columns in the tensor-core layout (`q8WeightBytes`): the chain over the
/// blocks in order, one F32 product of the scales a block.
pub fn projectQ8Reference(records: []const [record_bytes]u8, row: usize, weight: []const u8, column: usize, out_dim: usize) f32 {
    const blocks = records.len;
    std.debug.assert(weight.len == q8WeightBytes(blocks * block_values, out_dim));
    const values = weight[out_dim * blocks * q8_block_scale_bytes ..];
    var acc: f32 = 0;
    for (records, 0..) |*record, block| {
        const index = column * blocks + block;
        const weight_scale: f32 = @as(f16, @bitCast(std.mem.readInt(u16, weight[index * q8_block_scale_bytes ..][0..2], .little)));
        var dot: i32 = 0;
        for (values[index * q8_block_values_bytes ..][0..block_values], 0..) |q, i| dot += @as(i32, recordValue(record, row, i).q) * @as(i8, @bitCast(q));
        acc = @mulAdd(f32, weight_scale * recordValue(record, row, 0).scale, @floatFromInt(dot), acc);
    }
    return acc;
}

test "dense Q8_0 i8 reference reads the tensor-core layout and sums blocks in order" {
    var rows: [2][block_values]f32 = @splat(@splat(0));
    for (0..block_values) |i| {
        rows[0][i] = @floatFromInt(@as(i32, @intCast(i)) - 16);
        rows[1][i] = 0.5;
    }
    rows[0][31] = 127;
    const record = quantizeRecord(&rows);
    const records = [_][record_bytes]u8{ record, record };
    // Two columns of two blocks: column 1 has scales 0.5 then 2, values
    // i - 16 then -1 everywhere.
    const out_dim = 2;
    var weight: [q8WeightBytes(2 * block_values, out_dim)]u8 = @splat(0);
    std.mem.writeInt(u16, weight[(1 * 2 + 0) * 2 ..][0..2], @bitCast(@as(f16, 0.5)), .little);
    std.mem.writeInt(u16, weight[(1 * 2 + 1) * 2 ..][0..2], @bitCast(@as(f16, 2)), .little);
    const values = weight[out_dim * 2 * 2 ..];
    for (0..block_values) |i| {
        values[(1 * 2 + 0) * 32 + i] = @bitCast(@as(i8, @intCast(@as(i32, @intCast(i)) - 16)));
        values[(1 * 2 + 1) * 32 + i] = @bitCast(@as(i8, -1));
    }
    // Row 1: 32 values of 127 at scale 0.5 / 127.
    const s: f32 = 0.5 / 127.0;
    var first_dot: i32 = 0;
    for (0..block_values) |i| first_dot += 127 * (@as(i32, @intCast(i)) - 16);
    const expected_first = @mulAdd(f32, 0.5 * s, @floatFromInt(first_dot), 0);
    const expected = @mulAdd(f32, 2.0 * s, -127.0 * 32.0, expected_first);
    try std.testing.expectEqual(expected, projectQ8Reference(&records, 1, &weight, 1, out_dim));
    // Column 0 is all zero scales and values.
    try std.testing.expectEqual(@as(f32, 0), projectQ8Reference(&records, 0, &weight, 0, out_dim));
    try std.testing.expectEqualStrings("antfly_dense_q8_0_i8_projection_m48n64", q8ProjectionTile(2048, 1024, 3072).name);
    try std.testing.expectEqualStrings("antfly_dense_q8_0_i8_projection_m64n48", q8ProjectionTile(2048, 3072, 1024).name);
    try std.testing.expect(q8Accepts(35, 1024, 2048));
    try std.testing.expect(!q8Accepts(35, 1024, 2016));
    try std.testing.expect(!q8Accepts(35, 1056, 2048));
}

test "dense Q4_0 i8 projection CUDA source carries the quantizer and every tile" {
    inline for (projection_tiles ++ gated_pair_tiles ++ q8_projection_tiles) |tile| {
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, "__global__ void " ++ tile.name ++ "("));
        try std.testing.expect(tile.row_tiles * tile.column_tiles * 4 <= 128);
    }
    inline for (gated_pair_tiles) |tile| try std.testing.expectEqual(@as(u32, block_values), tile.columns());
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, "__global__ void " ++ quantize_entry ++ "("));
    inline for (routed_tiles) |tile| {
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, "__global__ void " ++ tile.name ++ "("));
        try std.testing.expect(4 % tile.row_tiles == 0);
    }
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, "__global__ void " ++ routed_records_entry ++ "("));
    try std.testing.expectEqual(projection_tiles.len + gated_pair_tiles.len + q8_projection_tiles.len + routed_tiles.len + 2, std.mem.count(u8, cuda_source, "extern \"C\" __global__ void "));
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "antfly_dense_q4_0_i8_tile<3, 8>(") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "antfly_gated_pair_q4_0_i8_tile<4>(") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "{{") == null);
    try std.testing.expect(std.mem.endsWith(u8, cuda_source, "}\n"));
}

test "dense Q4_0 i8 projection picks tiles by row tiles and aspect" {
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m16n32", projectionTile(16, 2560, 10240).name);
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m32n32", projectionTile(31, 2560, 10240).name);
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m48n64", projectionTile(48, 10240, 2560).name);
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m48n64", projectionTile(2048, 2560, 10240).name);
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m64n48", projectionTile(2048, 10240, 2560).name);
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m80n32", projectionTile(2048, 2560, 2048).name);
    try std.testing.expectEqualStrings("antfly_dense_q4_0_i8_projection_m16n32", projectionTile(2048, 2560, 32).name);
    try std.testing.expectEqualStrings("antfly_gated_pair_q4_0_i8_row_tiles_m16", gatedPairTile(16).name);
    try std.testing.expectEqualStrings("antfly_gated_pair_q4_0_i8_row_tiles_m64", gatedPairTile(17).name);
    try std.testing.expect(accepts(35, 2560, 10240));
    try std.testing.expect(!accepts(35, 2592, 10240));
    try std.testing.expect(!accepts(35, 2560, 16));
    try std.testing.expectEqual(@as(usize, 3 * 80 * record_bytes), tileBytes(35, 2560));
}

test "dense Q4_0 i8 reference quantizes a record and sums blocks in order" {
    var rows: [3][block_values]f32 = @splat(@splat(0));
    for (0..block_values) |i| {
        rows[0][i] = @floatFromInt(@as(i32, @intCast(i)) - 16);
        rows[2][i] = 0.5;
    }
    rows[0][31] = 127;
    rows[0][1] = 2.5;
    rows[0][2] = 3.5;
    const record = quantizeRecord(&rows);
    try std.testing.expectEqual(@as(f32, 1), recordValue(&record, 0, 0).scale);
    try std.testing.expectEqual(@as(i8, -16), recordValue(&record, 0, 0).q);
    try std.testing.expectEqual(@as(i8, 2), recordValue(&record, 0, 1).q);
    try std.testing.expectEqual(@as(i8, 4), recordValue(&record, 0, 2).q);
    try std.testing.expectEqual(@as(i8, 127), recordValue(&record, 0, 31).q);
    try std.testing.expectEqual(@as(f32, 0), recordValue(&record, 1, 5).scale);
    try std.testing.expectEqual(@as(i8, 0), recordValue(&record, 1, 5).q);
    try std.testing.expectEqual(@as(i8, 127), recordValue(&record, 2, 17).q);
    try std.testing.expectEqual(@as(f32, 0.5 / 127.0), recordValue(&record, 2, 17).scale);
    // Row 9 of a full tile lands in the upper slot of lane row 1.
    var full: [16][block_values]f32 = @splat(@splat(0));
    full[9][20] = -3;
    const full_record = quantizeRecord(&full);
    try std.testing.expectEqual(@as(i8, -127), @as(i8, @bitCast(full_record[(1 * 4 + 1) * 16 + (1 + 2) * 4 + 0])));

    // Two blocks of one column: scale 0.5 with every weight 1 (nibble 9),
    // then scale 2 with weight -8 below and 7 above.
    var weight: [2 * weight_block_bytes]u8 = undefined;
    std.mem.writeInt(u16, weight[0..2], @bitCast(@as(f16, 0.5)), .little);
    @memset(weight[2..18], 0x99);
    std.mem.writeInt(u16, weight[18..20], @bitCast(@as(f16, 2)), .little);
    @memset(weight[20..36], 0xf0);
    const records = [_][record_bytes]u8{ record, record };
    // Row 2: 32 values of 127 at scale 0.5 / 127.
    const expected_first = @mulAdd(f32, 0.5 * @as(f32, 0.5 / 127.0), 127.0 * 32.0, 0);
    const expected = @mulAdd(f32, 2.0 * @as(f32, 0.5 / 127.0), 127.0 * 16.0 * (-8.0 + 7.0), expected_first);
    try std.testing.expectEqual(expected, projectReference(&records, 2, &weight));
}
