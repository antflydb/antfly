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

#include <cuda_fp16.h>

// One m16n8k32 int8 product; `a` is a record's sixteen bytes of this lane.
static __device__ __forceinline__ void antfly_dense_i8_mma16x8x32(int (&dot)[4], const uint4 a, unsigned lo, unsigned hi) {
    int zero = 0;
    asm volatile("mma.sync.aligned.m16n8k32.row.col.s32.s8.s8.s32 "
                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%10,%10,%10,%10};"
                 : "=r"(dot[0]), "=r"(dot[1]), "=r"(dot[2]), "=r"(dot[3])
                 : "r"(a.x), "r"(a.y), "r"(a.z), "r"(a.w), "r"(lo), "r"(hi), "r"(zero));
}

// Two GGUF Q4_0 blocks of one output column are 36 bytes, nine aligned
// words: scale 0 and bytes 0..1 of block 0, its bytes 2..13, bytes 14..15
// and scale 1, then block 1's sixteen bytes. Lane (n, s) = (lane / 4,
// lane % 4) of column n takes bytes 4s .. 4s + 3 of both blocks as centred
// int8 fragments and the two scales of the columns its sums belong to.
struct AntflyQ4BlockPair {
    unsigned lo[2], hi[2];
    float scale[2][2];
};
static __device__ __forceinline__ AntflyQ4BlockPair antfly_dense_q4_0_block_pair(const unsigned *words, unsigned s) {
    const unsigned wa = words[s], wb = words[s + 1], wc = words[5 + s];
    const unsigned first = (wa >> 16) | (wb << 16);
    AntflyQ4BlockPair pair;
    pair.lo[0] = __vsub4(first & 0x0f0f0f0fu, 0x08080808u);
    pair.hi[0] = __vsub4((first >> 4) & 0x0f0f0f0fu, 0x08080808u);
    pair.lo[1] = __vsub4(wc & 0x0f0f0f0fu, 0x08080808u);
    pair.hi[1] = __vsub4((wc >> 4) & 0x0f0f0f0fu, 0x08080808u);
    // Scale 0 is the low half of word 0 (lane s = 0), scale 1 the high
    // half of word 4 (lane s = 3). Sums 2s and 2s + 1 are columns of
    // lanes 8s and 8s + 4.
    const float d0 = __half2float(__ushort_as_half((unsigned short)wa)), d1 = __half2float(__ushort_as_half((unsigned short)(wb >> 16)));
    pair.scale[0][0] = __shfl_sync(0xffffffffu, d0, s * 8);
    pair.scale[0][1] = __shfl_sync(0xffffffffu, d0, s * 8 + 4);
    pair.scale[1][0] = __shfl_sync(0xffffffffu, d1, s * 8 + 3);
    pair.scale[1][1] = __shfl_sync(0xffffffffu, d1, s * 8 + 7);
    return pair;
}

// One block's term of the chain for a 16 x 8 output tile.
static __device__ __forceinline__ void antfly_dense_q4_0_i8_step(float (&acc)[4], const uint4 a, const float2 input_scale, unsigned lo, unsigned hi, const float (&scale)[2]) {
    int dot[4];
    antfly_dense_i8_mma16x8x32(dot, a, lo, hi);
    acc[0] = __fmaf_rn(__fmul_rn(scale[0], input_scale.x), (float)dot[0], acc[0]);
    acc[1] = __fmaf_rn(__fmul_rn(scale[1], input_scale.x), (float)dot[1], acc[1]);
    acc[2] = __fmaf_rn(__fmul_rn(scale[0], input_scale.y), (float)dot[2], acc[2]);
    acc[3] = __fmaf_rn(__fmul_rn(scale[1], input_scale.y), (float)dot[3], acc[3]);
}

static __device__ __forceinline__ unsigned antfly_i8_tile_byte(float value, float inverse) {
    return (unsigned)(unsigned char)(signed char)max(-127, min(127, __float2int_rn(__fmul_rn(value, inverse))));
}

static __device__ __forceinline__ float antfly_i8_tile_activation(float x, unsigned activation) {
    if (activation <= 1u) return 0.5f * x * (1.0f + tanhf(0.7978845608028654f * (x + 0.044715f * x * x * x)));
    if (activation == 2u) return x / (1.0f + expf(-x));
    if (activation == 3u) return fmaxf(x, 0.0f);
    if (activation == 4u) return x / (1.0f + expf(-1.702f * x));
    const float r = fmaxf(x, 0.0f);
    return r * r;
}

// One warp a record: lane l quantizes sixteen values of row l / 2, the
// block's lower inputs for even l.
extern "C" __global__ void antfly_quantize_f32_i8_row_tiles(unsigned char *dst, const float *input, unsigned rows, unsigned in_dim) {
    const unsigned blocks = in_dim / 32, lane = threadIdx.x & 31;
    const unsigned record = blockIdx.x * (blockDim.x >> 5) + (threadIdx.x >> 5);
    const unsigned tile = record / blocks, block = record - tile * blocks;
    if (tile >= (rows + 15) / 16) return;
    const unsigned r = lane >> 1, upper = lane & 1, row = tile * 16 + r;
    float v[16], amax = 0.0f;
#pragma unroll
    for (unsigned i = 0; i < 16; ++i) {
        v[i] = row < rows ? input[(size_t)row * in_dim + block * 32 + upper * 16 + i] : 0.0f;
        amax = fmaxf(amax, fabsf(v[i]));
    }
    amax = fmaxf(amax, __shfl_xor_sync(0xffffffffu, amax, 1));
    const float scale = amax / 127.0f, inverse = scale != 0.0f ? 1.0f / scale : 0.0f;
    unsigned char *out = dst + (size_t)record * 576;
    unsigned *words = reinterpret_cast<unsigned *>(out);
#pragma unroll
    for (unsigned i = 0; i < 4; ++i)
        words[((r & 7) * 4 + i) * 4 + (r >> 3) + 2 * upper] = antfly_i8_tile_byte(v[4 * i], inverse) | (antfly_i8_tile_byte(v[4 * i + 1], inverse) << 8) |
            (antfly_i8_tile_byte(v[4 * i + 2], inverse) << 16) | (antfly_i8_tile_byte(v[4 * i + 3], inverse) << 24);
    if (!upper) reinterpret_cast<float *>(out + 512)[(r & 7) * 2 + (r >> 3)] = scale;
}

template <unsigned R, unsigned C>
static __device__ __forceinline__ void antfly_dense_q4_0_i8_tile(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    unsigned col0 = (blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5)) * 8 * C;
    if (col0 >= out_dim) return;
    // A ragged last column tile recomputes columns its neighbour also owns.
    if (col0 + 8 * C > out_dim) col0 = out_dim - 8 * C;
    const unsigned tile0 = blockIdx.x * R, row_tiles = (rows + 15) / 16, blocks = in_dim / 32;
    const unsigned char *records[R];
#pragma unroll
    for (unsigned r = 0; r < R; ++r) records[r] = tiles + (size_t)min(tile0 + r, row_tiles - 1) * blocks * 576;
    const unsigned *columns[C];
#pragma unroll
    for (unsigned c = 0; c < C; ++c) columns[c] = reinterpret_cast<const unsigned *>(weight + (size_t)(col0 + c * 8 + n) * blocks * 18);
    float acc[R][C][4] = {};
    for (unsigned kb = 0; kb < blocks; kb += 2) {
        uint4 a[2][R];
        float2 input_scale[2][R];
#pragma unroll
        for (unsigned step = 0; step < 2; ++step)
#pragma unroll
            for (unsigned r = 0; r < R; ++r) {
                const unsigned char *record = records[r] + (size_t)(kb + step) * 576;
                a[step][r] = reinterpret_cast<const uint4 *>(record)[lane];
                input_scale[step][r] = reinterpret_cast<const float2 *>(record + 512)[n];
            }
        AntflyQ4BlockPair w[C];
#pragma unroll
        for (unsigned c = 0; c < C; ++c) w[c] = antfly_dense_q4_0_block_pair(columns[c] + (size_t)(kb / 2) * 9, s);
#pragma unroll
        for (unsigned step = 0; step < 2; ++step)
#pragma unroll
            for (unsigned c = 0; c < C; ++c)
#pragma unroll
                for (unsigned r = 0; r < R; ++r) antfly_dense_q4_0_i8_step(acc[r][c], a[step][r], input_scale[step][r], w[c].lo[step], w[c].hi[step], w[c].scale[step]);
    }
#pragma unroll
    for (unsigned r = 0; r < R; ++r)
#pragma unroll
        for (unsigned half = 0; half < 2; ++half) {
            const unsigned row = (tile0 + r) * 16 + half * 8 + n;
            if (row >= rows) continue;
#pragma unroll
            for (unsigned c = 0; c < C; ++c) {
                float *out = dst + (size_t)row * out_dim + col0 + c * 8 + 2 * s;
                out[0] = acc[r][c][half * 2];
                out[1] = acc[r][c][half * 2 + 1];
            }
        }
}

// A warp owns 16R rows by one 32-column block of the gate and the up
// weight. Its lanes then hold a row's 32 products four to a lane pair,
// which is a record of the next projection's tiles.
template <unsigned R>
static __device__ __forceinline__ void antfly_gated_pair_q4_0_i8_tile(
    unsigned char *dst, const unsigned char *tiles, const unsigned char *gate, const unsigned char *up,
    unsigned rows, unsigned in_dim, unsigned out_dim, unsigned activation) {
    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    const unsigned out_block = blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5), out_blocks = out_dim / 32;
    if (out_block >= out_blocks) return;
    const unsigned tile0 = blockIdx.x * R, row_tiles = (rows + 15) / 16, blocks = in_dim / 32;
    const unsigned char *records[R];
#pragma unroll
    for (unsigned r = 0; r < R; ++r) records[r] = tiles + (size_t)min(tile0 + r, row_tiles - 1) * blocks * 576;
    const unsigned *columns[2][4];
#pragma unroll
    for (unsigned c = 0; c < 4; ++c) {
        columns[0][c] = reinterpret_cast<const unsigned *>(gate + (size_t)(out_block * 32 + c * 8 + n) * blocks * 18);
        columns[1][c] = reinterpret_cast<const unsigned *>(up + (size_t)(out_block * 32 + c * 8 + n) * blocks * 18);
    }
    float acc[2][R][4][4] = {};
    for (unsigned kb = 0; kb < blocks; kb += 2) {
        uint4 a[2][R];
        float2 input_scale[2][R];
#pragma unroll
        for (unsigned step = 0; step < 2; ++step)
#pragma unroll
            for (unsigned r = 0; r < R; ++r) {
                const unsigned char *record = records[r] + (size_t)(kb + step) * 576;
                a[step][r] = reinterpret_cast<const uint4 *>(record)[lane];
                input_scale[step][r] = reinterpret_cast<const float2 *>(record + 512)[n];
            }
#pragma unroll
        for (unsigned side = 0; side < 2; ++side)
#pragma unroll
            for (unsigned c = 0; c < 4; ++c) {
                const AntflyQ4BlockPair w = antfly_dense_q4_0_block_pair(columns[side][c] + (size_t)(kb / 2) * 9, s);
#pragma unroll
                for (unsigned step = 0; step < 2; ++step)
#pragma unroll
                    for (unsigned r = 0; r < R; ++r) antfly_dense_q4_0_i8_step(acc[side][r][c], a[step][r], input_scale[step][r], w.lo[step], w.hi[step], w.scale[step]);
            }
    }
#pragma unroll
    for (unsigned r = 0; r < R; ++r) {
        if (tile0 + r >= row_tiles) continue;
        unsigned char *out = dst + ((size_t)(tile0 + r) * out_blocks + out_block) * 576;
        unsigned *words = reinterpret_cast<unsigned *>(out);
#pragma unroll
        for (unsigned half = 0; half < 2; ++half) {
            const unsigned row = (tile0 + r) * 16 + half * 8 + n;
            float v[4][2], amax = 0.0f;
#pragma unroll
            for (unsigned c = 0; c < 4; ++c)
#pragma unroll
                for (unsigned e = 0; e < 2; ++e) {
                    v[c][e] = row < rows ? __fmul_rn(antfly_i8_tile_activation(acc[0][r][c][half * 2 + e], activation), acc[1][r][c][half * 2 + e]) : 0.0f;
                    amax = fmaxf(amax, fabsf(v[c][e]));
                }
            amax = fmaxf(amax, __shfl_xor_sync(0xffffffffu, amax, 1));
            amax = fmaxf(amax, __shfl_xor_sync(0xffffffffu, amax, 2));
            const float scale = amax / 127.0f, inverse = scale != 0.0f ? 1.0f / scale : 0.0f;
            // Column tile c holds inputs 8c .. 8c + 7 of the record's block: word
            // (c % 2) * 2 + s / 2 of its lower (c < 2) or upper sixteen, whose
            // bytes 0..1 lane s even holds and 2..3 lane s + 1.
#pragma unroll
            for (unsigned c = 0; c < 4; ++c) {
                const unsigned mine = antfly_i8_tile_byte(v[c][0], inverse) | (antfly_i8_tile_byte(v[c][1], inverse) << 8);
                const unsigned other = __shfl_xor_sync(0xffffffffu, mine, 1);
                words[(n * 4 + (c & 1) * 2 + (s >> 1)) * 4 + half + 2 * (c >> 1)] = (s & 1) ? (other | (mine << 16)) : (mine | (other << 16));
            }
            if (s == 0) reinterpret_cast<float *>(out + 512)[n * 2 + half] = scale;
        }
    }
}
// A warp owns 16R rows by 8C columns of a Q8_0 weight in the tensor-core
// layout: scales of every block, then the blocks' 32 values. Lane (n, s)
// takes words s and 4 + s of column n's block (inputs 4s .. 4s + 3 and
// 16 + 4s ..) and the two scales of columns 2s and 2s + 1, its sums.
template <unsigned R, unsigned C>
static __device__ __forceinline__ void antfly_dense_q8_0_i8_tile(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    unsigned col0 = (blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5)) * 8 * C;
    if (col0 >= out_dim) return;
    if (col0 + 8 * C > out_dim) col0 = out_dim - 8 * C;
    const unsigned tile0 = blockIdx.x * R, row_tiles = (rows + 15) / 16, blocks = in_dim / 32;
    const unsigned short *scales = reinterpret_cast<const unsigned short *>(weight);
    const unsigned char *values = weight + (size_t)out_dim * blocks * 2;
    const unsigned char *records[R];
#pragma unroll
    for (unsigned r = 0; r < R; ++r) records[r] = tiles + (size_t)min(tile0 + r, row_tiles - 1) * blocks * 576;
    const unsigned *columns[C];
    const unsigned *column_scales[C][2];
#pragma unroll
    for (unsigned c = 0; c < C; ++c) {
        columns[c] = reinterpret_cast<const unsigned *>(values + (size_t)(col0 + c * 8 + n) * blocks * 32);
        column_scales[c][0] = reinterpret_cast<const unsigned *>(scales + (size_t)(col0 + c * 8 + 2 * s) * blocks);
        column_scales[c][1] = reinterpret_cast<const unsigned *>(scales + (size_t)(col0 + c * 8 + 2 * s + 1) * blocks);
    }
    float acc[R][C][4] = {};
    for (unsigned kb = 0; kb < blocks; kb += 2) {
        uint4 a[2][R];
        float2 input_scale[2][R];
#pragma unroll
        for (unsigned step = 0; step < 2; ++step)
#pragma unroll
            for (unsigned r = 0; r < R; ++r) {
                const unsigned char *record = records[r] + (size_t)(kb + step) * 576;
                a[step][r] = reinterpret_cast<const uint4 *>(record)[lane];
                input_scale[step][r] = reinterpret_cast<const float2 *>(record + 512)[n];
            }
#pragma unroll
        for (unsigned c = 0; c < C; ++c) {
            const unsigned *block = columns[c] + (size_t)kb * 8;
            const unsigned lo[2] = {block[s], block[8 + s]}, hi[2] = {block[4 + s], block[12 + s]};
            const unsigned even = column_scales[c][0][kb / 2], odd = column_scales[c][1][kb / 2];
            const float scale[2][2] = {
                {__half2float(__ushort_as_half((unsigned short)even)), __half2float(__ushort_as_half((unsigned short)odd))},
                {__half2float(__ushort_as_half((unsigned short)(even >> 16))), __half2float(__ushort_as_half((unsigned short)(odd >> 16)))},
            };
#pragma unroll
            for (unsigned step = 0; step < 2; ++step)
#pragma unroll
                for (unsigned r = 0; r < R; ++r) antfly_dense_q4_0_i8_step(acc[r][c], a[step][r], input_scale[step][r], lo[step], hi[step], scale[step]);
        }
    }
#pragma unroll
    for (unsigned r = 0; r < R; ++r)
#pragma unroll
        for (unsigned half = 0; half < 2; ++half) {
            const unsigned row = (tile0 + r) * 16 + half * 8 + n;
            if (row >= rows) continue;
#pragma unroll
            for (unsigned c = 0; c < C; ++c) {
                float *out = dst + (size_t)row * out_dim + col0 + c * 8 + 2 * s;
                out[0] = acc[r][c][half * 2];
                out[1] = acc[r][c][half * 2 + 1];
            }
        }
}

// One warp a record: route tile t, block k. Lane (n, s) takes words s and
// s + 4 of rows n and n + 8 of the tile and the scales of row n (s = 0).
extern "C" __global__ void antfly_routed_q8_1_records(unsigned char *records, const unsigned char *rows_q8_1, const unsigned *tags,
                                                      unsigned tile_count, unsigned blocks, unsigned top_k, unsigned per_token) {
    const unsigned lane = threadIdx.x & 31, record = blockIdx.x * (blockDim.x >> 5) + (threadIdx.x >> 5);
    const unsigned t = record / blocks, k = record - t * blocks;
    if (t >= tile_count) return;
    const unsigned low = tags[t * 16 + lane / 4], high = tags[t * 16 + lane / 4 + 8], s = lane & 3;
    uint4 w = make_uint4(0u, 0u, 0u, 0u);
    float scale_low = 0.0f, scale_high = 0.0f;
    if (low != 0xffffffffu) {
        const unsigned row = per_token ? (low >> 8) / top_k : (low >> 8);
        const unsigned char *b = rows_q8_1 + ((size_t)row * blocks + k) * 36;
        w.x = reinterpret_cast<const unsigned *>(b + 4)[s];
        w.z = reinterpret_cast<const unsigned *>(b + 4)[s + 4];
        scale_low = __half2float(__ushort_as_half(*reinterpret_cast<const unsigned short *>(b)));
    }
    if (high != 0xffffffffu) {
        const unsigned row = per_token ? (high >> 8) / top_k : (high >> 8);
        const unsigned char *b = rows_q8_1 + ((size_t)row * blocks + k) * 36;
        w.y = reinterpret_cast<const unsigned *>(b + 4)[s];
        w.w = reinterpret_cast<const unsigned *>(b + 4)[s + 4];
        scale_high = __half2float(__ushort_as_half(*reinterpret_cast<const unsigned short *>(b)));
    }
    unsigned char *out = records + ((size_t)t * blocks + k) * 576;
    reinterpret_cast<uint4 *>(out)[lane] = w;
    if (s == 0) reinterpret_cast<float2 *>(out + 512)[lane / 4] = make_float2(scale_low, scale_high);
}

// A warp owns R route tiles of one expert by 8C columns. All-padding
// tiles take no products.
template <unsigned R, unsigned C>
static __device__ __forceinline__ void antfly_routed_q4_0_q8_1_records_tile(
    float *dst, const unsigned char *records, const unsigned char *weight, const unsigned *tags, size_t expert_stride, unsigned blocks, unsigned out_dim) {
    const unsigned lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    const unsigned col0 = (blockIdx.y * (blockDim.x >> 5) + (threadIdx.x >> 5)) * 8 * C;
    const unsigned tile0 = blockIdx.x * R, first = tags[tile0 * 16];
    if (col0 >= out_dim || first == 0xffffffffu) return;
    const unsigned char *bank = weight + (size_t)(first & 255u) * expert_stride;
    bool live[R];
    const unsigned char *rec[R];
#pragma unroll
    for (unsigned r = 0; r < R; ++r) {
        live[r] = tags[(tile0 + r) * 16] != 0xffffffffu;
        rec[r] = records + (size_t)(tile0 + r) * blocks * 576;
    }
    const unsigned *columns[C];
#pragma unroll
    for (unsigned c = 0; c < C; ++c) columns[c] = reinterpret_cast<const unsigned *>(bank + (size_t)(col0 + c * 8 + n) * blocks * 18);
    float acc[R][C][4] = {};
    for (unsigned kb = 0; kb < blocks; kb += 2) {
        uint4 a[2][R];
        float2 input_scale[2][R];
#pragma unroll
        for (unsigned step = 0; step < 2; ++step)
#pragma unroll
            for (unsigned r = 0; r < R; ++r) {
                const unsigned char *record = rec[r] + (size_t)(kb + step) * 576;
                a[step][r] = live[r] ? reinterpret_cast<const uint4 *>(record)[lane] : make_uint4(0u, 0u, 0u, 0u);
                input_scale[step][r] = live[r] ? reinterpret_cast<const float2 *>(record + 512)[n] : make_float2(0.0f, 0.0f);
            }
#pragma unroll
        for (unsigned c = 0; c < C; ++c) {
            const AntflyQ4BlockPair w = antfly_dense_q4_0_block_pair(columns[c] + (size_t)(kb / 2) * 9, s);
#pragma unroll
            for (unsigned step = 0; step < 2; ++step)
#pragma unroll
                for (unsigned r = 0; r < R; ++r)
                    if (live[r]) antfly_dense_q4_0_i8_step(acc[r][c], a[step][r], input_scale[step][r], w.lo[step], w.hi[step], w.scale[step]);
        }
    }
#pragma unroll
    for (unsigned r = 0; r < R; ++r)
#pragma unroll
        for (unsigned half = 0; half < 2; ++half) {
            const unsigned tag = tags[(tile0 + r) * 16 + half * 8 + n];
            if (tag == 0xffffffffu) continue;
#pragma unroll
            for (unsigned c = 0; c < C; ++c) {
                float *out = dst + (size_t)(tag >> 8) * out_dim + col0 + c * 8 + 2 * s;
                out[0] = acc[r][c][half * 2];
                out[1] = acc[r][c][half * 2 + 1];
            }
        }
}
extern "C" __global__ void antfly_dense_q4_0_i8_projection_m16n32(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_i8_tile<1, 4>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q4_0_i8_projection_m32n32(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_i8_tile<2, 4>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q4_0_i8_projection_m48n64(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_i8_tile<3, 8>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q4_0_i8_projection_m64n48(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_i8_tile<4, 6>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q4_0_i8_projection_m80n32(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q4_0_i8_tile<5, 4>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_gated_pair_q4_0_i8_row_tiles_m16(
    unsigned char *dst, const unsigned char *tiles, const unsigned char *gate, const unsigned char *up,
    unsigned rows, unsigned in_dim, unsigned out_dim, unsigned activation) {
    antfly_gated_pair_q4_0_i8_tile<1>(dst, tiles, gate, up, rows, in_dim, out_dim, activation);
}
extern "C" __global__ void antfly_gated_pair_q4_0_i8_row_tiles_m64(
    unsigned char *dst, const unsigned char *tiles, const unsigned char *gate, const unsigned char *up,
    unsigned rows, unsigned in_dim, unsigned out_dim, unsigned activation) {
    antfly_gated_pair_q4_0_i8_tile<4>(dst, tiles, gate, up, rows, in_dim, out_dim, activation);
}
extern "C" __global__ void antfly_dense_q8_0_i8_projection_m16n32(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q8_0_i8_tile<1, 4>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q8_0_i8_projection_m32n32(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q8_0_i8_tile<2, 4>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q8_0_i8_projection_m48n64(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q8_0_i8_tile<3, 8>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q8_0_i8_projection_m64n48(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q8_0_i8_tile<4, 6>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_dense_q8_0_i8_projection_m80n32(
    float *dst, const unsigned char *tiles, const unsigned char *weight, unsigned rows, unsigned in_dim, unsigned out_dim) {
    antfly_dense_q8_0_i8_tile<5, 4>(dst, tiles, weight, rows, in_dim, out_dim);
}
extern "C" __global__ void antfly_routed_q4_0_q8_1_records_m32n128(
    float *dst, const unsigned char *records, const unsigned char *weight, const unsigned *tags, size_t expert_stride, unsigned blocks, unsigned out_dim) {
    antfly_routed_q4_0_q8_1_records_tile<2, 16>(dst, records, weight, tags, expert_stride, blocks, out_dim);
}
