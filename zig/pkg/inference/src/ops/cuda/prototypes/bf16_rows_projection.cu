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

#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <stdint.h>

// A named namespace, not an anonymous one: NVCC names internal-linkage
// symbols after the source path, which would make the PTX depend on the
// checkout location.
namespace antfly_bf16_rows {
constexpr unsigned kTile = 16;

__device__ __forceinline__ void antfly_bf16_rows_mma(float acc[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%0,%1,%2,%3};"
                 : "+f"(acc[0]), "+f"(acc[1]), "+f"(acc[2]), "+f"(acc[3])
                 : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
}

// A block owns `tiles` tiles of sixteen outputs each and all eight
// activation rows. Lane (g, t) = (lane / 4, lane % 4) loads sixteen bytes
// of weight rows g and g + 8 of each tile and of activation row g at width
// offset 32 c + 8 t, so one 32-wide chunk feeds two m16n8k16 products per
// tile (the chunk's first and second eight values of each lane). The
// block's `split` warps share the tiles, taking chunks warp, warp + split,
// ..., and add their partial tiles in warp order. Rows past `rows` are
// zero columns of the product, so a row's sums never depend on the others;
// `tiles` only changes how many outputs share an activation load.
template <bool f32_out, unsigned split, unsigned tiles, unsigned groups>
__device__ __forceinline__ void antfly_bf16_rows_projection(
    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    unsigned rows, unsigned k, unsigned n, unsigned has_bias
) {
    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    const unsigned g = lane / 4, t = lane % 4;
    const unsigned n0 = blockIdx.x * kTile * tiles;
    bool live_x[groups];
    const uint4* xg[groups];
    #pragma unroll
    for (unsigned j = 0; j < groups; ++j) {
        live_x[j] = 8 * j + g < rows;
        xg[j] = reinterpret_cast<const uint4*>(x + (size_t)(live_x[j] ? 8 * j + g : 0) * k);
    }
    const uint4* wa[tiles];
    const uint4* wb[tiles];
    bool row_a[tiles], row_b[tiles];
    #pragma unroll
    for (unsigned i = 0; i < tiles; ++i) {
        row_a[i] = n0 + kTile * i + g < n;
        row_b[i] = n0 + kTile * i + g + 8 < n;
        wa[i] = reinterpret_cast<const uint4*>(w + (size_t)(row_a[i] ? n0 + kTile * i + g : 0) * k);
        wb[i] = reinterpret_cast<const uint4*>(w + (size_t)(row_b[i] ? n0 + kTile * i + g + 8 : 0) * k);
    }
    const uint4 zero = make_uint4(0, 0, 0, 0);
    float acc[tiles][groups][4];
    #pragma unroll
    for (unsigned i = 0; i < tiles; ++i)
        #pragma unroll
        for (unsigned j = 0; j < groups; ++j) acc[i][j][0] = acc[i][j][1] = acc[i][j][2] = acc[i][j][3] = 0.0f;
    const unsigned chunks = k / 32;
    if (n0 < n && groups == 1) {
        // One column group: a warp loads two of its chunks before either
        // multiplies, then multiplies them in chunk order (the same
        // products and sums as the loop below).
        for (unsigned base = warp; base < chunks; base += 2 * split) {
            uint4 v[2][groups], a[2][tiles], b[2][tiles];
            #pragma unroll
            for (unsigned d = 0; d < 2; ++d) {
                const unsigned chunk = base + d * split;
                const bool ok = chunk < chunks;
                const unsigned at = chunk * 4 + t;
                #pragma unroll
                for (unsigned j = 0; j < groups; ++j) v[d][j] = ok && live_x[j] ? __ldg(xg[j] + at) : zero;
                #pragma unroll
                for (unsigned i = 0; i < tiles; ++i) {
                    a[d][i] = ok && row_a[i] ? __ldg(wa[i] + at) : zero;
                    b[d][i] = ok && row_b[i] ? __ldg(wb[i] + at) : zero;
                }
            }
            #pragma unroll
            for (unsigned d = 0; d < 2; ++d) {
                if (base + d * split >= chunks) break;
                #pragma unroll
                for (unsigned i = 0; i < tiles; ++i) {
                    #pragma unroll
                    for (unsigned j = 0; j < groups; ++j) {
                        antfly_bf16_rows_mma(acc[i][j], a[d][i].x, b[d][i].x, a[d][i].y, b[d][i].y, v[d][j].x, v[d][j].y);
                        antfly_bf16_rows_mma(acc[i][j], a[d][i].z, b[d][i].z, a[d][i].w, b[d][i].w, v[d][j].z, v[d][j].w);
                    }
                }
            }
        }
    } else if (n0 < n) {
        #pragma unroll 2
        for (unsigned chunk = warp; chunk < chunks; chunk += split) {
            const unsigned at = chunk * 4 + t;
            uint4 v[groups];
            #pragma unroll
            for (unsigned j = 0; j < groups; ++j) v[j] = live_x[j] ? __ldg(xg[j] + at) : zero;
            uint4 a[tiles], b[tiles];
            #pragma unroll
            for (unsigned i = 0; i < tiles; ++i) {
                a[i] = row_a[i] ? __ldg(wa[i] + at) : zero;
                b[i] = row_b[i] ? __ldg(wb[i] + at) : zero;
            }
            #pragma unroll
            for (unsigned i = 0; i < tiles; ++i) {
                #pragma unroll
                for (unsigned j = 0; j < groups; ++j) {
                    antfly_bf16_rows_mma(acc[i][j], a[i].x, b[i].x, a[i].y, b[i].y, v[j].x, v[j].y);
                    antfly_bf16_rows_mma(acc[i][j], a[i].z, b[i].z, a[i].w, b[i].w, v[j].z, v[j].w);
                }
            }
        }
    }
    // acc[i][j][0..1]: output n0 + 16 i + g, rows 8 j + 2t and + 1; [2..3]: output + 8.
    __shared__ float partial[split][kTile * tiles][8 * groups];
    #pragma unroll
    for (unsigned i = 0; i < tiles; ++i)
        #pragma unroll
        for (unsigned j = 0; j < groups; ++j)
            #pragma unroll
            for (unsigned e = 0; e < 4; ++e) partial[warp][kTile * i + g + (e >= 2 ? 8 : 0)][8 * j + 2 * t + e % 2] = acc[i][j][e];
    __syncthreads();
    for (unsigned item = threadIdx.x; item < kTile * tiles * 8 * groups; item += split * 32) {
        const unsigned column = n0 + item / (8 * groups), r = item % (8 * groups);
        if (column >= n || r >= rows) continue;
        float total = partial[0][item / (8 * groups)][r];
        #pragma unroll
        for (unsigned v = 1; v < split; ++v) total += partial[v][item / (8 * groups)][r];
        const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
        const size_t index = (size_t)r * n + column;
        if (f32_out) reinterpret_cast<float*>(out)[index] = value;
        else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
    }
}

// Q8_0 weights: each weight row is `k` INT8 codes followed by its
// `k / 32` F16 block scales (`q8_row_bytes`). A 32-wide chunk is one
// block: lane (g, t) loads eight codes of weight rows g and g + 8 of each
// tile, widens them to BF16 (exact for codes in [-127, 127]) and the
// chunk's two products sum the block for all eight activation columns
// from zero. Each block sum then joins its output's F32 total through one
// fma with that row's scale, chunk by chunk, so the arithmetic of a
// column is again independent of the other columns and of `rows`.
__device__ __forceinline__ uint32_t antfly_q8_rows_pair(uint32_t codes, unsigned shift) {
    const float lo = static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(codes >> shift)));
    const float hi = static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(codes >> (shift + 8))));
    return (__float_as_uint(lo) >> 16) | (__float_as_uint(hi) & 0xffff0000u);
}

template <bool f32_out, unsigned split, unsigned tiles, unsigned groups>
__device__ __forceinline__ void antfly_q8_rows_projection(
    void* out, const __nv_bfloat16* x, const uint8_t* w,
    unsigned rows, unsigned k, unsigned n
) {
    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    const unsigned g = lane / 4, t = lane % 4;
    const unsigned n0 = blockIdx.x * kTile * tiles;
    const size_t stride = (size_t)k + k / 16;
    bool live_x[groups];
    const uint4* xg[groups];
    #pragma unroll
    for (unsigned j = 0; j < groups; ++j) {
        live_x[j] = 8 * j + g < rows;
        xg[j] = reinterpret_cast<const uint4*>(x + (size_t)(live_x[j] ? 8 * j + g : 0) * k);
    }
    const uint8_t* wa[tiles];
    const uint8_t* wb[tiles];
    bool row_a[tiles], row_b[tiles];
    #pragma unroll
    for (unsigned i = 0; i < tiles; ++i) {
        row_a[i] = n0 + kTile * i + g < n;
        row_b[i] = n0 + kTile * i + g + 8 < n;
        wa[i] = w + (row_a[i] ? n0 + kTile * i + g : 0) * stride;
        wb[i] = w + (row_b[i] ? n0 + kTile * i + g + 8 : 0) * stride;
    }
    const uint4 zero = make_uint4(0, 0, 0, 0);
    float acc[tiles][groups][4];
    #pragma unroll
    for (unsigned i = 0; i < tiles; ++i)
        #pragma unroll
        for (unsigned j = 0; j < groups; ++j) acc[i][j][0] = acc[i][j][1] = acc[i][j][2] = acc[i][j][3] = 0.0f;
    if (n0 < n) {
        const unsigned chunks = k / 32;
        #pragma unroll 2
        for (unsigned chunk = warp; chunk < chunks; chunk += split) {
            const unsigned at = chunk * 4 + t;
            uint4 v[groups];
            #pragma unroll
            for (unsigned j = 0; j < groups; ++j) v[j] = live_x[j] ? __ldg(xg[j] + at) : zero;
            uint2 ca[tiles], cb[tiles];
            float sa[tiles], sb[tiles];
            #pragma unroll
            for (unsigned i = 0; i < tiles; ++i) {
                const size_t code_at = (size_t)chunk * 32 + 8 * t;
                ca[i] = row_a[i] ? __ldg(reinterpret_cast<const uint2*>(wa[i] + code_at)) : make_uint2(0, 0);
                cb[i] = row_b[i] ? __ldg(reinterpret_cast<const uint2*>(wb[i] + code_at)) : make_uint2(0, 0);
                sa[i] = row_a[i] ? __half2float(__ldg(reinterpret_cast<const __half*>(wa[i] + k) + chunk)) : 0.0f;
                sb[i] = row_b[i] ? __half2float(__ldg(reinterpret_cast<const __half*>(wb[i] + k) + chunk)) : 0.0f;
            }
            #pragma unroll
            for (unsigned i = 0; i < tiles; ++i) {
                const uint32_t a0 = antfly_q8_rows_pair(ca[i].x, 0), a1 = antfly_q8_rows_pair(ca[i].x, 16);
                const uint32_t a2 = antfly_q8_rows_pair(ca[i].y, 0), a3 = antfly_q8_rows_pair(ca[i].y, 16);
                const uint32_t b0 = antfly_q8_rows_pair(cb[i].x, 0), b1 = antfly_q8_rows_pair(cb[i].x, 16);
                const uint32_t b2 = antfly_q8_rows_pair(cb[i].y, 0), b3 = antfly_q8_rows_pair(cb[i].y, 16);
                #pragma unroll
                for (unsigned j = 0; j < groups; ++j) {
                    float block[4] = {0.0f, 0.0f, 0.0f, 0.0f};
                    antfly_bf16_rows_mma(block, a0, b0, a1, b1, v[j].x, v[j].y);
                    antfly_bf16_rows_mma(block, a2, b2, a3, b3, v[j].z, v[j].w);
                    acc[i][j][0] = __fmaf_rn(sa[i], block[0], acc[i][j][0]);
                    acc[i][j][1] = __fmaf_rn(sa[i], block[1], acc[i][j][1]);
                    acc[i][j][2] = __fmaf_rn(sb[i], block[2], acc[i][j][2]);
                    acc[i][j][3] = __fmaf_rn(sb[i], block[3], acc[i][j][3]);
                }
            }
        }
    }
    __shared__ float partial[split][kTile * tiles][8 * groups];
    #pragma unroll
    for (unsigned i = 0; i < tiles; ++i)
        #pragma unroll
        for (unsigned j = 0; j < groups; ++j)
            #pragma unroll
            for (unsigned e = 0; e < 4; ++e) partial[warp][kTile * i + g + (e >= 2 ? 8 : 0)][8 * j + 2 * t + e % 2] = acc[i][j][e];
    __syncthreads();
    for (unsigned item = threadIdx.x; item < kTile * tiles * 8 * groups; item += split * 32) {
        const unsigned column = n0 + item / (8 * groups), r = item % (8 * groups);
        if (column >= n || r >= rows) continue;
        float total = partial[0][item / (8 * groups)][r];
        #pragma unroll
        for (unsigned v = 1; v < split; ++v) total += partial[v][item / (8 * groups)][r];
        const size_t index = (size_t)r * n + column;
        if (f32_out) reinterpret_cast<float*>(out)[index] = total;
        else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(total);
    }
}
}  // namespace antfly_bf16_rows

#define ANTFLY_BF16_ROWS_ENTRY(name, f32, split, tiles, groups, out_type) \
extern "C" __global__ void __launch_bounds__(split * 32) name( \
    out_type* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias, \
    unsigned rows, unsigned k, unsigned n, unsigned has_bias \
) { antfly_bf16_rows::antfly_bf16_rows_projection<f32, split, tiles, groups>(out, x, w, bias, rows, k, n, has_bias); }

ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32, true, 32, 1, 1, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32_rows16, true, 32, 1, 2, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32_rows24, true, 32, 1, 3, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32, false, 32, 1, 1, __nv_bfloat16)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32_rows16, false, 32, 1, 2, __nv_bfloat16)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32_rows24, false, 32, 1, 3, __nv_bfloat16)

#define ANTFLY_Q8_ROWS_ENTRY(name, f32, split, tiles, groups, out_type) \
extern "C" __global__ void __launch_bounds__(split * 32) name( \
    out_type* out, const __nv_bfloat16* x, const uint8_t* w, unsigned rows, unsigned k, unsigned n \
) { antfly_bf16_rows::antfly_q8_rows_projection<f32, split, tiles, groups>(out, x, w, rows, k, n); }

ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split8, true, 8, 1, 1, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split8_rows16, true, 8, 1, 2, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split8_rows24, true, 8, 1, 3, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split8_tiles4, true, 8, 4, 1, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split8_tiles4_rows16, true, 8, 4, 2, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split8_tiles4_rows24, true, 8, 4, 3, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split32, true, 32, 1, 1, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split32_rows16, true, 32, 1, 2, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split32_rows24, true, 32, 1, 3, float)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split8, false, 8, 1, 1, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split8_rows16, false, 8, 1, 2, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split8_rows24, false, 8, 1, 3, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split8_tiles4, false, 8, 4, 1, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split8_tiles4_rows16, false, 8, 4, 2, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split8_tiles4_rows24, false, 8, 4, 3, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split32, false, 32, 1, 1, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split32_rows16, false, 32, 1, 2, __nv_bfloat16)
ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split32_rows24, false, 32, 1, 3, __nv_bfloat16)

// Rows of a Q8_0 rows weight as BF16 products of code and scale, the
// operand a wide GEMM reads: one thread per eight values.
extern "C" __global__ void antfly_q8_rows_restore_bf16(
    __nv_bfloat16* out, const uint8_t* w, unsigned k, unsigned n
) {
    const size_t item = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const size_t per_row = k / 8;
    if (item >= per_row * n) return;
    const size_t row = item / per_row, at = (item % per_row) * 8;
    const uint8_t* source = w + row * ((size_t)k + k / 16);
    const uint2 codes = *reinterpret_cast<const uint2*>(source + at);
    const float scale = __half2float(reinterpret_cast<const __half*>(source + k)[at / 32]);
    const uint32_t c[2] = {codes.x, codes.y};
    uint32_t words[4];
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const uint32_t code = c[i / 2];
        const unsigned shift = (i % 2) * 16;
        const __nv_bfloat16 lo = __float2bfloat16_rn(static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(code >> shift))) * scale);
        const __nv_bfloat16 hi = __float2bfloat16_rn(static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(code >> (shift + 8)))) * scale);
        words[i] = static_cast<uint32_t>(__bfloat16_as_ushort(lo)) | (static_cast<uint32_t>(__bfloat16_as_ushort(hi)) << 16);
    }
    *reinterpret_cast<uint4*>(out + row * k + at) = make_uint4(words[0], words[1], words[2], words[3]);
}
