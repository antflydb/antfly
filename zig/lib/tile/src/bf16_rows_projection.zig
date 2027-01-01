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

//! A few BF16 activation rows times a BF16 weight on tensor cores, with each
//! output's arithmetic independent of the row count (`projection.bf16_rows`,
//! CUDA).
//!
//! `out[r, n] = sum_k x[r, k] * w[n, k]` (+ `bias[n]`) for one to 24 rows
//! `r`, F32 or BF16 out. One warp computes a tile of sixteen outputs for all
//! eight activation rows with m16n8k16 BF16 products and F32 accumulation:
//! weight rows are the products' left operand, activation rows the eight
//! columns of the right one, and rows past `rows` are zero columns, so a
//! row's outputs are the same bits whether it is projected alone or among
//! seven others. Nine to 16 and 17 to 24 rows add a second and third
//! group of eight columns that reuse every weight fragment (entries
//! `_rows16`, `_rows24`); each column's products and sums are unchanged, so
//! every row count up to 24 gives a row its one-row bits. A speculative verifier's rows therefore equal the one-row
//! decode step that would have produced them, and every row count reads
//! each weight once, so eight rows cost about what one does. Each lane loads sixteen bytes of two weight rows and of
//! one activation row per 32-wide chunk of the width, which feeds two
//! products (the width is taken in a lane-blocked order, the same for every
//! operand). A block's warps split one tile's width and add their partial
//! tiles in warp order (`Schedule`, chosen by the call's width only).
//!
//! The `antfly_q8_rows_projection_*` entries take Q8_0 weights (each row
//! `k` INT8 codes, then its `k / 32` F16 block scales; `q8RowBytes`) with
//! the same schedule: every chunk is one block, summed from zero by its
//! two products and scaled into the output's total once, so they keep the
//! row-count invariance. `antfly_q8_rows_restore_bf16` writes the BF16
//! products of code and scale for wide GEMMs (`k / 8 * n` threads).
//!
//! Launch contract (`antfly_bf16_rows_projection_{f32,bf16}_split{32,2}[_rows16,_rows24]`; two warps for inputs of 64 values or fewer, `Schedule.forInputs`):
//!
//! | buffers | grid | threads |
//! |---------|------|---------|
//! | out, x, w, bias (or 0) | ceil(n / (16 * tiles)) | 32 * split |
//!
//! Scalars: `rows` (1..8, 1..16 or 1..24 by entry), `k` (a multiple of 32), `n`, `has_bias`. `x` rows
//! are `k` values apart; `x` and `w` start 16-byte aligned. BF16 outputs
//! round once, after the bias.

pub const max_rows = 24;
/// Activation rows one column group of the products holds.
pub const group_rows = 8;
pub const width_multiple = 32;

/// `split` warps of one block over the width of `tiles` sixteen-output
/// tiles. Chosen by the call's whole output width (a stacked projection's
/// planes pass it too), never by the row count, since the split fixes each
/// output's summation order.
pub const Schedule = struct {
    split: u32,
    tiles: u32,

    /// Thirty-two warps over one tile at every width (GB10, weights read from
    /// DRAM as a decode step reads them: eight rotating copies, rows 1, 8
    /// and 24). Against the earlier eight-warp and eight-warp four-tile
    /// schedules, one row at 2304 x 8600 takes 173 instead of 198 us, at
    /// 2304 x 6552 134 instead of 146, at 3072 x 2304 67 instead of 68, the
    /// router (128 outputs) 4.5 instead of 5.1 and the vocabulary head
    /// 3867 instead of 3923 (plan-execution.md, the shared MoE block,
    /// 2026-12-29). `call_width` stays in the signature: a stacked
    /// projection's planes must keep one schedule.
    pub fn choose(call_width: usize) Schedule {
        _ = call_width;
        return .{ .split = 32, .tiles = 1 };
    }

    /// The schedule of a call over `k` inputs. Inputs of two 32-wide chunks
    /// or fewer (the 64-wide controller rank) take two warps: the 32-warp
    /// schedule leaves warps 2 to 31 without a chunk, and their zero
    /// partials, added after the first two in warp order, change no sum
    /// (beyond the sign of an exact zero), so the outputs are the same, at
    /// a sixteenth of the threads. Every row count of a call takes the same
    /// schedule.
    pub fn forInputs(k: usize, call_width: usize) Schedule {
        if (k <= 2 * width_multiple) return .{ .split = 2, .tiles = 1 };
        return choose(call_width);
    }

    pub fn threads(self: Schedule) u32 {
        return self.split * 32;
    }

    pub fn outputsPerBlock(self: Schedule) u32 {
        return 16 * self.tiles;
    }
};

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp16.h>
    \\#include <stdint.h>
    \\
    \\// A named namespace, not an anonymous one: NVCC names internal-linkage
    \\// symbols after the source path, which would make the PTX depend on the
    \\// checkout location.
    \\namespace antfly_bf16_rows {
    \\constexpr unsigned kTile = 16;
    \\
    \\__device__ __forceinline__ void antfly_bf16_rows_mma(float acc[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    \\    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
    \\                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%0,%1,%2,%3};"
    \\                 : "+f"(acc[0]), "+f"(acc[1]), "+f"(acc[2]), "+f"(acc[3])
    \\                 : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
    \\}
    \\
    \\// A block owns `tiles` tiles of sixteen outputs each and all eight
    \\// activation rows. Lane (g, t) = (lane / 4, lane % 4) loads sixteen bytes
    \\// of weight rows g and g + 8 of each tile and of activation row g at width
    \\// offset 32 c + 8 t, so one 32-wide chunk feeds two m16n8k16 products per
    \\// tile (the chunk's first and second eight values of each lane). The
    \\// block's `split` warps share the tiles, taking chunks warp, warp + split,
    \\// ..., and add their partial tiles in warp order. Rows past `rows` are
    \\// zero columns of the product, so a row's sums never depend on the others;
    \\// `tiles` only changes how many outputs share an activation load.
    \\template <bool f32_out, unsigned split, unsigned tiles, unsigned groups>
    \\__device__ __forceinline__ void antfly_bf16_rows_projection(
    \\    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias
    \\) {
    \\    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    \\    const unsigned g = lane / 4, t = lane % 4;
    \\    const unsigned n0 = blockIdx.x * kTile * tiles;
    \\    bool live_x[groups];
    \\    const uint4* xg[groups];
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < groups; ++j) {
    \\        live_x[j] = 8 * j + g < rows;
    \\        xg[j] = reinterpret_cast<const uint4*>(x + (size_t)(live_x[j] ? 8 * j + g : 0) * k);
    \\    }
    \\    const uint4* wa[tiles];
    \\    const uint4* wb[tiles];
    \\    bool row_a[tiles], row_b[tiles];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < tiles; ++i) {
    \\        row_a[i] = n0 + kTile * i + g < n;
    \\        row_b[i] = n0 + kTile * i + g + 8 < n;
    \\        wa[i] = reinterpret_cast<const uint4*>(w + (size_t)(row_a[i] ? n0 + kTile * i + g : 0) * k);
    \\        wb[i] = reinterpret_cast<const uint4*>(w + (size_t)(row_b[i] ? n0 + kTile * i + g + 8 : 0) * k);
    \\    }
    \\    const uint4 zero = make_uint4(0, 0, 0, 0);
    \\    float acc[tiles][groups][4];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < tiles; ++i)
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < groups; ++j) acc[i][j][0] = acc[i][j][1] = acc[i][j][2] = acc[i][j][3] = 0.0f;
    \\    const unsigned chunks = k / 32;
    \\    if (n0 < n && groups == 1) {
    \\        // One column group: a warp loads two of its chunks before either
    \\        // multiplies, then multiplies them in chunk order (the same
    \\        // products and sums as the loop below).
    \\        for (unsigned base = warp; base < chunks; base += 2 * split) {
    \\            uint4 v[2][groups], a[2][tiles], b[2][tiles];
    \\            #pragma unroll
    \\            for (unsigned d = 0; d < 2; ++d) {
    \\                const unsigned chunk = base + d * split;
    \\                const bool ok = chunk < chunks;
    \\                const unsigned at = chunk * 4 + t;
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < groups; ++j) v[d][j] = ok && live_x[j] ? __ldg(xg[j] + at) : zero;
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < tiles; ++i) {
    \\                    a[d][i] = ok && row_a[i] ? __ldg(wa[i] + at) : zero;
    \\                    b[d][i] = ok && row_b[i] ? __ldg(wb[i] + at) : zero;
    \\                }
    \\            }
    \\            #pragma unroll
    \\            for (unsigned d = 0; d < 2; ++d) {
    \\                if (base + d * split >= chunks) break;
    \\                #pragma unroll
    \\                for (unsigned i = 0; i < tiles; ++i) {
    \\                    #pragma unroll
    \\                    for (unsigned j = 0; j < groups; ++j) {
    \\                        antfly_bf16_rows_mma(acc[i][j], a[d][i].x, b[d][i].x, a[d][i].y, b[d][i].y, v[d][j].x, v[d][j].y);
    \\                        antfly_bf16_rows_mma(acc[i][j], a[d][i].z, b[d][i].z, a[d][i].w, b[d][i].w, v[d][j].z, v[d][j].w);
    \\                    }
    \\                }
    \\            }
    \\        }
    \\    } else if (n0 < n) {
    \\        #pragma unroll 2
    \\        for (unsigned chunk = warp; chunk < chunks; chunk += split) {
    \\            const unsigned at = chunk * 4 + t;
    \\            uint4 v[groups];
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < groups; ++j) v[j] = live_x[j] ? __ldg(xg[j] + at) : zero;
    \\            uint4 a[tiles], b[tiles];
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < tiles; ++i) {
    \\                a[i] = row_a[i] ? __ldg(wa[i] + at) : zero;
    \\                b[i] = row_b[i] ? __ldg(wb[i] + at) : zero;
    \\            }
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < tiles; ++i) {
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < groups; ++j) {
    \\                    antfly_bf16_rows_mma(acc[i][j], a[i].x, b[i].x, a[i].y, b[i].y, v[j].x, v[j].y);
    \\                    antfly_bf16_rows_mma(acc[i][j], a[i].z, b[i].z, a[i].w, b[i].w, v[j].z, v[j].w);
    \\                }
    \\            }
    \\        }
    \\    }
    \\    // acc[i][j][0..1]: output n0 + 16 i + g, rows 8 j + 2t and + 1; [2..3]: output + 8.
    \\    __shared__ float partial[split][kTile * tiles][8 * groups];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < tiles; ++i)
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < groups; ++j)
    \\            #pragma unroll
    \\            for (unsigned e = 0; e < 4; ++e) partial[warp][kTile * i + g + (e >= 2 ? 8 : 0)][8 * j + 2 * t + e % 2] = acc[i][j][e];
    \\    __syncthreads();
    \\    for (unsigned item = threadIdx.x; item < kTile * tiles * 8 * groups; item += split * 32) {
    \\        const unsigned column = n0 + item / (8 * groups), r = item % (8 * groups);
    \\        if (column >= n || r >= rows) continue;
    \\        float total = partial[0][item / (8 * groups)][r];
    \\        #pragma unroll
    \\        for (unsigned v = 1; v < split; ++v) total += partial[v][item / (8 * groups)][r];
    \\        const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    \\        const size_t index = (size_t)r * n + column;
    \\        if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    \\        else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
    \\    }
    \\}
    \\// Q8_0 weights: each weight row is `k` INT8 codes followed by its
    \\// `k / 32` F16 block scales (`q8_row_bytes`). A 32-wide chunk is one
    \\// block: lane (g, t) loads eight codes of weight rows g and g + 8 of each
    \\// tile, widens them to BF16 (exact for codes in [-127, 127]) and the
    \\// chunk's two products sum the block for all eight activation columns
    \\// from zero. Each block sum then joins its output's F32 total through one
    \\// fma with that row's scale, chunk by chunk, so the arithmetic of a
    \\// column is again independent of the other columns and of `rows`.
    \\__device__ __forceinline__ uint32_t antfly_q8_rows_pair(uint32_t codes, unsigned shift) {
    \\    const float lo = static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(codes >> shift)));
    \\    const float hi = static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(codes >> (shift + 8))));
    \\    return (__float_as_uint(lo) >> 16) | (__float_as_uint(hi) & 0xffff0000u);
    \\}
    \\
    \\template <bool f32_out, unsigned split, unsigned tiles, unsigned groups>
    \\__device__ __forceinline__ void antfly_q8_rows_projection(
    \\    void* out, const __nv_bfloat16* x, const uint8_t* w,
    \\    unsigned rows, unsigned k, unsigned n
    \\) {
    \\    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    \\    const unsigned g = lane / 4, t = lane % 4;
    \\    const unsigned n0 = blockIdx.x * kTile * tiles;
    \\    const size_t stride = (size_t)k + k / 16;
    \\    bool live_x[groups];
    \\    const uint4* xg[groups];
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < groups; ++j) {
    \\        live_x[j] = 8 * j + g < rows;
    \\        xg[j] = reinterpret_cast<const uint4*>(x + (size_t)(live_x[j] ? 8 * j + g : 0) * k);
    \\    }
    \\    const uint8_t* wa[tiles];
    \\    const uint8_t* wb[tiles];
    \\    bool row_a[tiles], row_b[tiles];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < tiles; ++i) {
    \\        row_a[i] = n0 + kTile * i + g < n;
    \\        row_b[i] = n0 + kTile * i + g + 8 < n;
    \\        wa[i] = w + (row_a[i] ? n0 + kTile * i + g : 0) * stride;
    \\        wb[i] = w + (row_b[i] ? n0 + kTile * i + g + 8 : 0) * stride;
    \\    }
    \\    const uint4 zero = make_uint4(0, 0, 0, 0);
    \\    float acc[tiles][groups][4];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < tiles; ++i)
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < groups; ++j) acc[i][j][0] = acc[i][j][1] = acc[i][j][2] = acc[i][j][3] = 0.0f;
    \\    if (n0 < n) {
    \\        const unsigned chunks = k / 32;
    \\        #pragma unroll 2
    \\        for (unsigned chunk = warp; chunk < chunks; chunk += split) {
    \\            const unsigned at = chunk * 4 + t;
    \\            uint4 v[groups];
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < groups; ++j) v[j] = live_x[j] ? __ldg(xg[j] + at) : zero;
    \\            uint2 ca[tiles], cb[tiles];
    \\            float sa[tiles], sb[tiles];
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < tiles; ++i) {
    \\                const size_t code_at = (size_t)chunk * 32 + 8 * t;
    \\                ca[i] = row_a[i] ? __ldg(reinterpret_cast<const uint2*>(wa[i] + code_at)) : make_uint2(0, 0);
    \\                cb[i] = row_b[i] ? __ldg(reinterpret_cast<const uint2*>(wb[i] + code_at)) : make_uint2(0, 0);
    \\                sa[i] = row_a[i] ? __half2float(__ldg(reinterpret_cast<const __half*>(wa[i] + k) + chunk)) : 0.0f;
    \\                sb[i] = row_b[i] ? __half2float(__ldg(reinterpret_cast<const __half*>(wb[i] + k) + chunk)) : 0.0f;
    \\            }
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < tiles; ++i) {
    \\                const uint32_t a0 = antfly_q8_rows_pair(ca[i].x, 0), a1 = antfly_q8_rows_pair(ca[i].x, 16);
    \\                const uint32_t a2 = antfly_q8_rows_pair(ca[i].y, 0), a3 = antfly_q8_rows_pair(ca[i].y, 16);
    \\                const uint32_t b0 = antfly_q8_rows_pair(cb[i].x, 0), b1 = antfly_q8_rows_pair(cb[i].x, 16);
    \\                const uint32_t b2 = antfly_q8_rows_pair(cb[i].y, 0), b3 = antfly_q8_rows_pair(cb[i].y, 16);
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < groups; ++j) {
    \\                    float block[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    \\                    antfly_bf16_rows_mma(block, a0, b0, a1, b1, v[j].x, v[j].y);
    \\                    antfly_bf16_rows_mma(block, a2, b2, a3, b3, v[j].z, v[j].w);
    \\                    acc[i][j][0] = __fmaf_rn(sa[i], block[0], acc[i][j][0]);
    \\                    acc[i][j][1] = __fmaf_rn(sa[i], block[1], acc[i][j][1]);
    \\                    acc[i][j][2] = __fmaf_rn(sb[i], block[2], acc[i][j][2]);
    \\                    acc[i][j][3] = __fmaf_rn(sb[i], block[3], acc[i][j][3]);
    \\                }
    \\            }
    \\        }
    \\    }
    \\    __shared__ float partial[split][kTile * tiles][8 * groups];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < tiles; ++i)
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < groups; ++j)
    \\            #pragma unroll
    \\            for (unsigned e = 0; e < 4; ++e) partial[warp][kTile * i + g + (e >= 2 ? 8 : 0)][8 * j + 2 * t + e % 2] = acc[i][j][e];
    \\    __syncthreads();
    \\    for (unsigned item = threadIdx.x; item < kTile * tiles * 8 * groups; item += split * 32) {
    \\        const unsigned column = n0 + item / (8 * groups), r = item % (8 * groups);
    \\        if (column >= n || r >= rows) continue;
    \\        float total = partial[0][item / (8 * groups)][r];
    \\        #pragma unroll
    \\        for (unsigned v = 1; v < split; ++v) total += partial[v][item / (8 * groups)][r];
    \\        const size_t index = (size_t)r * n + column;
    \\        if (f32_out) reinterpret_cast<float*>(out)[index] = total;
    \\        else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(total);
    \\    }
    \\}
    \\}  // namespace antfly_bf16_rows
    \\
    \\#define ANTFLY_BF16_ROWS_ENTRY(name, f32, split, tiles, groups, out_type) \
    \\extern "C" __global__ void __launch_bounds__(split * 32) name( \
    \\    out_type* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias, \
    \\    unsigned rows, unsigned k, unsigned n, unsigned has_bias \
    \\) { antfly_bf16_rows::antfly_bf16_rows_projection<f32, split, tiles, groups>(out, x, w, bias, rows, k, n, has_bias); }
    \\
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32, true, 32, 1, 1, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32_rows16, true, 32, 1, 2, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32_rows24, true, 32, 1, 3, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32, false, 32, 1, 1, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32_rows16, false, 32, 1, 2, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32_rows24, false, 32, 1, 3, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split2, true, 2, 1, 1, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split2_rows16, true, 2, 1, 2, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split2_rows24, true, 2, 1, 3, float)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split2, false, 2, 1, 1, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split2_rows16, false, 2, 1, 2, __nv_bfloat16)
    \\ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split2_rows24, false, 2, 1, 3, __nv_bfloat16)
    \\
    \\#define ANTFLY_Q8_ROWS_ENTRY(name, f32, split, tiles, groups, out_type) \
    \\extern "C" __global__ void __launch_bounds__(split * 32) name( \
    \\    out_type* out, const __nv_bfloat16* x, const uint8_t* w, unsigned rows, unsigned k, unsigned n \
    \\) { antfly_bf16_rows::antfly_q8_rows_projection<f32, split, tiles, groups>(out, x, w, rows, k, n); }
    \\
    \\ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split32, true, 32, 1, 1, float)
    \\ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split32_rows16, true, 32, 1, 2, float)
    \\ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_f32_split32_rows24, true, 32, 1, 3, float)
    \\ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split32, false, 32, 1, 1, __nv_bfloat16)
    \\ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split32_rows16, false, 32, 1, 2, __nv_bfloat16)
    \\ANTFLY_Q8_ROWS_ENTRY(antfly_q8_rows_projection_bf16_split32_rows24, false, 32, 1, 3, __nv_bfloat16)
    \\
    \\// Rows of a Q8_0 rows weight as BF16 products of code and scale, the
    \\// operand a wide GEMM reads: one thread per eight values.
    \\extern "C" __global__ void antfly_q8_rows_restore_bf16(
    \\    __nv_bfloat16* out, const uint8_t* w, unsigned k, unsigned n
    \\) {
    \\    const size_t item = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    \\    const size_t per_row = k / 8;
    \\    if (item >= per_row * n) return;
    \\    const size_t row = item / per_row, at = (item % per_row) * 8;
    \\    const uint8_t* source = w + row * ((size_t)k + k / 16);
    \\    const uint2 codes = *reinterpret_cast<const uint2*>(source + at);
    \\    const float scale = __half2float(reinterpret_cast<const __half*>(source + k)[at / 32]);
    \\    const uint32_t c[2] = {codes.x, codes.y};
    \\    uint32_t words[4];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const uint32_t code = c[i / 2];
    \\        const unsigned shift = (i % 2) * 16;
    \\        const __nv_bfloat16 lo = __float2bfloat16_rn(static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(code >> shift))) * scale);
    \\        const __nv_bfloat16 hi = __float2bfloat16_rn(static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(code >> (shift + 8)))) * scale);
    \\        words[i] = static_cast<uint32_t>(__bfloat16_as_ushort(lo)) | (static_cast<uint32_t>(__bfloat16_as_ushort(hi)) << 16);
    \\    }
    \\    *reinterpret_cast<uint4*>(out + row * k + at) = make_uint4(words[0], words[1], words[2], words[3]);
    \\}
    \\
;

const base_entries = [_][]const u8{ "antfly_bf16_rows_projection_f32_split32", "antfly_bf16_rows_projection_bf16_split32", "antfly_bf16_rows_projection_f32_split2", "antfly_bf16_rows_projection_bf16_split2" };

pub const entries = withGroups(base_entries);

/// The same schedule over Q8_0 weights (`q8RowBytes` a row), and the
/// restore a wide call's GEMM reads.
pub const q8_entries = withGroups(q8_base_entries) ++ [_][]const u8{"antfly_q8_rows_restore_bf16"};

const q8_base_entries = [_][]const u8{ "antfly_q8_rows_projection_f32_split32", "antfly_q8_rows_projection_bf16_split32" };

fn withGroups(comptime names: anytype) [3 * names.len][]const u8 {
    var all: [3 * names.len][]const u8 = undefined;
    for (names, 0..) |name, i| {
        all[3 * i] = name;
        all[3 * i + 1] = name ++ "_rows16";
        all[3 * i + 2] = name ++ "_rows24";
    }
    return all;
}

/// Bytes of one Q8_0 rows weight row of `k` inputs: `k` INT8 codes, then
/// `k / 32` F16 scales. `k` a multiple of 128 keeps every row 8-byte aligned.
pub fn q8RowBytes(k: usize) usize {
    return k + k / 16;
}

pub const q8_width_multiple = 128;

/// Column groups (entry suffix none, `_rows16`, `_rows24`) a row count takes.
pub fn groups(rows: usize) u32 {
    return @intCast((rows + group_rows - 1) / group_rows);
}

const std = @import("std");

test "BF16 rows projection marks every entry" {
    for (entries) |name| {
        var buf: [96]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, try std.fmt.bufPrint(&buf, "ANTFLY_BF16_ROWS_ENTRY({s},", .{name})));
    }
    for (q8_entries[0 .. q8_entries.len - 1]) |name| {
        var buf: [96]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_source, try std.fmt.bufPrint(&buf, "ANTFLY_Q8_ROWS_ENTRY({s},", .{name})));
    }
    try std.testing.expectEqual(@as(usize, 2448), q8RowBytes(2304));
    try std.testing.expect(std.mem.indexOf(u8, cuda_source, "live_x[j] = 8 * j + g < rows") != null);
}
