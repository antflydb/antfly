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
#include <stdint.h>

namespace {
constexpr unsigned kTile = 16;

__device__ __forceinline__ void antfly_bf16_rows_mma(float acc[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%0,%1,%2,%3};"
                 : "+f"(acc[0]), "+f"(acc[1]), "+f"(acc[2]), "+f"(acc[3])
                 : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
}

// A block owns a tile of sixteen outputs and all eight activation rows.
// Lane (g, t) = (lane / 4, lane % 4) loads sixteen bytes of weight rows
// g and g + 8 and of activation row g at width offset 32 c + 8 t, so one
// 32-wide chunk feeds two m16n8k16 products (the chunk's first and second
// eight values of each lane). The block's `split` warps share the tile, taking chunks
// warp, warp + split, ..., and add their tiles in warp order. Rows past
// `rows` are zero columns of the product, so a row's sums never depend on
// the others.
template <bool f32_out, unsigned split>
__device__ __forceinline__ void antfly_bf16_rows_projection(
    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    unsigned rows, unsigned k, unsigned n, unsigned has_bias
) {
    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    const unsigned g = lane / 4, t = lane % 4;
    const unsigned tile = blockIdx.x;
    const unsigned n0 = tile * kTile;
    const unsigned part = warp;
    const bool row_a = n0 + g < n, row_b = n0 + g + 8 < n, live_x = g < rows;
    const uint4* wa = reinterpret_cast<const uint4*>(w + (size_t)(row_a ? n0 + g : 0) * k);
    const uint4* wb = reinterpret_cast<const uint4*>(w + (size_t)(row_b ? n0 + g + 8 : 0) * k);
    const uint4* xg = reinterpret_cast<const uint4*>(x + (size_t)(live_x ? g : 0) * k);
    const uint4 zero = make_uint4(0, 0, 0, 0);
    float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    if (n0 < n) {
        const unsigned chunks = k / 32;
        for (unsigned chunk = part; chunk < chunks; chunk += split) {
            const unsigned at = chunk * 4 + t;
            const uint4 a = row_a ? __ldg(wa + at) : zero;
            const uint4 b = row_b ? __ldg(wb + at) : zero;
            const uint4 v = live_x ? __ldg(xg + at) : zero;
            antfly_bf16_rows_mma(acc, a.x, b.x, a.y, b.y, v.x, v.y);
            antfly_bf16_rows_mma(acc, a.z, b.z, a.w, b.w, v.z, v.w);
        }
    }
    // acc[0..1]: output n0 + g, rows 2t and 2t + 1; acc[2..3]: output n0 + g + 8.
    __shared__ float partial[split][kTile][8];
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) partial[warp][g + (i >= 2 ? 8 : 0)][2 * t + i % 2] = acc[i];
    __syncthreads();
    const unsigned item = threadIdx.x;
    if (item >= kTile * 8) return;
    const unsigned column = n0 + item / 8, r = item % 8;
    if (column >= n || r >= rows) return;
    float total = partial[0][item / 8][r];
    #pragma unroll
    for (unsigned v = 1; v < split; ++v) total += partial[v][item / 8][r];
    const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    const size_t index = (size_t)r * n + column;
    if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
}
}  // namespace

#define ANTFLY_BF16_ROWS_ENTRY(name, f32, split, out_type) \
extern "C" __global__ void __launch_bounds__(split * 32) name( \
    out_type* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias, \
    unsigned rows, unsigned k, unsigned n, unsigned has_bias \
) { antfly_bf16_rows_projection<f32, split>(out, x, w, bias, rows, k, n, has_bias); }

ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split8, true, 8, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_split32, true, 32, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split8, false, 8, __nv_bfloat16)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_split32, false, 32, __nv_bfloat16)
