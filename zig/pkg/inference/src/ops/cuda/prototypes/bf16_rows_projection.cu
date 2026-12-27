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
constexpr unsigned kMaxRows = 8;
constexpr unsigned kWarps = 8;

__device__ __forceinline__ float antfly_bf16_low(uint32_t word) { return __uint_as_float(word << 16); }
__device__ __forceinline__ float antfly_bf16_high(uint32_t word) { return __uint_as_float(word & 0xffff0000u); }

// Eight products of one 16-byte chunk, in index order.
__device__ __forceinline__ float antfly_bf16_chunk_dot(uint4 x, uint4 w, float acc) {
    const uint32_t xs[4] = {x.x, x.y, x.z, x.w};
    const uint32_t ws[4] = {w.x, w.y, w.z, w.w};
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        acc = __fmaf_rn(antfly_bf16_low(xs[i]), antfly_bf16_low(ws[i]), acc);
        acc = __fmaf_rn(antfly_bf16_high(xs[i]), antfly_bf16_high(ws[i]), acc);
    }
    return acc;
}

__device__ __forceinline__ float antfly_bf16_rows_warp_sum(float value) {
    #pragma unroll
    for (unsigned offset = 16; offset > 0; offset /= 2) value += __shfl_xor_sync(0xffffffffu, value, offset);
    return value;
}

// One output column group of `columns` outputs. `split` warps divide the
// chunks of a group (warp w takes chunks lane + 32 w, + 32 split, ...) and
// add their warp sums in warp order; with `split` 1 every warp owns its
// own group. Neither choice depends on the row count.
template <bool f32_out, unsigned columns, unsigned split>
__device__ __forceinline__ void antfly_bf16_rows_projection(
    void* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias,
    unsigned rows, unsigned k, unsigned n, unsigned has_bias
) {
    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    const unsigned group = split == 1 ? blockIdx.x * kWarps + warp : blockIdx.x;
    const unsigned first = group * columns;
    const unsigned part = split == 1 ? 0 : warp;
    const unsigned chunks = k / 8;
    const uint4* x4 = reinterpret_cast<const uint4*>(x);
    const uint4* w4[columns];
    bool live[columns];
    #pragma unroll
    for (unsigned c = 0; c < columns; ++c) {
        live[c] = first + c < n;
        w4[c] = reinterpret_cast<const uint4*>(w + (size_t)(live[c] ? first + c : 0) * k);
    }
    float acc[kMaxRows][columns];
    #pragma unroll
    for (unsigned r = 0; r < kMaxRows; ++r)
        #pragma unroll
        for (unsigned c = 0; c < columns; ++c) acc[r][c] = 0.0f;
    if (first < n) {
        for (unsigned chunk = lane + 32 * part; chunk < chunks; chunk += 32 * split) {
            uint4 wv[columns];
            #pragma unroll
            for (unsigned c = 0; c < columns; ++c) wv[c] = __ldg(w4[c] + chunk);
            #pragma unroll
            for (unsigned r = 0; r < kMaxRows; ++r) {
                if (r < rows) {
                    const uint4 xv = __ldg(x4 + (size_t)r * chunks + chunk);
                    #pragma unroll
                    for (unsigned c = 0; c < columns; ++c) acc[r][c] = antfly_bf16_chunk_dot(xv, wv[c], acc[r][c]);
                }
            }
        }
    }
    __shared__ float partial[split == 1 ? 1 : kWarps * kMaxRows * columns];
    #pragma unroll
    for (unsigned r = 0; r < kMaxRows; ++r) {
        if (r >= rows) break;
        #pragma unroll
        for (unsigned c = 0; c < columns; ++c) {
            float total = antfly_bf16_rows_warp_sum(acc[r][c]);
            if (split != 1) {
                if (lane == 0) partial[(warp * kMaxRows + r) * columns + c] = total;
                continue;
            }
            if (lane == 0 && live[c]) {
                const unsigned column = first + c;
                const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
                const size_t index = (size_t)r * n + column;
                if (f32_out) reinterpret_cast<float*>(out)[index] = value;
                else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
            }
        }
    }
    if (split == 1) return;
    __syncthreads();
    // One thread per (row, column) adds the warps' sums in warp order.
    const unsigned item = threadIdx.x;
    if (item >= rows * columns) return;
    const unsigned r = item / columns, c = item % columns;
    if (first + c >= n) return;
    float total = partial[r * columns + c];
    #pragma unroll
    for (unsigned v = 1; v < split; ++v) total += partial[(v * kMaxRows + r) * columns + c];
    const unsigned column = first + c;
    const float value = has_bias ? total + __bfloat162float(bias[column]) : total;
    const size_t index = (size_t)r * n + column;
    if (f32_out) reinterpret_cast<float*>(out)[index] = value;
    else reinterpret_cast<__nv_bfloat16*>(out)[index] = __float2bfloat16_rn(value);
}
}  // namespace

#define ANTFLY_BF16_ROWS_ENTRY(name, f32, columns, split, out_type) \
extern "C" __global__ void __launch_bounds__(256) name( \
    out_type* out, const __nv_bfloat16* x, const __nv_bfloat16* w, const __nv_bfloat16* bias, \
    unsigned rows, unsigned k, unsigned n, unsigned has_bias \
) { antfly_bf16_rows_projection<f32, columns, split>(out, x, w, bias, rows, k, n, has_bias); }

ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c2, true, 2, 1, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c4, true, 4, 1, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c8, true, 8, 1, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_f32_c2_split8, true, 2, 8, float)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c2, false, 2, 1, __nv_bfloat16)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c4, false, 4, 1, __nv_bfloat16)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c8, false, 8, 1, __nv_bfloat16)
ANTFLY_BF16_ROWS_ENTRY(antfly_bf16_rows_projection_bf16_c2_split8, false, 2, 8, __nv_bfloat16)
