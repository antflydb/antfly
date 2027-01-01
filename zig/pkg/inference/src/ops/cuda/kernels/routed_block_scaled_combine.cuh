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

#pragma once

#include <cuda_bf16.h>
#include <stdint.h>

extern "C" __global__ void antfly_reduce_routed_rows_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input,
    uint32_t columns, uint32_t rows, uint32_t route_count
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned row = blockIdx.y;
    if (column >= columns || row >= rows) return;
    const size_t base = (size_t)row * route_count * columns + column;
    float sum = 0.0f;
    for (unsigned i = 0; i < route_count; ++i)
        sum += __bfloat162float(input[base + (size_t)i * columns]);
    output[(size_t)row * columns + column] = __float2bfloat16_rn(sum);
}

// Same per-row-contiguous route layout as `antfly_reduce_routed_rows_bf16`,
// weighting each route before the sum instead of after a pre-weighted
// activation: `route_weights` uses the same `[row * route_count + i]`
// layout the separate-gate/up activation kernels already take, since a
// routed row's routes are contiguous. The down projection must run on the
// unweighted activation (see `antfly_routed_swiglu_separate_bf16`) for calibrated
// NVFP4 quantization to see the magnitude it was calibrated against; this
// kernel applies the weight after that projection instead, matching the
// hand-built ModelOpt NVFP4 graph's `combine_routed_bf16`.
extern "C" __global__ void antfly_reduce_weighted_routed_rows_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, const float* route_weights,
    uint32_t columns, uint32_t rows, uint32_t route_count
) {
    const unsigned column = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned row = blockIdx.y;
    if (column >= columns || row >= rows) return;
    const size_t base = (size_t)row * route_count * columns + column;
    float sum = 0.0f;
    for (unsigned i = 0; i < route_count; ++i)
        sum += __bfloat162float(input[base + (size_t)i * columns]) * route_weights[(size_t)row * route_count + i];
    output[(size_t)row * columns + column] = __float2bfloat16_rn(sum);
}

extern "C" __global__ void antfly_combine_weighted_routed_outputs_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* expert, const float* weights,
    const uint32_t* inverse, unsigned width, unsigned topk
) {
    const unsigned c = blockIdx.x * blockDim.x + threadIdx.x;
    if (c >= width) return;
    const size_t base = (size_t)blockIdx.y * topk;
    float sum = 0;
    for (unsigned k = 0; k < topk; ++k) {
        const float v = __bfloat162float(expert[(size_t)inverse[base + k] * width + c]);
        sum += v * weights[base + k];
    }
    out[(size_t)blockIdx.y * width + c] = __float2bfloat16_rn(sum);
}
