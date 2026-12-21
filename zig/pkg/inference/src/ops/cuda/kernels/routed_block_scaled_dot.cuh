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
#include "quantize_bf16_nvfp4.cuh"
#include "quantize_bf16_mxfp8.cuh"

namespace {

using antfly_nvfp4::e4m3;
using antfly_nvfp4::e2m1_twice;

using antfly_mxfp8::e8m0;

template <bool FP4>
__device__ void project(
    __nv_bfloat16* output,
    const uint8_t* act,
    const uint8_t* act_scales,
    const uint8_t* weights,
    const uint8_t* weight_scales,
    const uint32_t* experts,
    const float* outer_scale,
    uint32_t k,
    uint32_t n,
    uint32_t expert_count
) {
    constexpr unsigned block_values = FP4 ? 16 : 32;
    const unsigned lane = threadIdx.x & 31u;
    const unsigned column = blockIdx.x * (blockDim.x / 32u) + threadIdx.x / 32u;
    if (column >= n) return;
    const unsigned row = blockIdx.y;
    const unsigned expert = experts[row];
    if (expert >= expert_count) {
        if (lane == 0) output[(size_t)row * n + column] = __float2bfloat16_rn(0);
        return;
    }

    const size_t packed_k = FP4 ? k / 2 : k;
    const unsigned group_count = k / block_values;
    const size_t weight_row = (size_t)expert * n + column;
    const uint8_t* a = act + (size_t)row * packed_k;
    const uint8_t* w = weights + weight_row * packed_k;
    const uint8_t* sa = act_scales + (size_t)row * group_count;
    const uint8_t* sw = weight_scales + weight_row * group_count;
    float sum = 0.0f;
    for (unsigned group = lane; group < group_count; group += 32u) {
        if (FP4) {
            int dot = 0;
            #pragma unroll
            for (unsigned j = 0; j < 8u; ++j) {
                const uint32_t ai = a[group * 8u + j];
                const uint32_t wi = w[group * 8u + j];
                dot += e2m1_twice(ai) * e2m1_twice(wi);
                dot += e2m1_twice(ai >> 4) * e2m1_twice(wi >> 4);
            }
            const float scale = e4m3(sa[group]) * e4m3(sw[group]);
            sum = __fmaf_rn((float)dot * 0.25f, scale, sum);
        } else {
            const float input_scale = e8m0(sa[group]);
            const float weight_scale = e8m0(sw[group]);
            #pragma unroll
            for (unsigned j = 0; j < 32u; ++j) {
                const unsigned index = group * 32u + j;
                const float av = __bfloat162float(__float2bfloat16_rn(e4m3(a[index]) * input_scale));
                const float wv = __bfloat162float(__float2bfloat16_rn(e4m3(w[index]) * weight_scale));
                sum = __fmaf_rn(av, wv, sum);
            }
        }
    }
    #pragma unroll
    for (int stride = 16; stride > 0; stride >>= 1)
        sum += __shfl_down_sync(0xffffffffu, sum, stride);
    if (lane == 0) {
        if (FP4) sum *= outer_scale[row];
        output[(size_t)row * n + column] = __float2bfloat16_rn(sum);
    }
}

} // namespace

extern "C" __global__ void antfly_routed_e2m1_e4m3_projection_bf16(
    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
) {
    project<true>(out, a, as, w, ws, ids, scale, k, n, expert_count);
}

extern "C" __global__ void antfly_routed_e4m3_e8m0_projection_bf16(
    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
) {
    project<false>(out, a, as, w, ws, ids, scale, k, n, expert_count);
}
