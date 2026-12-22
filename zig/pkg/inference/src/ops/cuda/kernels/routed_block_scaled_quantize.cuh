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
#include <cuda_fp8.h>
#include <stdint.h>
#include "quantize_bf16_nvfp4.cuh"
#include "quantize_bf16_mxfp8.cuh"

namespace {

__device__ uint8_t e4m3_block(uint8_t* encoded, const __nv_bfloat16* source) {
    float maximum = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 32u; ++i)
        maximum = fmaxf(maximum, fabsf(__bfloat162float(source[i])));
    const unsigned exponent = antfly_mxfp8::block_exponent(maximum);
    const float inverse = antfly_mxfp8::inverse_scale(exponent);
    #pragma unroll
    for (unsigned i = 0; i < 32u; ++i)
        encoded[i] = __nv_cvt_float_to_fp8(__bfloat162float(source[i]) * inverse, __NV_SATFINITE, __NV_E4M3);
    return (uint8_t)exponent;
}

} // namespace

extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3(
    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    uint32_t width, uint32_t repeat, uint32_t expert_count
) {
    antfly_nvfp4::quantize_nvfp4_rows<false>(values, scales, outer, input, ids, weight_amax,
                                              weight_denominator, width, repeat, expert_count);
}

// ModelOpt NVFP4 checkpoints (Qwen4's routed experts) calibrate one scale
// per expert per projection instead of deriving it from each row's data.
extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3_calibrated(
    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    uint32_t width, uint32_t repeat, uint32_t expert_count, const float* calibrated_scale
) {
    antfly_nvfp4::quantize_nvfp4_rows<false>(values, scales, outer, input, ids, weight_amax,
                                              weight_denominator, width, repeat, expert_count, calibrated_scale);
}

extern "C" __global__ void antfly_quantize_bf16_rows_e4m3_e8m0(
    uint8_t* values, uint8_t* scales, float*, const __nv_bfloat16* input,
    const uint32_t*, const float*, const float*,
    uint32_t width, uint32_t repeat, uint32_t
) {
    const unsigned row = blockIdx.x;
    const unsigned group_count = width / 32u;
    const __nv_bfloat16* source = input + (size_t)(row / repeat) * width;
    for (unsigned group = threadIdx.x; group < group_count; group += blockDim.x) {
        uint8_t* dst = values + (size_t)row * width + group * 32u;
        scales[(size_t)row * group_count + group] = e4m3_block(dst, source + group * 32u);
    }
}
