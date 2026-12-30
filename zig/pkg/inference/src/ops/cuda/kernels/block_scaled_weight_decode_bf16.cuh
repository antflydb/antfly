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
#include "quantize_bf16_nvfp4.cuh"
#include "quantize_bf16_mxfp8.cuh"

// Packed gate/up rows alternate in the checkpoint and are split for training.
__device__ __forceinline__ unsigned antfly_packed_weight_index(
    unsigned index, unsigned rows, unsigned columns, bool split_pairs
) {
    if (!split_pairs) return index;
    const unsigned row = index / columns;
    const unsigned half = rows / 2;
    return ((row % half) * 2 + row / half) * columns + index % columns;
}

template<bool FP4>
__device__ __forceinline__ void antfly_decode_weight_fragment_bf16(
    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    unsigned destination, unsigned source, float expert_scale
) {
    if constexpr (FP4) {
        const float scale = antfly_nvfp4::e4m3(scales[source / 16]);
        const uint16_t packed = reinterpret_cast<const uint16_t*>(values)[source / 4];
        const float2 lo = __half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(packed & 255u, __NV_E2M1)));
        const float2 hi = __half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(packed >> 8, __NV_E2M1)));
        output[destination / 2] = __floats2bfloat162_rn((lo.x * scale) * expert_scale, (lo.y * scale) * expert_scale);
        output[destination / 2 + 1] = __floats2bfloat162_rn((hi.x * scale) * expert_scale, (hi.y * scale) * expert_scale);
    } else {
        const float scale = antfly_mxfp8::e8m0(scales[source / 32]);
        const uint32_t packed = reinterpret_cast<const uint32_t*>(values)[source / 4];
        const float2 lo = __half22float2(static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(packed & 65535u, __NV_E4M3)));
        const float2 hi = __half22float2(static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(packed >> 16, __NV_E4M3)));
        output[destination / 2] = __floats2bfloat162_rn(lo.x * scale, lo.y * scale);
        output[destination / 2 + 1] = __floats2bfloat162_rn(hi.x * scale, hi.y * scale);
    }
}
