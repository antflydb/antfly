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

//! Block-scaled weight expansion for CUDA (`block_scaled_weight_decode`):
//! frozen NVFP4 (E2M1 values, E4M3 scales per 16, per-expert F32 scale) and
//! MXFP8 (E4M3 values, E8M0 scales per 32) expert weights expanded to BF16 in
//! the GEMM's row order (optionally splitting interleaved gate/up rows), and
//! NF4 with 64-element absmax blocks to F16 and back.
//!
//! Tile codegen writes `cuda_header` to
//! `pkg/inference/src/ops/cuda/kernels/block_scaled_weight_decode_bf16.cuh`
//! (shared with the offline `kernels/block_scaled_weight_decode_bf16.cu`
//! library) and `cuda_source` to
//! `pkg/inference/src/ops/cuda/prototypes/block_scaled_weight_decode_bf16.cu`;
//! `scripts/regen_cuda_standalone.py` builds `block_scaled_weight_decode_bf16.ptx`
//! (CUDA 13.0, compute_80).

pub const cuda_header =
    \\#pragma once
    \\#include "quantize_bf16_nvfp4.cuh"
    \\#include "quantize_bf16_mxfp8.cuh"
    \\
    \\// Packed gate/up rows alternate in the checkpoint and are split for training.
    \\__device__ __forceinline__ unsigned antfly_packed_weight_index(
    \\    unsigned index, unsigned rows, unsigned columns, bool split_pairs
    \\) {
    \\    if (!split_pairs) return index;
    \\    const unsigned row = index / columns;
    \\    const unsigned half = rows / 2;
    \\    return ((row % half) * 2 + row / half) * columns + index % columns;
    \\}
    \\
    \\template<bool FP4>
    \\__device__ __forceinline__ void antfly_decode_weight_fragment_bf16(
    \\    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    \\    unsigned destination, unsigned source, float expert_scale
    \\) {
    \\    if constexpr (FP4) {
    \\        const float scale = antfly_nvfp4::e4m3(scales[source / 16]);
    \\        const uint16_t packed = reinterpret_cast<const uint16_t*>(values)[source / 4];
    \\        const float2 lo = __half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(packed & 255u, __NV_E2M1)));
    \\        const float2 hi = __half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(packed >> 8, __NV_E2M1)));
    \\        output[destination / 2] = __floats2bfloat162_rn((lo.x * scale) * expert_scale, (lo.y * scale) * expert_scale);
    \\        output[destination / 2 + 1] = __floats2bfloat162_rn((hi.x * scale) * expert_scale, (hi.y * scale) * expert_scale);
    \\    } else {
    \\        const float scale = antfly_mxfp8::e8m0(scales[source / 32]);
    \\        const uint32_t packed = reinterpret_cast<const uint32_t*>(values)[source / 4];
    \\        const float2 lo = __half22float2(static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(packed & 65535u, __NV_E4M3)));
    \\        const float2 hi = __half22float2(static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(packed >> 16, __NV_E4M3)));
    \\        output[destination / 2] = __floats2bfloat162_rn(lo.x * scale, lo.y * scale);
    \\        output[destination / 2 + 1] = __floats2bfloat162_rn(hi.x * scale, hi.y * scale);
    \\    }
    \\}
    \\
;

/// The standalone image's entries.
pub const cuda_source =
    \\#include "../kernels/block_scaled_weight_decode_bf16.cuh"
    \\
    \\extern "C" __global__ void antfly_decode_e2m1_e4m3_bf16(
    \\    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    \\    const float* amax, const float* denominator, unsigned rows, unsigned columns, unsigned split_pairs
    \\) {
    \\    const unsigned index = (blockIdx.x * blockDim.x + threadIdx.x) * 4;
    \\    if (index >= rows * columns) return;
    \\    const unsigned source = antfly_packed_weight_index(index, rows, columns, split_pairs != 0);
    \\    antfly_decode_weight_fragment_bf16<true>(output, values, scales, index, source, *amax / *denominator);
    \\}
    \\
    \\extern "C" __global__ void antfly_decode_e4m3_e8m0_bf16(
    \\    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    \\    unsigned rows, unsigned columns, unsigned split_pairs
    \\) {
    \\    const unsigned index = (blockIdx.x * blockDim.x + threadIdx.x) * 4;
    \\    if (index >= rows * columns) return;
    \\    const unsigned source = antfly_packed_weight_index(index, rows, columns, split_pairs != 0);
    \\    antfly_decode_weight_fragment_bf16<false>(output, values, scales, index, source, 1.0f);
    \\}
    \\
    \\struct NormalFloat4Levels { float values[16]; };
    \\
    \\// Each byte holds consecutive values, low nibble first. The caller supplies the
    \\// same reconstruction levels used by the host quantizer.
    \\extern "C" __global__ void antfly_decode_nf4_block64_f16(
    \\    __half* output, const uint8_t* codes, const float* absmax, unsigned count,
    \\    NormalFloat4Levels levels
    \\) {
    \\    const unsigned pair = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned i = pair * 2;
    \\    if (i >= count) return;
    \\    const uint8_t code = codes[pair];
    \\    const float scale = absmax[pair / 32];
    \\    const float low = levels.values[code & 15] * scale;
    \\    if (i + 1 == count) {
    \\        output[i] = __float2half_rn(low);
    \\    } else {
    \\        const float high = levels.values[code >> 4] * scale;
    \\        reinterpret_cast<__half2*>(output)[pair] = __floats2half2_rn(low, high);
    \\    }
    \\}
    \\
    \\// Quantize a pair in each lane against the shared 64-element absmax.
    \\// A negative scale reports an input that would overflow the frozen F16 base.
    \\__device__ __forceinline__ unsigned nearest_nf4(float value, const NormalFloat4Levels& levels) {
    \\    unsigned lo = 0;
    \\    unsigned hi = 15;
    \\    #pragma unroll
    \\    for (int i = 0; i < 4; ++i) {
    \\        const unsigned mid = (lo + hi) / 2;
    \\        if (levels.values[mid] < value) lo = mid;
    \\        else hi = mid;
    \\    }
    \\    return fabsf(value - levels.values[lo]) <= fabsf(value - levels.values[hi]) ? lo : hi;
    \\}
    \\
    \\extern "C" __global__ void antfly_encode_bf16_nf4_block64(
    \\    uint8_t* codes, float* scales, const __nv_bfloat16* input, unsigned count,
    \\    NormalFloat4Levels levels
    \\) {
    \\    const unsigned pair = blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned i = pair * 2;
    \\    const float a = i < count ? __bfloat162float(input[i]) : 0.f;
    \\    const float b = i + 1 < count ? __bfloat162float(input[i+1]) : 0.f;
    \\    float scale = fmaxf(fabsf(a), fabsf(b));
    \\    const bool invalid = __any_sync(0xffffffff, !isfinite(a) || !isfinite(b) || scale > 65504.f);
    \\    #pragma unroll
    \\    for (int offset = 16; offset > 0; offset /= 2)
    \\        scale = fmaxf(scale, __shfl_xor_sync(0xffffffff, scale, offset));
    \\    if (i >= count) return;
    \\    if (scale == 0.f) scale = 1.f;
    \\    if ((threadIdx.x & 31) == 0) scales[pair / 32] = invalid ? -1.f : scale;
    \\    const unsigned low = nearest_nf4(__fdiv_rn(a, scale), levels);
    \\    const unsigned high = i+1 < count ? nearest_nf4(__fdiv_rn(b, scale), levels) : 0;
    \\    codes[pair] = uint8_t(low | (high << 4));
    \\}
    \\
;
