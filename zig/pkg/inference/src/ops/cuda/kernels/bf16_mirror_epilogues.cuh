// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cuda_bf16.h>

// tile-codegen:begin normalization.layer_norm_bf16_mirror family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Eight rows per 256-thread block, one warp per row. With residual != 0
// the row is a[i] + b[i], recomputed in each pass as the F32 operator does.
extern "C" __global__ void antfly_layer_norm_residual_f32_bf16_mirror(
    float* output, __nv_bfloat16* mirror, const float* a, const float* b,
    const float* gamma, const float* beta, unsigned rows, unsigned width,
    float eps, unsigned residual) {
    const unsigned lane = threadIdx.x & 31u;
    const unsigned row = blockIdx.x * 8u + (threadIdx.x >> 5u);
    if (row >= rows) return;
    const unsigned base = row * width;
    float sum = 0.0f;
    for (unsigned d = lane; d < width; d += 32u)
        sum += (residual ? a[base+d] + b[base+d] : a[base+d]);
    for (int s = 16; s; s >>= 1) sum += __shfl_xor_sync(0xffffffffu, sum, s);
    const float mean = sum / float(width);
    float square = 0.0f;
    for (unsigned d = lane; d < width; d += 32u) {
        const float x = (residual ? a[base+d] + b[base+d] : a[base+d]) - mean;
        square += x*x;
    }
    for (int s = 16; s; s >>= 1) square += __shfl_xor_sync(0xffffffffu, square, s);
    const float inv = rsqrtf(square / float(width) + eps);
    for (unsigned d = lane; d < width; d += 32u) {
        const float x = (residual ? a[base+d] + b[base+d] : a[base+d]);
        const float value = (x-mean) * inv * gamma[d] + beta[d];
        output[base+d] = value;
        mirror[base+d] = __float2bfloat16_rn(value);
    }
}

// tile-codegen:end normalization.layer_norm_bf16_mirror family
// tile-codegen:begin elementwise.gelu_erf_bf16_mirror family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gelu_erf_f32_bf16_mirror(
    float* output, __nv_bfloat16* mirror, const float* input, unsigned count) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    const float x = input[i];
    const float value = 0.5f*x*(1.0f+erff(x*0.7071067811865476f));
    output[i] = value;
    mirror[i] = __float2bfloat16_rn(value);
}

// tile-codegen:end elementwise.gelu_erf_bf16_mirror family
