// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "row_program.cuh"
#include "rotary_program.cuh"

// Gemma's spatial pairs occupy adjacent half-heads. Keep normalization,
// learned scale, rotary arithmetic and output in F32; avoid the generic
// reshape/transpose/position-upload sequence for each Q and K projection.
extern "C" __global__ __launch_bounds__(64) void antfly_gemma4_vision_norm_rope_f32(
    float* dst, const float* input, const float* weight,
    unsigned rows, unsigned grid_x, unsigned grid_y, float eps, float theta, float scale
) {
    const unsigned head = blockIdx.x, tid = threadIdx.x;
    if (head >= rows * 12u || blockDim.x != 64u || !grid_x || !grid_y) return;
    const unsigned base = head * 64u;
    const float x = input[base + tid];
    float sum = x * x;
    for (unsigned delta = 16u; delta; delta >>= 1u)
        sum += __shfl_down_sync(0xffffffffu, sum, delta);
    __shared__ float halves[2], normalized[64];
    if ((tid & 31u) == 0u) halves[tid >> 5u] = sum;
    __syncthreads();
    const float inverse = rsqrtf((halves[0] + halves[1]) * (1.0f / 64.0f) + eps);
    normalized[tid] = (x * inverse) * weight[tid];
    __syncthreads();
    if (tid < 32u) {
        const unsigned axis = tid / 16u, j = tid % 16u;
        const unsigned row = head / 12u;
        const unsigned position = axis == 0u ? row % grid_x : (row / grid_x) % grid_y;
        const float inverse_frequency = 1.0f / powf(theta, float(j * 2u) / 32.0f);
        const float angle = float(position) * inverse_frequency;
        const float c = cosf(angle), s = sinf(angle);
        const unsigned a = axis * 32u + j, b = a + 16u;
        const float va = normalized[a], vb = normalized[b];
        dst[base + a] = (va * c - vb * s) * scale;
        dst[base + b] = (vb * c + va * s) * scale;
    }
}

// One warp normalizes a 72-wide head. The generic 256-thread RMS tree adds
// elements 64..71 into 0..7, then 32..63 into 0..31, before the warp sum.
// Rotate the spatial pairs in their original physical layout.
extern "C" __global__ void antfly_spatial_rms_rope_f32_hd72(
    float* dst, const float* input, const float* weight,
    unsigned rows, unsigned grid_x, unsigned grid_y, float eps, float theta, float scale
) {
    const unsigned head = (blockIdx.x * blockDim.x + threadIdx.x) / 32u;
    if (head >= rows * 16u) return;
    const unsigned lane = threadIdx.x % 32u, base = head * 72u;
    const float x = input[base + lane], y = input[base + lane + 32u];
    float sum = __fmul_rn(x, x);
    if (lane < 8u) {
        const float z = input[base + lane + 64u];
        sum = __fadd_rn(sum, __fmul_rn(z, z));
    }
    sum = __fadd_rn(sum, __fmul_rn(y, y));
    sum = antfly_row_warp_sum(sum);
    const float inv = rsqrtf(__fdiv_rn(__shfl_sync(0xffffffffu, sum, 0), 72.0f) + eps);
    const unsigned row = head / 16u;
    for (unsigned pair = lane; pair < 36u; pair += 32u) {
        const auto indices = antfly_rotary_pair_indices<true, true>(pair, 18u);
        const unsigned a = indices.lo, b = indices.hi;
        const unsigned position = indices.axis ? (row / grid_x) % grid_y : row % grid_x;
        const float frequency = 1.0f / powf(theta, float(2u * indices.local) / 36.0f);
        const float angle = float(position) * frequency;
        const float c = cosf(angle), s = sinf(angle);
        const float left = (input[base + a] * inv) * weight[a];
        const float right = (input[base + b] * inv) * weight[b];
        dst[base + a] = antfly_rotary_component<antfly_rotary_products::f32_fused_left>(left, right, c, s, false) * scale;
        dst[base + b] = antfly_rotary_component<antfly_rotary_products::f32_fused_left>(left, right, c, s, true) * scale;
    }
}
