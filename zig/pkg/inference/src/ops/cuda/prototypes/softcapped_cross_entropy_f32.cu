// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

#include <cuda_bf16.h>
#include "../kernels/row_program.cuh"

extern "C" __global__ void antfly_convert_bf16_f32(
    float* out, const __nv_bfloat16* input, unsigned elements
) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < elements) out[i] = __bfloat162float(input[i]);
}

extern "C" __global__ void antfly_convert_f32_bf16(
    __nv_bfloat16* out, const float* input, unsigned elements
) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < elements) out[i] = __float2bfloat16_rn(input[i]);
}

extern "C" __global__ void antfly_accumulate_f32(float* out, const float* addend, unsigned elements) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < elements) out[i] += addend[i];
}

extern "C" __global__ void antfly_zero_f32(float* out, unsigned elements) {
    const unsigned at = blockIdx.x * blockDim.x + threadIdx.x;
    if (at < elements) out[at] = 0.0f;
}

// One block owns a supervised token. Publish log-sum-exp loss and overwrite
// the additive logits with their VJP, including the softcap derivative.
extern "C" __global__ void antfly_softcapped_sparse_cross_entropy_f32(
    float* additive, float* losses, const float* base, const unsigned* targets,
    unsigned width, float cap, float inverse_rows
) {
    const size_t row = (size_t)blockIdx.x * width;
    const unsigned target = targets[blockIdx.x];
    __shared__ float partials[8];
    __shared__ float maximum, denominator;

    float local_max = -INFINITY;
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        const float t = tanhf((base[row + i] + additive[row + i]) / cap);
        additive[row + i] = t;
        local_max = fmaxf(local_max, cap * t);
    }
    float max_values[] = {local_max};
    float* const planes[] = {partials};
    antfly_warp_block_statistics<true, 1, 8>(max_values, planes,
        [&](const float* value) { maximum = value[0]; }, -INFINITY);
    __syncthreads();

    float local_sum = 0.0f;
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x)
        local_sum += expf(cap * additive[row + i] - maximum);
    float sum_values[] = {local_sum};
    antfly_warp_block_statistics<false, 1, 8>(sum_values, planes, [&](const float* value) {
        denominator = value[0];
        losses[blockIdx.x] = target < width
            ? logf(denominator) + (maximum - cap * additive[row + target])
            : NAN;
    });
    __syncthreads();

    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        const float t = additive[row + i];
        const float p = expf(cap * t - maximum) / denominator;
        additive[row + i] = (p - (i == target ? 1.0f : 0.0f)) * (1.0f - t * t) * inverse_rows;
    }
}
