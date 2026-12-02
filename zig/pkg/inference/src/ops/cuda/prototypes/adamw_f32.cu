// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

#include <cuda_runtime.h>

// The FP32 fused optimizer forms each moment with two rounded FMAs.
// Bias corrections use the same precision as the optimizer state.
extern "C" __global__ void antfly_adamw_f32_fused_moments(
    float* weights, const float* gradients, float* means, float* variances,
    unsigned count, float rate, float beta1, float beta2, float epsilon,
    float decay, unsigned step
) {
    __shared__ float step_size, bias2_sqrt;
    if (threadIdx.x == 0) {
        step_size = rate / (1.0f - powf(beta1, float(step)));
        bias2_sqrt = sqrtf(1.0f - powf(beta2, float(step)));
    }
    __syncthreads();
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    const float g = gradients[i];
    const float square = g * g;
    const float mean = __fmaf_rn(beta1, means[i], __fmaf_rn(-beta1, g, g));
    const float variance = __fmaf_rn(beta2, variances[i], __fmaf_rn(-beta2, square, square));
    means[i] = mean;
    variances[i] = variance;
    const float denom = sqrtf(variance) / bias2_sqrt + epsilon;
    float weight = weights[i];
    if (decay != 0.0f) weight = __fmaf_rn(-rate * decay, weight, weight);
    weights[i] = weight - (step_size * mean) / denom;
}
