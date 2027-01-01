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

//! Fused AdamW update in F32 for CUDA (`adamw_f32`): each moment is two
//! rounded FMAs and the bias corrections use the optimizer state's precision.
//!
//! Tile codegen writes this source to `pkg/inference/src/ops/cuda/prototypes/adamw_f32.cu`;
//! `scripts/regen_cuda_standalone.py` builds `adamw_f32.ptx` (CUDA 13.0, compute_80).

pub const cuda_source =
    \\#include <cuda_runtime.h>
    \\
    \\// The FP32 fused optimizer forms each moment with two rounded FMAs.
    \\// Bias corrections use the same precision as the optimizer state.
    \\extern "C" __global__ void antfly_adamw_f32_fused_moments(
    \\    float* weights, const float* gradients, float* means, float* variances,
    \\    unsigned count, float rate, float beta1, float beta2, float epsilon,
    \\    float decay, unsigned step
    \\) {
    \\    __shared__ float step_size, bias2_sqrt;
    \\    if (threadIdx.x == 0) {
    \\        step_size = rate / (1.0f - powf(beta1, float(step)));
    \\        bias2_sqrt = sqrtf(1.0f - powf(beta2, float(step)));
    \\    }
    \\    __syncthreads();
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const float g = gradients[i];
    \\    const float square = g * g;
    \\    const float mean = __fmaf_rn(beta1, means[i], __fmaf_rn(-beta1, g, g));
    \\    const float variance = __fmaf_rn(beta2, variances[i], __fmaf_rn(-beta2, square, square));
    \\    means[i] = mean;
    \\    variances[i] = variance;
    \\    const float denom = sqrtf(variance) / bias2_sqrt + epsilon;
    \\    float weight = weights[i];
    \\    if (decay != 0.0f) weight = __fmaf_rn(-rate * decay, weight, weight);
    \\    weights[i] = weight - (step_size * mean) / denom;
    \\}
    \\
    \\// Device-side optimizer status for a training step that reads nothing on the
    \\// host. state[0] counts applied updates (the Adam step), state[1] is 1 while
    \\// the current step is skipped, state[2] counts skipped steps and state[3]
    \\// holds the step's gradient scale (F32 bits). The gate runs once per step
    \\// before the updates: if every check value (gradient norms, per-row losses)
    \\// is finite it advances the step, otherwise it marks the step skipped and
    \\// the updates below leave every slot unchanged. With max_norm > 0 the first
    \\// norm_count checks are gradient norms: their FP64 root sum of squares
    \\// above max_norm sets the scale to max_norm / norm, as the host clip does.
    \\extern "C" __global__ void antfly_adamw_f32_step_gate(
    \\    unsigned* state, const float* checks, unsigned check_count,
    \\    unsigned norm_count, float max_norm
    \\) {
    \\    __shared__ int finite;
    \\    if (threadIdx.x == 0) finite = 1;
    \\    __syncthreads();
    \\    for (unsigned i = threadIdx.x; i < check_count; i += blockDim.x) {
    \\        if (!isfinite(checks[i])) finite = 0;
    \\    }
    \\    __syncthreads();
    \\    if (threadIdx.x != 0) return;
    \\    float scale = 1.0f;
    \\    if (finite && max_norm > 0.0f) {
    \\        double sum = 0.0;
    \\        for (unsigned i = 0; i < norm_count; ++i) {
    \\            const double norm = (double)checks[i];
    \\            sum = __dadd_rn(sum, __dmul_rn(norm, norm));
    \\        }
    \\        const double total = __dsqrt_rn(sum);
    \\        const double bound = (double)max_norm;
    \\        if (total > bound) scale = (float)__ddiv_rn(bound, total);
    \\    }
    \\    state[3] = __float_as_uint(scale);
    \\    if (finite) {
    \\        state[0] += 1u;
    \\        state[1] = 0u;
    \\    } else {
    \\        state[1] = 1u;
    \\        state[2] += 1u;
    \\    }
    \\}
    \\
    \\// antfly_adamw_f32_fused_moments with the step read from the gate's state:
    \\// the same arithmetic, so a planned step matches the host-stepped one bit
    \\// for bit, and a recorded launch serves every step. A clipped step first
    \\// scales the gradient with one rounded product and stores it back.
    \\extern "C" __global__ void antfly_adamw_f32_fused_moments_device_step(
    \\    float* weights, float* gradients, float* means, float* variances,
    \\    unsigned count, float rate, float beta1, float beta2, float epsilon,
    \\    float decay, const unsigned* state
    \\) {
    \\    if (state[1] != 0u) return;
    \\    const unsigned step = state[0];
    \\    __shared__ float step_size, bias2_sqrt;
    \\    if (threadIdx.x == 0) {
    \\        step_size = rate / (1.0f - powf(beta1, float(step)));
    \\        bias2_sqrt = sqrtf(1.0f - powf(beta2, float(step)));
    \\    }
    \\    __syncthreads();
    \\    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (i >= count) return;
    \\    const float scale = __uint_as_float(state[3]);
    \\    float g = gradients[i];
    \\    if (scale != 1.0f) {
    \\        g = __fmul_rn(g, scale);
    \\        gradients[i] = g;
    \\    }
    \\    const float square = g * g;
    \\    const float mean = __fmaf_rn(beta1, means[i], __fmaf_rn(-beta1, g, g));
    \\    const float variance = __fmaf_rn(beta2, variances[i], __fmaf_rn(-beta2, square, square));
    \\    means[i] = mean;
    \\    variances[i] = variance;
    \\    const float denom = sqrtf(variance) / bias2_sqrt + epsilon;
    \\    float weight = weights[i];
    \\    if (decay != 0.0f) weight = __fmaf_rn(-rate * decay, weight, weight);
    \\    weights[i] = weight - (step_size * mean) / denom;
    \\}
    \\
;
