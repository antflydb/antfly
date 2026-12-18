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

#include <cuda_bf16.h>
#include <stdint.h>
#include <math.h>

#include "../kernels/row_program.cuh"

__device__ __forceinline__ float antfly_head_norm_factor(float square, unsigned dim, float clip, float eps) {
    square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
    return clip > 0 ? fminf(1.0f, clip / (sqrtf(square) + eps))
                    : rsqrtf(square / (float)dim + eps);
}

// Step 1: lane `lane` loads dims `32 i + lane`, weighted by `gamma`
// when it is present, and returns its partial sum of squares.
__device__ __forceinline__ float antfly_head_norm_load(
    float * values, const __nv_bfloat16 * input, const __nv_bfloat16 * gamma, size_t base, size_t gamma_base, unsigned dim, unsigned lane
) {
    float square = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = i * 32 + lane;
        values[i] = 0.0f;
        if (d < dim) {
            const float value = __bfloat162float(input[base + d]);
            values[i] = gamma ? value * __bfloat162float(gamma[gamma_base + d]) : value;
            square = __fmaf_rn(values[i], values[i], square);
        }
    }
    return square;
}

// The length scale of absolute position `absolute` (step 3).
__device__ __forceinline__ float antfly_head_norm_tau(unsigned absolute, unsigned log_floor, float log_alpha) {
    return log_floor != 0 && absolute > log_floor
        ? 1.0f + log_alpha * logf((float)absolute / (float)log_floor) : 1.0f;
}

// Step 3 over dims `32 i + lane` (or `4 lane + i` when `contiguous`).
__device__ __forceinline__ void antfly_head_norm_store(
    __nv_bfloat16 * output, size_t base, float * values, float factor, float tau, unsigned dim, unsigned lane, bool contiguous
) {
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = contiguous ? lane * 4 + i : i * 32 + lane;
        if (d < dim) {
            const __nv_bfloat16 rounded = __float2bfloat16_rn(values[i] * factor);
            output[base + d] = tau == 1.0f ? rounded : __float2bfloat16_rn(__bfloat162float(rounded) * tau);
        }
    }
}

namespace {

struct NormPlane {
    __nv_bfloat16* output;
    const __nv_bfloat16* input;
    const __nv_bfloat16* gamma;
    uint32_t dim;
    float clip;
};

struct NormPair {
    NormPlane planes[2];
};
static_assert(sizeof(NormPair) == 64, "head normalization pair ABI");

// The training order: lane `l` owns dims `4 l + i` at dim 128 and the
// squares add without fusion.
__device__ __forceinline__ float contiguous_load(
    float* values, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    size_t base, size_t gamma_base, unsigned dim, unsigned lane
) {
    float square = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = dim == 128 ? lane * 4 + i : i * 32 + lane;
        values[i] = 0.0f;
        if (d < dim) {
            const float value = __bfloat162float(input[base + d]);
            values[i] = gamma ? value * __bfloat162float(gamma[gamma_base + d]) : value;
            square = square + values[i] * values[i];
        }
    }
    return square;
}

template<bool reference = false>
__device__ __forceinline__ void normalize_heads(
    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    float clip, float eps, float log_alpha, unsigned row
) {
    const unsigned lane = threadIdx.x & 31;
    const size_t base = (size_t)row * dim;
    const size_t gamma_base = (size_t)(row % heads) * dim;
    float values[4];
    float norm;
    if constexpr (reference) {
        float square = contiguous_load(values, input, gamma, base, gamma_base, dim, lane);
        square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
        norm = clip > 0 ? fminf(1.0f, clip * __frcp_rn(sqrtf(square) + eps))
                        : rsqrtf(square / float(dim) + eps);
    } else {
        norm = antfly_head_norm_factor(antfly_head_norm_load(values, input, gamma, base, gamma_base, dim, lane), dim, clip, eps);
    }
    const float tau = antfly_head_norm_tau(position + row / heads + 1, log_floor, log_alpha);
    antfly_head_norm_store(output, base, values, norm, tau, dim, lane, reference && dim == 128);
}

} // namespace
extern "C" __global__ void antfly_head_scaled_norm_bf16(
    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    float clip, float eps, float log_alpha
) {
    normalize_heads(output, input, gamma, heads, dim, position, log_floor, clip, eps, log_alpha, blockIdx.x);
}

extern "C" __global__ void antfly_head_scaled_norm_pair_bf16(
    const __grid_constant__ NormPair pair, uint32_t heads, uint32_t position,
    uint32_t log_floor, float eps, float log_alpha
) {
    const NormPlane& plane = pair.planes[blockIdx.y];
    normalize_heads(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
                    plane.clip, eps, log_alpha, blockIdx.x);
}

extern "C" __global__ void antfly_head_scaled_norm_pair_at_position_bf16(
    const __grid_constant__ NormPair pair, uint32_t heads, const uint32_t* position,
    uint32_t log_floor, float eps, float log_alpha
) {
    const NormPlane& plane = pair.planes[blockIdx.y];
    normalize_heads(plane.output, plane.input, plane.gamma, heads, plane.dim, *position, log_floor,
                    plane.clip, eps, log_alpha, blockIdx.x);
}

extern "C" __global__ void antfly_head_scaled_norm_pair_warp4_bf16(const __grid_constant__ NormPair pair, unsigned heads, unsigned position,
                                         unsigned log_floor, float eps, float log_alpha, unsigned items) {
    const unsigned item = blockIdx.x * 4 + threadIdx.x / 32;
    if (item >= items) return;
    const auto& plane = pair.planes[blockIdx.y];
    normalize_heads(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
                    plane.clip, eps, log_alpha, item);
}

extern "C" __global__ void antfly_head_scaled_norm_input_vjp_bf16_f32(
    float* out, const __nv_bfloat16* input, const __nv_bfloat16* gamma, const float* upstream,
    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    float clip, float eps, float log_alpha
) {
    const unsigned row = blockIdx.x, head = row % heads, lane = threadIdx.x;
    const size_t base = (size_t)row * dim;
    const float tau = antfly_head_norm_tau(position + row / heads + 1, log_floor, log_alpha);
    float x[4] = {}, dy[4] = {}, scales[4] = {};
    float square = 0, cross = 0;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = i * 32u + lane;
        if (d < dim) {
            scales[i] = gamma ? __bfloat162float(gamma[head * dim + d]) : 1.0f;
            x[i] = __bfloat162float(input[base + d]) * scales[i];
            dy[i] = upstream[base + d] * tau;
            square = __fmaf_rn(x[i], x[i], square);
            cross = __fmaf_rn(x[i], dy[i], cross);
        }
    }
    square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
    cross = __shfl_sync(0xffffffffu, antfly_row_warp_sum(cross), 0);
    float factor = 1.0f, radial = 0.0f;
    if (clip > 0) {
        const float norm = sqrtf(square);
        const float denom = norm + eps;
        if (denom > clip) {
            factor = clip / denom;
            if (norm > 0) radial = cross / (norm * denom);
        }
    } else {
        factor = rsqrtf(square / (float)dim + eps);
        radial = cross * factor * factor / (float)dim;
    }
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = i * 32u + lane;
        if (d < dim) out[base + d] = (dy[i] - x[i] * radial) * factor * scales[i];
    }
}

extern "C" __global__ void antfly_head_scaled_norm_input_vec4_vjp_bf16_f32(
    float* out, const __nv_bfloat16* input, const __nv_bfloat16* gamma, const float* upstream,
    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    float clip, float eps, float log_alpha
) {
    const unsigned row = blockIdx.x, head = row % heads, lane = threadIdx.x;
    const size_t base = (size_t)row * dim;
    const float tau = antfly_head_norm_tau(position + row / heads + 1, log_floor, log_alpha);
    float x[4] = {}, dy[4] = {}, scales[4] = {};
    float square = 0.0f, cross = 0.0f;
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = dim == 128 ? 4 * lane + i : i * 32 + lane;
        if (d < dim) {
            scales[i] = gamma ? __bfloat162float(gamma[head * dim + d]) : 1.0f;
            x[i] = __bfloat162float(input[base + d]) * scales[i];
            dy[i] = upstream[base + d] * tau;
            square += x[i] * x[i];
            cross += x[i] * dy[i];
        }
    }
    square = __shfl_sync(0xffffffffu, antfly_row_warp_sum(square), 0);
    cross = __shfl_sync(0xffffffffu, antfly_row_warp_sum(cross), 0);
    const float norm = sqrtf(square), reciprocal = 1.0f / (norm + eps);
    const float gain = clip > 0.0f ? fminf(clip * reciprocal, 1.0f) : rsqrtf(square * (1.0f / dim) + eps);
    // The published clamp has zero slope at its upper bound, including
    // ratios that round to exactly one before the comparison.
    const float radial = clip > 0.0f
        ? -(clip * reciprocal < 1.0f ? cross * clip : 0.0f) * (reciprocal * reciprocal)
        : ((-0.5f * cross) * ((gain * gain) * gain)) * (1.0f / dim);
    #pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const unsigned d = dim == 128 ? 4 * lane + i : i * 32 + lane;
        if (d < dim) {
            const float direction = clip > 0.0f ? (norm == 0.0f ? 0.0f : x[i] / norm) : 2.0f * x[i];
            out[base + d] = (dy[i] * gain + direction * radial) * scales[i];
        }
    }
}

extern "C" __global__ void antfly_head_scaled_norm_bf16_training(
    __nv_bfloat16* output, const __nv_bfloat16* input, const __nv_bfloat16* gamma,
    uint32_t heads, uint32_t dim, uint32_t position, uint32_t log_floor,
    float clip, float eps, float log_alpha
) {
    normalize_heads<true>(output, input, gamma, heads, dim, position, log_floor, clip, eps, log_alpha, blockIdx.x);
}

extern "C" __global__ void antfly_head_scaled_norm_pair_bf16_training(
    const __grid_constant__ NormPair pair, uint32_t heads, uint32_t position,
    uint32_t log_floor, float eps, float log_alpha
) {
    const NormPlane& plane = pair.planes[blockIdx.y];
    normalize_heads<true>(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
                    plane.clip, eps, log_alpha, blockIdx.x);
}

extern "C" __global__ void antfly_head_scaled_norm_pair_warp4_bf16_training(const __grid_constant__ NormPair pair, unsigned heads, unsigned position,
                                         unsigned log_floor, float eps, float log_alpha, unsigned items) {
    const unsigned item = blockIdx.x * 4 + threadIdx.x / 32;
    if (item >= items) return;
    const auto& plane = pair.planes[blockIdx.y];
    normalize_heads<true>(plane.output, plane.input, plane.gamma, heads, plane.dim, position, log_floor,
                    plane.clip, eps, log_alpha, item);
}
